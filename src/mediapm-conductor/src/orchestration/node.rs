//! Actor-based client for conductor orchestration.
//!
//! [`ConductorActorClient`] wraps the [`WorkflowCoordinator`] behind a
//! `ractor` actor, providing a message-passing interface for workflow
//! execution, diagnostics, and GC operations.

use std::future::Future;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::Arc;

use ractor::rpc::CallResult;
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort, SupervisionEvent};

use mediapm_cas::{CasApi, CasMaintenanceApi, ConstraintApi};
use mediapm_utils::dir_gate::DirGate;

use crate::api::{RunSummary, RunWorkflowOptions, RuntimeDiagnostics};
use crate::error::ConductorError;
use crate::instance_key_secret::ResolvedSecretMode;
use crate::state::ConductorState;

use super::coordinator::WorkflowCoordinator;
use super::protocol::UnifiedNickelDocument;
use super::step_worker::StepCancellation;

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

/// Messages accepted by the conductor actor.
///
/// The two request variants box their payload. A mailbox moves messages by
/// value, and one request carries the unified configuration, the orchestration
/// state, and the run options together: several hundred bytes, whose exact
/// size is target-dependent (a `PathBuf` is wider on Windows), which is why
/// `clippy::large_enum_variant` fired on the Windows build only. The reply
/// channel inside a payload is one pointer whatever the reply type is, so it is
/// not what makes a variant large.
#[derive(Debug)]
pub(crate) enum ConductorMessage {
    /// Run a workflow by name.
    RunWorkflow(Box<RunWorkflowRequest>),
    /// Returns the current runtime diagnostics snapshot.
    GetRuntimeDiagnostics {
        /// Reply channel.
        reply: RpcReplyPort<RuntimeDiagnostics>,
    },
    /// Runs garbage collection on the orchestration state.
    RunGc(Box<RunGcRequest>),
    /// Deterministically stops the actor's own resources (the step-worker
    /// pool) before the actor is stopped.
    Shutdown {
        /// Reply channel.
        reply: RpcReplyPort<Result<(), ConductorError>>,
    },
}

/// One `RunWorkflow` request and the channel its answer goes to.
#[derive(Debug)]
pub(crate) struct RunWorkflowRequest {
    /// Workflow name to execute.
    pub(crate) workflow_name: String,
    /// Run options.
    pub(crate) options: RunWorkflowOptions,
    /// Unified configuration documents.
    pub(crate) unified: UnifiedNickelDocument,
    /// Current orchestration state (cloned, actor owns its copy).
    pub(crate) state: ConductorState,
    /// Directory that directly contains the outermost document this run
    /// loads. Absolute whenever `std::path::absolute` resolves it; an empty
    /// root is handed on empty. Carried with the run because it is derived
    /// from the documents the caller loaded, so the actor cannot re-derive
    /// it from what it holds.
    pub(crate) outermost_config_dir: PathBuf,
    /// Digest mode resolved by the facade that started this run.
    pub(crate) instance_key_mode: ResolvedSecretMode,
    /// Reply channel (returns summary + updated state).
    pub(crate) reply: RpcReplyPort<Result<(RunSummary, ConductorState), ConductorError>>,
}

/// One `RunGc` request and the channel its answer goes to.
///
/// The reachable set is computed inside the pass from the recorded seeds, so
/// the requester supplies state and config only.
#[derive(Debug)]
pub(crate) struct RunGcRequest {
    /// Current orchestration state (cloned, actor owns its copy).
    pub(crate) state: ConductorState,
    /// Unified configuration whose hashes protect blobs from reclamation.
    pub(crate) unified: UnifiedNickelDocument,
    /// Grace period in seconds an unreferenced instance ages under before
    /// the pass may evict it (the facade's configured GC TTL).
    pub(crate) ttl_seconds: u64,
    /// Reply channel: the updated state, plus what the pass decided.
    ///
    /// The report travels with the state because a caller cannot derive it:
    /// the counts it carries are zero both for a pass that abstained and
    /// for a pass over an empty library, and only the pass knows which.
    pub(crate) reply:
        RpcReplyPort<Result<(ConductorState, crate::gc::ConductorGcReport), ConductorError>>,
}

// ---------------------------------------------------------------------------
// Actor implementation
// ---------------------------------------------------------------------------

/// Actor that owns a [`WorkflowCoordinator`] in its state and handles
/// [`ConductorMessage`] requests.
struct ConductorActor<C: CasApi> {
    /// Phantom marker for CAS type.
    _marker: PhantomData<C>,
}

impl<C: CasApi + CasMaintenanceApi + ConstraintApi> Default for ConductorActor<C> {
    fn default() -> Self {
        Self { _marker: PhantomData }
    }
}

impl<C> Actor for ConductorActor<C>
where
    C: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static,
{
    type Msg = ConductorMessage;
    type State = WorkflowCoordinator<C>;
    type Arguments = WorkflowCoordinator<C>;

    fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        mut args: Self::Arguments,
    ) -> impl Future<Output = Result<Self::State, ActorProcessingErr>> {
        args.set_supervisor(myself.get_cell());
        std::future::ready(Ok(args))
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        message: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match message {
            ConductorMessage::RunWorkflow(request) => {
                let RunWorkflowRequest {
                    workflow_name,
                    options,
                    unified,
                    state: mut ws_state,
                    outermost_config_dir,
                    instance_key_mode,
                    reply,
                } = *request;
                let summary = state
                    .run_workflow(
                        &workflow_name,
                        &unified,
                        &mut ws_state,
                        &options,
                        &outermost_config_dir,
                        instance_key_mode,
                    )
                    .await;
                let _ = reply.send(summary.map(|s| (s, ws_state)));
            }
            ConductorMessage::GetRuntimeDiagnostics { reply } => {
                let diagnostics = state.runtime_diagnostics();
                let _ = reply.send(diagnostics);
            }
            ConductorMessage::RunGc(request) => {
                let RunGcRequest { state: mut gc_state, unified, ttl_seconds, reply } = *request;
                let result = state.run_gc(&mut gc_state, &unified, ttl_seconds).await;
                let _ = reply.send(result.map(|report| (gc_state, report)));
            }
            ConductorMessage::Shutdown { reply } => {
                let result = state.shutdown().await;
                let _ = reply.send(result);
            }
        }
        Ok(())
    }

    // ractor's supervisor callback is required as `fn -> impl Future + Send`
    // here; `async fn` is not a compatible trait signature for this impl.
    #[expect(
        clippy::manual_async_fn,
        reason = "ractor Actor handle_supervisor_evt requires fn->impl Future in this configuration; async fn is not trait-compatible"
    )]
    fn handle_supervisor_evt(
        &self,
        _myself: ActorRef<Self::Msg>,
        message: SupervisionEvent,
        _state: &mut Self::State,
    ) -> impl Future<Output = Result<(), ActorProcessingErr>> + Send {
        async move {
            tracing::warn!(
                ?message,
                "conductor supervisor event: child exit is expected during coordinator shutdown; keeping conductor alive"
            );
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/// Typed client handle to a spawned [`ConductorActor`].
///
/// Clients send messages through this handle and await typed replies.
#[derive(Debug, Clone)]
pub(crate) struct ConductorActorClient {
    /// Reference to the spawned actor.
    actor_ref: ActorRef<ConductorMessage>,
    /// Run-level RPC budget, captured when this client initializes on first
    /// use (the actor client is a lazily-built `OnceCell`).
    rpc_timeout: std::time::Duration,
}

impl ConductorActorClient {
    /// Creates a new client from an existing actor reference.
    #[must_use]
    pub(crate) fn new(actor_ref: ActorRef<ConductorMessage>) -> Self {
        Self {
            rpc_timeout: std::time::Duration::from_millis(super::config::rpc_timeout_ms()),
            actor_ref,
        }
    }

    /// Sends a `RunWorkflow` request and awaits the reply (summary + state).
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Internal`] when the actor is unreachable or
    /// the run exceeds the RPC budget (`MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS`,
    /// captured when this client was created). A budget timeout names the
    /// budget and the knob so the caller can tell a policy timeout from a
    /// transport failure; per-step execution is separately bounded by the
    /// worker's executable watchdog
    /// (`MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS`).
    pub(crate) async fn run_workflow(
        &self,
        workflow_name: &str,
        options: RunWorkflowOptions,
        unified: UnifiedNickelDocument,
        state: ConductorState,
        outermost_config_dir: PathBuf,
        instance_key_mode: ResolvedSecretMode,
    ) -> Result<(RunSummary, ConductorState), ConductorError> {
        // A run carrying its own deadline answers by that deadline: the actor
        // enforces it and replies with the typed error, so the once-captured
        // RPC budget must not fire first and abandon a run the actor is still
        // draining. The grace covers the drain and the sandbox removal that
        // follow the expiry.
        const DEADLINE_DRAIN_GRACE: std::time::Duration = std::time::Duration::from_secs(10);
        let call_timeout = options.deadline.map_or(self.rpc_timeout, |deadline| {
            deadline.saturating_duration_since(std::time::Instant::now()) + DEADLINE_DRAIN_GRACE
        });
        match self
            .actor_ref
            .call(
                |reply| {
                    ConductorMessage::RunWorkflow(Box::new(RunWorkflowRequest {
                        workflow_name: workflow_name.to_string(),
                        options,
                        unified,
                        state,
                        outermost_config_dir,
                        instance_key_mode,
                        reply,
                    }))
                },
                Some(call_timeout),
            )
            .await
        {
            Ok(CallResult::Success(Ok(pair))) => Ok(pair),
            Ok(CallResult::Success(Err(e))) => Err(e),
            // A run-level budget expiry, not a transport fault: report which
            // policy layer stopped the run and how to give it more room. The
            // default seconds come from `DEFAULT_RPC_TIMEOUT_MS` so the
            // message cannot drift from the fallback the config applies.
            // The executable-timeout knob name is inlined because its
            // constant (`step_worker::EXECUTABLE_TIMEOUT_ENV_VAR`) is private
            // to that module.
            Ok(CallResult::Timeout) => Err(ConductorError::rpc_error(
                "ConductorActor",
                format!(
                    "workflow run exceeded its RPC budget of {budget:?} \
                     ({rpc_env}, default {default_secs}s); raise the budget above the run's \
                     expected duration; per-step execution is separately bounded by \
                     {executable_env}",
                    budget = self.rpc_timeout,
                    rpc_env = super::config::ENV_RPC_TIMEOUT_SECONDS,
                    default_secs = crate::defaults::DEFAULT_RPC_TIMEOUT_MS / 1000,
                    executable_env = "MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS",
                ),
            )),
            Ok(_) => Err(ConductorError::rpc_error("ConductorActor", "RPC channel closed")),
            Err(e) => Err(ConductorError::rpc_error("ConductorActor", e)),
        }
    }

    /// Sends a `GetRuntimeDiagnostics` request and awaits the reply.
    pub(crate) async fn runtime_diagnostics(&self) -> Result<RuntimeDiagnostics, ConductorError> {
        match self
            .actor_ref
            .call(|reply| ConductorMessage::GetRuntimeDiagnostics { reply }, Some(self.rpc_timeout))
            .await
        {
            Ok(CallResult::Success(diag)) => Ok(diag),
            Ok(CallResult::Timeout) => {
                Err(ConductorError::rpc_error("ConductorActor", "RPC timeout"))
            }
            Ok(_) => Err(ConductorError::rpc_error("ConductorActor", "RPC channel closed")),
            Err(e) => Err(ConductorError::rpc_error("ConductorActor", e)),
        }
    }

    /// Sends a `RunGc` request and awaits the updated orchestration state.
    ///
    /// The reachable set is not a parameter: the actor computes it from the
    /// seeds each successful run recorded, which no caller outside the state
    /// can see. `ttl_seconds` is: the facade's configured grace period, which
    /// the pass applies to every unreferenced instance it judges.
    ///
    /// The reply also carries the pass report, because the distinction between
    /// an abstained pass and a pass over an empty library exists only inside
    /// the pass.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Internal`] when the actor is unreachable or
    /// the RPC times out.
    pub(crate) async fn run_gc(
        &self,
        state: ConductorState,
        unified: UnifiedNickelDocument,
        ttl_seconds: u64,
    ) -> Result<(ConductorState, crate::gc::ConductorGcReport), ConductorError> {
        match self
            .actor_ref
            .call(
                |reply| {
                    ConductorMessage::RunGc(Box::new(RunGcRequest {
                        state,
                        unified,
                        ttl_seconds,
                        reply,
                    }))
                },
                Some(self.rpc_timeout),
            )
            .await
        {
            Ok(CallResult::Success(Ok(gc_state))) => Ok(gc_state),
            Ok(CallResult::Success(Err(e))) => Err(e),
            Ok(CallResult::Timeout) => {
                Err(ConductorError::rpc_error("ConductorActor", "RPC timeout"))
            }
            Ok(_) => Err(ConductorError::rpc_error("ConductorActor", "RPC channel closed")),
            Err(e) => Err(ConductorError::rpc_error("ConductorActor", e)),
        }
    }

    /// Deterministically stops the actor: first asks the coordinator to stop
    /// all step workers and the background GC task, then stops the actor and
    /// waits for its state — including the last actor-owned CAS clone — to
    /// drop.
    ///
    /// Idempotent: stopping an already-stopped actor succeeds.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Internal`] when the actor is unreachable or
    /// the bounded shutdown wait fails.
    pub(crate) async fn shutdown(&self) -> Result<(), ConductorError> {
        match self
            .actor_ref
            .call(|reply| ConductorMessage::Shutdown { reply }, Some(self.rpc_timeout))
            .await
        {
            Ok(CallResult::Success(Ok(()))) => {}
            Ok(CallResult::Success(Err(e))) => return Err(e),
            Ok(CallResult::Timeout) => {
                return Err(ConductorError::rpc_error("ConductorActor", "RPC timeout"));
            }
            Ok(_) => {
                return Err(ConductorError::rpc_error("ConductorActor", "RPC channel closed"));
            }
            Err(e) => return Err(ConductorError::rpc_error("ConductorActor", e)),
        }
        self.actor_ref
            .stop_and_wait(None, Some(std::time::Duration::from_secs(5)))
            .await
            .map_err(|e| ConductorError::rpc_error("ConductorActor", e))
    }

    /// Stops an actor whose `Shutdown` RPC did not answer, killing it when it
    /// does not come down on its own.
    ///
    /// A failed RPC means the actor is still inside the run that outlasted the
    /// budget, so there is no reply to wait for. The caller cancels that run's
    /// step work first; this then waits for the run to settle and the actor to
    /// stop. The bounded wait keeps a wedged in-process step from holding
    /// shutdown forever, and the kill terminates message processing outright
    /// (with it, the linked step workers).
    pub(crate) async fn stop_after_failed_shutdown(&self) {
        const FORCED_STOP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
        if let Err(error) = self.actor_ref.stop_and_wait(None, Some(FORCED_STOP_TIMEOUT)).await {
            tracing::warn!("forced conductor actor stop failed ({error}); killing it");
            if let Err(error) = self.actor_ref.kill_and_wait(Some(FORCED_STOP_TIMEOUT)).await {
                tracing::warn!("killing the conductor actor failed: {error}");
            }
        }
    }

    /// Requests a best-effort stop of the actor without waiting (used from
    /// [`Drop`] and other non-async teardown paths).
    pub(crate) fn stop(&self) {
        self.actor_ref.stop(None);
    }
}

/// Spawns a new conductor actor and returns a client handle.
///
/// # Errors
///
/// Returns [`ConductorError::Internal`] when actor spawn fails.
pub(crate) async fn spawn_conductor_actor<C>(
    cas: Arc<C>,
    conductor_tmp_dir: PathBuf,
    conductor_tools_dir: PathBuf,
    runtime_gate: Arc<DirGate>,
    cancellation: StepCancellation,
    provisioned_tool_ttl_seconds: u64,
    metadata_schema_file: Option<PathBuf>,
) -> Result<ConductorActorClient, ConductorError>
where
    C: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static,
{
    let coordinator = WorkflowCoordinator::new(
        cas,
        conductor_tmp_dir,
        conductor_tools_dir,
        runtime_gate,
        cancellation,
        provisioned_tool_ttl_seconds,
        metadata_schema_file,
    );
    // Use anonymous spawn to avoid ractor global name registry conflicts
    // when multiple Conductor instances coexist (e.g. in tests).
    let (actor_ref, _handle) = ractor::spawn::<ConductorActor<C>>(coordinator)
        .await
        .map_err(|e| ConductorError::Internal(format!("failed to spawn conductor actor: {e}")))?;

    Ok(ConductorActorClient::new(actor_ref))
}

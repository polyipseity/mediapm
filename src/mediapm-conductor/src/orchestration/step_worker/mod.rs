//! Actor-backed step execution.
//!
//! Step workers own the expensive, side-effecting portion of orchestration:
//! resolving inputs, materializing sandbox files, running processes, and
//! capturing declared outputs.  The coordinator interacts with them through
//! deterministic request/response messages while state merging stays separate.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use mediapm_cas::{CasApi, ConstraintApi};
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort};
use tokio::sync::watch;

use crate::error::ConductorError;
use crate::orchestration::protocol::{StepExecutionBundle, StepExecutionRequest};
use crate::provision::ProvisionCache;

mod cache;
pub(crate) mod capture;
mod executor;
pub(crate) mod inputs;
#[cfg(test)]
mod payload_staging;
/// Crate-visible: the passthrough spawn path applies the shared environment resolver through it.
pub(crate) mod process;
pub(crate) mod sandbox;
pub(crate) mod template;

// ---------------------------------------------------------------------------
// Message types
// ---------------------------------------------------------------------------

/// Messages sent to step-worker actors.
#[derive(Debug)]
pub(crate) enum StepWorkerMessage {
    /// Execute one planned step request and return the merge-ready bundle.
    ExecuteStep(
        Box<StepExecutionRequest>,
        RpcReplyPort<Result<StepExecutionBundle, ConductorError>>,
    ),
}

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// Default timeout for external executable subprocesses (15 minutes).
const DEFAULT_EXECUTABLE_TIMEOUT: Duration = Duration::from_mins(15);

/// Environment variable override for executable timeout in seconds.
const EXECUTABLE_TIMEOUT_ENV_VAR: &str = "MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS";

/// Returns the effective executable timeout from env or default.
fn executable_timeout() -> Duration {
    let secs = std::env::var(EXECUTABLE_TIMEOUT_ENV_VAR)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    if secs > 0 { Duration::from_secs(secs) } else { DEFAULT_EXECUTABLE_TIMEOUT }
}

/// Which side of a deadline race settled first.
enum DeadlineRace<T> {
    /// The work finished; the value is its result.
    Completed(T),
    /// The deadline passed before the work finished.
    Deadline,
}

/// Races `work` against `deadline`, preferring a completed result.
///
/// `tokio::select!` polls ready branches in random order unless it is
/// `biased`, so an unbiased race can report the deadline for work that had
/// already finished in the same poll. `biased` with `work` first makes a
/// completed result win the tie.
async fn race_deadline<F, T, D>(work: F, deadline: D) -> DeadlineRace<T>
where
    F: std::future::Future<Output = T>,
    D: std::future::Future<Output = ()>,
{
    tokio::select! {
        biased;
        result = work => DeadlineRace::Completed(result),
        () = deadline => DeadlineRace::Deadline,
    }
}

/// Cooperative cancellation of the step work one conductor has in flight.
///
/// The facade owns one handle per conductor and every step worker holds a
/// clone. It exists because a workflow abandoned by the run-level RPC budget
/// is still executing inside the actor: the caller has given up, but another
/// message cannot reach that work (the actor is busy with it), so shutdown
/// needs a channel that is independent of the actor's mailbox.
///
/// The value travels through a `watch` channel rather than a one-shot
/// notification because a waiter may subscribe after the cancellation: `watch`
/// keeps the latest value, so a late subscriber still observes it, while a
/// notification sent to no waiter would be lost and the child would run on.
#[derive(Debug, Clone)]
pub(crate) struct StepCancellation {
    /// Latest cancellation state; `true` once requested and never reset.
    sender: Arc<watch::Sender<bool>>,
}

impl StepCancellation {
    /// Creates a handle nothing has cancelled yet.
    pub(crate) fn new() -> Self {
        Self { sender: Arc::new(watch::channel(false).0) }
    }

    /// Requests cancellation of every step observing this handle.
    ///
    /// `send_replace` rather than `send`: `send` drops the value when no
    /// receiver exists at that instant, and `cancelled()` subscribes per call,
    /// so a cancellation landing between two subscriptions would be lost and
    /// the child would keep running. `send_replace` updates the value the
    /// channel retains, which every later subscriber reads.
    pub(crate) fn cancel(&self) {
        self.sender.send_replace(true);
    }

    /// Whether cancellation has been requested.
    pub(crate) fn is_cancelled(&self) -> bool {
        *self.sender.borrow()
    }

    /// Resolves once cancellation is requested, immediately if it already was.
    ///
    /// The receiver is created here rather than held, so a step that starts
    /// after the cancellation still sees it: `wait_for` checks the current
    /// value before waiting.
    pub(crate) async fn cancelled(&self) {
        // The sender lives in `self`, so the channel cannot close while this
        // borrow exists; `wait_for` therefore only returns once the value is
        // `true`, immediately for a late subscriber because `watch` retains it.
        let _ = self.sender.subscribe().wait_for(|cancelled| *cancelled).await;
    }
}

/// Serializes tests that read or mutate [`EXECUTABLE_TIMEOUT_ENV_VAR`].
///
/// The variable is process-global. Every test that reads or mutates it holds
/// this lock for the whole window, including any awaited
/// `run_executable_process` call, so a threads-mode run cannot interleave
/// them. A `tokio::sync::Mutex` (not std) because holders await while locked.
/// Covers the timeout tests in `process.rs`, including
/// `executable_timeout_reaps_child_before_removing_sandbox_cwd`.
#[cfg(test)]
static EXECUTABLE_TIMEOUT_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// ---------------------------------------------------------------------------
// Actor types
// ---------------------------------------------------------------------------

/// Actor marker for one step worker.
#[derive(Debug, Clone, Copy)]
struct StepWorkerActor<C>(PhantomData<C>);

impl<C> Default for StepWorkerActor<C> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

/// Runtime state for one worker actor.
struct StepWorkerState<C: CasApi + ConstraintApi + Send + Sync> {
    /// Shared CAS handle for content I/O.
    cas: Arc<C>,
    /// One provisioning cache per tools root, shared by every worker in the
    /// pool: its single-flight map and extraction semaphore are what keep two
    /// concurrent steps of the same tool from each driving an extraction.
    provision_cache: Arc<ProvisionCache<C>>,
    /// Cancellation of the conductor's step work, observed by the executable
    /// process runner so a shutdown can stop a child that an abandoned run
    /// left running.
    cancellation: StepCancellation,
}

impl<C: CasApi + ConstraintApi + Send + Sync + 'static> Actor for StepWorkerActor<C> {
    type Msg = StepWorkerMessage;
    type State = StepWorkerState<C>;
    type Arguments = StepWorkerState<C>;

    fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        args: Self::Arguments,
    ) -> impl std::future::Future<Output = Result<Self::State, ActorProcessingErr>> {
        std::future::ready(Ok(args))
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        message: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match message {
            StepWorkerMessage::ExecuteStep(request, reply) => {
                let result = executor::execute_step(
                    &state.cas,
                    &state.provision_cache,
                    *request,
                    &state.cancellation,
                )
                .await;
                let _ = reply.send(result);
            }
        }
        Ok(())
    }
}

/// Spawns a pool of step-worker actors, linked to the conductor actor's
/// supervision tree so they are torn down when it stops.
pub(crate) async fn spawn_step_worker_pool<C: CasApi + ConstraintApi + Send + Sync + 'static>(
    cas: Arc<C>,
    provision_cache: Arc<ProvisionCache<C>>,
    pool_size: usize,
    supervisor: ractor::ActorCell,
    cancellation: StepCancellation,
) -> Result<Vec<ActorRef<StepWorkerMessage>>, ConductorError> {
    let mut workers = Vec::with_capacity(pool_size);
    for _ in 0..pool_size {
        let state = StepWorkerState {
            cas: cas.clone(),
            provision_cache: Arc::clone(&provision_cache),
            cancellation: cancellation.clone(),
        };
        let (actor_ref, _handle) = StepWorkerActor::<C>::spawn_linked(
            None,
            StepWorkerActor::<C>::default(),
            state,
            supervisor.clone(),
        )
        .await
        .map_err(|e| ConductorError::Internal(format!("failed to spawn step worker: {e}")))?;
        workers.push(actor_ref);
    }
    Ok(workers)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derived_hash::DerivedHash;
    use crate::instance_key::derive_instance_key;
    use crate::orchestration::protocol::StepOutputs;
    use crate::state::ResolvedInput;
    use mediapm_cas::Hash;
    use std::collections::BTreeMap;

    /// Verifies `resolve_step_output_refs` resolves valid references.
    #[test]
    fn resolve_step_output_refs_resolves_references() {
        let mut step_outputs = StepOutputs::new();
        step_outputs.insert("step-1".to_string(), {
            let mut m = BTreeMap::new();
            m.insert("result".to_string(), Hash::from_content(b"hello"));
            m
        });

        let result = inputs::resolve_step_output_refs(
            "${step_output[\"step-1\"][\"result\"]}",
            &step_outputs,
        )
        .expect("should resolve");

        let expected = Hash::from_content(b"hello").to_string();
        assert_eq!(result, expected);
    }

    /// Verifies `resolve_step_output_refs` errors on missing reference.
    #[test]
    fn resolve_step_output_refs_errors_on_missing() {
        let step_outputs = StepOutputs::new();
        let result = inputs::resolve_step_output_refs(
            "${step_output[\"missing-step\"][\"output\"]}",
            &step_outputs,
        );
        assert!(result.is_err());
    }

    /// A cancellation with no subscriber must not be lost.
    ///
    /// `watch::Sender::send` drops the value when no receiver exists, and
    /// `cancelled()` subscribes per call, so a cancel landing between two
    /// subscriptions would vanish and leave the child running. The retained
    /// value is what the next subscriber reads.
    #[tokio::test]
    async fn cancel_without_a_subscriber_is_retained() {
        let cancellation = StepCancellation::new();
        cancellation.cancel();
        assert!(cancellation.is_cancelled(), "cancel must be visible with no receiver");
        tokio::time::timeout(std::time::Duration::from_secs(1), cancellation.cancelled())
            .await
            .expect("a cancellation with no subscriber must still resolve `cancelled()`");
    }

    /// A result that is ready in the same poll as the deadline wins the race.
    ///
    /// `tokio::select!` is random without `biased`, so one assertion would pass
    /// half the time under the bug; repeating makes the failure certain.
    #[tokio::test]
    async fn a_ready_result_wins_a_deadline_tie() {
        for _ in 0..1000 {
            let raced = race_deadline(std::future::ready(7u8), std::future::ready(())).await;
            assert!(
                matches!(raced, DeadlineRace::Completed(7)),
                "the completed result must win the tie"
            );
        }
    }

    /// Pending work loses to a ready deadline.
    #[tokio::test]
    async fn pending_work_loses_to_the_deadline() {
        let raced = race_deadline(std::future::pending::<u8>(), std::future::ready(())).await;
        assert!(matches!(raced, DeadlineRace::Deadline), "the deadline must end pending work");
    }

    /// A subscriber created after the cancellation resolves immediately.
    #[tokio::test]
    async fn a_late_subscriber_observes_an_earlier_cancellation() {
        let cancellation = StepCancellation::new();
        cancellation.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(1), cancellation.cancelled())
            .await
            .expect("a late subscriber must observe the retained cancellation");
    }

    /// Verifies `derive_instance_key` produces deterministic keys.
    #[test]
    fn derive_instance_key_is_deterministic() {
        let inputs = [ResolvedInput { key: "message".to_string(), value: "hello".to_string() }];
        let args: Vec<DerivedHash> = inputs
            .iter()
            .map(|i| DerivedHash::from(Hash::from_content(i.value.as_bytes())))
            .collect();

        let key1 = derive_instance_key(
            "test_tool",
            &args,
            crate::instance_key_secret::ResolvedSecretMode::Unkeyed,
        );
        let key2 = derive_instance_key(
            "test_tool",
            &args,
            crate::instance_key_secret::ResolvedSecretMode::Unkeyed,
        );
        assert_eq!(key1, key2);
    }

    /// Verifies `sanitize_for_path` replaces special characters.
    #[test]
    fn sanitize_for_path_replaces_special_chars() {
        assert_eq!(sandbox::sanitize_for_path("hello/world:test"), "hello_world_test");
        assert_eq!(sandbox::sanitize_for_path("simple"), "simple");
    }

    /// Verifies `executable_timeout` returns default when env is unset.
    #[tokio::test]
    async fn executable_timeout_default_when_unset() {
        // Serializes against the env-mutating tests in `process.rs` (see
        // EXECUTABLE_TIMEOUT_ENV_LOCK).
        let _lock = super::EXECUTABLE_TIMEOUT_ENV_LOCK.lock().await;
        // Safety: set_var is not thread-safe; the shared lock is held.
        unsafe {
            std::env::remove_var(EXECUTABLE_TIMEOUT_ENV_VAR);
        }
        let timeout = executable_timeout();
        assert_eq!(timeout, DEFAULT_EXECUTABLE_TIMEOUT);
    }
}

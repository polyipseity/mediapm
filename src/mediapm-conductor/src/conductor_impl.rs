//! Facade over the conductor orchestration runtime.
//!
//! [`Conductor`] is the concrete implementation of the conductor API.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use mediapm_cas::{BackgroundMaintenanceGuard, CasApi, CasMaintenanceApi, ConstraintApi, Hash};
use mediapm_utils::dir_gate::DirGate;
use tokio::sync::{Notify, OnceCell};

use crate::api::{
    ConductorApi, InstanceMarkerCounts, RunSummary, RunWorkflowOptions, RuntimeDiagnostics,
    RuntimeStoragePaths, StepOutputsRequest,
};
use crate::config::documents::NickelDocument;
#[cfg(feature = "cli")]
use crate::config::source::ConfigOrigin;
use crate::config::source::ConfigSource;
use crate::config::versions;
use crate::config::{ExternalDataEntry, InstanceKeySecretConfig};
use crate::error::{ConductorError, ShutdownError};
use crate::instance_key_secret::{
    InstanceKeySecretPolicy, ResolvedSecretMode, resolve_secret_mode,
};
use crate::keyed_hash::KeyedHash;
use crate::orchestration::node::ConductorActorClient;
use crate::orchestration::protocol::UnifiedNickelDocument;
use crate::orchestration::step_worker::StepCancellation;
use crate::orchestration::step_worker::process::set_child_environment;
use crate::outputs::PreparedStepOutputsRun;
use crate::state::{ConductorState, OutputSaveMode, StepRef};

/// Counts a foreground operation from before it queues for `state_gate` until
/// it holds it.
///
/// The maintenance pass reads the count between work units. It must be taken
/// before the lock is awaited, so a pass that holds the gate sees the waiter and
/// pauses at its next boundary; it is dropped right after the gate is acquired,
/// so a pass that then queues behind the foreground op does not see a stale
/// count and pause again for nothing.
struct ForegroundWaiter(Arc<std::sync::atomic::AtomicUsize>);

impl ForegroundWaiter {
    /// Registers a foreground operation that is about to wait for the gate.
    fn enter(counter: &Arc<std::sync::atomic::AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(counter))
    }
}

impl Drop for ForegroundWaiter {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
struct BackgroundMaintenanceLoopCtx<C> {
    cancelled_flag: Arc<AtomicBool>,
    state: Arc<std::sync::Mutex<ConductorState>>,
    gate: Arc<tokio::sync::Mutex<()>>,
    runtime_gate: Arc<DirGate>,
    cas: Arc<C>,
    paths: RuntimeStoragePaths,
    wakeup: Arc<Notify>,
    last_run_config: Arc<std::sync::Mutex<Option<CachedUnifiedConfig>>>,
    cursor_path: PathBuf,
    handoff: Option<Arc<dyn Fn() + Send + Sync>>,
    foreground: Arc<std::sync::atomic::AtomicUsize>,
    interval_override: u64,
    #[cfg(test)]
    probe: Arc<MaintenanceProbe>,
}

async fn run_background_maintenance_loop<C>(ctx: BackgroundMaintenanceLoopCtx<C>)
where
    C: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static,
{
    #[cfg(test)]
    let _probe_drop = MaintenanceProbeDrop(Arc::clone(&ctx.probe));
    let mut interval = effective_maintenance_interval(
        ctx.interval_override,
        configured_maintenance_interval_seconds(&ctx.paths, &ctx.last_run_config),
    );
    let mut first_pass = true;
    loop {
        if ctx.cancelled_flag.load(Ordering::Relaxed) {
            break;
        }
        if runtime_root_is_gone(&ctx.paths) {
            break;
        }
        if first_pass {
            first_pass = false;
            #[cfg(test)]
            ctx.probe.waiting.notify_one();
            // Whichever comes first: the first workflow run finishing,
            // or one interval. The permit a run leaves is what makes
            // this wake immediately when the run finished before the
            // loop reached this wait.
            tokio::select! {
                () = ctx.wakeup.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(interval)) => {}
            }
            if ctx.cancelled_flag.load(Ordering::Relaxed) {
                break;
            }
            if runtime_root_is_gone(&ctx.paths) {
                break;
            }
        }
        #[cfg(test)]
        ctx.probe.record_pass();
        #[cfg(test)]
        ctx.probe.hold_if_armed().await;
        let pass = maintenance_pass(
            &*ctx.cas,
            &ctx.paths,
            &ctx.state,
            &ctx.last_run_config,
            PassControl {
                gate: &ctx.gate,
                runtime_gate: &ctx.runtime_gate,
                cursor_path: &ctx.cursor_path,
                foreground: &ctx.foreground,
                cancelled: &ctx.cancelled_flag,
            },
        )
        .await;
        let paused = match pass {
            Ok((MaintenancePassOutcome::Completed { config_reused }, next_interval)) => {
                interval = effective_maintenance_interval(ctx.interval_override, next_interval);
                #[cfg(test)]
                if config_reused {
                    ctx.probe.record_config_reuse();
                }
                #[cfg(not(test))]
                let _ = config_reused;
                // The gate is released: hand CAS maintenance to the
                // loop that owns it instead of running it here.
                if let Some(handoff) = &ctx.handoff {
                    handoff();
                }
                false
            }
            Ok((MaintenancePassOutcome::Paused, next_interval)) => {
                interval = effective_maintenance_interval(ctx.interval_override, next_interval);
                true
            }
            Err(error) => {
                tracing::warn!("conductor background maintenance failed: {error}");
                false
            }
        };
        #[cfg(test)]
        ctx.probe.record_completed();
        if ctx.cancelled_flag.load(Ordering::Relaxed) {
            break;
        }
        if paused {
            // Resume immediately: the foreground operation that asked
            // for the gate is queued in front of the next lock, so this
            // pass waits behind it rather than sleeping a whole
            // interval with the work half done.
            continue;
        }
        tokio::time::sleep(Duration::from_secs(interval)).await;
    }
}

fn effective_maintenance_interval(override_seconds: u64, fallback_seconds: u64) -> u64 {
    if override_seconds == crate::defaults::DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS {
        fallback_seconds
    } else {
        override_seconds
    }
}

fn configured_maintenance_interval_seconds(
    paths: &RuntimeStoragePaths,
    cached_config: &std::sync::Mutex<Option<CachedUnifiedConfig>>,
) -> u64 {
    let Ok(config_paths) = discover_config_paths(paths) else {
        return crate::defaults::DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS;
    };
    unified_config_for_pass(&config_paths, cached_config)
        .map_or(crate::defaults::DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS, |(unified, _)| {
            *unified.runtime.conductor.maintenance_interval_seconds.value()
        })
}

/// Concrete facade over the conductor orchestration runtime.
///
/// Wraps a lazily initialized `ConductorActorClient` and persists
/// [`ConductorState`] across runs so repeated deterministic workflows hit the cache.
/// The facade owns the `{conductor_dir}/tmp` tree it creates for step workers.
/// [`Self::run_workflow`] removes that tree after each run, and
/// [`Self::shutdown`] removes it and returns any removal failure.
/// Dropping the facade closes the runtime gate before removing the tree on a
/// best-effort basis.
pub struct Conductor<C>
where
    C: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static,
{
    /// Shared CAS store.
    cas: Arc<C>,
    /// Lazily spawned conductor actor client.
    actor_client: OnceCell<ConductorActorClient>,
    /// Resolved runtime paths.
    storage_paths: RuntimeStoragePaths,
    /// Persisted orchestration state, shared across workflow runs and with the
    /// background maintenance task, which keeps its own handle on it.
    state: Arc<std::sync::Mutex<ConductorState>>,
    /// Serializes the operations that read, modify, and write back the whole
    /// state: a workflow run, a GC pass, and the background loop.
    ///
    /// Each of them holds the state out of the mutex for the length of an RPC,
    /// so two of them at once can each start from the same snapshot and the
    /// later write erases the earlier one's records. Holding this for the whole
    /// operation makes the last write the current one.
    state_gate: Arc<tokio::sync::Mutex<()>>,
    /// Lease-counting gate for directory entries this facade creates under the
    /// state root. Closing it on shutdown or drop stops a foreground pass from
    /// recreating a tree its owner has already removed; it is independent of
    /// the CAS store's own gate.
    runtime_gate: Arc<DirGate>,
    /// Cancellation of the step work this facade's actor has in flight.
    ///
    /// A run the caller abandoned (its RPC budget expired) keeps executing in
    /// the actor, where no further message can reach it; this handle is what
    /// [`Self::shutdown`] uses to stop it before removing the runtime tree.
    step_cancellation: StepCancellation,
    /// Cancellation guard for the background maintenance task, if it was
    /// started. Dropping the facade drops the guard, which aborts the task.
    background_maintenance: std::sync::Mutex<Option<BackgroundMaintenanceGuard>>,
    /// Wakes the first background maintenance pass once a workflow run has
    /// finished.
    ///
    /// The run that spawns the actor holds [`Self::state_gate`] for its whole
    /// length, so a pass started at spawn would queue on that gate inside the
    /// tool-sync -> first-step gap. The loop's first pass waits here (or for
    /// the interval, whichever comes first) instead, and
    /// [`Self::run_workflow`] notifies after releasing the gate. Later passes
    /// keep the interval and never read it, so a permit left behind after the
    /// first pass is harmless.
    maintenance_wakeup: Arc<Notify>,
    /// The merged configuration the last gated run loaded, with the source
    /// fingerprints it was merged from.
    ///
    /// The background maintenance pass needs the same document to build its
    /// root set, and a cold Nickel evaluation of it can take seconds. Reusing
    /// the run's value while every source file still holds the bytes it was
    /// merged from skips that duplicate work without letting the pass act on a
    /// document a reconcile has already replaced.
    last_run_config: Arc<std::sync::Mutex<Option<CachedUnifiedConfig>>>,
    /// Test-only probe the background maintenance tests synchronize on instead
    /// of sleeping on the wall clock.
    #[cfg(test)]
    maintenance_probe: Arc<MaintenanceProbe>,
    /// Seconds the conductor maintenance loop waits after each pass
    /// completes. Read from the merged runtime config; this field keeps the
    /// config-default for tests that construct a conductor without config.
    maintenance_interval_seconds: u64,
    /// Path of the persisted maintenance cursor.
    ///
    /// Derived from the runtime directory's cache root
    /// ([`crate::cache::maintenance_cursor_path`]) unless a caller overrides it
    /// with [`Self::with_maintenance_cursor_path`]. It is never a config or
    /// state path: see [`crate::maintenance`].
    maintenance_cursor_path: PathBuf,
    /// Wakes the CAS store's maintenance loop after a conductor pass releases
    /// the state gate.
    ///
    /// The conductor never runs CAS maintenance itself in the background: the
    /// CAS loop owns it. A host wires this to its store's trigger
    /// (`FileSystemCas::request_maintenance`); without one, the CAS loop still
    /// runs on its own schedule and the conductor simply has nothing to wake.
    cas_maintenance_handoff: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Foreground operations waiting for or holding [`Self::state_gate`].
    ///
    /// The maintenance pass reads this between work units and pauses at the
    /// next safe boundary, so a run never waits behind a whole long pass.
    foreground_waiters: Arc<std::sync::atomic::AtomicUsize>,
    /// Instance-key mode resolved by the boot that created this facade.
    instance_key_mode: ResolvedSecretMode,
    /// Verifier resolved by that same boot, kept separately because a workflow
    /// run reloads state from disk and can therefore start with a null one.
    boot_verifier: Option<KeyedHash>,
}

impl<C> Conductor<C>
where
    C: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static,
{
    /// Creates a new conductor facade.
    ///
    /// `verifier` is the non-secret check value for `instance_key_mode`; it is
    /// seeded into the initial state so a run that starts from a fresh state
    /// still records which secret the instance keys were derived with.
    #[must_use]
    pub fn new(
        storage_paths: RuntimeStoragePaths,
        cas: C,
        instance_key_mode: ResolvedSecretMode,
        verifier: Option<KeyedHash>,
    ) -> Self {
        let mut initial_state = ConductorState::new_empty();
        initial_state.instance_key_secret_verifier = verifier;
        let maintenance_cursor_path = crate::cache::maintenance_cursor_path(
            &crate::cache::workspace_cache_root(&storage_paths.conductor_dir),
        );
        Self {
            cas: Arc::new(cas),
            actor_client: OnceCell::new(),
            storage_paths,
            state: Arc::new(std::sync::Mutex::new(initial_state)),
            state_gate: Arc::new(tokio::sync::Mutex::new(())),
            runtime_gate: Arc::new(DirGate::new()),
            step_cancellation: StepCancellation::new(),
            background_maintenance: std::sync::Mutex::new(None),
            maintenance_wakeup: Arc::new(Notify::new()),
            last_run_config: Arc::new(std::sync::Mutex::new(None)),
            #[cfg(test)]
            maintenance_probe: Arc::new(MaintenanceProbe::default()),
            maintenance_interval_seconds:
                crate::defaults::DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS,
            maintenance_cursor_path,
            cas_maintenance_handoff: None,
            foreground_waiters: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            instance_key_mode,
            boot_verifier: verifier,
        }
    }

    /// Returns the instance-key mode this conductor facade resolved at startup.
    #[must_use]
    pub fn instance_key_mode(&self) -> ResolvedSecretMode {
        self.instance_key_mode.clone()
    }

    /// Overrides where the maintenance cursor is persisted.
    ///
    /// The default is `<runtime>/cache/conductor/maintenance.json`
    /// ([`crate::cache::maintenance_cursor_path`]). Tests point it at their own
    /// tree; production keeps the workspace cache root.
    #[must_use]
    pub fn with_maintenance_cursor_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.maintenance_cursor_path = path.into();
        self
    }

    /// Wires the CAS maintenance trigger the conductor wakes after a pass.
    ///
    /// The conductor owns conductor state GC only. CAS maintenance belongs to
    /// the CAS store's own loop, and this callback is how a pass asks it to run
    /// one without waiting for it while holding `state_gate`.
    #[must_use]
    pub fn with_cas_maintenance_handoff(
        mut self,
        handoff: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        self.cas_maintenance_handoff = Some(Arc::new(handoff));
        self
    }

    /// Returns or initialises the conductor actor client.
    ///
    /// Spawning the actor is also what starts background maintenance: a facade
    /// that never runs a workflow holds nothing worth collecting, and one that
    /// does gets its collection for as long as it lives. When `runtime` is
    /// supplied the actor uses its tool-TTL without loading config again.
    async fn ensure_actor_client(
        &self,
        runtime: Option<&UnifiedNickelDocument>,
    ) -> Result<&ConductorActorClient, ConductorError> {
        ensure_runtime_root(&self.storage_paths, &self.runtime_gate).await?;
        let client = self
            .actor_client
            .get_or_try_init(|| async {
                let ttl_seconds = match runtime {
                    Some(unified) => {
                        unified.runtime.conductor.provisioned_tools.ttl_seconds.value().to_owned()
                    }
                    None => load_unified_config_from_paths(&discover_config_paths(
                        &self.storage_paths,
                    )?)?
                    .runtime
                    .conductor
                    .provisioned_tools
                    .ttl_seconds
                    .into_value(),
                };
                let provisioned_tool_metadata_schema = self
                    .storage_paths
                    .conductor_schemas_dir
                    .join("provisioned-tool-metadata")
                    .join(format!("v{}.schema.json", crate::provision::VERSION));
                crate::orchestration::node::spawn_conductor_actor(
                    self.cas.clone(),
                    self.storage_paths.conductor_tmp_dir.clone(),
                    self.storage_paths.conductor_tools_dir.clone(),
                    Arc::clone(&self.runtime_gate),
                    self.step_cancellation.clone(),
                    ttl_seconds,
                    Some(provisioned_tool_metadata_schema),
                )
                .await
            })
            .await?;
        self.start_background_maintenance();
        Ok(client)
    }

    /// Starts the conductor maintenance loop unless it is already running.
    ///
    /// The loop owns conductor state GC only: instance eviction, orphan
    /// reclamation, and the state save that publishes them. It never runs CAS
    /// maintenance while holding [`Self::state_gate`]; when a pass completes it
    /// wakes the CAS store's own maintenance loop through
    /// [`Self::cas_maintenance_handoff`] and returns without waiting for it.
    /// Deleting a blob assumes every live byte is accounted for, and the loop's
    /// account comes from the document: every hash a document names is declared
    /// in `external_data` (see
    /// `NickelDocument::validate_external_data_invariant`), and every byte a
    /// run produced is a recorded instance output, so the root set the pass
    /// computes names the application's bytes as well as the conductor's own.
    /// Failures are logged and the next pass tries again — maintenance is not
    /// the reason a workflow fails.
    ///
    /// A pass is not started at spawn: the first one waits for
    /// [`Self::maintenance_wakeup`] (a finished workflow run) or for one
    /// interval, whichever comes first. Later passes run one interval after the
    /// previous pass *completed* (a paused pass does not arm the interval; it
    /// resumes as soon as the gate is free), so a pass that took long does not
    /// shorten the gap before the next. The run that spawns the actor holds
    /// [`Self::state_gate`] until it returns, so a pass started with it would
    /// only queue on that gate inside the tool-sync -> first-step gap; a
    /// long-lived process still collects after its first run, and one with no
    /// run at all collects after an interval.
    ///
    /// # Panics
    ///
    /// Panics if the guard slot is poisoned, which means a previous holder
    /// panicked while starting or stopping the task.
    fn start_background_maintenance(&self) {
        let mut slot = self.background_maintenance.lock().expect("background maintenance lock");
        if slot.as_ref().is_some_and(|guard| !guard.is_finished()) {
            return;
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        let ctx = BackgroundMaintenanceLoopCtx {
            cancelled_flag: Arc::clone(&cancelled),
            state: Arc::clone(&self.state),
            gate: Arc::clone(&self.state_gate),
            runtime_gate: Arc::clone(&self.runtime_gate),
            cas: Arc::clone(&self.cas),
            paths: self.storage_paths.clone(),
            wakeup: Arc::clone(&self.maintenance_wakeup),
            last_run_config: Arc::clone(&self.last_run_config),
            cursor_path: self.maintenance_cursor_path.clone(),
            handoff: self.cas_maintenance_handoff.clone(),
            foreground: Arc::clone(&self.foreground_waiters),
            interval_override: self.maintenance_interval_seconds,
            #[cfg(test)]
            probe: Arc::clone(&self.maintenance_probe),
        };
        let handle = tokio::spawn(run_background_maintenance_loop(ctx));
        *slot = Some(BackgroundMaintenanceGuard::new(cancelled, handle));
    }

    /// Returns a reference to the underlying CAS store.
    #[must_use]
    pub fn cas(&self) -> &Arc<C> {
        &self.cas
    }

    /// Returns a reference to the runtime storage paths.
    #[must_use]
    pub fn storage_paths(&self) -> &RuntimeStoragePaths {
        &self.storage_paths
    }

    fn resolve_step_outputs_root_from_runtime(
        runtime: &crate::config::ConductorRuntimeConfig,
        outermost_dir: &Path,
        storage_paths: &RuntimeStoragePaths,
    ) -> PathBuf {
        crate::outputs::resolve_step_outputs_root(
            runtime.paths.conductor_step_outputs_dir.value().as_path(),
            outermost_dir,
            crate::outputs::step_outputs_root(&storage_paths.conductor_dir),
        )
    }

    /// Resolves conductor config once for one or more workflow runs.
    ///
    /// Uses `decoded_config_document` as the generated-document override when
    /// present, so the generated file is not read or evaluated again. The
    /// returned value can be passed to
    /// [`Self::prepare_step_outputs_run_for_config`] and
    /// [`RunWorkflowOptions::resolved_config`] so a multi-workflow sync
    /// performs one config resolution total.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when config discovery, fingerprinting, or
    /// merging fails.
    pub fn resolve_workflow_config(
        &self,
        decoded_config_document: Option<&crate::api::DecodedConfigDocument>,
    ) -> Result<crate::api::ResolvedWorkflowConfig, ConductorError> {
        let config_paths = discover_config_paths(&self.storage_paths)?;
        let config_fingerprints = config_source_fingerprints(&config_paths)?;
        let unified = load_unified_config_with_override(&config_paths, decoded_config_document)?;
        let outermost_dir = outermost_config_dir(&config_paths, &self.storage_paths.conductor_dir);
        Ok(crate::api::ResolvedWorkflowConfig { unified, config_fingerprints, outermost_dir })
    }

    /// Returns the root directory step outputs are written under.
    ///
    /// This is `runtime.paths.conductor_step_outputs_dir` resolved against the
    /// outermost config document's directory, defaulting to
    /// `<conductor_dir>/outputs` when the setting is omitted.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when the conductor config cannot be read.
    pub fn step_outputs_root(&self) -> Result<PathBuf, ConductorError> {
        let config_paths = discover_config_paths(&self.storage_paths)?;
        let runtime = load_unified_config_from_paths(&config_paths)?.runtime;
        let outermost_dir = outermost_config_dir(&config_paths, &self.storage_paths.conductor_dir);
        Ok(Self::resolve_step_outputs_root_from_runtime(
            &runtime,
            &outermost_dir,
            &self.storage_paths,
        ))
    }

    /// Allocates this run's step-output directory before the workflow starts.
    ///
    /// Creates `<conductor_dir>/outputs/<unix_ms>`, bumping the millisecond
    /// while a candidate is taken, so two runs never share a folder. The
    /// directory exists for every run, an all-cached one included. Pass the
    /// value through [`RunWorkflowOptions::step_outputs_request`] to have the
    /// run export into it, or let the run allocate its own.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when the conductor config cannot be read or the
    /// directory cannot be created.
    pub fn prepare_step_outputs_run(&self) -> Result<PreparedStepOutputsRun, ConductorError> {
        crate::outputs::prepare_step_outputs_run(
            &self.step_outputs_root()?,
            Some(&crate::outputs::step_output_manifest_schema_file(
                &self.storage_paths.conductor_schemas_dir,
            )),
        )
    }

    /// Allocates a step-output run directory using already-resolved config.
    ///
    /// Like [`Self::prepare_step_outputs_run`] but uses `resolved` instead of
    /// loading config from disk.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when the directory cannot be created.
    pub fn prepare_step_outputs_run_for_config(
        &self,
        resolved: &crate::api::ResolvedWorkflowConfig,
    ) -> Result<PreparedStepOutputsRun, ConductorError> {
        let root = Self::resolve_step_outputs_root_from_runtime(
            &resolved.unified.runtime,
            &resolved.outermost_dir,
            &self.storage_paths,
        );
        crate::outputs::prepare_step_outputs_run(
            &root,
            Some(&crate::outputs::step_output_manifest_schema_file(
                &self.storage_paths.conductor_schemas_dir,
            )),
        )
    }

    /// Takes the caller's step-outputs request, allocating only when absent.
    ///
    /// Returns the directory to export into and, when allocation failed, the
    /// warning the summary carries instead of the run failing. A caller that
    /// already tried and failed suppresses the run-start retry: exporting into
    /// an unannounced folder would break the pre-run announcement contract.
    fn take_or_prepare_step_outputs_run(
        &self,
        options: &mut RunWorkflowOptions,
        unified: &UnifiedNickelDocument,
        outermost_dir: &Path,
    ) -> (Option<PreparedStepOutputsRun>, Option<String>) {
        let request = std::mem::take(&mut options.step_outputs_request);
        match request {
            StepOutputsRequest::Prepared(run) => (Some(*run), None),
            failed @ StepOutputsRequest::Failed(_) => (None, failed.failure_warning()),
            StepOutputsRequest::NotRequested => {
                let root = Self::resolve_step_outputs_root_from_runtime(
                    &unified.runtime,
                    outermost_dir,
                    &self.storage_paths,
                );
                match crate::outputs::prepare_step_outputs_run(
                    &root,
                    Some(&crate::outputs::step_output_manifest_schema_file(
                        &self.storage_paths.conductor_schemas_dir,
                    )),
                ) {
                    Ok(run) => (Some(run), None),
                    Err(error) => (None, Some(crate::outputs::step_outputs_warning(error))),
                }
            }
        }
    }

    /// Runs a workflow and returns a summary.
    ///
    /// Persists the orchestration state across runs so repeated deterministic
    /// workflows hit the cache on subsequent calls.
    ///
    /// # Errors
    ///
    /// Delegates to the conductor actor; returns an error when delivery or
    /// execution fails.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    pub async fn run_workflow(
        &self,
        workflow_name: &str,
        options: RunWorkflowOptions,
    ) -> Result<RunSummary, ConductorError> {
        let result = self.run_workflow_gated(workflow_name, options).await;
        // Only after the run released `state_gate`: the first maintenance pass
        // takes the same gate, so notifying while the run still holds it would
        // wake the pass into the same queue it was already waiting in. Every
        // run notifies, but only the loop's first wait reads the permit; later
        // passes keep the interval.
        self.maintenance_wakeup.notify_one();
        result
    }

    /// The body of [`Self::run_workflow`], holding [`Self::state_gate`] from
    /// the moment the actor is ensured until it returns.
    ///
    /// Split out so the caller can wake background maintenance after the gate
    /// is released rather than while it is held.
    ///
    /// # Errors
    ///
    /// Delegates to the conductor actor; returns an error when delivery or
    /// execution fails.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    #[expect(
        clippy::too_many_lines,
        reason = "the run prelude, the actor call, and the state/output persistence are one ordered sequence whose steps share local state; splitting it would thread that state through helpers"
    )]
    async fn run_workflow_gated(
        &self,
        workflow_name: &str,
        options: RunWorkflowOptions,
    ) -> Result<RunSummary, ConductorError> {
        let run_started = std::time::Instant::now();
        // The caller's overall bar is finished by this facade, after the state
        // save, never inside the coordinator: the bar stays finalizing through
        // the actor's cleanup and the save, and turns red on any failure,
        // including an actor, config, or state-load failure before the run.
        #[cfg(feature = "progress")]
        let overall_bar = options.overall_bar.clone();
        #[cfg(feature = "progress")]
        let finish_overall = |failed: bool, has_warnings: bool| {
            if let Some(bar) = overall_bar.as_ref() {
                if failed {
                    bar.finish_error();
                } else if has_warnings {
                    bar.finish_warning();
                } else {
                    bar.finish_success();
                }
            }
        };
        #[cfg(not(feature = "progress"))]
        let finish_overall = |_failed: bool, _has_warnings: bool| {};
        let mut options = options;
        let diagnostic_sink = options.diagnostic_sink.clone();
        let summary_sink = options.summary_sink.clone();
        let failure_context = options.failure_context;
        let pre_resolved = options.resolved_config.take();

        // Resolve config once. A pre-resolved config reuses the caller's merged
        // document (no file read, no Nickel evaluation); otherwise this is the
        // single load for the run.
        let (unified, config_fingerprints, outermost_dir) = if let Some(resolved) = pre_resolved {
            let resolved = *resolved;
            (resolved.unified, resolved.config_fingerprints, resolved.outermost_dir)
        } else {
            // The run's documents are discovered once, and both the load and the
            // run's outermost directory are derived from that one list, so the
            // directory cannot disagree with what was loaded.
            let config_paths = match discover_config_paths(self.storage_paths()) {
                Ok(paths) => paths,
                Err(error) => {
                    finish_overall(true, false);
                    return Err(error);
                }
            };
            // Fingerprinted before the merge reads them: a file that changes after
            // this read leaves the cached value stale, and the maintenance pass's
            // comparison then forces a reload instead of reusing it.
            let config_fingerprints = match config_source_fingerprints(&config_paths) {
                Ok(fingerprints) => fingerprints,
                Err(error) => {
                    finish_overall(true, false);
                    return Err(error);
                }
            };
            let unified = match load_unified_config_with_override(
                &config_paths,
                options.decoded_config_document.as_deref(),
            ) {
                Ok(value) => value,
                Err(error) => {
                    finish_overall(true, false);
                    return Err(error);
                }
            };
            let outermost_dir =
                outermost_config_dir(&config_paths, &self.storage_paths().conductor_dir);
            (unified, config_fingerprints, outermost_dir)
        };

        let client = match self.ensure_actor_client(Some(&unified)).await {
            Ok(client) => client,
            Err(error) => {
                finish_overall(true, false);
                return Err(error);
            }
        };
        // One state-mutating operation at a time: the run replaces the recorded
        // instances wholesale, so a pass that snapshot the state underneath it
        // would write its snapshot back over the run's records.
        let waiting = ForegroundWaiter::enter(&self.foreground_waiters);
        let gate = self.state_gate.lock().await;
        drop(waiting);
        let _gate = gate;
        let fresh_state =
            match load_state_only_async(&*self.cas, self.storage_paths(), &self.runtime_gate).await
            {
                Ok(value) => value,
                Err(error) => {
                    finish_overall(true, false);
                    return Err(error);
                }
            };
        // Hand the merged configuration to the background maintenance pass,
        // which needs the same document and would otherwise evaluate it again
        // from the files. The fingerprints make the handoff a content decision:
        // the pass re-reads them under the gate and reloads on any difference.
        *self.last_run_config.lock().expect("last run config lock") = Some(CachedUnifiedConfig {
            unified: unified.clone(),
            fingerprints: config_fingerprints,
        });
        // The run directory is allocated before the workflow starts: a caller
        // can announce it, and one that supplies none gets it here so a
        // successful run always reports where its outputs live. An allocation
        // failure is a warning, never a failed run.
        let (prepared_run, allocation_warning) =
            self.take_or_prepare_step_outputs_run(&mut options, &unified, &outermost_dir);
        // Seed the in-memory state from the freshly loaded file state when no
        // session state exists yet, so the actor receives the latest cached
        // instances from disk.
        {
            let mut guard = self.state.lock().expect("state lock");
            if guard.tool_call_instances.is_empty() {
                *guard = fresh_state;
            }
        }
        // Take the persisted state (or default if empty) so the actor
        // receives the latest cached instances from the previous run.
        let state = {
            let mut guard = self.state.lock().expect("state lock");
            if guard.tool_call_instances.is_empty() {
                ConductorState::default()
            } else {
                std::mem::take(&mut *guard)
            }
        };
        // The resolved policy and export root are read before the config and
        // outermost dir are moved into the actor.
        let step_output_policy = unified.runtime.conductor.step_outputs.clone();
        let step_outputs_root = Self::resolve_step_outputs_root_from_runtime(
            &unified.runtime,
            &outermost_dir,
            &self.storage_paths,
        );
        let (mut summary, mut updated_state) = match client
            .run_workflow(
                workflow_name,
                options,
                unified,
                state,
                outermost_dir.clone(),
                self.instance_key_mode.clone(),
            )
            .await
        {
            Ok(value) => value,
            Err(error) => {
                finish_overall(true, false);
                if let Some(warning) = allocation_warning.as_deref() {
                    crate::diagnostics::emit_warning(diagnostic_sink.as_ref(), warning);
                }
                return Err(error);
            }
        };
        // The run started from the state file, which may predate this boot's
        // secret and carry a null verifier. The boot's resolution is the one
        // that matches the mode used for this run's keys, so it is authoritative
        // for every state this facade publishes.
        updated_state.instance_key_secret_verifier = self.boot_verifier;
        *self.state.lock().expect("state lock") = updated_state.clone();
        // Persist state after each run so later sessions resume from disk.
        // The overall bar finishes exactly here: green only when the run had
        // no failed step and the state save succeeded, red otherwise.
        if let Err(error) =
            save_state_file_gated(self.storage_paths(), &updated_state, &self.runtime_gate).await
        {
            finish_overall(true, false);
            if let Some(warning) = allocation_warning.as_deref() {
                crate::diagnostics::emit_warning(diagnostic_sink.as_ref(), warning);
            }
            return Err(error);
        }
        // Step outputs are conductor-owned: written here, after the run's
        // state is durable, so a manifest never names an instance the state
        // file does not. Nothing in the export can fail the workflow: write
        // and prune problems are warnings on the summary.
        let workflow_names = [workflow_name.to_string()];
        let outcome = crate::outputs::export_step_outputs(
            &*self.cas,
            &step_outputs_root,
            &updated_state,
            &workflow_names,
            crate::outputs::ExportWork::of_run(&summary),
            step_output_policy,
            prepared_run.as_ref(),
        )
        .await;
        summary.step_outputs_dir = outcome.dir;
        summary.warnings.extend(outcome.warnings);
        summary.warnings.extend(allocation_warning);
        summary.elapsed = run_started.elapsed();
        finish_overall(
            summary.failed_steps + summary.blocked_steps > 0,
            !summary.warnings.is_empty(),
        );
        for warning in &summary.warnings {
            crate::diagnostics::emit_warning(diagnostic_sink.as_ref(), warning);
        }
        if summary.failed_steps + summary.blocked_steps > 0 {
            crate::diagnostics::emit_workflow_failure(
                diagnostic_sink.as_ref(),
                workflow_name,
                &summary,
                failure_context,
            );
        }
        crate::api::emit_workflow_run_summary_line(summary_sink.as_ref(), &summary);
        Ok(summary)
    }

    /// Returns a snapshot of runtime diagnostics.
    ///
    /// # Errors
    ///
    /// Returns an error when the actor is unreachable.
    pub async fn get_runtime_diagnostics(&self) -> Result<RuntimeDiagnostics, ConductorError> {
        let client = self.ensure_actor_client(None).await?;
        client.runtime_diagnostics().await
    }

    /// Loads persisted conductor state from disk into the in-memory mutex when
    /// it is still empty, migrating v1 envelopes through CAS when needed.
    ///
    /// # Errors
    ///
    /// Returns an error when the state file cannot be read or migration fails.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    pub async fn ensure_persisted_state_loaded(&self) -> Result<(), ConductorError> {
        if self.state.lock().expect("state lock").tool_call_instances.is_empty()
            && let Some(state) =
                load_state_file_async(&*self.cas, self.storage_paths(), Some(&self.runtime_gate))
                    .await?
        {
            *self.state.lock().expect("state lock") = state;
        }
        Ok(())
    }

    /// Returns the current orchestration state (from in-memory persistence).
    ///
    /// Call [`Self::ensure_persisted_state_loaded`] before this when the conductor
    /// may need to read or migrate a v1 state file from disk.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns the in-memory orchestration state clone.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    pub fn get_state(&self) -> Result<ConductorState, ConductorError> {
        Ok(self.state.lock().expect("state lock").clone())
    }

    /// Replaces the persisted orchestration state.
    ///
    /// # Errors
    ///
    /// Currently infallible.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    pub fn replace_resolved_state(&self, new_state: ConductorState) -> Result<(), ConductorError> {
        *self.state.lock().expect("state lock") = new_state;
        Ok(())
    }

    /// Marks every recorded instance that served one of `steps` as not to be
    /// reused, and persists the state.
    ///
    /// This is the programmatic half of `conductor state invalidate-tool-call`,
    /// scoped by step rather than by instance key: the caller knows which steps
    /// it wants re-run, and the keys are content-derived — a caller cannot name
    /// an instance it has not already found. An instance is selected when any of
    /// the step refs it has served is in `steps`.
    ///
    /// A ref names a workflow as well as a step id, so marking one workflow's
    /// step leaves a same-named step of another workflow alone. That matters
    /// because step ids are unique only inside their workflow: mediapm names each
    /// step after its media, and nothing stops two documents from reusing a step
    /// id, so a bare-id match would mark work the caller never named.
    ///
    /// An instance that already carries a marker keeps the timestamp it has: the
    /// field says since when the bytes have been marked, so re-marking must not
    /// restart that clock.
    ///
    /// # Errors
    ///
    /// Returns an error when the persisted state cannot be loaded, or when the
    /// updated state cannot be written. A write failure leaves the in-memory
    /// state untouched, so the two never disagree about what was saved.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    pub async fn invalidate_instances_for_steps(
        &self,
        steps: &BTreeSet<StepRef>,
    ) -> Result<InstanceMarkerCounts, ConductorError> {
        self.set_instances_marker(steps, true).await
    }

    /// Clears the invalidation marker from every instance that served one of
    /// `steps`, and persists the state.
    ///
    /// The undo of [`Self::invalidate_instances_for_steps`]. Clearing a marker
    /// that is not there is counted, not an error: the caller asked for a state
    /// the record is already in.
    ///
    /// # Errors
    ///
    /// Returns an error when the persisted state cannot be loaded, or when the
    /// updated state cannot be written.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    pub async fn revalidate_instances_for_steps(
        &self,
        steps: &BTreeSet<StepRef>,
    ) -> Result<InstanceMarkerCounts, ConductorError> {
        self.set_instances_marker(steps, false).await
    }

    /// Applies one marker request to the recorded instances of `steps`.
    ///
    /// The state is loaded from disk first, because the caller may be the first
    /// thing the process does, and written back before the in-memory snapshot is
    /// replaced, because a failed write must not leave the process holding an
    /// edit the file does not have.
    ///
    /// # Errors
    ///
    /// Returns an error when the state cannot be loaded or written.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    async fn set_instances_marker(
        &self,
        steps: &BTreeSet<StepRef>,
        invalidated: bool,
    ) -> Result<InstanceMarkerCounts, ConductorError> {
        self.update_state(|state| {
            let mut counts = InstanceMarkerCounts::default();
            for instance in state.tool_call_instances.values_mut() {
                if instance.step_ids_nk.is_disjoint(steps) {
                    continue;
                }
                let already_set = instance.invalidated_at_nk.is_some() == invalidated;
                if already_set {
                    counts.unchanged += 1;
                    continue;
                }
                instance.invalidated_at_nk =
                    if invalidated { Some(mediapm_utils::Timestamp::now()) } else { None };
                counts.changed += 1;
            }
            Ok(counts)
        })
        .await
    }

    /// Reads the persisted state, applies `edit`, and publishes the result.
    ///
    /// The one path for an edit that is not a workflow run: load from disk first
    /// (the caller may be the first thing the process does), hand the loaded
    /// snapshot to `edit`, save it, then replace the in-memory snapshot. The
    /// order is durable-first, so a failed write never leaves the process holding
    /// an edit the file does not have.
    ///
    /// Runs under [`Self::state_gate`], because an edit that only writes when it
    /// changed something is exactly what a concurrent pass can undo: the pass
    /// would write back the snapshot it read before the edit landed.
    ///
    /// # Errors
    ///
    /// Returns an error when the state cannot be loaded, `edit` fails, or the
    /// result cannot be written.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    pub(crate) async fn update_state<T, F>(&self, edit: F) -> Result<T, ConductorError>
    where
        F: FnOnce(&mut ConductorState) -> Result<T, ConductorError>,
    {
        let waiting = ForegroundWaiter::enter(&self.foreground_waiters);
        let gate = self.state_gate.lock().await;
        drop(waiting);
        let _gate = gate;
        self.ensure_persisted_state_loaded().await?;
        let mut state = self.get_state()?;
        let outcome = edit(&mut state)?;
        self.save_state(&state).await?;
        self.replace_resolved_state(state)?;
        Ok(outcome)
    }

    /// Adds a tool configuration to the first available config document.
    ///
    /// Loads the first user config document found in `conductor_dir`, appends
    /// a managed tool spec, and persists the document.  If no config document
    /// exists yet, creates `conductor.ncl` as the initial document.
    ///
    /// The legacy `config.ncl` name is still read and updated when it is the
    /// document a project already has, but it is never created: `conductor.ncl`
    /// is the canonical user document, and a new file is always that name. A
    /// generated document (`*.generated.ncl`) is machine-owned and never a
    /// tool-edit target.
    ///
    /// Every content-map hash the imported tool names is declared in that
    /// document's `external_data`, because encoding refuses a document that
    /// names an undeclared hash. An entry that is already declared keeps its
    /// description and save policy.
    ///
    /// Before adding, validates that the tool name does not conflict with any
    /// existing tool across ALL config documents (merged view), not just the
    /// target file.
    ///
    /// This method cannot express a builtin with `env_vars`: the kind it
    /// builds is always [`ToolKindSpec::Executable`](crate::ToolKindSpec::Executable)
    /// — `executable` only fills `command` (`None` becomes an empty command,
    /// still `Executable`) and `content_map` carries no environment — so a
    /// check here for a builtin declaring `env_vars` would be unreachable.
    /// The shape is refused where such a document would be read instead —
    /// at load, by `RejectBuiltinEnvVarsV4` on the envelope's `tools` field
    /// (see the `ToolConfigV1.env_vars_ck` notes in `config/versions/`).
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Workflow`] when the tool already exists in
    /// any config document, or wraps any I/O / Nickel evaluation error.
    pub fn add_tool_config(
        &self,
        name: &str,
        executable: Option<&str>,
        content_map: BTreeMap<String, String>,
    ) -> Result<(), ConductorError> {
        let config_dir = &self.storage_paths.conductor_dir;
        // Pick the first user config file, or create conductor.ncl.
        let config_path = find_first_config(config_dir)
            .unwrap_or_else(|| config_dir.join(CONDUCTOR_USER_DOCUMENT_NAME));

        // Check for duplicate tool name across ALL existing configs (merged view).
        let config_paths = discover_config_paths(self.storage_paths())?;
        // The merged save policy per hash, so a declaration this import adds
        // agrees with what another document already states instead of
        // conflicting with it at equal rank.
        let mut merged_save_modes = BTreeMap::new();
        if !config_paths.is_empty() {
            let merged = versions::merge_document_sources(&config_paths)?;
            if merged.tools.value().contains_key(name) {
                return Err(ConductorError::Workflow(format!(
                    "tool '{name}' already exists in a config document"
                )));
            }
            merged_save_modes = merged
                .external_data
                .value()
                .iter()
                .map(|(hash, entry)| (*hash, *entry.save_mode.value()))
                .collect();
        }

        let mut doc = if config_path.exists() {
            crate::cli_document_io::load_document(&config_path)?
        } else {
            NickelDocument::default()
        };

        let tool = crate::config::ToolSpec {
            version: mediapm_utils::Value::Resolved::Default(None),
            kind: crate::config::ToolKindSpec::Executable {
                command: executable.map_or(vec![], |cmd| vec![cmd.to_string()]),
                env_vars: BTreeMap::new(),
                success_codes: vec![0],
            },
            name: name.to_string(),
            inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
            default_inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
            outputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
            runtime: mediapm_utils::Value::Resolved::Explicit(crate::config::ToolRuntime {
                content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
                // A tool added through the API stages its payload by copying the
                // content map, which is the strategy that needs no payload
                // root: this method is given none.
                payload_staging: mediapm_utils::Value::Resolved::Explicit(
                    crate::config::ConfigPayloadStaging::Copy,
                ),
                ..crate::config::ToolRuntime::default()
            }),
        };
        let mut tools = doc.tools.into_value();
        tools.insert(name.to_string(), tool);
        doc.tools = mediapm_utils::Value::Resolved::Explicit(tools);
        // Declare every content-map hash this import writes. Encoding refuses a
        // document whose content map names an undeclared hash, so an import into
        // a document that declared none could never be saved. The declaration
        // copies the merged save policy when another document already states
        // one, and `or_insert` keeps an entry this document already declared, so
        // the import neither replaces a policy nor contradicts one at equal
        // rank.
        let imported_hashes: Vec<Hash> = doc
            .tools
            .value()
            .get(name)
            .into_iter()
            .flat_map(|spec| spec.runtime.value().content_map.value().values())
            .filter_map(|value| value.parse::<Hash>().ok())
            .collect();
        let mut external_data = doc.external_data.into_value();
        for hash in imported_hashes {
            let save_mode = merged_save_modes.get(&hash).copied().unwrap_or(OutputSaveMode::Saved);
            external_data.entry(hash).or_insert(ExternalDataEntry {
                description: mediapm_utils::Value::Resolved::Default(None),
                save_mode: mediapm_utils::Value::Resolved::Default(save_mode),
            });
        }
        doc.external_data = mediapm_utils::Value::Resolved::Explicit(external_data);
        crate::cli_document_io::save_document(&config_path, &doc)
    }

    /// Removes external data by hash.
    ///
    /// # Errors
    ///
    /// Delegates to the CAS store.
    pub async fn remove_external_data(&self, hash: &Hash) -> Result<(), ConductorError> {
        Ok(self.cas.delete(*hash).await?)
    }

    /// Removes a tool configuration from the first config document.
    ///
    /// Loads the first user config document found in `conductor_dir`, removes
    /// all matching tool specs by name, and persists the document. The
    /// declarations the removed tool's content map owned are retired with it,
    /// unless another tool, command part, step input, or default input in the
    /// document still names the hash: a shared hash keeps its entry.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Workflow`] when the tool is not found, or
    /// wraps any I/O / Nickel evaluation error.
    pub fn remove_tool_config(&self, name: &str, _metadata: bool) -> Result<(), ConductorError> {
        let config_dir = &self.storage_paths.conductor_dir;
        let config_path = find_first_config(config_dir).ok_or_else(|| {
            ConductorError::Workflow("no config document found to remove from".to_string())
        })?;

        let mut doc = crate::cli_document_io::load_document(&config_path)?;
        let mut tools = doc.tools.into_value();
        let Some(removed) = tools.remove(name) else {
            return Err(ConductorError::Workflow(format!("tool '{name}' not found in config")));
        };
        doc.tools = mediapm_utils::Value::Resolved::Explicit(tools);
        // An import declares what its content map writes (`add_tool_config`),
        // so a removal retires those declarations. The document is the judge of
        // sharing: a hash another tool, command, or step still names stays.
        let owned: BTreeSet<Hash> = removed
            .runtime
            .value()
            .content_map
            .value()
            .values()
            .filter_map(|value| value.parse::<Hash>().ok())
            .collect();
        let retired: Vec<Hash> =
            owned.into_iter().filter(|hash| !doc.names_external_data_hash(*hash)).collect();
        let mut external_data = doc.external_data.into_value();
        for hash in retired {
            external_data.remove(&hash);
        }
        doc.external_data = mediapm_utils::Value::Resolved::Explicit(external_data);
        crate::cli_document_io::save_document(&config_path, &doc)
    }

    /// Runs a managed tool with passthrough arguments.
    ///
    /// Loads the merged unified config, looks up the tool by name, and
    /// executes the configured process command with the supplied arguments.
    /// The child environment is whitelisted to the tool's resolved
    /// `execution_env_vars` through the same spawn helper the step worker uses,
    /// so a literal or an inherited name reaches this child exactly as it
    /// reaches a step's child and nothing ambient leaks through.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Workflow`] when the tool is not found, the
    /// tool has no process spec (builtins cannot be run passthrough), or
    /// the subprocess fails.
    pub async fn run_tool_passthrough(
        &self,
        tool: &str,
        args: &[String],
    ) -> Result<i32, ConductorError> {
        let unified = load_unified_config(self.storage_paths())?;

        let tool_spec = unified.tools.get(tool).ok_or_else(|| {
            ConductorError::Workflow(format!("tool '{tool}' not found in unified config"))
        })?;

        let Some((cmd, cmd_args)) = tool_spec.command_parts.split_first() else {
            return Err(ConductorError::Workflow(format!(
                "tool '{tool}' has no executable process (cannot run passthrough)"
            )));
        };

        let mut command = tokio::process::Command::new(cmd);
        command.args(cmd_args).args(args);
        set_child_environment(&mut command, &tool_spec.execution_env_vars);
        let status = command
            .status()
            .await
            .map_err(|e| ConductorError::Workflow(format!("failed to run tool '{tool}': {e}")))?;

        Ok(status.code().unwrap_or(-1))
    }

    /// Runs a CAS CLI command with passthrough arguments.
    ///
    /// Locates the `mediapm-cas` binary (same directory as the conductor
    /// binary, then PATH) and invokes it as a subprocess with all supplied
    /// arguments forwarded verbatim. The child environment is whitelisted to
    /// the host platform's configured inherited names, because the CAS CLI has
    /// no tool spec and still needs names such as `HOME` and `XDG_*` for its
    /// store defaults.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Workflow`] when the CAS binary cannot be
    /// found or the subprocess fails.
    pub async fn run_cas_passthrough(&self, args: &[String]) -> Result<i32, ConductorError> {
        let cas_binary = find_cas_binary().ok_or_else(|| {
            ConductorError::Workflow("could not locate 'mediapm-cas' binary".to_string())
        })?;

        let unified = load_unified_config(self.storage_paths())?;
        let platform_key = crate::config::host_platform_inherited_env_var_key();
        let inherited_names = unified
            .runtime
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .env_names_for(platform_key)
            .cloned()
            .unwrap_or_else(|| {
                crate::config::default_platform_inherited_env_var_names(platform_key)
                    .iter()
                    .map(|&name| name.to_string())
                    .collect()
            });
        let name_refs: Vec<&str> = inherited_names.iter().map(String::as_str).collect();
        let pairs = mediapm_utils::child_env::host_env_pairs(&name_refs);

        let mut command = tokio::process::Command::new(&cas_binary);
        command.args(args);
        command.env_clear();
        for (name, value) in &pairs {
            command.env(name, value);
        }
        let status = command
            .status()
            .await
            .map_err(|e| ConductorError::Workflow(format!("failed to run CAS CLI: {e}")))?;

        Ok(status.code().unwrap_or(-1))
    }

    /// Exports configuration schemas to a directory.
    ///
    /// Writes the embedded Nickel contract sources — the registry `mod.ncl` and
    /// every version file it imports — and the conductor-owned JSON schemas
    /// (including CAS-owned metadata schemas) into `output`, creating it if
    /// necessary.
    ///
    /// A reader of the directory therefore sees exactly the sources this build
    /// evaluates a document against, and the directory evaluates on its own.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Io`] when the output directory cannot be
    /// created or schema files cannot be written.
    pub fn export_schemas(&self, output: &Path) -> Result<(), ConductorError> {
        crate::schema_export::export_config_contracts(output)
    }

    /// Runs garbage collection on the orchestration state and CAS.
    ///
    /// CONDUCTOR GC — distinct from CAS GC.  Runs the full three-phase cycle:
    /// instance reachability pruning, CAS orphan reclamation, and CAS metadata
    /// maintenance.
    ///
    /// The report says what the pass decided, not only what it counted: a pass
    /// that refused to walk reports zero instances for want of a judgement,
    /// while a pass over an empty library reports zero for want of a library.
    /// The caller prints which happened, because the counts cannot say.
    ///
    /// Which instances survive is decided inside the pass, from the seeds each
    /// successful run recorded and the input edges their records name.  A
    /// caller cannot supply a key set: the only caller that ever did passed an
    /// empty one, which would have made every sweep a full wipe.
    ///
    /// The pass deletes the blobs of every instance it evicts, so its result is
    /// written to the state file before this returns: the eviction is the only
    /// record that those bytes are gone, and a later process reads the file.
    ///
    /// The pass starts from the state on disk, not from the empty snapshot a
    /// fresh facade was built with. Starting the actor also starts the
    /// background sweep, and a pass that snapshotted that empty state would
    /// declare every seeded workflow unrun and reclaim its blobs.
    ///
    /// # Errors
    ///
    /// Delegates to the conductor actor, and to the state-file write.
    ///
    /// This is the full cycle, which includes deleting every CAS blob no record
    /// names. It assumes the caller chose the moment: an operator running
    /// `conductor gc` asserts that nothing is in flight, which is why this path
    /// is not the one the background loop runs — a timer cannot assert that, and
    /// a store shared with an application holds bytes that are staged and not
    /// yet recorded.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory orchestration state mutex is poisoned.
    pub async fn run_gc(&self) -> Result<crate::gc::ConductorGcReport, ConductorError> {
        ensure_runtime_root(&self.storage_paths, &self.runtime_gate).await?;
        let unified = load_unified_config(self.storage_paths())?;
        let client = self.ensure_actor_client(Some(&unified)).await?;
        let waiting = ForegroundWaiter::enter(&self.foreground_waiters);
        let gate = self.state_gate.lock().await;
        drop(waiting);
        let _gate = gate;
        self.ensure_persisted_state_loaded().await?;
        let state = self.state.lock().expect("state lock").clone();
        let ttl_seconds = *unified.runtime.conductor.instance_ttl_seconds.value();
        let (mut new_state, report) = client.run_gc(state, unified, ttl_seconds).await?;
        // A state file written by an earlier boot can carry no verifier. The
        // boot that resolved this facade's key mode is the one whose verifier
        // matches the keys this pass and the next run write.
        new_state.instance_key_secret_verifier = self.boot_verifier;
        self.save_state(&new_state).await?;
        *self.state.lock().expect("state lock") = new_state;
        Ok(report)
    }

    /// Writes one state snapshot to the configured state file.
    ///
    /// The single saver: the workflow run, the GC pass, the background loop, and
    /// the marker commands all publish state through it, so the on-disk shape and
    /// the way it is replaced cannot diverge between them.
    ///
    /// # Errors
    ///
    /// Returns an error when the state cannot be encoded or written.
    pub(crate) async fn save_state(&self, state: &ConductorState) -> Result<(), ConductorError> {
        ensure_runtime_root(self.storage_paths(), &self.runtime_gate).await?;
        save_state_file_gated(self.storage_paths(), state, &self.runtime_gate).await
    }

    /// Returns the merged unified configuration (compiled view).
    ///
    /// This is the same merged document that [`Self::run_workflow`] produces.
    ///
    /// # Errors
    ///
    /// Delegates to [`load_unified_config`].
    ///
    /// The `cli` feature's document-printing subcommands are its only
    /// consumers, so it is compiled with that feature rather than left dead in
    /// a build without it.
    #[cfg(feature = "cli")]
    pub(crate) fn get_unified_config(&self) -> Result<UnifiedNickelDocument, ConductorError> {
        load_unified_config(self.storage_paths())
    }

    /// Deterministically stops the conductor actor and the background
    /// maintenance task, releasing every resource they hold: the step-worker
    /// pool, the coordinator's CAS clone, and the maintenance loop's own.
    ///
    /// Awaited, this guarantees no background pass is running and the
    /// underlying CAS handle is no longer referenced by the actor, so a
    /// filesystem-backed CAS can be reopened by a later instance. The runtime
    /// gate closes last, even when the actor stop fails: a foreground entry
    /// point reached through this facade can no longer create a directory
    /// entry after shutdown returns. The runtime tmp tree is then removed.
    /// It is safe to call when neither was started (for example, config-only
    /// usage).
    ///
    /// When the actor's `Shutdown` RPC itself times out, the actor is still
    /// executing the run the caller abandoned, so this cancels that run's step
    /// work and waits for the actor to stop before removing the tree: a step
    /// child holds its sandbox as its working directory, and removing the tree
    /// under it leaves the directory behind on Windows. The RPC failure is
    /// still what the caller reads; the cleanup outcome is folded in as usual.
    ///
    /// # Errors
    ///
    /// Returns an error when the shutdown RPC, the bounded actor stop wait,
    /// or the runtime tmp tree removal fails.
    pub async fn shutdown(&self) -> Result<(), ShutdownError> {
        // A poisoned slot is recovered, not panicked on: a panic while a
        // previous holder had it locked must not turn a command's already
        // decided exit code into 101. The slot is one `Option`, so the value
        // behind the poison is still well formed.
        let guard = match self.background_maintenance.lock() {
            Ok(mut slot) => slot.take(),
            Err(poisoned) => {
                tracing::warn!(
                    "background maintenance lock was poisoned; recovering the guard slot"
                );
                poisoned.into_inner().take()
            }
        };
        if let Some(guard) = guard {
            guard.shutdown().await;
        }
        let shutdown_result = match self.actor_client.get() {
            Some(client) => client.shutdown().await,
            None => Ok(()),
        };
        let shutdown_result = match shutdown_result {
            Ok(()) => Ok(()),
            Err(error) => {
                // The RPC budget expired first: the actor is still executing
                // the run the caller gave up on, and its step children hold
                // sandboxes under the tree removed below. Cancelling that work
                // and waiting for the actor to go keeps the removal from
                // racing a live child, which leaves the tree behind on
                // Windows. The caller's diagnostic stays the RPC failure;
                // cleanup is folded in below.
                self.step_cancellation.cancel();
                if let Some(client) = self.actor_client.get() {
                    client.stop_after_failed_shutdown().await;
                }
                Err(error)
            }
        };
        self.runtime_gate.close();
        // Closing the gate waits for in-flight sandboxes and refuses later
        // ones, so nothing can recreate the tree while it is removed. A
        // facade that never ran a workflow still owns this directory.
        let tmp_result = crate::orchestration::step_worker::sandbox::remove_runtime_tmp_dir(
            &self.storage_paths.conductor_tmp_dir,
        )
        .await;
        match ShutdownError::from_steps(shutdown_result, tmp_result) {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

// ---------------------------------------------------------------------------
// ConductorApi trait implementation
// ---------------------------------------------------------------------------

impl<C: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static> ConductorApi<C>
    for Conductor<C>
{
    fn run_workflow_with_options(
        &self,
        workflow_name: &str,
        options: RunWorkflowOptions,
    ) -> impl std::future::Future<Output = Result<RunSummary, ConductorError>> + Send {
        let wf = workflow_name.to_owned();
        async move { self.run_workflow(&wf, options).await }
    }

    #[expect(
        clippy::manual_async_fn,
        reason = "ConductorApi requires `fn -> impl Future + Send`; async fn is not compatible with this trait signature"
    )]
    fn get_runtime_diagnostics(
        &self,
    ) -> impl std::future::Future<Output = Result<RuntimeDiagnostics, ConductorError>> + Send {
        async move { self.get_runtime_diagnostics().await }
    }
}

// ---------------------------------------------------------------------------
// Loading / saving helpers
// ---------------------------------------------------------------------------

/// Test-only probe into the background maintenance loop.
///
/// The loop's production observables are the GC epoch it publishes after a
/// completed pass and the state file it writes, and neither can prove that no
/// pass *started* before a run or that `shutdown` joined the task. Tests
/// synchronize on this probe instead of sleeping on the wall clock.
#[cfg(test)]
#[derive(Default)]
struct MaintenanceProbe {
    /// Passes the loop has started.
    passes: std::sync::atomic::AtomicUsize,
    /// Notified once, when the first pass reaches its wait.
    waiting: Notify,
    /// Notified at the start of every pass.
    started: Notify,
    /// Passes that reused the last run's merged configuration.
    config_reuses: std::sync::atomic::AtomicUsize,
    /// Set when the loop task is dropped.
    stopped: AtomicBool,
    /// Whether the next pass holds itself open for an interval test.
    pass_gate_armed: AtomicBool,
    /// Notified when a pass has entered its held section.
    pass_gate_entered: Notify,
    /// Releases a pass held in its held section.
    pass_gate_release: Notify,
    /// Passes that returned.
    completed: std::sync::atomic::AtomicUsize,
    /// Notified when a pass returns.
    completed_notify: Notify,
}

#[cfg(test)]
impl MaintenanceProbe {
    /// Records a pass starting, after any first-pass wait.
    fn record_pass(&self) {
        self.passes.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
    }

    /// Records a pass that reused the last run's merged configuration.
    fn record_config_reuse(&self) {
        self.config_reuses.fetch_add(1, Ordering::SeqCst);
    }

    /// Makes the next pass hold itself open until [`Self::release_pass_gate`].
    ///
    /// Interval tests need a pass that spans virtual time: only then does
    /// "interval after completion" differ from "interval after start".
    fn arm_pass_gate(&self) {
        self.pass_gate_armed.store(true, Ordering::SeqCst);
    }

    /// Holds the pass open when a test armed the gate.
    async fn hold_if_armed(&self) {
        if self.pass_gate_armed.swap(false, Ordering::SeqCst) {
            self.pass_gate_entered.notify_one();
            self.pass_gate_release.notified().await;
        }
    }

    /// Releases a pass held by [`Self::hold_if_armed`].
    fn release_pass_gate(&self) {
        self.pass_gate_release.notify_one();
    }

    /// Records a pass returning.
    fn record_completed(&self) {
        self.completed.fetch_add(1, Ordering::SeqCst);
        self.completed_notify.notify_one();
    }
}

/// Marks [`MaintenanceProbe::stopped`] when the maintenance task is dropped.
#[cfg(test)]
struct MaintenanceProbeDrop(Arc<MaintenanceProbe>);

#[cfg(test)]
impl Drop for MaintenanceProbeDrop {
    fn drop(&mut self) {
        self.0.stopped.store(true, Ordering::SeqCst);
    }
}

/// How one background maintenance pass ended.
enum MaintenancePassOutcome {
    /// Both state phases completed and the state was published.
    Completed {
        /// Whether the pass reused the last run's merged configuration.
        config_reused: bool,
    },
    /// The pass stopped at a safe boundary and saved its resume point.
    Paused,
}

/// Runs one background maintenance pass and publishes its result.
///
/// The pass owns conductor state GC only, [`crate::gc::run_conductor_state_gc`]:
/// instance eviction decided by the recorded seeds, orphan reclamation, and the
/// state save that publishes them. The coordinator runs no sweep of its own:
/// two concurrent sweeps would race. CAS maintenance is the CAS store's own
/// loop's work; this pass never runs it while holding `state_gate` (the caller
/// wakes that loop after the gate is released). It may delete payload bytes,
/// and what makes that safe on a timer is the document: every hash a document
/// names is declared in `external_data` (enforced at load by
/// `NickelDocument::validate_external_data_invariant`) and every byte a run
/// produced is a recorded instance output, so the root set names what the store
/// holds for both the conductor and the application sharing it. The result is
/// saved before the in-memory snapshot is replaced: the evictions and deletions
/// it made are what the next process must read, and the file is where it reads
/// them.
///
/// The config is resolved after the gate is taken, immediately before the
/// cycle that acts on it. The root set comes from that document, so a document
/// read before the gate could be one a concurrent reconcile has already
/// replaced: the pass would then delete bytes a newer declaration names.
/// Holding the gate across the read is what keeps the pass acting on the
/// document it decided from. The last run's merge is reused only when every
/// source file still holds the bytes it was merged from
/// ([`unified_config_for_pass`]); a changed document is evaluated again. A
/// reconcile is not itself gated, so the two can still interleave between the
/// read and the reclamation; an application that declares a hash and stages
/// its bytes under that declaration is not affected by the gap.
///
/// The pass pauses cooperatively: between work units it checks the cancellation
/// flag and whether a foreground operation is waiting for `state_gate`, and on
/// either it publishes the state and the cursor, releases the gate, and returns
/// [`MaintenancePassOutcome::Paused`]. The next pass resumes from the cursor.
///
/// An empty in-memory snapshot is filled from the file first. A facade whose
/// actor was spawned for something other than a workflow run has never loaded
/// the state, and passing its empty snapshot would write it over the records on
/// disk.
///
/// The gate, resume point, and cooperation flags one pass works under.
///
/// Grouped so a pass takes one control value instead of five independent
/// references that a caller could mix up.
struct PassControl<'a> {
    /// Serializes a pass against foreground state writes.
    gate: &'a tokio::sync::Mutex<()>,
    /// Serializes file writes under the runtime root.
    runtime_gate: &'a Arc<DirGate>,
    /// Where the resume point is persisted.
    cursor_path: &'a Path,
    /// Foreground operations queued for the gate.
    foreground: &'a std::sync::atomic::AtomicUsize,
    /// Set when the loop is shutting down.
    cancelled: &'a AtomicBool,
}

/// # Errors
///
/// Returns a config, state-load, GC, or write error. The caller logs it and
/// waits for the next interval; maintenance never fails a workflow.
async fn maintenance_pass<C>(
    cas: &C,
    paths: &RuntimeStoragePaths,
    state: &std::sync::Mutex<ConductorState>,
    cached_config: &std::sync::Mutex<Option<CachedUnifiedConfig>>,
    control: PassControl<'_>,
) -> Result<(MaintenancePassOutcome, u64), ConductorError>
where
    C: CasApi + CasMaintenanceApi,
{
    let PassControl { gate, runtime_gate, cursor_path, foreground, cancelled } = control;
    let _gate = gate.lock().await;
    let config_paths = discover_config_paths(paths)?;
    let (unified, config_reused) = unified_config_for_pass(&config_paths, cached_config)?;
    let maintenance_interval_seconds =
        *unified.runtime.conductor.maintenance_interval_seconds.value();
    let mut snapshot = state.lock().expect("state lock").clone();
    if snapshot.tool_call_instances.is_empty()
        && let Some(persisted) = load_state_file_async(cas, paths, Some(runtime_gate)).await?
    {
        snapshot = persisted;
    }
    let mut cursor = crate::maintenance::load_cursor(cursor_path);
    if cursor
        .as_ref()
        .is_some_and(|cursor| cursor.phase == crate::maintenance::MaintenancePhase::Orphans)
        && !paths.state_file_path.exists()
    {
        // Phase 2 resumes on the strength of phase 1's saved state. Without
        // that checkpoint the cursor would skip phase 1 and reclaim against an
        // empty account, so it is ignored as if it were corrupt.
        tracing::warn!(
            "ignoring conductor maintenance cursor at {}: no state checkpoint to resume from",
            cursor_path.display()
        );
        cursor = None;
    }
    let stop = || cancelled.load(Ordering::Relaxed) || foreground.load(Ordering::SeqCst) > 0;
    let outcome = crate::gc::run_conductor_state_gc(
        cas,
        &mut snapshot,
        &unified,
        *unified.runtime.conductor.instance_ttl_seconds.value(),
        cursor.as_ref(),
        stop,
    )
    .await?;
    // Publish the state before a cursor that points into it: a crash between
    // the two leaves a cursor behind the state, which only repeats work.
    save_state_file_gated(paths, &snapshot, runtime_gate).await?;
    *state.lock().expect("state lock") = snapshot;
    match outcome {
        crate::gc::StateGcOutcome::Completed(_) => {
            if let Err(error) = crate::maintenance::clear_cursor(cursor_path, runtime_gate).await {
                tracing::warn!("could not clear conductor maintenance cursor: {error}");
            }
            Ok((MaintenancePassOutcome::Completed { config_reused }, maintenance_interval_seconds))
        }
        crate::gc::StateGcOutcome::Paused { cursor } => {
            let schema_ref = Some(mediapm_utils::path::relative_json_ref(
                cursor_path,
                &paths.conductor_schemas_dir.join("conductor-maintenance").join("v1.schema.json"),
            ));
            if let Err(error) =
                crate::maintenance::save_cursor(cursor_path, runtime_gate, &cursor, schema_ref)
                    .await
            {
                tracing::warn!("could not save conductor maintenance cursor: {error}");
            }
            Ok((MaintenancePassOutcome::Paused, maintenance_interval_seconds))
        }
    }
}

/// Loads the merged unified configuration (no state file read).
fn load_unified_config(
    storage_paths: &RuntimeStoragePaths,
) -> Result<UnifiedNickelDocument, ConductorError> {
    load_unified_config_from_paths(&discover_config_paths(storage_paths)?)
}

/// A merged configuration with the source fingerprints it was merged from.
///
/// A writer that changes a source after the fingerprints were taken but before
/// the merge reads it leaves the cached pair describing neither state; the next
/// pass sees the new bytes and reloads, so the window is one pass long. It is
/// the same residual class as the ungated reconcile window documented on
/// [`maintenance_pass`].
struct CachedUnifiedConfig {
    /// The merged document a run loaded.
    unified: UnifiedNickelDocument,
    /// Hash of each source file's bytes at merge time, in discovery order.
    /// `None` means the path did not exist.
    fingerprints: Vec<(PathBuf, Option<blake3::Hash>)>,
}

/// Hashes every configuration source, so a merged document can be reused only
/// while the files still hold the bytes it was merged from.
///
/// A path that no longer exists is `None` rather than an error: it differs from
/// any cached hash and forces a reload, which is where a missing file is judged.
///
/// # Errors
///
/// Returns [`ConductorError::Io`] when an existing path cannot be read.
fn config_source_fingerprints(
    config_paths: &[ConfigSource],
) -> Result<Vec<(PathBuf, Option<blake3::Hash>)>, ConductorError> {
    config_paths
        .iter()
        .map(|config_source| {
            let path = config_source.path();
            match std::fs::read(path) {
                Ok(bytes) => Ok((path.to_path_buf(), Some(blake3::hash(&bytes)))),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    Ok((path.to_path_buf(), None))
                }
                Err(source) => Err(ConductorError::Io {
                    operation: "reading config document for freshness check".to_string(),
                    path: path.to_path_buf(),
                    source,
                }),
            }
        })
        .collect()
}

/// Returns the merged configuration a maintenance pass may act on, and whether
/// it came from the cache.
///
/// The last run's merge is reused only while every source file is unchanged
/// since it was loaded. A changed or vanished file forces a fresh load, which
/// then replaces the cached value for the next pass. The pass holds
/// `state_gate` across this call, so a run's read-modify-write and a pass's
/// decision never start from the same snapshot; the fingerprints are what make
/// skipping the load a decision about the bytes, not an assumption that nothing
/// writes the files.
///
/// # Errors
///
/// Returns the fingerprint read error, or the config load error when a changed
/// document cannot be evaluated.
fn unified_config_for_pass(
    config_paths: &[ConfigSource],
    cached: &std::sync::Mutex<Option<CachedUnifiedConfig>>,
) -> Result<(UnifiedNickelDocument, bool), ConductorError> {
    let fingerprints = config_source_fingerprints(config_paths)?;
    {
        let cache = cached.lock().expect("unified config cache lock");
        if let Some(entry) = cache.as_ref()
            && entry.fingerprints == fingerprints
        {
            return Ok((entry.unified.clone(), true));
        }
    }
    let unified = load_unified_config_from_paths(config_paths)?;
    *cached.lock().expect("unified config cache lock") =
        Some(CachedUnifiedConfig { unified: unified.clone(), fingerprints });
    Ok((unified, false))
}

#[cfg(test)]
thread_local! {
    static UNIFIED_CONFIG_RESOLUTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Takes and resets the per-thread count of unified config resolutions.
///
/// Test-only: proves a preloaded workflow path reused config instead of loading
/// it again.
#[cfg(test)]
pub(crate) fn take_unified_config_resolutions() -> usize {
    UNIFIED_CONFIG_RESOLUTIONS.with(|count| {
        let value = count.get();
        count.set(0);
        value
    })
}

fn record_unified_config_resolution() {
    #[cfg(test)]
    {
        let n = UNIFIED_CONFIG_RESOLUTIONS.with(|count| {
            let value = count.get();
            count.set(value + 1);
            value + 1
        });
        assert!(n != 2, "config resolution #{n}");
    }
}

/// Merges config sources once, optionally overriding the generated document.
///
/// The load is counted so tests can prove pre-resolved workflow paths do not
/// reload config.
fn load_unified_config_with_override(
    config_paths: &[ConfigSource],
    decoded_config_document: Option<&crate::api::DecodedConfigDocument>,
) -> Result<UnifiedNickelDocument, ConductorError> {
    record_unified_config_resolution();
    let merged = match decoded_config_document {
        Some(decoded) => versions::merge_document_sources_with_override(
            config_paths,
            &decoded.path,
            decoded.document.clone(),
        )?,
        None => versions::merge_document_sources(config_paths)?,
    };
    Ok(merged.to_unified())
}

/// Loads the merged unified configuration from an already-discovered document
/// list.
///
/// A caller that also needs the documents' directory passes the list it
/// loaded, so the two cannot come from different discovery passes.
///
/// Payload-directory availability is deliberately not judged here. This loader
/// serves GC, config reads, passthrough commands, and the background pass, none
/// of which stages a payload; a document naming an unprovisioned directory
/// would otherwise make all of them refuse. The step worker checks the payload
/// it stages (`require_usable_payload_root` in the step worker's sandbox), which
/// is the operation that actually needs it.
fn load_unified_config_from_paths(
    config_paths: &[ConfigSource],
) -> Result<UnifiedNickelDocument, ConductorError> {
    load_unified_config_with_override(config_paths, None)
}

/// Resolves the conductor runtime policy from config documents alone.
///
/// Used by entry points that open their CAS before any workflow state is
/// loaded: the CAS verify strategies and the reconstructed-bytes cache TTL are
/// runtime policy, so they must be read from the same merged document set the
/// run itself will use rather than from a hard-coded default.
#[cfg(feature = "cli")]
pub(crate) fn load_runtime_config_from_paths(
    config_paths: &[ConfigSource],
) -> Result<crate::config::ConductorRuntimeConfig, ConductorError> {
    Ok(load_unified_config_from_paths(config_paths)?.runtime)
}

async fn load_state_only_async<C: CasApi>(
    cas: &C,
    storage_paths: &RuntimeStoragePaths,
    runtime_gate: &Arc<DirGate>,
) -> Result<ConductorState, ConductorError> {
    Ok(load_state_file_async(cas, storage_paths, Some(runtime_gate)).await?.unwrap_or_default())
}

/// Loads the persisted conductor state from the state file, if present.
/// `runtime_gate` gates the v1 migration's write when a facade is already
/// alive; boot-time callers pass `None` because no facade gate exists yet.
pub(crate) async fn load_state_file_async<C: CasApi>(
    cas: &C,
    storage_paths: &RuntimeStoragePaths,
    runtime_gate: Option<&Arc<DirGate>>,
) -> Result<Option<ConductorState>, ConductorError> {
    let path = &storage_paths.state_file_path;
    if !path.exists() {
        return Ok(None);
    }
    let bytes = std::fs::read(path)
        .map_err(|source| ConductorError::io("reading state file", path, source))?;
    let version = crate::state::versions::peek_version_marker(&bytes)?;
    let state = crate::state::versions::decode_state_json_with_cas(cas, &bytes).await?;
    if crate::state::versions::is_orchestration_state_version_v1(version) {
        if let Some(gate) = runtime_gate {
            save_state_file_gated(storage_paths, &state, gate).await?;
        } else {
            save_state_file(storage_paths, &state)?;
        }
    }
    Ok(Some(state))
}

/// Loads a v2 state file synchronously (unit tests).
#[cfg(test)]
fn load_state_file(
    storage_paths: &RuntimeStoragePaths,
) -> Result<Option<ConductorState>, ConductorError> {
    let path = &storage_paths.state_file_path;
    if !path.exists() {
        return Ok(None);
    }
    let bytes = std::fs::read(path)
        .map_err(|source| ConductorError::io("reading state file", path, source))?;
    crate::state::versions::decode_state_json(&bytes).map(Some)
}

/// Persists the conductor state to the state file as pretty JSON.
///
/// The document is published atomically, so a reader in another process — or the
/// next load after a crash — sees either the previous state or the new one, never
/// a prefix of either. The state file's directory must exist; a foreground entry
/// point creates it through [`ensure_runtime_root`].
///
/// # Errors
///
/// Returns an error when the state cannot be encoded, and an I/O error when the
/// file cannot be written — including the case where its directory is gone.
fn save_state_file(
    storage_paths: &RuntimeStoragePaths,
    state: &ConductorState,
) -> Result<(), ConductorError> {
    let schema_file =
        storage_paths.conductor_schemas_dir.join("conductor-state").join("v7.schema.json");
    let schema_ref =
        mediapm_utils::path::relative_json_ref(&storage_paths.state_file_path, &schema_file);
    let bytes = crate::state::versions::encode_state_json(state, Some(schema_ref))?;
    write_bytes_atomically(&storage_paths.state_file_path, &bytes)
}

/// Publishes one state snapshot under a lease from the facade's runtime gate.
///
/// Encoding stays outside the lease; the temp-file write and rename that
/// publish the document are the directory-entry mutations the gate protects. A
/// closed gate surfaces as [`ConductorError::Io`] naming the write instead of a
/// silent success.
///
/// # Errors
///
/// Returns an encoding or I/O error, including a refused mutation after close.
async fn save_state_file_gated(
    storage_paths: &RuntimeStoragePaths,
    state: &ConductorState,
    gate: &Arc<DirGate>,
) -> Result<(), ConductorError> {
    let schema_file =
        storage_paths.conductor_schemas_dir.join("conductor-state").join("v7.schema.json");
    let schema_ref =
        mediapm_utils::path::relative_json_ref(&storage_paths.state_file_path, &schema_file);
    let bytes = crate::state::versions::encode_state_json(state, Some(schema_ref))?;
    let target = storage_paths.state_file_path.clone();
    let error_path = target.clone();
    gate.run(move || mediapm_utils::fs::write_bytes_atomically(&target, &bytes))
        .await
        .map_err(|source| ConductorError::io("writing state file", error_path, source))?;
    Ok(())
}

/// Publishes `bytes` at `path` by writing a sibling file and renaming it over
/// the target.
///
/// The write itself lives in [`mediapm_utils::fs`], which the mediapm state save
/// shares; this wrapper only maps the I/O failure into [`ConductorError`] with
/// the conductor's own operation label.
///
/// # Errors
///
/// Returns an I/O error when the document cannot be published, including the case
/// where its directory is gone.
fn write_bytes_atomically(path: &Path, bytes: &[u8]) -> Result<(), ConductorError> {
    mediapm_utils::fs::write_bytes_atomically(path, bytes)
        .map_err(|source| ConductorError::io("writing state file", path, source))
}

/// Creates the runtime root the state file lives in.
///
/// A root belongs to the actor that owns it, so only a foreground entry point —
/// an operation the caller asked for — creates one. The write path deliberately
/// does not: a save that could create its own parent would resurrect a directory
/// its owner had already removed, which is how a background pass used to leave an
/// orphan holding one state file.
///
/// The creation runs under `gate` so a facade that has been shut down cannot
/// recreate a root its owner already removed.
///
/// # Errors
///
/// Returns an I/O error when the directory cannot be created or the gate is
/// closed, and a workflow error when the state file path names no parent.
async fn ensure_runtime_root(
    paths: &RuntimeStoragePaths,
    gate: &Arc<DirGate>,
) -> Result<(), ConductorError> {
    let parent = state_file_parent(paths)?;
    let error_path = parent.clone();
    gate.run(move || std::fs::create_dir_all(&parent)).await.map_err(|source| {
        ConductorError::io("creating the conductor runtime root", error_path, source)
    })
}

/// The directory the state file lives in.
///
/// # Errors
///
/// Returns a workflow error when the state file path names no parent, which
/// would leave a save nowhere to publish.
fn state_file_parent(paths: &RuntimeStoragePaths) -> Result<PathBuf, ConductorError> {
    paths.state_file_path.parent().map(Path::to_path_buf).ok_or_else(|| {
        ConductorError::Workflow(format!(
            "the state file path '{}' has no parent directory",
            paths.state_file_path.display()
        ))
    })
}

/// Whether the runtime root the maintenance loop maintains is gone.
///
/// A gone root means the owner is gone and the store went with it, so the loop
/// stops rather than warning on every interval for the rest of the process's
/// life.
fn runtime_root_is_gone(paths: &RuntimeStoragePaths) -> bool {
    !state_file_parent(paths).is_ok_and(|parent| parent.is_dir())
}

/// Discovers all user config files.
///
/// Honors explicit config-document paths when set; otherwise scans
/// [`RuntimeStoragePaths::conductor_dir`] for `.ncl` files and checks for
/// `conductor.ncl` at the parent of `conductor_dir`.
///
/// An explicit source whose file is missing is an error unless the source is
/// marked optional: a path supplied through `--config` names a file the caller
/// asked for, so a silently skipped one would run against a different document
/// set than requested. The mediapm bridge marks its workspace documents
/// optional because either may not exist yet.
///
/// The CLI boot calls this before resolving its secret policy, so policy
/// loading and workflow loading see the same documents in the same order.
///
/// # Errors
///
/// Returns [`ConductorError::Workflow`] naming a required explicit source whose
/// file does not exist.
pub(crate) fn discover_config_paths(
    storage_paths: &RuntimeStoragePaths,
) -> Result<Vec<ConfigSource>, ConductorError> {
    // Explicit ranked sources (mediapm passes `mediapm.conductor.ncl` as the
    // user footing and `mediapm.conductor.generated.ncl` as the generated
    // one): load exactly those, skipping only the ones their owner marked
    // optional so an absent user document does not fail loading while a
    // mistyped `--config` path does.
    if !storage_paths.config_doc_paths.is_empty() {
        let mut explicit = Vec::with_capacity(storage_paths.config_doc_paths.len());
        for config_source in &storage_paths.config_doc_paths {
            if config_source.path().exists() {
                explicit.push(config_source.clone());
            } else if !config_source.is_optional() {
                return Err(ConductorError::Workflow(format!(
                    "explicit config document '{}' does not exist",
                    config_source.path().display()
                )));
            }
        }
        return Ok(explicit);
    }

    let mut sources = Vec::new();

    // Standalone root config at the project marker location is user-owned.
    if let Some(parent) = storage_paths.conductor_dir.parent() {
        let candidate = parent.join("conductor.ncl");
        if candidate.exists() {
            sources.push(ConfigSource::user(candidate));
        }
    }

    // Additional config fragments inside conductor_dir, sorted by path so a
    // directory scan gives the merge the same source order every run. A
    // fragment whose name marks it generated takes the generated footing;
    // every other fragment is user-owned.
    let mut fragments = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&storage_paths.conductor_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|e| e == "ncl") {
                let generated = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.contains(".generated."));
                fragments.push(if generated {
                    ConfigSource::generated(path)
                } else {
                    ConfigSource::user(path)
                });
            }
        }
    }
    fragments.sort_by(|a, b| a.path().cmp(b.path()));
    sources.extend(fragments);

    Ok(sources)
}

/// Non-secret outcome of resolving the instance-key policy at boot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretBoot {
    /// Mode the caller must use when constructing its conductor facade.
    pub mode: ResolvedSecretMode,
    /// Verifier to seed into the facade's initial state, if keyed.
    pub verifier: Option<KeyedHash>,
}

/// Combines an operator policy with the policy stated by config documents.
///
/// Each boolean is restrictive: a `false` on either side wins. Force flags
/// stay with the operator because config documents cannot state them. This is
/// the single merge used by both the conductor CLI and [`boot_secret_mode`].
#[must_use]
pub(crate) fn merge_secret_policy(
    policy: InstanceKeySecretPolicy,
    config: &InstanceKeySecretConfig,
) -> InstanceKeySecretPolicy {
    InstanceKeySecretPolicy {
        use_secret: policy.use_secret && *config.use_secret.value(),
        require_generated_format: policy.require_generated_format
            && *config.require_generated_format.value(),
        force_generate: policy.force_generate,
        force_disable: policy.force_disable,
    }
}

/// Resolves the keyed or unkeyed boot mode from config documents and state.
///
/// Config documents are merged before the policy is narrowed, and the state
/// is read through the same CAS-aware loader the CLI uses, so a V1 envelope
/// is migrated before its verifier is consulted. No secret bytes enter this
/// function's result: [`SecretBoot`] carries only the resolved mode and its
/// non-secret verifier.
///
/// # Errors
///
/// Returns [`ConductorError`] when a config document cannot be merged, the
/// state file cannot be read or decoded, or the policy cannot be satisfied.
pub async fn boot_secret_mode<C: CasApi>(
    config_paths: &[ConfigSource],
    storage_paths: &RuntimeStoragePaths,
    cas: &C,
    policy: InstanceKeySecretPolicy,
) -> Result<SecretBoot, ConductorError> {
    let config = versions::merged_instance_key_secret_config(config_paths)?;
    let merged_policy = merge_secret_policy(policy, &config);
    let stored_verifier = load_state_file_async(cas, storage_paths, None)
        .await?
        .and_then(|state| state.instance_key_secret_verifier);
    let (mode, verifier) =
        resolve_secret_mode(merged_policy, &storage_paths.state_file_path, stored_verifier)?;
    Ok(SecretBoot { mode, verifier })
}

/// The directory that directly contains the outermost conductor document a
/// run loads.
///
/// [`discover_config_paths`] returns the run's documents in load order, so the
/// first one is the outermost: the standalone root `conductor.ncl` when the
/// paths are discovered, or the first document a caller wired explicitly
/// (mediapm's user-owned `mediapm.conductor.ncl`, whose generated sibling sits
/// beside it). `config_paths` is the exact list the run loaded, so the
/// directory cannot disagree with the loaded documents. A run that names no
/// document falls back to `conductor_dir`, the root the discovered paths hang
/// off.
///
/// The result is absolute whenever `std::path::absolute` resolves it: that is
/// the field's contract, and the mediapm default root (`--root .`) yields
/// `./mediapm.conductor.ncl`, whose parent is a `CurDir`-only path that would
/// otherwise be carried through unchanged. Absolutization is best effort —
/// `unwrap_or` keeps the input when it fails — and one input it refuses is an
/// empty directory, so a run whose root is the empty string (or a document
/// path with no parent component) hands on an empty path.
pub(crate) fn outermost_config_dir(config_paths: &[ConfigSource], conductor_dir: &Path) -> PathBuf {
    let dir = config_paths
        .first()
        .and_then(|source| source.path().parent())
        .map_or_else(|| conductor_dir.to_path_buf(), Path::to_path_buf);
    std::path::absolute(&dir).unwrap_or(dir)
}

/// File name of the standalone user configuration document.
///
/// It is read from the parent of the runtime directory when present there,
/// and from the runtime directory itself otherwise.
pub(crate) const CONDUCTOR_USER_DOCUMENT_NAME: &str = "conductor.ncl";

/// File name of the machine-owned standalone configuration document.
#[cfg(feature = "cli")]
pub(crate) const CONDUCTOR_GENERATED_DOCUMENT_NAME: &str = "conductor.generated.ncl";

/// File name the standalone conductor used to create for the user document.
///
/// Kept readable (and writable when it is the document a project already has)
/// so an existing runtime keeps working; nothing creates a new one.
pub(crate) const LEGACY_CONDUCTOR_CONFIG_NAME: &str = "config.ncl";

/// Returns the path of the first user config file in `conductor_dir`, or
/// `None` if no such file exists.
///
/// Search order is fixed so `add_tool_config` and `remove_tool_config` edit
/// the same document every run: the root `conductor.ncl` above the runtime
/// directory, the runtime directory's own `conductor.ncl`, the legacy
/// `config.ncl`, then any other user-owned `.ncl` fragment sorted by path.
/// Generated documents (`*.generated.ncl`) are machine-owned and skipped.
fn find_first_config(conductor_dir: &Path) -> Option<PathBuf> {
    if let Some(parent) = conductor_dir.parent() {
        let candidate = parent.join(CONDUCTOR_USER_DOCUMENT_NAME);
        if candidate.exists() {
            return Some(candidate);
        }
    }
    let user = conductor_dir.join(CONDUCTOR_USER_DOCUMENT_NAME);
    if user.exists() {
        return Some(user);
    }
    let legacy = conductor_dir.join(LEGACY_CONDUCTOR_CONFIG_NAME);
    if legacy.exists() {
        return Some(legacy);
    }
    let mut fragments: Vec<PathBuf> = std::fs::read_dir(conductor_dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "ncl"))
        .filter(|path| {
            !path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.contains(".generated."))
        })
        .collect();
    fragments.sort();
    fragments.into_iter().next()
}

/// Creates the standalone configuration documents.
///
/// The standalone layout has a user document (`conductor.ncl`) and a
/// machine-owned generated document (`conductor.generated.ncl`).
///
/// A missing user document is created as the minimal schema-valid document
/// (`{ version = <latest> }`, [`versions::encode_user_document`]): it is
/// owner intent, and an all-explicit user footing at rank 0 would outrank the
/// generated document in the ranked merge forever for values the owner never
/// chose. This is the documented exception in
/// [`versions::CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS`]. It is created
/// only when the project has none at all: a legacy `config.ncl` is a user
/// document too, and an existing user document is never rewritten.
///
/// The generated document is the explicit snapshot of the effective
/// user-plus-default policy ([`versions::encode_generated_document`]). It is
/// merged from user-owned sources only, so the generated file is never an
/// input to its own rewrite, and it is rewritten whenever that policy changes.
/// A write whose bytes already match is skipped, so a repeated boot leaves the
/// timestamp alone. Its documented exceptions are
/// [`versions::CONDUCTOR_GENERATED_DOCUMENT_EXPLICIT_EXCEPTIONS`].
///
/// `paths.step_outputs` is recorded relative to the directory the run resolves
/// it against (the outermost config document's directory) when the user
/// documents do not state it, which is why it is computed here.
///
/// # Errors
///
/// Returns [`ConductorError`] when discovery or merging fails, a document
/// cannot be encoded, or a document cannot be written.
#[cfg(feature = "cli")]
pub(crate) fn ensure_config_documents(paths: &RuntimeStoragePaths) -> Result<(), ConductorError> {
    // Explicitly wired documents belong to their caller; the conductor does
    // not create defaults beside them.
    if !paths.config_doc_paths.is_empty() {
        return Ok(());
    }
    let conductor_dir = &paths.conductor_dir;
    let user_sources: Vec<ConfigSource> = discover_config_paths(paths)?
        .into_iter()
        .filter(|source| source.origin() == ConfigOrigin::User)
        .collect();
    let config_dir = outermost_config_dir(&user_sources, conductor_dir);
    let step_outputs_root = crate::outputs::step_outputs_root(conductor_dir);
    let step_outputs = path_relative_to(&step_outputs_root, &config_dir);
    let default_conductor_dir = path_relative_to(conductor_dir, &config_dir);
    let default_cache_dir = path_relative_to(&conductor_dir.join("cache"), &config_dir);
    let default_conductor_config =
        path_relative_to(&conductor_dir.join(CONDUCTOR_USER_DOCUMENT_NAME), &config_dir);
    let default_conductor_state_config =
        path_relative_to(&conductor_dir.join("state.json"), &config_dir);
    let default_conductor_schemas_dir = path_relative_to(
        &conductor_dir.join(crate::defaults::DEFAULT_CONDUCTOR_SCHEMAS_DIR_NAME),
        &config_dir,
    );
    let default_env_file = path_relative_to(&conductor_dir.join(".env"), &config_dir);
    let default_gitignore = path_relative_to(&conductor_dir.join(".gitignore"), &config_dir);
    let default_env_example = path_relative_to(&conductor_dir.join(".env.example"), &config_dir);
    let default_cas_store_dir = path_relative_to(&conductor_dir.join("store"), &config_dir);
    let default_tools_dir = path_relative_to(&conductor_dir.join("tools"), &config_dir);

    if user_sources.is_empty() {
        write_user_document(&conductor_dir.join(CONDUCTOR_USER_DOCUMENT_NAME))?;
    }

    // Merge user-owned sources only: the generated document is one of the
    // discovered sources, and feeding it back in would resurrect a value the
    // owner just deleted.
    let mut policy = versions::merge_document_sources(&user_sources)?;
    let mut runtime = policy.runtime.into_value();
    if runtime.paths.conductor_dir.value().as_os_str().is_empty() {
        runtime.paths.conductor_dir =
            mediapm_utils::Value::Resolved::Default(default_conductor_dir);
    }
    if runtime.paths.conductor_cache_dir.value().as_os_str().is_empty() {
        runtime.paths.conductor_cache_dir =
            mediapm_utils::Value::Resolved::Default(default_cache_dir);
    }
    if runtime.paths.conductor_config_file.value().as_os_str().is_empty() {
        runtime.paths.conductor_config_file =
            mediapm_utils::Value::Resolved::Default(default_conductor_config);
    }
    if runtime.paths.conductor_schemas_dir.value().as_os_str().is_empty() {
        runtime.paths.conductor_schemas_dir =
            mediapm_utils::Value::Resolved::Default(default_conductor_schemas_dir);
    }
    if runtime.paths.conductor_state_config_file.value().as_os_str().is_empty() {
        runtime.paths.conductor_state_config_file =
            mediapm_utils::Value::Resolved::Default(default_conductor_state_config);
    }
    if runtime.paths.conductor_env_file.value().as_os_str().is_empty() {
        runtime.paths.conductor_env_file =
            mediapm_utils::Value::Resolved::Default(default_env_file);
    }
    if runtime.paths.conductor_step_outputs_dir.value().as_os_str().is_empty() {
        runtime.paths.conductor_step_outputs_dir =
            mediapm_utils::Value::Resolved::Default(step_outputs);
    }
    if runtime.paths.conductor_gitignore_file.value().as_os_str().is_empty() {
        runtime.paths.conductor_gitignore_file =
            mediapm_utils::Value::Resolved::Default(default_gitignore);
    }
    if runtime.paths.conductor_env_example_file.value().as_os_str().is_empty() {
        runtime.paths.conductor_env_example_file =
            mediapm_utils::Value::Resolved::Default(default_env_example);
    }
    if runtime.paths.cas_store_dir.value().as_os_str().is_empty() {
        runtime.paths.cas_store_dir =
            mediapm_utils::Value::Resolved::Default(default_cas_store_dir);
    }
    if runtime.paths.conductor_provisioned_tools_dir.value().as_os_str().is_empty() {
        runtime.paths.conductor_provisioned_tools_dir =
            mediapm_utils::Value::Resolved::Default(default_tools_dir);
    }
    policy.runtime = mediapm_utils::Value::Resolved::Explicit(runtime);
    let generated_path = conductor_dir.join(CONDUCTOR_GENERATED_DOCUMENT_NAME);
    write_config_document(&generated_path, &versions::encode_generated_document(policy)?)
}

/// Writes the minimal user document at `path` when it is missing.
///
/// The file belongs to its owner: an existing one is never rewritten.
#[cfg(feature = "cli")]
fn write_user_document(path: &Path) -> Result<(), ConductorError> {
    if path.exists() {
        return Ok(());
    }
    write_config_document(path, &versions::encode_user_document()?)
}

/// Writes `bytes` at `path` atomically, unless the file already holds them.
///
/// A repeated boot with unchanged content leaves the file's timestamp alone.
#[cfg(feature = "cli")]
fn write_config_document(path: &Path, bytes: &[u8]) -> Result<(), ConductorError> {
    if std::fs::read(path).is_ok_and(|existing| existing == bytes) {
        return Ok(());
    }
    mediapm_utils::fs::write_bytes_atomically(path, bytes).map_err(|source| ConductorError::Io {
        operation: "writing configuration document".to_string(),
        path: path.to_path_buf(),
        source,
    })
}

/// Spells `target` relative to `base` when it lives under it, and absolutely
/// otherwise.
///
/// A relative path is what a document wants: it keeps a config meaningful when
/// the workspace moves, and it is exactly what the runtime resolves against
/// the config directory. A target outside `base` has no relative spelling the
/// resolver would accept, so it stays absolute.
///
/// Both operands are absolutized first. `base` comes from
/// [`outermost_config_dir`], which already resolves it, while `target` is
/// built from the possibly-relative `--conductor-dir`; comparing one against
/// the other unresolved would miss the prefix and write a cwd-relative path
/// that the resolver then re-resolves under the config directory.
#[cfg(feature = "cli")]
fn path_relative_to(target: &Path, base: &Path) -> PathBuf {
    let target = std::path::absolute(target).unwrap_or_else(|_| target.to_path_buf());
    let base = std::path::absolute(base).unwrap_or_else(|_| base.to_path_buf());
    match target.strip_prefix(&base) {
        Ok(relative) if relative.as_os_str().is_empty() => PathBuf::from("."),
        Ok(relative) => relative.to_path_buf(),
        Err(_) => target,
    }
}

/// Locates the `mediapm-cas` binary by searching the conductor binary's
/// directory first, then `PATH`.
fn find_cas_binary() -> Option<PathBuf> {
    // Check same directory as the conductor binary.
    if let Ok(exe_path) = std::env::current_exe()
        && let Some(parent) = exe_path.parent()
    {
        let candidate = parent.join("mediapm-cas");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    // Fall back to PATH.
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths).find_map(|dir| {
            let candidate = dir.join("mediapm-cas");
            if candidate.is_file() { Some(candidate) } else { None }
        })
    })
}

impl<C: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static> Drop for Conductor<C> {
    /// Best-effort stop of the conductor actor on drop.
    ///
    /// Sends a fire-and-forget stop signal so the actor (and its linked step
    /// workers) begin shutting down even when the caller never awaited
    /// [`Conductor::shutdown`]. The runtime gate is then closed: `DirGate::close`
    /// is idempotent, so a facade that was shut down cleanly closes no second
    /// time, and one dropped early refuses every later mutation. Leases are
    /// released from blocking-pool threads, so waiting here cannot strand a
    /// tokio worker.
    ///
    /// This cannot deterministically wait for actor teardown because blocking
    /// from inside an async runtime context is forbidden. Callers that need
    /// deterministic release (for example, tests reopening a filesystem CAS)
    /// must await [`Conductor::shutdown`] first. The runtime tmp tree is
    /// removed after the gate closes, with no caller left to report an error.
    fn drop(&mut self) {
        if let Some(client) = self.actor_client.get() {
            client.stop();
        }
        self.runtime_gate.close();
        let path = &self.storage_paths.conductor_tmp_dir;
        // The recording removal, not the bare retrying one: this root is removed
        // outside `ManagedTempDir`, so without the survivor record a leaked
        // `mediapm-runtime-*` would leave only a stderr line that a test harness
        // captures and discards, and the janitor gate would print an empty log.
        if let Err(error) = mediapm_utils::temp::remove_managed_temp_root(path) {
            let _ = std::io::Write::write_fmt(
                &mut std::io::stderr(),
                format_args!(
                    "conductor runtime tmp root survived removal: {}: {error}\n",
                    path.display()
                ),
            );
            tracing::debug!(
                path = %path.display(),
                %error,
                "could not remove the conductor runtime tmp dir on drop"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;
    use crate::derived_hash::DerivedHash;
    use crate::instance_key_secret::{InstanceKeySecret, ResolvedSecretMode};
    use crate::state::ConductorState;

    /// A facade constructed from a boot resolution must keep that mode and
    /// carry only the secret's verifier into its initial state.
    #[test]
    fn conductor_keeps_the_resolved_mode_and_verifier_from_construction() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        let expected_mode =
            ResolvedSecretMode::Keyed(InstanceKeySecret::from_bytes_for_test([7; 32]));
        let verifier = match &expected_mode {
            ResolvedSecretMode::Keyed(secret) => secret.verifier(),
            ResolvedSecretMode::Unkeyed => panic!("the fixture is keyed"),
        };

        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            expected_mode.clone(),
            Some(verifier),
        );

        assert_eq!(conductor.instance_key_mode(), expected_mode);
        assert_eq!(
            conductor.get_state().expect("state").instance_key_secret_verifier,
            Some(verifier)
        );
    }

    /// The announced step-outputs root follows the runtime root and creates
    /// nothing: a custom root moves it, and merely asking for it leaves the
    /// tree untouched.
    #[test]
    fn step_outputs_root_follows_the_runtime_root_without_creating_it() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let runtime_root = dir.path().join("custom-runtime");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(&runtime_root),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let root = conductor.step_outputs_root().expect("root");
        assert_eq!(root, runtime_root.join("outputs"));
        assert!(!root.exists(), "announcing the root must not create it");
    }

    /// A configured step-outputs root is read from runtime config.
    #[test]
    fn step_outputs_root_reads_runtime_config() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let custom_root = dir.path().join("custom-outputs");
        let custom_root_ncl = custom_root.display().to_string().replace('\\', "/");
        let content = format!(
            "{{ version = 14, runtime = {{ paths = {{ conductor_step_outputs_dir = \"{custom_root_ncl}\" }} }} }}\n"
        );
        std::fs::create_dir_all(dir.path()).expect("create conductor dir");
        std::fs::write(dir.path().join("conductor.ncl"), content).expect("write config");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        assert_eq!(conductor.step_outputs_root().expect("root"), custom_root);
        let _ = take_unified_config_resolutions();
        let prepared = conductor.prepare_step_outputs_run().expect("run dir");
        assert!(
            prepared.dir().starts_with(&custom_root),
            "the allocation must follow the configured root, got {}",
            prepared.dir().display()
        );
    }

    /// Two allocations in one millisecond get distinct existing directories
    /// under the outputs root.
    #[test]
    fn prepare_step_outputs_run_creates_distinct_directories() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let first = conductor.prepare_step_outputs_run().expect("first run dir");
        let _ = take_unified_config_resolutions();
        let second = conductor.prepare_step_outputs_run().expect("second run dir");

        assert!(first.dir().is_dir());
        assert!(second.dir().is_dir());
        assert_ne!(first.dir(), second.dir(), "two runs never share a directory");
        let _ = take_unified_config_resolutions();
        let root = conductor.step_outputs_root().expect("root");
        assert!(first.dir().starts_with(&root));
        assert!(second.dir().starts_with(&root));
    }

    /// A pre-resolved config is loaded once and reused by multiple workflow
    /// runs and prepared step-output directories.
    #[tokio::test]
    async fn resolved_workflow_config_reuses_one_config_resolution_across_runs() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let _ = take_unified_config_resolutions();
        let resolved = conductor.resolve_workflow_config(None).expect("resolve config once");
        assert_eq!(take_unified_config_resolutions(), 1, "explicit resolution loads config once");

        let prepared = conductor
            .prepare_step_outputs_run_for_config(&resolved)
            .expect("prepare from resolved config");
        assert!(prepared.dir().is_dir());

        let _ = take_unified_config_resolutions();
        let first = conductor
            .run_workflow(
                "default",
                RunWorkflowOptions {
                    resolved_config: Some(Box::new(resolved.clone())),
                    ..Default::default()
                },
            )
            .await
            .expect("first pre-resolved run");
        let after_first = take_unified_config_resolutions();
        let second = conductor
            .run_workflow(
                "default",
                RunWorkflowOptions {
                    resolved_config: Some(Box::new(resolved)),
                    ..Default::default()
                },
            )
            .await
            .expect("second pre-resolved run");
        let after_second = take_unified_config_resolutions();
        assert_eq!(first.failed_steps, 0);
        assert_eq!(second.failed_steps, 0);
        assert_eq!((after_first, after_second), (0, 0), "pre-resolved runs must not reload config");
    }

    /// A pre-resolved run uses the resolved config even when the config file
    /// is corrupted after resolution.
    #[tokio::test]
    async fn pre_resolved_run_survives_config_file_corruption() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        let resolved = conductor.resolve_workflow_config(None).expect("resolve config");
        std::fs::write(dir.path().join("conductor.ncl"), "not nickel = [").expect("corrupt config");

        let prepared = conductor
            .prepare_step_outputs_run_for_config(&resolved)
            .expect("prepare must use resolved config");
        assert!(prepared.dir().is_dir());

        let summary = conductor
            .run_workflow(
                "default",
                RunWorkflowOptions {
                    resolved_config: Some(Box::new(resolved)),
                    ..Default::default()
                },
            )
            .await
            .expect("pre-resolved run must not re-read config");
        assert_eq!(summary.failed_steps, 0);
    }

    /// A pre-run step-output allocation warning is emitted once on a gated Err path.
    #[tokio::test]
    async fn pre_run_allocation_warning_emitted_once_on_run_error() {
        struct CapturingSink(std::sync::Mutex<(Vec<String>, Vec<String>)>);
        impl mediapm_utils::report::DiagnosticSink for CapturingSink {
            fn emit_warning(&self, line: &str) {
                self.0.lock().expect("lock").0.push(line.to_owned());
            }

            fn emit_error(&self, block: &str) {
                self.0.lock().expect("lock").1.push(block.to_owned());
            }
        }

        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        let sink =
            std::sync::Arc::new(CapturingSink(std::sync::Mutex::new((Vec::new(), Vec::new()))));
        let sink_dyn: std::sync::Arc<dyn mediapm_utils::report::DiagnosticSink + Send + Sync> =
            sink.clone();
        let err = conductor
            .run_workflow(
                "missing",
                RunWorkflowOptions {
                    diagnostic_sink: Some(sink_dyn),
                    step_outputs_request: StepOutputsRequest::Failed("disk full".to_owned()),
                    ..Default::default()
                },
            )
            .await
            .expect_err("unknown workflow must fail");
        let _ = err;

        let (warnings, errors) = sink.0.lock().expect("lock").clone();
        assert_eq!(warnings.len(), 1, "pre-run allocation warning emitted once: {warnings:?}");
        assert_eq!(
            console::strip_ansi_codes(&warnings[0]).into_owned(),
            "Δ step outputs: disk full"
        );
        assert!(
            errors.is_empty(),
            "transport/setup error must not fabricate a failure block: {errors:?}"
        );
    }

    /// A failed Ok(summary) emits the failure block once and keeps summary warnings.
    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "integration-style test covers warning + process failure + blocked-step rendering"
    )]
    async fn failed_run_emits_failure_block_once_with_process_stderr() {
        use crate::config::{ToolKindSpec, ToolRuntime, ToolSpec, WorkflowSpec, WorkflowStepSpec};

        struct CapturingSink(std::sync::Mutex<(Vec<String>, Vec<String>)>);
        impl mediapm_utils::report::DiagnosticSink for CapturingSink {
            fn emit_warning(&self, line: &str) {
                self.0.lock().expect("lock").0.push(line.to_owned());
            }

            fn emit_error(&self, block: &str) {
                self.0.lock().expect("lock").1.push(block.to_owned());
            }
        }

        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let document = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "fail@v1".to_string(),
                ToolSpec {
                    kind: ToolKindSpec::Executable {
                        command: vec![
                            "sh".to_string(),
                            "-c".to_string(),
                            "printf 'error: bad-stderr\\nUsage: nope\\nFor more information try --help\\ntip: keep me\\n' 1>&2; exit 7".to_string(),
                        ],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    name: "fail".to_string(),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime::default()),
                    ..ToolSpec::default()
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(vec![WorkflowSpec {
                name: "default".to_string(),
                steps: mediapm_utils::value::Resolved::Explicit(vec![
                    WorkflowStepSpec {
                        id: "step-a".to_string(),
                        tool: "fail@v1".to_string(),
                        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        runtime: mediapm_utils::value::Resolved::Explicit(None),
                        depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                    },
                    WorkflowStepSpec {
                        id: "step-b".to_string(),
                        tool: "fail@v1".to_string(),
                        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        runtime: mediapm_utils::value::Resolved::Explicit(None),
                        depends_on: mediapm_utils::value::Resolved::Explicit(vec!["step-a".to_string()]),
                    },
                ]),
                ..WorkflowSpec::default()
            }]),
            ..NickelDocument::default()
        };
        std::fs::write(
            dir.path().join("conductor.ncl"),
            versions::encode_document(document).expect("encode config"),
        )
        .expect("write config");

        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        let sink =
            std::sync::Arc::new(CapturingSink(std::sync::Mutex::new((Vec::new(), Vec::new()))));
        let sink_dyn: std::sync::Arc<dyn mediapm_utils::report::DiagnosticSink + Send + Sync> =
            sink.clone();

        let summary = conductor
            .run_workflow(
                "default",
                RunWorkflowOptions {
                    diagnostic_sink: Some(sink_dyn),
                    step_outputs_request: StepOutputsRequest::Failed("disk full".to_owned()),
                    ..Default::default()
                },
            )
            .await
            .expect("workflow returns summary even on step failure");

        assert_eq!(summary.failed_steps, 1);
        assert_eq!(summary.blocked_steps, 1);
        assert_eq!(summary.failed_step_details.len(), 1);
        assert_eq!(
            summary.failed_step_details[0].failure,
            crate::api::StepFailureDetail::ProcessExited {
                command: "sh".to_owned(),
                exit_code: 7,
                stderr: "error: bad-stderr\nUsage: nope\nFor more information try --help\ntip: keep me\n".to_owned(),
            }
        );

        let (warnings, errors) = sink.0.lock().expect("lock").clone();
        assert_eq!(warnings.len(), 1, "allocation warning emitted once: {warnings:?}");
        assert_eq!(
            console::strip_ansi_codes(&warnings[0]).into_owned(),
            "Δ step outputs: disk full"
        );
        assert_eq!(errors.len(), 1, "failure block emitted once: {errors:?}");
        let plain = console::strip_ansi_codes(&errors[0]).into_owned();
        let expected = concat!(
            "✗ workflow 'default' failed\n",
            "  step 'step-a' failed\n",
            "    command 'sh' exited with code 7\n",
            "    bad-stderr\n",
            "    tip: keep me\n",
            "  step 'step-b' blocked: ancestor 'step-a' failed",
        );
        assert_eq!(plain, expected);
    }

    /// A keyed boot must record its verifier in the state file after a run.
    ///
    /// The run reloads state from disk and saves the actor's result, so a
    /// verifier held only in the facade's initial state would be lost on the
    /// first save after boot.
    #[tokio::test]
    async fn a_keyed_boot_persists_its_verifier_through_a_workflow_run() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let secret = InstanceKeySecret::from_bytes_for_test([7; 32]);
        let verifier = secret.verifier();
        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Keyed(secret),
            Some(verifier),
        );

        conductor
            .run_workflow("default", crate::RunWorkflowOptions::default())
            .await
            .expect("workflow run");

        let saved = load_state_file(conductor.storage_paths())
            .expect("load state file")
            .expect("state file must exist");
        assert_eq!(saved.instance_key_secret_verifier, Some(verifier));
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// An unkeyed boot must keep the state verifier null after a run.
    #[tokio::test]
    async fn an_unkeyed_boot_persists_a_null_verifier_through_a_workflow_run() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        conductor
            .run_workflow("default", crate::RunWorkflowOptions::default())
            .await
            .expect("workflow run");

        let saved = load_state_file(conductor.storage_paths())
            .expect("load state file")
            .expect("state file must exist");
        assert_eq!(saved.instance_key_secret_verifier, None);
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// A successful run with captured outputs reports the run directory on its
    /// summary and leaves it on disk with its manifest.
    ///
    /// This is the only wiring that turns the export outcome into summary
    /// fields, so it is asserted through a real run rather than a unit call.
    #[tokio::test]
    async fn a_capturing_run_reports_its_step_outputs_directory() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_capturing_workflow_config(dir.path());
        let paths = RuntimeStoragePaths::new(dir.path());
        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let summary = conductor
            .run_workflow("default", crate::RunWorkflowOptions::default())
            .await
            .expect("workflow run");

        let outputs =
            summary.step_outputs_dir.expect("a capturing run reports its output directory");
        assert!(
            outputs.starts_with(conductor.storage_paths().conductor_dir.join("outputs")),
            "the directory lives under the conductor outputs root: {}",
            outputs.display()
        );
        assert!(outputs.join("manifest.json").is_file(), "the manifest must be on disk");
        assert!(
            outputs.join("default").join("step-echo").join("out.stdout.txt").is_file(),
            "the captured text must be readable in the run directory"
        );
        assert!(
            summary.warnings.is_empty(),
            "a clean export warns nothing: {:?}",
            summary.warnings
        );
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// The run reads `runtime.step_outputs` from the unified config: a
    /// `save = false` policy still allocates and reports the run folder and
    /// always writes a manifest, but exports no captured payload files.
    #[tokio::test]
    async fn save_false_in_the_runtime_config_writes_no_step_outputs() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_capturing_workflow_config_with_policy(
            dir.path(),
            crate::config::StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(false),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
            },
        );
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let summary = conductor
            .run_workflow("default", crate::RunWorkflowOptions::default())
            .await
            .expect("workflow run");

        let outputs = summary.step_outputs_dir.expect("the run still reports its folder");
        let manifest_path = outputs.join("manifest.json");
        assert!(manifest_path.is_file(), "save = false must still write a manifest");
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&manifest_path).expect("read manifest"))
                .expect("manifest json");
        assert_eq!(manifest["version"], 1);
        assert_eq!(manifest["outputs"], serde_json::json!([]));
        let file_count = std::fs::read_dir(&outputs)
            .expect("run dir")
            .filter_map(std::result::Result::ok)
            .filter(|entry| entry.file_name() != "manifest.json")
            .count();
        assert_eq!(file_count, 0, "save = false must write no captured file");
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// A retention failure becomes a warning on the summary and the run stays
    /// `Ok`: output housekeeping never fails the workflow.
    ///
    /// The blocked outputs root also fails every allocation attempt, the
    /// caller's pre-run one and the run's own retry at start, so the summary
    /// reports no run directory and names the allocation failure among its
    /// warnings. A run with nowhere to export is still a run.
    #[tokio::test]
    async fn a_step_output_prune_failure_is_a_summary_warning() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        // A file where the outputs root belongs makes pruning's directory read
        // fail without touching any workflow state.
        std::fs::write(paths.conductor_dir.join("outputs"), b"not a directory")
            .expect("block the outputs root");
        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let summary = conductor
            .run_workflow("default", crate::RunWorkflowOptions::default())
            .await
            .expect("housekeeping problems must not fail the run");

        let _ = take_unified_config_resolutions();
        let allocation_error = conductor
            .prepare_step_outputs_run()
            .expect_err("the blocked root must fail allocation, or this test pins nothing");
        assert!(summary.step_outputs_dir.is_none(), "nothing was written");
        assert!(
            summary.warnings.contains(&format!("step outputs: {allocation_error}")),
            "the allocation failure must reach the summary verbatim: {:?}",
            summary.warnings
        );
        assert!(
            summary.warnings.iter().any(|warning| warning.contains("pruning")),
            "the prune failure must reach the summary: {:?}",
            summary.warnings
        );
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// Counts the entries under a conductor outputs root, zero when absent.
    ///
    /// A run directory is the only thing a run creates there, so the count is
    /// how a test tells "allocated once" from "allocated again" or "not at
    /// all". A read error other than absence is a test failure, not zero.
    fn run_dir_count(outputs_root: &Path) -> usize {
        match std::fs::read_dir(outputs_root) {
            Ok(entries) => entries.count(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => panic!("read outputs root {}: {error}", outputs_root.display()),
        }
    }

    /// A prepared request is exported into as given: the run never allocates a
    /// second folder under the outputs root.
    #[tokio::test]
    async fn a_prepared_step_outputs_request_is_used_without_a_second_allocation() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        let prepared = conductor.prepare_step_outputs_run().expect("prepared run dir");
        let expected = prepared.dir().to_path_buf();
        let _ = take_unified_config_resolutions();
        let options = crate::RunWorkflowOptions {
            step_outputs_request: crate::StepOutputsRequest::Prepared(Box::new(prepared)),
            ..crate::RunWorkflowOptions::default()
        };

        let summary = conductor.run_workflow("default", options).await.expect("workflow run");

        let _ = take_unified_config_resolutions();
        assert_eq!(summary.step_outputs_dir.as_deref(), Some(expected.as_path()));
        assert_eq!(
            run_dir_count(&conductor.step_outputs_root().expect("root")),
            1,
            "the supplied folder is the only one allocated"
        );
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// A caller's failed allocation is not retried: the run creates no folder
    /// and carries the caller's message as its only step-outputs warning.
    #[tokio::test]
    async fn a_failed_step_outputs_request_is_not_retried() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        let options = crate::RunWorkflowOptions {
            step_outputs_request: crate::StepOutputsRequest::Failed(
                "the caller could not allocate".to_owned(),
            ),
            ..crate::RunWorkflowOptions::default()
        };

        let summary = conductor.run_workflow("default", options).await.expect("workflow run");

        let _ = take_unified_config_resolutions();
        assert!(summary.step_outputs_dir.is_none(), "no folder was allocated");
        assert_eq!(
            summary.warnings,
            vec!["step outputs: the caller could not allocate".to_owned()],
            "the caller's failure is reported once, not replaced by a retry"
        );
        assert_eq!(
            run_dir_count(&conductor.step_outputs_root().expect("root")),
            0,
            "a failed request must not retry allocation"
        );
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// An absent request still allocates one folder at run start and reports it.
    #[tokio::test]
    async fn an_absent_step_outputs_request_allocates_its_own_run_directory() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let summary = conductor
            .run_workflow("default", crate::RunWorkflowOptions::default())
            .await
            .expect("workflow run");

        let _ = take_unified_config_resolutions();
        let outputs = summary.step_outputs_dir.expect("the run allocated a folder");
        assert!(outputs.is_dir(), "the reported folder exists: {}", outputs.display());
        assert_eq!(run_dir_count(&conductor.step_outputs_root().expect("root")), 1);
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// Explicit config-doc paths are used as-is, in order, when they exist.
    #[test]
    fn discover_config_paths_uses_explicit_paths_in_order() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = tmp.path().join("conductor_dir");
        let mut paths = RuntimeStoragePaths::new(&conductor_dir);

        let user = tmp.path().join("user.ncl");
        let generated = tmp.path().join("generated.ncl");
        std::fs::write(&user, "{}").expect("write user.ncl");
        std::fs::write(&generated, "{}").expect("write generated.ncl");

        paths.config_doc_paths =
            vec![ConfigSource::user(user.clone()), ConfigSource::generated(generated.clone())];
        paths.state_file_path = tmp.path().join("state.json");
        assert_eq!(
            discover_config_paths(&paths).expect("existing explicit paths load"),
            vec![ConfigSource::user(user), ConfigSource::generated(generated)]
        );
    }

    /// A missing explicit path is an error unless its owner marked it
    /// optional, and the error names the path.
    ///
    /// `--config` names a file the caller asked for, so skipping it silently
    /// would run against a different document set. The mediapm bridge marks
    /// its workspace documents optional because either may not exist yet.
    #[test]
    fn discover_config_paths_requires_explicit_paths_unless_optional() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = tmp.path().join("conductor_dir");
        let paths = RuntimeStoragePaths::new(&conductor_dir);

        let present = tmp.path().join("present.ncl");
        let missing = tmp.path().join("missing.ncl");
        std::fs::write(&present, "{}").expect("write present.ncl");

        let mut required = paths.clone();
        required.config_doc_paths =
            vec![ConfigSource::user(present.clone()), ConfigSource::generated(missing.clone())];
        required.state_file_path = tmp.path().join("state.json");
        let error = discover_config_paths(&required)
            .expect_err("a missing required explicit path must fail");
        assert!(
            error.to_string().contains(&missing.display().to_string()),
            "the error must name the missing path: {error}"
        );

        let mut optional = paths;
        optional.config_doc_paths = vec![
            ConfigSource::user(present.clone()),
            ConfigSource::generated(missing).with_optional(true),
        ];
        optional.state_file_path = tmp.path().join("state.json");
        assert_eq!(
            discover_config_paths(&optional).expect("an optional missing path is skipped"),
            vec![ConfigSource::user(present)]
        );
    }

    /// Standalone discovery never picks up `mediapm.ncl` at the parent.
    #[test]
    fn discover_config_paths_does_not_discover_mediapm_ncl() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = tmp.path().join("conductor_dir");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor_dir");

        let mediapm = tmp.path().join("mediapm.ncl");
        let conductor = conductor_dir.join("conductor.ncl");
        std::fs::write(&mediapm, "{}").expect("write mediapm.ncl");
        std::fs::write(&conductor, "{}").expect("write conductor.ncl");

        let paths = RuntimeStoragePaths::new(&conductor_dir);
        let found = discover_config_paths(&paths).expect("standalone discovery");
        assert!(found.contains(&ConfigSource::user(conductor)));
        assert!(!found.iter().any(|config_source| config_source.path() == mediapm));
    }

    /// The directory a run derives from its documents is absolute even when
    /// the run's root is relative.
    ///
    /// The mediapm default root is `.`, so its document path
    /// `./mediapm.conductor.ncl` has a `CurDir`-only parent; the field's
    /// contract is an absolute directory, so that `CurDir` must resolve
    /// against the process working directory rather than be carried through.
    #[test]
    fn outermost_config_dir_is_absolute_for_a_relative_root() {
        let dir =
            outermost_config_dir(&[ConfigSource::user("./mediapm.conductor.ncl")], Path::new("."));
        assert!(dir.is_absolute(), "the field is an absolute directory, got '{}'", dir.display());
        assert_eq!(dir, std::env::current_dir().expect("current dir"));
    }

    /// The directory follows the document list the run loaded, not a fresh
    /// discovery of its storage paths.
    ///
    /// A second discovery pass can see a document appear or disappear between
    /// the load and the derivation and move the root; taking the loaded list
    /// removes that window. The storage paths here would discover a document
    /// at their own root, so a discovery-based derivation cannot answer with
    /// the nested directory the loaded document implies.
    #[test]
    fn outermost_config_dir_follows_the_loaded_document_list() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        std::fs::write(tmp.path().join("conductor.ncl"), "{}").expect("write root doc");
        let storage_paths = RuntimeStoragePaths::new(tmp.path());

        let loaded = vec![ConfigSource::user(tmp.path().join("nested").join("conductor.ncl"))];
        assert_eq!(
            outermost_config_dir(&loaded, &storage_paths.conductor_dir),
            tmp.path().join("nested")
        );
    }

    /// `find_first_config` prefers `conductor.ncl` over `mediapm.ncl` at the
    /// parent.
    #[test]
    fn find_first_config_drops_mediapm_ncl() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = tmp.path().join("conductor_dir");

        let mediapm = tmp.path().join("mediapm.ncl");
        let conductor = tmp.path().join("conductor.ncl");
        std::fs::write(&mediapm, "{}").expect("write mediapm.ncl");
        std::fs::write(&conductor, "{}").expect("write conductor.ncl");

        assert_eq!(find_first_config(&conductor_dir), Some(conductor));
    }

    /// A saved state file round-trips through `save_state_file` /
    /// `load_state_file`.
    ///
    /// The root is created the way a foreground entry point creates it: a save
    /// requires the directory to exist rather than creating it, so that a pass
    /// running past its owner's teardown fails instead of resurrecting the tree.
    #[tokio::test]
    async fn state_file_roundtrip() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(&tmp.path().join("conductor_dir"));
        let gate = Arc::new(DirGate::new());
        ensure_runtime_root(&paths, &gate).await.expect("create runtime root");

        let state = ConductorState::new_empty();
        save_state_file(&paths, &state).expect("save state file");
        let loaded = load_state_file(&paths).expect("load state file");
        assert_eq!(loaded, Some(state));
    }

    /// A missing state file loads as `None`, not an error.
    #[test]
    fn state_file_missing_returns_none() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(&tmp.path().join("conductor_dir"));
        assert_eq!(load_state_file(&paths).expect("load missing state file"), None);
    }

    /// A corrupt state file surfaces as an error rather than a silent default.
    #[test]
    fn state_file_corrupt_errors() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(&tmp.path().join("conductor_dir"));
        std::fs::create_dir_all(&paths.conductor_dir).expect("create conductor dir");
        std::fs::write(&paths.state_file_path, b"not json").expect("write corrupt state");
        assert!(load_state_file(&paths).is_err());
    }

    /// Builds a conductor over a scratch directory whose state file already
    /// holds `state`, returning the conductor and the directory that must
    /// outlive it.
    fn conductor_with_state(
        state: &ConductorState,
    ) -> (mediapm_utils::temp::ManagedTempDir, Conductor<mediapm_cas::InMemoryCas>) {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        save_state_file(&paths, state).expect("seed state file");
        (
            dir,
            Conductor::new(
                paths,
                mediapm_cas::new_in_memory_cas(),
                ResolvedSecretMode::Unkeyed,
                None,
            ),
        )
    }

    /// A step ref inside `workflow_id`, so a test names the pair an
    /// invalidation request is matched against.
    fn step_ref(workflow_id: &str, step_id: &str) -> StepRef {
        StepRef { workflow_id: workflow_id.to_string(), step_id: step_id.to_string() }
    }

    fn state_with_step_instance(step: &StepRef) -> (ConductorState, Hash) {
        let key = Hash::from_content(format!("{}/{}", step.workflow_id, step.step_id).as_bytes());
        let mut state = ConductorState::new_empty();
        state.tool_call_instances.insert(
            DerivedHash::from(key),
            crate::state::ToolCallInstance {
                key_version: 8,
                attempted_key_version_nk: 8,
                tool_call_id: "echo@v1".to_string(),
                command_args: Vec::new(),
                env_vars_ck: BTreeMap::new(),
                materialized_inputs: BTreeMap::new(),
                outputs: BTreeMap::new(),
                impure_nk: false,
                invalidated_at_nk: None,
                executed_at_nk: mediapm_utils::Timestamp::default(),
                last_referenced_at_nk: mediapm_utils::Timestamp::default(),
                step_ids_nk: BTreeSet::from([step.clone()]),
            },
        );
        (state, key)
    }

    /// Builds a state with two instances: one serving `step_id` of `left`, one
    /// serving the same step id of `right`.
    fn state_with_same_step_in_two_workflows(
        left: &str,
        right: &str,
        step_id: &str,
    ) -> (ConductorState, Hash, Hash) {
        let (mut state, left_key) = state_with_step_instance(&step_ref(left, step_id));
        let (other, right_key) = state_with_step_instance(&step_ref(right, step_id));
        state.tool_call_instances.extend(other.tool_call_instances);
        (state, left_key, right_key)
    }

    /// Marking one workflow's step leaves a same-named step of another workflow
    /// alone.
    ///
    /// Step ids are unique only inside their workflow: mediapm synthesizes one
    /// workflow per media and names the steps after their media, so two media can
    /// well carry a `step-0-echo`. A request that named only the id would mark
    /// both, and the user's `media invalidate a 0` would silently discard b's
    /// cached work — the defect this test exists to catch.
    #[tokio::test]
    async fn marking_a_step_marks_only_instances_of_that_workflow() {
        let (state, left_key, right_key) =
            state_with_same_step_in_two_workflows("media.a", "media.b", "step-0-echo");
        let (_dir, conductor) = conductor_with_state(&state);

        let counts = conductor
            .invalidate_instances_for_steps(&BTreeSet::from([step_ref("media.a", "step-0-echo")]))
            .await
            .expect("mark a's step");

        assert_eq!(counts, InstanceMarkerCounts { changed: 1, unchanged: 0 });
        let on_disk = load_state_file(conductor.storage_paths())
            .expect("load state file")
            .expect("state file must exist");
        assert!(
            on_disk.tool_call_instances[&DerivedHash::from(left_key)].invalidated_at_nk.is_some(),
            "the targeted workflow's instance must be marked",
        );
        assert_eq!(
            on_disk.tool_call_instances[&DerivedHash::from(right_key)].invalidated_at_nk,
            None,
            "another workflow's same-named step must be untouched",
        );
    }

    /// Marking by step id reaches the instance that served the step, persists,
    /// and is idempotent.
    ///
    /// The marker is read by the probe, which reads the state that was loaded
    /// from the file, so a mark that stayed in memory would be invisible to the
    /// next process and to the next run in this one.
    #[tokio::test]
    async fn invalidating_instances_for_steps_marks_and_persists() {
        let step = step_ref("default", "step-0-echo");
        let (state, key) = state_with_step_instance(&step);
        let (_dir, conductor) = conductor_with_state(&state);
        let steps = BTreeSet::from([step.clone()]);

        let counts = conductor.invalidate_instances_for_steps(&steps).await.expect("mark");
        assert_eq!(counts, InstanceMarkerCounts { changed: 1, unchanged: 0 });

        let on_disk = load_state_file(conductor.storage_paths())
            .expect("load state file")
            .expect("state file must exist");
        let marked_at = on_disk.tool_call_instances[&DerivedHash::from(key)]
            .invalidated_at_nk
            .expect("the marker must reach the file");

        // A repeated mark reports the state it found and keeps the timestamp, so
        // "marked since" does not restart on every retry.
        let again = conductor.invalidate_instances_for_steps(&steps).await.expect("mark again");
        assert_eq!(again, InstanceMarkerCounts { changed: 0, unchanged: 1 });
        let on_disk = load_state_file(conductor.storage_paths())
            .expect("load state file")
            .expect("state file must exist");
        assert_eq!(
            on_disk.tool_call_instances[&DerivedHash::from(key)].invalidated_at_nk,
            Some(marked_at)
        );

        // A step no instance served reaches nothing and says so.
        let unrelated = conductor
            .invalidate_instances_for_steps(&BTreeSet::from([step_ref("default", "step-9-echo")]))
            .await
            .expect("mark an unserved step");
        assert_eq!(unrelated, InstanceMarkerCounts::default());

        let cleared = conductor.revalidate_instances_for_steps(&steps).await.expect("clear");
        assert_eq!(cleared, InstanceMarkerCounts { changed: 1, unchanged: 0 });
        let on_disk = load_state_file(conductor.storage_paths())
            .expect("load state file")
            .expect("state file must exist");
        assert_eq!(on_disk.tool_call_instances[&DerivedHash::from(key)].invalidated_at_nk, None);
    }

    /// Clearing a marker that is not there changes nothing, including the file.
    #[tokio::test]
    async fn revalidating_an_unmarked_instance_writes_nothing() {
        let step = step_ref("default", "step-0-echo");
        let (state, _key) = state_with_step_instance(&step);
        let (_dir, conductor) = conductor_with_state(&state);
        let path = conductor.storage_paths().state_file_path.clone();
        let before = std::fs::read(&path).expect("read state file");

        let counts =
            conductor.revalidate_instances_for_steps(&BTreeSet::from([step])).await.expect("clear");

        assert_eq!(counts, InstanceMarkerCounts { changed: 0, unchanged: 1 });
        assert_eq!(std::fs::read(&path).expect("read state file"), before);
    }

    /// Writes a config document declaring one workflow, at the location
    /// standalone discovery reads.
    fn write_single_workflow_config(dir: &Path, workflow: &str) {
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            workflows: mediapm_utils::value::Resolved::Explicit(vec![
                crate::config::WorkflowSpec {
                    name: workflow.to_string(),
                    ..crate::config::WorkflowSpec::default()
                },
            ]),
            ..NickelDocument::default()
        };
        std::fs::write(
            dir.join("conductor.ncl"),
            versions::encode_document(doc).expect("encode config"),
        )
        .expect("write config");
    }

    /// Builds a one-step workflow that captures the echo builtin's stdout, at
    /// the location standalone discovery reads, under the default
    /// step-output policy.
    fn write_capturing_workflow_config(dir: &Path) {
        write_capturing_workflow_config_with_policy(
            dir,
            crate::config::StepOutputPolicy::default(),
        );
    }

    /// [`write_capturing_workflow_config`] with an explicit
    /// `runtime.step_outputs` policy, so a test can prove the run reads it.
    fn write_capturing_workflow_config_with_policy(
        dir: &Path,
        step_outputs: crate::config::StepOutputPolicy,
    ) {
        use crate::config::{
            CaptureKind, InputBinding, OutputCaptureSpec, SaveMode, ToolKindSpec, ToolSpec,
            WorkflowSpec, WorkflowStepSpec,
        };

        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "echo@v1".to_string(),
                ToolSpec {
                    kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
                    name: "echo".to_string(),
                    ..ToolSpec::default()
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(vec![WorkflowSpec {
                name: "default".to_string(),
                steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                    id: "step-echo".to_string(),
                    tool: "echo@v1".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                        "text".to_string(),
                        InputBinding::String("captured".to_string()),
                    )])),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                        "out".to_string(),
                        OutputCaptureSpec {
                            name: "out".to_string(),
                            capture: CaptureKind::parse_token("stdout").expect("capture"),
                            save: mediapm_utils::value::Resolved::Explicit(SaveMode::True),
                            allow_empty: mediapm_utils::value::Resolved::Explicit(false),
                        },
                    )])),
                    runtime: mediapm_utils::value::Resolved::Explicit(Some(
                        crate::config::StepRuntime {
                            max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                        },
                    )),
                    depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                }]),
                ..WorkflowSpec::default()
            }]),
            ..NickelDocument::default()
        };
        let mut doc = doc;
        let mut runtime = doc.runtime.clone().into_value();
        runtime.conductor.step_outputs = step_outputs;
        doc.runtime = mediapm_utils::value::Resolved::Explicit(runtime);
        std::fs::write(
            dir.join("conductor.ncl"),
            versions::encode_document(doc).expect("encode config"),
        )
        .expect("write config");
    }

    /// Writes a single-workflow config that also declares `declared` in
    /// `external_data`.
    ///
    /// A declaration is what roots a hash the conductor did not produce itself,
    /// which is the case the background pass has to get right.
    fn write_single_workflow_config_declaring(dir: &Path, workflow: &str, declared: &[Hash]) {
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            workflows: mediapm_utils::value::Resolved::Explicit(vec![
                crate::config::WorkflowSpec {
                    name: workflow.to_string(),
                    ..crate::config::WorkflowSpec::default()
                },
            ]),
            external_data: mediapm_utils::value::Resolved::Explicit(
                declared
                    .iter()
                    .map(|hash| {
                        (
                            *hash,
                            crate::config::ExternalDataEntry {
                                description: mediapm_utils::value::Resolved::Explicit(None),
                                save_mode: mediapm_utils::value::Resolved::Explicit(
                                    crate::state::OutputSaveMode::Saved,
                                ),
                            },
                        )
                    })
                    .collect(),
            ),
            ..NickelDocument::default()
        };
        std::fs::write(
            dir.join("conductor.ncl"),
            versions::encode_document(doc).expect("encode config"),
        )
        .expect("write config");
    }

    /// Builds a recorded instance with no inputs and no outputs, so it is
    /// reachable only if a seed names it.
    fn bare_instance(_key: Hash) -> crate::state::ToolCallInstance {
        crate::state::ToolCallInstance {
            key_version: 8,
            attempted_key_version_nk: 8,
            tool_call_id: "echo@v1".to_string(),
            command_args: Vec::new(),
            env_vars_ck: BTreeMap::new(),
            materialized_inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            impure_nk: false,
            invalidated_at_nk: None,
            executed_at_nk: mediapm_utils::Timestamp::default(),
            last_referenced_at_nk: mediapm_utils::Timestamp::default(),
            step_ids_nk: BTreeSet::new(),
        }
    }

    /// A GC pass leaves its evictions in the state file.
    ///
    /// The pass deletes the blobs of everything it evicts, so a pass whose
    /// result stays in memory deletes the bytes and keeps the records that
    /// promised they were there. The file is the only record a later process
    /// reads, which makes the on-disk assertion the one that matters.
    #[tokio::test]
    async fn run_gc_leaves_its_evictions_in_the_state_file() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());

        let live = Hash::from_content(b"live");
        let superseded = Hash::from_content(b"superseded");
        let mut state = ConductorState::new_empty();
        // Each record is judged on its own clock, so the seeded one is what
        // survives and the one stamped at the epoch is what ages out.
        let mut live_instance = bare_instance(live);
        live_instance.last_referenced_at_nk = mediapm_utils::Timestamp::now();
        let mut superseded_instance = bare_instance(superseded);
        superseded_instance.last_referenced_at_nk = mediapm_utils::Timestamp::from_unix_nanos(0);
        state.tool_call_instances.insert(DerivedHash::from(live), live_instance);
        state.tool_call_instances.insert(DerivedHash::from(superseded), superseded_instance);
        state.conductor_gc_ran_at = mediapm_utils::Timestamp::now();
        state.step_instances = BTreeMap::from([(
            "default".to_string(),
            BTreeMap::from([("step".to_string(), DerivedHash::from(live))]),
        )]);
        save_state_file(&paths, &state).expect("seed state file");

        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.replace_resolved_state(state).expect("replace state");
        conductor.run_gc().await.expect("gc");
        conductor.shutdown().await.expect("shutdown");

        let on_disk = load_state_file(conductor.storage_paths())
            .expect("load state file")
            .expect("state file must exist");
        assert!(
            !on_disk.tool_call_instances.contains_key(&DerivedHash::from(superseded)),
            "the eviction must reach the file: {on_disk:?}",
        );
        assert!(
            on_disk.tool_call_instances.contains_key(&DerivedHash::from(live)),
            "a seeded instance survives the pass and the write",
        );
    }

    /// A document naming a payload directory that is not provisioned blocks
    /// only the step that stages it.
    ///
    /// The check used to run in the shared config loader, so GC, a config read,
    /// a passthrough command, and the background pass all refused a document
    /// over a directory none of them reads. The step worker is the one that
    /// stages the payload, so it is the one that refuses.
    #[tokio::test]
    async fn a_missing_payload_directory_blocks_only_the_step_that_stages_it() {
        use crate::config::{
            ConfigPayloadStaging, ToolKindSpec, ToolRuntime, ToolSpec, WorkflowSpec,
            WorkflowStepSpec,
        };

        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let tool_id = "script@v1";
        let document = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                tool_id.to_string(),
                ToolSpec {
                    kind: ToolKindSpec::Executable {
                        command: vec!["script".to_string()],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    name: "script".to_string(),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "tool".to_string(),
                            "inline description".to_string(),
                        )])),
                        payload_staging: mediapm_utils::Value::Resolved::Explicit(
                            ConfigPayloadStaging::InPlace,
                        ),
                        ..ToolRuntime::default()
                    }),
                    ..ToolSpec::default()
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(vec![WorkflowSpec {
                name: "default".to_string(),
                steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                    id: "step-0-script".to_string(),
                    tool: tool_id.to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(None),
                    depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                }]),
                ..WorkflowSpec::default()
            }]),
            ..NickelDocument::default()
        };
        std::fs::write(
            dir.path().join("conductor.ncl"),
            versions::encode_document(document).expect("encode config"),
        )
        .expect("write config");

        let paths = RuntimeStoragePaths::new(dir.path());
        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        conductor.run_gc().await.expect("GC reads no payload directory");
        load_unified_config(conductor.storage_paths())
            .expect("a config read needs no payload directory");

        let summary = conductor
            .run_workflow("default", crate::RunWorkflowOptions::default())
            .await
            .expect("the run reports a failed step in its summary");
        assert_eq!(
            summary.failed_steps, 1,
            "the step staging the missing payload must fail: {summary:?}"
        );
        let detail =
            summary.failed_step_details.first().expect("the failed step is named").to_string();
        assert!(
            detail.contains("is not a directory"),
            "the refusal must name the payload directory: {detail}"
        );
        assert!(detail.contains(tool_id), "the refusal must name the tool: {detail}");

        conductor.shutdown().await.expect("shutdown");
    }

    /// The builder stores both GC knobs where their triggers read them.
    ///
    /// Lifecycle values are read from the merged runtime config, not from
    /// programmatic setters.
    #[test]
    fn lifecycle_settings_read_from_runtime_config() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let content = "{ version = 14, runtime = { cas = { maintenance_interval_seconds = 11, reconstructed_cache_ttl_seconds = 13 }, conductor = { instance_ttl_seconds = 7, maintenance_interval_seconds = 9, provisioned_tools = { ttl_seconds = 0 } } } }\n";
        std::fs::create_dir_all(dir.path()).expect("create conductor dir");
        std::fs::write(dir.path().join("conductor.ncl"), content).expect("write config");
        let paths = RuntimeStoragePaths::new(dir.path());
        let runtime =
            load_unified_config_from_paths(&discover_config_paths(&paths).expect("paths"))
                .expect("config")
                .runtime;
        assert_eq!(*runtime.conductor.instance_ttl_seconds.value(), 7);
        assert_eq!(*runtime.conductor.maintenance_interval_seconds.value(), 9);
        assert_eq!(*runtime.conductor.provisioned_tools.ttl_seconds.value(), 0);
        assert_eq!(*runtime.cas.maintenance_interval_seconds.value(), 11);
        assert_eq!(*runtime.cas.reconstructed_cache_ttl_seconds.value(), 13);
    }

    /// A save publishes the whole document and leaves no temporary file.
    ///
    /// The temporary is an implementation detail of the replacement, not an
    /// artifact of it: one left behind would accumulate per crash and, worse,
    /// would be the file a later reader might pick up.
    #[test]
    fn a_saved_state_file_is_whole_and_leaves_no_temporary_file() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        let (state, key) = state_with_step_instance(&step_ref("default", "step-0-echo"));

        save_state_file(&paths, &state).expect("save state file");

        let loaded = load_state_file(&paths).expect("load state file").expect("state file exists");
        assert_eq!(loaded, state, "the file must hold the whole document");
        let written = std::fs::read_to_string(&paths.state_file_path).expect("read state file");
        assert!(
            !written.contains("\"instance_key\":"),
            "the record is filed under its key and must not repeat it: {written}",
        );
        assert!(
            written.contains(&key.to_string()),
            "the key the record is filed under must be in the file: {written}",
        );
        let mut names: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read dir")
            .map(|entry| entry.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![paths.state_file_path.file_name().expect("name").to_string_lossy().into_owned()],
            "a save must leave exactly the state file, and the record it holds is {key}",
        );
    }

    /// An interrupted save leaves the previous document in place.
    ///
    /// The bytes never reach the target except by rename, so a write that dies
    /// halfway is invisible: the file still holds the state the last good save
    /// published, and a reader — the next process — is none the wiser. Written
    /// as it was, an interrupted `File::create` would have truncated the file
    /// and the next load would have failed on a document that never existed.
    #[test]
    fn an_interrupted_save_keeps_the_previous_file_and_cleans_up() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        let (state, _key) = state_with_step_instance(&step_ref("default", "step-0-echo"));
        save_state_file(&paths, &state).expect("save the good state");
        let published = std::fs::read(&paths.state_file_path).expect("read published state");

        let failed = mediapm_utils::fs::write_atomically(&paths.state_file_path, |file| {
            file.write_all(b"{\"version\": 4, \"tool_call_inst")?;
            Err(std::io::Error::other("the disk went away"))
        });
        assert!(failed.is_err(), "the writer's failure must be reported");

        assert_eq!(
            std::fs::read(&paths.state_file_path).expect("read published state"),
            published,
            "the previous document must survive a save that never finished",
        );
        let names: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read dir")
            .map(|entry| entry.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len(), 1, "the abandoned temporary must be removed: {names:?}");
    }

    /// A save must not recreate the directory its owner removed.
    ///
    /// The write path is the last step of a background pass, so a
    /// `create_dir_all` here resurrects a removed runtime root as an orphan
    /// holding one `state.json`. Failing instead is what lets the pass stop.
    #[test]
    fn a_state_save_into_a_removed_root_does_not_recreate_it() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        let root = paths.state_file_path.parent().expect("state parent").to_path_buf();
        drop(dir);

        let error = save_state_file(&paths, &ConductorState::new_empty())
            .expect_err("a save into a removed root must fail");

        assert!(!root.exists(), "the save recreated the removed runtime root: {error}");
    }

    /// A lease taken before close must not recreate a root the owner removed.
    ///
    /// This is the Windows teardown shape: the lease creates the root, the
    /// owner removes the tree, then close waits for the already-running lease
    /// before it returns. The lease does no further creating after the release,
    /// so the removed root stays removed. A gate that let close return while a
    /// lease was still running would allow the reverse order and leave an
    /// orphan behind.
    #[tokio::test]
    async fn a_removed_runtime_root_is_not_recreated_by_a_lease_taken_before_close() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        let root = paths.state_file_path.parent().expect("state parent").to_path_buf();
        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let (created_tx, created_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let gate = Arc::clone(&conductor.runtime_gate);
        let leased_root = root.clone();
        let lease = tokio::spawn(async move {
            gate.run(move || {
                std::fs::create_dir_all(&leased_root).expect("leased root creation");
                created_tx.send(()).expect("announce creation");
                release_rx.recv().expect("release lease");
                Ok(())
            })
            .await
        });

        tokio::task::spawn_blocking(move || created_rx.recv())
            .await
            .expect("creation waiter")
            .expect("lease created the root");
        assert!(root.is_dir(), "the lease must have created the root");

        drop(dir);
        assert!(!root.exists(), "the owner removed the runtime root");

        let closer = Arc::clone(&conductor.runtime_gate);
        let close = tokio::task::spawn_blocking(move || closer.close());
        tokio::time::timeout(Duration::from_secs(10), async {
            while !conductor.runtime_gate.is_closed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("close flips its flag before waiting for the lease");
        assert!(!close.is_finished(), "close must wait for the pre-close lease");
        release_tx.send(()).expect("release lease");
        close.await.expect("close task");
        lease.await.expect("lease task").expect("leased operation");

        assert!(!root.exists(), "the removed runtime root was recreated");
    }

    /// Shutdown must refuse a later runtime-root creation, and name it.
    ///
    /// A facade that is shut down must not be able to recreate its tree: the
    /// gate is closed once the background pass settles, and a foreground entry
    /// point reached through that facade reports an `Io` error rather than
    /// silently making the directory again.
    #[tokio::test]
    async fn shutdown_refuses_further_runtime_root_creation() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(&dir.path().join("not-created"));
        let root = paths.state_file_path.parent().expect("state parent").to_path_buf();
        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.shutdown().await.expect("shutdown");

        let error = ensure_runtime_root(conductor.storage_paths(), &conductor.runtime_gate)
            .await
            .expect_err("a shut-down conductor must refuse a new runtime root");
        assert!(matches!(error, ConductorError::Io { .. }), "unexpected error: {error}");
        assert!(
            error.to_string().contains("creating the conductor runtime root"),
            "operation named in: {error}"
        );
        assert!(!root.exists(), "a refused mutation recreated the runtime root");
    }

    /// Nested gate closes settle: a conductor lease may reach CAS code.
    ///
    /// The conductor's gate and the CAS store's gate are separate. A conductor
    /// lease runs on a blocking-pool thread, so closing the CAS gate from
    /// inside it must not wait on tokio progress; closing the conductor gate
    /// then waits for that lease, which waits for the CAS lease. The second
    /// `DirGate` stands in for the CAS-side gate (the type the CAS store uses
    /// for its own mutations); the store's own gate is private to that crate.
    /// The CAS lease is released from an OS thread so no lease waits on tokio
    /// progress: `DirGate::close` may block a runtime worker by contract.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn nested_runtime_and_cas_gates_settle_without_deadlock() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        let cas_gate = Arc::new(mediapm_utils::dir_gate::DirGate::new());

        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_runtime_gate = Arc::clone(&conductor.runtime_gate);
        let release_cas_gate = Arc::clone(&cas_gate);
        let releaser = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while !(release_runtime_gate.is_closed() && release_cas_gate.is_closed())
                && std::time::Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            let _ = release_tx.send(());
        });
        let cas_run = Arc::clone(&cas_gate);
        let cas_operation = tokio::spawn(async move {
            cas_run
                .run(move || {
                    started_tx.send(()).expect("announce CAS lease");
                    release_rx.recv().expect("release CAS lease");
                    Ok(())
                })
                .await
        });
        tokio::task::spawn_blocking(move || started_rx.recv())
            .await
            .expect("CAS lease waiter")
            .expect("CAS lease started");

        let runtime_gate = Arc::clone(&conductor.runtime_gate);
        let cas_close = Arc::clone(&cas_gate);
        let nested = tokio::spawn(async move {
            runtime_gate
                .run(move || {
                    cas_close.close();
                    Ok(())
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while !cas_gate.is_closed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the conductor lease must reach the CAS gate");
        assert!(!cas_operation.is_finished(), "the CAS close waits for its lease");

        let shutdown = tokio::spawn(async move { conductor.shutdown().await });

        tokio::time::timeout(Duration::from_secs(15), async {
            cas_operation.await.expect("CAS operation task").expect("CAS operation");
            nested.await.expect("nested task").expect("nested operation");
            shutdown.await.expect("shutdown task").expect("shutdown");
        })
        .await
        .expect("nested gate closes deadlocked");
        releaser.join().expect("release thread");
    }

    /// The loop stops when its root is removed, and stays stopped.
    ///
    /// Mirrors `the_background_loop_runs_a_pass_and_stops_on_shutdown`, which
    /// proves the loop runs a pass on its interval. This one removes the root and
    /// then brings it back: a loop that stopped writes nothing, while a loop that
    /// kept running would run a pass in the second window and publish the state
    /// file again. That second window is what makes the break observable rather
    /// than merely consistent with the strict write path, which keeps a removed
    /// root removed whether the loop stops or not.
    #[tokio::test]
    async fn the_background_loop_stops_when_its_root_is_removed() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let state = ConductorState::new_empty();
        save_state_file(&paths, &state).expect("seed state file");
        let root = paths.state_file_path.parent().expect("state parent").to_path_buf();
        let state_file = paths.state_file_path.clone();

        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.maintenance_interval_seconds = 1;
        conductor.replace_resolved_state(state).expect("replace state");
        conductor.start_background_maintenance();
        tokio::time::sleep(Duration::from_secs(2)).await;

        drop(dir);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(!root.exists(), "a removed runtime root must not be recreated by the loop");

        std::fs::create_dir_all(&root).expect("recreate the runtime root");
        tokio::time::sleep(Duration::from_secs(2)).await;
        conductor.shutdown().await.expect("shutdown");

        // Removed before the assertion, not after: the tempdir that owned this
        // path is already dropped, so a failure here would otherwise leave the
        // recreated root behind for the workspace janitor to find.
        let wrote_a_pass = state_file.exists();
        mediapm_utils::temp::remove_dir_all_with_retry(&root).expect("remove the recreated root");
        assert!(!wrote_a_pass, "a stopped loop must not run a pass after its root comes back");
    }

    /// A guard whose task has ended does not block the next one.
    ///
    /// The loop stops on its own when its runtime root goes, and it leaves its
    /// guard in the slot while doing so. A conductor that read that spent guard as
    /// running would never maintain anything again, so the restart is the
    /// property: the epoch the first loop published moves once the root is back.
    /// Stopping through `shutdown` does not exercise this, because that empties
    /// the slot on its way out.
    #[tokio::test]
    async fn a_stopped_background_loop_can_be_started_again() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let root = paths.state_file_path.parent().expect("state parent").to_path_buf();
        let live = Hash::from_content(b"live");
        let mut state = ConductorState::new_empty();
        state.tool_call_instances.insert(DerivedHash::from(live), bare_instance(live));
        state.step_instances = BTreeMap::from([(
            "default".to_string(),
            BTreeMap::from([("step".to_string(), DerivedHash::from(live))]),
        )]);
        save_state_file(&paths, &state).expect("seed state file");

        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.maintenance_interval_seconds = 1;
        conductor.replace_resolved_state(state).expect("replace state");
        conductor.start_background_maintenance();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let after_stopping = loop {
            let ran_at = conductor.get_state().expect("state").conductor_gc_ran_at;
            if ran_at > mediapm_utils::Timestamp::from_unix_nanos(0) {
                break ran_at;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the first loop must have run a pass before it stopped: {ran_at:?}",
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };

        drop(dir);
        // The loop checks for a missing runtime root at the top of each
        // iteration and after its next wake; give it an interval to observe the
        // removal before starting a replacement loop.
        tokio::time::sleep(Duration::from_secs(2)).await;

        std::fs::create_dir_all(&root).expect("recreate the runtime root");
        write_single_workflow_config(&root, "default");
        conductor.start_background_maintenance();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let after_restarting = loop {
            let ran_at = conductor.get_state().expect("state").conductor_gc_ran_at;
            if ran_at > after_stopping {
                break ran_at;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "a guard whose task has ended must not block a new loop: {after_stopping:?} then {ran_at:?}",
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        conductor.shutdown().await.expect("shutdown");

        // Removed before the assertion, not after: the tempdir that owned this
        // path is already dropped, so a failure here would otherwise leave the
        // recreated root behind for the workspace janitor to find.
        mediapm_utils::temp::remove_dir_all_with_retry(&root).expect("remove the recreated root");
        assert!(
            after_restarting > after_stopping,
            "a guard whose task has ended must not block a new loop: {after_stopping:?} then \
             {after_restarting:?}",
        );
    }

    /// A removed root reads as gone, and an existing one does not.
    #[test]
    fn runtime_root_is_gone_tracks_the_state_directory() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        std::fs::create_dir_all(paths.state_file_path.parent().expect("state parent"))
            .expect("create root");
        assert!(!runtime_root_is_gone(&paths), "an existing root is not gone");

        drop(dir);
        assert!(runtime_root_is_gone(&paths), "a removed root must read as gone");
    }

    /// A foreground entry point creates the root it is about to write into.
    #[tokio::test]
    async fn ensure_runtime_root_creates_the_state_directory() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(&dir.path().join("nested").join("runtime"));
        let gate = Arc::new(DirGate::new());

        ensure_runtime_root(&paths, &gate).await.expect("create root");

        assert!(paths.state_file_path.parent().expect("state parent").is_dir());
    }

    /// The background loop runs a pass on its interval and stops on shutdown.
    ///
    /// The pass is observable through the GC epoch, which only a completed pass
    /// advances, and through the file it writes: a loop that ran the cycle and
    /// dropped the result would show the first and not the second.
    #[tokio::test]
    async fn the_background_loop_runs_a_pass_and_stops_on_shutdown() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let live = Hash::from_content(b"live");
        let mut state = ConductorState::new_empty();
        state.tool_call_instances.insert(DerivedHash::from(live), bare_instance(live));
        state.step_instances = BTreeMap::from([(
            "default".to_string(),
            BTreeMap::from([("step".to_string(), DerivedHash::from(live))]),
        )]);
        save_state_file(&paths, &state).expect("seed state file");

        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.maintenance_interval_seconds = 1;
        conductor.replace_resolved_state(state).expect("replace state");
        conductor.start_background_maintenance();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let after = loop {
            let after = conductor.get_state().expect("state");
            if after.conductor_gc_ran_at > mediapm_utils::Timestamp::from_unix_nanos(0) {
                break after;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "at least one pass must have completed: {:?}",
                after.conductor_gc_ran_at,
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        conductor.shutdown().await.expect("shutdown");
        let on_disk = load_state_file(conductor.storage_paths())
            .expect("load state file")
            .expect("state file must exist");
        assert_eq!(
            on_disk.conductor_gc_ran_at, after.conductor_gc_ran_at,
            "the pass must publish the state it computed",
        );
    }

    /// The first maintenance pass waits for the first workflow run.
    ///
    /// The interval is an hour, so it cannot elapse during the test. That makes
    /// the two halves deterministic: after the loop reaches its wait no pass can
    /// have started (a pass at spawn would never reach the wait at all), and the
    /// only thing that can start one afterwards is the notify a finished run
    /// sends once it has released `state_gate`. The probe reports a pass when it
    /// starts, so this asserts ordering rather than the GC epoch a completed
    /// pass would leave behind, which cannot tell "started after the run" from
    /// "started before it and finished after".
    #[tokio::test]
    async fn the_first_maintenance_pass_waits_for_the_first_workflow_run() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.maintenance_interval_seconds = 3600;
        conductor.start_background_maintenance();

        tokio::time::timeout(
            Duration::from_secs(10),
            conductor.maintenance_probe.waiting.notified(),
        )
        .await
        .expect("the first pass must reach its wait before running");
        assert_eq!(
            conductor.maintenance_probe.passes.load(Ordering::SeqCst),
            0,
            "no pass may start before a run has finished",
        );

        // The background task's startup config load shares this thread-local under
        // #[tokio::test]'s current-thread runtime.
        let _ = take_unified_config_resolutions();
        conductor
            .run_workflow("default", crate::RunWorkflowOptions::default())
            .await
            .expect("workflow run");

        tokio::time::timeout(
            Duration::from_secs(10),
            conductor.maintenance_probe.started.notified(),
        )
        .await
        .expect("the finished run must wake the first pass");
        assert_eq!(
            conductor.maintenance_probe.passes.load(Ordering::SeqCst),
            1,
            "exactly the first pass runs, woken by the run rather than the interval",
        );
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// A pass reuses the last run's merge only while the sources are unchanged.
    ///
    /// The cache is the pass's own, so the three calls below are the three
    /// states it can see: empty, unchanged, and rewritten. A reuse that ignored
    /// the bytes would return the stale document on the third call.
    #[test]
    fn a_maintenance_pass_reuses_a_config_until_a_source_changes() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let config_paths = vec![ConfigSource::user(dir.path().join("conductor.ncl"))];
        let cached = std::sync::Mutex::new(None);

        let (first, reused) = unified_config_for_pass(&config_paths, &cached).expect("first load");
        assert!(!reused, "an empty cache cannot be reused");
        assert!(first.workflows.contains_key("default"), "the first load reads the file");

        let (second, reused) =
            unified_config_for_pass(&config_paths, &cached).expect("second load");
        assert!(reused, "unchanged sources reuse the cached merge");
        assert_eq!(
            second.workflows.keys().collect::<Vec<_>>(),
            first.workflows.keys().collect::<Vec<_>>(),
            "the reused document is the cached one",
        );

        write_single_workflow_config(dir.path(), "rewritten");
        let _ = take_unified_config_resolutions();
        let (third, reused) = unified_config_for_pass(&config_paths, &cached).expect("third load");
        assert!(!reused, "a rewritten source forces a reload");
        assert!(third.workflows.contains_key("rewritten"), "the reload carries the new content");
        assert!(!third.workflows.contains_key("default"), "the stale workflow is gone");
    }

    /// Shutting down joins the maintenance task instead of only cancelling it.
    ///
    /// The probe records the loop task's drop, so the assertion is about the
    /// task having been awaited: a `shutdown` that aborted without awaiting
    /// would return with the task still alive. The wakeup permit left afterwards
    /// would start a pass on a live loop, so no pass after the join is the second
    /// half of the same property.
    #[tokio::test]
    async fn shutdown_joins_the_background_maintenance_task() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.maintenance_interval_seconds = 3600;
        conductor.start_background_maintenance();

        tokio::time::timeout(
            Duration::from_secs(10),
            conductor.maintenance_probe.waiting.notified(),
        )
        .await
        .expect("the first pass must reach its wait before running");
        conductor.shutdown().await.expect("conductor shutdown");

        assert!(
            conductor.maintenance_probe.stopped.load(Ordering::SeqCst),
            "shutdown must await the maintenance task, not only cancel it",
        );
        conductor.maintenance_wakeup.notify_one();
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            conductor.maintenance_probe.passes.load(Ordering::SeqCst),
            0,
            "a task the shutdown joined cannot consume the leftover wakeup",
        );
    }

    /// The next pass is due one interval after the previous one completed.
    ///
    /// A pass held open across three intervals proves the deadline is armed on
    /// completion, not on start: with a start-relative deadline the next pass
    /// would be due immediately once the hold ends.
    #[tokio::test(start_paused = true)]
    async fn the_interval_starts_after_a_pass_completes() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.maintenance_interval_seconds = 60;
        conductor.start_background_maintenance();

        conductor.maintenance_probe.waiting.notified().await;
        conductor.maintenance_probe.arm_pass_gate();
        conductor.maintenance_wakeup.notify_one();
        conductor.maintenance_probe.pass_gate_entered.notified().await;

        tokio::time::advance(Duration::from_secs(180)).await;
        assert_eq!(
            conductor.maintenance_probe.passes.load(Ordering::SeqCst),
            1,
            "a pass still running does not arm the next one"
        );

        conductor.maintenance_probe.release_pass_gate();
        conductor.maintenance_probe.completed_notify.notified().await;
        // Let the loop register its sleep before moving the clock past it.
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }

        tokio::time::advance(Duration::from_secs(59)).await;
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            conductor.maintenance_probe.passes.load(Ordering::SeqCst),
            1,
            "one second short of the interval starts nothing"
        );

        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            conductor.maintenance_probe.passes.load(Ordering::SeqCst),
            2,
            "the interval is counted from completion"
        );

        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// A completed pass hands CAS maintenance to the CAS loop only after it has
    /// released `state_gate`, and never runs it itself.
    #[tokio::test(start_paused = true)]
    async fn a_completed_pass_hands_cas_maintenance_off_after_releasing_the_gate() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let handed_off = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let gate_was_free = Arc::new(AtomicBool::new(false));
        let gate = Arc::clone(&conductor.state_gate);
        let handed_off_in = Arc::clone(&handed_off);
        let gate_was_free_in = Arc::clone(&gate_was_free);
        conductor.cas_maintenance_handoff = Some(Arc::new(move || {
            handed_off_in.fetch_add(1, Ordering::SeqCst);
            if gate.try_lock().is_ok() {
                gate_was_free_in.store(true, Ordering::SeqCst);
            }
        }));
        conductor.maintenance_interval_seconds = 3600;
        conductor.start_background_maintenance();

        conductor.maintenance_wakeup.notify_one();
        conductor.maintenance_probe.completed_notify.notified().await;

        assert_eq!(
            handed_off.load(Ordering::SeqCst),
            1,
            "a completed pass must wake the CAS maintenance loop"
        );
        assert!(
            gate_was_free.load(Ordering::SeqCst),
            "the handoff runs after `state_gate` is released, never while it is held"
        );

        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// The background pass runs conductor state GC only, never CAS
    /// maintenance, which belongs to the CAS store's own loop.
    ///
    /// The observable is a constraint with a base no object backs: both CAS
    /// maintenance entry points (`run_maintenance_cycle` and
    /// `prune_constraints`) drop such a base, so a pass that ran either would
    /// leave the constraint smaller. The store's loop is opened with a zero
    /// interval, which disables its scheduled pass, so the constraint surviving
    /// means nothing ran a CAS maintenance pass. The completed-pass counter is
    /// the second half of the same claim.
    #[tokio::test(start_paused = true)]
    async fn a_background_pass_runs_no_cas_maintenance() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        let cas = mediapm_cas::FileSystemCas::open_with_options(
            &dir.path().join("cas"),
            &mediapm_cas::CasOpenOptions {
                maintenance_interval: Duration::ZERO,
                ..mediapm_cas::CasOpenOptions::default()
            },
        )
        .await
        .expect("open file CAS");
        let target =
            cas.put(bytes::Bytes::from_static(b"a constraint target")).await.expect("put target");
        let dead_base = Hash::from_content(b"a base nothing stores");
        cas.set_constraint(target, BTreeSet::from([dead_base])).await.expect("set constraint");
        write_single_workflow_config_declaring(dir.path(), "default", &[target]);

        let mut conductor = Conductor::new(paths, cas, ResolvedSecretMode::Unkeyed, None);
        conductor.maintenance_interval_seconds = 3600;
        conductor.start_background_maintenance();

        conductor.maintenance_wakeup.notify_one();
        conductor.maintenance_probe.completed_notify.notified().await;

        assert_eq!(
            conductor.cas().maintenance_completed_passes(),
            0,
            "the conductor pass must not run a CAS maintenance pass",
        );
        assert_eq!(
            conductor.cas().get_constraint(target).await.expect("read constraint"),
            BTreeSet::from([dead_base]),
            "the conductor pass must not prune CAS constraints",
        );

        conductor.shutdown().await.expect("conductor shutdown");
        let cas = Arc::clone(conductor.cas());
        drop(conductor);
        let Ok(cas) = Arc::try_unwrap(cas) else {
            panic!("the conductor dropped every CAS handle");
        };
        cas.close().await;
    }

    /// Shutting down while a pass is in flight stops it without a temp leak.
    ///
    /// The gate is held so the woken pass blocks on it instead of finishing:
    /// that is the abort-and-await path, not the already-idle one the existing
    /// shutdown test covers. After `shutdown` returns, the task must be joined
    /// (the probe records its drop) and the runtime tmp tree removed.
    #[tokio::test]
    async fn shutdown_stops_a_pass_waiting_for_the_gate() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.maintenance_interval_seconds = 3600;
        conductor.start_background_maintenance();
        conductor.maintenance_probe.waiting.notified().await;

        let gate = Arc::clone(&conductor.state_gate);
        let held = gate.lock().await;
        conductor.maintenance_wakeup.notify_one();
        conductor.maintenance_probe.started.notified().await;
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }

        tokio::time::timeout(Duration::from_secs(10), conductor.shutdown())
            .await
            .expect("shutdown must not wait for the blocked pass")
            .expect("conductor shutdown");
        drop(held);

        assert!(
            conductor.maintenance_probe.stopped.load(Ordering::SeqCst),
            "shutdown must await the aborted pass, not only abort it",
        );
        assert!(
            !conductor.storage_paths().conductor_tmp_dir.exists(),
            "shutdown removes the runtime tmp root after stopping the pass",
        );
    }

    /// Foreground work makes the pass pause at a safe boundary, and the next
    /// pass resumes from the persisted cursor.
    #[tokio::test]
    async fn a_pass_pauses_for_foreground_work_and_resumes_from_the_cursor() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let cas = mediapm_cas::new_in_memory_cas();
        let orphan =
            cas.put(bytes::Bytes::from_static(b"an orphan payload")).await.expect("put orphan");
        let conductor = Conductor::new(paths, cas, ResolvedSecretMode::Unkeyed, None);
        let foreground = std::sync::atomic::AtomicUsize::new(1);
        let cancelled = AtomicBool::new(false);

        let (outcome, _interval) = maintenance_pass(
            &*conductor.cas,
            conductor.storage_paths(),
            &conductor.state,
            &conductor.last_run_config,
            PassControl {
                gate: &conductor.state_gate,
                runtime_gate: &conductor.runtime_gate,
                cursor_path: &conductor.maintenance_cursor_path,
                foreground: &foreground,
                cancelled: &cancelled,
            },
        )
        .await
        .expect("paused pass");

        assert!(
            matches!(outcome, MaintenancePassOutcome::Paused),
            "a waiting foreground operation must pause the pass"
        );
        assert!(conductor.cas.get(orphan).await.is_err(), "the unit before the pause ran");
        assert!(
            conductor.maintenance_cursor_path.exists(),
            "a paused pass persists its resume point"
        );

        foreground.store(0, Ordering::SeqCst);
        let (outcome, _interval) = maintenance_pass(
            &*conductor.cas,
            conductor.storage_paths(),
            &conductor.state,
            &conductor.last_run_config,
            PassControl {
                gate: &conductor.state_gate,
                runtime_gate: &conductor.runtime_gate,
                cursor_path: &conductor.maintenance_cursor_path,
                foreground: &foreground,
                cancelled: &cancelled,
            },
        )
        .await
        .expect("resumed pass");

        assert!(
            matches!(outcome, MaintenancePassOutcome::Completed { .. }),
            "with no foreground waiter the pass finishes"
        );
        assert!(!conductor.maintenance_cursor_path.exists(), "a completed pass clears the cursor");
    }

    /// A corrupt cursor is ignored: the pass runs fully and functionality is
    /// unaffected.
    #[tokio::test(start_paused = true)]
    async fn a_corrupt_maintenance_cursor_does_not_break_a_pass() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        let cursor_path = conductor.maintenance_cursor_path.clone();
        std::fs::create_dir_all(cursor_path.parent().expect("cursor parent"))
            .expect("create cursor dir");
        std::fs::write(&cursor_path, b"{ not a cursor").expect("write corrupt cursor");
        conductor.maintenance_interval_seconds = 3600;
        conductor.start_background_maintenance();

        conductor.maintenance_wakeup.notify_one();
        conductor.maintenance_probe.completed_notify.notified().await;

        assert_eq!(
            conductor.maintenance_probe.completed.load(Ordering::SeqCst),
            1,
            "a corrupt cursor must not stop the pass"
        );
        assert!(!cursor_path.exists(), "the completed pass clears the cursor");

        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// A poisoned guard slot is recovered, not panicked on.
    ///
    /// `shutdown` is awaited immediately before a command's `process::exit`, so
    /// a panic here would replace the exit code the command already decided
    /// with 101. The slot is one `Option`, so the value behind the poison is
    /// still well formed.
    #[tokio::test]
    async fn shutdown_recovers_a_poisoned_background_maintenance_slot() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        let conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        let slot = &conductor.background_maintenance;
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _held = slot.lock().expect("a fresh lock");
            panic!("poison the guard slot on purpose");
        }));
        assert!(poisoned.is_err(), "the panic must unwind through the lock");
        assert!(slot.is_poisoned(), "the slot is poisoned");

        conductor.shutdown().await.expect("a poisoned slot must not fail the shutdown");
        assert!(
            !conductor.storage_paths().conductor_tmp_dir.exists(),
            "the shutdown still removes the runtime tmp root",
        );
    }

    /// The background pass runs the full cycle: it keeps what the document
    /// declares and reclaims what nothing names.
    ///
    /// Both halves are the point, and they are one pass apart. A declared hash is
    /// a root, so bytes the application supplied through a document survive the
    /// timer — which is what makes the cycle safe unattended. The same pass must
    /// still collect a blob neither a record nor a declaration names, or
    /// unattended maintenance would never free anything and the cycle would be
    /// maintenance in name only.
    #[tokio::test(start_paused = true)]
    async fn a_background_pass_keeps_declared_bytes_and_reclaims_orphans() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        let live = Hash::from_content(b"live");
        let mut state = ConductorState::new_empty();
        state.tool_call_instances.insert(DerivedHash::from(live), bare_instance(live));
        state.step_instances = BTreeMap::from([(
            "default".to_string(),
            BTreeMap::from([("step".to_string(), DerivedHash::from(live))]),
        )]);
        save_state_file(&paths, &state).expect("seed state file");

        let cas = mediapm_cas::new_in_memory_cas();
        let declared = cas
            .put(bytes::Bytes::from_static(b"a payload the document declares"))
            .await
            .expect("put declared payload");
        let orphan = cas
            .put(bytes::Bytes::from_static(b"a payload nothing names"))
            .await
            .expect("put orphan payload");
        write_single_workflow_config_declaring(dir.path(), "default", &[declared]);

        let mut conductor = Conductor::new(paths, cas, ResolvedSecretMode::Unkeyed, None);
        conductor.maintenance_interval_seconds = 3600;
        conductor.replace_resolved_state(state).expect("replace state");
        conductor.start_background_maintenance();

        conductor.maintenance_wakeup.notify_one();
        conductor.maintenance_probe.completed_notify.notified().await;
        conductor.shutdown().await.expect("shutdown");
        let swept = conductor.get_state().expect("state");
        assert!(
            swept.conductor_gc_ran_at > mediapm_utils::Timestamp::from_unix_nanos(0),
            "the background pass must have run, or neither half proves anything: {:?}",
            swept.conductor_gc_ran_at,
        );
        assert!(
            conductor.cas().get(declared).await.is_ok(),
            "a declared hash is a root, so the pass must keep its bytes",
        );
        assert!(
            conductor.cas().get(orphan).await.is_err(),
            "a blob no record and no declaration names is an orphan the pass reclaims",
        );
    }

    /// Dropping the facade cancels the loop, and no later pass reaches the file.
    ///
    /// The guard's `Drop` aborts the task, so a facade that goes away takes its
    /// maintenance with it. What is observable from outside is the write: a pass
    /// that kept running would keep advancing the epoch in the state file, and a
    /// pass that was aborted mid-flight after the facade was gone cannot have
    /// written, because the writer is the same code the guard stopped.
    #[tokio::test]
    async fn dropping_the_facade_cancels_the_pass() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_single_workflow_config(dir.path(), "default");
        let paths = RuntimeStoragePaths::new(dir.path());
        let live = Hash::from_content(b"live");
        let mut state = ConductorState::new_empty();
        state.tool_call_instances.insert(DerivedHash::from(live), bare_instance(live));
        state.step_instances = BTreeMap::from([(
            "default".to_string(),
            BTreeMap::from([("step".to_string(), DerivedHash::from(live))]),
        )]);
        save_state_file(&paths, &state).expect("seed state file");

        let state_path = paths.state_file_path.clone();
        let mut conductor = Conductor::new(
            paths,
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.maintenance_interval_seconds = 1;
        conductor.replace_resolved_state(state).expect("replace state");
        conductor.start_background_maintenance();
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(conductor);

        let settled = load_state_file(&RuntimeStoragePaths::new(dir.path()))
            .expect("load state file")
            .expect("state file must exist");
        tokio::time::sleep(Duration::from_millis(2_200)).await;
        let later = load_state_file(&RuntimeStoragePaths::new(dir.path()))
            .expect("load state file")
            .expect("state file must exist");
        assert_eq!(
            later.conductor_gc_ran_at,
            settled.conductor_gc_ran_at,
            "a dropped facade must not keep passing over {}",
            state_path.display(),
        );
    }

    /// The configured state file path relocates the state file.
    ///
    /// The custom path's directory is the root, so it is created the way a
    /// foreground entry point creates it before the save that needs it.
    #[tokio::test]
    async fn state_file_path_is_configurable() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let custom = tmp.path().join("custom").join("state.json");
        let mut paths = RuntimeStoragePaths::new(&tmp.path().join("conductor_dir"));
        paths.config_doc_paths = Vec::new();
        paths.state_file_path = custom.clone();
        let gate = Arc::new(DirGate::new());
        ensure_runtime_root(&paths, &gate).await.expect("create runtime root");

        let state = ConductorState::new_empty();
        save_state_file(&paths, &state).expect("save state file");
        assert!(custom.exists());
        assert_eq!(load_state_file(&paths).expect("load state file"), Some(state));
    }

    fn migrated_hit_echo_tool() -> crate::config::ToolSpec {
        crate::config::ToolSpec {
            kind: crate::config::ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
            name: "echo".to_string(),
            ..crate::config::ToolSpec::default()
        }
    }

    #[cfg(windows)]
    fn migrated_hit_fail_tool() -> crate::config::ToolSpec {
        crate::config::ToolSpec {
            kind: crate::config::ToolKindSpec::Executable {
                command: vec!["cmd".to_string(), "/C".to_string(), "exit 1".to_string()],
                env_vars: std::collections::BTreeMap::new(),
                success_codes: vec![0],
            },
            name: "fail".to_string(),
            ..crate::config::ToolSpec::default()
        }
    }

    #[cfg(not(windows))]
    fn migrated_hit_fail_tool() -> crate::config::ToolSpec {
        crate::config::ToolSpec {
            kind: crate::config::ToolKindSpec::Executable {
                command: vec!["/bin/sh".to_string(), "-c".to_string(), "exit 1".to_string()],
                env_vars: std::collections::BTreeMap::new(),
                success_codes: vec![0],
            },
            name: "fail".to_string(),
            ..crate::config::ToolSpec::default()
        }
    }

    fn migrated_hit_workflow_doc(fail_second: bool) -> crate::config::NickelDocument {
        use crate::config::{
            CaptureKind, OutputCaptureSpec, SaveMode, WorkflowSpec, WorkflowStepSpec,
        };

        let second = if fail_second {
            WorkflowStepSpec {
                id: "step-b".to_string(),
                tool: "fail@v1".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(std::collections::BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(std::collections::BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["step-a".to_string()]),
            }
        } else {
            WorkflowStepSpec {
                id: "step-b".to_string(),
                tool: "echo@v1".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(std::collections::BTreeMap::from(
                    [(
                        "text".to_string(),
                        crate::config::InputBinding::String("world".to_string()),
                    )],
                )),
                outputs: mediapm_utils::value::Resolved::Explicit(
                    std::collections::BTreeMap::from([(
                        "out".to_string(),
                        OutputCaptureSpec {
                            name: "out".to_string(),
                            capture: CaptureKind::parse_token("stdout").expect("capture"),
                            save: mediapm_utils::value::Resolved::Explicit(SaveMode::True),
                            allow_empty: mediapm_utils::value::Resolved::Explicit(false),
                        },
                    )]),
                ),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["step-a".to_string()]),
            }
        };

        let mut tools =
            std::collections::BTreeMap::from([("echo@v1".to_string(), migrated_hit_echo_tool())]);
        if fail_second {
            tools.insert("fail@v1".to_string(), migrated_hit_fail_tool());
        }

        crate::config::NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(tools),
            workflows: mediapm_utils::value::Resolved::Explicit(vec![WorkflowSpec {
                name: "default".to_string(),
                steps: mediapm_utils::value::Resolved::Explicit(vec![
                    WorkflowStepSpec {
                        id: "step-a".to_string(),
                        tool: "echo@v1".to_string(),
                        inputs: mediapm_utils::value::Resolved::Explicit(
                            std::collections::BTreeMap::from([(
                                "text".to_string(),
                                crate::config::InputBinding::String("hello".to_string()),
                            )]),
                        ),
                        outputs: mediapm_utils::value::Resolved::Explicit(
                            std::collections::BTreeMap::from([(
                                "out".to_string(),
                                OutputCaptureSpec {
                                    name: "out".to_string(),
                                    capture: CaptureKind::parse_token("stdout").expect("capture"),
                                    save: mediapm_utils::value::Resolved::Explicit(SaveMode::True),
                                    allow_empty: mediapm_utils::value::Resolved::Explicit(false),
                                },
                            )]),
                        ),
                        runtime: mediapm_utils::value::Resolved::Explicit(Some(
                            crate::config::StepRuntime {
                                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                            },
                        )),
                        depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                    },
                    second,
                ]),
                ..WorkflowSpec::default()
            }]),
            ..crate::config::NickelDocument::default()
        }
    }

    fn downgrade_step_a_instance_to_v7(state: &mut crate::state::ConductorState) -> DerivedHash {
        use crate::instance_key::{V7_INSTANCE_KEY_VERSION, derive_instance_key_v7};

        let step_a_key = state
            .step_instances
            .get("default")
            .and_then(|m| m.get("step-a"))
            .copied()
            .expect("step-a pointer");
        let mut step_a =
            state.tool_call_instances.get(&step_a_key).cloned().expect("step-a instance");
        let unkeyed_args: Vec<Hash> = step_a
            .command_args
            .iter()
            .copied()
            .map(|value| value.as_unkeyed().expect("a legacy key argument is unkeyed"))
            .collect();
        let v7_hash = derive_instance_key_v7(&step_a.tool_call_id, &unkeyed_args);
        let v7_key = DerivedHash::from(v7_hash);
        assert_ne!(v7_key, step_a_key, "downgrade requires a different v7 key");
        step_a.key_version = V7_INSTANCE_KEY_VERSION;
        step_a.attempted_key_version_nk = V7_INSTANCE_KEY_VERSION;
        state.tool_call_instances.remove(&step_a_key);
        state.tool_call_instances.insert(v7_key, step_a);
        state
            .step_instances
            .get_mut("default")
            .expect("workflow map")
            .insert("step-a".to_string(), v7_key);
        v7_key
    }

    /// A migrated cache hit must keep `step_instances` consistent even when the
    /// workflow later fails.
    ///
    /// Re-keying removes the old instance key and stores the migrated instance
    /// under the new key in the same settlement write, so the step pointer must
    /// move to that live key immediately. A later step failure must not leave
    /// the pointer dangling at the removed key.
    #[tokio::test]
    async fn migrated_hit_keeps_step_instance_pointer_consistent_after_later_workflow_failure() {
        // Arrange: run once so step-a is recorded, then downgrade it to v7.
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let config_path = dir.path().join("conductor.ncl");
        std::fs::write(
            &config_path,
            versions::encode_document(migrated_hit_workflow_doc(false)).expect("encode config"),
        )
        .expect("write config");

        let paths = RuntimeStoragePaths::new(dir.path());
        let conductor = Conductor::new(
            paths.clone(),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor
            .run_workflow("default", crate::RunWorkflowOptions::default())
            .await
            .expect("initial workflow run");

        let _ = take_unified_config_resolutions();
        let mut state = conductor.get_state().expect("state");
        let v7_key = downgrade_step_a_instance_to_v7(&mut state);
        conductor.replace_resolved_state(state).expect("replace downgraded state");
        save_state_file(&paths, conductor.get_state().as_ref().expect("state"))
            .expect("persist downgraded state");

        std::fs::write(
            &config_path,
            versions::encode_document(migrated_hit_workflow_doc(true)).expect("encode config"),
        )
        .expect("write failing config");

        // Act: re-run so step-a migrates on a cache hit, then step-b fails.
        let run = conductor.run_workflow("default", crate::RunWorkflowOptions::default()).await;
        assert!(
            run.is_err() || run.as_ref().is_ok_and(|summary| summary.failed_steps > 0),
            "workflow must fail because step-b fails: {run:?}"
        );

        // Assert: the pointer moved off the removed v7 key and remains live.
        let state = conductor.get_state().expect("state after failed run");
        let mapped = state
            .step_instances
            .get("default")
            .and_then(|m| m.get("step-a"))
            .copied()
            .expect("step-a pointer after failure");
        assert_ne!(mapped, v7_key, "migrated hit must move the pointer off the old key");
        let instance = state
            .tool_call_instances
            .get(&mapped)
            .expect("migrated live instance must exist after workflow failure");
        assert_eq!(
            instance.key_version,
            crate::instance_key::INSTANCE_KEY_VERSION,
            "migrated instance must be recorded at latest key version",
        );
        assert_eq!(
            instance.attempted_key_version_nk,
            crate::instance_key::INSTANCE_KEY_VERSION,
            "successful migration must advance attempted key version",
        );
        assert!(
            !state.tool_call_instances.contains_key(&v7_key),
            "old re-keyed key must be removed in the same settlement write",
        );
        conductor.shutdown().await.expect("conductor shutdown");
    }

    /// Facade tool passthrough resolves tools by exact catalogue key only.
    #[tokio::test]
    async fn run_tool_passthrough_resolves_tools_by_exact_catalog_id_only() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let doc = crate::config::NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(std::collections::BTreeMap::from([(
                "mediapm.tools.echo@somehash".to_string(),
                crate::config::ToolSpec {
                    kind: crate::config::ToolKindSpec::Builtin {
                        builtin_id: "echo@v1".to_string(),
                    },
                    name: "mediapm.tools.echo@somehash".to_string(),
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    inputs: mediapm_utils::value::Resolved::Explicit(
                        std::collections::BTreeMap::new(),
                    ),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(
                        std::collections::BTreeMap::new(),
                    ),
                    outputs: mediapm_utils::value::Resolved::Explicit(
                        std::collections::BTreeMap::new(),
                    ),
                    runtime: mediapm_utils::value::Resolved::Explicit(
                        crate::config::ToolRuntime::default(),
                    ),
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            ..crate::config::NickelDocument::default()
        };
        std::fs::write(
            dir.path().join("conductor.ncl"),
            versions::encode_document(doc).expect("encode config"),
        )
        .expect("write config");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );

        // Bare logical id must not resolve.
        let err = conductor
            .run_tool_passthrough("echo", &[])
            .await
            .expect_err("bare logical id must not resolve");
        assert!(
            err.to_string().contains("not found in unified config"),
            "bare logical id should be a lookup error: {err}"
        );

        // Exact catalog key resolves (then fails because builtins have no process).
        let _ = take_unified_config_resolutions();
        let err = conductor
            .run_tool_passthrough("mediapm.tools.echo@somehash", &[])
            .await
            .expect_err("builtin tool has no executable process");
        assert!(
            err.to_string().contains("no executable process"),
            "exact key should resolve past lookup: {err}"
        );
    }

    /// An import into one of several documents keeps a declared save policy.
    ///
    /// The import declares a hash it writes only when the target document does
    /// not already declare it (`or_insert`), and the declaration copies the
    /// merged policy another document states, so equal-rank documents agree
    /// instead of conflicting. Discovery order is not observable here:
    /// whichever document the import lands in, the merged answer is the same.
    #[cfg(feature = "cli")]
    #[test]
    fn add_tool_config_keeps_the_merged_save_policy() {
        use crate::state::OutputSaveMode;

        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let hash = Hash::from_content(b"shared payload");
        let declaring = NickelDocument {
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                hash,
                crate::config::ExternalDataEntry {
                    description: mediapm_utils::value::Resolved::Explicit(None),
                    save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Full),
                },
            )])),
            ..NickelDocument::default()
        };
        std::fs::write(
            dir.path().join("a.ncl"),
            versions::encode_document(declaring).expect("encode declaring document"),
        )
        .expect("write declaring document");
        std::fs::write(
            dir.path().join("b.ncl"),
            versions::encode_document(NickelDocument::default()).expect("encode empty document"),
        )
        .expect("write empty document");

        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor
            .add_tool_config(
                "acme",
                Some("acme"),
                BTreeMap::from([("payload.bin".to_string(), hash.to_string())]),
            )
            .expect("import into merged documents");

        let merged = conductor.get_unified_config().expect("merged config loads");
        assert!(merged.tools.contains_key("acme"), "the import reaches the merged view");
        assert_eq!(
            merged.external_data_policies.get(&hash),
            Some(&OutputSaveMode::Full),
            "the declared policy survives the import"
        );
    }

    /// Boot re-imposes top-level generated-document coverage when the file is
    /// present but has lost explicit top-level fields.
    #[cfg(feature = "cli")]
    #[test]
    fn ensure_config_documents_reimposes_top_level_generated_coverage() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = tmp.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let paths = RuntimeStoragePaths::new(&conductor_dir);
        ensure_config_documents(&paths).expect("create initial documents");

        let generated = conductor_dir.join(CONDUCTOR_GENERATED_DOCUMENT_NAME);
        // Simulate a stale/partial generated file that still decodes but no
        // longer states the full explicit top-level/runtime surface.
        std::fs::write(&generated, versions::encode_user_document().expect("encode minimal doc"))
            .expect("write partial generated document");

        ensure_config_documents(&paths).expect("re-impose generated coverage");

        let bytes = std::fs::read(&generated).expect("read generated");
        let source = String::from_utf8(bytes.clone()).expect("generated is utf-8");
        for field in ["version", "tools", "workflows", "external_data", "runtime"] {
            assert!(
                source.contains(&format!("{field} =")) || source.contains(&format!("{field}=")),
                "top-level field `{field}` must be re-imposed: {source}"
            );
        }
        for group in [
            "environment",
            "conductor",
            "paths",
            "cas",
            "provisioned_tools",
            "step_outputs",
            "instance_key_secret",
        ] {
            assert!(source.contains(&format!("{group} =")), "{group} must be re-imposed: {source}");
        }
        versions::decode_document(&bytes).expect("re-imposed generated document decodes");
    }

    /// A tool import edits the rank-0 user document immediately. The
    /// rank-1 generated snapshot is machine-owned and is refreshed only by the
    /// next `ensure_config_documents` call (boot), not by the import itself.
    #[cfg(feature = "cli")]
    #[test]
    fn add_tool_config_updates_user_document_while_generated_snapshot_waits_for_next_boot() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let paths = RuntimeStoragePaths::new(&conductor_dir);
        ensure_config_documents(&paths).expect("create initial documents");

        let user = conductor_dir.join(CONDUCTOR_USER_DOCUMENT_NAME);
        let generated = conductor_dir.join(CONDUCTOR_GENERATED_DOCUMENT_NAME);
        let generated_before = std::fs::read(&generated).expect("read generated before import");

        let conductor = Conductor::new(
            RuntimeStoragePaths::new(&conductor_dir),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        conductor.add_tool_config("acme", Some("acme"), BTreeMap::new()).expect("add tool");

        let user_doc = versions::decode_document(&std::fs::read(&user).expect("read user"))
            .expect("decode user");
        assert!(
            user_doc.tools.value().contains_key("acme"),
            "the tool lands in the rank-0 user document immediately"
        );

        let generated_doc =
            versions::decode_document(&std::fs::read(&generated).expect("read generated"))
                .expect("decode generated");
        assert!(
            !generated_doc.tools.value().contains_key("acme"),
            "add_tool_config does not rewrite the rank-1 generated snapshot; that refresh belongs to boot"
        );
        assert_eq!(
            std::fs::read(&generated).expect("read generated after import"),
            generated_before,
            "the generated snapshot bytes stay unchanged until the next ensure_config_documents call"
        );

        ensure_config_documents(&paths).expect("next boot refreshes generated snapshot");
        let refreshed = versions::decode_document(
            &std::fs::read(&generated).expect("read refreshed generated"),
        )
        .expect("decode refreshed generated");
        assert!(
            refreshed.tools.value().contains_key("acme"),
            "next ensure_config_documents refreshes the rank-1 generated snapshot from user policy"
        );
    }

    /// A missing standalone configuration creates a minimal unbannered user
    /// document and an explicit generated one, and a second call rewrites
    /// neither.
    #[cfg(feature = "cli")]
    #[test]
    fn ensure_config_documents_creates_minimal_user_and_explicit_generated_once() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = tmp.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let paths = RuntimeStoragePaths::new(&conductor_dir);

        ensure_config_documents(&paths).expect("create the config documents");

        let user = conductor_dir.join(CONDUCTOR_USER_DOCUMENT_NAME);
        let generated = conductor_dir.join(CONDUCTOR_GENERATED_DOCUMENT_NAME);
        let user_bytes = std::fs::read(&user).expect("read conductor.ncl");
        let generated_bytes = std::fs::read(&generated).expect("read conductor.generated.ncl");

        let user_source = String::from_utf8(user_bytes.clone()).expect("nickel source is utf-8");
        assert_eq!(
            user_source.lines().next(),
            Some("{"),
            "the user document opens with the Nickel record, not the generated banner: {user_source}"
        );
        let user_document = versions::decode_document(&user_bytes)
            .unwrap_or_else(|error| panic!("user document must decode: {error}"));
        assert_eq!(
            user_document.runtime,
            NickelDocument::default().runtime,
            "the user document states nothing the owner did not choose"
        );

        let generated_document = versions::decode_document(&generated_bytes)
            .unwrap_or_else(|error| panic!("generated document must decode: {error}"));
        assert_eq!(
            generated_document.runtime.value().paths.conductor_step_outputs_dir.value(),
            &PathBuf::from("outputs"),
            "the omitted step-output path is written resolved, relative to the config dir"
        );
        assert_eq!(
            generated_document.runtime.value().paths.conductor_config_file.value(),
            &PathBuf::from("conductor.ncl"),
            "omitted conductor_config_file is resolved to the standalone default"
        );
        assert_eq!(
            generated_document.runtime.value().paths.conductor_state_config_file.value(),
            &PathBuf::from("state.json"),
            "omitted conductor_state_config_file is resolved to the standalone default"
        );
        assert_eq!(
            generated_document.runtime.value().paths.conductor_schemas_dir.value(),
            &PathBuf::from("schemas"),
            "omitted conductor_schemas_dir is resolved to the standalone default"
        );
        assert_eq!(
            generated_document.runtime.value().paths.conductor_env_file.value(),
            &PathBuf::from(".env"),
            "omitted conductor_env_file is resolved to the standalone default"
        );
        assert_eq!(
            generated_document.runtime.value().paths.conductor_gitignore_file.value(),
            &PathBuf::from(".gitignore"),
            "omitted conductor_gitignore_file is resolved to the standalone default"
        );
        assert_eq!(
            generated_document.runtime.value().paths.cas_store_dir.value(),
            &PathBuf::from("store"),
            "omitted cas_store_dir is resolved to the standalone default"
        );
        let source = String::from_utf8(generated_bytes.clone()).expect("nickel source is utf-8");
        for group in ["cas", "conductor", "paths"] {
            assert!(source.contains(&format!("{group} =")), "{group} must be stated: {source}");
        }
        for field in [
            "environment",
            "step_outputs",
            "instance_key_secret",
            "conductor_step_outputs_dir",
            "cas_store_dir",
        ] {
            assert!(source.contains(&format!("{field} =")), "{field} must be stated: {source}");
        }

        let generated_modified = std::fs::metadata(&generated)
            .expect("generated metadata")
            .modified()
            .expect("generated mtime");
        ensure_config_documents(&paths).expect("a second call is a no-op");
        assert_eq!(
            std::fs::read(&generated).expect("read generated again"),
            generated_bytes,
            "an unchanged policy is not rewritten"
        );
        assert_eq!(
            std::fs::metadata(&generated).expect("generated metadata").modified().expect("mtime"),
            generated_modified,
            "skip-if-unchanged leaves the timestamp alone"
        );
        assert_eq!(
            std::fs::read(&user).expect("read user again"),
            user_bytes,
            "the user document is never rewritten"
        );
    }

    /// The generated document is the explicit snapshot of the user
    /// document's policy, and it never reads itself back in.
    ///
    /// The deletion case is the discriminating no-feedback check: after the
    /// owner removes a value from the user document, the generated snapshot must
    /// fall back to the default, not resurrect the old generated value. A buggy
    /// implementation that merged the generated file back in would keep the old
    /// value because the user no longer states it.
    #[cfg(feature = "cli")]
    #[test]
    fn ensure_config_documents_snapshots_user_policy_without_feedback() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = tmp.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let user = conductor_dir.join(CONDUCTOR_USER_DOCUMENT_NAME);
        let mut runtime = crate::config::ConductorRuntimeConfig::default();
        runtime.conductor.instance_ttl_seconds = mediapm_utils::Value::Resolved::Explicit(42);
        let user_document = NickelDocument {
            runtime: mediapm_utils::value::Resolved::Explicit(runtime),
            ..NickelDocument::default()
        };
        std::fs::write(
            &user,
            versions::encode_document(user_document).expect("encode the user document"),
        )
        .expect("write the user document");

        let paths = RuntimeStoragePaths::new(&conductor_dir);
        ensure_config_documents(&paths).expect("snapshot the user policy");

        let generated_path = conductor_dir.join(CONDUCTOR_GENERATED_DOCUMENT_NAME);
        let read_generated = || {
            versions::decode_document(&std::fs::read(&generated_path).expect("read generated"))
                .expect("generated document decodes")
        };
        assert_eq!(
            *read_generated().runtime.value().conductor.instance_ttl_seconds.value(),
            42,
            "the generated document reflects the user's non-default value"
        );

        // A hand edit to the generated file is replaced by the user policy,
        // not merged back into it.
        let mut tampered_runtime = crate::config::ConductorRuntimeConfig::default();
        tampered_runtime.conductor.instance_ttl_seconds =
            mediapm_utils::Value::Resolved::Explicit(7);
        let tampered = NickelDocument {
            runtime: mediapm_utils::value::Resolved::Explicit(tampered_runtime),
            ..NickelDocument::default()
        };
        std::fs::write(
            &generated_path,
            versions::encode_generated_document(tampered).expect("encode the tampered document"),
        )
        .expect("tamper with the generated document");

        ensure_config_documents(&paths).expect("rewrite the generated document");
        assert_eq!(
            *read_generated().runtime.value().conductor.instance_ttl_seconds.value(),
            42,
            "the generated file is not an input to its own rewrite"
        );

        // Deleting the user value must not resurrect the old generated value.
        // This is discriminating: if ensure_config_documents merged the
        // generated file back in, the removed user field would be reintroduced
        // from the generated snapshot (rank-1) instead of falling back to the
        // default.
        std::fs::write(
            &user,
            versions::encode_user_document().expect("encode minimal user document"),
        )
        .expect("remove the user override");
        ensure_config_documents(&paths).expect("refresh after the user deletion");
        assert_eq!(
            *read_generated().runtime.value().conductor.instance_ttl_seconds.value(),
            crate::defaults::DEFAULT_INSTANCE_TTL_SECONDS,
            "a value deleted from the user document must fall back to the default, not be resurrected from the generated file"
        );
    }

    /// A relative target under an absolutized base still gets its relative
    /// spelling.
    ///
    /// `--conductor-dir` is accepted relative, while the config directory is
    /// already resolved; comparing them unresolved would fall back to the
    /// cwd-relative target, which the resolver then re-resolves under the
    /// config directory.
    #[cfg(feature = "cli")]
    #[test]
    fn path_relative_to_absolutizes_both_operands() {
        let cwd = std::env::current_dir().expect("current dir");
        assert_eq!(
            path_relative_to(Path::new(".conductor/outputs"), &cwd.join(".conductor")),
            PathBuf::from("outputs")
        );
        assert_eq!(
            path_relative_to(Path::new(".conductor/outputs"), Path::new(".conductor")),
            PathBuf::from("outputs")
        );
        let outside = cwd.parent().unwrap_or(&cwd).join("elsewhere").join("outputs");
        assert_eq!(
            path_relative_to(&outside, Path::new(".conductor")),
            outside,
            "a target outside the base keeps its absolute spelling"
        );
    }

    /// A legacy `config.ncl` is the project's user document: it is kept as-is
    /// and no second user document is created beside it.
    #[cfg(feature = "cli")]
    #[test]
    fn ensure_config_documents_keeps_a_legacy_config_ncl_as_the_user_document() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = tmp.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let legacy = conductor_dir.join(LEGACY_CONDUCTOR_CONFIG_NAME);
        let legacy_bytes =
            versions::encode_document(NickelDocument::default()).expect("encode legacy document");
        std::fs::write(&legacy, &legacy_bytes).expect("write legacy config.ncl");

        ensure_config_documents(&RuntimeStoragePaths::new(&conductor_dir))
            .expect("create the missing generated document");

        assert!(
            !conductor_dir.join(CONDUCTOR_USER_DOCUMENT_NAME).exists(),
            "a project that already has a user document gets no second one"
        );
        assert_eq!(
            std::fs::read(&legacy).expect("read legacy document"),
            legacy_bytes,
            "an existing user document is never rewritten"
        );
        assert!(
            conductor_dir.join(CONDUCTOR_GENERATED_DOCUMENT_NAME).exists(),
            "the generated document is still created"
        );
    }

    /// Explicitly wired documents belong to their caller: no defaults are
    /// created beside them.
    #[cfg(feature = "cli")]
    #[test]
    fn ensure_config_documents_leaves_explicitly_wired_documents_alone() {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = tmp.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let mut paths = RuntimeStoragePaths::new(&conductor_dir);
        paths.config_doc_paths = vec![ConfigSource::user(conductor_dir.join("wired.ncl"))];
        paths.state_file_path = conductor_dir.join("state.json");

        ensure_config_documents(&paths).expect("nothing to do for explicit documents");

        assert!(!conductor_dir.join("wired.ncl").exists());
        assert!(!conductor_dir.join(CONDUCTOR_USER_DOCUMENT_NAME).exists());
        assert!(!conductor_dir.join(CONDUCTOR_GENERATED_DOCUMENT_NAME).exists());
    }
}

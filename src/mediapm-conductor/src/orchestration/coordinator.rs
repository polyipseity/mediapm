//! Deterministic workflow coordinator for actor-backed conductor orchestration.
//!
//! The coordinator keeps workflow sequencing, step dispatch, and state merge
//! logic in one place while delegating actual tool execution to a pool of
//! step-worker actors.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(feature = "progress")]
use std::time::Duration;

use futures_util::StreamExt;
#[cfg(test)]
use mediapm_cas::Hash;
use mediapm_cas::{CasApi, CasMaintenanceApi, ConstraintApi};

use crate::api::{
    FailedStepDetail, RunSummary, RunWorkflowOptions, RuntimeDiagnostics, StepFailureDetail,
};
use mediapm_utils::Timestamp;
use mediapm_utils::dir_gate::DirGate;

#[cfg(feature = "progress")]
use mediapm_utils::progress::{BarLabelTruncation, BarStyle, ProgressBarApi, SuffixComponents};

#[cfg(feature = "progress")]
use super::progress_labels::WorkerBarLabel;

use crate::config::WorkflowStepSpec;
use crate::derived_hash::DerivedHash;
use crate::error::ConductorError;
use crate::instance_key_secret::ResolvedSecretMode;
use crate::provision::ProvisionCache;
use crate::state::{ConductorState, SettlingStep, ToolCallInstance, merge_captured_outputs};

use ractor::rpc::CallResult;

use super::config::default_worker_pool_size;
use super::protocol::{
    StepExecutionBundle, StepExecutionRequest, StepOutputs, UnifiedNickelDocument, UnifiedToolSpec,
};
use super::step_worker::{StepCancellation, StepWorkerMessage, spawn_step_worker_pool};
use crate::tools::host_builtin;

// ---------------------------------------------------------------------------
// Dependency graph
// ---------------------------------------------------------------------------

/// The step-dependency graph the ready-queue scheduler dispatches over.
///
/// Built once per run from `workflow.steps[].depends_on`. The scheduler
/// copies `in_degree` and mutates its own version as steps settle; this
/// struct keeps the pristine counts used to seed the initial ready queue and
/// the reverse edges used to release dependents on every settlement.
#[derive(Debug)]
struct DependencyGraph {
    /// Unsatisfied-dependency count per step id, pristine at build time.
    in_degree: BTreeMap<String, usize>,
    /// Direct dependents per step id, for decrementing on settlement.
    dependents: BTreeMap<String, Vec<String>>,
}

impl DependencyGraph {
    /// Builds the dependency graph, rejecting unknown dependency ids and
    /// cycles.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Workflow`] when a step depends on a step id
    /// that no step declares, or when the dependency graph contains a cycle
    /// (detected by an exhaustive Kahn reduction that fails to settle every
    /// step).
    fn build(steps: &[WorkflowStepSpec]) -> Result<Self, ConductorError> {
        let step_ids: BTreeSet<&String> = steps.iter().map(|s| &s.id).collect();
        let mut in_degree: BTreeMap<String, usize> = BTreeMap::new();
        let mut dependents: BTreeMap<String, Vec<String>> = BTreeMap::new();

        for step in steps {
            in_degree.entry(step.id.clone()).or_insert(0);
            for dep in step.depends_on.value() {
                if !step_ids.contains(dep) {
                    return Err(ConductorError::Workflow(format!(
                        "step '{}' depends on unknown step '{dep}'",
                        step.id,
                    )));
                }
                dependents.entry(dep.clone()).or_default().push(step.id.clone());
                *in_degree.entry(step.id.clone()).or_insert(0) += 1;
            }
        }

        // Cycle detection: a Kahn reduction that cannot settle every step
        // leaves the remainder inside a cycle. This runs on a scratch copy so
        // the pristine counts survive to seed the ready queue.
        let mut reducible = in_degree.clone();
        let mut queue: VecDeque<String> =
            reducible.iter().filter(|(_, deg)| **deg == 0).map(|(id, _)| id.clone()).collect();
        let mut settled = 0usize;
        while let Some(id) = queue.pop_front() {
            settled += 1;
            if let Some(deps) = dependents.get(&id) {
                for dependent in deps {
                    if let Some(deg) = reducible.get_mut(dependent) {
                        *deg -= 1;
                        if *deg == 0 {
                            queue.push_back(dependent.clone());
                        }
                    }
                }
            }
        }
        if settled != step_ids.len() {
            return Err(ConductorError::Workflow(
                "workflow contains a cycle in step dependency graph".to_string(),
            ));
        }

        Ok(Self { in_degree, dependents })
    }
}

// ---------------------------------------------------------------------------
// In-flight step bookkeeping
// ---------------------------------------------------------------------------

/// Classifies where a failed step attempt failed.
///
/// The coordinator reports the two on distinct log lines (`failed` vs
/// `RPC failed`) while treating them identically for retry and settlement
/// purposes, so the classification travels with the error instead of being
/// re-derived from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepFailureKind {
    /// The worker executed the step and the step returned an error.
    Step,
    /// The actor RPC itself failed (timeout, channel closed, actor error).
    Rpc,
}

/// One settled step attempt, produced by the in-flight future polled by the
/// scheduler's settlement arm.
///
/// Carrying the dispatch-time snapshot (`worker_idx`, `step`, `attempt`)
/// alongside the result lets the settlement arm update the fixed worker-slot
/// bar, decide retry eligibility, and merge outputs without re-deriving any
/// dispatch state.
struct StepCompletion {
    /// Step id of the attempt.
    step_id: String,
    /// Attempt number (1-based; the first dispatch is attempt 1).
    attempt: u32,
    /// Worker-pool index the attempt ran on (index into the fixed bar grid).
    worker_idx: usize,
    /// Step spec captured at dispatch, for retry policy and output merging.
    step: WorkflowStepSpec,
    /// Worker outcome: a merge-ready bundle, or the classified failure.
    result: Result<StepExecutionBundle, (StepFailureKind, ConductorError)>,
}

/// One settled step's contribution to orchestration state.
///
/// Retained per producing step id so the scheduler can rebuild a
/// dependency-scoped state snapshot at each spawn: a request's
/// `state_snapshot` is the run-entry state plus exactly the contributions
/// of its transitive ancestors (see [`scoped_state_snapshot`]).
struct StepStateContribution {
    /// The tool-call instance the step settled with (fresh or cache-hit
    /// replay of a pre-existing one).
    instance: ToolCallInstance,
    /// Key the instance is filed under in the live state.
    ///
    /// Held beside the record rather than read off it: the map key is the
    /// instance's only identity, so a scoped snapshot that rebuilt one from the
    /// record would have to invent a key the store never agreed to.
    instance_key: DerivedHash,
}

/// Collects each step's required output names: the names its dependents
/// reference plus the names it declares for itself.
///
/// A reference is the name a later step binds; a declaration is the name this
/// step will bind from its own capture. The reference scan alone leaves a step
/// with no dependents requiring nothing, and a probe hit under its key would
/// then be accepted from any instance recorded by the same work — including one
/// that never captured what the step now declares.
fn compute_required_outputs(steps: &[WorkflowStepSpec]) -> BTreeMap<String, BTreeSet<String>> {
    let mut required: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for step in steps {
        let names = required.entry(step.id.clone()).or_default();
        names.extend(step.outputs.value().keys().cloned());
    }

    // One reference parser serves the resolver and this scan, so the outputs a
    // step is asked to produce are exactly the outputs its dependents read.
    for step in steps {
        for value in step.inputs.value().values() {
            let strings_to_check: Vec<&str> = match value {
                crate::config::InputBinding::String(s) => vec![s.as_str()],
                crate::config::InputBinding::Vec(vs) => {
                    vs.iter().map(std::string::String::as_str).collect()
                }
            };
            for sv in strings_to_check {
                for (dep_step_id, output_name) in
                    super::step_worker::template::step_output_references(sv)
                {
                    required.entry(dep_step_id).or_default().insert(output_name);
                }
            }
        }
    }

    required
}

/// Computes each step's transitive dependency closure (its ancestor set).
///
/// Built once per run before dispatch, over the static graph
/// `DependencyGraph::build` already validated (unknown ids and cycles are
/// rejected before this runs, so every direct dep resolves and the
/// recursion terminates). The closure EXCLUDES the step itself: outputs
/// and state contributions are keyed by the producing step, and a step
/// produces nothing before it dispatches. Dispatch uses the closure to
/// scope each request's `step_outputs` and `state_snapshot` to exactly
/// what the step's dependencies produced (see [`scoped_step_outputs`] and
/// [`scoped_state_snapshot`]).
fn compute_ancestor_closures(steps: &[WorkflowStepSpec]) -> BTreeMap<String, BTreeSet<String>> {
    /// Memoized DFS over the direct-dependency edges: the ancestors of a
    /// step are its direct deps plus every dep's own closure.
    fn ancestors_of<'a>(
        step_id: &str,
        direct_deps: &BTreeMap<&'a str, Vec<&'a str>>,
        memo: &mut BTreeMap<String, BTreeSet<String>>,
    ) -> BTreeSet<String> {
        if let Some(closure) = memo.get(step_id) {
            return closure.clone();
        }
        let mut closure = BTreeSet::new();
        for dep in direct_deps.get(step_id).into_iter().flatten().copied() {
            closure.insert(dep.to_string());
            closure.extend(ancestors_of(dep, direct_deps, memo));
        }
        memo.insert(step_id.to_string(), closure.clone());
        closure
    }

    let direct_deps: BTreeMap<&str, Vec<&str>> = steps
        .iter()
        .map(|step| {
            (step.id.as_str(), step.depends_on.value().iter().map(String::as_str).collect())
        })
        .collect();
    let mut memo = BTreeMap::new();
    steps
        .iter()
        .map(|step| (step.id.clone(), ancestors_of(&step.id, &direct_deps, &mut memo)))
        .collect()
}

/// Filters a run's merged outputs down to the entries produced by
/// `ancestors`, so a request's `step_outputs` never depends on which
/// unrelated branches happened to settle before this step dispatched.
fn scoped_step_outputs(outputs: &StepOutputs, ancestors: &BTreeSet<String>) -> StepOutputs {
    outputs
        .iter()
        .filter(|(step_id, _)| ancestors.contains(*step_id))
        .map(|(step_id, outputs)| (step_id.clone(), outputs.clone()))
        .collect()
}

/// Builds a dependency-scoped state snapshot: the run-entry state plus
/// exactly the instance/aux contributions merged by `ancestors` during
/// this run. A step's cache probe therefore sees its ancestors' fresh
/// executions (same-run cache hits) but never an unrelated branch's.
///
/// The additive build starts from the run-entry state — instances from
/// previous runs stay visible to every step, so cross-run cache hits are
/// preserved — while this run's contributions are limited to the closure.
fn scoped_state_snapshot(
    run_entry: &ConductorState,
    ancestors: &BTreeSet<String>,
    contributions: &BTreeMap<String, StepStateContribution>,
) -> ConductorState {
    let mut scoped = run_entry.clone();
    for ancestor in ancestors {
        if let Some(contribution) = contributions.get(ancestor) {
            scoped
                .tool_call_instances
                .insert(contribution.instance_key, contribution.instance.clone());
        }
    }
    scoped
}

/// Merges a settled instance into the record already stored under its key,
/// accumulating `step_ids` instead of replacing them.
///
/// `step_ids` names every step an instance has served, and two steps can
/// settle from probe views that predate each other: a request's snapshot is
/// scoped to its own ancestors (see [`scoped_state_snapshot`]), so two sibling
/// roots sharing an instance key each build a bundle naming only itself.
/// Unioning in the stored ids makes the persisted set what every settlement
/// contributed, which depends neither on what one snapshot could see nor on
/// the order the settlements land in.
///
/// Every other field comes from `incoming`, because the run that produced it
/// did the work (or re-probed it) under the current config. Captured outputs
/// are the exception and the one field a caller must have unioned first:
/// `incoming.outputs` arrives already merged with the stored record's entries
/// via [`merge_captured_outputs`], so this function must not be handed a
/// bundle's raw capture set or a sibling's names would be evicted. The stored
/// ids remain the one fact a sibling's snapshot cannot show it.
/// The instance key is unchanged by construction — callers file the result under
/// the key the settlement derived, which is the key the stored record sits at.
fn with_accumulated_step_ids(
    stored: Option<&ToolCallInstance>,
    mut incoming: ToolCallInstance,
) -> ToolCallInstance {
    if let Some(stored) = stored {
        incoming.step_ids_nk.extend(stored.step_ids_nk.iter().cloned());
    }
    incoming
}

/// Records one settling step's capture claims, rejecting a same-run
/// disagreement.
///
/// The claim is `(instance key, output name)` → the capture identity this step's
/// work produced for that name, together with the step that produced it. Two
/// steps that run the same work under one key and name one output differently
/// cannot both be right: the instance would have to hold two byte streams for
/// one name, and whichever settlement landed last would decide what every
/// dependent reads. That is a configuration error, not a race to resolve, so it
/// is reported as soon as the second claim is seen — before the run persists any
/// document or state.
///
/// Only entries that carry a spec are claimed. An entry recorded without one is
/// a migration artifact and says nothing about how the bytes were captured. A
/// name a step binds but whose bytes came from a different capture never reaches
/// here as a conflict: `probe_cache` already turns that into a miss, so there is
/// no second mechanism to disagree with it.
fn record_capture_claims(
    claims: &mut BTreeMap<(DerivedHash, String), (String, String)>,
    instance: &ToolCallInstance,
    instance_key: DerivedHash,
    step_id: &str,
) -> Result<(), ConductorError> {
    for (name, output) in &instance.outputs {
        let capture = output.capture.clone();
        match claims.get(&(instance_key, name.clone())) {
            Some((claimed, claimed_by)) if claimed != &capture => {
                return Err(ConductorError::Workflow(format!(
                    "steps '{claimed_by}' and '{step_id}' both capture output '{name}' for the \
                     same work with different capture specs ({claimed} vs {capture}); one output \
                     name must name one artifact",
                )));
            }
            Some(_) => {}
            None => {
                claims.insert((instance_key, name.clone()), (capture, step_id.to_string()));
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// WorkflowCoordinator
// ---------------------------------------------------------------------------

/// Deterministic workflow coordinator rooted in one CAS implementation.
///
/// The coordinator owns a pool of step-worker actors and orchestrates
/// multi-step workflow execution with dependency resolution, ready-queue
/// dispatch over a free worker pool (no level barrier), and state merging.
pub(crate) struct WorkflowCoordinator<C>
where
    C: CasApi + CasMaintenanceApi + ConstraintApi,
{
    /// Shared CAS handle passed into child actors.
    cas: Arc<C>,
    /// Root directory for per-step sandbox trees (`{dir}/sandbox/<instance_key>`).
    conductor_tmp_dir: PathBuf,
    /// Root under which provisioned tool payloads live.
    ///
    /// A step derives its tool's payload directory from this root and the
    /// conductor tool id, so the coordinator carries the root rather than a
    /// stamped per-tool path.
    conductor_tools_dir: PathBuf,
    /// Facade's runtime gate, handed to every step request for leased creation.
    runtime_gate: Arc<DirGate>,
    /// One provisioning cache for this tools root, shared by every step worker.
    ///
    /// A cache per step would give each step its own single-flight map and
    /// extraction semaphore, so two concurrent steps of one tool would each
    /// drive an extraction and serialize on the entry's exclusive lock instead
    /// of the second waiting on the first's completion notification.
    provision_cache: Arc<ProvisionCache<C>>,
    /// Facade's cancellation handle, cloned into every step worker so a
    /// shutdown can stop work an abandoned run left in flight.
    cancellation: StepCancellation,
    /// Pool of step-worker actors for concurrent step execution.
    workers: Vec<ractor::ActorRef<StepWorkerMessage>>,
    /// Supervisor cell (the conductor actor itself) that linked step workers
    /// are torn down with. Set in `pre_start`.
    supervisor: Option<ractor::ActorCell>,
}

// ---------------------------------------------------------------------------
// Worker-slot progress mapping
// ---------------------------------------------------------------------------

/// Worker-slot progress state for a fixed conductor worker bar.
///
/// Each worker owns one reusable bar (never recreated). The bar's fill is
/// driven by `set_total(assigned)` + `advance(1)` at the call sites; the
/// prefix below carries the status marker, the workflow and step names, and
/// the activity tag, while the tool identity is a bare segment at the end of
/// the suffix.
///
/// | worker state | `TrackStatus` | marker | workflow/step label |
/// | --- | --- | --- | --- |
/// | idle (no step assigned / between steps) | `Active` | empty | empty |
/// | active (executing) | `Active` | empty | `"{wf}/{step}"` |
/// | pending-retry (failed attempt, retry queued) | `Failed` | `"F"` | empty |
/// | failed (terminal) | `Failed` | `"F"` | empty |
///
/// The workflow/step label is empty in every state but `Active`, so a slot
/// with no step on it renders as `[idle]` rather than naming a tool it is not
/// running.
///
/// Invariant: a worker is NEVER done (Success) while available steps remain.
/// A retryable failed attempt is a transient failure marker: it shows red
/// `[F]` only until the retry is dispatched, then the origin slot is cleared.
/// A terminal failure keeps `[F]`.
///
/// Tally invariant per slot: `completed + ongoing + to_retry + failed == total`.
/// `completed` counts successful terminal outcomes only (executed and cached
/// hits). `ongoing` is 1 while an attempt is active on the slot, else 0.
/// `to_retry` is 1 while a failed attempt is queued for redispatch, else 0.
/// `failed` counts terminal failures. `total` is the number of assignments
/// currently retained by the slot. When a queued retry is dispatched to
/// another worker, the origin retracts that attempt (`total -= 1`,
/// `to_retry -= 1`) and the receiving worker records it (`total += 1`,
/// `ongoing = 1`). A slot with no retained assignments renders an empty tally.
/// `to_retry` reaches zero by the end of the run.
#[cfg(feature = "progress")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerSlotState {
    Idle,
    Active,
    PendingRetry,
    Failed,
}

/// Builds the [`WorkerBarLabel`] for a worker-slot bar in the given state.
///
/// `workflow_name`/`step_id`/`tool` are only read by the `Active` state, which
/// fills in the `workflow_id`, `step_id`, and `tool` fields so the
/// client-side truncation order (`WorkerBarLabel`) can drop trailing parts
/// independently. Every other state leaves `tool` empty: there is no step
/// running, so there is no conductor tool to name, and the row ends at
/// `[idle]`. A worker bar carries no workflow phase.
///
/// `completed`/`total` fill the slot's live tally (see [`WorkerSlotState`]):
/// `completed` counts successful terminal outcomes only and `total` counts
/// assignments currently retained by the slot. A `total` of zero leaves both
/// fields empty so the row renders timing only.
#[cfg(feature = "progress")]
fn worker_slot_label(
    state: WorkerSlotState,
    workflow_name: &str,
    step_id: &str,
    tool: &str,
    completed: usize,
    total: usize,
) -> WorkerBarLabel {
    let (completed_str, total_str) = if total == 0 {
        (String::new(), String::new())
    } else {
        (completed.to_string(), total.to_string())
    };
    match state {
        WorkerSlotState::Active => WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: workflow_name.to_string(),
            step_id: step_id.to_string(),
            tool: tool.to_string(),
            activity: "active".to_string(),
            completed: completed_str,
            total: total_str,
        },
        WorkerSlotState::PendingRetry | WorkerSlotState::Failed => WorkerBarLabel {
            status_marker: "F".to_string(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: String::new(),
            activity: "idle".to_string(),
            completed: completed_str,
            total: total_str,
        },
        WorkerSlotState::Idle => WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: String::new(),
            activity: "idle".to_string(),
            completed: completed_str,
            total: total_str,
        },
    }
}

/// Publish one worker slot's three status counts through the shared suffix
/// formatter.
///
/// Only a counter that changed calls this, so a slot keeps its last status
/// list until a new cache hit, terminal failure, or queued retry changes it.
#[cfg(feature = "progress")]
fn set_worker_status_suffix(
    bar: &Arc<dyn ProgressBarApi>,
    cached: usize,
    failed: usize,
    pending_retry: usize,
) {
    let to_u32 = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
    bar.set_suffix_components(mediapm_utils::progress::SuffixComponents::status_list(&[
        mediapm_utils::progress::StatusCount { word: "cached", count: Some(to_u32(cached)) },
        mediapm_utils::progress::StatusCount { word: "failed", count: Some(to_u32(failed)) },
        mediapm_utils::progress::StatusCount {
            word: "to retry",
            count: Some(to_u32(pending_retry)),
        },
    ]));
}

/// Render a worker's accumulated active time in the compact shape the
/// renderer uses for every other elapsed column.
///
/// The renderer's formatter is private to `mediapm-utils`, while a worker
/// label has to supply a total its bar's own clock cannot hold: `restart()`
/// clears that clock when the next attempt begins. Keeping the same shape
/// here stops a worker row from switching formats halfway down the screen.
#[cfg(feature = "progress")]
fn format_worker_elapsed(elapsed: Duration) -> String {
    let total_secs = elapsed.as_secs();
    if total_secs == 0 {
        return "0s".into();
    }
    let secs = total_secs % 60;
    let total_mins = total_secs / 60;
    if total_mins == 0 {
        return format!("{secs}s");
    }
    let mins = total_mins % 60;
    let total_hours = total_mins / 60;
    if total_hours == 0 {
        return if secs > 0 { format!("{total_mins}m{secs}s") } else { format!("{total_mins}m") };
    }
    let hours = total_hours % 24;
    let days = total_hours / 24;
    if days == 0 {
        return if mins > 0 { format!("{total_hours}h{mins}m") } else { format!("{total_hours}h") };
    }
    if hours > 0 {
        return format!("{days}d{hours}h");
    }
    format!("{days}d")
}

/// Worker-slot label that adds settled attempts to the slot's live clock.
///
/// `restart()` is still what clears a finished slot's marker, but it also
/// resets the bar's clock. The label keeps the sum of settled attempts and
/// reads the bar's clock only while an attempt is in flight, so the elapsed
/// column carries neither the reset nor the idle gap between dispatches.
#[cfg(feature = "progress")]
struct WorkerElapsedLabel {
    /// State marker and tally drawn by the coordinator's worker label.
    label: WorkerBarLabel,
    /// The bar owns this label through its truncation slot; a weak reference
    /// back lets the label read the live clock without forming a cycle.
    bar: std::sync::Weak<dyn ProgressBarApi>,
    /// Sum of attempts that have already settled on this slot.
    accumulated: Duration,
    /// Whether the bar's clock is a running attempt or a frozen terminal one.
    live_attempt: bool,
}

#[cfg(feature = "progress")]
impl WorkerElapsedLabel {
    /// Bind a label to the bar that owns it.
    fn new(
        bar: &Arc<dyn ProgressBarApi>,
        label: WorkerBarLabel,
        accumulated: Duration,
        live_attempt: bool,
    ) -> Self {
        Self { label, bar: Arc::downgrade(bar), accumulated, live_attempt }
    }

    /// Total active time to display, excluding any idle gap.
    fn elapsed(&self) -> Duration {
        let live = if self.live_attempt {
            self.bar.upgrade().map_or(Duration::ZERO, |bar| bar.snapshot().elapsed)
        } else {
            Duration::ZERO
        };
        self.accumulated + live
    }
}

#[cfg(feature = "progress")]
impl BarLabelTruncation for WorkerElapsedLabel {
    fn truncate_prefix(&self, max_width: usize) -> String {
        self.label.truncate_prefix(max_width)
    }

    fn truncate_suffix(&self, max_width: usize, suffix: &SuffixComponents) -> String {
        let mut suffix = suffix.clone();
        suffix.elapsed = format_worker_elapsed(self.elapsed());
        self.label.truncate_suffix(max_width, &suffix)
    }

    fn truncate_suffix_colored(
        &self,
        max_width: usize,
        suffix: &SuffixComponents,
        color_code: &str,
    ) -> String {
        let mut suffix = suffix.clone();
        suffix.elapsed = format_worker_elapsed(self.elapsed());
        self.label.truncate_suffix_colored(max_width, &suffix, color_code)
    }

    fn suffix_reserved_width(&self, max_width: usize, suffix: &SuffixComponents) -> usize {
        let mut suffix = suffix.clone();
        suffix.elapsed = format_worker_elapsed(self.elapsed());
        self.label.suffix_reserved_width(max_width, &suffix)
    }
}

/// Install a worker label carrying the slot's accumulated active time.
///
/// The initial idle label is installed directly: no attempt has settled on
/// that slot, so it has nothing to accumulate yet.
#[cfg(feature = "progress")]
fn set_worker_elapsed_label(
    bar: &Arc<dyn ProgressBarApi>,
    label: WorkerBarLabel,
    accumulated: Duration,
    live_attempt: bool,
) {
    bar.set_truncation(Arc::new(WorkerElapsedLabel::new(bar, label, accumulated, live_attempt)));
}

impl<C> WorkflowCoordinator<C>
where
    C: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static,
{
    /// Creates a coordinator bound to one CAS implementation.
    #[must_use]
    pub(crate) fn new(
        cas: Arc<C>,
        conductor_tmp_dir: PathBuf,
        conductor_tools_dir: PathBuf,
        runtime_gate: Arc<DirGate>,
        cancellation: StepCancellation,
        provisioned_tool_ttl_seconds: u64,
        metadata_schema_file: Option<PathBuf>,
    ) -> Self {
        let mut provision_cache = ProvisionCache::new_with_ttl_seconds(
            conductor_tools_dir.clone(),
            Arc::clone(&cas),
            None,
            provisioned_tool_ttl_seconds,
        );
        if let Some(metadata_schema_file) = metadata_schema_file {
            provision_cache = provision_cache.with_metadata_schema_file(metadata_schema_file);
        }
        let provision_cache = Arc::new(provision_cache);
        Self {
            cas,
            conductor_tmp_dir,
            conductor_tools_dir,
            runtime_gate,
            provision_cache,
            cancellation,
            workers: Vec::new(),
            supervisor: None,
        }
    }

    /// Attaches the supervisor cell (the conductor actor itself) so step
    /// workers can be spawned linked to the actor's supervision tree.
    pub(crate) fn set_supervisor(&mut self, supervisor: ractor::ActorCell) {
        self.supervisor = Some(supervisor);
    }

    /// Ensures the step-worker pool is initialized.
    async fn ensure_workers(&mut self) -> Result<(), ConductorError> {
        if self.workers.is_empty() {
            let pool_size = default_worker_pool_size();
            let supervisor = self.supervisor.clone().ok_or_else(|| {
                ConductorError::Internal(
                    "cannot spawn step workers without a supervisor cell".to_string(),
                )
            })?;
            self.workers = spawn_step_worker_pool(
                self.cas.clone(),
                Arc::clone(&self.provision_cache),
                pool_size,
                supervisor,
                self.cancellation.clone(),
            )
            .await?;
        }
        Ok(())
    }

    /// Runs a workflow by name.
    ///
    /// Finds the workflow in the unified config, resolves its dependency
    /// graph, and dispatches steps from a ready queue over the worker pool: a
    /// step becomes eligible the moment its own `depends_on` edges have
    /// settled, and takes any free worker — there is no level barrier.
    /// Each dispatched step receives a dependency-scoped view: its
    /// `step_outputs` and `state_snapshot` contain exactly what its
    /// transitive dependencies produced in this run, never another
    /// branch's contributions (see [`compute_ancestor_closures`]).
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Workflow`] when the workflow is not found,
    /// when the dependency graph is invalid (unknown dependency or cycle), or
    /// when step execution fails.
    #[expect(
        clippy::too_many_lines,
        reason = "ready-queue dispatch, settlement, and result aggregation stay in one pass"
    )]
    pub(crate) async fn run_workflow(
        &mut self,
        workflow_name: &str,
        unified: &UnifiedNickelDocument,
        state: &mut ConductorState,
        options: &RunWorkflowOptions,
        outermost_config_dir: &Path,
        instance_key_mode: ResolvedSecretMode,
    ) -> Result<RunSummary, ConductorError> {
        let outcome = async {
            // The run's builtin registry, wrapped once so every step's request
            // shares one handle: a per-request clone of the registry would let a
            // step dispatch to a set the run-start check never saw.
            let host_builtins = Arc::new(options.host_builtins.clone());
            // A builtin id neither this build nor the host supplies has no
            // implementation for the whole run, so the run refuses it before
            // its first step (and before any worker exists) instead of failing
            // at whichever step names it first.
            host_builtin::ensure_document_builtins_run(unified, &host_builtins)?;
            self.ensure_workers().await?;

            let workflow = unified.workflows.get(workflow_name).ok_or_else(|| {
                ConductorError::Workflow(format!("workflow '{workflow_name}' not found in config"))
            })?;

            let workflow_steps = workflow.steps.value().as_slice();
            let dependency_graph = DependencyGraph::build(workflow_steps)?;
            let required_outputs = compute_required_outputs(workflow_steps);
            // Per-step transitive-dependency closures, computed once per run
            // from the static graph; dispatch scopes each request's outputs
            // and state to its step's closure.
            let ancestor_closures = compute_ancestor_closures(workflow_steps);

            let total_steps = workflow_steps.len();
            let mut executed_steps = 0usize;
            let mut cached_steps = 0usize;
            let mut failed_steps = 0usize;
            let mut failed_step_details = Vec::new();
            let mut blocked_steps = 0usize;
            let mut blocked_step_details: Vec<crate::api::BlockedStepDetail> = Vec::new();
            // Step ids that reached a terminal failure in this run. Used to
            // block transitive dependents before dispatch so they never run
            // against missing outputs.
            let mut failed: BTreeSet<String> = BTreeSet::new();
            let mut retried_steps = 0usize;
            // Whether the run's deadline stopped a step. A deadline is a bound
            // the caller asked for, not a step failure, so the run reports it
            // as such once the work has drained.
            let mut deadline_stopped_a_step = false;
            // Whether a step failed for a reason of its own. When both happened,
            // the real failure is what the caller reads: the deadline explains
            // only the steps it stopped.
            let mut a_step_failed_for_real = false;
            // Retries waiting in `ready`, not attempts that have already
            // settled. A re-dispatch removes one from this count.
            #[cfg(feature = "progress")]
            let mut queued_retries = 0usize;
            // Overall workflow progress buckets. A step lives in exactly one
            // bucket; blocked steps fold into `failed` for the bar tally while
            // `RunSummary.blocked_steps` stays separate.
            #[cfg(feature = "progress")]
            let mut overall_completed = 0usize;
            #[cfg(feature = "progress")]
            let mut overall_ongoing = total_steps;
            #[cfg(feature = "progress")]
            let mut overall_to_retry = 0usize;
            #[cfg(feature = "progress")]
            let mut overall_failed = 0usize;
            #[cfg(feature = "progress")]
            debug_assert_eq!(
                overall_completed + overall_ongoing + overall_to_retry + overall_failed,
                total_steps,
                "workflow overall bucket invariant at start"
            );

            // Compose the conductor-owned workflow progress screen: one overall
            // bar plus a fixed grid of `pool_size` worker-slot spinner bars
            // (one per worker).  The overall bar is pinned at the bottom slot
            // by the caller via `with_overall()` and used directly.  Worker
            // bars are pre-created once (one per pool member) and reused for
            // every dispatch to that worker — the slot is fixed, so the bar
            // count never grows and there is no flicker.
            #[cfg(feature = "progress")]
            let overall_bar: Option<Arc<dyn ProgressBarApi>> = options.overall_bar.clone();

            // The overall bar is created by the caller with a placeholder
            // total; set the real total now that we know the step count.
            // Ruling F: the overall bar animates while this run is active;
            // its finalize status parks it.
            #[cfg(feature = "progress")]
            if let Some(ref ob) = overall_bar {
                ob.set_total(total_steps as u64);
                ob.set_animating(true);
            }

            // Pre-create one fixed worker-slot bar per pool member.  Each bar
            // starts idle and is reused (never recreated) on every dispatch to
            // that worker. The assignment tally lives in the label; the three
            // status counts below live in the bar's suffix and change only
            // when the underlying event does.
            #[cfg(feature = "progress")]
            let pool_size = self.workers.len();
            #[cfg(feature = "progress")]
            let mut worker_bars: Vec<Arc<dyn ProgressBarApi>> = Vec::with_capacity(pool_size);
            #[cfg(feature = "progress")]
            let mut worker_steps_assigned: Vec<usize> = vec![0; pool_size];
            #[cfg(feature = "progress")]
            let mut worker_steps_succeeded: Vec<usize> = vec![0; pool_size];
            #[cfg(feature = "progress")]
            let mut worker_cached: Vec<usize> = vec![0; pool_size];
            #[cfg(feature = "progress")]
            let mut worker_terminal_failed: Vec<usize> = vec![0; pool_size];
            #[cfg(feature = "progress")]
            let mut worker_pending_retry: Vec<usize> = vec![0; pool_size];
            #[cfg(feature = "progress")]
            let mut worker_ongoing: Vec<usize> = vec![0; pool_size];
            // Settled attempt time per worker slot. The bar's own clock is
            // restarted for each attempt; this total survives the restart and
            // leaves the gap between two dispatches out of the elapsed column.
            #[cfg(feature = "progress")]
            let mut worker_active_elapsed: Vec<Duration> = vec![Duration::ZERO; pool_size];

            #[cfg(feature = "progress")]
            if let Some(ref pg) = options.progress_group {
                for _ in 0..pool_size {
                    let bar = pg.add_bar(0, "idle");
                    bar.set_style(BarStyle::WorkerSpinner);
                    // A worker slot counts steps, not bytes: an auto rate
                    // and eta derived from that count (`0/d 1s`) say
                    // nothing, so the row keeps its tally and elapsed only.
                    bar.set_suppress_rate_eta(true);
                    bar.set_truncation(Arc::new(worker_slot_label(
                        WorkerSlotState::Idle,
                        "",
                        "",
                        "",
                        0,
                        0,
                    )));
                    worker_bars.push(bar.clone());
                    // Start idle bars as finished — no spinner animation
                    // until a step is dispatched to this worker.
                    bar.finish_success();
                }
            }

            let mut step_outputs: StepOutputs = BTreeMap::new();
            // The pre-run state, cloned once: the base of every
            // dependency-scoped request snapshot (see
            // `scoped_state_snapshot`). Instances merged during this run
            // are tracked per producing step, so a spawn adds only what its
            // own ancestors produced.
            let run_entry_state = Arc::new(state.clone());
            // This run's per-step state contributions, recorded at each
            // successful settlement and overlaid onto the run-entry state
            // for the settling step's descendants only.
            let mut step_state_contributions: BTreeMap<String, StepStateContribution> =
                BTreeMap::new();
            // Run-wide capture claims: `(instance key, output name)` → the
            // capture identity and step that first claimed it in this run. A
            // second claim naming a different identity is a configuration
            // error reported at settlement, not resolved by settlement order
            // (see `record_capture_claims`).
            let mut run_capture_claims: BTreeMap<(DerivedHash, String), (String, String)> =
                BTreeMap::new();

            // Ready-queue dispatch: a step becomes eligible the moment its
            // own `depends_on` edges have settled, and pulls any free worker
            // from the pool — there is no level barrier. Both request views
            // are scoped to the step's precomputed transitive-dep closure
            // at spawn, so what a step sees never depends on which
            // unrelated branches happened to settle earlier.
            let mut in_degree = dependency_graph.in_degree;
            // The third field remembers which worker queued a retry, so the
            // live to-retry count is cleared on that slot when a worker takes
            // the attempt, even when a different worker runs it.
            let mut ready: VecDeque<(String, u32, Option<usize>)> = in_degree
                .iter()
                .filter(|(_, deg)| **deg == 0)
                .map(|(id, _)| (id.clone(), 1u32, None))
                .collect();
            let mut free_workers: VecDeque<usize> = (0..self.workers.len()).collect();
            let mut in_flight = futures_util::stream::FuturesUnordered::new();
            let mut settled_steps = 0usize;
            // Run-wide in-flight call count per tool name. Compared against each
            // tool's `max_concurrent_calls` before dispatch; `0` means no cap.
            let mut in_flight_by_tool: BTreeMap<String, usize> = BTreeMap::new();
            // Steps whose dependencies settled but whose tool is at its cap. Kept
            // out of `ready` so a saturated tool never blocks unrelated steps.
            let mut parked: Vec<(String, u32, Option<usize>)> = Vec::new();

            // Release a settled step's dependents and count the settlement.
            // Shared by normal completions and blocked steps so the two paths
            // cannot drift.
            let release_dependents = |step_id: &str,
                                      settled_steps: &mut usize,
                                      in_degree: &mut BTreeMap<String, usize>,
                                      ready: &mut VecDeque<(String, u32, Option<usize>)>,
                                      dependents: &BTreeMap<String, Vec<String>>| {
                *settled_steps += 1;
                if let Some(deps) = dependents.get(step_id) {
                    for dependent in deps {
                        if let Some(deg) = in_degree.get_mut(dependent) {
                            *deg -= 1;
                            if *deg == 0 {
                                ready.push_back((dependent.clone(), 1, None));
                            }
                        }
                    }
                }
            };

            while settled_steps < total_steps {
                // Dispatch every ready step onto a free worker; when no
                // worker is free, park the step and wait for a completion.
                'dispatch: while let Some((step_id, attempt, retry_origin)) = ready.pop_front() {
                    // A dependent of a failed step is blocked: it never
                    // dispatches, it is reported as blocked (not failed), and
                    // it still releases its own dependents so the graph drains.
                    if let Some(blocked_by) = ancestor_closures
                        .get(&step_id)
                        .and_then(|ancestors| ancestors.iter().find(|a| failed.contains(*a)).cloned())
                    {
                        blocked_steps += 1;
                        blocked_step_details.push(crate::api::BlockedStepDetail {
                            step_id: step_id.clone(),
                            blocked_by,
                        });
                        // Blocked steps do not advance the overall success
                        // numerator. They are counted separately in the suffix.
                        #[cfg(feature = "progress")]
                        {
                            if attempt > 1 {
                                queued_retries = queued_retries.saturating_sub(1);
                                overall_to_retry -= 1;
                            } else {
                                overall_ongoing -= 1;
                            }
                            overall_failed += 1;
                            debug_assert_eq!(
                                overall_completed + overall_ongoing + overall_to_retry + overall_failed,
                                total_steps,
                                "workflow overall bucket invariant on blocked step"
                            );
                        }
                        release_dependents(
                            &step_id,
                            &mut settled_steps,
                            &mut in_degree,
                            &mut ready,
                            &dependency_graph.dependents,
                        );
                        continue;
                    }

                    let Some(worker_idx) = free_workers.pop_front() else {
                        ready.push_back((step_id, attempt, retry_origin));
                        break 'dispatch;
                    };

                    let step =
                        workflow.steps.value().iter().find(|s| s.id == *step_id).ok_or_else(|| {
                            ConductorError::Internal(format!(
                                "step '{step_id}' not found in workflow"
                            ))
                        })?;

                    let tool_spec = resolve_step_tool_spec(&unified.tools, step)?;

                    // Tool concurrency cap: a step dispatches only while its
                    // tool is under `max_concurrent_calls`. A saturated tool's
                    // step parks (kept out of `ready`) and yields its worker, so
                    // the cap serializes one tool without blocking others.
                    let running = in_flight_by_tool.get(&step.tool).copied().unwrap_or(0);
                    if let Some(cap) = tool_spec.max_concurrent_calls
                        && running >= cap
                    {
                        free_workers.push_back(worker_idx);
                        parked.push((step_id.clone(), attempt, retry_origin));
                        continue;
                    }

                    let required_output_names =
                        required_outputs.get(&step.id).cloned().unwrap_or_default();

                    // Dependency-scoped request views: both maps handed to
                    // the worker contain exactly what this step's
                    // transitive dependencies produced in this run, so
                    // neither depends on unrelated branches' settlement
                    // timing.
                    let ancestors = ancestor_closures.get(&step_id).ok_or_else(|| {
                        ConductorError::Internal(format!(
                            "no ancestor closure computed for step '{step_id}'"
                        ))
                    })?;
                    let current_step_outputs =
                        Arc::new(scoped_step_outputs(&step_outputs, ancestors));
                    let current_state_snapshot = if ancestors
                        .iter()
                        .any(|ancestor| step_state_contributions.contains_key(ancestor))
                    {
                        Arc::new(scoped_state_snapshot(
                            &run_entry_state,
                            ancestors,
                            &step_state_contributions,
                        ))
                    } else {
                        // No ancestor merged anything this run (a root, or
                        // ancestors that all failed): the run-entry state
                        // IS the scoped view, and sharing its `Arc` keeps
                        // the common case free of a deep clone.
                        run_entry_state.clone()
                    };

                    let request = StepExecutionRequest {
                        unified: Arc::new(unified.clone()),
                        workflow_id: workflow_name.to_string(),
                        step: step.clone(),
                        impure_timestamp: if tool_spec.is_impure {
                            Some(Timestamp::now())
                        } else {
                            None
                        },
                        state_snapshot: current_state_snapshot,
                        outermost_config_dir: outermost_config_dir.to_path_buf(),
                        conductor_tmp_dir: self.conductor_tmp_dir.clone(),
                        conductor_tools_dir: self.conductor_tools_dir.clone(),
                        runtime_gate: Arc::clone(&self.runtime_gate),
                        host_builtins: host_builtins.clone(),
                        step_outputs: current_step_outputs,
                        required_output_names,
                        force_rerun: options.force_rerun,
                        instance_key_mode: instance_key_mode.clone(),
                        deadline: options.deadline,
                    };

                    // The retry is no longer queued on the slot that
                    // produced it. Retract the attempt from the origin so the
                    // same logical attempt is not double-counted across slots.
                    #[cfg(feature = "progress")]
                    if let Some(origin) = retry_origin
                        && options.progress_group.is_some()
                    {
                        if origin == worker_idx {
                            // Same worker reclaimed the retry: keep the retained
                            // assignment, only clear the pending-retry bucket.
                            if worker_pending_retry[origin] > 0 {
                                worker_pending_retry[origin] -= 1;
                            }
                        } else {
                            if worker_pending_retry[origin] > 0 {
                                worker_pending_retry[origin] -= 1;
                                worker_steps_assigned[origin] =
                                    worker_steps_assigned[origin].saturating_sub(1);
                            }
                            debug_assert_eq!(
                                worker_steps_succeeded[origin]
                                    + worker_ongoing[origin]
                                    + worker_pending_retry[origin]
                                    + worker_terminal_failed[origin],
                                worker_steps_assigned[origin],
                                "worker slot tally invariant after retry reassignment (origin)"
                            );
                            let origin_bar = &worker_bars[origin];
                            set_worker_elapsed_label(
                                origin_bar,
                                worker_slot_label(
                                    WorkerSlotState::Idle,
                                    "",
                                    "",
                                    "",
                                    worker_steps_succeeded[origin],
                                    worker_steps_assigned[origin],
                                ),
                                worker_active_elapsed[origin],
                                false,
                            );
                            set_worker_status_suffix(
                                origin_bar,
                                worker_cached[origin],
                                worker_terminal_failed[origin],
                                worker_pending_retry[origin],
                            );
                            if worker_steps_assigned[origin] == 0 {
                                origin_bar.set_total(0);
                                origin_bar.set_position(0);
                            } else {
                                origin_bar.set_total(worker_steps_assigned[origin] as u64);
                            }
                            origin_bar.finish_success();
                        }
                    }

                    let worker = self.workers[worker_idx].clone();

                    // A retry stops waiting as soon as a worker takes it.
                    // Initial attempts never enter this count.
                    #[cfg(feature = "progress")]
                    if attempt > 1 {
                        queued_retries = queued_retries.saturating_sub(1);
                        overall_to_retry -= 1;
                        overall_ongoing += 1;
                        debug_assert_eq!(
                            overall_completed + overall_ongoing + overall_to_retry + overall_failed,
                            total_steps,
                            "workflow overall bucket invariant on retry dispatch"
                        );
                    }

                    // Update the fixed worker-slot bar before dispatch so it
                    // appears immediately.  The slot is reused (never
                    // recreated), so the bar count stays fixed at `pool_size`.
                    #[cfg(feature = "progress")]
                    if options.progress_group.is_some() {
                        let same_worker_retry = retry_origin == Some(worker_idx);
                        if !same_worker_retry {
                            worker_steps_assigned[worker_idx] += 1;
                        }
                        worker_ongoing[worker_idx] = 1;
                        debug_assert_eq!(
                            worker_steps_succeeded[worker_idx]
                                + worker_ongoing[worker_idx]
                                + worker_pending_retry[worker_idx]
                                + worker_terminal_failed[worker_idx],
                            worker_steps_assigned[worker_idx],
                            "worker slot tally invariant at dispatch"
                        );
                        let bar = worker_bars[worker_idx].clone();
                        // Re-activate the worker bar from finished-idle
                        // to active. restart() clears the terminal marker and
                        // starts this attempt's clock from zero; the label
                        // adds the settled attempts back on top of it.
                        bar.restart();
                        let assigned = worker_steps_assigned[worker_idx];
                        set_worker_elapsed_label(
                            &bar,
                            worker_slot_label(
                                WorkerSlotState::Active,
                                workflow_name,
                                &step_id,
                                &step.tool,
                                // Completed successes only; the dispatched
                                // attempt is ongoing, not completed.
                                worker_steps_succeeded[worker_idx],
                                assigned,
                            ),
                            worker_active_elapsed[worker_idx],
                            true,
                        );
                        bar.set_total(assigned as u64);
                        // Dispatch declares in-flight work (Task 6):
                        // the bar spins until its settlement finishes
                        // it, and the terminal status parks the row
                        // afterwards.
                        bar.set_animating(true);
                    }

                    *in_flight_by_tool.entry(step.tool.clone()).or_insert(0) += 1;

                    let step = step.clone();
                    in_flight.push(async move {
                        // No transport timeout on this dispatch: the step's
                        // duration bound is the executable watchdog inside
                        // its worker, and the run-level bound is the
                        // `run_workflow` RPC budget in `node.rs`. A wedged
                        // in-process builtin is bounded only by that
                        // run-level budget.
                        let result = worker
                            .call(
                                |reply| StepWorkerMessage::ExecuteStep(Box::new(request), reply),
                                None,
                            )
                            .await;
                        let result = match result {
                            Ok(CallResult::Success(v)) => v.map_err(|e| (StepFailureKind::Step, e)),
                            // Unreachable at this call site: the reply port
                            // carries no timeout, so only worker death
                            // (`RPC channel closed`) or a step error can end
                            // the call early. The arm stays for enum
                            // exhaustiveness.
                            Ok(CallResult::Timeout) => Err((
                                StepFailureKind::Rpc,
                                ConductorError::rpc_error("StepWorker", "RPC timeout"),
                            )),
                            Ok(_) => Err((
                                StepFailureKind::Rpc,
                                ConductorError::rpc_error("StepWorker", "RPC channel closed"),
                            )),
                            Err(e) => Err((
                                StepFailureKind::Rpc,
                                ConductorError::rpc_error("StepWorker", e),
                            )),
                        };
                        StepCompletion { step_id, attempt, worker_idx, step, result }
                    });
                }

                // Blocked steps can settle the rest of the graph during dispatch
                // without dispatching anything, which leaves `in_flight` empty.
                // Loop back so the `while settled_steps < total_steps` condition
                // exits cleanly instead of tripping the stall guard below.
                if settled_steps >= total_steps {
                    continue;
                }

                // Livelock guard: every remaining step parked on a capped tool
                // while nothing is in flight means the cap accounting broke — a
                // cap is only reachable while that tool has a step genuinely in
                // flight. Fail loudly with the parked ids instead of falling
                // through to the opaque stall error below.
                if in_flight.is_empty() && ready.is_empty() && !parked.is_empty() {
                    let ids: Vec<&str> =
                        parked.iter().map(|(id, _, _)| id.as_str()).collect();
                    return Err(ConductorError::Internal(format!(
                        "scheduler stalled: {} step(s) parked on capped tools with nothing in flight: {:?}",
                        parked.len(),
                        ids
                    )));
                }

                let completion = in_flight.next().await.ok_or_else(|| {
                    ConductorError::Internal(format!(
                        "scheduler stalled with {} steps still unsettled",
                        total_steps - settled_steps
                    ))
                })?;
                let StepCompletion { step_id, attempt, worker_idx, step, result } = completion;

                // The bar's clock still measures only the attempt that just
                // settled. Move that duration into the slot's total before
                // the terminal label is installed, so the label does not add
                // a frozen clock a second time.
                #[cfg(feature = "progress")]
                if options.progress_group.is_some() {
                    let attempt_elapsed = worker_bars[worker_idx].snapshot().elapsed;
                    worker_active_elapsed[worker_idx] += attempt_elapsed;
                }

                // Retries resolve once, here: a step may lower or raise its
                // tool's count, and an absent override means the tool's value
                // applies. `0` is a real answer, so the comparison is on the
                // attempt count, not on a truthiness test.
                let effective_max_retries = effective_max_retries_for_step(&step, &unified.tools)?;
                // A step stopped by the run deadline is not retried: the bound
                // the caller set does not get a second attempt, and the retry
                // would only run into the same expired instant.
                let deadline_stopped_this_step = matches!(
                    &result,
                    Err((_, error)) if matches!(error, ConductorError::RunDeadlineExceeded)
                );
                let may_retry = !deadline_stopped_this_step
                    && (attempt as usize) <= effective_max_retries
                    && effective_max_retries > 0;

                // `settled` is false only for a retry: the step re-enters the
                // ready queue without releasing its dependents and without
                // advancing the overall bar.
                let mut settled = true;
                match result {
                    Ok(bundle) => {
                        if bundle.cache_hit {
                            cached_steps += 1;
                        } else {
                            executed_steps += 1;
                        }
                        if attempt > 1 {
                            retried_steps += 1;
                        }
                        let StepExecutionBundle {
                            instance,
                            instance_key,
                            rekeyed_from,
                            lookup_side_effects,
                            maintenance_rekey,
                            cache_hit,
                            producible_outputs,
                        } = bundle;
                        // Preserve lookup-maintenance re-key state even when a
                        // migrated hit was rejected for missing blobs and the
                        // step fell back to execution. This keeps the map from
                        // naming a removed key before the settled result's
                        // pointer is written below.
                        if let Some((old_key, maintenance_new_key)) = maintenance_rekey {
                            if old_key != maintenance_new_key {
                                state.tool_call_instances.remove(&old_key);
                            }
                            if let Some(updated) = lookup_side_effects.get(&maintenance_new_key) {
                                state.tool_call_instances.insert(maintenance_new_key, updated.clone());
                            }
                            state
                                .step_instances
                                .entry(workflow_name.to_string())
                                .or_default()
                                .insert(step_id.clone(), maintenance_new_key);
                        }

                        // The two conflict rules are enforced as steps settle:
                        // a claim that contradicts an earlier one in this run
                        // fails the run before it writes anything, and long
                        // before a dependent could read bytes nobody agreed on.
                        //
                        // Only an execution claims. A cache hit returns the
                        // stored instance — which by then may name artifacts
                        // other steps recorded under other specs — so claiming
                        // it would make the hit speak for work it did not do and
                        // turn a changed declaration elsewhere into a phantom
                        // conflict that repeats on every sync.
                        if !cache_hit {
                            record_capture_claims(
                                &mut run_capture_claims,
                                &instance,
                                instance_key,
                                &step_id,
                            )?;
                        }
                        for (name, record) in &instance.outputs {
                            if let Some(hash) = record.hash_nk {
                                step_outputs
                                    .entry(step_id.clone())
                                    .or_default()
                                    .insert(name.clone(), hash);
                            }
                        }
                        // Apply lookup-maintenance side effects (e.g. a mapped
                        // instance whose `attempted_key_version_nk` was advanced
                        // on a different-content miss). These update instances
                        // other than the settled one and must not disturb the
                        // step_instances pointer.
                        for (key, updated) in lookup_side_effects {
                            if key != instance_key {
                                state.tool_call_instances.insert(key, updated);
                            }
                        }
                        // A migration re-key moves the instance to a new key in
                        // the same settlement write as storing the migrated
                        // instance. The old key is removed so the instance is
                        // filed under exactly one key; the step pointer is moved
                        // below together with every successful settlement.
                        let stored_lookup_key = rekeyed_from.unwrap_or(instance_key);
                        if let Some(old_key) = rekeyed_from
                            && old_key != instance_key
                        {
                            state.tool_call_instances.remove(&old_key);
                        }
                        // Insert executed instance into state so subsequent
                        // steps (and future runs) can find cache hits, with the
                        // GC last-reference clock set to this settlement. A run
                        // referencing an instance is what keeps it alive across
                        // GC sweeps, and both a fresh execution and a cache hit
                        // are references. The contribution is retained so later
                        // spawns scope their state snapshot to their own
                        // ancestors (see `scoped_state_snapshot`).
                        //
                        // Two things are merged, not overwritten. The stored
                        // record may name steps this settlement's probe view
                        // never showed (two sibling roots sharing a key each
                        // see only the run-entry state), so provenance is
                        // unioned; and an execution's captured outputs are
                        // unioned against the stored entries, because each
                        // settlement speaks only for the names its own
                        // execution produced. A replacement would drop a
                        // sibling's step-only name and put the pair on a
                        // forever-re-executing loop.
                        let stored = state.tool_call_instances.get(&stored_lookup_key);
                        let mut incoming = instance;
                        if let Some(stored) = stored {
                            // A hit produced no artifact, so it contributes only
                            // `step_ids` and leaves the recorded outputs as the
                            // store holds them. Unioning the hit's snapshot here
                            // would let a stale entry overwrite a sibling's
                            // in-flight replacement, and the step that made the
                            // replacement would miss again on every sync.
                            incoming.outputs = if cache_hit {
                                stored.outputs.clone()
                            } else {
                                // Either record calling the work impure is
                                // enough: the byte-identity error is only
                                // meaningful when both agree it is
                                // reproducible.
                                let impure = stored.impure_nk || incoming.impure_nk;
                                merge_captured_outputs(
                                    &stored.outputs,
                                    &producible_outputs,
                                    incoming.outputs,
                                    SettlingStep { step_id: &step_id, impure },
                                )?
                            };
                        }
                        let mut instance = with_accumulated_step_ids(stored, incoming);
                        instance.last_referenced_at_nk = Timestamp::now();
                        // Prune step_ids_nk entries for steps no longer declared.
                        instance.step_ids_nk.retain(|sr| {
                            unified
                                .workflows
                                .get(&sr.workflow_id)
                                .is_some_and(|wf| wf.steps.value().iter().any(|s| s.id == sr.step_id))
                        });
                        let contribution = StepStateContribution { instance, instance_key };
                        state.tool_call_instances.insert(instance_key, contribution.instance.clone());
                        step_state_contributions.insert(step_id.clone(), contribution);
                        // `step_instances` is written only after the instance has
                        // been stored, on every successful run (hit or executed,
                        // including a re-keyed hit), so the map never names a key
                        // that is not there even if the workflow later fails.
                        state
                            .step_instances
                            .entry(workflow_name.to_string())
                            .or_default()
                            .insert(step_id.clone(), instance_key);
                        #[cfg(feature = "progress")]
                        {
                            overall_ongoing -= 1;
                            overall_completed += 1;
                            debug_assert_eq!(
                                overall_completed + overall_ongoing + overall_to_retry + overall_failed,
                                total_steps,
                                "workflow overall bucket invariant on success"
                            );
                        }
                        #[cfg(feature = "progress")]
                        if options.progress_group.is_some() {
                            worker_ongoing[worker_idx] = 0;
                            worker_steps_succeeded[worker_idx] += 1;
                            let bar = &worker_bars[worker_idx];
                            let assigned = worker_steps_assigned[worker_idx];
                            debug_assert_eq!(
                                worker_steps_succeeded[worker_idx]
                                    + worker_ongoing[worker_idx]
                                    + worker_pending_retry[worker_idx]
                                    + worker_terminal_failed[worker_idx],
                                assigned,
                                "worker slot tally invariant on success"
                            );
                            set_worker_elapsed_label(
                                bar,
                                worker_slot_label(
                                    WorkerSlotState::Idle,
                                    "",
                                    "",
                                    "",
                                    worker_steps_succeeded[worker_idx],
                                    assigned,
                                ),
                                worker_active_elapsed[worker_idx],
                                false,
                            );
                            if cache_hit {
                                worker_cached[worker_idx] += 1;
                            }
                            set_worker_status_suffix(
                                bar,
                                worker_cached[worker_idx],
                                worker_terminal_failed[worker_idx],
                                worker_pending_retry[worker_idx],
                            );
                            bar.set_total(assigned as u64);
                            bar.advance(1);
                            bar.finish_success();
                        }
                        #[cfg(feature = "progress")]
                        if let Some(ref ob) = overall_bar {
                            ob.set_position(overall_completed as u64);
                        }
                    }
                    Err((kind, e)) => {
                        if matches!(e, ConductorError::RunDeadlineExceeded) {
                            deadline_stopped_a_step = true;
                        } else {
                            a_step_failed_for_real = true;
                        }
                        let kind_label = match kind {
                            StepFailureKind::Step => "failed",
                            StepFailureKind::Rpc => "RPC failed",
                        };
                        let failure = match &e {
                            ConductorError::ProcessExited { command, exit_code, stderr } => {
                                StepFailureDetail::ProcessExited {
                                    command: command.clone(),
                                    exit_code: *exit_code,
                                    stderr: stderr.clone(),
                                }
                            }
                            other => StepFailureDetail::Message(other.to_string()),
                        };
                        let detail = FailedStepDetail {
                            workflow_name: workflow_name.to_owned(),
                            step_id: step_id.clone(),
                            failure,
                        };
                        if may_retry {
                            settled = false;
                            tracing::warn!(
                                "{kind_label}: {detail} (attempt {attempt}), retrying"
                            );
                            #[cfg(feature = "progress")]
                            if options.progress_group.is_some() {
                                worker_ongoing[worker_idx] = 0;
                                worker_pending_retry[worker_idx] += 1;
                                let bar = &worker_bars[worker_idx];
                                let assigned = worker_steps_assigned[worker_idx];
                                debug_assert_eq!(
                                    worker_steps_succeeded[worker_idx]
                                        + worker_ongoing[worker_idx]
                                        + worker_pending_retry[worker_idx]
                                        + worker_terminal_failed[worker_idx],
                                    assigned,
                                    "worker slot tally invariant on pending retry"
                                );
                                set_worker_elapsed_label(
                                    bar,
                                    worker_slot_label(
                                        WorkerSlotState::PendingRetry,
                                        "",
                                        "",
                                        "",
                                        // Pending retry is not a successful
                                        // completion.
                                        worker_steps_succeeded[worker_idx],
                                        assigned,
                                    ),
                                    worker_active_elapsed[worker_idx],
                                    false,
                                );
                                set_worker_status_suffix(
                                    bar,
                                    worker_cached[worker_idx],
                                    worker_terminal_failed[worker_idx],
                                    worker_pending_retry[worker_idx],
                                );
                                bar.set_total(assigned as u64);
                                bar.advance(1);
                                // Transient red failure marker until dispatch.
                                bar.finish_error();
                            }
                            // The step re-enters the queue; the worker it just
                            // used is freed below like any other settlement.
                            #[cfg(feature = "progress")]
                            {
                                queued_retries += 1;
                                overall_ongoing -= 1;
                                overall_to_retry += 1;
                                debug_assert_eq!(
                                    overall_completed + overall_ongoing + overall_to_retry + overall_failed,
                                    total_steps,
                                    "workflow overall bucket invariant on pending retry"
                                );
                            }
                            ready.push_back((step_id.clone(), attempt + 1, Some(worker_idx)));
                        } else {
                            failed_steps += 1;
                            failed.insert(step_id.clone());
                            failed_step_details.push(detail.clone());
                            tracing::error!("{kind_label}: {detail}");
                            #[cfg(feature = "progress")]
                            {
                                overall_ongoing -= 1;
                                overall_failed += 1;
                                debug_assert_eq!(
                                    overall_completed + overall_ongoing + overall_to_retry + overall_failed,
                                    total_steps,
                                    "workflow overall bucket invariant on terminal failure"
                                );
                            }
                            #[cfg(feature = "progress")]
                            if options.progress_group.is_some() {
                                worker_ongoing[worker_idx] = 0;
                                worker_terminal_failed[worker_idx] += 1;
                                let bar = &worker_bars[worker_idx];
                                let assigned = worker_steps_assigned[worker_idx];
                                debug_assert_eq!(
                                    worker_steps_succeeded[worker_idx]
                                        + worker_ongoing[worker_idx]
                                        + worker_pending_retry[worker_idx]
                                        + worker_terminal_failed[worker_idx],
                                    assigned,
                                    "worker slot tally invariant on terminal failure"
                                );
                                set_worker_elapsed_label(
                                    bar,
                                    worker_slot_label(
                                        WorkerSlotState::Failed,
                                        "",
                                        "",
                                        "",
                                        // Successful completions only.
                                        worker_steps_succeeded[worker_idx],
                                        assigned,
                                    ),
                                    worker_active_elapsed[worker_idx],
                                    false,
                                );
                                set_worker_status_suffix(
                                    bar,
                                    worker_cached[worker_idx],
                                    worker_terminal_failed[worker_idx],
                                    worker_pending_retry[worker_idx],
                                );
                                bar.set_total(assigned as u64);
                                bar.advance(1);
                                bar.finish_error();
                            }
                            // Terminal failure does not advance the overall
                            // success numerator. The overall bar position
                            // tracks successful completions only.
                        }
                    }
                }

                // The worker is free again the moment the attempt settles —
                // including a retry, whose step holds no worker while queued.
                free_workers.push_back(worker_idx);

                // Release this tool's slot, then re-admit any parked step whose
                // tool just dropped back below its cap. Runs on every settlement
                // (retries included), matching the increment on dispatch, so the
                // counter can never stay elevated above the steps actually in
                // flight.
                if let Some(count) = in_flight_by_tool.get_mut(&step.tool) {
                    *count = count.saturating_sub(1);
                }
                let mut still_parked = Vec::new();
                for (parked_id, parked_attempt, parked_origin) in parked.drain(..) {
                    let parked_tool = workflow
                        .steps
                        .value()
                        .iter()
                        .find(|s| s.id == parked_id)
                        .map(|s| s.tool.as_str())
                        .unwrap_or_default();
                    let running = in_flight_by_tool.get(parked_tool).copied().unwrap_or(0);
                    let capped = tool_at_concurrency_cap(&unified.tools, parked_tool, running)?;
                    if capped {
                        still_parked.push((parked_id, parked_attempt, parked_origin));
                    } else {
                        ready.push_back((parked_id, parked_attempt, parked_origin));
                    }
                }
                parked = still_parked;
                if settled {
                    // A dependent of a failed step is blocked, and a blocked
                    // step still releases its own dependents so the graph
                    // drains.
                    release_dependents(
                        &step_id,
                        &mut settled_steps,
                        &mut in_degree,
                        &mut ready,
                        &dependency_graph.dependents,
                    );
                }
            }

            // The overall workflow bar is not finished here: recording the
            // run's instances, removing the runtime tmp dir, and saving state
            // all still follow, so the bar only enters finalizing. The facade
            // that owns the bar (`Conductor::run_workflow`) finishes it after
            // the state save, red on any failure. Failed steps are still
            // recorded in `RunSummary` and surfaced to the caller.
            //
            // The suffix reports only the counts a reader can act on: reused
            // instances, terminal failures, and retries still waiting in the
            // ready queue. Executed steps and retries that already settled
            // stay in `RunSummary` but never appear on this row. Zero counts
            // are dropped by the status-list builder.
            #[cfg(feature = "progress")]
            if let Some(ref bar) = overall_bar {
                let cached_count = u32::try_from(cached_steps).unwrap_or(u32::MAX);
                let failed_count = u32::try_from(failed_steps).unwrap_or(u32::MAX);
                let retry_count = u32::try_from(queued_retries).unwrap_or(u32::MAX);
                let blocked_count = u32::try_from(blocked_steps).unwrap_or(u32::MAX);
                bar.set_suffix_components(mediapm_utils::progress::SuffixComponents::status_list(
                    &[
                        mediapm_utils::progress::StatusCount {
                            word: "cached",
                            count: Some(cached_count),
                        },
                        mediapm_utils::progress::StatusCount {
                            word: "failed",
                            count: Some(failed_count),
                        },
                        mediapm_utils::progress::StatusCount {
                            word: "to retry",
                            count: Some(retry_count),
                        },
                        mediapm_utils::progress::StatusCount {
                            word: "blocked",
                            count: Some(blocked_count),
                        },
                    ],
                ));
                bar.begin_finalizing();
            }
            #[cfg(feature = "progress")]
            {
                debug_assert_eq!(
                    overall_to_retry, 0,
                    "workflow to_retry reaches zero at run end"
                );
                debug_assert_eq!(
                    overall_completed + overall_ongoing + overall_to_retry + overall_failed,
                    total_steps,
                    "workflow overall bucket invariant at run end"
                );
            }

            // A run stopped only by its deadline reports that, not the step
            // failures the deadline caused: every one of them was stopped by
            // the same instant, and the caller asked for a bound. When a step
            // also failed for a reason of its own, the summary is returned
            // instead, so that real failure is not replaced by the deadline.
            // The in-flight steps were joined above and their children reaped,
            // so nothing keeps running when the caller reads this.
            if deadline_stopped_a_step && !a_step_failed_for_real {
                return Err(ConductorError::RunDeadlineExceeded);
            }

            // Record this run as the workflow's live set: the instances it
            // executed and the ones it reused. Replaced wholesale so a step that
            // left the workflow stops protecting what it used to read. A failed
            // run records nothing and leaves the previous seed in place.
            if failed_steps == 0 {
                // Maintain step_instances for all declared steps of this workflow
                // and drop entries for steps no longer declared. Settled
                // contributions provide the final (possibly re-keyed) instance
                // key for steps that ran in this pass.
                let mut by_step: BTreeMap<String, DerivedHash> = BTreeMap::new();
                for step in workflow.steps.value().as_slice() {
                    if let Some(contribution) = step_state_contributions.get(&step.id) {
                        by_step.insert(step.id.clone(), contribution.instance_key);
                    } else if let Some(existing) = state
                        .step_instances
                        .get(workflow_name)
                        .and_then(|m| m.get(&step.id))
                        .copied()
                    {
                        // Preserve an existing pointer for a declared step not
                        // settled in this contribution map (defensive). Its
                        // digest mode is carried through, never unwrapped.
                        by_step.insert(step.id.clone(), existing);
                    }
                }
                if by_step.is_empty() {
                    state.step_instances.remove(workflow_name);
                } else {
                    state.step_instances.insert(workflow_name.to_string(), by_step);
                }
            }

            Ok(RunSummary {
                total_steps,
                executed_steps,
                cached_steps,
                failed_steps,
                blocked_steps,
                retried_steps,
                failed_step_details,
                blocked_step_details,
                step_outputs_dir: None,
                warnings: Vec::new(),
                elapsed: std::time::Duration::default(),
            })
        }
        .await;

        if let Err(error) =
            super::step_worker::sandbox::remove_runtime_tmp_dir(&self.conductor_tmp_dir).await
        {
            tracing::warn!("failed to remove workflow sandboxes: {error}");
        }

        outcome
    }

    /// Returns a default runtime diagnostics snapshot.
    #[must_use]
    #[expect(
        clippy::unused_self,
        reason = "instance method for symmetry with the actor-facing diagnostics API"
    )]
    pub(crate) fn runtime_diagnostics(&self) -> RuntimeDiagnostics {
        RuntimeDiagnostics::default()
    }

    /// Runs conductor garbage collection on the orchestration state and CAS.
    ///
    /// CONDUCTOR GC — distinct from CAS GC.  Calls the three-phase
    /// [`crate::gc::run_conductor_gc`] which handles instance pruning, CAS orphan
    /// reclamation, and CAS metadata maintenance.
    ///
    /// The reachable set is computed by the pass from the seeds the runs
    /// recorded; it is deliberately not a parameter, so no caller can hand the
    /// sweep a key set that happens to be empty. The grace period is a
    /// parameter: it is the facade's configured GC TTL, threaded here from
    /// `Conductor::with_gc_settings` so the manual sweep and the background
    /// sweep age records against the same value.
    pub(crate) async fn run_gc(
        &self,
        state: &mut ConductorState,
        unified: &UnifiedNickelDocument,
        ttl_seconds: u64,
    ) -> Result<crate::gc::ConductorGcReport, ConductorError> {
        let report = crate::gc::run_conductor_gc(&*self.cas, state, unified, ttl_seconds).await?;
        // An abstained pass removed nothing because it judged nothing, and a line
        // that says "completed" beside two zeroes reads as a library with nothing
        // to do. The reason is what an operator acts on.
        match &report.classification {
            crate::gc::GcClassification::Abstained { reason } => {
                tracing::info!("conductor GC abstained: {reason}");
            }
            crate::gc::GcClassification::Classified => {
                tracing::info!(
                    "conductor GC completed: {} instances removed, {} orphans removed",
                    report.instances_removed,
                    report.orphans_removed,
                );
            }
        }
        Ok(report)
    }

    /// Deterministically tears down actor-owned resources: every step worker,
    /// stopped with a bounded wait so their states — including their CAS clones
    /// — drop.
    ///
    /// After this returns, the only CAS clone still held by the actor is
    /// `self.cas`, which is released when the coordinator state drops on actor
    /// stop. Background maintenance is not among the resources here: it belongs
    /// to the facade, which owns the state a pass has to write back.
    pub(crate) async fn shutdown(&mut self) -> Result<(), ConductorError> {
        for worker in std::mem::take(&mut self.workers) {
            let _ = worker.stop_and_wait(None, Some(std::time::Duration::from_secs(5))).await;
        }
        Ok(())
    }
}

/// Resolves a tool spec by exact catalogue key.
///
/// A missing key is a hard error at every site; a bare logical id never
/// resolves.
fn resolve_step_tool_spec<'a>(
    tools: &'a BTreeMap<String, UnifiedToolSpec>,
    step: &WorkflowStepSpec,
) -> Result<&'a UnifiedToolSpec, ConductorError> {
    tools.get(&step.tool).ok_or_else(|| {
        ConductorError::Workflow(format!(
            "step '{}' references unknown tool '{}'",
            step.id, step.tool,
        ))
    })
}

/// Resolves the effective retry limit for a step.
///
/// Uses the step's own `runtime.max_retries` override when present;
/// otherwise the tool's configured limit. A missing tool is a hard error so an
/// unknown tool never silently degrades to the default retry count.
fn effective_max_retries_for_step(
    step: &WorkflowStepSpec,
    tools: &BTreeMap<String, UnifiedToolSpec>,
) -> Result<usize, ConductorError> {
    if let Some(n) = step.runtime.value().as_ref().and_then(|r| *r.max_retries.value()) {
        return Ok(n);
    }
    let tool_spec = tools.get(&step.tool).ok_or_else(|| {
        ConductorError::Workflow(format!(
            "step '{}' references unknown tool '{}'",
            step.id, step.tool,
        ))
    })?;
    Ok(tool_spec.max_retries)
}

/// Returns whether a tool is at its concurrency cap for the given in-flight
/// count.
///
/// A missing tool is a hard error so an unknown tool never silently degrades to
/// unlimited concurrency.
fn tool_at_concurrency_cap(
    tools: &BTreeMap<String, UnifiedToolSpec>,
    tool_id: &str,
    in_flight: usize,
) -> Result<bool, ConductorError> {
    let spec = tools.get(tool_id).ok_or_else(|| {
        ConductorError::Workflow(format!("tool '{tool_id}' not found in unified config"))
    })?;
    Ok(spec.max_concurrent_calls.is_some_and(|cap| in_flight >= cap))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::StepRef;

    /// Verifies the dependency graph records in-degree and reverse edges for
    /// a basic DAG, so the scheduler seeds the right initial ready queue.
    #[test]
    fn dependency_graph_basic_dag() {
        let steps = vec![
            WorkflowStepSpec {
                id: "a".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            },
            WorkflowStepSpec {
                id: "b".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["a".to_string()]),
            },
            WorkflowStepSpec {
                id: "c".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["a".to_string()]),
            },
        ];

        let graph = DependencyGraph::build(&steps).expect("graph should build");
        assert_eq!(graph.in_degree.get("a"), Some(&0), "a is initially ready");
        assert_eq!(graph.in_degree.get("b"), Some(&1), "b waits on a");
        assert_eq!(graph.in_degree.get("c"), Some(&1), "c waits on a");
        assert_eq!(
            graph.dependents.get("a"),
            Some(&vec!["b".to_string(), "c".to_string()]),
            "settling a releases both b and c"
        );
    }

    /// Verifies the dependency graph detects cycles.
    #[test]
    fn dependency_graph_detects_cycle() {
        let steps = vec![
            WorkflowStepSpec {
                id: "a".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["b".to_string()]),
            },
            WorkflowStepSpec {
                id: "b".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["a".to_string()]),
            },
        ];

        assert!(DependencyGraph::build(&steps).is_err());
    }

    /// Verifies the dependency graph returns error for unknown dependency.
    #[test]
    fn dependency_graph_unknown_dependency() {
        let steps = vec![WorkflowStepSpec {
            id: "a".to_string(),
            tool: "echo".to_string(),
            inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(Some(crate::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
            })),
            depends_on: mediapm_utils::value::Resolved::Explicit(vec!["nonexistent".to_string()]),
        }];

        assert!(DependencyGraph::build(&steps).is_err());
    }

    /// Verifies `compute_required_outputs` finds references in input values.
    #[test]
    fn compute_required_outputs_finds_references() {
        let steps = vec![
            WorkflowStepSpec {
                id: "step-1".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            },
            WorkflowStepSpec {
                id: "step-2".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                    "message".to_string(),
                    crate::config::InputBinding::String(
                        "${step_output[\"step-1\"][\"result\"]}".to_string(),
                    ),
                )])),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["step-1".to_string()]),
            },
        ];

        let required = compute_required_outputs(&steps);
        assert!(required.contains_key("step-1"));
        assert!(required["step-1"].contains("result"));
    }

    /// Dotted step ids are parsed whole, with the last dot as the separator.
    #[test]
    fn compute_required_outputs_keeps_dotted_step_ids_whole() {
        let steps = vec![
            WorkflowStepSpec {
                id: "1.1/yt-dlp/video/download".to_string(),
                tool: "yt-dlp".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(crate::config::StepRuntime { max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)) })),
                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            },
            WorkflowStepSpec {
                id: "1.2/yt-dlp/subtitles-en/sidecars".to_string(),
                tool: "yt-dlp".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
                    (
                        "video_input".to_string(),
                        crate::config::InputBinding::String(
                            "${step_output[\"1.1/yt-dlp/video/download\"][\"primary\"]}".to_string(),
                        ),
                    ),
                    (
                        "subtitle_input".to_string(),
                        crate::config::InputBinding::String(
                            "${step_output[\"1.1/yt-dlp/video/download\"][\"yt_dlp_subtitle_artifacts-subtitles-en\"]}"
                                .to_string(),
                        ),
                    ),
                ])),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(crate::config::StepRuntime { max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)) })),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["1.1/yt-dlp/video/download".to_string()]),
            },
        ];

        let required = compute_required_outputs(&steps);

        assert!(required["1.1/yt-dlp/video/download"].contains("primary"));
        assert!(
            required["1.1/yt-dlp/video/download"]
                .contains("yt_dlp_subtitle_artifacts-subtitles-en"),
            "the output name keeps its own hyphens: {:?}",
            required["1.1/yt-dlp/video/download"]
        );
        assert!(!required.contains_key("1"), "the step id must not be split at its first dot");
    }

    /// Two references in one string are recorded separately.
    ///
    /// A greedy step-id group would match once across both references and
    /// record neither `a.x` nor `b.y`.
    #[test]
    fn compute_required_outputs_records_each_reference_in_one_string() {
        let steps = vec![
            WorkflowStepSpec {
                id: "a".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            },
            WorkflowStepSpec {
                id: "b".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            },
            WorkflowStepSpec {
                id: "join".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                    "message".to_string(),
                    crate::config::InputBinding::String(
                        "join:${step_output[\"a\"][\"x\"]}+${step_output[\"b\"][\"y\"]}"
                            .to_string(),
                    ),
                )])),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec![
                    "a".to_string(),
                    "b".to_string(),
                ]),
            },
        ];

        let required = compute_required_outputs(&steps);

        assert!(required["a"].contains("x"), "first reference: {:?}", required["a"]);
        assert!(required["b"].contains("y"), "second reference: {:?}", required["b"]);
        assert_eq!(required["a"].len(), 1);
        assert_eq!(required["b"].len(), 1);
    }

    /// A step with no dependents still requires the names it declares itself.
    ///
    /// The reference scan alone leaves such a step with an empty set, and an
    /// empty set lets any instance under the step's key satisfy the probe —
    /// including one recorded by different work. The step's own declarations
    /// are the names it will bind from its own capture, so they are part of
    /// what a hit must prove.
    #[test]
    fn compute_required_outputs_includes_the_steps_own_declared_names() {
        let steps = vec![WorkflowStepSpec {
            id: "step-1".to_string(),
            tool: "echo".to_string(),
            inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "result".to_string(),
                crate::config::OutputCaptureSpec {
                    name: "result".to_string(),
                    capture: crate::config::CaptureKind::Stdout,
                    ..crate::config::OutputCaptureSpec::default()
                },
            )])),
            runtime: mediapm_utils::value::Resolved::Explicit(Some(crate::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
            })),
            depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
        }];

        let required = compute_required_outputs(&steps);

        assert!(
            required["step-1"].contains("result"),
            "a step's own declared output names belong in its required set",
        );
    }

    /// Verifies `compute_required_outputs` handles steps with no references.
    #[test]
    fn compute_required_outputs_empty_when_no_references() {
        let steps = vec![WorkflowStepSpec {
            id: "step-1".to_string(),
            tool: "echo".to_string(),
            inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(Some(crate::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
            })),
            depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
        }];

        let required = compute_required_outputs(&steps);
        assert!(required.contains_key("step-1"));
        assert!(required["step-1"].is_empty());
    }

    /// Builds a minimal tool-call instance for state-scoping tests.
    ///
    /// The record carries no key of its own, so `instance_key` is the caller's
    /// name for it and is used only where the fixture files the record.
    fn test_instance(_instance_key: Hash) -> ToolCallInstance {
        ToolCallInstance {
            key_version: 8,
            attempted_key_version_nk: 8,
            tool_call_id: "echo@v1".to_string(),
            command_args: Vec::new(),
            env_vars_ck: BTreeMap::new(),
            materialized_inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            impure_nk: false,
            invalidated_at_nk: None,
            executed_at_nk: Timestamp::default(),
            last_referenced_at_nk: Timestamp::default(),
            step_ids_nk: BTreeSet::new(),
        }
    }

    /// A settlement records the run that produced it, so a fresh execution
    /// clears an operator's invalidation marker.
    ///
    /// The key is derived from inputs alone, so a re-execution of unchanged
    /// inputs lands on the same key it was invalidated under. Leaving the marker
    /// on the new record would make that key miss forever: every later run would
    /// re-execute and re-store, and the marker could never be cleared by doing
    /// the work.
    #[test]
    fn a_fresh_settlement_clears_the_invalidation_marker() {
        let key = Hash::from_content(b"instance");
        let mut stored = test_instance(key);
        stored.invalidated_at_nk = Some(Timestamp::from_unix_nanos(5));
        let recorded =
            StepRef { workflow_id: "default".to_string(), step_id: "step-0-echo".into() };
        stored.step_ids_nk = BTreeSet::from([recorded.clone()]);
        let incoming = test_instance(key);

        let settled = with_accumulated_step_ids(Some(&stored), incoming);

        assert_eq!(settled.invalidated_at_nk, None);
        assert_eq!(settled.step_ids_nk, BTreeSet::from([recorded]));
    }

    /// Verifies the ancestor closure is transitive (a join sees its root),
    /// spans every diamond branch, and never contains the step itself —
    /// the closure is what scopes each request's outputs and state.
    #[test]
    fn ancestor_closures_are_transitive_and_exclude_self() {
        let steps = vec![
            WorkflowStepSpec {
                id: "a".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            },
            WorkflowStepSpec {
                id: "b".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["a".to_string()]),
            },
            WorkflowStepSpec {
                id: "c".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec!["a".to_string()]),
            },
            WorkflowStepSpec {
                id: "d".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(vec![
                    "b".to_string(),
                    "c".to_string(),
                ]),
            },
            WorkflowStepSpec {
                id: "x".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            },
        ];

        let closures = compute_ancestor_closures(&steps);
        assert_eq!(closures["a"], BTreeSet::new(), "a root has no ancestors");
        assert_eq!(closures["x"], BTreeSet::new(), "an independent root has no ancestors");
        assert_eq!(closures["b"], BTreeSet::from(["a".to_string()]), "b sees only its parent");
        assert_eq!(closures["c"], BTreeSet::from(["a".to_string()]), "c sees only its parent");
        assert_eq!(
            closures["d"],
            BTreeSet::from(["a".to_string(), "b".to_string(), "c".to_string()]),
            "the join sees the whole diamond including the root"
        );
    }

    /// Verifies `scoped_step_outputs` keeps only ancestor-produced entries,
    /// so a request never sees a sibling branch's outputs.
    #[test]
    fn scoped_step_outputs_filters_to_ancestor_entries() {
        let outputs: StepOutputs = BTreeMap::from([
            (
                "a".to_string(),
                BTreeMap::from([("result".to_string(), Hash::from_content(b"a-output"))]),
            ),
            (
                "c".to_string(),
                BTreeMap::from([("result".to_string(), Hash::from_content(b"c-output"))]),
            ),
        ]);

        let scoped = scoped_step_outputs(&outputs, &BTreeSet::from(["a".to_string()]));
        assert_eq!(
            scoped.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["a"],
            "only the ancestor's entry survives the filter"
        );
        assert_eq!(scoped["a"]["result"], Hash::from_content(b"a-output"));
    }

    /// Verifies `scoped_state_snapshot` starts from the run-entry state and
    /// overlays only ancestor contributions: pre-existing instances stay,
    /// ancestor instances merge in, unrelated instances stay out.
    #[test]
    fn scoped_state_snapshot_overlays_only_ancestor_contributions() {
        let run_entry_key = Hash::from_content(b"run-entry");
        let ancestor_key = Hash::from_content(b"ancestor-a");
        let unrelated_key = Hash::from_content(b"unrelated-c");
        let mut run_entry = ConductorState::new_empty();
        run_entry
            .tool_call_instances
            .insert(DerivedHash::from(run_entry_key), test_instance(run_entry_key));
        let contribution = |key: Hash| StepStateContribution {
            instance: test_instance(key),
            instance_key: DerivedHash::from(key),
        };
        let contributions = BTreeMap::from([
            ("a".to_string(), contribution(ancestor_key)),
            ("c".to_string(), contribution(unrelated_key)),
        ]);

        let scoped = scoped_state_snapshot(
            &run_entry,
            &BTreeSet::from(["a".to_string(), "declared-but-failed".to_string()]),
            &contributions,
        );

        assert!(
            scoped.tool_call_instances.contains_key(&DerivedHash::from(run_entry_key)),
            "cross-run instances from the run-entry state remain visible"
        );
        assert!(
            scoped.tool_call_instances.contains_key(&DerivedHash::from(ancestor_key)),
            "the ancestor's instance merges into the scoped snapshot"
        );
        assert!(
            !scoped.tool_call_instances.contains_key(&DerivedHash::from(unrelated_key)),
            "the unrelated step's instance must not leak into the scoped snapshot"
        );
        assert_eq!(
            scoped.tool_call_instances.len(),
            2,
            "the snapshot holds exactly the run-entry instance plus the ancestor's: {:?}",
            scoped.tool_call_instances.keys().collect::<Vec<_>>(),
        );
        assert!(!scoped.tool_call_instances.contains_key(&DerivedHash::from(unrelated_key)));
    }

    /// Verifies settlement accumulates `step_ids` and takes every other field
    /// from the incoming record.
    ///
    /// The union is what makes provenance independent of settlement order: two
    /// sibling steps that share an instance key each settle from a snapshot
    /// predating the other, so an overwrite would keep only the later one's id.
    /// A missing stored record is the first settlement of a key, and the
    /// incoming record must pass through untouched.
    #[test]
    fn with_accumulated_step_ids_unions_provenance_and_prefers_incoming_fields() {
        let key = Hash::from_content(b"shared-instance");
        let step_a = StepRef { workflow_id: "default".to_string(), step_id: "step-a".into() };
        let step_b = StepRef { workflow_id: "default".to_string(), step_id: "step-b".into() };
        let mut stored = test_instance(key);
        stored.step_ids_nk = BTreeSet::from([step_a.clone()]);
        stored.tool_call_id = "stale@v1".to_string();
        stored.impure_nk = false;
        let mut incoming = test_instance(key);
        incoming.step_ids_nk = BTreeSet::from([step_b.clone()]);
        incoming.tool_call_id = "fresh@v2".to_string();
        incoming.impure_nk = true;

        let merged = with_accumulated_step_ids(Some(&stored), incoming);

        assert_eq!(
            merged.step_ids_nk,
            BTreeSet::from([step_a, step_b]),
            "a stored id survives alongside the incoming one"
        );
        assert_eq!(
            merged.tool_call_id, "fresh@v2",
            "fields other than step_ids come from the incoming record"
        );
        assert!(merged.impure_nk, "a re-execution's classification is the incoming one");

        let first = test_instance(key);
        assert_eq!(
            with_accumulated_step_ids(None, first.clone()),
            first,
            "no stored record leaves the incoming record unchanged"
        );
    }

    /// Pre-dispatch validation resolves tools by exact catalogue key only.
    #[test]
    fn resolve_step_tool_spec_rejects_bare_logical_id() {
        let tools = BTreeMap::from([(
            "mediapm.tools.echo@somehash".to_string(),
            UnifiedToolSpec {
                name: "mediapm.tools.echo@somehash".to_string(),
                version: None,
                is_impure: false,
                max_concurrent_calls: None,
                max_retries: 0,
                inputs: BTreeMap::new(),
                default_inputs: BTreeMap::new(),
                command_parts: Vec::new(),
                success_codes: Vec::new(),
                execution_env_vars: BTreeMap::new(),
                literal_env_vars: BTreeMap::new(),
                outputs: BTreeMap::new(),
                tool_content_map: BTreeMap::new(),
                payload_staging: crate::config::PayloadStaging::Copy,
                builtin_id: Some("echo@v1".to_string()),
            },
        )]);
        let step = WorkflowStepSpec {
            id: "step-1".to_string(),
            tool: "echo".to_string(), // bare logical id
            inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(None),
            depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
        };
        let err =
            resolve_step_tool_spec(&tools, &step).expect_err("bare logical id must not resolve");
        assert!(err.to_string().contains("unknown tool"));
        assert!(err.to_string().contains("echo"));

        let exact = WorkflowStepSpec { tool: "mediapm.tools.echo@somehash".to_string(), ..step };
        let spec = resolve_step_tool_spec(&tools, &exact).expect("exact key must resolve");
        assert_eq!(spec.name, "mediapm.tools.echo@somehash");
    }

    /// Retry policy must fail loudly for an unknown tool instead of degrading
    /// to the default retry count.
    #[test]
    fn effective_max_retries_fails_loudly_for_unknown_tool() {
        let tools = BTreeMap::from([(
            "mediapm.tools.echo@somehash".to_string(),
            UnifiedToolSpec {
                name: "mediapm.tools.echo@somehash".to_string(),
                version: None,
                is_impure: false,
                max_concurrent_calls: None,
                max_retries: 7,
                inputs: BTreeMap::new(),
                default_inputs: BTreeMap::new(),
                command_parts: Vec::new(),
                success_codes: Vec::new(),
                execution_env_vars: BTreeMap::new(),
                literal_env_vars: BTreeMap::new(),
                outputs: BTreeMap::new(),
                tool_content_map: BTreeMap::new(),
                payload_staging: crate::config::PayloadStaging::Copy,
                builtin_id: Some("echo@v1".to_string()),
            },
        )]);
        let step = WorkflowStepSpec {
            id: "step-1".to_string(),
            tool: "echo".to_string(), // bare logical id
            inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(None),
            depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
        };
        let err = effective_max_retries_for_step(&step, &tools)
            .expect_err("unknown tool must not degrade to the default retry count");
        assert!(err.to_string().contains("unknown tool"));

        // Step override wins without tool lookup.
        let overridden = WorkflowStepSpec {
            runtime: mediapm_utils::value::Resolved::Explicit(Some(crate::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(2)),
            })),
            ..step.clone()
        };
        assert_eq!(effective_max_retries_for_step(&overridden, &tools).unwrap(), 2);

        // Exact key resolves to the tool's configured limit.
        let exact = WorkflowStepSpec { tool: "mediapm.tools.echo@somehash".to_string(), ..step };
        assert_eq!(effective_max_retries_for_step(&exact, &tools).unwrap(), 7);
    }

    /// Concurrency cap must fail loudly for an unknown tool instead of
    /// degrading to unlimited concurrency.
    #[test]
    fn tool_concurrency_cap_fails_loudly_for_unknown_tool() {
        let tools = BTreeMap::from([(
            "mediapm.tools.echo@somehash".to_string(),
            UnifiedToolSpec {
                name: "mediapm.tools.echo@somehash".to_string(),
                version: None,
                is_impure: false,
                max_concurrent_calls: Some(2),
                max_retries: 0,
                inputs: BTreeMap::new(),
                default_inputs: BTreeMap::new(),
                command_parts: Vec::new(),
                success_codes: Vec::new(),
                execution_env_vars: BTreeMap::new(),
                literal_env_vars: BTreeMap::new(),
                outputs: BTreeMap::new(),
                tool_content_map: BTreeMap::new(),
                payload_staging: crate::config::PayloadStaging::Copy,
                builtin_id: Some("echo@v1".to_string()),
            },
        )]);
        let err = tool_at_concurrency_cap(&tools, "echo", 0)
            .expect_err("unknown tool must not degrade to unlimited concurrency");
        assert!(err.to_string().contains("not found in unified config"));

        assert!(!tool_at_concurrency_cap(&tools, "mediapm.tools.echo@somehash", 1).unwrap());
        assert!(tool_at_concurrency_cap(&tools, "mediapm.tools.echo@somehash", 2).unwrap());
    }

    /// The wrapper reserves the suffix without its tool, as the inner label does.
    ///
    /// The layout hands the prefix whatever the reservation leaves, so a
    /// wrapper that fell back to the trait default would reserve the tool's
    /// columns too and the prefix-first layout would never bind on the worker
    /// screen. Every active and terminal row is wrapped: only the initial idle
    /// row is installed without this wrapper.
    #[cfg(feature = "progress")]
    #[test]
    fn worker_elapsed_label_reserves_the_suffix_without_its_tool() {
        use mediapm_utils::progress::recording::RecordingTrackedHandle;

        let bar: Arc<dyn ProgressBarApi> = Arc::new(RecordingTrackedHandle::new(0));
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: "mediapm.tools.yt-dlp@blake3:9a3bc8a61be9".into(),
            activity: String::new(),
            completed: "3".into(),
            total: "5".into(),
        };
        let wrapper = WorkerElapsedLabel::new(&bar, label, Duration::from_secs(125), false);
        let suffix = SuffixComponents { elapsed: "59s".into(), ..Default::default() };

        // The wrapper rewrites elapsed to its accumulated total: `3/5 2m5s`.
        let reserved = wrapper.suffix_reserved_width(65, &suffix);
        assert_eq!(reserved, 8, "only the tally and the rewritten timing are reserved");
        let drawn = wrapper.truncate_suffix(65, &suffix);
        assert!(
            reserved < drawn.chars().count(),
            "the tool must not be reserved: reserved {reserved} of drawn {drawn:?}"
        );
    }

    /// The tool yields before the status text even though it renders first.
    ///
    /// The tool is the least important suffix field, so a narrow row keeps the
    /// failed/retry text whole and clips the identity instead. The wrapper is
    /// the label production rows actually install, so the priority is pinned
    /// through it rather than only through the golden replica in
    /// `mediapm-utils`.
    #[cfg(feature = "progress")]
    #[test]
    fn worker_elapsed_label_yields_the_tool_before_the_status_text() {
        use mediapm_utils::progress::recording::RecordingTrackedHandle;

        let bar: Arc<dyn ProgressBarApi> = Arc::new(RecordingTrackedHandle::new(0));
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: "abcdefghij".into(),
            activity: String::new(),
            completed: "3".into(),
            total: "5".into(),
        };
        let wrapper = WorkerElapsedLabel::new(&bar, label, Duration::from_secs(125), false);
        let suffix = SuffixComponents { custom: "retry 1".into(), ..Default::default() };

        // `3/5 2m5s` is 8 columns; the 10-column tool and the 7-column status
        // text contend for the rest. At 21 the tool has given back six columns
        // and the status text is whole: yielding tail-first would have cut the
        // status text to one column and kept the whole tool.
        assert_eq!(wrapper.truncate_suffix(21, &suffix), "3/5 2m5s abcd retry 1");
        // At 13 the tool is gone and the status text is what shortens.
        assert_eq!(wrapper.truncate_suffix(13, &suffix), "3/5 2m5s ry 1");
        // The layout reserves the status text and not the tool at either width.
        assert_eq!(wrapper.suffix_reserved_width(21, &suffix), 16);
    }
}

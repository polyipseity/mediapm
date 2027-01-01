//! Workflow screen progress tests, validates the bars the conductor
//! coordinator emits via `RecordingProgressTracker`.
//!
//! Assertions use exact `assert_eq!` on recorded `ProgressOp` sequences, plus
//! explicit count checks and containment assertions where the sequence alone
//! cannot express the invariant.
//! Tests are gated on `#[cfg(feature = "progress")]` for parity with the
//! feature-gated production code path.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use crate::{TestConductor, doc_with_workflows, echo_tool, write_conductor_config};
use mediapm_conductor::api::RunWorkflowOptions;
use mediapm_conductor::orchestration::progress_labels::WorkerBarLabel;
use mediapm_conductor::{ToolKindSpec, ToolRuntime, WorkflowSpec, WorkflowStepSpec};
use mediapm_utils::progress::recording::{
    BarId, ProgressOp, RecordedProgressOp, RecordingProgressTracker,
};
use mediapm_utils::progress::{
    BarLabelTruncation, PrefixComponents, ProgressBarApi, ProgressScreenApi, SuffixComponents,
    TrackSnapshot,
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Pins the worker pool size so progress-bar assertions are deterministic.
///
/// # Safety
///
/// Sets a process-wide env var; only safe when all concurrent tests agree on
/// the same value.
fn fix_worker_pool_size() {
    // SAFETY: all tests in this module expect pool_size = 2.
    unsafe {
        std::env::set_var("MEDIAPM_CONDUCTOR_WORKER_POOL_SIZE", "2");
    }
}

/// Creates a step with the given id (overrides `echo_step`'s fixed `"s1"`).
fn step(id: &str, tool: &str, text: &str) -> WorkflowStepSpec {
    WorkflowStepSpec {
        id: id.into(),
        tool: tool.into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
            "text".into(),
            text.into(),
        )])),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(Some(
            mediapm_conductor::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
            },
        )),
        depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
    }
}

/// Creates a step with a dependency on another step.
fn step_depends(id: &str, tool: &str, text: &str, depends_on: &[&str]) -> WorkflowStepSpec {
    WorkflowStepSpec {
        id: id.into(),
        tool: tool.into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
            "text".into(),
            text.into(),
        )])),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(Some(
            mediapm_conductor::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
            },
        )),
        depends_on: mediapm_utils::value::Resolved::Explicit(
            depends_on.iter().map(ToString::to_string).collect(),
        ),
    }
}

/// Creates a flaky@v1 `WorkflowStepSpec` (test-only builtin that fails its
/// first `failures` invocations then succeeds). `max_retries` controls how
/// many times the coordinator may re-dispatch the step after a failure.
#[cfg(any(test, feature = "progress"))]
fn flaky_step(
    id: &str,
    tool: &str,
    failures: usize,
    max_retries: usize,
    key: &str,
) -> WorkflowStepSpec {
    WorkflowStepSpec {
        id: id.into(),
        tool: tool.into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
            ("failures".into(), mediapm_conductor::InputBinding::from(failures.to_string())),
            ("key".into(), mediapm_conductor::InputBinding::from(key.to_string())),
        ])),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(Some(
            mediapm_conductor::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(max_retries)),
            },
        )),
        depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
    }
}

/// Creates a `ToolSpec` whose command cannot be executed — the worker fails
/// the step during dispatch rather than at document load.
///
/// The failure is deliberately a spawn failure, not an unresolvable builtin id:
/// a `builtin` spec must name an id the build registers, so a document carrying
/// an invented id is rejected when it loads and never reaches a worker.
fn broken_tool(name: &str) -> mediapm_conductor::ToolSpec {
    mediapm_conductor::ToolSpec {
        version: mediapm_utils::value::Resolved::Explicit(None),
        kind: ToolKindSpec::Executable {
            command: vec!["mediapm-tool-that-does-not-exist".to_string()],
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: name.into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime::default()),
    }
}

/// Build the worker label a truncation op renders.
///
/// Mirrors `worker_slot_label` in the coordinator: the tally renders only
/// when `total` is above zero, so a slot nothing has been assigned to yet
/// renders timing alone.
fn worker_label(
    status_marker: &str,
    workflow_id: &str,
    step_id: &str,
    tool: &str,
    activity: &str,
    completed: usize,
    total: usize,
) -> WorkerBarLabel {
    WorkerBarLabel {
        status_marker: status_marker.into(),
        workflow_id: workflow_id.into(),
        step_id: step_id.into(),
        tool: tool.into(),
        activity: activity.into(),
        completed: if total == 0 { String::new() } else { completed.to_string() },
        total: if total == 0 { String::new() } else { total.to_string() },
    }
}

/// Builds the `SetTruncation` op a worker-slot bar records.
///
/// The suffix is measured through the label's own `truncate_suffix`, so the
/// assertion follows the same rendering path the coordinator's label uses.
fn label_pc(label: &WorkerBarLabel, elapsed: &str) -> ProgressOp {
    let suffix = SuffixComponents { elapsed: elapsed.into(), ..Default::default() };
    ProgressOp::SetTruncation {
        prefix: label.truncate_prefix(usize::MAX),
        suffix: label.truncate_suffix(usize::MAX, &suffix),
    }
}

/// Worker truncation op with no elapsed field (the initial idle slot).
fn slot_pc(
    status_marker: &str,
    workflow_id: &str,
    step_id: &str,
    tool: &str,
    activity: &str,
    completed: usize,
    total: usize,
) -> ProgressOp {
    label_pc(
        &worker_label(status_marker, workflow_id, step_id, tool, activity, completed, total),
        "",
    )
}

/// Idle worker-slot label for a slot that has not been assigned any work yet
/// (the pre-creation op): no tally, so the suffix stays empty.
fn idle_pc() -> ProgressOp {
    slot_pc("", "", "", "", "idle", 0, 0)
}

/// Idle worker-slot label after `completed` terminal outcomes on `total`
/// assignments.
fn idle_pc_count(completed: usize, total: usize) -> ProgressOp {
    label_pc(&worker_label("", "", "", "", "idle", completed, total), "0s")
}

/// Dispatch label for a step assigned to a worker slot, carrying the slot's
/// tally: `completed` terminal outcomes over `total` assignments. The
/// just-dispatched step is in flight, so it counts toward `total` only.
fn dispatch_pc(
    workflow_id: &str,
    step_id: &str,
    tool: &str,
    completed: usize,
    total: usize,
) -> ProgressOp {
    label_pc(&worker_label("", workflow_id, step_id, tool, "active", completed, total), "0s")
}

/// Pending-retry worker-slot label: a failed attempt waiting for retry shows
/// a red `[F]` marker until dispatch. The attempt is not a successful completion.
fn pending_retry_pc(completed: usize, total: usize) -> ProgressOp {
    label_pc(&worker_label("F", "", "", "", "idle", completed, total), "0s")
}

/// Terminal-failure worker-slot label. The numerator counts successful
/// completions only.
fn final_failure_pc(completed: usize, total: usize) -> ProgressOp {
    label_pc(&worker_label("F", "", "", "", "idle", completed, total), "0s")
}

/// Counts dispatch operations (truncation prefixes whose activity marker
/// contains `[active]`).
fn count_dispatches(ops: &[ProgressOp]) -> usize {
    ops.iter()
        .filter(|op| matches!(op, ProgressOp::SetTruncation { prefix, .. } if prefix.contains("[active]")))
        .count()
}

/// Counts `W` markers among the ops of a single row.
///
/// A slot carries one per non-final attempt. The overall row records no
/// label ops at all — its prefix is the static seed — so a marker count on
/// [`ops_on_overall`] is zero by construction; take the slice from
/// [`ops_on_worker_slots`] to count a slot's markers.
fn count_markers_w(ops: &[ProgressOp]) -> usize {
    ops.iter()
        .filter(|op| matches!(op, ProgressOp::SetTruncation { prefix, .. } if prefix.contains('W')))
        .count()
}

/// Counts final-failure markers (`"F"`).
///
/// As with [`count_markers_w`], the count on the overall row is zero: its
/// `[F]` renders from the built-in status marker, not from a label op.
fn count_markers_f(ops: &[ProgressOp]) -> usize {
    ops.iter()
        .filter(|op| matches!(op, ProgressOp::SetTruncation { prefix, .. } if prefix.contains('F')))
        .count()
}

/// Identity of the pinned overall row.
///
/// The screen opens with `RecordingProgressTracker::with_overall("workflow", 1)` —
/// a harness seed chosen for this test double, not the production
/// `running workflows` literal — so the overall row is the one bar whose
/// `AddBar` op names `workflow`.
/// Reading that op instead of hardcoding an index is what keeps the per-row
/// helpers pointing at the same row after a bar is added ahead of it.
fn overall_bar(recorded: &[RecordedProgressOp]) -> BarId {
    recorded
        .iter()
        .find(|entry| matches!(&entry.op, ProgressOp::AddBar { label, .. } if label == "workflow"))
        .map(|entry| entry.bar)
        .expect("tracker opens every screen with an overall row")
}

/// Ops recorded on the pinned overall row.
fn ops_on_overall(recorded: &[RecordedProgressOp]) -> Vec<ProgressOp> {
    let bar = overall_bar(recorded);
    recorded.iter().filter(|entry| entry.bar == bar).map(|entry| entry.op.clone()).collect()
}

/// Ops recorded on the worker slots, with the pinned overall row left out.
///
/// A slot carries a `[W]` per non-final attempt and the overall row carries the
/// single terminal `[W]` the finish arm installs, so a count taken over both
/// rows cannot say which one produced it. Splitting them here is what lets a
/// test assert the slot's retry count on its own.
fn ops_on_worker_slots(recorded: &[RecordedProgressOp]) -> Vec<ProgressOp> {
    let overall = overall_bar(recorded);
    recorded.iter().filter(|entry| entry.bar != overall).map(|entry| entry.op.clone()).collect()
}

/// Counts `Advance` operations in the given ops slice.
fn count_advances(ops: &[ProgressOp]) -> usize {
    ops.iter().filter(|op| matches!(op, ProgressOp::Advance { .. })).count()
}

/// The last status-list suffix the overall bar recorded.
fn overall_status_suffix(tracker: &RecordingProgressTracker) -> Option<String> {
    ops_on_overall(&tracker.recorded()).into_iter().rev().find_map(|op| match op {
        ProgressOp::SetSuffixComponents { components } => Some(components.custom),
        _ => None,
    })
}

/// A `SetSuffixComponents` op carrying one worker status list.
fn worker_status_op(custom: &str) -> ProgressOp {
    ProgressOp::SetSuffixComponents {
        components: SuffixComponents { custom: custom.into(), ..Default::default() },
    }
}

/// Every status-list suffix recorded on a worker slot, in op order.
fn worker_status_suffixes(tracker: &RecordingProgressTracker) -> Vec<String> {
    ops_on_worker_slots(&tracker.recorded())
        .into_iter()
        .filter_map(|op| match op {
            ProgressOp::SetSuffixComponents { components } => Some(components.custom),
            _ => None,
        })
        .collect()
}

/// Runs `workflow_name` with a recording progress group and custom options.
async fn run_with_progress_opts(
    tc: &TestConductor,
    workflow_name: &str,
    extra: RunWorkflowOptions,
) -> (RecordingProgressTracker, mediapm_conductor::RunSummary) {
    let (tracker, overall) = RecordingProgressTracker::with_overall("workflow", 1);
    let summary = tc
        .conductor()
        .run_workflow(
            workflow_name,
            RunWorkflowOptions {
                progress_group: Some(Arc::new(tracker.clone())),
                overall_bar: Some(Arc::new(overall)),
                ..extra
            },
        )
        .await
        .expect("workflow");
    (tracker, summary)
}

/// A recorded bar whose snapshot reports one fixed attempt duration.
///
/// The recording harness runs each attempt far faster than a whole display
/// second. Scripted time is the only way to pin the boundary where two
/// short attempts cross one second without pinning the machine's speed.
struct FixedElapsedBar {
    /// Recording handle that still receives every progress operation.
    inner: Arc<dyn ProgressBarApi>,
    /// Duration reported by `snapshot`, standing in for one attempt's work.
    attempt_elapsed: Duration,
}

impl ProgressBarApi for FixedElapsedBar {
    fn advance(&self, delta: u64) {
        self.inner.advance(delta);
    }
    fn begin_finalizing(&self) {
        self.inner.begin_finalizing();
    }
    fn finish_success(&self) {
        self.inner.finish_success();
    }
    fn finish_error(&self) {
        self.inner.finish_error();
    }
    fn finish_warning(&self) {
        self.inner.finish_warning();
    }
    fn snapshot(&self) -> TrackSnapshot {
        let mut snap = self.inner.snapshot();
        snap.elapsed = self.attempt_elapsed;
        snap
    }
    fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }
    fn set_position(&self, pos: u64) {
        self.inner.set_position(pos);
    }
    fn set_total(&self, total: u64) {
        self.inner.set_total(total);
    }
    fn set_prefix_components(&self, components: PrefixComponents) {
        self.inner.set_prefix_components(components);
    }
    fn set_suffix_components(&self, components: SuffixComponents) {
        self.inner.set_suffix_components(components);
    }
    fn set_truncation(&self, truncation: Arc<dyn BarLabelTruncation>) {
        self.inner.set_truncation(truncation);
    }
    fn restart(&self) {
        self.inner.restart();
    }
    fn set_style(&self, style: mediapm_utils::progress::BarStyle) {
        self.inner.set_style(style);
    }
    fn set_animating(&self, animating: bool) {
        self.inner.set_animating(animating);
    }
    fn set_suppress_rate_eta(&self, suppress: bool) {
        self.inner.set_suppress_rate_eta(suppress);
    }
}

/// Recording group that hands out [`FixedElapsedBar`] handles.
struct FixedElapsedGroup {
    /// Tracker that owns the shared operation log.
    tracker: RecordingProgressTracker,
    /// Duration every bar reports as its current attempt's elapsed.
    attempt_elapsed: Duration,
}

impl ProgressScreenApi for FixedElapsedGroup {
    fn add_bar(&self, total: u64, label: &str) -> Arc<dyn ProgressBarApi> {
        let inner = Arc::new(self.tracker.add_bar(total, label));
        Arc::new(FixedElapsedBar { inner, attempt_elapsed: self.attempt_elapsed })
    }
    fn add_bar_with_prefix(
        &self,
        total: u64,
        prefix: &PrefixComponents,
    ) -> Arc<dyn ProgressBarApi> {
        let inner = Arc::new(self.tracker.add_bar_with_prefix(total, prefix));
        Arc::new(FixedElapsedBar { inner, attempt_elapsed: self.attempt_elapsed })
    }
    fn join(&self) {
        self.tracker.join();
    }
}

/// Elapsed token of every truncation recorded on one bar, in op order.
///
/// The worker label renders `count/total elapsed`, so the elapsed is the
/// first duration-shaped token in the suffix. An empty token is an idle bar
/// installed before any elapsed is displayed.
fn elapsed_tokens_on_bar(recorded: &[RecordedProgressOp], bar: BarId) -> Vec<String> {
    recorded
        .iter()
        .filter(|entry| entry.bar == bar)
        .filter_map(|entry| match &entry.op {
            ProgressOp::SetTruncation { suffix, .. } => Some(
                suffix
                    .split_whitespace()
                    .find(|token| {
                        token.ends_with('s')
                            && token.chars().next().is_some_and(|ch| ch.is_ascii_digit())
                    })
                    .unwrap_or_default()
                    .to_string(),
            ),
            _ => None,
        })
        .collect()
}

/// Runs `workflow_name` with a recording progress group and returns the
/// tracker plus the run summary.
async fn run_with_progress(
    tc: &TestConductor,
    workflow_name: &str,
) -> (RecordingProgressTracker, mediapm_conductor::RunSummary) {
    let (tracker, overall) = RecordingProgressTracker::with_overall("workflow", 1);
    let summary = tc
        .conductor()
        .run_workflow(
            workflow_name,
            RunWorkflowOptions {
                progress_group: Some(Arc::new(tracker.clone())),
                overall_bar: Some(Arc::new(overall)),
                ..Default::default()
            },
        )
        .await
        .expect("workflow");
    (tracker, summary)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// The pinned overall row carries no label at all: it shows the static seed
/// and the run's progress, so the only ops it records are its creation, one
/// `set_total` per workflow, its advances, and its terminal finish.
#[tokio::test]
async fn overall_row_installs_no_label_and_sets_total_once() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![crate::echo_workflow("default", "echo@v1", "hello")],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);

    let overall = ops_on_overall(&tracker.recorded());
    let truncations =
        overall.iter().filter(|op| matches!(op, ProgressOp::SetTruncation { .. })).count();
    assert_eq!(truncations, 0, "the overall row never installs a label: {overall:?}");
    let totals = overall.iter().filter(|op| matches!(op, ProgressOp::SetTotal { .. })).count();
    assert_eq!(totals, 1, "the overall row's total is set exactly once per workflow: {overall:?}");
    tc.shutdown().await;
}

/// Worker-slot bars suppress their auto rate and eta; the overall row keeps
/// its timing.
///
/// A worker slot counts steps, so a rate and eta derived from that count say
/// nothing — the coordinator drops both on every slot it pre-creates. The
/// overall row counts the run's steps against a byte-free total too, but it
/// is the row a user reads the run's pace from, so its timing stays.
#[tokio::test]
async fn worker_slots_suppress_rate_and_eta_but_the_overall_row_keeps_them() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![crate::echo_workflow("default", "echo@v1", "hello")],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    let recorded = tracker.recorded();

    let worker_ops = ops_on_worker_slots(&recorded);
    let suppressions: Vec<&ProgressOp> = worker_ops
        .iter()
        .filter(|op| matches!(op, ProgressOp::SetSuppressRateEta { .. }))
        .collect();
    // Pool size is pinned to 2, and each pre-created slot sets the flag once.
    assert_eq!(
        suppressions,
        vec![
            &ProgressOp::SetSuppressRateEta { suppress: true },
            &ProgressOp::SetSuppressRateEta { suppress: true },
        ],
        "each pre-created worker slot suppresses rate and eta exactly once: {worker_ops:?}"
    );

    let overall = ops_on_overall(&recorded);
    let overall_suppressions =
        overall.iter().filter(|op| matches!(op, ProgressOp::SetSuppressRateEta { .. })).count();
    assert_eq!(overall_suppressions, 0, "the overall row keeps its rate and eta: {overall:?}");
    tc.shutdown().await;
}

/// Single-step echo workflow emits the expected progress sequence:
/// overall bar (total set by coordinator) → per-worker idle bars → step bar
/// via worker-0 slot → advance → finish → overall advance → finish.
#[tokio::test]
async fn single_step_success_progress_ops() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![crate::echo_workflow("default", "echo@v1", "hello")],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 1);
    assert_eq!(summary.failed_steps, 0);

    assert_eq!(
        tracker.ops(),
        vec![
            // Overall bar created by with_overall(), total set to real step count.
            ProgressOp::AddBar { total: 1, label: "workflow".into() },
            ProgressOp::SetTotal { total: 1 },
            // The run declares the overall bar live (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // Per-worker idle bars (2 workers), created finished.
            ProgressOp::AddBar { total: 0, label: "idle".into() },
            ProgressOp::SetSuppressRateEta { suppress: true },
            idle_pc(),
            ProgressOp::FinishSuccess,
            ProgressOp::AddBar { total: 0, label: "idle".into() },
            ProgressOp::SetSuppressRateEta { suppress: true },
            idle_pc(),
            ProgressOp::FinishSuccess,
            // Dispatch s1 to worker-0 (re-activate idle bar); 0 terminal
            // outcomes over 1 assignment (the step is in flight).
            ProgressOp::Restart,
            dispatch_pc("default", "s1", "echo@v1", 0, 1),
            ProgressOp::SetTotal { total: 1 },
            // The dispatch declares in-flight work (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // Step completes — worker-0 reaches 1 terminal outcome on 1
            // assignment, advance, finish success.
            idle_pc_count(1, 1),
            worker_status_op(""),
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::Advance { delta: 1 },
            ProgressOp::FinishSuccess,
            ProgressOp::SetPosition { pos: 1 },
            // No status word is displayed: nothing was cached or failed and
            // no retry is waiting in the queue.
            ProgressOp::SetSuffixComponents {
                components: SuffixComponents { custom: String::new(), ..Default::default() },
            },
            // The coordinator only finalizes: the facade finishes after save.
            ProgressOp::BeginFinalizing,
            ProgressOp::FinishSuccess,
        ],
    );
    tc.shutdown().await;
}

/// Two independent steps at the same level — each worker's idle bar is
/// consumed by its assigned step, then both complete.
#[tokio::test]
async fn two_step_same_level_success_progress_ops() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![
                step("s1", "echo@v1", "a"),
                step("s2", "echo@v1", "b"),
            ]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 2);
    assert_eq!(summary.executed_steps, 2);
    assert_eq!(summary.failed_steps, 0);

    assert_eq!(
        tracker.ops(),
        vec![
            // Overall bar created by with_overall(), total set by coordinator.
            ProgressOp::AddBar { total: 1, label: "workflow".into() },
            ProgressOp::SetTotal { total: 2 },
            // The run declares the overall bar live (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // Per-worker idle bars (2 workers), created finished.
            ProgressOp::AddBar { total: 0, label: "idle".into() },
            ProgressOp::SetSuppressRateEta { suppress: true },
            idle_pc(),
            ProgressOp::FinishSuccess,
            ProgressOp::AddBar { total: 0, label: "idle".into() },
            ProgressOp::SetSuppressRateEta { suppress: true },
            idle_pc(),
            ProgressOp::FinishSuccess,
            // Dispatch s1 to worker-0 (re-activate idle bar): 0 terminal
            // outcomes over 1 assignment.
            ProgressOp::Restart,
            dispatch_pc("default", "s1", "echo@v1", 0, 1),
            ProgressOp::SetTotal { total: 1 },
            // The dispatch declares in-flight work (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // Dispatch s2 to worker-1 (re-activate idle bar): 0/1.
            ProgressOp::Restart,
            dispatch_pc("default", "s2", "echo@v1", 0, 1),
            ProgressOp::SetTotal { total: 1 },
            // The dispatch declares in-flight work (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // Step 1 completes.
            idle_pc_count(1, 1),
            worker_status_op(""),
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::Advance { delta: 1 },
            ProgressOp::FinishSuccess,
            ProgressOp::SetPosition { pos: 1 },
            // Step 2 completes.
            idle_pc_count(1, 1),
            worker_status_op(""),
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::Advance { delta: 1 },
            ProgressOp::FinishSuccess,
            ProgressOp::SetPosition { pos: 2 },
            // No status word is displayed: executed steps and settled work
            // have no place on the overall row.
            ProgressOp::SetSuffixComponents {
                components: SuffixComponents { custom: String::new(), ..Default::default() },
            },
            // The coordinator only finalizes: the facade finishes after save.
            ProgressOp::BeginFinalizing,
            ProgressOp::FinishSuccess,
        ],
    );
    tc.shutdown().await;
}

/// A workflow with three independent steps — verifies the ready-queue
/// scheduler's `count`/`total` progression and that all steps settle before
/// the overall bar. With `pool_size=2`, the third step cannot dispatch until
/// a worker frees; it takes worker-0's slot the moment s1 settles, so its
/// dispatch/terminal counts advance to 2.
///
/// Recorded flaky under load on 2026-11-02. It was not reproduced: 557
/// single-test runs under six concurrent full-suite runs, across three
/// attempts, produced no failure, so there is no failing line to quote. The
/// suspicion is that the assertion below pins a whole op sequence, the
/// per-worker dispatch ops included, while the free-worker pool hands a
/// same-level step to whichever worker settles first — so a run where s2
/// settles first can order the third step's ops differently. Reopen only with
/// evidence: capture the first op line that differs from the expected
/// sequence, and prefer asserting the tally over the screen.
///
/// CI run 46328924058 supplied that evidence: Ubuntu produced the other legal
/// order, and the exact-sequence assertion failed on it. The replacement counts
/// what each slot did, so the tally holds whichever same-level step settles
/// first.
#[tokio::test]
async fn three_step_same_level_progress_ops() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![
                step("s1", "echo@v1", "a"),
                step("s2", "echo@v1", "b"),
                step("s3", "echo@v1", "c"),
            ]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 3);
    assert_eq!(summary.executed_steps, 3);
    assert_eq!(summary.failed_steps, 0);

    // Order-independent by construction. A same-level step is handed to
    // whichever worker settles first, so s2 and s3 may settle in either
    // order and each settlement is preceded by that slot's own truncation op.
    // Pinning the whole sequence asserted one interleaving; CI run
    // 46328924058 produced the other one.
    let recorded = tracker.recorded();
    let slots = ops_on_worker_slots(&recorded);

    assert_eq!(
        count_dispatches(&slots),
        3,
        "each of the three steps is dispatched exactly once: {slots:?}"
    );
    assert_eq!(
        slots.iter().filter(|op| matches!(op, ProgressOp::FinishSuccess)).count(),
        5,
        "two idle bars finish at creation and three settlements finish: {slots:?}"
    );
    assert_eq!(
        slots.iter().filter(|op| matches!(op, ProgressOp::Restart)).count(),
        3,
        "each dispatch restarts its slot: {slots:?}"
    );
    assert_eq!(count_advances(&slots), 3, "each settlement advances its slot once: {slots:?}");

    // The tally per slot, not the order: worker-0 takes s1 then s3 (2 terminal
    // outcomes over 2 assignments), worker-1 takes s2 (1 over 1). Both slots
    // therefore report an idle suffix of `<n>/<n>` for their own n.
    let idle_suffixes: Vec<&str> = slots
        .iter()
        .filter_map(|op| match op {
            ProgressOp::SetTruncation { prefix, suffix } if prefix == "[idle]" => {
                Some(suffix.as_str())
            }
            _ => None,
        })
        .collect();
    assert!(
        idle_suffixes.contains(&"1/1 0s") && idle_suffixes.contains(&"2/2 0s"),
        "the freed worker reports 2/2 and the other slot 1/1, in either order: {idle_suffixes:?}"
    );

    // The overall row is unaffected by which slot wins.
    let overall = ops_on_overall(&recorded);
    assert_eq!(overall.first(), Some(&ProgressOp::AddBar { total: 1, label: "workflow".into() }));
    assert!(overall.contains(&ProgressOp::SetTotal { total: 3 }));
    assert_eq!(overall.last(), Some(&ProgressOp::FinishSuccess));

    tc.shutdown().await;
}

/// Regression: a slot that is not running a step stops at its activity
/// marker. `WorkerBarLabel` renders `tool` in the suffix, so the `tool`
/// placeholder the non-active states used to carry drew `idle` next to the
/// `[idle]` that `activity` had already said. The active state keeps its
/// tool name in the suffix, so `default s1 [active]` plus `broken` has to
/// survive the change.
#[tokio::test]
async fn regression_idle_slot_prefix_stops_at_the_activity_marker() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            // Two retries, so the slot passes through PendingRetry before it
            // fails for good and all three non-active states are recorded.
            steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    mediapm_conductor::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(2)),
                    },
                )),
                ..step("s1", "broken", "")
            }]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.failed_steps, 1);

    let mut idle = BTreeSet::new();
    let mut active = Vec::new();
    let mut active_suffixes = Vec::new();
    for op in tracker.ops() {
        let ProgressOp::SetTruncation { prefix, suffix } = op else { continue };
        if prefix.contains("[active]") {
            active.push(prefix);
            active_suffixes.push(suffix);
        } else {
            idle.insert(prefix);
        }
    }
    assert_eq!(
        idle,
        BTreeSet::from(["[idle]".to_string(), "\x1b[31m[F]\x1b[0m [idle]".to_string(),]),
        "a slot with no step running names no tool; retry pending uses red [F]"
    );
    assert_eq!(
        active,
        vec!["default s1 [active]".to_string(); 3],
        "a slot running a step names workflow and step in the prefix"
    );
    assert!(
        active_suffixes.iter().all(|suffix| suffix.contains("broken")),
        "a slot running a step still names its tool, in the suffix: {active_suffixes:?}"
    );
    tc.shutdown().await;
}

/// When `progress_group` is `None`, no progress ops are recorded and the
/// workflow still succeeds.
#[tokio::test]
async fn no_progress_group_succeeds_silently() {
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![crate::echo_workflow("default", "echo@v1", "hello")],
    ));

    let tracker = RecordingProgressTracker::new();
    let summary = tc
        .conductor()
        .run_workflow("default", RunWorkflowOptions { progress_group: None, ..Default::default() })
        .await
        .expect("workflow");
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 1);
    assert_eq!(summary.failed_steps, 0);
    assert!(tracker.ops().is_empty(), "no progress ops when progress_group is None");
    tc.shutdown().await;
}

/// Two steps with a dependency — step2 depends on step1 (two levels).
/// The coordinator awaits level 0 before starting level 1, guaranteeing
/// sequential progress ops.  Both levels reuse worker-0's fixed slot, so
/// the second dispatch/terminal counts advance to 2.
#[tokio::test]
async fn two_step_sequential_levels_progress_ops() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![
                step("s1", "echo@v1", "first"),
                step_depends("s2", "echo@v1", "second", &["s1"]),
            ]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 2);
    assert_eq!(summary.executed_steps, 2);
    assert_eq!(summary.failed_steps, 0);

    assert_eq!(
        tracker.ops(),
        vec![
            // Overall bar created by with_overall(), total set by coordinator.
            ProgressOp::AddBar { total: 1, label: "workflow".into() },
            ProgressOp::SetTotal { total: 2 },
            // The run declares the overall bar live (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // Per-worker idle bars (2 workers), created finished.
            ProgressOp::AddBar { total: 0, label: "idle".into() },
            ProgressOp::SetSuppressRateEta { suppress: true },
            idle_pc(),
            ProgressOp::FinishSuccess,
            ProgressOp::AddBar { total: 0, label: "idle".into() },
            ProgressOp::SetSuppressRateEta { suppress: true },
            idle_pc(),
            ProgressOp::FinishSuccess,
            // Dispatch s1 to worker-0 (re-activate, 0/1).
            ProgressOp::Restart,
            dispatch_pc("default", "s1", "echo@v1", 0, 1),
            ProgressOp::SetTotal { total: 1 },
            // The dispatch declares in-flight work (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // Step 1 completes and frees worker-0 (succeeded 1 / assigned 1).
            idle_pc_count(1, 1),
            worker_status_op(""),
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::Advance { delta: 1 },
            ProgressOp::FinishSuccess,
            ProgressOp::SetPosition { pos: 1 },
            // s2 becomes ready and takes the first free worker. Worker-1 sat
            // idle the whole run and fronts the FIFO queue, so s2 dispatches
            // there (0/1), not on worker-0.
            ProgressOp::Restart,
            dispatch_pc("default", "s2", "echo@v1", 0, 1),
            ProgressOp::SetTotal { total: 1 },
            // The dispatch declares in-flight work (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // Step 2 completes (worker-1: succeeded 1 / assigned 1).
            idle_pc_count(1, 1),
            worker_status_op(""),
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::Advance { delta: 1 },
            ProgressOp::FinishSuccess,
            ProgressOp::SetPosition { pos: 2 },
            // Overall bar finishes with an empty status list: both steps
            // executed, and executed has no word on the final row.
            ProgressOp::SetSuffixComponents {
                components: SuffixComponents { custom: String::new(), ..Default::default() },
            },
            // The coordinator only finalizes: the facade finishes after save.
            ProgressOp::BeginFinalizing,
            ProgressOp::FinishSuccess,
        ],
    );
    tc.shutdown().await;
}

/// Regression: the fixed worker-slot grid emits exactly `pool_size` idle bars
/// and never creates a fresh bar per step (no per-step flicker).
#[tokio::test]
async fn regression_no_per_step_flicker() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![
                step("s1", "echo@v1", "a"),
                step("s2", "echo@v1", "b"),
                step("s3", "echo@v1", "c"),
            ]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 3);

    let ops = tracker.ops();
    let idle_bars = ops
        .iter()
        .filter(|op| matches!(op, ProgressOp::AddBar { label, .. } if label == "idle"))
        .count();
    assert_eq!(idle_bars, 2, "exactly pool_size idle bars");

    let step_bars = ops
        .iter()
        .filter(|op| {
            matches!(op, ProgressOp::AddBar { label, .. } if label != "idle" && label != "workflow")
        })
        .count();
    assert_eq!(step_bars, 0, "no per-step AddBar (no flicker)");
    tc.shutdown().await;
}

/// Regression: a step that exhausts its retries is dispatched exactly
/// `max_retries + 1` times (once per attempt), emits a pending-retry marker
/// (`"W"`) for each non-final attempt, and a final-failure marker (`"F"`)
/// only on the last attempt. The overall bar advances exactly once (on the
/// terminal step).
#[tokio::test]
async fn regression_worker_invariant_holds() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    mediapm_conductor::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(2)),
                    },
                )),
                ..step("s1", "broken", "")
            }]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 0);
    assert_eq!(summary.failed_steps, 1);

    let ops = tracker.ops();
    let recorded = tracker.recorded();
    assert_eq!(count_dispatches(&ops), 3, "step dispatched once per attempt (max_retries + 1)");
    assert_eq!(
        count_markers_w(&ops_on_worker_slots(&recorded)),
        0,
        "pending retry uses red [F], not [W]"
    );
    assert_eq!(
        count_markers_w(&ops_on_overall(&recorded)),
        0,
        "the overall row records no label ops since its prefix is the static seed"
    );
    assert_eq!(
        count_markers_f(&ops_on_worker_slots(&recorded)),
        3,
        "two pending-retry markers plus one terminal-failure marker on the worker slot"
    );
    assert_eq!(
        count_markers_f(&ops_on_overall(&recorded)),
        0,
        "the overall row does not carry the failure marker"
    );
    assert_eq!(
        count_advances(&ops),
        3,
        "3 step-bar advances; overall bar does not advance on terminal failure"
    );
    tc.shutdown().await;
}

/// Regression: a step that retries then succeeds emits a pending-retry red
/// `[F]` marker on the failed attempt (cleared on dispatch) but never a
/// terminal-failure marker, and the overall bar advances exactly once (on the
/// terminal success).
#[tokio::test]
async fn regression_overall_advances_only_on_final_terminal() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("flaky@v1".into(), crate::flaky_tool("flaky@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![flaky_step(
                "s1",
                "flaky@v1",
                1,
                1,
                "overall_terminal",
            )]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 1);
    assert_eq!(summary.retried_steps, 1);
    assert_eq!(summary.failed_steps, 0);

    let recorded = tracker.recorded();
    assert_eq!(
        count_markers_w(&ops_on_worker_slots(&recorded)),
        0,
        "pending retry uses red [F], not [W]"
    );
    assert_eq!(
        count_markers_f(&ops_on_worker_slots(&recorded)),
        1,
        "one transient pending-retry [F] marker on the worker slot"
    );
    assert_eq!(
        count_markers_w(&ops_on_overall(&recorded)),
        0,
        "the run succeeds, so the overall row ends clean"
    );
    assert_eq!(
        count_markers_f(&ops_on_overall(&recorded)),
        0,
        "recovered retry is informational only; no terminal failure marker on overall"
    );
    assert_eq!(
        count_advances(&ops_on_worker_slots(&recorded)),
        2,
        "2 step-bar advances; the overall bar uses SetPosition, not Advance"
    );
    let overall = ops_on_overall(&recorded);
    assert!(
        overall.contains(&ProgressOp::SetPosition { pos: 1 }),
        "the successful completion advances the overall bar by position: {overall:?}"
    );
    assert!(
        !overall.iter().any(|op| matches!(op, ProgressOp::Advance { .. })),
        "overall bar must not use Advance: {overall:?}"
    );
    tc.shutdown().await;
}

/// Regression: after a retry succeeds, no pending-retry state lingers — the
/// transient `[F]` is cleared on dispatch and the step terminates cleanly.
#[tokio::test]
async fn regression_pending_retry_trends_to_zero() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("flaky@v1".into(), crate::flaky_tool("flaky@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![flaky_step(
                "s1",
                "flaky@v1",
                1,
                1,
                "pending_zero",
            )]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 1);
    assert_eq!(summary.retried_steps, 1);
    assert_eq!(summary.failed_steps, 0);

    let recorded = tracker.recorded();
    let worker_ops = ops_on_worker_slots(&recorded);
    assert_eq!(count_markers_w(&worker_ops), 0, "pending retry uses red [F], not [W]");
    assert_eq!(
        count_markers_f(&worker_ops),
        1,
        "one transient pending-retry [F] marker, cleared before the successful retry settles"
    );
    assert!(
        worker_ops.iter().any(|op| matches!(
            op,
            ProgressOp::SetSuffixComponents { components } if components.custom == "1 to retry"
        )),
        "the retry was visible as 'to retry' while pending: {worker_ops:?}"
    );
    assert!(
        worker_ops.iter().any(|op| matches!(
            op,
            ProgressOp::SetSuffixComponents { components } if components.custom.is_empty()
        )),
        "the pending-retry count is cleared once the retry is dispatched: {worker_ops:?}"
    );
    assert_eq!(
        count_markers_w(&ops_on_overall(&recorded)),
        0,
        "the overall row ends clean once the retry succeeds"
    );
    assert_eq!(
        count_markers_f(&ops_on_overall(&recorded)),
        0,
        "recovered retry is informational only; no terminal failure marker on overall"
    );
    assert_eq!(
        ops_on_overall(&recorded).last(),
        Some(&ProgressOp::FinishSuccess),
        "overall row stays green on recovered retry"
    );
    tc.shutdown().await;
}

/// A flaky step that fails once then succeeds is dispatched twice (initial +
/// one retry) and terminates as a success.
#[tokio::test]
async fn retry_then_succeed_progress_ops() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("flaky@v1".into(), crate::flaky_tool("flaky@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![flaky_step(
                "s1", "flaky@v1", 1, 1, "retry_ok",
            )]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 1);
    assert_eq!(summary.retried_steps, 1);
    assert_eq!(summary.failed_steps, 0);

    let ops = tracker.ops();
    let recorded = tracker.recorded();
    assert_eq!(
        count_markers_w(&ops_on_worker_slots(&recorded)),
        0,
        "pending retry uses red [F], not [W]"
    );
    assert_eq!(
        count_markers_f(&ops_on_worker_slots(&recorded)),
        1,
        "one transient pending-retry [F] marker on the worker slot"
    );
    assert_eq!(
        count_markers_w(&ops_on_overall(&recorded)),
        0,
        "the run succeeds, so the overall row ends clean"
    );
    assert_eq!(
        count_markers_f(&ops_on_overall(&recorded)),
        0,
        "recovered retry is informational only; no terminal failure marker on overall"
    );
    assert_eq!(count_dispatches(&ops), 2, "dispatched initial + one retry");
    tc.shutdown().await;
}

/// A broken step with `max_retries: 2` is dispatched three times (initial +
/// two retries) and terminates as a failure with no success.
#[tokio::test]
async fn retry_exhausted_progress_ops() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    mediapm_conductor::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(2)),
                    },
                )),
                ..step("s1", "broken", "")
            }]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 0);
    assert_eq!(summary.failed_steps, 1);

    let ops = tracker.ops();
    let recorded = tracker.recorded();
    assert_eq!(count_dispatches(&ops), 3, "dispatched initial + two retries");
    assert_eq!(
        count_markers_w(&ops_on_worker_slots(&recorded)),
        0,
        "pending retry uses red [F], not [W]"
    );
    assert_eq!(
        count_markers_w(&ops_on_overall(&recorded)),
        0,
        "the overall row records no label ops since its prefix is the static seed"
    );
    assert_eq!(
        count_markers_f(&ops_on_worker_slots(&recorded)),
        3,
        "two pending-retry markers plus one terminal-failure marker on the worker slot"
    );
    assert_eq!(
        count_markers_f(&ops_on_overall(&recorded)),
        0,
        "the overall row does not carry the failure marker"
    );
    tc.shutdown().await;
}

/// A broken step with `max_retries: 0` is dispatched exactly once and fails
/// with a final-failure marker (no pending-retry marker).
#[tokio::test]
async fn no_retry_when_max_retries_zero() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![step("s1", "broken", "")]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 0);
    assert_eq!(summary.failed_steps, 1);

    let ops = tracker.ops();
    let recorded = tracker.recorded();
    assert_eq!(count_dispatches(&ops), 1, "no retry when max_retries is 0");
    assert_eq!(
        count_markers_w(&ops_on_worker_slots(&recorded)),
        0,
        "the only attempt is final, so the slot carries no pending-retry marker"
    );
    assert_eq!(
        count_markers_w(&ops_on_overall(&recorded)),
        0,
        "the overall row records no label ops since its prefix is the static seed"
    );
    assert_eq!(
        count_markers_f(&ops_on_worker_slots(&recorded)),
        1,
        "final-failure marker on the only attempt"
    );
    assert_eq!(
        count_markers_f(&ops_on_overall(&recorded)),
        0,
        "the overall row does not carry the failure marker"
    );
    tc.shutdown().await;
}

/// A terminal step failure reports its workflow, step id and error.
///
/// The count alone leaves a reader with eight or nine failures and no way to
/// tell which step broke or why. This assertion reads the detail the summary
/// carries, so a coordinator that keeps only the count fails here.
#[tokio::test]
async fn failed_step_details_name_workflow_step_and_error() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "diagnostics".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![step(
                "step-2-ffmpeg",
                "broken",
                "",
            )]),
        }],
    ));

    let (_tracker, summary) = run_with_progress(&tc, "diagnostics").await;

    assert_eq!(summary.failed_steps, 1);
    assert_eq!(summary.failed_step_details.len(), 1, "summary: {summary:?}");
    let detail = &summary.failed_step_details[0];
    assert_eq!(detail.workflow_name, "diagnostics");
    assert_eq!(detail.step_id, "step-2-ffmpeg");
    assert!(
        detail.failure.to_string().contains("mediapm-tool-that-does-not-exist"),
        "the error has to name the executable that could not be launched: {detail:?}"
    );
    tc.shutdown().await;
}

/// D4a: impurity no longer gates retries. An impure tool with two retries is
/// dispatched three times, and the pending-retry marker that the old flag
/// suppressed now appears exactly as it does for a pure tool.
#[tokio::test]
async fn impure_retries_like_any_other_tool() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    let impure_broken = {
        let mut t = broken_tool("broken");
        t.runtime = mediapm_utils::value::Resolved::Explicit(ToolRuntime {
            pure: mediapm_utils::value::Resolved::Explicit(Some(false)),
            max_retries: mediapm_utils::value::Resolved::Explicit(2),
            ..Default::default()
        });
        t
    };
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), impure_broken)]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    mediapm_conductor::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(2)),
                    },
                )),
                ..step("s1", "broken", "")
            }]),
        }],
    ));

    let (tracker, summary) =
        run_with_progress_opts(&tc, "default", RunWorkflowOptions::default()).await;

    assert_eq!(summary.failed_steps, 1);
    assert_eq!(count_dispatches(&tracker.ops()), 3, "two retries means three dispatches");
    tc.shutdown().await;
}

/// The overall workflow bar's suffix is a space-separated status list of
/// `cached`/`failed`/`to retry` counts. When a step fails, the rendered
/// suffix contains the `failed` word; zero-count entries are dropped.
#[tokio::test]
async fn overall_bar_suffix_status_list() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![step("s1", "broken", "")]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.failed_steps, 1);

    // Find the overall bar's final SetSuffixComponents op.
    let suffix = tracker
        .ops()
        .iter()
        .rev()
        .find_map(|op| match op {
            ProgressOp::SetSuffixComponents { components } => Some(components.custom.clone()),
            _ => None,
        })
        .expect("overall bar sets a status-list suffix");
    assert!(suffix.contains("failed"), "failed step appears in status list: {suffix:?}");
    assert!(!suffix.contains("cached"), "zero-count cached dropped: {suffix:?}");
    assert!(!suffix.contains("retried"), "zero-count retried dropped: {suffix:?}");
    tc.shutdown().await;
}

/// When all steps execute successfully, the overall bar's status-list suffix
/// is empty: executed steps have no word on this row, and the other three
/// counts are zero.
#[tokio::test]
async fn overall_bar_suffix_no_failed_on_success() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![crate::echo_workflow("default", "echo@v1", "hello")],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.failed_steps, 0);

    let suffix = tracker
        .ops()
        .iter()
        .rev()
        .find_map(|op| match op {
            ProgressOp::SetSuffixComponents { components } => Some(components.custom.clone()),
            _ => None,
        })
        .expect("overall bar sets a status-list suffix");
    assert!(!suffix.contains("failed"), "no failed word on success: {suffix:?}");
    assert!(!suffix.contains("cached"), "zero-count cached dropped: {suffix:?}");
    assert!(!suffix.contains("retried"), "zero-count retried dropped: {suffix:?}");
    assert_eq!(suffix, "", "a clean run has no status word to report: {suffix:?}");
    tc.shutdown().await;
}

/// The overall status list names only cached work, terminal failures and
/// retries still waiting in the ready queue. Steps that merely executed and
/// retries that already settled have no word on this row.
#[tokio::test]
async fn overall_bar_shows_only_cached_failed_and_to_retry() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    // Seed one instance with a clean run, then replace the second step with a
    // broken tool so the measured run has one cache hit and one terminal
    // failure without changing the first step's instance key.
    tc.write_config(doc_with_workflows(
        BTreeMap::from([
            ("echo@v1".into(), echo_tool("echo@v1")),
            ("flaky@v1".into(), crate::flaky_tool("flaky@v1")),
        ]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![
                step("s1", "echo@v1", "hello"),
                flaky_step("s2", "flaky@v1", 1, 1, "seed"),
            ]),
        }],
    ));
    tc.conductor().run_workflow("default", RunWorkflowOptions::default()).await.expect("seed run");

    tc.write_config(doc_with_workflows(
        BTreeMap::from([
            ("echo@v1".into(), echo_tool("echo@v1")),
            ("echo-new@v1".into(), echo_tool("echo-new@v1")),
            ("broken".into(), broken_tool("broken")),
        ]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![
                step("s1", "echo@v1", "hello"),
                step("s2", "broken", ""),
                step("s3", "echo-new@v1", "fresh"),
            ]),
        }],
    ));
    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.executed_steps, 1, "summary: {summary:?}");
    assert_eq!(summary.cached_steps, 1, "summary: {summary:?}");
    assert_eq!(summary.failed_steps, 1, "summary: {summary:?}");

    let suffix = overall_status_suffix(&tracker).expect("overall bar sets a status-list suffix");
    assert_eq!(suffix, "1 cached 1 failed");
    assert!(!suffix.contains("executed"), "executed is not displayed: {suffix:?}");
    assert!(!suffix.contains("retried"), "cumulative retries are not displayed: {suffix:?}");
    tc.shutdown().await;
}

/// The pinned overall row finishes as an error when the run ends in
/// failure, and finishes as a success when it ends clean.
///
/// The row installs no label at all — its prefix is the static seed — so the
/// verdict is what the row records, not what a label carries: the terminal
/// finish op is the marker, and a failed run's `[F]` must not collapse into
/// a clean success. The `failed` count still lands in the suffix.
#[tokio::test]
async fn overall_row_marks_a_failed_run_and_leaves_a_clean_run_unmarked() {
    fix_worker_pool_size();
    let failed = TestConductor::new();
    failed.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![step("s1", "broken", "")]),
        }],
    ));
    let (tracker, summary) = run_with_progress(&failed, "default").await;
    assert_eq!(summary.failed_steps, 1);
    let ops = ops_on_overall(&tracker.recorded());
    assert_eq!(
        ops.last(),
        Some(&ProgressOp::FinishError),
        "a run that lost a step ends the overall row with an error: {ops:?}"
    );

    let clean = TestConductor::new();
    clean.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![crate::echo_workflow("default", "echo@v1", "hello")],
    ));
    let (tracker, summary) = run_with_progress(&clean, "default").await;
    assert_eq!(summary.failed_steps, 0);
    let ops = ops_on_overall(&tracker.recorded());
    assert_eq!(
        ops.last(),
        Some(&ProgressOp::FinishSuccess),
        "a clean run ends the overall row with a success: {ops:?}"
    );
    failed.shutdown().await;
    clean.shutdown().await;
}

/// A run with a failed step finishes the pinned overall row as an error.
///
/// The overall row carries the run's verdict, so a run that lost a step cannot
/// end the same way a clean run does. Two things say that on the row: the
/// terminal finish is `FinishError` rather than `FinishSuccess`, and the row's
/// built-in status marker renders `[F]` for that failed end state. The row's
/// prefix is the static seed, so the marker comes from the bar's built-in status
/// rather than from a label op. The suffix reports the tally, so it is asserted
/// too: a row that turned red without saying how many steps failed would leave
/// the reader guessing which end of the run to look at.
#[tokio::test]
async fn overall_bar_finishes_error_when_a_step_failed() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    mediapm_conductor::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                ..step("s1", "broken", "")
            }]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.failed_steps, 1, "the fixture must fail its one step");

    let recorded = tracker.recorded();
    let ops = ops_on_overall(&recorded);
    assert!(
        ops.contains(&ProgressOp::FinishError),
        "a run that lost a step must not finish the overall row as a success: {ops:?}"
    );
    assert!(
        !ops.contains(&ProgressOp::FinishSuccess),
        "the overall row must not claim success after a failed step: {ops:?}"
    );
    assert_eq!(
        ops.last(),
        Some(&ProgressOp::FinishError),
        "the terminal finish is the last thing the overall row records: {ops:?}"
    );
    assert_eq!(
        count_markers_w(&ops),
        0,
        "the overall row records no label ops, so no marker can come from a label: {ops:?}"
    );
    let suffix = ops.iter().rev().find_map(|op| match op {
        ProgressOp::SetSuffixComponents { components } => Some(components.custom.clone()),
        _ => None,
    });
    assert_eq!(
        suffix,
        Some("1 failed".to_string()),
        "the failed end state is reported with the tally that caused it; a count of zero is \
         not rendered, so the two phases this run did not enter leave no word behind"
    );
    tc.shutdown().await;
}

/// A successful workflow whose step-output housekeeping produces warnings
/// finishes the overall row as a warning: the run completed, but the summary
/// carries warnings.
#[tokio::test]
async fn overall_bar_finishes_warning_when_summary_has_warnings() {
    fix_worker_pool_size();
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let paths = mediapm_conductor::RuntimeStoragePaths::new(dir.path());
    write_conductor_config(
        dir.path(),
        doc_with_workflows(
            BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
            vec![WorkflowSpec {
                name: "default".into(),
                display_name: mediapm_utils::value::Resolved::Explicit(None),
                description: mediapm_utils::value::Resolved::Explicit(None),
                steps: mediapm_utils::value::Resolved::Explicit(vec![step(
                    "s1", "echo@v1", "hello",
                )]),
            }],
        ),
    );
    // A file where the outputs root belongs makes pruning's directory read
    // fail without touching any workflow state.
    std::fs::write(paths.conductor_dir.join("outputs"), b"not a directory")
        .expect("block the outputs root");
    let conductor = mediapm_conductor::Conductor::new(
        paths,
        mediapm_cas::InMemoryCas::new(),
        mediapm_conductor::instance_key_secret::ResolvedSecretMode::Unkeyed,
        None,
    );

    let (tracker, overall) = RecordingProgressTracker::with_overall("workflow", 1);
    let summary = conductor
        .run_workflow(
            "default",
            RunWorkflowOptions {
                progress_group: Some(Arc::new(tracker.clone())),
                overall_bar: Some(Arc::new(overall)),
                ..Default::default()
            },
        )
        .await
        .expect("housekeeping problems must not fail the run");

    assert!(
        !summary.warnings.is_empty(),
        "the prune/allocation failure must produce warnings: {summary:?}"
    );
    let ops = ops_on_overall(&tracker.recorded());
    assert!(
        ops.contains(&ProgressOp::FinishWarning),
        "warning summary must finish the overall row yellow: {ops:?}"
    );
    assert!(
        ops.contains(&ProgressOp::BeginFinalizing),
        "the coordinator finalizes before the facade finishes: {ops:?}"
    );
    assert!(!ops.contains(&ProgressOp::FinishError), "a warning is not a failure: {ops:?}");
    assert!(!ops.contains(&ProgressOp::FinishSuccess), "a warning is not clean success: {ops:?}");
    conductor.shutdown().await.expect("conductor shutdown");
}

/// Regression: a retryable failed attempt shows red `[F]` until dispatch, is
/// not counted as a successful completion, and is retracted from the origin
/// slot when another worker takes the retry. The receiving worker closes the
/// retry at 1/1 on success. A recovered retry is informational only, so the
/// overall row still finishes success.
#[tokio::test]
async fn retry_tally_counts_the_attempt_in_total_only() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("flaky@v1".into(), crate::flaky_tool("flaky@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![flaky_step(
                "s1",
                "flaky@v1",
                1,
                1,
                "tally_retry",
            )]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 1);
    assert_eq!(summary.retried_steps, 1);
    assert_eq!(summary.failed_steps, 0);

    let worker_ops = ops_on_worker_slots(&tracker.recorded());
    assert!(
        worker_ops.iter().any(|op| matches!(
            op,
            ProgressOp::SetTruncation { prefix, .. }
                if prefix == "\x1b[31m[F]\x1b[0m [idle]"
        )),
        "pending retry must show a red [F] marker until dispatch: {worker_ops:?}"
    );
    assert!(
        worker_ops.iter().any(|op| matches!(
            op,
            ProgressOp::SetSuffixComponents { components } if components.custom == "1 to retry"
        )),
        "pending retry must be reported as a retry, not a warning: {worker_ops:?}"
    );
    assert!(
        worker_ops.contains(&ProgressOp::SetTruncation {
            prefix: "[idle]".to_string(),
            suffix: "0s".to_string(),
        }),
        "origin slot must be cleared after the retry is reassigned (empty tally): {worker_ops:?}"
    );
    assert!(
        worker_ops.iter().any(|op| matches!(
            op,
            ProgressOp::SetTruncation { prefix, suffix }
                if prefix == "[idle]" && suffix == "1/1 0s"
        )),
        "receiving worker must close the successful retry at 1/1: {worker_ops:?}"
    );

    let overall_ops = ops_on_overall(&tracker.recorded());
    assert_eq!(
        overall_ops.last(),
        Some(&ProgressOp::FinishSuccess),
        "a recovered retry is informational and must not turn the overall row into a warning: {overall_ops:?}"
    );
    assert!(
        !overall_ops.iter().any(|op| matches!(
            op,
            ProgressOp::SetSuffixComponents { components } if components.custom.contains("retried")
        )),
        "a recovered retry must not be reported as a warning: {overall_ops:?}"
    );
    tc.shutdown().await;
}

/// A terminal failure parks the worker in the red `Failed` style and its
/// client label carries a red `[F]` marker. A warning finish would leave the
/// bar green while claiming a terminal failure.
#[tokio::test]
async fn terminal_failure_finishes_error_with_a_red_marker() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![step("s1", "broken", "")]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.failed_steps, 1);
    let ops = ops_on_worker_slots(&tracker.recorded());
    assert!(ops.contains(&ProgressOp::FinishError), "worker ops: {ops:?}");
    assert!(!ops.contains(&ProgressOp::FinishWarning), "worker ops: {ops:?}");
    assert!(
        ops.iter().any(|op| matches!(
            op,
            ProgressOp::SetTruncation { prefix, .. }
                if prefix == "\x1b[31m[F]\x1b[0m [idle]"
        )),
        "the terminal worker marker must be red: {ops:?}"
    );
    tc.shutdown().await;
}

/// A retryable failed attempt shows a red `[F]` marker until the retry is
/// dispatched. A later successful retry is informational and does not make the
/// worker row a warning.
#[tokio::test]
async fn pending_retry_finishes_error_with_a_red_marker_until_dispatch() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("flaky@v1".into(), crate::flaky_tool("flaky@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![flaky_step(
                "s1",
                "flaky@v1",
                1,
                1,
                "red_retry",
            )]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.retried_steps, 1);
    let ops = ops_on_worker_slots(&tracker.recorded());
    assert!(
        ops.iter().any(|op| matches!(
            op,
            ProgressOp::SetTruncation { prefix, .. }
                if prefix == "\x1b[31m[F]\x1b[0m [idle]"
        )),
        "the pending-retry worker marker must be red until dispatch: {ops:?}"
    );
    assert!(
        ops.contains(&ProgressOp::FinishError),
        "the pending-retry worker row must use the red failure finish: {ops:?}"
    );
    tc.shutdown().await;
}

/// A worker's cached count comes from successful attempts that hit the
/// cache, not from the run-wide executed count.
#[tokio::test]
async fn worker_bar_counts_a_cache_hit_on_its_slot() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(crate::single_echo_doc("echo@v1", "default"));
    tc.conductor().run_workflow("default", RunWorkflowOptions::default()).await.expect("seed run");

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.cached_steps, 1, "summary: {summary:?}");
    assert_eq!(worker_status_suffixes(&tracker), vec!["1 cached".to_string()]);
    tc.shutdown().await;
}

/// A retryable failure and a terminal failure are different states on the
/// worker row: the first shows a live to-retry count, the second a failed
/// count. Neither is an executed step.
#[tokio::test]
async fn worker_bar_counts_a_retry_and_a_terminal_failure() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    mediapm_conductor::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(1)),
                    },
                )),
                ..step("s1", "broken", "")
            }]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.failed_steps, 1, "summary: {summary:?}");
    let suffixes = worker_status_suffixes(&tracker);
    assert!(suffixes.contains(&"1 to retry".to_string()), "suffixes: {suffixes:?}");
    assert!(suffixes.contains(&"1 failed".to_string()), "suffixes: {suffixes:?}");
    assert!(!suffixes.iter().any(|s| s.contains("executed")), "suffixes: {suffixes:?}");
    tc.shutdown().await;
}

/// A to-retry count lives only while the retry waits in the queue. Once the
/// retry is dispatched, the slot that failed clears its count even when the
/// retry runs on a different worker.
#[tokio::test]
async fn worker_bar_drops_live_retry_when_it_is_dispatched() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("flaky@v1".into(), crate::flaky_tool("flaky@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![flaky_step(
                "s1",
                "flaky@v1",
                1,
                1,
                "live_retry",
            )]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.executed_steps, 1, "summary: {summary:?}");
    assert_eq!(summary.retried_steps, 1, "summary: {summary:?}");
    assert_eq!(
        worker_status_suffixes(&tracker),
        vec!["1 to retry".to_string(), String::new(), String::new()],
        "the retry is counted until a worker takes it, then cleared on the slot that queued it; \
         the receiving worker's successful completion leaves the status list empty"
    );
    tc.shutdown().await;
}

/// Regression: a terminal failure is not a successful completion. A failed
/// attempt awaiting retry shows red `[F]` with 0/N and is retracted from the
/// origin on dispatch; the terminal failure stays red `[F]` with 0/1.
#[tokio::test]
async fn final_failure_tally_counts_the_terminal_outcome() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("broken".into(), broken_tool("broken"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    mediapm_conductor::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(1)),
                    },
                )),
                ..step("s1", "broken", "")
            }]),
        }],
    ));

    let (tracker, summary) = run_with_progress(&tc, "default").await;
    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 0);
    assert_eq!(summary.failed_steps, 1);

    assert_eq!(
        tracker.ops(),
        vec![
            ProgressOp::AddBar { total: 1, label: "workflow".into() },
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::SetAnimating { animating: true },
            ProgressOp::AddBar { total: 0, label: "idle".into() },
            ProgressOp::SetSuppressRateEta { suppress: true },
            idle_pc(),
            ProgressOp::FinishSuccess,
            ProgressOp::AddBar { total: 0, label: "idle".into() },
            ProgressOp::SetSuppressRateEta { suppress: true },
            idle_pc(),
            ProgressOp::FinishSuccess,
            // Attempt 1 dispatches to worker-0 (0/1) and fails retryably.
            ProgressOp::Restart,
            dispatch_pc("default", "s1", "broken", 0, 1),
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::SetAnimating { animating: true },
            pending_retry_pc(0, 1),
            worker_status_op("1 to retry"),
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::Advance { delta: 1 },
            ProgressOp::FinishError,
            // Retry dispatched to worker-1: origin slot is retracted/cleared.
            ProgressOp::SetTruncation { prefix: "[idle]".to_string(), suffix: "0s".to_string() },
            worker_status_op(""),
            ProgressOp::SetTotal { total: 0 },
            ProgressOp::SetPosition { pos: 0 },
            ProgressOp::FinishSuccess,
            // Attempt 2 on worker-1 fails terminally: 0 successes / 1 assigned.
            ProgressOp::Restart,
            dispatch_pc("default", "s1", "broken", 0, 1),
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::SetAnimating { animating: true },
            final_failure_pc(0, 1),
            worker_status_op("1 failed"),
            ProgressOp::SetTotal { total: 1 },
            ProgressOp::Advance { delta: 1 },
            ProgressOp::FinishError,
            ProgressOp::SetSuffixComponents {
                components: SuffixComponents { custom: "1 failed".into(), ..Default::default() },
            },
            // The coordinator only finalizes: the facade finishes after save.
            ProgressOp::BeginFinalizing,
            ProgressOp::FinishError,
        ],
    );
    tc.shutdown().await;
}

/// Each worker's displayed elapsed keeps the sum of its finished attempts
/// across later dispatches, and drops the wall-clock gap between them.
///
/// Six chained steps hand three attempts to each of the two workers. Every
/// attempt reports 400 ms, so the third dispatch crosses the whole-second
/// boundary at 1.2 s. The recorded frames have to show `1s` from that
/// dispatch onward: a timer restarted on each attempt would leave every
/// frame at `0s`, and a timer left running through the idle gaps would
/// report far more.
#[tokio::test]
async fn worker_elapsed_accumulates_across_short_tasks() {
    fix_worker_pool_size();
    let tc = TestConductor::new();
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![WorkflowSpec {
            name: "default".into(),
            display_name: mediapm_utils::value::Resolved::Explicit(None),
            description: mediapm_utils::value::Resolved::Explicit(None),
            steps: mediapm_utils::value::Resolved::Explicit(vec![
                step("s1", "echo@v1", "a"),
                step_depends("s2", "echo@v1", "b", &["s1"]),
                step_depends("s3", "echo@v1", "c", &["s2"]),
                step_depends("s4", "echo@v1", "d", &["s3"]),
                step_depends("s5", "echo@v1", "e", &["s4"]),
                step_depends("s6", "echo@v1", "f", &["s5"]),
            ]),
        }],
    ));

    let (tracker, overall) = RecordingProgressTracker::with_overall("workflow", 1);
    let group =
        FixedElapsedGroup { tracker: tracker.clone(), attempt_elapsed: Duration::from_millis(400) };
    let summary = tc
        .conductor()
        .run_workflow(
            "default",
            RunWorkflowOptions {
                progress_group: Some(Arc::new(group)),
                overall_bar: Some(Arc::new(overall)),
                ..Default::default()
            },
        )
        .await
        .expect("workflow");
    assert_eq!(summary.executed_steps, 6);

    let recorded = tracker.recorded();
    let workers: Vec<BarId> = recorded
        .iter()
        .filter_map(|entry| match &entry.op {
            ProgressOp::AddBar { label, .. } if label == "idle" => Some(entry.bar),
            _ => None,
        })
        .collect();
    assert_eq!(workers.len(), 2, "pool size is pinned to two: {recorded:?}");
    for worker in workers {
        assert_eq!(
            elapsed_tokens_on_bar(&recorded, worker),
            vec!["", "0s", "0s", "0s", "0s", "1s", "1s"],
            "worker {worker:?} shows accumulated active time"
        );
    }
    tc.shutdown().await;
}

/// A failed state save finishes the overall row red, after finalizing.
///
/// The facade is the bar's owner: the coordinator only calls
/// `BeginFinalizing`, and the save and the terminal finish happen after the
/// actor returns. A save that cannot publish must therefore leave the row red,
/// never green with the run's clean summary.
///
/// The failure is a real one: the state file lives in a directory the test
/// makes read-only, so the load (a missing file) succeeds and the temp-file
/// write the save publishes through cannot. Unix-only because the failure is
/// a directory permission; Windows has no equivalent read-only directory bit.
#[cfg(unix)]
#[tokio::test]
async fn a_failed_state_save_finishes_the_overall_row_red() {
    use std::os::unix::fs::PermissionsExt;

    fix_worker_pool_size();
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let mut paths = mediapm_conductor::RuntimeStoragePaths::new(dir.path());
    let state_dir = dir.path().join("state");
    std::fs::create_dir_all(&state_dir).expect("state dir");
    paths.state_file_path = state_dir.join("state.json");
    write_conductor_config(
        dir.path(),
        doc_with_workflows(
            BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
            vec![WorkflowSpec {
                name: "default".into(),
                display_name: mediapm_utils::value::Resolved::Explicit(None),
                description: mediapm_utils::value::Resolved::Explicit(None),
                steps: mediapm_utils::value::Resolved::Explicit(vec![step(
                    "s1", "echo@v1", "save",
                )]),
            }],
        ),
    );
    let conductor = mediapm_conductor::Conductor::new(
        paths,
        mediapm_cas::InMemoryCas::new(),
        mediapm_conductor::instance_key_secret::ResolvedSecretMode::Unkeyed,
        None,
    );
    std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o500))
        .expect("lock the state directory");

    let (tracker, overall) = RecordingProgressTracker::with_overall("workflow", 1);
    let result = conductor
        .run_workflow(
            "default",
            RunWorkflowOptions {
                progress_group: Some(Arc::new(tracker.clone())),
                overall_bar: Some(Arc::new(overall)),
                ..Default::default()
            },
        )
        .await;
    std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700))
        .expect("unlock the state directory");

    assert!(result.is_err(), "a save into a read-only directory must fail: {result:?}");
    let ops = ops_on_overall(&tracker.recorded());
    assert!(
        ops.contains(&ProgressOp::BeginFinalizing),
        "the overall row must finalize before the save is attempted: {ops:?}"
    );
    assert!(
        !ops.contains(&ProgressOp::FinishSuccess),
        "a failed save must never leave the overall row green: {ops:?}"
    );
    assert_eq!(
        ops.last(),
        Some(&ProgressOp::FinishError),
        "the failed save is the row's terminal op: {ops:?}"
    );
    conductor.shutdown().await.expect("conductor shutdown");
}

/// A state-load failure before the run finishes the overall row red.
///
/// The facade clones the caller's row before it touches the actor or the
/// config/state load, so every early return is red, not just the ones after
/// the coordinator ran. The corrupt state file is a real load failure.
#[tokio::test]
async fn a_failed_state_load_finishes_the_overall_row_red() {
    fix_worker_pool_size();
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let paths = mediapm_conductor::RuntimeStoragePaths::new(dir.path());
    write_conductor_config(
        dir.path(),
        doc_with_workflows(
            BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
            vec![WorkflowSpec {
                name: "default".into(),
                display_name: mediapm_utils::value::Resolved::Explicit(None),
                description: mediapm_utils::value::Resolved::Explicit(None),
                steps: mediapm_utils::value::Resolved::Explicit(vec![step(
                    "s1", "echo@v1", "load",
                )]),
            }],
        ),
    );
    let conductor = mediapm_conductor::Conductor::new(
        paths.clone(),
        mediapm_cas::InMemoryCas::new(),
        mediapm_conductor::instance_key_secret::ResolvedSecretMode::Unkeyed,
        None,
    );
    std::fs::write(&paths.state_file_path, b"{ not a state file")
        .expect("write a corrupt state file");

    let (tracker, overall) = RecordingProgressTracker::with_overall("workflow", 1);
    let result = conductor
        .run_workflow(
            "default",
            RunWorkflowOptions {
                progress_group: Some(Arc::new(tracker.clone())),
                overall_bar: Some(Arc::new(overall)),
                ..Default::default()
            },
        )
        .await;

    assert!(result.is_err(), "a corrupt state file must fail the load: {result:?}");
    let ops = ops_on_overall(&tracker.recorded());
    assert_eq!(
        ops.last(),
        Some(&ProgressOp::FinishError),
        "the failed load is the row's terminal op: {ops:?}"
    );
    assert!(
        !ops.contains(&ProgressOp::FinishSuccess),
        "a failed load must never leave the row green: {ops:?}"
    );
    conductor.shutdown().await.expect("conductor shutdown");
}

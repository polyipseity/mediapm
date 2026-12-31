//! The pinned overall bar of the tool phase and the screen the caller hands in.

use mediapm_utils::progress::recording::{
    BarId, ProgressOp, RecordingProgressTracker, RecordingTrackedHandle,
};
use std::collections::BTreeMap;

use super::*;

#[tokio::test]
async fn reconcile_desired_tools_records_progress_ops() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let tracker = RecordingProgressTracker::new();
    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);

    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let ops = tracker.ops();

    // Both bars the sync creates are registered through the tracker: the
    // overall "syncing tools" bar, and the `[prn]` prune bar — which this
    // fixture must NOT create, because nothing in the empty generated doc
    // is a prune candidate and the tools directory holds no stale entry.
    // Each bar is asserted by label, not by count: a count would also pass
    // if the overall bar vanished and two prune bars appeared in its place.
    let add_bars: Vec<(usize, &ProgressOp)> =
        ops.iter().enumerate().filter(|(_, op)| matches!(op, ProgressOp::AddBar { .. })).collect();
    let label_of = |op: &ProgressOp| match op {
        ProgressOp::AddBar { label, .. } => Some(label.clone()),
        _ => None,
    };
    let overall_index = add_bars
        .iter()
        .position(|(_, op)| label_of(op).as_deref() == Some("syncing tools"))
        .expect("the overall bar must be registered through the tracker");
    let ProgressOp::AddBar { total: overall_total, .. } = add_bars[overall_index].1 else {
        unreachable!("filtered to AddBar ops")
    };
    assert_eq!(*overall_total, 0, "overall bar total should be 0 (indeterminate)");
    assert_eq!(add_bars.len(), 1, "nothing to prune means no `[prn]` bar: {add_bars:?}");
    assert!(
        add_bars.iter().all(|(_, op)| label_of(op).as_deref() == Some("syncing tools")),
        "the only registered bar is the overall bar: {add_bars:?}"
    );

    // Every bar created finishes successfully.
    let finish_successes: usize =
        ops.iter().filter(|op| matches!(op, ProgressOp::FinishSuccess)).count();
    assert_eq!(
        finish_successes,
        add_bars.len(),
        "every registered bar must finish successfully, got {finish_successes} finishes for {} bars",
        add_bars.len(),
    );

    // Finalization is declared before every successful or warning finish:
    // the pool's measured work is over, and the writes, prune sweep, and
    // warnings capture that follow run while the bar is finalizing, never
    // green. Asserted per bar, because one bar's finalizing says nothing
    // about another's.
    let recorded = tracker.recorded();
    for (index, entry) in recorded.iter().enumerate() {
        if matches!(entry.op, ProgressOp::FinishSuccess | ProgressOp::FinishWarning) {
            assert!(
                recorded[..index]
                    .iter()
                    .any(|prior| prior.bar == entry.bar && prior.op == ProgressOp::BeginFinalizing),
                "bar {:?} finished at {index} without a preceding BeginFinalizing: {recorded:?}",
                entry.bar,
            );
        }
    }
}

// Provisioning failures are now fatal (fail fast): an unresolvable tool aborts
// the whole sync with the phase-tagged cause instead of recording a warning to
// retry on the next sync. The bar for the failed run finishes red
// (`finish_error`, `[F]`), matching the fatal outcome, and nothing is applied
// or written. This reverses the old Phase 2 warn-continue contract.
#[tokio::test]
async fn reconcile_desired_tools_resolve_failure_fails_fast() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let tracker = RecordingProgressTracker::new();
    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");

    // An unknown tool name has no provider registered for resolution, so
    // `resolve_tool_fetch` returns Err and the whole sync aborts (fail fast).
    let mut desired = BTreeMap::new();
    desired.insert("nonexistent-tool".to_string(), serde_json::json!({ "version_spec": "latest" }));

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);

    // The sync now fails fast naming the failing tool and its phase.
    let err = result.expect_err("an unresolvable tool must abort the whole sync");
    let message = err.to_string();
    assert!(
        message.contains("tool sync failed: nonexistent-tool (resolve)"),
        "the error must name the failing tool and resolve phase: {message}"
    );

    let ops = tracker.ops();
    assert!(
        ops.iter().any(|op| matches!(op, ProgressOp::FinishError)),
        "a fatal provisioning failure must finish the bar red (finish_error); got {ops:?}"
    );
    assert!(
        !ops.iter().any(|op| matches!(op, ProgressOp::FinishWarning)),
        "a fatal provisioning failure is no longer a warning; got {ops:?}"
    );
}

/// The caller's pinned overall bar is driven by this phase, not left idle.
///
/// The tool phase keeps its pinned `"syncing tools"` overall bar instead of
/// taking a child bar on the caller's screen, so it must adopt the handle
/// the caller built `with_overall` and set its total to the entry count.
/// A phase that ignored the handle would commit a permanently idle overall
/// bar — a bar the renderer draws from state nobody ever updates.
#[tokio::test]
async fn reconcile_desired_tools_drives_the_callers_overall_bar() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    // The caller's own screen and overall handle, as the service supplies
    // them: the overall bar starts at a placeholder total of 1 and must be
    // re-totalled by the phase.
    let (screen, overall) = RecordingProgressTracker::with_overall("syncing tools", 1);

    // One desired tool, unresolvable, so the entry count is known without
    // any network access (the resolve failure aborts the sync fast, but only
    // after the overall bar is totalled).
    let mut desired = BTreeMap::new();
    desired.insert("nonexistent-tool".to_string(), serde_json::json!({ "version_spec": "latest" }));

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &screen,
        Some(Arc::new(overall)),
    )
    .await
    .map(ToolSyncOutcome::into_report);
    // The unknown tool aborts the sync (fail fast), but the caller's overall
    // bar is totalled to the entry count BEFORE provisioning runs, so the
    // SetTotal is still observable on the failure path.
    assert!(result.is_err(), "the unknown tool must fail the sync fast: {:?}", result.ok());

    let ops = screen.ops();
    assert!(
        ops.iter().any(|op| matches!(op, ProgressOp::SetTotal { total: 1 })),
        "the caller's `syncing tools` overall bar must be totalled to the tool count; \
         got {ops:?}"
    );
    // End-to-end proof of the pool's advancement wiring (spec AC3): the
    // single entry failed at resolve, yet its future still settled inside
    // the concurrent phase and was counted exactly once through
    // `OverallProgress` — a wiring that fired nowhere would leave the bar
    // frozen at 0, one that fired in both pool and apply would double-count.
    let advances: Vec<u64> = ops
        .iter()
        .filter_map(|op| match op {
            ProgressOp::Advance { delta } => Some(*delta),
            _ => None,
        })
        .collect();
    assert_eq!(
        advances,
        vec![1],
        "the single failing entry must be counted exactly once when its provision future \
         settles; got {ops:?}"
    );
}

/// Exactly one advance per entry, no matter how many call sites ask.
///
/// The defect this pins: the overall bar used to advance only in the
/// post-pool skip arms, so a fetched-only sync showed `0/7` with every child
/// finished, and a second call site would have double-counted a skipped
/// entry. The counter makes duplicate asks idempotent, so the pool can
/// advance on completion and the apply pass can re-assert without lying.
#[test]
fn overall_progress_advances_once_per_entry() {
    let screen = RecordingProgressTracker::new();
    let bar: Arc<dyn ProgressBarApi> = Arc::new(screen.add_bar(7, "syncing tools"));
    let progress = OverallProgress::new(&bar);

    progress.advance_once(0);
    progress.advance_once(0);
    progress.advance_once(1);
    progress.advance_once(1);
    progress.advance_once(1);

    let ops = screen.ops();
    let advances: Vec<u64> = ops
        .iter()
        .filter_map(|op| match op {
            ProgressOp::Advance { delta } => Some(*delta),
            _ => None,
        })
        .collect();
    assert_eq!(advances, vec![1, 1], "one advance per entry index; got {ops:?}");
}

/// A run that carried a notice ends its overall bar yellow, not green.
///
/// The ending is a status, not a decoration: `[W]` tells a reader the phase
/// finished with something they should look at. It is the run's signal too, since
/// the library sync copies this list into the summary's `warnings`: a tool-phase
/// warning such as the prune sweep's surviving directory turns this bar yellow,
/// the summary icon yellow, and the exit status into the warning one. Swapping the
/// two branches of `finish_bar_with_warnings` fails this test.
#[test]
fn finish_bar_with_warnings_ends_warning_when_warnings_present() {
    let bar = RecordingTrackedHandle::new(3);

    finish_bar_with_warnings(&bar, &["a payload directory survived its own removal".to_string()]);

    assert_eq!(
        bar.ops(),
        vec![ProgressOp::FinishWarning],
        "a warning-carrying sync must end the overall bar with `finish_warning` ([W])"
    );
}

/// A run with nothing to report ends its overall bar green.
///
/// The other half of the same rule: an empty warning list is a clean run, so
/// the bar ends `[S]` and not `[W]`. Swapping the two branches of
/// `finish_bar_with_warnings` fails this test.
#[test]
fn finish_bar_with_warnings_ends_success_without_warnings() {
    let bar = RecordingTrackedHandle::new(3);

    finish_bar_with_warnings(&bar, &[]);

    assert_eq!(
        bar.ops(),
        vec![ProgressOp::FinishSuccess],
        "a warning-free sync must end the overall bar with `finish_success` ([S])"
    );
}

/// A run whose tail failed ends its overall bar red, not animating forever.
///
/// The steps after provisioning — materialize, the env-file write, the document
/// save, the prune sweep — share one error route, and that route finishes the
/// bar red exactly as a resolve or fetch failure does. A pass that unwound with
/// the caller's row still animating would hide its own failure from the screen
/// the caller is about to commit (`service.rs` returns before joining it).
///
/// This fixture registers no `[prn]` prune bar: it desires and generates no
/// tools, so the rewrite has no prune candidate, and the planted file where the
/// tools directory belongs makes the sweep's pre-check find nothing to remove.
/// The case where the bar does exist is
/// `reconcile_desired_tools_finish_prune_bar_red_when_tail_fails`.
#[tokio::test]
async fn reconcile_desired_tools_finish_overall_bar_red_when_tail_fails() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let tracker = RecordingProgressTracker::new();
    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");

    // A regular file where the tools directory belongs fails the tail's first
    // filesystem step with a real IO error, so the route is exercised end to end
    // without a mocked upstream.
    std::fs::create_dir_all(&paths.runtime_root).expect("create runtime root");
    std::fs::write(&paths.tools_dir, b"not a directory").expect("plant the conflicting file");

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);

    assert!(
        result.is_err(),
        "a file where the tools directory belongs must fail the sync: {:?}",
        result.ok()
    );
    let ops = tracker.ops();
    assert_eq!(
        ops.iter().filter(|op| matches!(op, ProgressOp::FinishError)).count(),
        1,
        "a failing tail must end the overall bar red exactly once; got {ops:?}"
    );
    assert!(
        !ops.iter().any(|op| matches!(op, ProgressOp::FinishSuccess | ProgressOp::FinishWarning)),
        "a failed pass must not end green or yellow; got {ops:?}"
    );
    // The pool succeeded, so the bar was already Finalizing when the tail
    // failed: the failure must end it red from that state, never as a success.
    let finalize_index = ops
        .iter()
        .position(|op| matches!(op, ProgressOp::BeginFinalizing))
        .expect("the successful pool declares finalization before the tail runs");
    let error_index = ops
        .iter()
        .position(|op| matches!(op, ProgressOp::FinishError))
        .expect("the tail failure ends the bar");
    assert!(
        finalize_index < error_index,
        "a failure after finalizing must produce FinishError, never FinishSuccess: {ops:?}"
    );
}

/// A run whose tail failed ends the `[prn]` prune bar red as well.
///
/// The prune bar is registered before the tail block, and its only other
/// terminal op (`finish_success`) sits inside that block, so a tail that fails
/// after the registration used to leave the bar animating under an error the
/// caller propagates without finishing it. Both bars the pass owns end red, and
/// each ending is asserted per bar, by recording identity: a shared count of
/// terminal ops would also pass if one bar finished twice and the other never.
///
/// The fixture seeds one prune candidate, because the bar exists when the
/// rewrite found something to prune (the sweep's pre-check can open it too).
/// Removing the prune bar's `finish_error` from the tail's error arm fails this
/// test.
#[tokio::test]
async fn reconcile_desired_tools_finish_prune_bar_red_when_tail_fails() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let tracker = RecordingProgressTracker::new();
    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");

    // A manual tool in the generated document is a prune candidate: nothing in
    // the desired set provisions it, so the rewrite removes it and the sync
    // registers the bar that tracks that removal.
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/user_script".to_string(), "blake3:manual".to_string());
    let tool_spec = ToolSpec {
        name: "user_script".to_string(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            // `in_place` staging requires a payload root the seeded spec does
            // not have; the candidate is pruned either way.
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "user_script@somehash".to_string(),
            tool_spec,
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    // A regular file where the tools directory belongs fails the tail's first
    // filesystem step, after both bars are registered.
    std::fs::write(&paths.tools_dir, b"not a directory").expect("plant the conflicting file");

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);
    assert!(
        result.is_err(),
        "a file where the tools directory belongs must fail the sync: {:?}",
        result.ok()
    );

    let recorded = tracker.recorded();
    let bar_of = |label: &str| {
        recorded.iter().find_map(|entry| match &entry.op {
            ProgressOp::AddBar { label: added, .. } if added == label => Some(entry.bar),
            _ => None,
        })
    };
    let overall = bar_of("syncing tools").expect("the phase registers its overall bar");
    let prune =
        bar_of("pruning [prn]").expect("a seeded prune candidate must register the `[prn]` bar");

    // The terminal ops of one bar, in order: a bar ends red once, and neither
    // finishing green nor yellow may appear on either bar of a failed pass.
    let endings = |bar: BarId| -> Vec<ProgressOp> {
        recorded
            .iter()
            .filter(|entry| entry.bar == bar)
            .map(|entry| entry.op.clone())
            .filter(|op| {
                matches!(
                    op,
                    ProgressOp::FinishSuccess
                        | ProgressOp::FinishError
                        | ProgressOp::FinishWarning
                        | ProgressOp::FinishAndClear
                )
            })
            .collect()
    };
    assert_eq!(
        endings(overall),
        vec![ProgressOp::FinishError],
        "a failing tail must end the overall bar red exactly once; got {recorded:?}"
    );
    assert_eq!(
        endings(prune),
        vec![ProgressOp::FinishError],
        "a failing tail must end the `[prn]` prune bar red too, not leave it animating; \
         got {recorded:?}"
    );
}

/// The `Skipped` arm may re-assert an entry the pool already counted without
/// counting it twice.
///
/// The pool advances index 0 when its future settles; the apply pass then
/// asks for the same index through the one arm that advances at all (the
/// `Fetched` arms never touch the counter, so a re-assert there would pin
/// nothing). Exactly one `Advance { delta: 1 }` is the invariant: an entry
/// counts once no matter how many routes ask.
#[test]
fn apply_pass_reasserting_a_counted_entry_does_not_double_advance() {
    let screen = RecordingProgressTracker::new();
    let bar: Arc<dyn ProgressBarApi> = Arc::new(screen.add_bar(7, "syncing tools"));
    let progress = OverallProgress::new(&bar);

    progress.advance_once(0); // the pool counted this entry at completion

    // Re-assert entry 0 through the `Skipped` arm — the arm whose
    // `advance_once` call is the second route to the same index.
    let entry = ProvisionEntry {
        tool_id: "ffmpeg".to_string(),
        tool_requirement: ToolRequirement::default(),
        kind: EntryKind::Explicit,
    };
    let mut generated_doc = NickelDocument::default();
    let mut report = ToolSyncReport::default();
    let mut live_state = std::collections::HashMap::new();

    apply_entry_outcome(
        &entry,
        EntryOutcome::Skipped {
            key: "ffmpeg".to_string(),
            tool_record: Box::new(ToolRegistryEntry {
                tool_id: "ffmpeg".to_string(),
                version: "v".to_string(),
                canonical_version: "c".to_string(),
                content_map_hash: String::new(),
                deployed_at: mediapm_utils::Timestamp::default(),
                resolved_tag: None,
                resolved_version: None,
                resolved_vcs_hash: None,
            }),
        },
        &mut generated_doc,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &mut report,
        &mut live_state,
        0,
        &progress,
    );

    let ops = screen.ops();
    let advances: usize = ops.iter().filter(|op| matches!(op, ProgressOp::Advance { .. })).count();
    assert_eq!(advances, 1, "re-asserting a counted entry must be a no-op; got {ops:?}");
    // Non-vacuity: the re-assert only means something if the arm actually ran.
    assert_eq!(
        report.tools_skipped, 1,
        "the `Skipped` arm must have run for the re-assert to mean anything; got {report:?}"
    );
}

// ── The tail seam: both bars are Finalizing while the tail runs ───────────

use mediapm_utils::progress::recording::RecordedProgressOp;
use mediapm_utils::progress::{BarLabelTruncation, BarStyle, SuffixComponents, TrackSnapshot};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, mpsc};

/// How long a seam wait may take before the test fails instead of hanging.
const SEAM_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// The handoff between the sync thread and the test thread at the prune
/// sweep's entry.
#[derive(Default)]
struct SeamState {
    /// The sync thread reached the seam.
    entered: bool,
    /// The test thread released the sync thread.
    released: bool,
}

/// One park point in the sync's post-pool tail.
///
/// The sweep itself has no injectable seam: `retain_only_tool_dirs` is a
/// `spawn_blocking` over filesystem calls, and no filesystem call there can be
/// parked deterministically. The `[prn]` bar's `begin_finalizing` is the
/// nearest seam the code allows: it runs after the document rewrite and
/// immediately before the sweep, so a thread parked there sees exactly the
/// state the sweep runs under.
struct PruneSeam {
    state: Mutex<SeamState>,
    condvar: Condvar,
}

impl PruneSeam {
    fn new() -> Self {
        Self { state: Mutex::new(SeamState::default()), condvar: Condvar::new() }
    }

    /// Parks the calling (sync) thread until the test releases it, bounded so
    /// a regression fails instead of hanging.
    fn park(&self) {
        let deadline = std::time::Instant::now() + SEAM_TIMEOUT * 2;
        let mut state = self.state.lock().expect("seam lock");
        state.entered = true;
        self.condvar.notify_all();
        while !state.released {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(!remaining.is_zero(), "the test never released the prune finalizing seam");
            state = self.condvar.wait_timeout(state, remaining).expect("seam wait").0;
        }
    }

    /// Waits until the sync thread is parked, bounded so a sync that fails
    /// before the seam fails the test instead of hanging it.
    fn wait_until_entered(&self) {
        let deadline = std::time::Instant::now() + SEAM_TIMEOUT;
        let mut state = self.state.lock().expect("seam lock");
        while !state.entered {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(!remaining.is_zero(), "the sync never reached the prune finalizing seam");
            state = self.condvar.wait_timeout(state, remaining).expect("seam wait").0;
        }
    }

    fn release(&self) {
        self.state.lock().expect("seam lock").released = true;
        self.condvar.notify_all();
    }
}

/// The `[prn]` handle the seam screen hands out.
///
/// It records through the real recording handle, tracks its own position
/// against its total, and parks inside `begin_finalizing`.
struct BlockingPruneHandle {
    inner: RecordingTrackedHandle,
    seam: Arc<PruneSeam>,
    total: AtomicU64,
    position: AtomicU64,
}

impl ProgressBarApi for BlockingPruneHandle {
    fn advance(&self, delta: u64) {
        let position = self.position.fetch_add(delta, Ordering::AcqRel) + delta;
        let total = self.total.load(Ordering::Acquire);
        assert!(position <= total, "the prune bar overran its total: {position}/{total}");
        self.inner.advance(delta);
    }
    fn begin_finalizing(&self) {
        let position = self.position.load(Ordering::Acquire);
        let total = self.total.load(Ordering::Acquire);
        // The bar exists when the rewrite found candidates or the sweep's
        // pre-check found a stale directory, and it has counted all of the
        // former by now; the sweep that follows grows the total as it
        // discovers entries, so nothing is overrun at the seam either.
        assert!(
            position <= total,
            "the prune bar never overruns when the sweep begins: {position}/{total}"
        );
        self.inner.begin_finalizing();
        self.seam.park();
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
        self.inner.snapshot()
    }
    fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }
    fn set_position(&self, pos: u64) {
        self.position.store(pos, Ordering::Release);
        self.inner.set_position(pos);
    }
    fn set_total(&self, total: u64) {
        self.total.store(total, Ordering::Release);
        self.inner.set_total(total);
    }
    fn set_prefix_components(&self, components: PrefixComponents) {
        self.inner.set_prefix_components(components);
    }
    fn set_suffix_components(&self, components: SuffixComponents) {
        self.inner.set_suffix_components(components);
    }
    fn set_truncation(&self, truncation: Arc<dyn BarLabelTruncation>) {
        ProgressBarApi::set_truncation(&self.inner, truncation);
    }
    fn restart(&self) {
        self.inner.restart();
    }
    fn set_style(&self, style: BarStyle) {
        self.inner.set_style(style);
    }
    fn set_animating(&self, animating: bool) {
        self.inner.set_animating(animating);
    }
    fn set_suppress_rate_eta(&self, suppress: bool) {
        self.inner.set_suppress_rate_eta(suppress);
    }
}

/// The screen the seam run draws on: the real recording tracker, with the
/// `[prn]` bar wrapped so it parks at the sweep's entry.
struct BlockingPruneScreen {
    inner: RecordingProgressTracker,
    seam: Arc<PruneSeam>,
}

impl ProgressScreenApi for BlockingPruneScreen {
    fn add_bar(&self, total: u64, label: &str) -> Arc<dyn ProgressBarApi> {
        let inner = self.inner.add_bar(total, label);
        if label == "pruning [prn]" {
            Arc::new(BlockingPruneHandle {
                inner,
                seam: Arc::clone(&self.seam),
                total: AtomicU64::new(total),
                position: AtomicU64::new(0),
            })
        } else {
            Arc::new(inner)
        }
    }

    fn add_bar_with_prefix(
        &self,
        total: u64,
        prefix: &PrefixComponents,
    ) -> Arc<dyn ProgressBarApi> {
        self.add_bar(total, &prefix.display_label())
    }

    fn join(&self) {
        self.inner.join();
    }
}

/// Runs one tool sync on a dedicated thread and hands the test thread a view
/// of its recorded progress while it is parked at the prune seam.
///
/// The sync future blocks its thread inside the seam, so it cannot share the
/// test's thread or runtime; a dedicated thread with its own current-thread
/// runtime keeps the test free to observe and release it. Every cross-thread
/// wait is bounded, so a regression fails the test instead of hanging it.
pub(super) struct BlockedTailSync {
    tracker: RecordingProgressTracker,
    seam: Arc<PruneSeam>,
    done: mpsc::Receiver<Result<(), String>>,
    thread: Option<std::thread::JoinHandle<()>>,
    // The disk count of the stale entry seeded under the tools root, so a test
    // can compare the bar's growth with the tree that actually went.
    stale_tree_entries: u64,
    // Kept alive for the sync thread's whole run; the thread only holds paths.
    _workspace: mediapm_utils::temp::ManagedTempDir,
    _cache_root: mediapm_utils::temp::ManagedTempDir,
}

impl BlockedTailSync {
    /// Seeds one prune candidate, starts the sync, and returns once the sync
    /// thread is parked at the `[prn]` finalizing seam.
    pub(super) fn start() -> Self {
        Self::start_with_stale_entry(|_stale| {})
    }

    /// [`start`], with `seed` run on the stale entry directory before the sync
    /// starts: a test that needs the sweep to fail on that entry seeds the
    /// failure here, while the sync is still parked at the seam.
    pub(super) fn start_with_stale_entry(seed: impl FnOnce(&std::path::Path)) -> Self {
        let workspace = mediapm_utils::temp::output_dir().expect("workspace temp dir");
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache temp dir");
        let paths = MediaPmPaths::from_root(workspace.path());

        // One stale provisioned entry: a payload tree carrying the lock file
        // the sweep probes. Nothing holds the lock, so the sweep removes the
        // whole tree and reports every entry of it, which is what lets a test
        // pin the bar's growth to a count taken from the disk.
        let stale = paths.tools_dir.join("stale-tool@somehash");
        std::fs::create_dir_all(stale.join("payload").join("nested"))
            .expect("seed the stale payload tree");
        std::fs::write(stale.join("payload").join("nested").join("file"), b"bytes")
            .expect("seed a stale payload file");
        std::fs::write(stale.join("lock"), b"").expect("seed the stale entry's lock file");
        // Counted before the seed: a seed that makes the entry unremovable may
        // also make it unreadable, and the count is of the tree as seeded.
        let stale_tree_entries = count_entries(&stale);
        seed(&stale);

        // A manual tool in the generated document is a prune candidate: it
        // registers the `[prn]` bar whose finalizing begins the sweep.
        let mut content_map = BTreeMap::new();
        content_map.insert("linux/user_script".to_string(), "blake3:manual".to_string());
        let tool_spec = ToolSpec {
            name: "user_script".to_string(),
            runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
                payload_staging: mediapm_utils::Value::Resolved::Explicit(
                    ConfigPayloadStaging::Copy,
                ),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut doc = NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                "user_script@somehash".to_string(),
                tool_spec,
            )])),
            ..Default::default()
        };
        save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

        let tracker = RecordingProgressTracker::new();
        let seam = Arc::new(PruneSeam::new());
        let screen = BlockingPruneScreen { inner: tracker.clone(), seam: Arc::clone(&seam) };
        let cache_root_path = cache_root.path().to_path_buf();
        let (done_tx, done) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build the sync thread runtime");
            let result = runtime.block_on(async {
                let workspace_cas =
                    super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
                reconcile_desired_tools(
                    workspace_cas,
                    &paths,
                    TEST_SECRET_POLICY,
                    &BTreeMap::new(),
                    &PlatformInheritedEnvVars::default(),
                    PayloadStaging::InPlace,
                    None,
                    &MediaPmState::default(),
                    Some(cache_root_path.as_path()),
                    None,
                    &screen,
                    None,
                )
                .await
                .map(ToolSyncOutcome::into_report)
                .map(|_| ())
            });
            done_tx
                .send(result.map_err(|error| error.to_string()))
                .expect("the test still waits for the sync");
        });
        seam.wait_until_entered();
        Self {
            tracker,
            seam,
            done,
            thread: Some(thread),
            stale_tree_entries,
            _workspace: workspace,
            _cache_root: cache_root,
        }
    }

    /// The disk count of the stale tree seeded under the tools root, counting
    /// the root itself: the unit the sweep reports in.
    pub(super) fn stale_tree_entries(&self) -> u64 {
        self.stale_tree_entries
    }

    /// The recorded operations so far, with their bar identity.
    pub(super) fn recorded(&self) -> Vec<RecordedProgressOp> {
        self.tracker.recorded()
    }

    /// Releases the seam and asserts the sync finished successfully.
    pub(super) fn release_and_join(&mut self) {
        self.seam.release();
        let result = self
            .done
            .recv_timeout(SEAM_TIMEOUT)
            .expect("the sync returns once the seam is released");
        self.thread
            .take()
            .expect("the sync thread is joined once")
            .join()
            .expect("the sync thread does not panic");
        result.expect("the sync succeeds once the seam is released");
    }
}

impl Drop for BlockedTailSync {
    fn drop(&mut self) {
        // A failing assertion must not leave the sync thread parked forever.
        // The join is bounded too: `JoinHandle::join` has no timeout, so it
        // runs on a helper thread and is awaited through a channel. A sync that
        // never returns leaves a detached thread instead of hanging the test
        // process.
        self.seam.release();
        let Some(thread) = self.thread.take() else { return };
        let (joined_tx, joined) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = joined_tx.send(thread.join());
        });
        let _ = self.done.recv_timeout(SEAM_TIMEOUT);
        let _ = joined.recv_timeout(SEAM_TIMEOUT);
    }
}

/// The number of filesystem entries under `path`, counting the root itself:
/// the unit the retain sweep reports in.
fn count_entries(path: &std::path::Path) -> u64 {
    let metadata = std::fs::symlink_metadata(path).expect("entry metadata");
    if metadata.is_dir() {
        1 + std::fs::read_dir(path)
            .expect("read entry dir")
            .map(|entry| count_entries(&entry.expect("entry").path()))
            .sum::<u64>()
    } else {
        1
    }
}

/// The overall bar is Finalizing (not Success, not green) through the tail.
///
/// The tail seam parks the sync after the provisioning pool, while the prune
/// sweep is pending; at that point the overall bar has declared finalization
/// and no terminal op has run for it yet. Only after the tail returns does
/// `finish_bar_with_warnings` end it.
#[test]
fn overall_bar_is_finalizing_while_the_tail_runs() {
    let mut sync = BlockedTailSync::start();
    let recorded = sync.recorded();
    let bar_of = |label: &str| {
        recorded
            .iter()
            .find_map(|entry| match &entry.op {
                ProgressOp::AddBar { label: added, .. } if added == label => Some(entry.bar),
                _ => None,
            })
            .unwrap_or_else(|| panic!("the `{label}` bar is registered: {recorded:?}"))
    };
    let overall = bar_of("syncing tools");
    let overall_ops: Vec<&ProgressOp> =
        recorded.iter().filter(|entry| entry.bar == overall).map(|entry| &entry.op).collect();
    assert!(
        overall_ops.contains(&&ProgressOp::BeginFinalizing),
        "the overall bar declares finalization once the pool succeeds: {overall_ops:?}"
    );
    assert!(
        !overall_ops.iter().any(|op| matches!(
            op,
            ProgressOp::FinishSuccess | ProgressOp::FinishWarning | ProgressOp::FinishError
        )),
        "the tail runs under a finalizing bar, never a finished one: {overall_ops:?}"
    );

    sync.release_and_join();

    let recorded = sync.recorded();
    let overall_ops: Vec<&ProgressOp> =
        recorded.iter().filter(|entry| entry.bar == overall).map(|entry| &entry.op).collect();
    let finalize = overall_ops
        .iter()
        .position(|op| **op == ProgressOp::BeginFinalizing)
        .expect("the overall bar finalized");
    let finish = overall_ops
        .iter()
        .position(|op| **op == ProgressOp::FinishSuccess)
        .expect("the overall bar ends successfully");
    assert!(finalize < finish, "the overall bar finishes only after finalizing: {overall_ops:?}");
}

/// An expired budget ends the caller's overall row red before the phase returns.
///
/// The service opens the bar before it calls the phase, and this return is the
/// one path that does no work at all: leaving the bar active would keep a live
/// row on a screen the service then joins. The phase owns the bar, so it
/// finishes it red here, and never green.
#[tokio::test]
async fn an_expired_deadline_finishes_the_overall_bar_red() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let (tracker, overall) = RecordingProgressTracker::with_overall("syncing tools", 1);
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let Some(deadline) = PhaseDeadline::new(std::time::Duration::ZERO) else {
        panic!("a zero budget always fits an instant");
    };

    let runtime = runtime_with(
        TEST_SECRET_POLICY,
        PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        crate::config::RuntimeStepOutputConfig::default(),
    );
    let error = reconcile_desired_tools_until(
        workspace_cas,
        &paths,
        &runtime,
        &BTreeMap::new(),
        None,
        &MediaPmState::default(),
        None,
        None,
        &tracker,
        Some(Arc::new(overall.clone())),
        Some(deadline),
        crate::global::CacheTtls::default(),
    )
    .await;
    let Err(error) = error else { panic!("an expired budget must stop the phase before any work") };

    assert!(
        error.to_string().contains("exceeded its 0s budget"),
        "the expired-deadline error must be the phase timeout, got {error}"
    );
    let overall_ops: Vec<ProgressOp> = tracker
        .recorded()
        .into_iter()
        .filter(|entry| entry.bar == overall.bar())
        .map(|entry| entry.op)
        .collect();
    assert_eq!(
        overall_ops.last(),
        Some(&ProgressOp::FinishError),
        "the abandoned overall row must finish red, got {overall_ops:?}",
    );
    assert!(
        !overall_ops.contains(&ProgressOp::FinishSuccess),
        "an abandoned overall row must never finish green, got {overall_ops:?}",
    );
}

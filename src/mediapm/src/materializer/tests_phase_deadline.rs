//! Coverage for the materialization phase deadline.

use crate::SyncStep;
use crate::config::hierarchy_types::HierarchyPath;
use mediapm_utils::progress::PrefixComponents;
use mediapm_utils::progress::recording::{ProgressOp, RecordingProgressTracker};

use super::tests_common::{open_hierarchy_cas, resolvable_media_document, single_media_document};
use super::*;

/// An expired deadline writes nothing and reports itself.
///
/// The deadline is checked before any entry resolves, so the run cannot write
/// what it did not examine: no managed file is recorded and no output appears
/// under the hierarchy root. The typed error names the phase, which is what
/// the service turns into its own timeout report.
#[tokio::test]
async fn an_expired_deadline_writes_nothing() {
    let root = mediapm_utils::temp::output_dir().expect("temp dir");
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let mut state = MediaPmState::default();
    let Some(deadline) = PhaseDeadline::new(std::time::Duration::ZERO) else {
        panic!("a zero budget always fits an instant");
    };

    let result = sync_hierarchy_until(
        &paths,
        &single_media_document("src1", HierarchyPath::simple("test_file")),
        &mut state,
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        None,
        None,
        None,
        crate::child_env::default_host_inherited_env_pairs(),
        Some(deadline),
    )
    .await;

    assert!(
        matches!(result, Err(MediaPmError::PhaseTimeout { phase: SyncStep::Materialize, .. })),
        "an expired deadline reports the phase timeout: {result:?}"
    );
    assert!(state.managed_files.is_empty(), "a timed-out run records no managed file");
    assert!(
        !paths.hierarchy_root_dir.join("test_file").exists(),
        "a timed-out run writes no output"
    );
}

/// An expired deadline finishes the caller's overall row red.
///
/// The abort returns before any entry is dispatched, but the row is already
/// on screen, so it must not stay Active forever: the run ends with
/// `FinishError` and never `FinishSuccess`.
#[tokio::test]
async fn an_expired_deadline_finishes_the_overall_row_red() {
    let root = mediapm_utils::temp::output_dir().expect("temp dir");
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let mut state = MediaPmState::default();
    let Some(deadline) = PhaseDeadline::new(std::time::Duration::ZERO) else {
        panic!("a zero budget always fits an instant");
    };
    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);

    let result = sync_hierarchy_until(
        &paths,
        &single_media_document("src1", HierarchyPath::simple("test_file")),
        &mut state,
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
        Some(deadline),
    )
    .await;

    assert!(
        matches!(result, Err(MediaPmError::PhaseTimeout { phase: SyncStep::Materialize, .. })),
        "an expired deadline reports the phase timeout: {result:?}"
    );
    let ops = recording.ops();
    assert!(
        ops.contains(&ProgressOp::FinishError),
        "the aborted overall row finishes red: {ops:?}"
    );
    assert!(
        !ops.contains(&ProgressOp::FinishSuccess),
        "the aborted overall row is never green: {ops:?}"
    );
}

/// An overrun that only finishes after its entries were dispatched still
/// reports a timeout, and the caller returns before the stale sweep.
///
/// [`SlowEntryRowScreen`] holds the entry row open past the budget, so the
/// overrun is certain even on a fast machine and the recorded row is the
/// witness that the entry was dispatched rather than skipped. The seeded
/// managed path is not part of this document, so a run that reached the sweep
/// would drop it; the timeout must leave it in place. The same run without a
/// deadline then sweeps it, which is what makes the timeout assertion
/// discriminating.
#[tokio::test]
async fn an_overrun_after_dispatch_reports_the_timeout_before_the_stale_sweep() {
    let root = mediapm_utils::temp::output_dir().expect("temp dir");
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let hash = cas
        .put(bytes::Bytes::from_static(b"one dispatched entry"))
        .await
        .expect("seed the entry's content");
    let document = resolvable_media_document(&hash.to_string());
    let mut state = MediaPmState::default();
    let unvisited_path = "a path this run never visits".to_string();
    state.managed_files.insert(
        unvisited_path.clone(),
        ManagedFileRecord {
            media_id: "gone".to_string(),
            variant: "default".to_string(),
            hash: hash.to_string(),
        },
    );
    // A wide pair keeps the overrun certain on a loaded runner: the 200 ms
    // budget is a dispatch margin, long enough that the entry is always
    // dispatched before it expires (which the recorded row below asserts),
    // while the row's 1 s delay is far longer than it, so the overrun is
    // certain. It is deliberately neither tiny (a flake) nor comparable to the
    // delay (a race). The `budget_secs: 1` assertion below holds because the
    // report rounds a sub-second budget up.
    let Some(deadline) = PhaseDeadline::new(std::time::Duration::from_millis(200)) else {
        panic!("200ms always fits an instant");
    };
    let recording = RecordingProgressTracker::new();
    let screen = SlowEntryRowScreen {
        recording: recording.clone(),
        delay: std::time::Duration::from_secs(1),
        delayed: std::sync::atomic::AtomicBool::new(false),
    };

    let result = sync_hierarchy_until(
        &paths,
        &document,
        &mut state,
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(screen)),
        None,
        None,
        crate::child_env::default_host_inherited_env_pairs(),
        Some(deadline),
    )
    .await;

    let ops = recording.ops();
    assert!(
        ops.iter()
            .any(|op| matches!(op, ProgressOp::AddBar { label, .. } if label != OVERALL_LABEL)),
        "the entry row was opened, so the timeout cannot be a pre-dispatch skip: {ops:?}"
    );
    assert!(
        matches!(
            result,
            Err(MediaPmError::PhaseTimeout { phase: SyncStep::Materialize, budget_secs: 1 })
        ),
        "an overrun reports the materialize phase timeout: {result:?}"
    );
    assert!(
        state.managed_files.contains_key(&unvisited_path),
        "a timed-out run must not drop a managed path its partial view did not visit"
    );

    let control = sync_hierarchy_until(
        &paths,
        &document,
        &mut state,
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        None,
        None,
        None,
        crate::child_env::default_host_inherited_env_pairs(),
        None,
    )
    .await;
    assert!(control.is_ok(), "the deadline-free control run succeeds: {control:?}");
    assert!(
        !state.managed_files.contains_key(&unvisited_path),
        "the control run sweeps the unvisited path, so the timeout run's assertion discriminates"
    );
}

/// A screen that holds the first entry row open past the phase deadline.
///
/// The deadline is checked before an entry is dispatched and again by its
/// worker before the row opens, so with only fast work a run could not tell a
/// pre-dispatch expiry from a post-drain overrun: on a fast machine the entry
/// might even finish inside the budget. Delaying the row's creation past the
/// budget makes the overrun certain and keeps the row's `AddBar` as the
/// dispatch witness.
struct SlowEntryRowScreen {
    recording: RecordingProgressTracker,
    delay: std::time::Duration,
    delayed: std::sync::atomic::AtomicBool,
}

impl ProgressScreenApi for SlowEntryRowScreen {
    fn add_bar(&self, total: u64, label: &str) -> Arc<dyn ProgressBarApi> {
        // The overall bar is added first; only the first entry row is delayed.
        if label != OVERALL_LABEL && !self.delayed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(self.delay);
        }
        Arc::new(self.recording.add_bar(total, label))
    }

    fn add_bar_with_prefix(
        &self,
        total: u64,
        prefix: &PrefixComponents,
    ) -> Arc<dyn ProgressBarApi> {
        Arc::new(self.recording.add_bar_with_prefix(total, prefix))
    }

    fn join(&self) {
        self.recording.join();
    }
}

/// Every deadline signal stops the run; a live deadline with no signal does
/// not.
///
/// The three branches are asserted directly because the integration test can
/// only observe one of them at a time: a skipped dispatch and a worker that
/// stood down are both incomplete runs even before the clock expires.
#[test]
fn every_deadline_signal_stops_the_run() {
    let Some(live) = PhaseDeadline::new(std::time::Duration::from_secs(60)) else {
        panic!("a minute fits an instant");
    };
    let Some(expired) = PhaseDeadline::new(std::time::Duration::ZERO) else {
        panic!("a zero budget always fits an instant");
    };
    assert!(
        deadline_stopped_the_run(expired, false, false),
        "an expired deadline is a timeout with no skipped entry"
    );
    assert!(
        !deadline_stopped_the_run(live, false, false),
        "a live deadline with no stand-down is not a timeout"
    );
    assert!(deadline_stopped_the_run(live, true, false), "a skipped dispatch is a timeout");
    assert!(deadline_stopped_the_run(live, false, true), "a worker that stood down is a timeout");
}

//! Regression coverage for draining hierarchy entry workers after an error.

use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use super::*;

/// An early return leaves a sibling worker free to write after temp-root
/// teardown, so the first poll must stay pending until both workers settle.
#[tokio::test]
async fn drain_waits_for_a_blocked_sibling_after_an_error() {
    let mut join_set = tokio::task::JoinSet::new();
    let (release_sibling, sibling_released) = tokio::sync::oneshot::channel::<()>();
    let sibling_finished = Arc::new(AtomicBool::new(false));
    let sibling_flag = Arc::clone(&sibling_finished);

    join_set.spawn(async { Err(MediaPmError::Workflow("boom".to_owned())) });
    join_set.spawn(async move {
        sibling_released.await.expect("the sibling is released");
        sibling_flag.store(true, Ordering::SeqCst);
        Ok(PreparedHierarchyEntryResult {
            outcome: EntryOutcome::Notice,
            managed_files: BTreeMap::new(),
        })
    });

    tokio::task::yield_now().await;

    let mut state = MediaPmState::default();
    let mut report = MaterializeReport::default();
    let mut desired_managed_paths = BTreeSet::new();
    let mut drain = Box::pin(drain_entry_results(
        join_set,
        &mut state,
        &mut report,
        &mut desired_managed_paths,
    ));

    let first_poll: Poll<(Option<MediaPmError>, bool)> = futures_util::poll!(drain.as_mut());
    assert!(
        matches!(first_poll, Poll::Pending),
        "the drain must wait for the blocked sibling before reporting an error; got {first_poll:?}"
    );

    release_sibling.send(()).expect("the sibling is still waiting");
    let (error, deadline_skipped) = tokio::time::timeout(std::time::Duration::from_secs(5), drain)
        .await
        .expect("the drain finishes after the sibling is released");
    let error = error.expect("the completed drain returns the first error");
    assert!(!deadline_skipped, "a run with no deadline cannot stand down for one");
    assert_eq!(
        error.to_string(),
        "workflow error: boom",
        "the first worker error must survive the drain"
    );
    assert!(
        sibling_finished.load(Ordering::SeqCst),
        "the sibling must finish before the drain returns"
    );
}

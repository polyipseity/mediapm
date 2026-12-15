//! Coverage for the materialization phase deadline.

use crate::SyncStep;
use crate::config::hierarchy_types::HierarchyPath;

use super::tests_common::{open_hierarchy_cas, single_media_document};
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

/// An overrun phase is a timeout even when no entry was skipped.
///
/// Every worker may have started before the deadline and finished after it:
/// the drain then reports no skip, and only the expiry check catches the
/// overrun instead of returning success.
#[test]
fn an_expired_deadline_after_the_drain_is_a_timeout() {
    let Some(expired) = PhaseDeadline::new(std::time::Duration::ZERO) else {
        panic!("a zero budget always fits an instant");
    };
    assert!(
        deadline_stopped_the_run(expired, false, false),
        "an expired deadline is a timeout with no skipped entry"
    );

    let Some(live) = PhaseDeadline::new(std::time::Duration::from_secs(60)) else {
        panic!("a minute fits an instant");
    };
    assert!(!deadline_stopped_the_run(live, false, false), "a live deadline is not a timeout");
    assert!(deadline_stopped_the_run(live, true, false), "a skipped dispatch is a timeout");
    assert!(deadline_stopped_the_run(live, false, true), "a worker that stood down is a timeout");
}

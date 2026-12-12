//! # `--only` runs a subset of the sync phases
//!
//! A sync is three phases over one terminal: tool provisioning, managed
//! workflow execution, and hierarchy materialization. `--only` narrows that to
//! the named phases, and the guarantee is negative: an unselected phase leaves
//! no side effect behind. These tests assert that on the filesystem and on the
//! phase summaries, not only on the printed report:
//!
//! * the hierarchy path a materializing run writes stays absent,
//! * the tool phase's prune notice cannot appear when the tool phase did not
//!   run,
//! * an invalidated workflow instance stays unexecuted, so a workflow run
//!   would have shown up as executed steps.
//!
//! The no-flag default is every phase, so an empty selection and an explicit
//! three-step selection are the same run; the first test covers the empty
//! default indirectly through the reference runs below.

use std::sync::Arc;

use mediapm::{
    MaterializeStep, MediaPmError, MediaPmService, MediaRuntimeStorage, SyncLibraryOptions,
    SyncPhaseObserver, SyncProgressOverrides, SyncStep, ToolsStep, WorkflowStep,
};
use url::Url;

use crate::common::{service_with_cache, sync_library_with_test_terminal, test_progress_terminal};
use crate::int::sync_idempotency_double_run::{HIERARCHY_PATH, SOURCE_URI, seed_probe_workspace};

/// Runs a sync restricted to `steps` through the injected in-memory terminal.
///
/// The real entry point is used, not a phase method, so the gating is tested
/// where the phases are sequenced.
async fn sync_with_only(
    service: &mut MediaPmService<mediapm_cas::FileSystemCas>,
    steps: &[SyncStep],
    observer: Option<Arc<dyn SyncPhaseObserver + Send + Sync>>,
) -> Result<mediapm::SyncSummary, MediaPmError> {
    service
        .sync_library_with_progress_overrides(
            SyncLibraryOptions { steps: steps.to_vec(), observer, ..SyncLibraryOptions::default() },
            SyncProgressOverrides { terminal: Some(test_progress_terminal()), no_progress: false },
        )
        .await
}

/// `--only tools` provisions tools and stops: no workflow instance runs and
/// no hierarchy path is written.
#[tokio::test]
async fn only_tools_runs_no_workflow_and_materializes_nothing() -> Result<(), MediaPmError> {
    let (mut service, root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;
    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_probe_workspace(&mut service, &uri).await?;

    let summary = sync_with_only(&mut service, &[SyncStep::Tools], None).await?;

    assert_eq!(summary.steps, vec![SyncStep::Tools], "the selection must be carried");
    assert_eq!(summary.workflow, WorkflowStep::default(), "no workflow may run: {summary:?}");
    assert_eq!(
        summary.materialize,
        MaterializeStep::default(),
        "no path may materialize: {summary:?}"
    );
    assert!(
        !root.path().join(HIERARCHY_PATH).exists(),
        "the hierarchy path must not exist when materialization was not selected"
    );

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// `--only workflow` runs the workflow phase alone: the tool phase's prune
/// sweep cannot report, and no hierarchy path is written.
#[tokio::test]
async fn only_workflow_runs_no_tool_sync_and_materializes_nothing() -> Result<(), MediaPmError> {
    let (mut service, root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;
    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_probe_workspace(&mut service, &uri).await?;

    // Populate the generated document and the instance cache once, so the
    // workflow-only run has a managed workflow to serve and a path that a
    // materializing run would restore.
    let first = sync_library_with_test_terminal(&mut service, false).await?;
    assert!(first.workflow.executed >= 1, "the reference run must execute a step: {first:?}");
    let materialized = root.path().join(HIERARCHY_PATH);
    assert!(materialized.is_file(), "the reference run must materialize the path");
    std::fs::remove_file(&materialized).expect("remove the materialized path");

    // A stale payload directory is what makes the tool phase warn: a run that
    // skipped the tool phase cannot carry that notice.
    std::fs::create_dir_all(service.paths().tools_dir.join("stale-tool-payload"))
        .expect("an entry directory without its lock file");

    let summary = sync_with_only(&mut service, &[SyncStep::Workflow], None).await?;

    assert_eq!(summary.steps, vec![SyncStep::Workflow], "the selection must be carried");
    assert!(
        summary.workflow.cached >= 1,
        "the workflow phase must run and serve the cached instance: {summary:?}"
    );
    assert_eq!(summary.tools, ToolsStep::default(), "no tool may be synced: {summary:?}");
    assert_eq!(
        summary.materialize,
        MaterializeStep::default(),
        "no path may materialize: {summary:?}"
    );
    assert!(
        !summary
            .warnings
            .iter()
            .any(|warning| warning.contains("could not remove the tool payload directory")),
        "the tool phase did not run, so its prune notice cannot appear: {:?}",
        summary.warnings
    );
    assert!(
        !materialized.exists(),
        "the removed path must stay absent when materialization is not selected"
    );

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// `--only materialize` re-materializes existing outputs without running the
/// workflow: an invalidated step stays invalidated, so a workflow run would
/// have executed it.
#[tokio::test]
async fn only_materialize_runs_no_tools_or_workflow() -> Result<(), MediaPmError> {
    let (mut service, root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;
    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_probe_workspace(&mut service, &uri).await?;

    let first = sync_library_with_test_terminal(&mut service, false).await?;
    assert!(first.workflow.executed >= 1, "the reference run must execute a step: {first:?}");
    let materialized = root.path().join(HIERARCHY_PATH);
    assert!(materialized.is_file(), "the reference run must materialize the path");

    let media_id = mediapm::media_id_from_uri(&uri);
    let invalidation = service.invalidate_media_step_tool_calls(&media_id, 0).await?;
    assert!(invalidation.changed_instances >= 1, "the step must be invalidated: {invalidation:?}");
    std::fs::remove_file(&materialized).expect("remove the materialized path");

    std::fs::create_dir_all(service.paths().tools_dir.join("stale-tool-payload"))
        .expect("an entry directory without its lock file");

    let summary = sync_with_only(&mut service, &[SyncStep::Materialize], None).await?;

    assert_eq!(summary.steps, vec![SyncStep::Materialize], "the selection must be carried");
    assert_eq!(
        summary.workflow,
        WorkflowStep::default(),
        "the invalidated step would have executed if the workflow phase ran: {summary:?}"
    );
    assert_eq!(summary.tools, ToolsStep::default(), "no tool may be synced: {summary:?}");
    assert!(
        summary.materialize.paths >= 1,
        "the existing output must be re-materialized: {summary:?}"
    );
    assert!(materialized.is_file(), "materialization must restore the removed path");
    assert!(
        !summary
            .warnings
            .iter()
            .any(|warning| warning.contains("could not remove the tool payload directory")),
        "the tool phase did not run, so its prune notice cannot appear: {:?}",
        summary.warnings
    );

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// A repin request that leaves out the tools step is refused by the library
/// entry point, so an API caller gets the same refusal as the CLI.
///
/// The flag would have nothing to repin, and silently doing nothing is worse
/// than refusing the combination. The check lives here rather than in the
/// binary because the binary is not the only caller.
#[tokio::test]
async fn repin_tools_without_the_tools_step_is_refused() -> Result<(), MediaPmError> {
    let (mut service, _root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;

    let error = service
        .sync_library_with_progress_overrides(
            SyncLibraryOptions {
                repin_tools: true,
                steps: vec![SyncStep::Workflow],
                ..SyncLibraryOptions::default()
            },
            SyncProgressOverrides { terminal: Some(test_progress_terminal()), no_progress: false },
        )
        .await
        .expect_err("repin without the tools step must be refused");

    let message = error.to_string();
    assert!(message.contains("--repin-tools"), "the error must name the flag: {message}");
    assert!(message.contains("workflow"), "the error must name the selection: {message}");

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

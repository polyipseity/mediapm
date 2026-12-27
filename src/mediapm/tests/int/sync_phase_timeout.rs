//! # Phase budgets fail as themselves
//!
//! A sync phase that outlives the budget its caller set must stop and report
//! [`MediaPmError::PhaseTimeout`] naming that phase, not return partial work as
//! success and not surface an unrelated error. These tests set a budget that
//! cannot outlast the phase's first wait, so the timeout is the only possible
//! outcome.

use std::time::Duration;

use mediapm::{
    MediaPmError, MediaPmService, MediaRuntimeStorage, SyncLibraryOptions, SyncPhaseTimeouts,
    SyncProgressOverrides, SyncStep, ToolRequirement,
};
use mediapm_test_support::MockUpstream;
use url::Url;
use wiremock::matchers::{method, path};
use wiremock::{Mock, ResponseTemplate};

use crate::common::{service_with_cache, test_progress_terminal};
use crate::int::sync_idempotency_double_run::{SOURCE_URI, seed_probe_workspace};

/// Runs a library sync with `timeouts` through the injected in-memory terminal.
async fn sync_with_timeouts(
    service: &mut MediaPmService<mediapm_cas::FileSystemCas>,
    timeouts: SyncPhaseTimeouts,
    steps: Vec<SyncStep>,
) -> Result<mediapm::SyncSummary, MediaPmError> {
    Box::pin(service.sync_library_with_progress_overrides(
        SyncLibraryOptions { phase_timeouts: timeouts, steps, ..SyncLibraryOptions::default() },
        SyncProgressOverrides { terminal: Some(test_progress_terminal()), no_progress: false },
    ))
    .await
}

/// A tools phase that outlives its budget reports the tools phase.
#[tokio::test]
async fn the_tools_phase_reports_its_timeout() -> Result<(), MediaPmError> {
    let (mut service, _root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;

    let error = Box::pin(sync_with_timeouts(
        &mut service,
        SyncPhaseTimeouts { tools: Some(Duration::ZERO), ..SyncPhaseTimeouts::default() },
        vec![SyncStep::Tools],
    ))
    .await
    .expect_err("a zero tools budget expires during the tools phase");

    assert!(
        matches!(error, MediaPmError::PhaseTimeout { phase: SyncStep::Tools, budget_secs: 0 }),
        "the timeout names the tools phase and its budget: {error:?}"
    );
    assert_eq!(error.code(), "MPM-E012", "the timeout carries its own code: {error}");

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// A tools phase that outlives a short-but-nonzero budget while a provider
/// request is stalled reports the tools phase instead of panicking on the
/// download cache the phase still holds.
///
/// The 2 s budget is what reaches the cache open and the provisioning pool
/// before expiring -- it is far above the startup work a slow host adds, so the
/// entry check alone cannot be what expires -- while the mock upstream, which
/// accepts the request and answers only after 60 s, cannot finish inside it.
/// The zero-budget case above expires before either exists and cannot tell the
/// two paths apart.
#[tokio::test]
async fn the_tools_phase_reports_its_timeout_with_the_cache_open() -> Result<(), MediaPmError> {
    let mock = MockUpstream::start().await;
    Mock::given(method("GET"))
        .and(path("/repos/yt-dlp/yt-dlp/releases/latest"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(60)))
        .mount(mock.server())
        .await;
    let _seams = mock.all_seams(mediapm::example_isolation::env_lock());

    let mut runtime = MediaRuntimeStorage::default();
    runtime.tools.insert("yt-dlp".to_string(), ToolRequirement::default());
    let (mut service, _root, _cache) = service_with_cache(runtime).await?;

    let error = Box::pin(sync_with_timeouts(
        &mut service,
        SyncPhaseTimeouts { tools: Some(Duration::from_secs(2)), ..SyncPhaseTimeouts::default() },
        vec![SyncStep::Tools],
    ))
    .await
    .expect_err("a stalled provider outlives a 2s tools budget");

    assert!(
        matches!(error, MediaPmError::PhaseTimeout { phase: SyncStep::Tools, budget_secs: 2 }),
        "the timeout names the tools phase: {error:?}"
    );
    assert_eq!(error.code(), "MPM-E012", "the timeout carries its own code: {error}");

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// A materialize phase that outlives its budget reports the materialize phase.
///
/// The workspace holds one hierarchy entry, so the phase reaches the deadline
/// check; with no time left it returns before resolving or writing anything.
/// The materializer's own module covers the write-free half over entries that
/// would otherwise materialize.
#[tokio::test]
async fn the_materialize_phase_reports_its_timeout() -> Result<(), MediaPmError> {
    let (mut service, _root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;
    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_probe_workspace(&mut service, &uri).await?;

    let error = Box::pin(sync_with_timeouts(
        &mut service,
        SyncPhaseTimeouts { materialize: Some(Duration::ZERO), ..SyncPhaseTimeouts::default() },
        vec![SyncStep::Materialize],
    ))
    .await
    .expect_err("a zero materialize budget cannot outlast the phase");

    assert!(
        matches!(
            error,
            MediaPmError::PhaseTimeout { phase: SyncStep::Materialize, budget_secs: 0 }
        ),
        "the timeout names the materialize phase and its budget: {error:?}"
    );

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// A workflow phase that outlives its budget reports the workflow phase.
///
/// The conductor answers an expired run deadline with
/// [`mediapm_conductor::ConductorError::RunDeadlineExceeded`]; the service must
/// map that to its own phase timeout naming the workflow phase and the budget
/// the caller set, not surface the conductor error.
#[tokio::test]
async fn the_workflow_phase_reports_its_timeout() -> Result<(), MediaPmError> {
    let (mut service, _root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;
    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_probe_workspace(&mut service, &uri).await?;

    let error = Box::pin(sync_with_timeouts(
        &mut service,
        SyncPhaseTimeouts { workflow: Some(Duration::ZERO), ..SyncPhaseTimeouts::default() },
        vec![SyncStep::Tools, SyncStep::Workflow],
    ))
    .await
    .expect_err("a zero workflow budget cannot outlast the first managed workflow");

    assert!(
        matches!(error, MediaPmError::PhaseTimeout { phase: SyncStep::Workflow, budget_secs: 0 }),
        "the conductor's deadline error maps to the workflow phase timeout: {error:?}"
    );
    assert_eq!(error.code(), "MPM-E012", "the timeout carries its own code: {error:?}");

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

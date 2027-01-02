//! The fetch-notice channel: a chain member that was not found is reported even
//! when a later member served the source.
//!
//! The conductor layer detects the miss and carries it on
//! `DownloadedSources.notices` (its own test pins that). This module pins the
//! mediapm-side hop, without which the list would be dropped and a covered
//! source outage would be invisible.

use crate::output::ProgressScreen;
use mediapm_conductor::NickelDocument;
use std::collections::BTreeMap;

use super::*;

/// Applies one `Fetched` outcome for an ffmpeg payload carrying notices and
/// warnings, and returns the sync report that pass produced.
fn report_after_fetched(notices: Vec<String>, warnings: Vec<String>) -> ToolSyncReport {
    let screen = ProgressScreen::disabled();
    let bar: Arc<dyn ProgressBarApi> = Arc::new(screen.add_bar(0, "fetched"));
    let progress = OverallProgress::new(&bar);
    let entry = ProvisionEntry {
        tool_id: "ffmpeg".to_string(),
        tool_requirement: ToolRequirement::default(),
        kind: EntryKind::Explicit,
    };
    let mut generated_doc = NickelDocument::default();
    let mut report = ToolSyncReport::default();
    let mut live_state = std::collections::HashMap::new();

    let content_map = BTreeMap::from([(
        "macos/aarch64/ffmpeg".to_string(),
        format!("blake3:{}", blake3::hash(b"payload").to_hex()),
    )]);
    let os_exec_paths = BTreeMap::from([("macos".to_string(), "aarch64/ffmpeg".to_string())]);

    apply_entry_outcome(
        &entry,
        EntryOutcome::Fetched {
            tool_id: "ffmpeg".to_string(),
            payload: FetchedToolPayload {
                content_map,
                os_exec_paths,
                human_readable_version: "autobuild-2025-07-15-12-00".to_string(),
                canonical_version: "autobuild-2025-07-15-12-00+8.1.3-1".to_string(),
                resolved_tag: Some("autobuild-2025-07-15-12-00".to_string()),
                resolved_version: None,
                resolved_vcs_hash: None,
                notices,
                warnings,
            },
        },
        &mut generated_doc,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &mut report,
        &mut live_state,
        0,
        &progress,
    );
    report
}

/// A payload whose source was served by a later chain member carries the
/// candidates that were not found first; every one of them must reach the sync
/// report as an informational notice, not a warning.
#[test]
fn fetched_payload_notices_reach_the_sync_report() {
    let notice = "tool ffmpeg os macos (arch aarch64): candidate not found (HTTP 404 at \
                  https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip); \
                  served by \
                  https://repo.jellyfin.org/files/ffmpeg/macos/latest-8.x/arm64/\
                  jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz"
        .to_string();

    let report = report_after_fetched(vec![notice.clone()], Vec::new());

    assert_eq!(report.notices, vec![notice], "the fetch notice must survive the apply pass");
    assert!(
        report.warnings.is_empty(),
        "a covered candidate miss is not a warning: {:?}",
        report.warnings
    );
    assert_eq!(
        report.tools_added, 1,
        "the tool still registers: a covered chain miss is a notice, not a failure"
    );
}

/// A source served by its first candidate reports nothing.
#[test]
fn a_clean_fetch_adds_no_notices_or_warnings_to_the_report() {
    let report = report_after_fetched(Vec::new(), Vec::new());

    assert!(
        report.notices.is_empty(),
        "a first-candidate fetch is silent, got: {:?}",
        report.notices
    );
    assert!(
        report.warnings.is_empty(),
        "a first-candidate fetch is silent, got: {:?}",
        report.warnings
    );
}

//! The rows each materialization arm advances and finishes, observed through a real `sync_hierarchy`.

use crate::config::hierarchy_types::HierarchyNodeKind;
use mediapm_utils::progress::recording::{
    BarId, ProgressOp, RecordedProgressOp, RecordingProgressTracker,
};

use super::tests_common::{
    folder_and_playlist_document, open_hierarchy_cas, playlist_with_unknown_reference_document,
    zip_payload,
};

use super::*;

/// A folder's file row and a playlist row each advance once and finish on
/// success.
///
/// Both rows used to be checked by the phase tag they carried, which the
/// label no longer renders. What the tag walk was standing in for is still
/// real and is what this pins: each file row advances once when its file
/// lands and terminates on success. This drives a real `sync_hierarchy`
/// rather than bars in isolation, because the arms advance and finish deep
/// inside the folder and playlist work, and a test that reached for the bar
/// directly would pass with the arms no longer driving their rows at all.
///
/// A folder is not a row: its plain variant opens one file row, seeded with
/// the variant name. The archive case, where one row opens per member, is in
/// `a_zip_folder_variant_opens_one_row_per_member`.
#[tokio::test]
async fn a_folder_file_row_and_a_playlist_row_advance_and_terminate() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;

    let hash = cas.put(bytes::Bytes::from_static(b"folder-member-bytes")).await.unwrap();
    let document = folder_and_playlist_document(&hash.to_string());

    let mut state = MediaPmState::default();
    let conductor_state = ConductorState::new_empty();
    let generated_doc = NickelDocument::default();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 2);
    sync_hierarchy(
        &paths,
        &document,
        &mut state,
        &cas,
        &conductor_state,
        &generated_doc,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect("sync_hierarchy should succeed");

    let recorded = recording.recorded();
    for label in ["default", "playlist"] {
        let bar = bar_opened_as(&recorded, label);
        let ops = row_ops(&recorded, bar);
        assert_eq!(
            ops.iter().filter(|op| matches!(op, ProgressOp::Advance { delta: 1 })).count(),
            1,
            "the {label:?} row advances once when its arm's work returns; got {ops:?}",
        );
        assert!(
            matches!(ops.last(), Some(ProgressOp::FinishSuccess)),
            "the {label:?} row terminates on success; got {ops:?}",
        );
    }
}

/// A ZIP folder variant opens one row per member, and each row advances once.
///
/// The sibling test `folder_file_rows_share_the_media_id_and_name_their_variants`
/// builds the labels from their constructors and so pins the agreement between
/// the rows without ever opening an archive. It cannot see whether the arm takes
/// the ZIP branch at all: the branch is one `is_zip_content` call at the top of
/// the per-variant work, and a constructor-level test supplies the extracted
/// member count itself, so an arm that stopped reading ZIP content would still
/// pass it.
///
/// This one drives the whole `sync_hierarchy`, so the archive is what decides
/// the arm. What it pins: every member gets its own row (a folder is not a row
/// and a variant is not a row), each row advances exactly once and finishes on
/// success, and the members land on disk, so the extraction ran rather than a
/// bar having been opened over an archive that was never read.
#[tokio::test]
async fn a_zip_folder_variant_opens_one_row_per_member() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let members = [("cover.jpg", &b"jpeg-bytes"[..]), ("notes/liner.txt", &b"liner"[..])];
    let hash = cas
        .put(bytes::Bytes::from(zip_payload(&members)))
        .await
        .expect("the archive enters the store");

    let mut document = folder_and_playlist_document(&hash.to_string());
    document.hierarchy_list_mut().retain(|node| {
        matches!(node.kind, mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::MediaFolder))
    });

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    sync_hierarchy(
        &paths,
        &document,
        &mut MediaPmState::default(),
        &cas,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect("sync_hierarchy should succeed");

    let ops = recording.ops();
    assert_eq!(
        add_bar_seeds(&ops),
        vec![
            (1, "materializing".to_string()),
            (1, "default".to_string()),
            (1, "default".to_string()),
        ],
        "one row per member, each totalling the one file it writes; got {ops:?}",
    );
    assert_eq!(
        truncation_prefixes(&ops),
        vec![
            "materializing".to_string(),
            "src1 [default]".to_string(),
            "src1 [default]".to_string(),
        ],
        "each member row names the media id and the variant it writes; got {ops:?}",
    );

    let recorded = recording.recorded();
    let member_bars: Vec<BarId> = recorded
        .iter()
        .filter_map(|entry| match &entry.op {
            ProgressOp::AddBar { label, .. } if label == "default" => Some(entry.bar),
            _ => None,
        })
        .collect();
    assert_eq!(member_bars.len(), members.len(), "one row per member; got {recorded:?}");
    for bar in member_bars {
        let ops = row_ops(&recorded, bar);
        assert_eq!(
            ops.iter().filter(|op| matches!(op, ProgressOp::Advance { delta: 1 })).count(),
            1,
            "each member row advances once for its one file; got {ops:?}",
        );
        assert!(
            matches!(ops.last(), Some(ProgressOp::FinishSuccess)),
            "each member row terminates on success; got {ops:?}",
        );
    }

    for member in members {
        let written = root.path().join("album").join(member.0);
        assert_eq!(
            std::fs::read(&written).unwrap_or_default(),
            member.1,
            "member '{}' must land under the folder it was extracted into",
            written.display(),
        );
    }
}

fn truncation_prefixes(ops: &[ProgressOp]) -> Vec<String> {
    ops.iter()
        .filter_map(|op| match op {
            ProgressOp::SetTruncation { prefix, .. } => Some(prefix.clone()),
            _ => None,
        })
        .collect()
}

fn add_bar_seeds(ops: &[ProgressOp]) -> Vec<(u64, String)> {
    ops.iter()
        .filter_map(|op| match op {
            ProgressOp::AddBar { total, label } => Some((*total, label.clone())),
            _ => None,
        })
        .collect()
}

/// The [`BarId`] of the bar the recorder logged under `label`.
///
/// Read off the bar's own ops rather than counted, so a row keeps its
/// identity when another row is added ahead of it. A row is named by the
/// entry name it installs as its suffix; a row that never installed one falls
/// back to its `AddBar` seed, which is the variant and so cannot name one of
/// two files sharing it.
fn bar_opened_as(recorded: &[RecordedProgressOp], label: &str) -> BarId {
    recorded
        .iter()
        .find_map(|entry| match &entry.op {
            ProgressOp::SetTruncation { suffix, .. } if suffix == label => Some(entry.bar),
            _ => None,
        })
        .or_else(|| {
            recorded.iter().find_map(|entry| match &entry.op {
                ProgressOp::AddBar { label: opened, .. } if opened == label => Some(entry.bar),
                _ => None,
            })
        })
        .unwrap_or_else(|| panic!("a bar opened as '{label}'; got {recorded:?}"))
}

/// The ops one row recorded, in order.
///
/// Bar-attributed, so a sibling row's interleaved ops cannot be mistaken
/// for this row's sequence.
fn row_ops(recorded: &[RecordedProgressOp], bar: BarId) -> Vec<ProgressOp> {
    recorded.iter().filter(|entry| entry.bar == bar).map(|entry| entry.op.clone()).collect()
}

/// A media entry that writes its variant advances once and finishes on success.
///
/// The fixture this leaned on used to be a media entry with no variant
/// hash, which stops earlier and finishes as skipped; this entry carries a
/// hash the workspace can resolve, so the arm gets as far as the write.
/// The label no longer names the phases the arm walked, so what is pinned
/// is the row's progress instead: one advance when the arm's work returns,
/// then a success terminal.
///
/// The bytes come back off disk as well, so a row cannot claim a
/// successful finish that did not land.
#[tokio::test]
async fn a_written_media_entry_row_advances_and_finishes() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let payload = b"phase-sequence-bytes";
    let hash = cas.put(bytes::Bytes::from_static(payload)).await.unwrap();
    let mut document = folder_and_playlist_document(&hash.to_string());
    document.hierarchy_list_mut().retain(|node| {
        matches!(node.kind, mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media))
    });

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    sync_hierarchy(
        &paths,
        &document,
        &mut MediaPmState::default(),
        &cas,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect("a media entry holding a resolvable variant hash should write");

    let recorded = recording.recorded();
    let bar = bar_opened_as(&recorded, "song");
    let ops = row_ops(&recorded, bar);
    assert_eq!(
        ops.iter().filter(|op| matches!(op, ProgressOp::Advance { delta: 1 })).count(),
        1,
        "the song row advances once when the arm's work returns; got {ops:?}",
    );
    assert!(
        matches!(ops.last(), Some(ProgressOp::FinishSuccess)),
        "an entry whose variant landed terminates on success; got {ops:?}",
    );

    assert_eq!(
        std::fs::read(root.path().join("song")).unwrap_or_default().as_slice(),
        payload.as_slice(),
        "the row finished on success because the variant it staged landed in the library",
    );
}

/// A playlist that fails before its write ends its row with the failure marker.
///
/// The playlist arm writes at the end of its work, so an entry that fails
/// while resolving a reference has committed nothing and its row must not
/// read like a completed one. The marker the finish installs is what says
/// so in the text; before the label carried markers, this failure was
/// visible only in the `mediapm_progress_materialize` transcripts, which
/// pin what a row looks like and not that the marker is a consequence of
/// where the arm failed.
#[tokio::test]
async fn a_failed_playlist_row_carries_the_failure_marker() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
        &paths,
        &playlist_with_unknown_reference_document(),
        &mut MediaPmState::default(),
        &cas,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await;

    assert!(result.is_err(), "an unknown reference must fail the playlist: {result:?}");
    let recorded = recording.recorded();
    let bar = bar_opened_as(&recorded, "playlist");
    let ops = row_ops(&recorded, bar);
    assert!(
        matches!(ops.last(), Some(ProgressOp::FinishError)),
        "a playlist that never wrote terminates on error; got {ops:?}",
    );
    assert!(
        !ops.iter().any(|op| matches!(op, ProgressOp::FinishSuccess)),
        "a playlist that never wrote must not finish success; got {ops:?}",
    );
    assert_eq!(
        ops.iter().rev().find_map(|op| match op {
            ProgressOp::SetTruncation { prefix, .. } => Some(prefix.as_str()),
            _ => None,
        }),
        Some("\x1b[31m[F]\x1b[0m [playlist]"),
        "the failure marker must lead the row's prefix, before the synthetic variant; \
         got {ops:?}",
    );
}

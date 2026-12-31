//! The total an entry row opens with, against the advances that row makes.

use crate::config::hierarchy_types::{HierarchyNodeKind, HierarchyPath};
use crate::config::{GenericOutputVariantConfig, OutputVariantValue};
use mediapm_utils::progress::recording::{ProgressOp, RecordingProgressTracker};

use super::tests_common::{
    folder_and_playlist_document, folder_only_document, open_hierarchy_cas, single_media_document,
    write_playlist, zip_payload,
};

use super::*;

/// Runs one `sync_hierarchy` in a workspace of its own and reports the
/// total its entry row opened with beside the advances that row made.
///
/// `build` receives the hash of the CAS payload the workspace holds, so a
/// document whose materialization needs content gets a hash it can
/// resolve. The workspace is fresh because `sync_hierarchy` treats files
/// it already wrote as current, and a second run over the same tree would
/// skip the write and advance nothing.
///
/// Only one entry is on the screen, so the first bar it opens belongs to
/// that entry, and the arm advances the entry row after its work returns,
/// which puts the advance after the last bar the screen opened. Counting
/// from there keeps a member row's advances out of the total.
///
/// The overall row is handed in as a disabled handle rather than left to
/// the screen, because a screen of its own would open an overall bar in
/// the same log and advance it after the entry, which would put a second
/// advance behind the last bar on the screen.
async fn entry_row_total_and_advances(build: impl FnOnce(String) -> MediaPmDocument) -> (u64, u64) {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from_static(b"entry-row-total-bytes")).await.unwrap();
    let document = build(hash.to_string());

    let recording = RecordingProgressTracker::new();
    let _ = sync_hierarchy(
        &paths,
        &document,
        &mut MediaPmState::default(),
        &cas,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(ProgressBarHandle::disabled())),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await;

    let ops = recording.ops();
    let total = ops
        .iter()
        .find_map(|op| match op {
            ProgressOp::AddBar { total, .. } => Some(*total),
            _ => None,
        })
        .unwrap_or(0);
    let last_bar = ops.iter().rposition(|op| matches!(op, ProgressOp::AddBar { .. })).unwrap_or(0);
    let advances =
        ops[last_bar..].iter().filter(|op| matches!(op, ProgressOp::Advance { .. })).count() as u64;
    (total, advances)
}

/// An entry row's total bounds the advances that row makes.
///
/// The total was three while every arm advanced once, so a finished entry
/// read `1/3` and the fraction claimed the row had two thirds of its work
/// left. Nothing held the total to the advances, so an arm that advanced
/// zero times or twice would still have rendered a plausible fraction and
/// nothing would have said so.
///
/// A failed arm is the one case where the two differ: it declares its file
/// when the row opens and hands the declaration back when it finishes red, so
/// the total never stays above a position the run did not reach. The media
/// entry appears twice because it has two arms: one that writes its variant
/// and one that fails for want of a hash. The last case is a folder whose
/// variant name is refused, which fails before any row opens.
#[tokio::test]
async fn an_entry_row_total_is_the_number_of_advances_it_makes() {
    let media_written = entry_row_total_and_advances(|hash| {
        let mut document = folder_and_playlist_document(&hash);
        document.hierarchy_list_mut().retain(|node| node.kind_value() == HierarchyNodeKind::Media);
        document
    })
    .await;
    let media_skipped = entry_row_total_and_advances(|_| {
        single_media_document("src1", HierarchyPath::simple("song"))
    })
    .await;
    let folder = entry_row_total_and_advances(|hash| {
        let mut document = folder_and_playlist_document(&hash);
        document
            .hierarchy_list_mut()
            .retain(|node| node.kind_value() == HierarchyNodeKind::MediaFolder);
        document
    })
    .await;
    let playlist = entry_row_total_and_advances(|hash| {
        let mut document = folder_and_playlist_document(&hash);
        document.hierarchy_list_mut().retain(|node| node.kind_value() == HierarchyNodeKind::Folder);
        if let Some(playlist) = document
            .hierarchy_list_mut()
            .first_mut()
            .and_then(|folder| folder.children.as_stated_mut())
            .and_then(|children| children.first_mut())
        {
            playlist.ids = mediapm_utils::Value::Raw::Stated(Vec::new());
        }
        document
    })
    .await;
    let refused_folder = entry_row_total_and_advances(|_| {
        let mut document = single_media_document("src1", HierarchyPath::simple("album"));
        document.hierarchy_list_mut()[0].kind =
            mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::MediaFolder);
        let source = document.media_map_mut().get_mut("src1").unwrap();
        source.steps.as_stated_mut().unwrap()[0].output_variants =
            mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "..".to_string(),
                OutputVariantValue::Generic(GenericOutputVariantConfig {
                    kind: "primary".to_string(),
                    ..Default::default()
                }),
            )]));
        document
    })
    .await;

    for (case, (total, advances), expected_total, expected_advances) in [
        ("a media entry that writes its variant", media_written, 1, 1),
        ("a media entry with no hash to commit", media_skipped, 1, 0),
        ("a media folder", folder, 1, 1),
        ("a playlist", playlist, 1, 1),
        // The variant name is refused before a file exists, and a folder is
        // not a row, so nothing opens at all.
        ("a media folder whose variant name is refused", refused_folder, 0, 0),
    ] {
        assert_eq!(
            total, expected_total,
            "{case}: one row per file declares one file, and none opens when the entry fails \
             before a file exists",
        );
        assert_eq!(
            advances, expected_advances,
            "{case}: a row advances only for a file that landed; a failed row hands its \
             declaration back instead",
        );
        assert!(advances <= total, "{case}: a row never advances past its total");
    }
}

/// What one run told the overall row, read back from the recorder.
struct OverallRecord {
    /// Whether the run returned `Ok`.
    succeeded: bool,
    /// Every op the overall row received, in order.
    ops: Vec<ProgressOp>,
}

impl OverallRecord {
    /// Every total the overall row was given, in order, the opening one
    /// included.
    fn totals(&self) -> Vec<u64> {
        self.ops
            .iter()
            .filter_map(|op| match op {
                ProgressOp::AddBar { total, .. } | ProgressOp::SetTotal { total } => Some(*total),
                _ => None,
            })
            .collect()
    }

    /// Files the overall row counted finished.
    fn advanced(&self) -> u64 {
        self.ops
            .iter()
            .filter_map(|op| match op {
                ProgressOp::Advance { delta } => Some(*delta),
                _ => None,
            })
            .sum()
    }

    /// Terminal op of the overall row.
    fn finish(&self) -> Option<&ProgressOp> {
        self.ops.iter().rev().find(|op| {
            matches!(
                op,
                ProgressOp::FinishSuccess | ProgressOp::FinishWarning | ProgressOp::FinishError
            )
        })
    }
}

/// Runs one `sync_hierarchy` over `payload` stored in a fresh workspace and
/// returns the overall row's ops.
///
/// `build` receives the payload's hash, so the document names content the
/// workspace actually holds. The overall row is the caller-owned one, opened
/// with a placeholder total, which is the shape `service.rs` passes.
async fn overall_ops(
    payload: &[u8],
    build: impl FnOnce(String) -> MediaPmDocument,
) -> OverallRecord {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::copy_from_slice(payload)).await.unwrap();
    let document = build(hash.to_string());

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let overall_bar = overall.bar();
    let result = sync_hierarchy(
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
    .await;
    let ops = recording
        .recorded()
        .into_iter()
        .filter(|entry| entry.bar == overall_bar)
        .map(|entry| entry.op)
        .collect();
    OverallRecord { succeeded: result.is_ok(), ops }
}

/// Replays the overall row's ops and fails when its total ever falls behind
/// the files it counted finished.
///
/// This is the invariant the dynamic total exists for: a best-effort total may
/// lag, grow, or be given back, but a position past it would render a fraction
/// above one and an ETA for work that already happened.
fn assert_total_never_behind(record: &OverallRecord) {
    let mut total = 0u64;
    let mut position = 0u64;
    for op in &record.ops {
        match op {
            ProgressOp::AddBar { total: opened, .. } => total = *opened,
            ProgressOp::SetTotal { total: published } => total = *published,
            ProgressOp::Advance { delta } => position += delta,
            _ => {}
        }
        assert!(
            position <= total,
            "the overall position {position} passed its total {total}: {:?}",
            record.ops,
        );
    }
}

/// Asserts a successful run ended green with its total exactly its position.
fn assert_success_ends_at_its_total(record: &OverallRecord) {
    assert!(record.succeeded, "the run was expected to succeed");
    assert_total_never_behind(record);
    assert_eq!(record.finish(), Some(&ProgressOp::FinishSuccess), "ops: {:?}", record.ops);
    assert_eq!(
        record.totals().last().copied(),
        Some(record.advanced()),
        "a success must not end below its total: {:?}",
        record.ops,
    );
}

/// The overall total grows one file at a time as the mixed document's
/// media, folder member, and playlist files are written, and the run ends
/// green at exactly three.
///
/// The totals are the declarations in the order the tally serialized them:
/// each row declares its one file before writing, so the sequence is the file
/// count, never a pre-resolved folder count. The screen is the caller's and
/// exists before the first entry resolves, which is why no total precedes its
/// `AddBar`.
#[tokio::test]
async fn the_overall_total_grows_one_file_at_a_time_and_ends_at_its_position() {
    let record =
        overall_ops(b"mixed-entry-bytes", |hash| folder_and_playlist_document(&hash)).await;
    assert_success_ends_at_its_total(&record);
    assert_eq!(record.totals(), vec![1, 1, 2, 3], "ops: {:?}", record.ops);
    assert_eq!(record.advanced(), 3, "media file, folder member and playlist: {:?}", record.ops);
}

/// A ZIP folder's total grows per extracted member rather than being read off
/// the archive before the first row opens.
#[tokio::test]
async fn a_zip_folder_total_grows_per_member() {
    let members = [("cover.jpg", &b"jpeg-bytes"[..]), ("notes/liner.txt", &b"liner"[..])];
    let record = overall_ops(&zip_payload(&members), |hash| folder_only_document(&hash)).await;
    assert_success_ends_at_its_total(&record);
    let totals = record.totals();
    assert_eq!(
        totals,
        vec![1, 1, 2],
        "the opening placeholder, then one more per member declaration: {totals:?}",
    );
    assert_eq!(record.advanced(), members.len() as u64, "ops: {:?}", record.ops);
}

/// A member that cannot land gives its declaration back, so a run that
/// reports a notice still ends green at its total.
///
/// The archive asks for `cover` as a file and `cover/thumb.jpg` inside it, so
/// the nested member's directory cannot be made. That member ends without its
/// file, and the overall total has to recede with it rather than keep counting
/// a file the run never wrote.
#[tokio::test]
async fn a_blocked_member_retracts_its_declaration() {
    let record =
        overall_ops(&zip_payload(&[("cover", b"file"), ("cover/thumb.jpg", b"thumb")]), |hash| {
            folder_only_document(&hash)
        })
        .await;
    assert_success_ends_at_its_total(&record);
    let totals = record.totals();
    assert!(
        totals.windows(2).any(|pair| pair[0] > pair[1]),
        "the blocked member's declaration must be given back: {totals:?}",
    );
}

/// A failed row releases what it declared, so even a red run keeps its
/// position inside its total.
#[tokio::test]
async fn a_failed_run_keeps_its_position_inside_its_total() {
    let record =
        overall_ops(b"unused", |_| single_media_document("src1", HierarchyPath::simple("song")))
            .await;
    assert!(!record.succeeded, "a media entry with no content hash fails the run");
    assert_total_never_behind(&record);
    assert_eq!(record.finish(), Some(&ProgressOp::FinishError), "ops: {:?}", record.ops);
}

/// An empty hierarchy finishes the overall row successfully at total zero.
///
/// The caller opened the row with a placeholder; nothing was written, so the
/// placeholder is cleared rather than left above a zero position on a green
/// row.
#[tokio::test]
async fn an_empty_hierarchy_finishes_green_at_total_zero() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let overall_bar = overall.bar();
    sync_hierarchy(
        &paths,
        &MediaPmDocument::default(),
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
    .expect("an empty hierarchy is a successful run");
    let ops: Vec<ProgressOp> = recording
        .recorded()
        .into_iter()
        .filter(|entry| entry.bar == overall_bar)
        .map(|entry| entry.op)
        .collect();
    let record = OverallRecord { succeeded: true, ops };
    assert_success_ends_at_its_total(&record);
    assert_eq!(record.totals(), vec![1, 0], "ops: {:?}", record.ops);
}

/// Every child row a run opens names a variant, and the overall row exists
/// before any of them.
///
/// A row is a file, and a file has a variant: the playlist's is the synthetic
/// marker, a media row's is the selector it resolved, and a folder member's is
/// the variant it was extracted from. An empty segment would leave the row
/// naming only its path, and a trailing slash would leave it naming a folder.
#[tokio::test]
async fn every_child_row_names_a_variant() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from_static(b"variant-label-bytes")).await.unwrap();
    let document = folder_and_playlist_document(&hash.to_string());

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let overall_bar = overall.bar();
    let _ = sync_hierarchy(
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
    .await;

    let recorded = recording.recorded();
    assert!(
        matches!(
            recorded.first(),
            Some(entry) if entry.bar == overall_bar
                && matches!(&entry.op, ProgressOp::AddBar { label, .. } if label == "materializing")
        ),
        "the screen's overall row is the first bar: nothing is resolved before it opens; got \
         {recorded:?}",
    );
    let prefixes: Vec<String> = recorded
        .iter()
        .filter(|entry| entry.bar != overall_bar)
        .filter_map(|entry| match &entry.op {
            ProgressOp::SetTruncation { prefix, .. } => Some(prefix.clone()),
            _ => None,
        })
        .collect();
    assert!(!prefixes.is_empty(), "the run opened child rows: {recorded:?}");
    for prefix in prefixes {
        let plain = mediapm_utils::progress::strip_ansi(&prefix);
        assert!(!plain.ends_with('/'), "a file row must not name a folder: {prefix:?}");
        let variant = plain
            .rfind('[')
            .and_then(|start| plain[start + 1..].split_once(']').map(|(variant, _)| variant))
            .unwrap_or_else(|| panic!("a file row must carry a variant: {prefix:?}"));
        assert!(!variant.is_empty(), "a variant segment is never empty: {prefix:?}");
    }
}

/// An already-correct playlist is still one managed file, so the overall row
/// counts it exactly once.
///
/// The second run finds the playlist body the first wrote and declines to
/// rewrite it; the media entry beside it skips through its own row. Both files
/// exist, so a total of one would undercount the library, and a total of three
/// would count the playlist twice: its row already declares and advances the
/// file, which is why the already-correct return adds nothing to the tally.
#[tokio::test]
async fn an_already_correct_playlist_still_counts_its_file() {
    let mut written = write_playlist().await;
    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let overall_bar = overall.bar();
    written.resync(Some(Arc::new(recording.clone())), Some(Arc::new(overall))).await;
    let ops: Vec<ProgressOp> = recording
        .recorded()
        .into_iter()
        .filter(|entry| entry.bar == overall_bar)
        .map(|entry| entry.op)
        .collect();
    let record = OverallRecord { succeeded: true, ops };
    assert_success_ends_at_its_total(&record);
    assert_eq!(
        record.advanced(),
        2,
        "the media file and the playlist both exist: {:?}",
        record.ops
    );
    assert_eq!(
        record.totals(),
        vec![1, 1, 2],
        "the opening placeholder, the media row, and the playlist row: {:?}",
        record.ops
    );
}

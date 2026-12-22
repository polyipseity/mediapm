//! The identity an entry row renders, read off the real bar constructor.
//!
//! Rows put the media id, variant and status marker on the left and the
//! basename on the right. A row's total is the files it writes; no phase enum
//! exists to reach the row's text. These tests drive [`EntryRowBar`] through
//! a [`RecordingProgressTracker`], so what is asserted is what the screen
//! receives.

use mediapm_utils::progress::recording::{ProgressOp, RecordingProgressTracker};

use super::*;

/// The prefix installs a row's label recorded, in order.
fn rendered_prefixes(tracker: &RecordingProgressTracker) -> Vec<String> {
    tracker
        .ops()
        .iter()
        .filter_map(|op| match op {
            ProgressOp::SetTruncation { prefix, .. } => Some(prefix.clone()),
            _ => None,
        })
        .collect()
}

/// A row opens on its entry's identity and finishes with its marker on the
/// same identity.
///
/// The finish marker is the only prefix change a row makes after creation;
/// the fraction and the outcome colour carry everything else. A failed row
/// reads `[F] album-id [video]` on the left and `album` on the right, with no
/// phase tag anywhere on the install path.
#[test]
fn entry_row_opens_on_identity_and_finishes_with_its_marker() {
    let tracker = RecordingProgressTracker::new();
    let tally = FileTally::new(None);
    let bar = EntryRowBar::create(
        Some(Arc::new(tracker.clone())),
        &tally,
        "Music/album",
        "album-id",
        "video",
        1,
    );
    bar.finish("F");
    bar.finish_error();

    let ops = tracker.ops();
    assert!(
        ops.iter()
            .any(|op| matches!(op, ProgressOp::AddBar { total: 1, label } if label == "video")),
        "the seed names the variant the row writes, never a phase; got {ops:?}",
    );
    assert_eq!(
        rendered_prefixes(&tracker),
        vec!["album-id [video]".to_string(), "\x1b[31m[F]\x1b[0m album-id [video]".to_string(),],
        "a row opens on its identity and the finish puts the marker on it; got {ops:?}",
    );
}

/// A row dropped before any terminal call still reports one, as an error;
/// a row that finished keeps its own ending.
///
/// Every arm that returns through `?` after opening its row relies on this,
/// so the guard's two halves are pinned here: the abandoned row ends red, and
/// the finished row is not finished a second time.
#[test]
fn a_dropped_row_finishes_error_and_a_finished_row_is_left_alone() {
    let tracker = RecordingProgressTracker::new();
    let tally = FileTally::new(None);
    {
        let _abandoned = EntryRowBar::create(
            Some(Arc::new(tracker.clone())),
            &tally,
            "gone",
            "gone-id",
            "default",
            1,
        );
    }
    {
        let finished = EntryRowBar::create(
            Some(Arc::new(tracker.clone())),
            &tally,
            "kept",
            "kept-id",
            "default",
            1,
        );
        finished.finish_success();
    }

    let terminals: Vec<ProgressOp> = tracker
        .ops()
        .into_iter()
        .filter(|op| {
            matches!(
                op,
                ProgressOp::FinishSuccess | ProgressOp::FinishWarning | ProgressOp::FinishError
            )
        })
        .collect();
    assert_eq!(
        terminals,
        vec![ProgressOp::FinishError, ProgressOp::FinishSuccess],
        "an abandoned row ends red exactly once and a finished row is not finished again",
    );
}

/// A media row carries the variant its selector resolved from its first
/// frame.
///
/// The selector resolves inside the arm before the row opens, so there is no
/// window in which the row names only its path: a variant is what every file
/// row has, and a media row is a file row. The no-hash skip then puts `[W]`
/// on that same identity — the row names what it was writing and how it
/// ended.
#[test]
fn a_media_row_carries_its_resolved_variant() {
    let tracker = RecordingProgressTracker::new();
    let tally = FileTally::new(None);
    let bar = EntryRowBar::create(
        Some(Arc::new(tracker.clone())),
        &tally,
        "song.mkv",
        "song-id",
        "remaster",
        1,
    );
    bar.finish("W");
    bar.finish_warning();

    assert_eq!(
        rendered_prefixes(&tracker),
        vec!["song-id [remaster]".to_string(), "\x1b[33m[W]\x1b[0m song-id [remaster]".to_string(),],
        "the variant is on the row from creation, and the marker sits on it; got {ops:?}",
        ops = tracker.ops(),
    );
}

/// Two file rows of one folder share the media id and name their own variants.
///
/// A folder is not a row: every file it writes opens one, so the rows are the
/// members and the media id is what ties them to the entry they came from.
/// Both come from the real constructor the folder arm uses, recorded through
/// a [`RecordingProgressTracker`], so nothing here builds a label by hand.
#[test]
fn folder_file_rows_share_the_media_id_and_name_their_variants() {
    let tracker = RecordingProgressTracker::new();
    let tally = FileTally::new(None);
    let first = EntryRowBar::create(
        Some(Arc::new(tracker.clone())),
        &tally,
        "album/a.bin",
        "album-id",
        "links",
        1,
    );
    let second = EntryRowBar::create(
        Some(Arc::new(tracker.clone())),
        &tally,
        "album/b.bin",
        "album-id",
        "links",
        1,
    );
    first.advance(1);
    first.finish_success();
    second.advance(1);
    second.finish_success();

    let ops = tracker.ops();
    let seeds: Vec<(u64, String)> = ops
        .iter()
        .filter_map(|op| match op {
            ProgressOp::AddBar { total, label } => Some((*total, label.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        seeds,
        vec![(1, "links".to_string()), (1, "links".to_string())],
        "each row totals the one file it writes, and the seed names the variant; got {ops:?}",
    );
    assert_eq!(
        rendered_prefixes(&tracker),
        vec!["album-id [links]".to_string(), "album-id [links]".to_string()],
        "both rows carry the entry's media id and the variant they write; got {ops:?}",
    );
}

/// No label the constructor installs names a phase.
///
/// Phase tags were the screen's legibility defect and the type that backed
/// them is gone; this sweep over the constructor's installs — a folder member
/// row, and a finished media row — is what notices if a tag comes back through
/// the production path rather than through the label alone.
#[test]
fn no_row_render_carries_a_phase_tag() {
    let tracker = RecordingProgressTracker::new();
    let tally = FileTally::new(None);
    let folder_member = EntryRowBar::create(
        Some(Arc::new(tracker.clone())),
        &tally,
        "album/a.bin",
        "album-id",
        "links",
        1,
    );
    let media = EntryRowBar::create(
        Some(Arc::new(tracker.clone())),
        &tally,
        "song.mkv",
        "song-id",
        "remaster",
        1,
    );
    media.finish("W");
    media.finish_warning();
    folder_member.finish_success();

    for prefix in rendered_prefixes(&tracker) {
        for tag in ["stg", "vrf", "cmt", "wrt"] {
            assert!(!prefix.contains(tag), "phase tag {tag:?} in {prefix:?}");
        }
    }
}

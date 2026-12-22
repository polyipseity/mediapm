//! How the overall row finishes on a failed run, on a run that left a path
//! unwritten, and on a clean one.

use crate::config::hierarchy_types::HierarchyPath;
use mediapm_utils::progress::recording::{BarId, ProgressOp, RecordingProgressTracker};

use super::tests_common::{
    BLOCKED_VARIANT, FOLDER_PATH, FOLDER_VARIANT, finish_of_bar_opened_as, folder_only_document,
    folder_with_blocked_and_good_variants_document, folder_without_variants_document,
    open_hierarchy_cas, overall_finish, playlist_with_unknown_reference_document,
    resolvable_media_document, single_media_document, zip_payload,
};

use super::*;

/// The overall row finishes `FinishError` when an entry fails.
///
/// The overall handle and the per-entry rows share the op vocabulary, so an
/// unfiltered search for a finish finds whichever row emitted it first and a
/// test written that way says nothing about the overall row. Every finish
/// assertion here is therefore keyed on the [`BarId`] of the handle
/// [`RecordingProgressTracker::with_overall`] handed back.
///
/// Both halves establish the failure from the run itself before reading the
/// overall finish: each checks the returned `Err` and the entry row's own
/// `FinishError`, so an overall error cannot come from an unrelated row.
#[tokio::test]
async fn the_overall_row_finishes_error_on_a_failed_entry() {
    let failed = {
        let root = mediapm_utils::temp::output_dir().unwrap();
        let paths = MediaPmPaths::from_root(root.path());
        let cas = open_hierarchy_cas(&paths).await;
        let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);

        let result = sync_hierarchy(
            &paths,
            &playlist_with_unknown_reference_document(),
            &mut MediaPmState::default(),
            &cas,
            true,
            &ConductorState::new_empty(),
            &NickelDocument::default(),
            &crate::conductor_bridge::sync::ToolDeployments::empty(),
            Some(Arc::new(recording.clone())),
            Some(Arc::new(overall.clone())),
            None,
            crate::child_env::default_host_inherited_env_pairs(),
        )
        .await;

        assert!(result.is_err(), "the broken playlist must fail the run: {result:?}");
        assert_eq!(
            entry_finishes(&recording),
            vec![ProgressOp::FinishError],
            "the failing entry row must be the one that reports the error; got {recorded:?}",
            recorded = recording.recorded()
        );
        (recording, overall)
    };
    assert_eq!(
        overall_finish(&failed.0, &failed.1),
        Some(ProgressOp::FinishError),
        "a run with a failed entry must end the overall row as an error; got {ops:?}",
        ops = failed.0.recorded()
    );

    let missing = {
        let root = mediapm_utils::temp::output_dir().unwrap();
        let paths = MediaPmPaths::from_root(root.path());
        let cas = open_hierarchy_cas(&paths).await;
        let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);

        let result = sync_hierarchy(
            &paths,
            &single_media_document("src1", HierarchyPath::simple("test_file")),
            &mut MediaPmState::default(),
            &cas,
            true,
            &ConductorState::new_empty(),
            &NickelDocument::default(),
            &crate::conductor_bridge::sync::ToolDeployments::empty(),
            Some(Arc::new(recording.clone())),
            Some(Arc::new(overall.clone())),
            None,
            crate::child_env::default_host_inherited_env_pairs(),
        )
        .await;

        assert!(
            result.is_err(),
            "an entry with no content hash is a failure to materialize: {result:?}"
        );
        assert_eq!(
            entry_finishes(&recording),
            vec![ProgressOp::FinishError],
            "the entry row that found no content must be the one carrying the error; \
             got {ops:?}",
            ops = recording.ops()
        );
        (recording, overall)
    };
    assert_eq!(
        overall_finish(&missing.0, &missing.1),
        Some(ProgressOp::FinishError),
        "a run whose only entry had no content to write has failed, so the overall row must \
             end as an error; got {ops:?}",
        ops = missing.0.recorded()
    );
}

/// A media output already occupied by a directory fails the run, and the
/// entry row it opened carries that failure too.
///
/// The conflict is found after the media arm has opened its row, so returning
/// the error alone would leave a bar with no terminal op: the screen would
/// show an unfinished row next to a failed run.
#[tokio::test]
async fn the_media_entry_row_finishes_error_when_its_output_is_a_directory() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from_static(b"blocked-media-output")).await.unwrap();

    let occupied = paths.hierarchy_root_dir.join("song");
    tokio::fs::create_dir_all(&occupied).await.unwrap();
    let resident = occupied.join("resident.bin");
    std::fs::write(&resident, b"not ours").unwrap();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let error = sync_hierarchy(
        &paths,
        &resolvable_media_document(&hash.to_string()),
        &mut MediaPmState::default(),
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall.clone())),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect_err("a directory at a declared media output path is an error");
    assert!(
        error.to_string().contains("already a directory"),
        "the error must name the conflict: {error}"
    );
    assert_eq!(std::fs::read(&resident).unwrap(), b"not ours", "the directory must survive");
    assert_eq!(
        entry_finishes(&recording),
        vec![ProgressOp::FinishError],
        "the media row raised, so it must carry its own error finish; got {ops:?}",
        ops = recording.ops()
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishError),
        "the overall row must agree with the failed entry; got {ops:?}",
        ops = recording.recorded()
    );
}

/// A media folder whose variant path is already a directory fails the run,
/// and ends both rows as an error.
///
/// The arm used to record a notice and fall through to the folder's success
/// outcome, so a folder that wrote nothing was tallied as materialized and the
/// run finished green. [`folder_only_document`] gives the folder a single
/// variant, so the conflict is the only reason nothing was written.
#[tokio::test]
async fn the_overall_row_fails_when_a_folder_variant_path_is_a_directory() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from_static(b"blocked-folder-variant")).await.unwrap();

    let occupied = paths.hierarchy_root_dir.join(FOLDER_PATH).join(FOLDER_VARIANT);
    tokio::fs::create_dir_all(&occupied).await.unwrap();
    assert!(
        occupied.is_dir(),
        "the conflict has to be in place, or the folder arm finds a free name and writes"
    );

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let error = sync_hierarchy(
        &paths,
        &folder_only_document(&hash.to_string()),
        &mut MediaPmState::default(),
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall.clone())),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect_err("a directory at a variant path is an error");
    assert!(
        error.to_string().contains("already a directory"),
        "the error must name the conflict: {error}"
    );
    assert_eq!(
        entry_finishes(&recording),
        vec![ProgressOp::FinishError],
        "the file row that failed must carry the error; got {ops:?}",
        ops = recording.ops()
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishError),
        "a folder left short a variant has not materialized the library, so the overall row must \
         end as an error; got {ops:?}",
        ops = recording.recorded()
    );
}

/// A folder variant whose hash names bytes the store lost fails the run.
///
/// The declaration and the state agree that the variant exists, so the library
/// is supposed to hold it; only the bytes are gone. Counting that as a path the
/// workflow has not produced yet would report the same thing as a run that has
/// simply not happened, which is why the arm raises instead. Both rows still
/// finish as errors, so the screen says the same thing as the returned
/// [`MediaPmError`].
#[tokio::test]
async fn the_run_fails_when_a_folder_variant_names_bytes_the_store_lost() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let absent = Hash::from_content(b"never-stored-in-this-cas");

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
        &paths,
        &folder_only_document(&absent.to_string()),
        &mut MediaPmState::default(),
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall.clone())),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await;

    let error = result.expect_err(
        "a variant that resolved to a hash the store does not hold is a lost object, not a path \
         the workflow has not written yet",
    );
    let message = error.to_string();
    for expected in [absent.to_string(), FOLDER_VARIANT.to_string()] {
        assert!(
            message.contains(&expected),
            "the failure must name '{expected}' so the lost object can be found: {message}"
        );
    }
    assert_eq!(
        entry_finishes(&recording),
        Vec::new(),
        "a folder is not a row and the lost object fails before any file row opens, so there is \
         no entry row to carry an error; got {ops:?}",
        ops = recording.ops()
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishError),
        "a run that could not write the folder has not materialized the library, so the overall \
         row must end as an error; got {ops:?}",
        ops = recording.recorded()
    );
}

/// A ZIP variant holding nothing to extract stays a notice, and the overall
/// row finishes as a success.
///
/// The archive resolves, so the arm takes the ZIP branch, finds no file in
/// it, and records why. Nothing failed, so the run returns its report. The
/// folder directory is read back as well, because the counters alone cannot
/// tell an archive that was read and found empty from one the arm never
/// opened at all.
#[tokio::test]
async fn the_overall_row_finishes_success_when_a_zip_folder_variant_holds_no_members() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from(zip_payload(&[]))).await.unwrap();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let report = sync_hierarchy(
        &paths,
        &folder_only_document(&hash.to_string()),
        &mut MediaPmState::default(),
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall.clone())),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect("one empty archive leaves a report to read; it is not a failed run");

    assert!(
        report.notices.iter().any(|notice| notice.contains("zero extractable files")),
        "the empty archive must be reported as a notice: {report:?}"
    );
    assert_eq!(
        report.missing_paths, 0,
        "an empty archive worked and produced nothing, so no path is missing; got {report:?}"
    );
    assert_eq!(
        report.materialized_paths, 0,
        "an empty archive is not a materialized path; got {report:?}"
    );
    assert_eq!(
        report.skipped_paths, 0,
        "nothing was already on disk to decline, so this is not a normal skip; got {report:?}"
    );
    let folder = paths.hierarchy_root_dir.join(FOLDER_PATH);
    assert_eq!(
        std::fs::read_dir(&folder).unwrap().count(),
        0,
        "the archive has to have been read and found empty rather than skipped, or the counts \
         above say nothing; {} is not empty",
        folder.display()
    );
    assert_eq!(
        finish_of_bar_opened_as(&recording, FOLDER_PATH),
        None,
        "an archive with no member opens no file row, so the notice is the only report of it; \
         got {ops:?}",
        ops = recording.recorded()
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishSuccess),
        "a notice must not finish the overall row as an error; got {ops:?}",
        ops = recording.recorded()
    );
}

/// A media folder that resolves to no variants at all stays a notice, and
/// the overall row finishes as a success.
///
/// An entry with no variants runs the folder loop zero times, so the folder
/// arm writes an empty directory and records why. Nothing failed. The
/// directory is read back because the counters alone cannot tell a folder
/// that ran and found nothing to write from one never built.
#[tokio::test]
async fn the_overall_row_finishes_success_when_a_folder_resolves_to_no_variants() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let report = sync_hierarchy(
        &paths,
        &folder_without_variants_document(),
        &mut MediaPmState::default(),
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall.clone())),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect("an entry with no variants leaves a report to read; it is not a failed run");

    let folder = paths.hierarchy_root_dir.join(FOLDER_PATH);
    assert_eq!(
        std::fs::read_dir(&folder).unwrap().count(),
        0,
        "the folder arm has to have run and found nothing to write, or the counts below say \
         nothing about it; {} is not an empty directory",
        folder.display()
    );
    assert!(
        report.notices.iter().any(|notice| notice.contains("resolved to no variants")),
        "an empty resolution must be reported as a notice: {report:?}"
    );
    assert_eq!(
        report.missing_paths, 0,
        "an empty resolution worked and produced nothing, so no path is missing; got {report:?}"
    );
    assert_eq!(
        report.materialized_paths, 0,
        "a folder that wrote nothing is not a materialized path; got {report:?}"
    );
    assert_eq!(
        report.skipped_paths, 0,
        "nothing was on disk to match, so this is not an already-correct entry; got {report:?}"
    );
    assert_eq!(
        entry_finishes(&recording),
        Vec::new(),
        "a folder with no variant opens no file row, so the notice is the only report of it; \
         got {ops:?}",
        ops = recording.ops()
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishSuccess),
        "a notice must not finish the overall row as an error; got {ops:?}",
        ops = recording.recorded()
    );
}

/// A folder holding a blocked variant beside a good one fails the run.
///
/// The single-variant folder the neighbouring tests use cannot answer this:
/// it has nothing to write past the conflict. Here the good variant is
/// resolvable, so a run that ignored the conflict could pass on its file
/// alone. The occupied path is still an error.
#[tokio::test]
async fn the_overall_row_fails_when_a_folder_mixes_a_blocked_and_a_good_variant() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from_static(b"good-folder-variant")).await.unwrap();

    let occupied = paths.hierarchy_root_dir.join(FOLDER_PATH).join(BLOCKED_VARIANT);
    tokio::fs::create_dir_all(&occupied).await.unwrap();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let error = sync_hierarchy(
        &paths,
        &folder_with_blocked_and_good_variants_document(&hash.to_string()),
        &mut MediaPmState::default(),
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall.clone())),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect_err("a blocked variant among two is still an error");
    assert!(
        error.to_string().contains("already a directory"),
        "the error must name the conflict: {error}"
    );
    assert_eq!(
        entry_finishes(&recording),
        vec![ProgressOp::FinishError],
        "the file row that failed must carry the error; got {ops:?}",
        ops = recording.ops()
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishError),
        "a folder left short a variant has not materialized the library, so the overall row must \
         end as an error; got {ops:?}",
        ops = recording.recorded()
    );
}

/// A run that materializes every entry still ends the overall row as a
/// success.
///
/// The half of the error contract above that a missing path now triggers
/// needs a counterpart: if `missing_paths` were consulted for the success
/// path too, or if the error finish bled into a clean run, this would catch
/// it.
#[tokio::test]
async fn the_overall_row_finishes_success_when_every_entry_is_written() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let payload = b"every-entry-written";
    let hash = cas.put(bytes::Bytes::from_static(payload)).await.unwrap();
    let document = resolvable_media_document(&hash.to_string());

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let report = sync_hierarchy(
        &paths,
        &document,
        &mut MediaPmState::default(),
        &cas,
        true,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall.clone())),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect("an entry holding a resolvable variant hash should write");

    assert_eq!(
        report.materialized_paths, 1,
        "the entry must really have written before the overall finish is read; got {report:?}"
    );
    assert_eq!(
        report.skipped_paths, 0,
        "nothing was skipped, so the error finish has nothing to rest on; got {report:?}"
    );
    assert_eq!(
        report.missing_paths, 0,
        "every entry had content to write, so nothing is missing; got {report:?}"
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishSuccess),
        "a run that wrote every entry must end the overall row as a success; got {ops:?}",
        ops = recording.recorded()
    );
}

/// Returns the terminal op of every bar the tracker opened other than the
/// overall one, in the order the bars were added.
fn entry_finishes(tracker: &RecordingProgressTracker) -> Vec<ProgressOp> {
    tracker
        .recorded()
        .iter()
        .filter(|entry| entry.bar != BarId::Index(0))
        .filter_map(|entry| match entry.op {
            ProgressOp::FinishSuccess | ProgressOp::FinishWarning | ProgressOp::FinishError => {
                Some(entry.op.clone())
            }
            _ => None,
        })
        .collect()
}

/// A path the run left unwritten keeps the overall row red, and only after
/// finalizing.
///
/// `missing_paths` is reserved and currently zero, so a real run cannot reach
/// the branch; this drives the helper the phase calls once the sweep is done,
/// asserting the mapping that matters: a missing path never reads as success.
#[test]
fn a_missing_path_finishes_the_finalized_overall_row_red() {
    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);

    overall.begin_finalizing();
    finish_overall_after_cleanup(&overall, 1);

    let ops = recording.ops();
    assert_eq!(
        ops.last(),
        Some(&ProgressOp::FinishError),
        "an unwritten path must end the overall row red, got {ops:?}",
    );
    assert!(
        !ops.contains(&ProgressOp::FinishSuccess),
        "a run with a missing path must never finish green, got {ops:?}",
    );
}

/// A failed stale-path sweep ends the overall row red, never green.
///
/// The sweep runs after the entries drain, inside finalization, so a failure
/// there has no entry row left to carry it: the overall row is the only place
/// the run's outcome is visible. A real removal failure needs an undeletable
/// path, which the removal helpers clear (parent write bit, immutable flags),
/// so the error is injected into the helper the phase calls.
#[test]
fn a_failed_stale_sweep_finishes_the_overall_row_red() {
    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let error = MediaPmError::Workflow("stale sweep failed".to_string());

    overall.begin_finalizing();
    let returned = finish_overall_after_sweep(&overall, Err(error), 0)
        .expect_err("a failed sweep is returned to the caller");

    assert!(
        returned.to_string().contains("stale sweep failed"),
        "the sweep's own error must be the one returned, got {returned}",
    );
    let ops = recording.ops();
    assert_eq!(
        ops.last(),
        Some(&ProgressOp::FinishError),
        "a failed cleanup must end the overall row red, got {ops:?}",
    );
    assert!(
        !ops.contains(&ProgressOp::FinishSuccess),
        "a failed cleanup must never finish green, got {ops:?}",
    );
}

/// A sweep that fails inside the phase ends the overall row red, never green.
///
/// The helper test above injects the error; this one makes the sweep itself
/// fail. A stale directory the run cannot read makes the sweep's emptiness
/// check return its I/O error, so the phase has a real `Err` to wire into the
/// bar. The entry beside it writes cleanly, so a green overall row here would
/// be the phase reporting success over a failed cleanup.
///
/// Unix only: the failure is staged with a directory mode, and Windows has no
/// equivalent that blocks reading without also blocking removal.
#[cfg(unix)]
#[tokio::test]
async fn a_failed_stale_sweep_at_phase_level_finishes_the_overall_row_red() {
    use std::os::unix::fs::PermissionsExt as _;

    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let payload = b"an entry written beside an unreadable stale directory";
    let hash = cas.put(bytes::Bytes::from_static(payload)).await.unwrap();
    let document = resolvable_media_document(&hash.to_string());

    let unreadable = paths.hierarchy_root_dir.join("unreadable");
    std::fs::create_dir_all(&unreadable).unwrap();
    std::fs::write(unreadable.join("stale.txt"), b"stale").unwrap();
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
        &paths,
        &document,
        &mut MediaPmState::default(),
        &cas,
        false,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall.clone())),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await;

    // Restore before any assertion can panic and leave the root undeletable.
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o700)).unwrap();

    let error = result.expect_err("an unreadable stale directory fails the sweep");
    assert!(
        matches!(error, MediaPmError::Io { .. }),
        "the sweep's I/O error must be the one returned, got {error:?}"
    );

    let overall_ops: Vec<ProgressOp> = recording
        .recorded()
        .into_iter()
        .filter(|entry| entry.bar == overall.bar())
        .map(|entry| entry.op)
        .collect();
    assert!(
        overall_ops.contains(&ProgressOp::BeginFinalizing),
        "the sweep runs inside finalization, so the overall row must have entered it; got \
         {overall_ops:?}"
    );
    assert_eq!(
        overall_ops.last(),
        Some(&ProgressOp::FinishError),
        "a failed cleanup must end the overall row red, got {overall_ops:?}",
    );
    assert!(
        !overall_ops.contains(&ProgressOp::FinishSuccess),
        "a failed cleanup must never finish green, got {overall_ops:?}",
    );
}

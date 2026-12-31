//! Severity of the six materialization conditions that decide what a run
//! reports about a file it was asked to write.

use crate::config::hierarchy_types::HierarchyPath;
use mediapm_utils::progress::recording::{ProgressOp, RecordingProgressTracker};

use super::tests_common::{
    FOLDER_PATH, FOLDER_VARIANT, PLAYLIST_PATH, finish_of_bar_opened_as, folder_only_document,
    folder_without_variants_document, overall_finish, playlist_document, resolvable_media_document,
    single_media_document, zip_payload,
};
use super::*;

/// Runs a sync with a recording screen and keeps the result for severity
/// assertions, including the error a failed run returns.
async fn sync_with_tracker(
    paths: &MediaPmPaths,
    document: &MediaPmDocument,
    cas: &FileSystemCas,
) -> (
    Result<MaterializeReport, MediaPmError>,
    RecordingProgressTracker,
    mediapm_utils::progress::recording::RecordingTrackedHandle,
) {
    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
        paths,
        document,
        &mut MediaPmState::default(),
        cas,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall.clone())),
        None,
        super::tests_common::test_inherited_env_pairs(),
    )
    .await;
    (result, recording, overall)
}

/// A declared output with no content hash is an error, not a notice: the
/// document asked for the file, so the run cannot finish as a success.
#[tokio::test]
async fn declared_output_with_no_content_hash_is_an_error() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = super::tests_common::open_hierarchy_cas(&paths).await;
    let document = single_media_document("src1", HierarchyPath::simple("song"));

    let (result, recording, overall) = sync_with_tracker(&paths, &document, &cas).await;

    let error = result.expect_err("a declared output with no hash cannot be materialized");
    assert!(
        error.to_string().contains("no content hash"),
        "the error must name the condition so the missing output can be found: {error}"
    );
    assert!(
        recording.ops().iter().any(|op| matches!(
            op,
            ProgressOp::SetTruncation { prefix, .. }
                if prefix == "\x1b[31m[F]\x1b[0m src1 [default]"
        )),
        "the failed entry row must carry [F] in red; got {:?}",
        recording.ops()
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishError),
        "the overall row must agree with the failed entry; got {:?}",
        recording.recorded()
    );
}

/// An undecodable archive is an error at the skip check, not a silent
/// decline that leaves the write pass to discover it later.
#[test]
fn undecodable_archive_member_is_an_error() {
    let variant = ResolvedFolderVariant {
        name: "default".to_string(),
        variant_path: PathBuf::from("album/default"),
        data: b"PK\x03\x04not-an-archive".to_vec(),
        source_hash: None,
    };

    let error = expected_folder_members(&[variant], Path::new("album"), "album", "src1", &[])
        .expect_err("an undecodable member must fail the folder");
    assert!(
        error.to_string().contains("ZIP archive"),
        "the error must name the archive that failed: {error}"
    );
}

/// A member that escapes the folder is an error at the skip check as well.
#[test]
fn archive_member_escaping_destination_is_an_error() {
    let variant = ResolvedFolderVariant {
        name: "default".to_string(),
        variant_path: PathBuf::from("album/default"),
        data: zip_payload(&[("../escape.txt", b"outside")]),
        source_hash: None,
    };

    let error = expected_folder_members(&[variant], Path::new("album"), "album", "src1", &[])
        .expect_err("a member that escapes the folder must fail it");
    assert!(
        error.to_string().contains("escapes the archive root"),
        "the error must name the escaping member: {error}"
    );
}

/// A declared media output whose path is already a directory is an error:
/// removing it would delete something this run does not own.
#[tokio::test]
async fn media_output_occupied_by_a_directory_is_an_error() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = super::tests_common::open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from_static(b"media payload")).await.unwrap();
    let document = resolvable_media_document(&hash.to_string());

    let occupied = paths.hierarchy_root_dir.join("song");
    tokio::fs::create_dir_all(&occupied).await.unwrap();
    let resident = occupied.join("resident.bin");
    std::fs::write(&resident, b"not ours").unwrap();

    let (result, recording, overall) = sync_with_tracker(&paths, &document, &cas).await;

    let error = result.expect_err("a directory at a declared output path cannot be cleared");
    assert!(
        error.to_string().contains("already a directory"),
        "the error must name the conflict: {error}"
    );
    assert_eq!(std::fs::read(&resident).unwrap(), b"not ours", "the directory must survive");
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishError),
        "the overall row must agree with the failed entry; got {:?}",
        recording.recorded()
    );
}

/// A plain folder variant whose path is already a directory is an error.
#[tokio::test]
async fn folder_variant_occupied_by_a_directory_is_an_error() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = super::tests_common::open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from_static(b"folder payload")).await.unwrap();
    let document = folder_only_document(&hash.to_string());

    let occupied = paths.hierarchy_root_dir.join(FOLDER_PATH).join(FOLDER_VARIANT);
    tokio::fs::create_dir_all(&occupied).await.unwrap();
    let resident = occupied.join("resident.bin");
    std::fs::write(&resident, b"not ours").unwrap();

    let (result, _recording, _overall) = sync_with_tracker(&paths, &document, &cas).await;
    let error = result.expect_err("a directory at a variant path cannot be cleared");
    assert!(
        error.to_string().contains("already a directory"),
        "the error must name the conflict: {error}"
    );
    assert_eq!(std::fs::read(&resident).unwrap(), b"not ours", "the directory must survive");
}

/// A ZIP member whose path is already a directory is an error.
#[tokio::test]
async fn zip_member_occupied_by_a_directory_is_an_error() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = super::tests_common::open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from(zip_payload(&[("cover.bin", b"cover")]))).await.unwrap();
    let document = folder_only_document(&hash.to_string());

    let occupied = paths.hierarchy_root_dir.join(FOLDER_PATH).join("cover.bin");
    tokio::fs::create_dir_all(&occupied).await.unwrap();
    let resident = occupied.join("resident.bin");
    std::fs::write(&resident, b"not ours").unwrap();

    let (result, recording, _overall) = sync_with_tracker(&paths, &document, &cas).await;
    let error = result.expect_err("a directory at a member path cannot be cleared");
    assert!(
        error.to_string().contains("already a directory"),
        "the error must name the conflict: {error}"
    );
    assert_eq!(std::fs::read(&resident).unwrap(), b"not ours", "the directory must survive");
    assert_eq!(
        finish_of_bar_opened_as(&recording, FOLDER_VARIANT),
        Some(ProgressOp::FinishError),
        "the variant sub-row opened for the archive must end with a terminal error when a member \
         cannot be written; got {ops:?}",
        ops = recording.recorded(),
    );
}

/// A playlist whose path is already a directory is an error.
#[tokio::test]
async fn playlist_output_occupied_by_a_directory_is_an_error() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = super::tests_common::open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from_static(b"playlist reference")).await.unwrap();
    let document = playlist_document(&hash.to_string());

    let occupied = paths.hierarchy_root_dir.join(PLAYLIST_PATH);
    tokio::fs::create_dir_all(&occupied).await.unwrap();
    let resident = occupied.join("resident.bin");
    std::fs::write(&resident, b"not ours").unwrap();

    let (result, _recording, _overall) = sync_with_tracker(&paths, &document, &cas).await;
    let error = result.expect_err("a directory at a playlist path cannot be cleared");
    assert!(
        error.to_string().contains("already a directory"),
        "the error must name the conflict: {error}"
    );
    assert_eq!(std::fs::read(&resident).unwrap(), b"not ours", "the directory must survive");
}

/// A folder variant that resolved to no bytes is an error: the document
/// named a file and no source supplied it.
#[tokio::test]
async fn folder_variant_that_resolved_to_no_bytes_is_an_error() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = super::tests_common::open_hierarchy_cas(&paths).await;
    let mut document = super::tests_common::folder_only_document("unused");
    for source in document.media_map_mut().values_mut() {
        source
            .variant_hashes
            .as_stated_mut()
            .expect("test fixture seeds stated variant hashes")
            .clear();
    }

    let (result, recording, overall) = sync_with_tracker(&paths, &document, &cas).await;

    let error = result.expect_err("a folder variant with no resolved bytes cannot be written");
    assert!(
        error.to_string().contains("no local variant hashes"),
        "the error must name the missing resolution: {error}"
    );
    assert_eq!(
        finish_of_bar_opened_as(&recording, FOLDER_PATH),
        None,
        "the variant fails before a file exists, and a folder is not a row, so nothing opens to \
         carry a marker; the error is the report of it: {:?}",
        recording.ops()
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishError),
        "the overall row must agree with the failed folder; got {:?}",
        recording.recorded()
    );
}

/// A folder with no variants stays a notice: the run succeeds and says in its
/// report that nothing was written, rather than throwing the report away.
#[tokio::test]
async fn folder_with_no_variants_stays_a_notice() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = super::tests_common::open_hierarchy_cas(&paths).await;

    let (result, recording, overall) =
        sync_with_tracker(&paths, &folder_without_variants_document(), &cas).await;

    let report = result.expect("an empty result is a notice, not a failed run");
    assert!(
        report.notices.iter().any(|notice| notice.contains("resolved to no variants")),
        "the notice must say what the folder resolved to; got {:?}",
        report.notices
    );
    assert_eq!(
        report.missing_paths, 0,
        "an empty result is not a path the run failed to write; got {report:?}"
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishSuccess),
        "a notice must not finish the overall row as an error; got {:?}",
        recording.recorded()
    );
}

/// A ZIP folder variant with no extractable member stays a notice.
#[tokio::test]
async fn zip_variant_with_no_extractable_member_stays_a_notice() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = super::tests_common::open_hierarchy_cas(&paths).await;
    let hash = cas.put(bytes::Bytes::from(zip_payload(&[]))).await.unwrap();
    let document = super::tests_common::folder_only_document(&hash.to_string());

    let (result, recording, overall) = sync_with_tracker(&paths, &document, &cas).await;

    let report = result.expect("an empty archive is a notice, not a failed run");
    assert!(
        report.notices.iter().any(|notice| notice.contains("zero extractable files")),
        "the notice must say the archive held no file; got {:?}",
        report.notices
    );
    assert_eq!(
        report.missing_paths, 0,
        "an empty archive is not a path the run failed to write; got {report:?}"
    );
    assert_eq!(
        overall_finish(&recording, &overall),
        Some(ProgressOp::FinishSuccess),
        "a notice must not finish the overall row as an error; got {:?}",
        recording.recorded()
    );
}

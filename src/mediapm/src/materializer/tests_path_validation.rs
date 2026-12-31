//! Hierarchy path validation, at the sanitizer and through a real `sync_hierarchy`.

use crate::config::MediaMetadataValue;
use crate::config::hierarchy_types::HierarchyPath;
use mediapm_utils::progress::recording::{ProgressOp, RecordingProgressTracker};

use super::tests_common::{open_hierarchy_cas, single_media_document};

use super::*;

/// Builds a one-media-entry document whose source declares `metadata_key` as
/// `metadata_value`, in addition to the shape [`single_media_document`]
/// builds.
///
/// The metadata-carrying form exists because a media id is no longer a
/// legal route for unvalidated text into a path component:
/// `config::hierarchy_types::validate_media_id` rejects a separator at the
/// config boundary, so `${media.id}` can no longer reach the sanitizing
/// stage. `${media.metadata.<key>}` is the interpolation that still carries
/// text the user does not control, and therefore the one the sanitizing
/// stage must normalize.
fn single_media_document_with_metadata(
    media_id: &str,
    metadata_key: &str,
    metadata_value: &str,
    path: HierarchyPath,
) -> MediaPmDocument {
    let mut document = single_media_document(media_id, path);
    let source = document.media_map_mut().get_mut(media_id).unwrap();
    source
        .metadata
        .as_stated_mut()
        .expect("metadata stated")
        .insert(metadata_key.to_string(), MediaMetadataValue::Literal(metadata_value.to_string()));
    document
}

/// End-to-end negative control for hierarchy path validation on the
/// materializer commit path.
///
/// A statically declared `..` component survives the config-level
/// reserved-character check (`.` is not reserved), so it reaches
/// `sync_hierarchy`. Before the validation chain was wired in, the entry
/// was processed and its `hierarchy_root/..` target — one level *above*
/// the library root — was accepted, so this test fails on that tree.
///
/// The guarantee protected here: a rejected component aborts the sync
/// before any worker starts, so no staging bar is created and nothing is
/// written outside the hierarchy root.
#[tokio::test]
async fn regression_sync_hierarchy_rejects_parent_traversal_component() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;

    let document = single_media_document("src1", HierarchyPath::simple(".."));
    let mut state = MediaPmState::default();
    let conductor_state = ConductorState::new_empty();
    let generated_doc = NickelDocument::default();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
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
    .await;

    let Err(error) = result else {
        panic!(
            "sync_hierarchy accepted a '..' path component, which would commit \
                 outside the hierarchy root"
        );
    };
    assert!(
        error.to_string().contains("must not be '.' or '..'"),
        "unexpected rejection reason: {error}"
    );
    assert_eq!(
        recording.ops(),
        vec![ProgressOp::AddBar { total: 1, label: "materializing".into() }],
        "rejection must precede the overall-bar setup and every entry worker, \
             so no per-entry staging bar was ever created"
    );
}

/// End-to-end proof that the *sanitized* component — not the raw
/// interpolated one — is what the commit path uses.
///
/// A metadata value is text the user does not control (a tag, an ffprobe
/// string, an upstream title), and `${media.metadata.<key>}` interpolation
/// is how it first reaches a hierarchy path component. Before the chain was
/// wired in, the per-entry staging bar was labelled with the raw
/// `AC/DC`, i.e. the separator survived into a path component that
/// `hierarchy_root.join(...)` would split. The effective
/// `SanitizeNamesConfig` for this entry resolves to `Enabled` (the
/// flattening default), so the separator is rewritten to `_` and the commit
/// path sees `AC_DC`.
///
/// The `${media.id}` route this test originally used is no longer a case:
/// `config::hierarchy_types::validate_media_id` rejects a separator in a
/// media id at the config boundary, because an id is the user's own key and
/// splitting it between the state and the disk is an identity split rather
/// than a spelling the materializer may fix.
#[tokio::test]
async fn regression_sync_hierarchy_sanitizes_interpolated_path_component() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;

    let document = single_media_document_with_metadata(
        "src1",
        "artist",
        "AC/DC",
        HierarchyPath::simple("${media.metadata.artist}"),
    );
    let mut state = MediaPmState::default();
    let conductor_state = ConductorState::new_empty();
    let generated_doc = NickelDocument::default();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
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
    .await;

    let error = result.expect_err(
        "the entry still has no content hash, so the sync fails after sanitizing its path",
    );
    assert!(
        error.to_string().contains("library target 'AC_DC'"),
        "the failure must name the sanitized path: {error}"
    );
    assert_eq!(
        recording.ops(),
        vec![
            ProgressOp::AddBar { total: 1, label: "materializing".into() },
            ProgressOp::SetTruncation { prefix: "materializing".into(), suffix: String::new() },
            // The phase declares live work (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // The entry row declares its one file to the overall tally.
            ProgressOp::SetTotal { total: 1 },
            // The row opens on the variant its selector resolved; the selector
            // resolves before the row exists.
            ProgressOp::AddBar { total: 1, label: "default".into() },
            // The entry bar declares live work (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            ProgressOp::SetTruncation { prefix: "src1 [default]".into(), suffix: "AC_DC".into() },
            ProgressOp::SetTruncation {
                prefix: "\x1b[31m[F]\x1b[0m src1 [default]".into(),
                suffix: "AC_DC".into(),
            },
            // The failed row hands back the file it declared.
            ProgressOp::SetTotal { total: 0 },
            ProgressOp::FinishError,
            ProgressOp::FinishError,
        ],
        "the interpolated separator must be sanitized out of the committed path; the \
             failed entry ends both rows as an error because it resolved no content hash",
    );
}

/// The sanitizer returns parsed components, and the returned entry renders
/// the sanitized spelling rather than the declared one.
///
/// `sanitize_and_validate_hierarchy_paths` is the only producer of
/// `ValidatedHierarchyEntry`, so this is the seam the whole type split
/// stands on: if it returned the declared text, every read site downstream
/// would be joining an unvalidated string. A reserved character is injected
/// into the flattened entry directly, because the config boundary refuses
/// one in a declared component and the end-to-end rewriting of an
/// interpolated one is already covered by
/// `regression_sync_hierarchy_sanitizes_interpolated_path_component`.
#[test]
fn sanitize_and_validate_hierarchy_paths_returns_parsed_components() {
    let document = single_media_document("src1", HierarchyPath::simple("album"));
    let mut flattened = flatten_hierarchy_nodes_for_runtime(document.hierarchy_list()).unwrap();
    flattened[0].path_components = vec![crate::config::FlattenedPathComponent::new(
        "AC/DC".to_string(),
        crate::config::SanitizeNamesConfig::Default,
    )];

    let validated = sanitize_and_validate_hierarchy_paths(
        flattened,
        &crate::config::SanitizePathsConfig::Default,
    )
    .unwrap();
    assert_eq!(validated.len(), 1);
    assert_eq!(validated[0].relative_path_text(), "AC_DC");
}

/// The document-wide path-sanitization policy reaches the entries, so
/// `runtime.materialization.sanitize_paths` decides whether a reserved
/// character in an interpolated component is rewritten or rejected.
///
/// A declared component cannot carry a reserved character (the config
/// boundary rejects it), so the entry's path is overwritten after flattening,
/// which is the same seam an interpolated component reaches.
#[test]
fn sanitize_paths_comes_from_the_document() {
    let sanitize = |policy: crate::config::SanitizePathsConfig| {
        let mut document = single_media_document("src1", HierarchyPath::simple("album"));
        let global = policy.clone();
        document.runtime_mut().mediapm_mut().materialization.sanitize_paths =
            mediapm_utils::Value::Raw::Stated(policy);
        let mut flattened = flatten_hierarchy_nodes_for_runtime(document.hierarchy_list()).unwrap();
        flattened[0].path_components = vec![crate::config::FlattenedPathComponent::new(
            "AC/DC".to_string(),
            crate::config::SanitizeNamesConfig::Inherit,
        )];
        sanitize_and_validate_hierarchy_paths(flattened, &global)
    };

    let resolved = sanitize(crate::config::SanitizePathsConfig::Default)
        .expect("default must rewrite the separator");
    assert_eq!(resolved[0].relative_path_text(), "AC_DC");
    assert!(
        sanitize(crate::config::SanitizePathsConfig::Disabled).is_err(),
        "disabled must reject the reserved character instead of rewriting it"
    );
}

/// A component the parser refuses fails the sanitizer, and therefore the
/// whole sync, before any worker starts.
///
/// `..` is the case the config boundary deliberately lets through: it is
/// not a reserved character, so `validate_hierarchy_path_component`
/// accepts it, and the materializer is the only stage that refuses it. If
/// the split had let the unvalidated entry through, this sync would commit
/// one level above the library root.
#[test]
fn sanitize_and_validate_hierarchy_paths_rejects_parent_traversal_component() {
    let document = single_media_document("src1", HierarchyPath::simple(".."));
    let flattened = flatten_hierarchy_nodes_for_runtime(document.hierarchy_list()).unwrap();
    let err = sanitize_and_validate_hierarchy_paths(
        flattened,
        &crate::config::SanitizePathsConfig::Default,
    )
    .expect_err("a '..' component must fail the sanitizer");
    assert!(
        err.to_string().contains("must not be '.' or '..'"),
        "unexpected rejection reason: {err}"
    );
}

//! Integration proof that sanitize ownership is resolved per hierarchy path
//! component across the full flatten -> interpolate -> validate -> commit path.
//!
//! The materializer must honor the v17 per-node ownership model:
//! - a folder's explicit setting applies to the folder's own component,
//! - a leaf's `inherit` follows the effective parent/global setting,
//! - a leaf's explicit setting applies only to the leaf's own component,
//! - and a topmost `inherit` resolves against the global `sanitize_paths`
//!   policy (`default` / `false` / custom map) with no map layering.
//!
//! Reserved characters (`?`) are injected through metadata interpolation so the
//! literal config path stays valid at config-validation time and the
//! per-component sanitize policy is exercised by the materializer.

#![cfg(unix)]

use std::collections::BTreeMap;

use bytes::Bytes;
use mediapm::config::SanitizePathsConfig;
use mediapm::{
    HierarchyNode, HierarchyNodeKind, HierarchyPath, MediaMetadataValue, MediaPmDocument,
    MediaSourceSpec, PlaylistFormat, SanitizeNamesConfig, save_mediapm_document,
};

use crate::common::{seed_cas, service_at, sync_library_with_test_terminal};

const MEDIA_ID: &str = "sanitize.owner.source";
const PAYLOAD: &[u8] = b"sanitize ownership payload";

fn single_media_document(
    variant_hash: &str,
    sanitize_paths: SanitizePathsConfig,
    hierarchy: Vec<HierarchyNode>,
    metadata: BTreeMap<String, String>,
) -> MediaPmDocument {
    let mut document = MediaPmDocument {
        media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            MEDIA_ID.to_string(),
            MediaSourceSpec {
                identifiers: mediapm_utils::value::Raw::Stated(
                    mediapm::config::MediaIdentifiers::default(),
                ),
                metadata: mediapm_utils::Value::Raw::Stated(
                    metadata
                        .into_iter()
                        .map(|(key, value)| (key, MediaMetadataValue::Literal(value)))
                        .collect(),
                ),
                variant_hashes: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                    "default".to_string(),
                    variant_hash.to_string(),
                )])),
                ..MediaSourceSpec::default()
            },
        )])),
        hierarchy: mediapm_utils::Value::Raw::Stated(hierarchy),
        ..MediaPmDocument::default()
    };
    {
        let runtime = document.runtime_mut();
        if runtime.mediapm.is_missing() {
            #[allow(clippy::default_trait_access)]
            {
                runtime.mediapm = mediapm_utils::Value::Raw::Stated(Default::default());
            }
        }
        runtime
            .mediapm
            .as_stated_mut()
            .expect("runtime.mediapm stated")
            .materialization
            .sanitize_paths = mediapm_utils::Value::Raw::Stated(sanitize_paths);
    }
    document
}

fn media_leaf(path: &str, sanitize_names: SanitizeNamesConfig) -> HierarchyNode {
    HierarchyNode {
        path: mediapm_utils::Value::Raw::Stated(HierarchyPath::from(path)),
        kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media),
        id: mediapm_utils::Value::Raw::Missing,
        media_id: mediapm_utils::Value::Raw::Stated(MEDIA_ID.to_string()),
        variant: mediapm_utils::Value::Raw::Stated("default".to_string()),
        variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
        rename_files: mediapm_utils::Value::Raw::Stated(Vec::new()),
        format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
        ids: mediapm_utils::Value::Raw::Stated(Vec::new()),
        sanitize_names: mediapm_utils::Value::Raw::Stated(sanitize_names),
        children: mediapm_utils::Value::Raw::Stated(Vec::new()),
    }
}

fn folder(
    path: &str,
    sanitize_names: SanitizeNamesConfig,
    children: Vec<HierarchyNode>,
) -> HierarchyNode {
    HierarchyNode {
        path: mediapm_utils::Value::Raw::Stated(HierarchyPath::from(path)),
        kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Folder),
        id: mediapm_utils::Value::Raw::Missing,
        media_id: mediapm_utils::Value::Raw::Missing,
        variant: mediapm_utils::Value::Raw::Missing,
        variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
        rename_files: mediapm_utils::Value::Raw::Stated(Vec::new()),
        format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
        ids: mediapm_utils::Value::Raw::Stated(Vec::new()),
        sanitize_names: mediapm_utils::Value::Raw::Stated(sanitize_names),
        children: mediapm_utils::Value::Raw::Stated(children),
    }
}

async fn sync_and_read(
    label: &str,
    sanitize_paths: SanitizePathsConfig,
    hierarchy: Vec<HierarchyNode>,
    metadata: BTreeMap<String, String>,
) -> (mediapm_utils::temp::ManagedTempDir, std::path::PathBuf) {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let mut service = service_at(root.path(), None).await.expect("service");
    let hash = seed_cas(&service, Bytes::from_static(PAYLOAD), label).await.expect("seed cas");
    service
        .conductor()
        .cas()
        .ensure_blob_materialized(hash)
        .await
        .map_err(|source| {
            mediapm::MediaPmError::Workflow(format!(
                "ensure blob materialized for '{hash}': {source}"
            ))
        })
        .expect("materialize blob");

    let document = single_media_document(&hash.to_string(), sanitize_paths, hierarchy, metadata);
    save_mediapm_document(&service.paths().mediapm_ncl, &document).expect("save document");

    let summary = Box::pin(sync_library_with_test_terminal(&mut service)).await.expect("sync");
    assert!(
        summary.materialize.paths > 0,
        "{label}: expected the entry to materialize: {summary:?}"
    );

    let hierarchy_root =
        service.resolve_effective_paths().expect("effective paths").hierarchy_root_dir;
    service.shutdown().await.expect("service shutdown");
    (root, hierarchy_root)
}

async fn sync_expect_error(
    label: &str,
    sanitize_paths: SanitizePathsConfig,
    hierarchy: Vec<HierarchyNode>,
    metadata: BTreeMap<String, String>,
) -> String {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let mut service = service_at(root.path(), None).await.expect("service");
    let hash = seed_cas(&service, Bytes::from_static(PAYLOAD), label).await.expect("seed cas");
    service
        .conductor()
        .cas()
        .ensure_blob_materialized(hash)
        .await
        .map_err(|source| {
            mediapm::MediaPmError::Workflow(format!(
                "ensure blob materialized for '{hash}': {source}"
            ))
        })
        .expect("materialize blob");

    let document = single_media_document(&hash.to_string(), sanitize_paths, hierarchy, metadata);
    save_mediapm_document(&service.paths().mediapm_ncl, &document).expect("save document");

    let error =
        Box::pin(sync_library_with_test_terminal(&mut service)).await.expect_err("sync must fail");
    let message = error.to_string();
    service.shutdown().await.expect("service shutdown");
    message
}

fn assert_file(root: &std::path::Path, relative: &str, label: &str) {
    let path = root.join(relative);
    let bytes = std::fs::read(&path).unwrap_or_else(|error| {
        panic!("{label}: expected file '{}' to exist: {error}", path.display())
    });
    assert_eq!(bytes, PAYLOAD, "{label}: committed payload mismatch at {}", path.display());
}

fn assert_missing(root: &std::path::Path, relative: &str, label: &str) {
    let path = root.join(relative);
    assert!(
        !path.exists() && std::fs::symlink_metadata(&path).is_err(),
        "{label}: path '{}' must not exist",
        path.display()
    );
}

async fn assert_scenario_a_folder_false_leaf_default() {
    // Scenario A: folder explicit `false` keeps its own disabled policy while
    // leaf `"default"` sanitizes. The disabled folder keeps the reserved char
    // raw (unsanitized) and validation rejects it, proving the folder's own
    // policy was applied rather than the leaf's default. A clean folder name
    // with a default-sanitized leaf proves per-component ownership on commit.
    let err = Box::pin(sync_expect_error(
        "folder false / leaf default (disabled folder rejects reserved char)",
        SanitizePathsConfig::Default,
        vec![folder(
            "${media.metadata.folder_name}",
            SanitizeNamesConfig::Disabled,
            vec![media_leaf("trackclean.mp4", SanitizeNamesConfig::Default)],
        )],
        BTreeMap::from([("folder_name".to_string(), "Artist?Raw".to_string())]),
    ))
    .await;
    assert!(
        err.contains("Artist?Raw"),
        "scenario A: disabled folder must keep its own raw/unsanitized policy: {err}"
    );

    let (_root, hierarchy_root) = Box::pin(sync_and_read(
        "folder false / leaf default",
        SanitizePathsConfig::Default,
        vec![folder(
            "ArtistRaw",
            SanitizeNamesConfig::Disabled,
            vec![media_leaf("${media.metadata.file_name}", SanitizeNamesConfig::Default)],
        )],
        BTreeMap::from([("file_name".to_string(), "track?name.mp4".to_string())]),
    ))
    .await;
    assert_file(&hierarchy_root, "ArtistRaw/track_name.mp4", "scenario A");
    assert_missing(
        &hierarchy_root,
        "ArtistRaw/track?name.mp4",
        "scenario A leaf must be sanitized",
    );
}

async fn assert_scenario_b_folder_default_leaf_inherit() {
    // Scenario B: folder `"default"` cleans folder while leaf `"inherit"` gets
    // default (inherited from the folder's effective setting, not global).
    let (_root, hierarchy_root) = Box::pin(sync_and_read(
        "folder default / leaf inherit",
        SanitizePathsConfig::Disabled,
        vec![folder(
            "${media.metadata.folder_name}",
            SanitizeNamesConfig::Default,
            vec![media_leaf("${media.metadata.file_name}", SanitizeNamesConfig::Inherit)],
        )],
        BTreeMap::from([
            ("folder_name".to_string(), "Dir?One".to_string()),
            ("file_name".to_string(), "file?one.mp4".to_string()),
        ]),
    ))
    .await;
    assert_file(&hierarchy_root, "Dir_One/file_one.mp4", "scenario B");
    assert_missing(&hierarchy_root, "Dir?One/file?one.mp4", "scenario B raw path must not exist");
}

async fn assert_scenario_c_folder_custom_leaf_inherit() {
    // Scenario C: folder custom applies to own component and inherited leaf
    // uses the folder's effective custom map (no global merge / no builtin).
    let folder_map = BTreeMap::from([('?', '-'), ('*', '_')]);
    let (_root, hierarchy_root) = Box::pin(sync_and_read(
        "folder custom / leaf inherit",
        SanitizePathsConfig::Default,
        vec![folder(
            "${media.metadata.folder_name}",
            SanitizeNamesConfig::Custom(folder_map),
            vec![media_leaf("${media.metadata.file_name}", SanitizeNamesConfig::Inherit)],
        )],
        BTreeMap::from([
            ("folder_name".to_string(), "Dir?Two".to_string()),
            ("file_name".to_string(), "file?two.mp4".to_string()),
        ]),
    ))
    .await;
    assert_file(&hierarchy_root, "Dir-Two/file-two.mp4", "scenario C");
    assert_missing(
        &hierarchy_root,
        "Dir_Two/file_two.mp4",
        "scenario C must not fall back to builtin map",
    );
}

async fn assert_scenario_d_folder_default_leaf_custom() {
    // Scenario D: leaf custom does not affect parent folder component.
    let leaf_map = BTreeMap::from([('?', '~')]);
    let (_root, hierarchy_root) = Box::pin(sync_and_read(
        "folder default / leaf custom",
        SanitizePathsConfig::Default,
        vec![folder(
            "${media.metadata.folder_name}",
            SanitizeNamesConfig::Default,
            vec![media_leaf("${media.metadata.file_name}", SanitizeNamesConfig::Custom(leaf_map))],
        )],
        BTreeMap::from([
            ("folder_name".to_string(), "Dir?Three".to_string()),
            ("file_name".to_string(), "file?three.mp4".to_string()),
        ]),
    ))
    .await;
    assert_file(&hierarchy_root, "Dir_Three/file~three.mp4", "scenario D");
    assert_missing(
        &hierarchy_root,
        "Dir~Three/file~three.mp4",
        "scenario D leaf custom must not affect parent",
    );
    assert_missing(
        &hierarchy_root,
        "Dir_Three/file_three.mp4",
        "scenario D parent default must not affect leaf custom",
    );
}

async fn assert_scenario_e_topmost_inherit_uses_global() {
    // Scenario E: topmost `"inherit"` uses global paths setting (default).
    let (_root, hierarchy_root) = Box::pin(sync_and_read(
        "topmost inherit / global default",
        SanitizePathsConfig::Default,
        vec![media_leaf("${media.metadata.file_name}", SanitizeNamesConfig::Inherit)],
        BTreeMap::from([("file_name".to_string(), "file?gdefault.mp4".to_string())]),
    ))
    .await;
    assert_file(&hierarchy_root, "file_gdefault.mp4", "scenario E default");
    assert_missing(&hierarchy_root, "file?gdefault.mp4", "scenario E default raw must not exist");

    // Scenario E: topmost `"inherit"` uses global paths setting (false).
    // With global disabled, a reserved char is kept raw (unsanitized) and then
    // rejected by validation, proving inherit resolved to global false.
    let err = Box::pin(sync_expect_error(
        "topmost inherit / global false",
        SanitizePathsConfig::Disabled,
        vec![media_leaf("${media.metadata.file_name}", SanitizeNamesConfig::Inherit)],
        BTreeMap::from([("file_name".to_string(), "file?gfalse.mp4".to_string())]),
    ))
    .await;
    assert!(
        err.contains("file?gfalse.mp4") || err.contains("reserved character"),
        "scenario E false: inherit must follow global disabled (reject, not sanitize): {err}"
    );

    // Scenario E: topmost `"inherit"` uses global paths setting (custom map,
    // no builtin layering).
    let global_map = BTreeMap::from([('?', '=')]);
    let (_root, hierarchy_root) = Box::pin(sync_and_read(
        "topmost inherit / global custom",
        SanitizePathsConfig::Custom(global_map),
        vec![media_leaf("${media.metadata.file_name}", SanitizeNamesConfig::Inherit)],
        BTreeMap::from([("file_name".to_string(), "file?gcustom.mp4".to_string())]),
    ))
    .await;
    assert_file(&hierarchy_root, "file=gcustom.mp4", "scenario E custom");
    assert_missing(
        &hierarchy_root,
        "file_gcustom.mp4",
        "scenario E custom must not use builtin map",
    );
}

#[tokio::test]
async fn sync_hierarchy_applies_per_component_sanitize_ownership() {
    Box::pin(assert_scenario_a_folder_false_leaf_default()).await;
    Box::pin(assert_scenario_b_folder_default_leaf_inherit()).await;
    Box::pin(assert_scenario_c_folder_custom_leaf_inherit()).await;
    Box::pin(assert_scenario_d_folder_default_leaf_custom()).await;
    Box::pin(assert_scenario_e_topmost_inherit_uses_global()).await;
}

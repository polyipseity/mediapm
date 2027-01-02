//! Integration tests verifying the all-platform download architecture.
//!
//! A tool sync provisions payloads for **every** supported OS, not only for
//! the host it runs on, because the generated conductor document is shared
//! across platforms: a tool that resolved one slot produces a command selector
//! with no branch for the others. [`assert_every_managed_tool_covers_every_os`]
//! is that contract, and the test in this module runs it against a mock
//! upstream that answers all four hosts.
//!
//! The stub upstream this module mounts lives in [`crate::common::stub_upstream`],
//! shared with the `tool_sync` modules so two tests cannot disagree about the
//! upstream's shape.
//!
//! The test drives the provider seams, which every debug build reads, so it
//! runs in every gate with no feature to pass.

use std::collections::{BTreeMap, BTreeSet};

use crate::common::stub_upstream::mock_all_managed_tools;
use crate::common::{
    install_stub_tool_payload_generator, read_generated_doc, service_with_cache,
    test_sync_progress_overrides,
};
use mediapm::{MediaPmService, MediaRuntimeStorage};
use mediapm_conductor::{NickelDocument, ToolKindSpec, ToolSpec};

/// The OS labels every managed tool's payload set must cover.
///
/// Order is fixed so the failure message names the slots in a stable order.
const MANAGED_OS_SLOTS: [&str; 3] = ["linux", "macos", "windows"];

/// Upstream-downloaded managed tools that must carry a payload for every OS slot.
const DOWNLOADED_TOOLS: [&str; 5] = ["yt-dlp", "ffmpeg", "deno", "rsgain", "sd"];

/// Media-tool builtins provisioned as self-binary payload tools (R43).
const SELF_PAYLOAD_TOOLS: [&str; 2] = ["media-tagger", "media-tag-edit"];

/// Content-map key prefix marking an inlined same-step dependency payload.
///
/// Inlining nests a dependency's own payload map under `deps/<tool_id>/`, so
/// those keys belong to the dependency's OS slots and not to the requester's.
const INLINED_DEP_PREFIX: &str = "deps/";

/// Declares every managed tool at `latest`.
fn all_managed_tools_storage() -> MediaRuntimeStorage {
    let mut storage = MediaRuntimeStorage::default();
    for tool_id in DOWNLOADED_TOOLS.into_iter().chain(SELF_PAYLOAD_TOOLS) {
        storage.tools.insert(tool_id.to_string(), tool_requirement());
    }
    storage
}

/// Builds one `latest` tool requirement with the schema's own defaults.
fn tool_requirement() -> mediapm::ToolRequirement {
    serde_json::from_value(serde_json::json!({}))
        .expect("a bare tool requirement resolves from schema defaults")
}

/// Finds the active spec for one managed tool.
fn active_tool_spec<'a>(doc: &'a NickelDocument, tool_id: &str) -> &'a ToolSpec {
    let managed_prefix = format!("mediapm.tools.{tool_id}@");
    let legacy_prefix = format!("{tool_id}@");
    doc.tools
        .value()
        .iter()
        .find(|(key, spec)| {
            !spec.runtime.value().content_map.value().is_empty()
                && (spec.name == tool_id
                    || key.as_str() == tool_id
                    || key.starts_with(&managed_prefix)
                    || key.starts_with(&legacy_prefix))
        })
        .map_or_else(
            || {
                let names: Vec<String> = doc.tools.value().keys().cloned().collect();
                panic!(
                    "tool {tool_id}: no generated spec carries a payload (document holds {names:?})"
                )
            },
            |(_, spec)| spec,
        )
}

/// Asserts every downloaded managed tool provisioned a payload for every OS slot.
fn assert_every_downloaded_tool_covers_every_os(doc: &NickelDocument) {
    for tool_id in DOWNLOADED_TOOLS {
        let spec = active_tool_spec(doc, tool_id);
        let content_map = spec.runtime.value().content_map.value();

        let mut hashes_by_os: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for os in MANAGED_OS_SLOTS {
            let prefix = format!("{os}/");
            let hashes: BTreeSet<&str> = content_map
                .iter()
                .filter(|(key, _)| !key.starts_with(INLINED_DEP_PREFIX) && key.starts_with(&prefix))
                .map(|(_, hash)| hash.as_str())
                .collect();
            assert!(
                !hashes.is_empty(),
                "tool {tool_id}: no payload for the {os} OS slot; content-map keys are {:?}",
                content_map.keys().collect::<Vec<_>>(),
            );
            hashes_by_os.insert(os, hashes);
        }

        for (first, second) in [("linux", "macos"), ("linux", "windows"), ("macos", "windows")] {
            let shared: Vec<&str> =
                hashes_by_os[first].intersection(&hashes_by_os[second]).copied().collect();
            assert!(
                shared.is_empty(),
                "tool {tool_id}: the {first} and {second} slots carry the same payload {shared:?}",
            );
        }
        let ToolKindSpec::Executable { command, .. } = &spec.kind else {
            panic!("tool {tool_id}: a managed tool must carry an executable command");
        };
        assert!(
            !command.is_empty() && !command[0].is_empty(),
            "tool {tool_id}: the command must name an executable",
        );
        for os in MANAGED_OS_SLOTS {
            assert!(
                command[0].contains(&format!("{os}/")),
                "tool {tool_id}: the command selector names no {os} slot: {}",
                command[0],
            );
        }
    }
}

/// Asserts self-payload media-tool builtins are provisioned as executable payload tools.
fn assert_self_payload_tools_have_payload(doc: &NickelDocument) {
    for tool_id in SELF_PAYLOAD_TOOLS {
        let spec = active_tool_spec(doc, tool_id);
        assert!(
            !spec.runtime.value().content_map.value().is_empty(),
            "tool {tool_id}: self payload must not be empty"
        );
        for os in MANAGED_OS_SLOTS {
            let prefix = format!("{os}/");
            assert!(
                spec.runtime.value().content_map.value().keys().any(|key| key.starts_with(&prefix)),
                "tool {tool_id}: self payload missing {os} content_map key; keys are {:?}",
                spec.runtime.value().content_map.value().keys().collect::<Vec<_>>(),
            );
        }
        let ToolKindSpec::Executable { command, .. } = &spec.kind else {
            panic!("tool {tool_id}: self payload tool must be executable");
        };
        assert!(!command.is_empty(), "tool {tool_id}: command must not be empty");
        for os in MANAGED_OS_SLOTS {
            assert!(
                command[0].contains(&format!("{os}/")),
                "tool {tool_id}: self payload command selector names no {os} slot: {}",
                command[0],
            );
        }
    }
}

/// A full sync provisions downloaded tools for every OS slot and provisions
/// self-payload media-tool builtins as executable payload tools.
#[tokio::test]
async fn every_managed_tool_provisions_a_payload_for_every_os_slot()
-> Result<(), mediapm::MediaPmError> {
    let (_mock, _seams) = mock_all_managed_tools().await;

    // `service_with_cache` points the runtime at hermetic self-binary fixtures
    // for the self-payload tools to resolve.
    let (mut service, _root, _cache_root) = service_with_cache(all_managed_tools_storage()).await?;
    let sync_result = service
        .sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides())
        .await;

    sync_result?;
    let doc = read_generated_doc(&service);
    assert_every_downloaded_tool_covers_every_os(&doc);
    assert_self_payload_tools_have_payload(&doc);
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// A runtime generator alone provisions the self-binary payload, with no
/// self-binary env hook in play.
#[tokio::test]
async fn runtime_generator_provisions_builtin_payload() -> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache tempdir");
    let mut storage = MediaRuntimeStorage {
        user_cache_dir_override: Some(cache_root.path().to_path_buf()),
        user_config_dir_override: Some(cache_root.path().join("user-config")),
        ..MediaRuntimeStorage::default()
    };
    install_stub_tool_payload_generator(&mut storage);
    storage.tools.insert("media-tagger".to_string(), tool_requirement());

    let mut service =
        MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), storage).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;

    let doc = read_generated_doc(&service);
    let spec = active_tool_spec(&doc, "media-tagger");
    assert!(
        !spec.runtime.value().content_map.value().is_empty(),
        "the runtime generator must provision the builtin payload",
    );
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Metadata-only upstream routes (no payload download routes) are enough when the stub
/// generator supplies builtin payload bytes.
#[tokio::test]
async fn examples_provision_builtin_payloads_without_network_payload_mounts()
-> Result<(), mediapm::MediaPmError> {
    let (_mock, _seams) = mock_all_managed_tools().await;
    let mut storage = all_managed_tools_storage();
    storage.tools.retain(|id, _| id == "media-tagger");
    let (mut service, _root, _cache_root) = service_with_cache(storage).await?;

    service
        .sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides())
        .await?;

    let doc = read_generated_doc(&service);
    let spec = active_tool_spec(&doc, "media-tagger");
    assert!(
        !spec.runtime.value().content_map.value().is_empty(),
        "builtin payload must provision through the generator when payload download routes are absent",
    );
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

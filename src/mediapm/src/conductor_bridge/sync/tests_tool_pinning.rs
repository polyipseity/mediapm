//! Focused tests for R38-R41 tool naming/pinning.

#![expect(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "test assertions use infallible patterns for clarity"
)]

use std::collections::BTreeMap;

use mediapm_conductor::config::ToolKindSpec;
use mediapm_conductor::{NickelDocument, ToolRuntime, ToolSpec};
use mediapm_utils::Timestamp;

use super::deployments::ToolDeployments;
use super::{
    content_map_hash, find_active_tool_spec, managed_tool_key, managed_tool_logical_id,
    stamp_preset_policy,
};
use crate::config::ToolRegistryEntry;

fn spec(name: &str, content_map_entries: &[(&str, &str)]) -> ToolSpec {
    ToolSpec {
        kind: ToolKindSpec::Executable {
            command: vec![name.to_string()],
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: name.to_string(),
        version: None,
        inputs: BTreeMap::new(),
        default_inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
        runtime: ToolRuntime {
            content_map: content_map_entries
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            ..ToolRuntime::default()
        },
    }
}

fn doc_with_tools(entries: Vec<(&str, ToolSpec)>) -> NickelDocument {
    let mut tools = BTreeMap::new();
    for (key, spec) in entries {
        tools.insert(key.to_string(), spec);
    }
    NickelDocument { tools, ..NickelDocument::default() }
}

fn record(tool_id: &str, content_map_hash: &str, deployed_at_nanos: u64) -> ToolRegistryEntry {
    ToolRegistryEntry {
        tool_id: tool_id.to_string(),
        version: String::new(),
        canonical_version: String::new(),
        content_map_hash: content_map_hash.to_string(),
        deployed_at: Timestamp::from_unix_nanos(deployed_at_nanos),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    }
}

#[test]
fn managed_tool_key_is_namespaced_and_carries_hash() {
    assert_eq!(managed_tool_key("ffmpeg", "blake3:abc"), "mediapm.tools.ffmpeg@blake3:abc");
    assert_eq!(managed_tool_key("ffmpeg", ""), "mediapm.tools.ffmpeg");
}

#[test]
fn managed_tool_logical_id_accepts_prefixed_and_legacy_forms() {
    assert_eq!(managed_tool_logical_id("mediapm.tools.ffmpeg@blake3:abc"), "ffmpeg");
    assert_eq!(managed_tool_logical_id("mediapm.tools.ffmpeg"), "ffmpeg");
    assert_eq!(managed_tool_logical_id("ffmpeg@blake3:abc"), "ffmpeg");
    assert_eq!(managed_tool_logical_id("ffmpeg"), "ffmpeg");
    // Conductor builtin ids use `@` for their own versioning and must not be
    // collapsed to their base name.
    assert_eq!(managed_tool_logical_id("import@v1"), "import@v1");
}

#[test]
fn find_active_tool_spec_resolves_prefixed_active_key() {
    let mut map = BTreeMap::new();
    map.insert("bin/ffmpeg".to_string(), "h1".to_string());
    let hash = content_map_hash(&map);
    let key = managed_tool_key("ffmpeg", &hash);
    let mut s = spec(&key, &[("bin/ffmpeg", "h1")]);
    s.name = key.clone();
    let doc = doc_with_tools(vec![(&key, s)]);
    let deployments = ToolDeployments::from_records(&[record("ffmpeg", &hash, 1)]);
    let (found_key, found) = find_active_tool_spec(&doc, &deployments, "ffmpeg")
        .expect("prefixed active spec must resolve");
    assert_eq!(found_key, &key);
    assert_eq!(found.name, key);
}

#[test]
fn stamp_preset_policy_does_not_rekey_a_legacy_tool_when_inputs_unchanged() {
    // A legacy unprefixed key should still receive preset policy stamping.
    let mut doc = doc_with_tools(vec![("ffmpeg@oldhash", spec("ffmpeg", &[("bin/ffmpeg", "h1")]))]);
    let deployments = ToolDeployments::from_records(&[record("ffmpeg", "oldhash", 1)]);
    // Should not panic and should not rename the key.
    stamp_preset_policy(&mut doc, &deployments, "ffmpeg@oldhash", 16, 64);
    assert!(doc.tools.contains_key("ffmpeg@oldhash"));
    // The entry is still present and was stamped (impure/max_retries come from preset).
    let entry = &doc.tools["ffmpeg@oldhash"];
    assert_eq!(entry.name, "ffmpeg");
}

#[test]
fn stamp_preset_policy_stamps_prefixed_key() {
    let mut map = BTreeMap::new();
    map.insert("bin/ffmpeg".to_string(), "h1".to_string());
    let hash = content_map_hash(&map);
    let key = managed_tool_key("ffmpeg", &hash);
    let mut s = spec(&key, &[("bin/ffmpeg", "h1")]);
    s.name = key.clone();
    let mut doc = doc_with_tools(vec![(&key, s)]);
    let deployments = ToolDeployments::from_records(&[record("ffmpeg", &hash, 1)]);
    stamp_preset_policy(&mut doc, &deployments, &key, 16, 64);
    let entry = &doc.tools[&key];
    // Key/name unchanged - policy stamped in place, not rekeyed.
    assert_eq!(entry.name, key);
    assert!(doc.tools.contains_key(&key));
    // The ffmpeg preset stamps runtime policy; the prefixed key must be the
    // one that receives it (regression: bare-id split missed mediapm.tools.*).
    let limits = crate::conductor_bridge::tool_runtime::resolve_ffmpeg_slot_limits(16, 64);
    let expected = crate::conductor_bridge::tool_runtime::build_tool_spec(
        "ffmpeg",
        BTreeMap::new(),
        &BTreeMap::new(),
        limits,
    )
    .runtime();
    assert_eq!(entry.runtime.impure, expected.impure);
    assert_eq!(entry.runtime.max_retries, expected.max_retries);
    assert_eq!(entry.runtime.max_concurrent_calls, expected.max_concurrent_calls);
}

#[test]
fn generated_doc_files_every_mediapm_tool_under_the_reserved_namespace() {
    // Every mediapm-managed tool key is in mediapm.tools.<logical>@<hash>.
    let mut ffmpeg_map = BTreeMap::new();
    ffmpeg_map.insert("bin/ffmpeg".to_string(), "h-ff".to_string());
    let ffmpeg_hash = content_map_hash(&ffmpeg_map);
    let ffmpeg_key = managed_tool_key("ffmpeg", &ffmpeg_hash);
    assert_eq!(ffmpeg_key, format!("mediapm.tools.ffmpeg@{ffmpeg_hash}"));

    let mut tagger_map = BTreeMap::new();
    tagger_map.insert("bin/mediapm".to_string(), "h-mt".to_string());
    let tagger_hash = content_map_hash(&tagger_map);
    let tagger_key = managed_tool_key("media-tagger", &tagger_hash);
    assert_eq!(tagger_key, format!("mediapm.tools.media-tagger@{tagger_hash}"));

    let mut ff_spec = spec(&ffmpeg_key, &[("bin/ffmpeg", "h-ff")]);
    ff_spec.name = ffmpeg_key.clone();
    let mut mt_spec = spec(&tagger_key, &[("bin/mediapm", "h-mt")]);
    mt_spec.name = tagger_key.clone();
    let doc = doc_with_tools(vec![(&ffmpeg_key, ff_spec), (&tagger_key, mt_spec)]);

    for logical in ["ffmpeg", "media-tagger"] {
        let (key, tool_spec) = doc
            .tools
            .iter()
            .find(|(k, _)| managed_tool_logical_id(k) == logical)
            .expect("managed tool entry");
        assert!(key.starts_with("mediapm.tools."), "namespaced: {key}");
        assert!(key.contains('@'), "carries payload hash: {key}");
        assert_eq!(&tool_spec.name, key);
        assert!(!tool_spec.runtime.content_map.is_empty(), "{logical} must stage a payload");
    }
}

#[test]
fn known_managed_tool_runtime_covers_every_managed_tool_id() {
    // The canonical managed-tool id list is the single source of truth for the
    // no-payload runtime stub path within this module.
    for tool_id in super::KNOWN_MANAGED_TOOL_IDS {
        assert!(
            super::is_known_managed_tool_id(tool_id),
            "managed tool id {tool_id} must be recognized"
        );
        let runtime = super::known_managed_tool_runtime(tool_id);
        let limits = crate::conductor_bridge::tool_runtime::resolve_ffmpeg_slot_limits(
            crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS,
            crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS,
        );
        let expected = crate::conductor_bridge::tool_runtime::build_tool_spec(
            tool_id,
            BTreeMap::new(),
            &BTreeMap::new(),
            limits,
        )
        .runtime();
        assert_eq!(runtime.impure, expected.impure, "runtime mismatch for {tool_id}");
        assert_eq!(
            runtime.max_concurrent_calls, expected.max_concurrent_calls,
            "runtime mismatch for {tool_id}"
        );
        assert_eq!(runtime.max_retries, expected.max_retries, "runtime mismatch for {tool_id}");
    }

    // An unknown tool id falls back to the default runtime.
    assert!(!super::is_known_managed_tool_id("not-a-tool"));
    assert_eq!(
        super::known_managed_tool_runtime("not-a-tool"),
        mediapm_conductor::ToolRuntime::default()
    );
}

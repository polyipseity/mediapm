//! # State persistence tests
//!
//! Tests for [`MediaPmState`] JSON serialization, deserialization, version
//! dispatch, and migration from legacy formats.
//!
//! These tests verify:
//! - Round-trip: `to_json_value` + `from_json_value` produces the same state
//! - V1 migration: pre-rewrite wrapper format converts correctly
//! - Flat migration: post-rewrite flat format converts correctly
//! - File-level migration: `state.ncl` → `state.json` via
//!   `load_mediapm_state_document`
//! - Idempotency: re-saving produces identical bytes
//!
//! Every legacy format that carried a per-media workflow map still loads, and
//! every one of them has that map dropped: the conductor records what each
//! tool-call instance produced, so a second copy in this document is a second
//! answer to the same question.
//!
//! Does NOT test the full tool-sync pipeline — see `tool_sync/` for that.

use std::collections::BTreeMap;

use mediapm::{
    ManagedFileRecord, MediaPmState, ToolRegistryEntry, load_mediapm_state_document,
    save_mediapm_state_document,
    state::ser::{from_json_value, migrate_from_old_nickel, to_json_value},
};
use serde_json::json;

// ---------------------------------------------------------------------------
// State round-trip
// ---------------------------------------------------------------------------

#[test]
fn state_round_trip() {
    let state = MediaPmState {
        version: 5,
        managed_files: BTreeMap::from([(
            "/media/file.mp4".to_string(),
            ManagedFileRecord {
                media_id: "test-source".to_string(),
                variant: "primary".to_string(),
                hash: "blake3:abc123".to_string(),
            },
        )]),
        managed_tools: vec![ToolRegistryEntry {
            tool_id: "yt-dlp".to_string(),
            version: String::new(),
            canonical_version: String::new(),
            content_map_hash: "blake3:def456".to_string(),
            deployed_at: mediapm_utils::Timestamp::from_unix_secs(1_700_000_000),
            resolved_tag: None,
            resolved_version: None,
            resolved_vcs_hash: None,
        }],
    };

    let value = to_json_value(&state).expect("serialization must succeed");
    assert!(
        value.get("workflow_states").is_none(),
        "the current format has no workflow map: {value}"
    );
    let decoded = from_json_value(value).expect("deserialization must succeed");

    assert_eq!(state.managed_files, decoded.managed_files);
    assert_eq!(state.managed_tools, decoded.managed_tools);
    assert_eq!(decoded.version, 5);
}

// ---------------------------------------------------------------------------
// V1→V2 migration (pre-rewrite wrapper format)
// ---------------------------------------------------------------------------

#[test]
fn migrate_v1_wrapper_to_current() {
    let v1_json = json!({
        "version": 1,
        "state": {
            "managed_files": {
                "path/to/file.mp4": {
                    "media_id": "source-1",
                    "variant": "primary",
                    "hash": "blake3:abc"
                }
            },
            "tool_registry": {
                "ffmpeg": {
                    "name": "ffmpeg",
                    "version": "6.0",
                    "source": "github",
                    "registry_multihash": "Qmhash",
                    "last_transition_unix_seconds": 1_600_000_000
                }
            },
            "active_tools": {
                "ffmpeg": "ffmpeg@Qmhash"
            },
            "workflow_states": {
                "source-1": [
                    {
                        "variant_hashes": { "primary": "blake3:abc" },
                        "steps_completed": 3,
                        "last_impure_sync_at": null
                    }
                ]
            },
            "last_materialized_state_hash": "blake3:oldhash"
        }
    });

    let state = migrate_from_old_nickel(v1_json).expect("migration must succeed");

    // V1 wrapper fields dropped
    assert!(state.managed_tools.is_empty(), "tool_registry should be dropped");
    // managed_files preserved, and they carry the hash the workflow map repeated:
    // the record is what the library is built from, so the dropped copy loses
    // nothing the run needs.
    assert_eq!(state.managed_files.len(), 1);
    assert_eq!(state.managed_files.get("path/to/file.mp4").unwrap().hash, "blake3:abc");
    // The workflow map is dropped, and the document written from this state
    // cannot mention it.
    let rewritten = to_json_value(&state).expect("re-encoding must succeed");
    assert!(
        rewritten.get("workflow_states").is_none(),
        "the dropped map must not reappear on write: {rewritten}",
    );
}

// ---------------------------------------------------------------------------
// Flat→V2 migration (post-rewrite flat format)
// ---------------------------------------------------------------------------

#[test]
fn migrate_flat_to_current() {
    let flat_json = json!({
        "version": 1,
        "managed_files": [
            "path/to/file.mp4"
        ],
        "workflow_states": {
            "source-1": {
                "variant_hashes": { "primary": "blake3:abc" },
                "steps_completed": 3,
                "last_impure_sync_at": null
            }
        }
    });

    let state = migrate_from_old_nickel(flat_json).expect("migration must succeed");

    // managed_files converted from BTreeSet to BTreeMap
    assert_eq!(state.managed_files.len(), 1);
    let record = &state.managed_files["path/to/file.mp4"];
    assert_eq!(record.media_id, "");
    assert_eq!(record.variant, "");
    assert_eq!(record.hash, "path/to/file.mp4");

    // The top-level workflow map is accepted and dropped.
    let rewritten = to_json_value(&state).expect("re-encoding must succeed");
    assert!(
        rewritten.get("workflow_states").is_none(),
        "the dropped map must not reappear on write: {rewritten}",
    );
}

// ---------------------------------------------------------------------------
// Default state
// ---------------------------------------------------------------------------

#[test]
fn default_state_round_trip() {
    let state = MediaPmState::default();
    assert_eq!(state.version, 5);

    let value = to_json_value(&state).expect("serialization must succeed");
    let decoded = from_json_value(value).expect("deserialization must succeed");

    assert!(decoded.managed_files.is_empty());
    assert_eq!(decoded.managed_tools.len(), 0, "a default state records no managed tool");
    assert_eq!(decoded.version, 5);
}

// ---------------------------------------------------------------------------
// V2 rejects unsupported versions
// ---------------------------------------------------------------------------

#[test]
fn reject_unsupported_version() {
    let bad_json = json!({ "version": 99, "managed_files": {} });
    let result = from_json_value(bad_json);
    assert!(result.is_err(), "unsupported version should be rejected");
}

// ---------------------------------------------------------------------------
// JSON file idempotency
// ---------------------------------------------------------------------------

#[test]
fn json_save_idempotent() {
    let state = MediaPmState {
        version: 2,
        managed_files: BTreeMap::from([(
            "file.mp4".to_string(),
            ManagedFileRecord {
                media_id: "src".to_string(),
                variant: "primary".to_string(),
                hash: "blake3:x".to_string(),
            },
        )]),
        managed_tools: vec![ToolRegistryEntry {
            tool_id: "tool-a".to_string(),
            version: String::new(),
            canonical_version: String::new(),
            content_map_hash: "blake3:y".to_string(),
            deployed_at: mediapm_utils::Timestamp::from_unix_secs(1_700_000_000),
            resolved_tag: None,
            resolved_version: None,
            resolved_vcs_hash: None,
        }],
    };

    let value1 = to_json_value(&state).expect("first serialization");
    let json1 = serde_json::to_string_pretty(&value1).expect("first pretty-print");

    let value2 = to_json_value(&state).expect("second serialization");
    let json2 = serde_json::to_string_pretty(&value2).expect("second pretty-print");

    assert_eq!(json1, json2, "serialization must be deterministic");
}

// ---------------------------------------------------------------------------
// File-level migration: state.ncl → state.json
// ---------------------------------------------------------------------------

#[test]
fn ncl_to_json_file_migration() {
    let dir = mediapm_utils::temp::output_dir().expect("tempdir");
    let json_path = dir.path().join("state.json");
    let ncl_path = dir.path().join("state.ncl");

    // Create a minimal state.ncl with the flat format
    let ncl_content = r"{
  version = 1,
  managed_files = [],
  workflow_states = {},
}
";
    std::fs::write(&ncl_path, ncl_content).expect("write state.ncl");

    // Load should migrate .ncl → .json and delete .ncl
    let state = load_mediapm_state_document(&json_path).expect("load should migrate from .ncl");

    assert!(json_path.exists(), "state.json should exist");
    assert!(!ncl_path.exists(), "state.ncl should be deleted after migration");
    assert_eq!(state.version, 5);
    assert!(state.managed_files.is_empty());
}

#[test]
fn load_missing_state_returns_default() {
    let dir = mediapm_utils::temp::output_dir().expect("tempdir");
    let json_path = dir.path().join("state.json");

    let state = load_mediapm_state_document(&json_path).expect("load should return default");
    assert_eq!(state.version, 5);
    assert!(state.managed_files.is_empty());
    assert_eq!(state.managed_tools.len(), 0, "a missing state document loads with no managed tool");
}

// ---------------------------------------------------------------------------
// ToolRegistryEntry serde with canonical_version
// ---------------------------------------------------------------------------

/// A minimal [`ToolRegistryEntry`] with only `tool_id` and
/// `canonical_version` set; all other fields take their defaults.
fn registry_entry(tool_id: &str, canonical_version: &str) -> ToolRegistryEntry {
    ToolRegistryEntry {
        tool_id: tool_id.to_string(),
        version: String::new(),
        canonical_version: canonical_version.to_string(),
        content_map_hash: String::new(),
        deployed_at: mediapm_utils::Timestamp::default(),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    }
}

#[test]
fn tool_registry_entry_round_trip() {
    let entry = registry_entry("", "abc123");
    let json = serde_json::to_value(&entry).expect("serialize");
    let back: ToolRegistryEntry = serde_json::from_value(json).expect("deserialize");
    assert_eq!(back.canonical_version, "abc123");
}

#[test]
fn tool_registry_entry_backward_compat_deserialize_without_canonical_version() {
    let json = serde_json::json!({
        "tool_id": "ffmpeg",
        "version": "1.0",
        "content_map_hash": "blake3:x",
        "deployed_at": 0
    });
    let entry: ToolRegistryEntry = serde_json::from_value(json).expect("deserialize old format");
    assert_eq!(entry.tool_id, "ffmpeg");
    assert_eq!(
        entry.canonical_version, "",
        "missing canonical_version should default to empty string"
    );
}

#[test]
fn tool_registry_entry_normalize_drops_blank_entry() {
    let mut state = MediaPmState::default();
    state.managed_tools.push(registry_entry("tool", ""));
    state.normalize();
    assert!(state.managed_tools.is_empty(), "blank entry should be dropped");
}

#[test]
fn tool_registry_entry_normalize_keeps_entry_with_only_canonical_version() {
    let mut state = MediaPmState::default();
    state.managed_tools.push(registry_entry("tool", "abc123"));
    state.normalize();
    assert_eq!(state.managed_tools.len(), 1, "entry with canonical_version should survive");
}

#[test]
fn state_normalize_retains_tool_with_canonical_version() {
    let mut state = MediaPmState::default();
    state.managed_tools.push(registry_entry("media-tagger", "abc123"));
    state.normalize();
    assert!(
        state.managed_tools.iter().any(|e| e.tool_id == "media-tagger"),
        "tool with canonical_version should be retained"
    );
}

#[test]
fn state_normalize_drops_tool_with_all_blank() {
    let mut state = MediaPmState::default();
    state.managed_tools.push(registry_entry("blank-tool", ""));
    state.normalize();
    assert!(
        !state.managed_tools.iter().any(|e| e.tool_id == "blank-tool"),
        "blank tool should be dropped"
    );
}

#[test]
fn canonical_version_json_round_trip() {
    let long = "a".repeat(64);
    let versions = vec!["", "abc123", "v1.0.0", "2025.07.15", "L2025-07-15", &long];
    for v in &versions {
        let entry = registry_entry("", v);
        let json = serde_json::to_value(&entry).unwrap();
        let back: ToolRegistryEntry = serde_json::from_value(json).unwrap();
        assert_eq!(back.canonical_version, *v, "canonical_version round-trip failed for {v:?}");
    }
}

#[test]
fn tool_registry_entry_serialization_includes_version() {
    let entry = ToolRegistryEntry {
        tool_id: String::new(),
        version: "v1.0.0".to_string(),
        canonical_version: "v1.0.0".to_string(),
        content_map_hash: String::new(),
        deployed_at: mediapm_utils::Timestamp::default(),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    };
    let json = serde_json::to_value(&entry).unwrap();
    let map = json.as_object().expect("ToolRegistryEntry should serialize to a JSON object");
    assert!(
        map.contains_key("version"),
        "serialized ToolRegistryEntry must contain a 'version' field"
    );
    assert_eq!(
        map.get("version").and_then(|v| v.as_str()),
        Some("v1.0.0"),
        "version field should round-trip correctly"
    );
}

#[test]
fn tool_registry_entry_deserializes_version() {
    let json = serde_json::json!({
        "tool_id": "ffmpeg",
        "canonical_version": "abc123",
        "deployed_at": 0,
        "version": "v1.0.0"
    });
    let entry: ToolRegistryEntry =
        serde_json::from_value(json).expect("should deserialize with 'version' field");
    assert_eq!(entry.tool_id, "ffmpeg");
    assert_eq!(entry.canonical_version, "abc123");
    assert_eq!(entry.version, "v1.0.0", "version should be deserialized");
}

#[test]
fn tool_registry_entry_deserializes_empty_version() {
    let json = serde_json::json!({
        "tool_id": "rsgain",
        "canonical_version": "",
        "deployed_at": 0,
        "version": "v2.0.0"
    });
    let entry: ToolRegistryEntry =
        serde_json::from_value(json).expect("should deserialize with empty canonical_version");
    assert_eq!(entry.tool_id, "rsgain");
    assert_eq!(entry.canonical_version, "");
    assert_eq!(entry.version, "v2.0.0", "version should be deserialized");
}

// ---------------------------------------------------------------------------
// Dual-write: state.json always-writes
// ---------------------------------------------------------------------------

/// state.json is always written to disk, even when content is identical.
///
/// This verifies the always-write half of the dual-write strategy:
/// state.json is metadata-driven and must update its mtime for audit-trail
/// purposes. Companion NCL documents use change-detected writes (tested
/// separately in `dual_write.rs`).
#[test]
fn state_json_always_writes_to_disk() {
    let tmp = mediapm_utils::temp::output_dir().expect("tempdir");
    let path = tmp.path().join("state.json");

    let state =
        MediaPmState { version: 2, managed_files: BTreeMap::new(), managed_tools: Vec::new() };

    // First save: create the file.
    save_mediapm_state_document(&path, &state, None).expect("first save should succeed");
    let meta1 = std::fs::metadata(&path).expect("state.json metadata after first save");
    let mtime1 = meta1.modified().expect("mtime after first save");

    // Always-write means every save rewrites the file. Filesystems with
    // coarse timestamp granularity (FAT/exFAT use 2-second ticks) may need a
    // couple of attempts before the mtime observably advances, so retry with
    // short sleeps instead of relying on a single fixed sleep.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mtime2 = loop {
        save_mediapm_state_document(&path, &state, None).expect("repeated save should succeed");
        let meta2 = std::fs::metadata(&path).expect("state.json metadata after repeated save");
        let mtime2 = meta2.modified().expect("mtime after repeated save");
        if mtime2 > mtime1 {
            break mtime2;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "state.json mtime did not advance after repeated saves (always-write policy)"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    };

    assert!(
        mtime2 > mtime1,
        "state.json mtime must advance even when content is identical (always-write policy)"
    );
}

// ---------------------------------------------------------------------------
// Resolved-field schema: Option<String> (empty = null, never "")
// ---------------------------------------------------------------------------

/// V3 state JSON round-trips resolved fields as `Option<String>`.
///
/// Verifies the no-backwards-compat schema contract:
/// - `Some(value)` serializes as the value and round-trips
/// - `None` serializes as `null` (never `""`)
/// - missing fields deserialize as `None`
/// - `""` is rejected at load (empty string is invalid under the new schema)
#[test]
fn state_v3_roundtrip_resolved_options() {
    // `Some` → value, `None` → `null`.
    let state = MediaPmState {
        version: 3,
        managed_files: BTreeMap::new(),
        managed_tools: vec![ToolRegistryEntry {
            tool_id: "yt-dlp".to_string(),
            version: "2025.07.15".to_string(),
            canonical_version: "2025.07.15".to_string(),
            content_map_hash: "blake3:abc".to_string(),
            deployed_at: mediapm_utils::Timestamp::from_unix_secs(1_700_000_000),
            resolved_tag: Some("2025.07.15".to_string()),
            resolved_version: Some("2025.07.15".to_string()),
            resolved_vcs_hash: Some("a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0".to_string()),
        }],
    };

    let value = to_json_value(&state).expect("serialization must succeed");
    let tools = value["managed_tools"].as_array().expect("managed_tools array");
    let entry = &tools[0];
    assert_eq!(entry["resolved_tag"], json!("2025.07.15"));
    assert_eq!(entry["resolved_version"], json!("2025.07.15"));
    assert_eq!(entry["resolved_vcs_hash"], json!("a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0"));

    let decoded = from_json_value(value).expect("deserialization must succeed");
    let decoded_entry = &decoded.managed_tools[0];
    assert_eq!(decoded_entry.resolved_tag.as_deref(), Some("2025.07.15"));
    assert_eq!(decoded_entry.resolved_version.as_deref(), Some("2025.07.15"));
    assert_eq!(
        decoded_entry.resolved_vcs_hash.as_deref(),
        Some("a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0")
    );

    // `None` → `null` (never `""`), and missing fields → `None`.
    let state_none = MediaPmState {
        version: 3,
        managed_files: BTreeMap::new(),
        managed_tools: vec![ToolRegistryEntry {
            tool_id: "ffmpeg".to_string(),
            version: String::new(),
            canonical_version: "autobuild-2025-07-15-12-00".to_string(),
            content_map_hash: "blake3:def".to_string(),
            deployed_at: mediapm_utils::Timestamp::default(),
            resolved_tag: None,
            resolved_version: None,
            resolved_vcs_hash: None,
        }],
    };
    let value_none = to_json_value(&state_none).expect("serialization must succeed");
    let entry_none = &value_none["managed_tools"][0];
    assert_eq!(entry_none["resolved_tag"], json!(null));
    assert_eq!(entry_none["resolved_version"], json!(null));
    assert_eq!(entry_none["resolved_vcs_hash"], json!(null));

    let decoded_none = from_json_value(value_none).expect("deserialization must succeed");
    assert_eq!(decoded_none.managed_tools[0].resolved_tag, None);
    assert_eq!(decoded_none.managed_tools[0].resolved_version, None);
    assert_eq!(decoded_none.managed_tools[0].resolved_vcs_hash, None);

    // Missing fields deserialize as `None`.
    let missing_json = json!({
        "version": 3,
        "managed_files": {},
        "managed_tools": [{
            "tool_id": "ffmpeg",
            "version": "",
            "canonical_version": "autobuild-2025-07-15-12-00",
            "content_map_hash": "blake3:def",
            "deployed_at": 0
        }],
        "workflow_states": {}
    });
    let decoded_missing = from_json_value(missing_json).expect("missing fields deserialize");
    assert_eq!(decoded_missing.managed_tools[0].resolved_tag, None);
    assert_eq!(decoded_missing.managed_tools[0].resolved_version, None);
    assert_eq!(decoded_missing.managed_tools[0].resolved_vcs_hash, None);

    // `""` is rejected at load — invalid under the no-backwards-compat schema.
    let empty_json = json!({
        "version": 3,
        "managed_files": {},
        "managed_tools": [{
            "tool_id": "ffmpeg",
            "version": "",
            "canonical_version": "autobuild-2025-07-15-12-00",
            "content_map_hash": "blake3:def",
            "deployed_at": 0,
            "resolved_tag": "",
            "resolved_version": "",
            "resolved_vcs_hash": ""
        }],
        "workflow_states": {}
    });
    assert!(
        from_json_value(empty_json).is_err(),
        "V3 parser must reject empty-string resolved fields"
    );
}

/// A V3 document loads and is written back in the current format without its
/// queue and without its workflow map.
///
/// The queue named a workflow a later run had to re-execute; V4 removed it
/// because a marker on the recorded instance says the same thing where the
/// decision is actually made. The workflow map named what each variant had
/// produced; V5 removed it because the conductor records that per instance.
/// Dropping both is the whole migration — everything else is shared — and the
/// rewritten document must not mention either, or a later reader would believe a
/// request is pending or a copy is authoritative.
#[test]
fn v3_document_migrates_to_v5_without_its_queue_or_workflow_map() {
    let v3_document = json!({
        "version": 3,
        "managed_files": {
            "/media/kept.mkv": {
                "media_id": "kept",
                "variant": "primary",
                "hash": "blake3:kept"
            }
        },
        "managed_tools": [{
            "tool_id": "ffmpeg",
            "version": "7.1",
            "canonical_version": "ffmpeg-v7.1",
            "content_map_hash": "blake3:tools",
            "deployed_at": 1_700_000_000
        }],
        "workflow_states": {
            "kept": {
                "variant_hashes": { "primary": "blake3:variant" },
                "steps_completed": 4
            }
        },
        "pending_force_rerun": ["mediapm.media.kept", "mediapm.media.gone"]
    });

    let state = from_json_value(v3_document).expect("a V3 document must still load");

    assert_eq!(state.version, 5, "loading always resolves to the current version");
    assert_eq!(state.managed_files.len(), 1);
    assert_eq!(state.managed_tools.len(), 1);
    assert_eq!(state.managed_tools[0].canonical_version, "ffmpeg-v7.1");

    let rewritten = to_json_value(&state).expect("re-encoding must succeed");
    assert_eq!(rewritten["version"], 5);
    assert!(
        rewritten.get("pending_force_rerun").is_none(),
        "the removed queue must not reappear on write: {rewritten}",
    );
    assert!(
        rewritten.get("workflow_states").is_none(),
        "the removed workflow map must not reappear on write: {rewritten}",
    );
}

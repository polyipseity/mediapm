//! Version dispatch for persisted state JSON.
//!
//! This module is the **only** place that knows which schema versions exist
//! and which file owns each one. Every read of `state.json` on disk enters
//! through `from_json_value`, and every write leaves through
//! `to_json_value`.
//!
//! ## Supported versions
//!
//! | Version | Wire owner | Shape | Status |
//! | --- | --- | --- | --- |
//! | 1 | `v1.rs` | legacy Nickel wrapper + flat set formats | read-only (migrated on load) |
//! | 2 | `v2.rs` | `managed_tools` as `BTreeMap`, nullable `content_map_hash` | read-only (migrated on load) |
//! | 3 | `v3.rs` | `managed_tools` as flat `Vec`, plus `pending_force_rerun` | read-only (migrated on load) |
//! | 4 | `v4.rs` | V3 without the queue | read-only (migrated on load) |
//! | 5 | `v5.rs` | V4 without the per-media workflow map | current; the only format written |
//!
//! Every readable version stays readable: each one exists on disk somewhere, so
//! dropping a read path would be data loss rather than cleanup. The ladder is
//! one-way forward, and `v5.rs` owns the resolution into the runtime model so
//! that no shape is declared twice.
//!
//! ## Boundaries
//!
//! - `vX.rs` files own their wire shape and their migration into themselves.
//!   A `vX` file may reference only the version immediately before it.
//! - This `mod.rs` owns the wire-version → runtime-model resolution and the
//!   version dispatch itself. Callers outside `versions/` use the unversioned
//!   functions below and never name a `versions::vX` path.
//! - Legacy `state.ncl` migration also lands here, so the caller in
//!   `config/nickel_io.rs` never has to know a version module.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - Version dispatch lives here, not in any caller. Adding a version to the
//!   `match` arms below is the only supported way to accept a new on-disk
//!   format.
//! - Do not directly re-export `vX` structs or paths from this module; expose
//!   unversioned functions and keep versioned internals encapsulated.
//! - Never delete a read path for a version that could exist on disk. Doing so
//!   is data loss, not cleanup.

mod v1;
mod v2;
mod v3;
mod v4;
mod v5;

use serde_json::Value;

use crate::config::MediaPmState;
use crate::error::MediaPmError;

/// Extracts the numeric `version` field from a state JSON value.
///
/// Returns `MediaPmError::Workflow` when the field is missing, not a numeric
/// integer marker, or exceeds the `u32` range every state schema version fits
/// in.
fn extract_state_version_field(value: &Value) -> Result<u64, MediaPmError> {
    let marker = value.get("version").and_then(serde_json::Value::as_u64).ok_or_else(|| {
        MediaPmError::Workflow("missing or invalid 'version' field in state JSON".to_string())
    })?;
    u32::try_from(marker).map_err(|_| {
        MediaPmError::Workflow(format!("version marker {marker} exceeds u32 range"))
    })?;
    Ok(marker)
}

/// Decodes one state JSON [`Value`] into the runtime model, dispatching on the
/// document's `version` marker.
///
/// Versions 1 through 4 are read-only and migrate forward; version 5 is decoded
/// natively. The composition lives here so each version module references only
/// the one before it: V2 becomes a V3 wire value, V3 a V4 wire value, and any
/// V4 wire value becomes the runtime model through the V5 entry point. An
/// unknown marker is an error rather than a silent fallback, so a document
/// written by a newer mediapm is reported instead of being mis-parsed as an
/// older shape.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when the version marker is missing,
/// malformed, or unsupported, and [`MediaPmError::Serialization`] when the
/// payload does not match the dispatched version's wire shape.
pub(super) fn from_json_value(value: Value) -> Result<MediaPmState, MediaPmError> {
    match extract_state_version_field(&value)? {
        1 => v1::from_v1_json_value(value),
        2 => Ok(v5::resolve_v5(v5::from_v4_into_v5(v4::from_v3_into_v4(v3::decode_v2_as_v3(
            value,
        )?)))),
        3 => Ok(v5::resolve_v5(v5::from_v4_into_v5(v4::from_v3_into_v4(v3::decode_v3(value)?)))),
        4 => Ok(v5::resolve_v5(v5::from_v4_into_v5(v4::decode_v4(value)?))),
        5 => v5::from_v5_json_value(value),
        v => Err(MediaPmError::Workflow(format!("unsupported mediapm state schema version {v}"))),
    }
}

/// Encodes one [`MediaPmState`] into a state JSON [`Value`].
///
/// Always emits V5, regardless of which version the in-memory state was read
/// from: the ladder is one-way forward.
///
/// # Errors
///
/// Returns [`MediaPmError::Serialization`] if serialization fails.
pub(super) fn to_json_value(state: &MediaPmState) -> Result<Value, MediaPmError> {
    v5::to_v5_json_value(state)
}

/// Encodes one [`MediaPmState`] into a state JSON [`Value`] with an optional `$schema`.
pub(super) fn to_json_value_with_schema(
    state: &MediaPmState,
    schema: Option<String>,
) -> Result<Value, MediaPmError> {
    v5::to_v5_json_value_with_schema(state, schema)
}

/// Migrates one legacy Nickel-sourced state [`Value`] into the runtime model.
///
/// Accepts both V1 shapes (the `state`-key wrapper and the flat post-rewrite
/// format) and routes to the V1 wire owner, which owns every V1 shape.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] if the format is unrecognized, or
/// [`MediaPmError::Serialization`] if deserialization fails.
pub(super) fn migrate_from_old_nickel(value: Value) -> Result<MediaPmState, MediaPmError> {
    v1::from_v1_json_value(value)
}

/// Returns the JSON Schema for the current mediapm state wire record.
pub(super) fn json_schema_value() -> serde_json::Value {
    v5::json_schema_value()
}

/// Returns JSON Schemas for every readable mediapm state version.
pub(super) fn json_schema_values() -> Vec<(u32, serde_json::Value)> {
    vec![
        (1, v1::json_schema_value()),
        (2, v2::json_schema_value()),
        (3, v3::json_schema_value()),
        (4, v4::json_schema_value()),
        (5, v5::json_schema_value()),
    ]
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Builds a representative V1 document in the flat post-rewrite shape.
    fn v1_document() -> Value {
        json!({
            "version": 1,
            "managed_files": { "/media/a.mkv": { "media_id": "a", "variant": "p", "hash": "blake3:a" } },
            "tool_registry": {},
            "active_tools": {},
            "workflow_states": {},
            "last_materialized_state_hash": ""
        })
    }

    /// Builds a representative V2 document with a map-keyed tool entry.
    fn v2_document() -> Value {
        json!({
            "version": 2,
            "managed_files": { "/media/a.mkv": { "media_id": "a", "variant": "p", "hash": "blake3:a" } },
            "managed_tools": {
                "ffmpeg": {
                    "version": "7.1",
                    "canonical_version": "ffmpeg-v7.1",
                    "content_map_hash": "blake3:abc",
                    "deployed_at": 1000
                }
            },
            "workflow_states": {}
        })
    }

    /// Builds a representative V3 document (flat tool list, pending queue).
    fn v3_document() -> Value {
        json!({
            "version": 3,
            "managed_files": { "/media/a.mkv": { "media_id": "a", "variant": "p", "hash": "blake3:a" } },
            "managed_tools": [
                {
                    "tool_id": "ffmpeg",
                    "version": "7.1",
                    "canonical_version": "ffmpeg-v7.1",
                    "content_map_hash": "blake3:abc",
                    "deployed_at": 1000
                }
            ],
            "workflow_states": {},
            "pending_force_rerun": ["wf"]
        })
    }

    /// Builds a representative V4 document (no pending queue).
    fn v4_document() -> Value {
        json!({
            "version": 4,
            "managed_files": { "/media/a.mkv": { "media_id": "a", "variant": "p", "hash": "blake3:a" } },
            "managed_tools": [
                {
                    "tool_id": "ffmpeg",
                    "version": "7.1",
                    "canonical_version": "ffmpeg-v7.1",
                    "content_map_hash": "blake3:abc",
                    "deployed_at": 1000
                }
            ],
            "workflow_states": {}
        })
    }

    /// Builds a representative V5 document (no workflow map).
    fn v5_document() -> Value {
        json!({
            "version": 5,
            "managed_files": { "/media/a.mkv": { "media_id": "a", "variant": "p", "hash": "blake3:a" } },
            "managed_tools": [
                {
                    "tool_id": "ffmpeg",
                    "version": "7.1",
                    "canonical_version": "ffmpeg-v7.1",
                    "content_map_hash": "blake3:abc",
                    "deployed_at": 1000
                }
            ]
        })
    }

    /// Every version the dispatch accepts must load through it and resolve to
    /// the unversioned runtime model. This is the ladder's readability
    /// contract: dropping any arm here would make an on-disk format
    /// unreadable.
    #[test]
    fn dispatch_reads_every_supported_version() {
        let v1_state = from_json_value(v1_document()).expect("V1 document must load");
        assert_eq!(v1_state.managed_files.len(), 1);
        assert_eq!(
            v1_state.managed_tools.len(),
            0,
            "V1 tool_registry is dropped by the V1→V2 migration"
        );

        let v2_state = from_json_value(v2_document()).expect("V2 document must load");
        assert_eq!(v2_state.managed_tools.len(), 1);
        assert_eq!(v2_state.managed_tools[0].tool_id, "ffmpeg");
        assert_eq!(v2_state.managed_tools[0].content_map_hash, "blake3:abc");

        let v3_state = from_json_value(v3_document()).expect("V3 document must load");
        assert_eq!(v3_state.managed_tools.len(), 1);
        assert_eq!(v3_state.managed_tools[0].tool_id, "ffmpeg");

        let v4_state = from_json_value(v4_document()).expect("V4 document must load");
        assert_eq!(v4_state.managed_tools.len(), 1);
        assert_eq!(v4_state.managed_tools[0].tool_id, "ffmpeg");

        let v5_state = from_json_value(v5_document()).expect("V5 document must load");
        assert_eq!(v5_state.managed_tools.len(), 1);
        assert_eq!(v5_state.managed_tools[0].tool_id, "ffmpeg");
    }

    /// Every readable version must round-trip: load, then write back, then
    /// load again, with all preserved data intact and the output in the
    /// current (V5) format.
    #[test]
    fn dispatch_round_trips_every_supported_version_through_v5() {
        for (label, document) in [
            ("v1", v1_document()),
            ("v2", v2_document()),
            ("v3", v3_document()),
            ("v4", v4_document()),
            ("v5", v5_document()),
        ] {
            let loaded =
                from_json_value(document).unwrap_or_else(|e| panic!("{label} must load: {e}"));
            let re_encoded = to_json_value(&loaded)
                .unwrap_or_else(|e| panic!("{label} state must re-encode: {e}"));
            assert_eq!(re_encoded["version"], 5, "{label} must be written forward as V5");
            assert!(
                re_encoded.get("workflow_states").is_none(),
                "{label} must not be written with the workflow map V5 deleted: {re_encoded}"
            );
            assert!(
                re_encoded.get("pending_force_rerun").is_none(),
                "{label} must not be written with the V3 pending queue: {re_encoded}"
            );
            let reloaded = from_json_value(re_encoded)
                .unwrap_or_else(|e| panic!("{label} re-encoded document must load: {e}"));
            assert_eq!(
                reloaded.managed_files, loaded.managed_files,
                "{label} managed_files must survive the round trip"
            );
            assert_eq!(
                reloaded.managed_tools, loaded.managed_tools,
                "{label} managed_tools must survive the round trip"
            );
        }
    }

    /// Forward migration preserves field absence/presence per hop where the
    /// shape changes. The ladder is one-way (no down migrations by design).
    #[test]
    fn forward_migrations_preserve_omission_and_explicit_presence() {
        // v3 -> v4 drops `pending_force_rerun` by contract; absent stays absent.
        let v3_absent_queue = json!({
            "version": 3,
            "managed_files": {},
            "managed_tools": [],
            "workflow_states": {}
        });
        let loaded = from_json_value(v3_absent_queue).expect("v3 without queue loads");
        let encoded = to_json_value(&loaded).expect("encode");
        assert!(
            encoded.get("pending_force_rerun").is_none(),
            "v3 absent pending_force_rerun must not be synthesized: {encoded}"
        );

        // v3 -> v4 drops an explicit queue (documented lossy drop, not injection).
        let v3_explicit_queue = json!({
            "version": 3,
            "managed_files": {},
            "managed_tools": [],
            "workflow_states": {},
            "pending_force_rerun": ["wf"]
        });
        let loaded = from_json_value(v3_explicit_queue).expect("v3 with queue loads");
        let encoded = to_json_value(&loaded).expect("encode");
        assert!(
            encoded.get("pending_force_rerun").is_none(),
            "v3 explicit pending_force_rerun is dropped by v4 contract: {encoded}"
        );

        // v4 -> v5 drops workflow_states by contract; absent stays absent.
        let v4_absent_workflows = json!({
            "version": 4,
            "managed_files": {},
            "managed_tools": []
        });
        let loaded =
            from_json_value(v4_absent_workflows).expect("v4 without workflow_states loads");
        let encoded = to_json_value(&loaded).expect("encode");
        assert!(
            encoded.get("workflow_states").is_none(),
            "v4 absent workflow_states must not be synthesized: {encoded}"
        );

        // v4 -> v5 drops explicit workflow_states (documented lossy drop).
        let v4_explicit_workflows = json!({
            "version": 4,
            "managed_files": {},
            "managed_tools": [],
            "workflow_states": { "m": { "variant_hashes": {}, "steps_completed": 0 } }
        });
        let loaded = from_json_value(v4_explicit_workflows).expect("v4 with workflow_states loads");
        let encoded = to_json_value(&loaded).expect("encode");
        assert!(
            encoded.get("workflow_states").is_none(),
            "v4 explicit workflow_states is dropped by v5 contract: {encoded}"
        );

        // v5 absent managed_files/managed_tools default at decode, but omitted
        // fields must not cause injected unknowns; round-trip keeps canonical shape.
        let v5_minimal = json!({ "version": 5 });
        let loaded = from_json_value(v5_minimal).expect("v5 minimal loads");
        let encoded = to_json_value(&loaded).expect("encode");
        assert_eq!(encoded["version"], 5);
        assert!(encoded.get("workflow_states").is_none());
        assert!(encoded.get("pending_force_rerun").is_none());
    }

    /// An unsupported version marker must fail loudly rather than being parsed
    /// under some other version's rules.
    #[test]
    fn dispatch_rejects_unknown_version() {
        let err = from_json_value(json!({ "version": 99 }))
            .expect_err("an unknown version must not be silently accepted");
        match err {
            MediaPmError::Workflow(message) => {
                assert!(message.contains("99"), "error must name the rejected version: {message}");
            }
            other => panic!("expected a Workflow error, got {other:?}"),
        }
    }

    /// A document with no `version` marker must fail with the documented
    /// error rather than defaulting to a version.
    #[test]
    fn dispatch_rejects_missing_version_marker() {
        let err = from_json_value(json!({ "managed_files": {} }))
            .expect_err("a missing marker must be refused");
        assert!(
            err.to_string().contains("missing or invalid 'version' field"),
            "unexpected error: {err}"
        );
    }

    /// A non-numeric version marker is refused rather than coerced.
    #[test]
    fn dispatch_rejects_non_numeric_version_marker() {
        let err = from_json_value(json!({ "version": "5" }))
            .expect_err("a non-numeric marker must be refused");
        assert!(
            err.to_string().contains("missing or invalid 'version' field"),
            "unexpected error: {err}"
        );
    }

    /// A version marker beyond the `u32` range is refused.
    #[test]
    fn dispatch_rejects_version_marker_beyond_u32() {
        let marker = u64::from(u32::MAX) + 1;
        let err = from_json_value(json!({ "version": marker }))
            .expect_err("a marker beyond u32 must be refused");
        assert!(err.to_string().contains("exceeds u32 range"), "unexpected error: {err}");
    }
}

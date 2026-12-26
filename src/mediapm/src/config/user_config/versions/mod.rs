//! Serialization bridge for the user-scope JSON config.
//!
//! Disk bytes always carry an integer schema version; callers work with
//! [`UserConfig`]. This module is the only place that knows both shapes.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - `vX.rs` files own only version-local wire records and must never import
//!   unversioned domain structs from outside `versions/`.
//! - A `vX` file may only reference the most recent previous version, and only
//!   for version-to-version migration.
//! - This `mod.rs` is the only bridge between wire records and the unversioned
//!   [`UserConfig`], through [`decode`] and [`encode`].
//! - Files outside `versions/` interact with wire records only through this
//!   module, never through a direct `versions::vX` path.
//! - Do not re-export `vX` structs.

mod v1;

use std::path::Path;

use serde::Deserialize;

use super::{UserConfig, UserConfigError};

/// The single user-config schema version this build reads and writes.
pub(super) const CURRENT_VERSION: u32 = 1;

/// Version field read before selecting a wire schema.
#[derive(Deserialize)]
struct VersionOnly {
    /// Integer schema version in the file.
    version: u32,
}

/// Returns the JSON Schema for the current user-config wire record.
pub(super) fn json_schema_value() -> serde_json::Value {
    let mut value = serde_json::to_value(schemars::schema_for!(v1::UserConfigV1))
        .expect("user config schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "title".to_owned(),
            serde_json::Value::String("mediapm user config v1".to_owned()),
        );
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "User-scope mediapm configuration. Generated alongside the config file; edit config.json, not this schema."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({"type":"integer","const":1,"format":"uint32","minimum":0,"description":"Integer schema version; always 1 for this record."}),
            );
        }
    }
    value
}

/// Returns JSON Schemas for every readable user-config version.
pub(super) fn json_schema_values() -> Vec<(u32, serde_json::Value)> {
    vec![(1, json_schema_value())]
}

/// Encodes the current user-config JSON Schema as pretty JSON with a trailing newline.
///
/// # Errors
///
/// Returns the serde error when the schema cannot be serialized.
pub(super) fn encode_schema_json() -> serde_json::Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec_pretty(&json_schema_value())?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Returns the adjacent schema file name for a config JSON file at `path`.
///
/// For `xxx/yyy.json` this is `yyy.v1.schema.json` (current version only).
pub(super) fn adjacent_schema_file_name(path: &Path) -> String {
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("config");
    format!("{stem}.v{CURRENT_VERSION}.schema.json")
}

/// Returns the `$schema` value emitted into a config JSON file at `path`.
///
/// The ref is relative and names the adjacent schema file.
pub(super) fn schema_ref_for(path: &Path) -> String {
    adjacent_schema_file_name(path)
}

/// Decodes user-config bytes into the unversioned model.
///
/// # Errors
///
/// Returns [`UserConfigError::UnsupportedVersion`] for any version this build
/// does not read, and [`UserConfigError::Decode`] for malformed JSON or a
/// missing/unknown field. A decode failure never falls back to defaults.
pub(super) fn decode(path: &Path, bytes: &[u8]) -> Result<UserConfig, UserConfigError> {
    let declared: VersionOnly = serde_json::from_slice(bytes).map_err(|source| {
        UserConfigError::Decode { path: path.to_path_buf(), detail: source.to_string() }
    })?;
    match declared.version {
        CURRENT_VERSION => {
            let wire: v1::UserConfigV1 = serde_json::from_slice(bytes).map_err(|source| {
                UserConfigError::Decode { path: path.to_path_buf(), detail: source.to_string() }
            })?;
            Ok(wire_to_domain(&wire))
        }
        version => Err(UserConfigError::UnsupportedVersion {
            path: path.to_path_buf(),
            version,
            supported: CURRENT_VERSION,
        }),
    }
}

/// Encodes the unversioned model as the current wire record, pretty-printed
/// with a trailing newline.
///
/// `schema_ref` is emitted as `$schema` when present.
///
/// # Errors
///
/// Returns the serde error when the record cannot be serialized.
pub(super) fn encode(
    config: &UserConfig,
    schema_ref: Option<String>,
) -> serde_json::Result<Vec<u8>> {
    let wire = v1::UserConfigV1 {
        schema: schema_ref,
        version: CURRENT_VERSION,
        user_cache_entry_ttl_seconds: config.cache_entry_ttl_seconds,
        user_tool_content_cache_ttl_seconds: config.tool_content_cache_ttl_seconds,
        user_tool_metadata_cache_ttl_seconds: config.tool_metadata_cache_ttl_seconds,
        user_cache_prune_interval_seconds: config.cache_prune_interval_seconds,
    };
    let mut bytes = serde_json::to_vec_pretty(&wire)?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Converts a v1 wire record into the unversioned model.
fn wire_to_domain(wire: &v1::UserConfigV1) -> UserConfig {
    UserConfig {
        cache_entry_ttl_seconds: wire.user_cache_entry_ttl_seconds,
        tool_content_cache_ttl_seconds: wire.user_tool_content_cache_ttl_seconds,
        tool_metadata_cache_ttl_seconds: wire.user_tool_metadata_cache_ttl_seconds,
        cache_prune_interval_seconds: wire.user_cache_prune_interval_seconds,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A version this build does not read is refused, never migrated blindly.
    #[test]
    fn an_unsupported_version_names_the_declared_and_supported_versions() {
        let bytes = br#"{"version": 2}"#;
        let error = decode(Path::new("/c/config.json"), bytes).expect_err("v2 is not read");
        let message = error.to_string();
        assert!(message.contains("version 2"), "{message}");
        assert!(message.contains("version 1"), "{message}");
    }

    /// A record missing one explicit field is refused instead of defaulted.
    #[test]
    fn a_missing_field_is_a_decode_error() {
        let bytes = br#"{"version": 1, "user_cache_entry_ttl_seconds": 1}"#;
        let error = decode(Path::new("/c/config.json"), bytes).expect_err("incomplete record");
        assert!(matches!(error, UserConfigError::Decode { .. }), "{error:?}");
    }

    /// The encoder writes every field, the version included.
    #[test]
    fn encode_writes_every_field_explicitly() {
        let bytes = encode(&UserConfig::default(), Some("config.v1.schema.json".to_owned()))
            .expect("default encodes");
        let value: serde_json::Value = serde_json::from_slice(&bytes).expect("valid JSON");
        let object = value.as_object().expect("an object");
        assert_eq!(object.len(), 6, "schema + version plus four settings: {value}");
        assert_eq!(object["$schema"], "config.v1.schema.json");
        assert_eq!(object["version"], 1);
    }
}

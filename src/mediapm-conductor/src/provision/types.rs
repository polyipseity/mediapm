//! Shared types for the provisioning subsystem.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use dashmap::DashMap;
use mediapm_cas::Hash;
use tokio::sync::Notify;

/// RAII guard that holds a shared advisory lock on a provisioned tool entry.
///
/// While this guard lives, the payload directory is guaranteed to exist and
/// be internally consistent (all `content_map` entries are materialized).
/// Dropping the guard releases the shared lock, allowing the entry to be
/// pruned.
///
/// This type derefs to [`std::path::Path`] for convenience.
#[derive(Debug)]
#[must_use]
pub struct ProvisionedTool {
    pub(crate) payload_dir: PathBuf,
    pub(crate) _lock_file: std::fs::File,
}

impl AsRef<std::path::Path> for ProvisionedTool {
    fn as_ref(&self) -> &std::path::Path {
        &self.payload_dir
    }
}

impl std::ops::Deref for ProvisionedTool {
    type Target = std::path::Path;

    fn deref(&self) -> &std::path::Path {
        &self.payload_dir
    }
}

/// Per-entry cached metadata.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[schemars(
    title = "mediapm provisioned tool metadata v2",
    description = "Provisioned tool metadata (version 2). Generated schema; this file is machine-managed."
)]
pub(crate) struct Metadata {
    /// JSON Schema reference (relative path). Accepted when present.
    #[serde(default, rename = "$schema", skip_serializing_if = "Option::is_none")]
    #[schemars(rename = "$schema")]
    pub(crate) schema: Option<String>,
    pub(crate) version: u32,
    pub(crate) content_map: BTreeMap<String, Hash>,
    /// When the entry was last used (Unix seconds), serialized as
    /// `last_used_unix_seconds`.
    ///
    /// The alias reads the `lastUsedUnixSeconds` spelling version-1 builds
    /// wrote so a stale directory reaches the version check instead of
    /// failing to parse: the two lock paths that compare the marker —
    /// [`try_lock_fast_path`](crate::provision::provisioner::ProvisionCache::try_lock_fast_path)
    /// and `provision::extract::double_check_hit` — return a miss on such an
    /// entry, while
    /// [`prune_expired_entries`](crate::provision::retain::prune_expired_entries)
    /// keeps it and warns, and [`Metadata::version`] only marks the entry.
    #[serde(alias = "lastUsedUnixSeconds")]
    pub(crate) last_used_unix_seconds: u64,
}

/// Historical v1 provisioned-tool metadata shape (schema-only).
///
/// Version 1 serialized the last-use timestamp as `lastUsedUnixSeconds`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[schemars(
    title = "mediapm provisioned tool metadata v1",
    description = "Provisioned tool metadata (version 1, historical). Generated schema; this file is machine-managed."
)]
struct MetadataV1Schema {
    /// JSON Schema reference (relative path). Accepted when present.
    #[serde(default, rename = "$schema", skip_serializing_if = "Option::is_none")]
    #[schemars(rename = "$schema")]
    schema: Option<String>,
    /// Envelope version marker (1).
    version: u32,
    /// Content-addressed tool payload map.
    content_map: BTreeMap<String, Hash>,
    /// When the entry was last used (Unix seconds).
    #[serde(rename = "lastUsedUnixSeconds")]
    last_used_unix_seconds: u64,
}

fn metadata_v1_json_schema_value() -> serde_json::Value {
    let mut value =
        serde_json::to_value(schemars::schema_for!(MetadataV1Schema)).expect("schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "title".to_owned(),
            serde_json::Value::String("mediapm provisioned tool metadata v1".to_owned()),
        );
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Provisioned tool metadata (version 1, historical). Generated schema; this file is machine-managed."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({
                    "type": "integer",
                    "const": 1,
                    "format": "uint32",
                    "minimum": 0,
                    "description": "Envelope version marker (1)."
                }),
            );
        }
    }
    value
}

fn metadata_v2_json_schema_value() -> serde_json::Value {
    let mut value =
        serde_json::to_value(schemars::schema_for!(Metadata)).expect("schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "title".to_owned(),
            serde_json::Value::String("mediapm provisioned tool metadata v2".to_owned()),
        );
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Provisioned tool metadata (version 2). Generated schema; this file is machine-managed."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({
                    "type": "integer",
                    "const": 2,
                    "format": "uint32",
                    "minimum": 0,
                    "description": "Envelope version marker."
                }),
            );
        }
    }
    value
}

/// Returns JSON Schemas for every readable provisioned-tool metadata version.
#[must_use]
pub(crate) fn json_schema_values() -> Vec<(u32, serde_json::Value)> {
    vec![(1, metadata_v1_json_schema_value()), (2, metadata_v2_json_schema_value())]
}

/// Classifies a raw `content_map` key into a file or directory extraction target.
#[derive(Debug)]
pub(crate) enum ContentMapKeyKind {
    /// A regular file that should be written verbatim.
    File {
        /// Relative path under `payload/`.
        relative_path: PathBuf,
    },
    /// A ZIP archive that should be unpacked into a subdirectory.
    Directory {
        /// Relative directory under `payload/` (empty means payload root).
        relative_dir: PathBuf,
    },
}

/// Drop guard that removes a pending extraction and notifies waiters.
pub(crate) struct CleanupGuard {
    pub(crate) pending: Arc<DashMap<String, Arc<Notify>>>,
    pub(crate) key: String,
    pub(crate) notify: Arc<Notify>,
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        self.pending.remove(&self.key);
        self.notify.notify_waiters();
    }
}

//! User config wire record, version 1.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - This file owns only the version-1 wire record. It imports no unversioned
//!   domain type from outside `versions/`.
//! - It has no previous version to migrate from; a later version migrates
//!   through its own file and references this one only for that migration.
//! - `versions/mod.rs` is the only bridge to [`UserConfig`](super::super::UserConfig);
//!   callers outside `versions/` never name this type.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Version-1 wire record for the user-scope JSON config.
///
/// Every field is required: a missing key is a decode error rather than a
/// silent default, and the generated file writes all of them explicitly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(
    title = "mediapm user config v1",
    description = "User-scope mediapm configuration. Generated under `schemas/user-config/`; edit `config.json`, not this schema."
)]
pub(crate) struct UserConfigV1 {
    /// JSON Schema reference (relative path). Accepted and emitted by mediapm.
    #[serde(default, rename = "$schema", skip_serializing_if = "Option::is_none")]
    #[schemars(rename = "$schema")]
    pub(crate) schema: Option<String>,
    /// Integer schema version; always `1` for this record.
    pub(crate) version: u32,
    /// Generic cache entry TTL in seconds.
    pub(crate) user_cache_entry_ttl_seconds: u64,
    /// Tool content cache TTL in seconds.
    pub(crate) user_tool_content_cache_ttl_seconds: u64,
    /// Tool metadata cache TTL in seconds.
    pub(crate) user_tool_metadata_cache_ttl_seconds: u64,
    /// Background cache prune interval in seconds.
    pub(crate) user_cache_prune_interval_seconds: u64,
}

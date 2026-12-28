//! Mediapm-owned JSON Schema metadata for the two user-cache index files.
//!
//! The on-disk envelope structure is provided by `mediapm_conductor::cache`.
//! This module assigns domain-specific names and descriptions so exported
//! schemas identify the exact persisted file and owning scope.

/// User-cache index domains owned by mediapm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UserCacheDomain {
    /// Tool content cache index (`tools.json`).
    Tools,
    /// Tool metadata cache index (`tool_metadata.json`).
    ToolMetadata,
}

impl UserCacheDomain {
    /// Returns the JSON Schema title prefix for this domain.
    #[must_use]
    const fn title_prefix(self) -> &'static str {
        match self {
            Self::Tools => "mediapm user cache tools index",
            Self::ToolMetadata => "mediapm user cache tool metadata index",
        }
    }

    /// Returns the JSON Schema description for this domain.
    #[must_use]
    const fn description(self) -> &'static str {
        match self {
            Self::Tools => {
                "Mediapm-owned user-cache tools index (tools.json). Maps logical tool cache keys to CAS object hashes. Generated schema; this file is machine-managed."
            }
            Self::ToolMetadata => {
                "Mediapm-owned user-cache tool metadata index (tool_metadata.json). Maps logical tool metadata cache keys to CAS object hashes. Generated schema; this file is machine-managed."
            }
        }
    }
}

/// Returns JSON Schemas for every readable version of one user-cache index.
#[must_use]
pub(crate) fn json_schema_values(domain: UserCacheDomain) -> Vec<(u32, serde_json::Value)> {
    mediapm_conductor::cache::cache_index_json_schema_values_with_metadata(
        domain.title_prefix(),
        domain.description(),
    )
}

//! Mediapm-owned JSON Schema metadata and user-scope schema directory helpers.
//!
//! The on-disk envelope structure for user-cache indexes is provided by
//! `mediapm_conductor::cache`. This module assigns domain-specific names and
//! descriptions so exported schemas identify the exact persisted file and
//! owning scope, and owns the shared user-scope `schemas/<schema-id>/vN.schema.json`
//! directory writer used by user config and user cache schema exports.

use std::path::Path;

/// User-cache index domains owned by mediapm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UserCacheDomain {
    /// Tool content cache index (`tools.json`).
    Tools,
    /// Tool metadata cache index (`tool_metadata.json`).
    ToolMetadata,
}

impl UserCacheDomain {
    /// Returns the canonical schema directory id for this cache domain.
    #[must_use]
    pub(crate) const fn schema_id(self) -> &'static str {
        match self {
            Self::Tools => mediapm_conductor::cache_user_level::USER_CACHE_TOOLS_SCHEMA_ID,
            Self::ToolMetadata => {
                mediapm_conductor::cache_user_level::USER_CACHE_TOOL_METADATA_SCHEMA_ID
            }
        }
    }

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

/// Writes all readable schema versions into `<root>/schemas/<schema_id>/`.
///
/// Each version is written as `{filename_prefix}{version}.schema.json`
/// (for example `v2.schema.json` when `filename_prefix` is `"v"`), skipping
/// byte-identical files. After writing, stale generated
/// `{filename_prefix}<digits>.schema.json` files inside that schema-id
/// directory are removed. Unknown files are preserved, and no files are
/// written or pruned in `root` or adjacent to data files.
pub(crate) fn write_schema_dir(
    root: &Path,
    schema_id: &str,
    filename_prefix: &str,
    versions: &[(u32, serde_json::Value)],
) -> std::io::Result<()> {
    let dir = root.join("schemas").join(schema_id);
    std::fs::create_dir_all(&dir)?;

    let mut written: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for (version, value) in versions {
        let name = format!("{filename_prefix}{version}.schema.json");
        let mut bytes = serde_json::to_vec_pretty(value)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        bytes.push(b'\n');
        mediapm_utils::fs::write_bytes_if_changed(&dir.join(&name), &bytes)?;
        written.insert(name);
    }

    remove_stale_generated_schema_files(&dir, filename_prefix, ".schema.json", &written)
}

/// Removes stale generated schema files inside one schema-id directory.
///
/// Only files matching `{filename_prefix}<digits>{suffix}` are considered.
/// Unknown files and non-matching names are preserved.
fn remove_stale_generated_schema_files(
    dir: &Path,
    filename_prefix: &str,
    suffix: &str,
    written: &std::collections::BTreeSet<String>,
) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => return Err(source),
    };
    for entry in entries {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if !name.starts_with(filename_prefix) || !name.ends_with(suffix) {
            continue;
        }
        let version_part = &name[filename_prefix.len()..name.len() - suffix.len()];
        if version_part.is_empty() || !version_part.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if written.contains(name) {
            continue;
        }
        std::fs::remove_file(entry.path())?;
    }
    Ok(())
}

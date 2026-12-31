//! Configuration types, constants, and validation for mediapm.
//!
//! This module provides the type-level model for `mediapm.ncl` config
//! documents and persisted state, along with schema-version dispatch,
//! Nickel I/O, and cross-field validation.
//!
//! # Organization
//!
//! | Submodule | Purpose |
//! |---|---|
//! | [`defaults`] | `pub const` default values for `#[serde(default)]` fields |
//! | [`custom_deserializers`] | Serde helper deserializers bridging Nickel → Rust |
//! | [`output_types`] | Output variant config, persistence policy |
//! | [`source_types`] | Media source, step, and tool types |
//! | [`hierarchy_types`] | Hierarchy node, path, and flattening utilities |
//! | [`nickel_io`] | Evaluate `.ncl` files to JSON, render terms, state I/O |
//! | [`user_config`] | User-scope JSON config: path, strict versioned load, atomic generation |
//! | [`versions`] | The `mediapm.ncl` document model, schema version dispatch, and the `*Latest` boundary types |
//!
//! This module holds the resolved (option-free) types only. The wire-shaped
//! document ([`MediaPmDocument`], re-exported from [`versions`]) and the active
//! `*Latest` boundary family it carries live under [`versions`], and the two
//! are connected solely by the unversioned entry points
//! [`versions::resolve_runtime_storage`] and [`versions::runtime_boundary`].
//! This module names no `versions::v` path and re-exports no versioned symbol.

pub mod custom_deserializers;
pub mod defaults;
pub mod hierarchy_types;
pub mod nickel_io;
pub mod output_types;
pub mod source_types;
pub mod user_config;
pub mod versions;

pub use hierarchy_types::{
    FlattenedPathComponent, HierarchyEntry, HierarchyEntryKind, HierarchyFolderRenameRule,
    HierarchyNode, HierarchyNodeKind, HierarchyPath, PlaylistFormat, PlaylistItemRef,
    PlaylistOutputMode, SanitizeNamesConfig, SanitizePathsConfig, flatten_hierarchy_value,
    nest_hierarchy_value, regex_variant_selector,
};
pub use nickel_io::{
    load_mediapm_document, load_mediapm_state_document, save_mediapm_document,
    save_mediapm_state_document,
};
pub use output_types::{
    GenericOutputVariantConfig, OutputCaptureKind, OutputSaveConfig, OutputVariantValue,
    YtDlpOutputKind, YtDlpOutputVariantConfig,
};
pub use source_types::{
    DiscId, IdentifierIntent, Isrc, Iswc, Mbid, MediaIdentifiers, MediaMetadataRegexTransform,
    MediaMetadataValue, MediaMetadataValueCandidate, MediaMetadataVariantBinding, MediaSourceSpec,
    MediaStep, MediaStepTool, PRODUCIBLE_IDENTIFIER_FIELDS, ReleaseChoice, TransformInputValue,
    is_producible_identifier_field,
};
/// Top-level mediapm document deserialized from `mediapm.ncl`.
///
/// Re-exported from [`versions`], which owns it: the document carries the
/// active `*Latest` boundary value on its `runtime` field, so it is
/// wire-shaped and belongs beside the boundary types. The name is unversioned,
/// so naming it from here is not a boundary leak — naming a `versions::vX`
/// path would be, and this module does neither.
pub use versions::MediaPmDocument;

use std::collections::BTreeMap;
use std::path::PathBuf;

use mediapm_conductor::tools::provider::ConfigVersionSpec;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Payload staging choice carried by a tool requirement.
///
/// Re-exported because [`ToolRequirement::payload_staging`] is part of the
/// document model, so a caller that builds or inspects a requirement has to be
/// able to name the type without reaching into the conductor crate.
pub use mediapm_conductor::ConfigPayloadStaging;
/// Payload staging strategy a choice resolves to.
///
/// Re-exported beside [`ConfigPayloadStaging`]: both appear on the document
/// surface ([`mediapm_conductor::config::RuntimeConductorProvisionedToolsConfig::payload_staging_strategy`]
/// and [`ToolRequirement::payload_staging`]).
pub use mediapm_conductor::PayloadStaging;

/// Supported file materialization methods in preference order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MaterializationMethod {
    /// Hard-link target file into the output tree.
    #[default]
    Hardlink,
    /// Symbolic-link target file into the output tree.
    Symlink,
    /// Copy-on-write clone (reflink) into the output tree.
    Reflink,
    /// Full byte copy into the output tree.
    Copy,
}

impl MaterializationMethod {
    /// Returns a human-readable label for this materialization method.
    #[must_use]
    pub fn as_label(&self) -> &'static str {
        match self {
            Self::Hardlink => "hardlink",
            Self::Symlink => "symlink",
            Self::Reflink => "reflink",
            Self::Copy => "copy",
        }
    }
}

/// Rejects a materialization strategy order that states nothing.
///
/// # Errors
///
/// Returns the message describing the first violation, suitable for
/// `serde::de::Error::custom`.
pub fn validate_strategy_order(methods: &[MaterializationMethod]) -> Result<(), String> {
    if methods.is_empty() {
        return Err("strategy_order must be non-empty".to_string());
    }

    let mut seen = std::collections::BTreeSet::new();
    for method in methods {
        if !seen.insert(method) {
            return Err(format!("duplicate materialization method '{method:?}' in strategy_order"));
        }
    }

    Ok(())
}

/// Deserializes the materialization strategy order.
///
/// # Errors
///
/// Returns a deserialization error when an entry is neither a method-name
/// string nor an object with a string `method` field, when the resulting list
/// is empty, or when the list repeats a method.
pub fn deserialize_strategy_order<'de, D>(
    deserializer: D,
) -> Result<Vec<MaterializationMethod>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let values = Vec::<Value>::deserialize(deserializer)?;

    let methods: Result<Vec<MaterializationMethod>, _> = values
        .into_iter()
        .map(|value| {
            let method_name = match &value {
                Value::String(name) => name.clone(),
                Value::Object(obj) => {
                    obj.get("method").and_then(|v| v.as_str()).map(String::from).ok_or_else(
                        || {
                            serde::de::Error::custom(
                                "each entry must be a string or object with 'method'",
                            )
                        },
                    )?
                }
                _ => {
                    return Err(serde::de::Error::custom(
                        "each entry must be a string or object with 'method'",
                    ));
                }
            };

            serde_json::from_value(Value::String(method_name)).map_err(serde::de::Error::custom)
        })
        .collect();

    let methods = methods?;

    validate_strategy_order(&methods).map_err(serde::de::Error::custom)?;

    Ok(methods)
}

/// Platform-grouped inherited environment variable configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlatformInheritedEnvVars {
    /// Variables inherited on all platforms.
    #[serde(default)]
    pub shared: Vec<String>,
    /// Variables inherited on macOS.
    #[serde(default)]
    pub macos: Vec<String>,
    /// Variables inherited on Linux.
    #[serde(default)]
    pub linux: Vec<String>,
    /// Variables inherited on Windows.
    #[serde(default)]
    pub windows: Vec<String>,
}

/// Resolved runtime path layout (mediapm context defaults).
///
/// Each field carries the effective value and its origin (`Default` vs
/// `Explicit`) so user-document saves can preserve omission.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RuntimePathsConfig {
    pub cas_store_dir: mediapm_utils::Value::Resolved<PathBuf>,
    pub conductor_cache_dir: mediapm_utils::Value::Resolved<PathBuf>,
    pub conductor_config_file: mediapm_utils::Value::Resolved<PathBuf>,
    pub conductor_env_example_file: mediapm_utils::Value::Resolved<PathBuf>,
    pub conductor_env_file: mediapm_utils::Value::Resolved<PathBuf>,
    pub conductor_gitignore_file: mediapm_utils::Value::Resolved<PathBuf>,
    pub conductor_provisioned_tools_dir: mediapm_utils::Value::Resolved<PathBuf>,
    pub conductor_schemas_dir: mediapm_utils::Value::Resolved<PathBuf>,
    pub conductor_state_config_file: mediapm_utils::Value::Resolved<PathBuf>,
    pub conductor_step_outputs_dir: mediapm_utils::Value::Resolved<PathBuf>,
    pub mediapm_cache_dir: mediapm_utils::Value::Resolved<PathBuf>,
    pub mediapm_dir: mediapm_utils::Value::Resolved<PathBuf>,
    pub mediapm_env_generated_file: mediapm_utils::Value::Resolved<PathBuf>,
    pub mediapm_generated_conductor_config_file: mediapm_utils::Value::Resolved<PathBuf>,
    pub mediapm_hierarchy_root_dir: mediapm_utils::Value::Resolved<PathBuf>,
    pub mediapm_schemas_dir: mediapm_utils::Value::Resolved<PathBuf>,
    pub mediapm_state_config_file: mediapm_utils::Value::Resolved<PathBuf>,
}

impl Default for RuntimePathsConfig {
    fn default() -> Self {
        use mediapm_utils::Value::Resolved;
        let p = |s: &str| Resolved::Default(PathBuf::from(s));
        Self {
            cas_store_dir: p(".mediapm/store"),
            conductor_cache_dir: p(".mediapm/cache"),
            conductor_config_file: p("mediapm.conductor.ncl"),
            conductor_env_example_file: p(".mediapm/.env.example"),
            conductor_env_file: p(".mediapm/.env"),
            conductor_gitignore_file: p(".mediapm/.gitignore"),
            conductor_provisioned_tools_dir: p(".mediapm/tools"),
            conductor_schemas_dir: p(".mediapm/schemas/conductor"),
            conductor_state_config_file: p(".mediapm/state.conductor.json"),
            conductor_step_outputs_dir: p(".mediapm/outputs"),
            mediapm_cache_dir: p(".mediapm/cache"),
            mediapm_dir: p(".mediapm"),
            mediapm_env_generated_file: p(".mediapm/.env.generated"),
            mediapm_generated_conductor_config_file: p("mediapm.conductor.generated.ncl"),
            mediapm_hierarchy_root_dir: p("."),
            mediapm_schemas_dir: p(".mediapm/schemas/mediapm"),
            mediapm_state_config_file: p(".mediapm/state.json"),
        }
    }
}

/// Resolved auth configuration (`runtime.mediapm.auth` in v21).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct AuthConfig {
    /// Full path to the versioned credential store.
    pub file: mediapm_utils::Value::Resolved<PathBuf>,
    /// Refresh an expired login/credential before a credential-using action.
    pub refresh_expired_login: mediapm_utils::Value::Resolved<bool>,
    /// Cache TTL in seconds for any service that caches auth/identity data.
    pub cache_ttl_seconds: mediapm_utils::Value::Resolved<u64>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        use mediapm_utils::Value::Resolved;
        Self {
            file: Resolved::Default(PathBuf::from(".mediapm/auth.json")),
            refresh_expired_login: Resolved::Default(defaults::default_auth_refresh_expired_login()),
            cache_ttl_seconds: Resolved::Default(defaults::default_auth_cache_ttl_seconds()),
        }
    }
}

/// Mediapm materialization settings.
#[derive(Debug, Clone)]
pub struct RuntimeMaterializationConfig {
    /// Fallback order for filesystem materialization methods.
    pub strategy_order: mediapm_utils::Value::Resolved<Vec<MaterializationMethod>>,
    /// Global path sanitization (`"default"` | `false` | object).
    pub sanitize_paths: mediapm_utils::Value::Resolved<SanitizePathsConfig>,
}

impl Default for RuntimeMaterializationConfig {
    fn default() -> Self {
        use mediapm_utils::Value::Resolved;
        Self {
            strategy_order: Resolved::Default(defaults::default_strategy_order()),
            sanitize_paths: Resolved::Default(defaults::default_sanitize_paths()),
        }
    }
}

pub use mediapm_conductor::config::InstanceKeySecretConfig;
pub type RuntimeStepOutputConfig = mediapm_conductor::config::StepOutputPolicy;

/// Mediapm-owned runtime settings.
#[derive(Debug, Clone)]
pub struct RuntimeMediapmConfig {
    pub metadata_cache_ttl_seconds: mediapm_utils::Value::Resolved<u64>,
}

impl Default for RuntimeMediapmConfig {
    fn default() -> Self {
        Self {
            metadata_cache_ttl_seconds: mediapm_utils::Value::Resolved::Default(
                defaults::default_mediapm_metadata_cache_ttl_seconds(),
            ),
        }
    }
}

/// Resolved runtime config for mediapm (v21 model).
#[derive(Debug, Clone, Default)]
pub struct MediaRuntimeStorage {
    pub paths: RuntimePathsConfig,
    pub materialization: RuntimeMaterializationConfig,
    pub mediapm: RuntimeMediapmConfig,
    pub auth: AuthConfig,
    pub cas: mediapm_conductor::config::RuntimeCasConfig,
    pub conductor: mediapm_conductor::config::RuntimeConductorConfig,

    pub tools: BTreeMap<String, ToolRequirement>,
    /// Host-fact override for the user cache root directory (CLI/env/test).
    #[doc(hidden)]
    pub user_cache_dir_override: Option<PathBuf>,
    /// Host-fact override for the user config root directory (CLI/env/test).
    #[doc(hidden)]
    pub user_config_dir_override: Option<PathBuf>,
    /// Explicit provisioned-tool TTL override (CLI/env).
    #[doc(hidden)]
    pub provisioned_tool_ttl_override: Option<u64>,
    /// Directory containing per-platform self-binary siblings (test/host fact).
    #[doc(hidden)]
    pub self_binary_dir_override: Option<PathBuf>,
}

impl MediaRuntimeStorage {
    /// Maps the typed verify-on-read policy to CAS trigger strategies.
    #[must_use]
    pub fn to_verify_strategies(&self) -> Vec<mediapm_cas::VerifyTriggerStrategy> {
        self.cas.verify_on_read.value().to_verify_strategies()
    }

    /// Full CAS open options derived from merged runtime config.
    #[must_use]
    pub fn cas_open_options(&self) -> mediapm_cas::CasOpenOptions {
        let mediapm_conductor::config::VerifyOnReadConfig { always, modified, sample, stale } =
            *self.cas.verify_on_read.value();
        let stated =
            mediapm_conductor::config::VerifyOnReadConfig { always, modified, sample, stale };
        mediapm_cas::CasOpenOptions {
            verify_strategies: stated.to_verify_strategies(),
            cache_ttl: std::time::Duration::from_secs(
                *self.cas.reconstructed_cache_ttl_seconds.value(),
            ),
            maintenance_interval: std::time::Duration::from_secs(
                *self.cas.maintenance_interval_seconds.value(),
            ),
            maintenance_cursor_schema_file: None,
        }
    }

    /// Verify strategies and reconstructed-bytes cache TTL for opening a CAS cache.
    #[must_use]
    pub fn cas_open_policy(
        &self,
    ) -> (Vec<mediapm_cas::VerifyTriggerStrategy>, std::time::Duration) {
        let options = self.cas_open_options();
        (options.verify_strategies, options.cache_ttl)
    }
}

pub struct RuntimeBasePaths {
    pub workspace_root: PathBuf,
    pub mediapm_dir: PathBuf,
}

/// When a sync may reuse a tool deployment instead of asking upstream.
///
/// This answers one question only: whether to resolve. How long fetched bytes
/// stay in the metadata cache is a separate policy the cache owns, so `Never`
/// reads `state.json` and never the cache.
///
/// The wire form is three shapes, not one, so both serde impls are written by
/// hand: a derived untagged enum cannot express "a string or a number" without
/// inventing a wrapper record nobody should ever write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ToolRecheck {
    /// Resolve from upstream on every sync.
    #[default]
    Always,
    /// Never ask upstream; reuse the recorded deployment when it fits.
    Never,
    /// Reuse the recorded deployment until it is this many seconds old.
    AfterSeconds(u64),
}

impl serde::Serialize for ToolRecheck {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        custom_deserializers::serialize_recheck(self, serializer)
    }
}

impl<'de> serde::Deserialize<'de> for ToolRecheck {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        custom_deserializers::deserialize_recheck(deserializer)
    }
}

/// Per-tool runtime overrides carried by `mediapm.ncl`.
///
/// Every field is optional; an absent field means "keep the preset/registry
/// value". `content_map` and `payload_staging` are mediapm-owned and
/// intentionally absent here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ToolRuntimeOverride {
    /// Explicit purity override. Absent means inherit preset/registry default.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub pure: mediapm_utils::Value::Raw<bool>,
    /// Extra inherited env var names to union with preset/registry names.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub inherited_env_vars: mediapm_utils::Value::Raw<Vec<String>>,
    /// Max concurrent calls override. Absent means inherit preset/registry default.
    /// Stated `null` means explicit unlimited.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "custom_deserializers::deserialize_raw_optional_positive_usize"
    )]
    pub max_concurrent_calls: mediapm_utils::Value::Raw<Option<usize>>,
    /// Max retries override. Absent means inherit preset/registry default.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "custom_deserializers::deserialize_raw_usize"
    )]
    pub max_retries: mediapm_utils::Value::Raw<usize>,
}

impl ToolRuntimeOverride {
    /// Returns `true` when no field overrides anything.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pure.is_missing()
            && self.inherited_env_vars.is_missing()
            && self.max_concurrent_calls.is_missing()
            && self.max_retries.is_missing()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ToolRequirement {
    /// Version specification: "latest", "inherit", or { `vcs_hash`?, version?, tag? }.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub version_spec: mediapm_utils::Value::Raw<ConfigVersionSpec>,
    /// Cross-tool dependency version selectors.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub dependencies: mediapm_utils::Value::Raw<BTreeMap<String, ConfigVersionSpec>>,
    /// When a sync may reuse this tool's deployment instead of resolving again.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub recheck_seconds: mediapm_utils::Value::Raw<ToolRecheck>,
    /// Max ffmpeg input slot count.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "custom_deserializers::deserialize_raw_u32_from_number"
    )]
    pub max_input_slots: mediapm_utils::Value::Raw<u32>,
    /// Max ffmpeg output slot count.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "custom_deserializers::deserialize_raw_u32_from_number"
    )]
    pub max_output_slots: mediapm_utils::Value::Raw<u32>,
    /// How this tool's payload is staged, or missing for the library-wide default.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub payload_staging: mediapm_utils::Value::Raw<ConfigPayloadStaging>,
    /// Per-field runtime overrides. Absent fields keep preset/registry values.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub runtime: mediapm_utils::Value::Raw<ToolRuntimeOverride>,
}

impl ToolRequirement {
    /// Effective version spec (default: latest).
    #[must_use]
    pub fn version_spec_value(&self) -> ConfigVersionSpec {
        self.version_spec.clone().resolve(defaults::default_tool_version_spec).into_value()
    }
    /// Effective dependencies (default: empty).
    #[must_use]
    pub fn dependencies_map(&self) -> &BTreeMap<String, ConfigVersionSpec> {
        static EMPTY: std::sync::OnceLock<BTreeMap<String, ConfigVersionSpec>> =
            std::sync::OnceLock::new();
        self.dependencies.as_stated().unwrap_or_else(|| EMPTY.get_or_init(BTreeMap::new))
    }
    /// Effective recheck (default: always).
    #[must_use]
    pub fn recheck_seconds_value(&self) -> ToolRecheck {
        self.recheck_seconds.clone().resolve(ToolRecheck::default).into_value()
    }
    /// Effective max input slots (default: 64).
    #[must_use]
    pub fn max_input_slots_value(&self) -> u32 {
        self.max_input_slots.resolve(defaults::default_ffmpeg_max_input_slots).into_value()
    }
    /// Effective max output slots (default: 64).
    #[must_use]
    pub fn max_output_slots_value(&self) -> u32 {
        self.max_output_slots.resolve(defaults::default_ffmpeg_max_output_slots).into_value()
    }
    /// Effective payload staging (default: inherit).
    #[must_use]
    pub fn payload_staging_value(&self) -> ConfigPayloadStaging {
        self.payload_staging.clone().resolve(defaults::default_config_payload_staging).into_value()
    }
    /// Effective runtime override (default: empty).
    #[must_use]
    pub fn runtime_value(&self) -> ToolRuntimeOverride {
        self.runtime.clone().resolve(ToolRuntimeOverride::default).into_value()
    }
    /// Effective payload staging strategy given library default.
    #[must_use]
    pub fn effective_payload_staging(&self, library_default: PayloadStaging) -> PayloadStaging {
        self.payload_staging_value().resolve(library_default)
    }
}

/// Entry in the managed-tool registry tracking fetch/deployment metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolRegistryEntry {
    /// Tool identifier matching the key in `desired_tools`.
    pub tool_id: String,
    /// Human-readable version string. Has zero semantic use in state logic —
    /// version comparison, skip-if-up-to-date, and update decisions all use
    /// `canonical_version`. This field is informational only, populated by
    /// the provider Resolution layer. The provider determines the format; no
    /// prefix stripping or normalization is performed.
    pub version: String,
    /// Canonical version identifier for skip-if-up-to-date logic.
    /// Non-optional — always populated by the provisioning pipeline.
    /// Defaults to empty string (`""`) for backward-compat with old state files.
    #[serde(default)]
    pub canonical_version: String,
    /// blake3 hash of the `content_map` JSON (used for content-addressed identity).
    #[serde(default)]
    pub content_map_hash: String,
    /// Unix-nano timestamp when the payload was deployed (0 = not yet deployed).
    #[serde(default)]
    #[schemars(with = "u64")]
    pub deployed_at: mediapm_utils::Timestamp,
    /// The git tag that was resolved during the last resolve phase.
    /// `None` (JSON `null`) when the provider does not resolve from tags;
    /// empty strings never occur and are rejected at load. Any `None` field
    /// must carry a documented why-empty reason in the provider dispatch arm,
    /// the provider module doc, and `.agents/instructions/tool-provisioning.instructions.md`.
    #[serde(
        default,
        deserialize_with = "custom_deserializers::deserialize_optional_nonempty_string"
    )]
    pub resolved_tag: Option<String>,
    /// The version string that was resolved during the last resolve phase.
    /// `None` (JSON `null`) when the provider does not produce a version
    /// string; empty strings never occur and are rejected at load.
    /// Why-empty documentation applies (see `resolved_tag`).
    #[serde(
        default,
        deserialize_with = "custom_deserializers::deserialize_optional_nonempty_string"
    )]
    pub resolved_version: Option<String>,
    /// The VCS hash that was resolved during the last resolve phase.
    /// `None` (JSON `null`) when the provider does not resolve from hashes;
    /// empty strings never occur and are rejected at load. Why-empty
    /// documentation applies (see `resolved_tag`).
    #[serde(
        default,
        deserialize_with = "custom_deserializers::deserialize_optional_nonempty_string"
    )]
    pub resolved_vcs_hash: Option<String>,
}

/// Managed file record stored in persisted state.
///
/// Tracks each materialized output file with its originating media source,
/// variant name, and content hash for integrity verification.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ManagedFileRecord {
    /// Media source id that produced this file.
    pub media_id: String,
    /// Output variant name.
    pub variant: String,
    /// Content hash (blake3:...).
    pub hash: String,
}

/// Persisted mediapm machine state (`state.json`).
///
/// V5 format with `managed_files` (path → record map) and `managed_tools` (flat
/// tool deployment metadata list). It does not record per-media workflow
/// progress: the conductor records what each tool-call instance produced, and a
/// second copy in this document could disagree with it. No longer stores tool
/// requirements, active instances, last-materialization hash, or a queue of
/// workflows to force-rerun — explicit invalidation marks the recorded conductor
/// instance, and the document config owns everything the user authored.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaPmState {
    /// Schema version marker.
    #[serde(default = "defaults::default_mediapm_state_version")]
    pub version: u32,
    /// Managed files keyed by filesystem path.
    #[serde(default)]
    pub managed_files: BTreeMap<String, ManagedFileRecord>,
    /// Managed tool deployment metadata (flat list).
    #[serde(default)]
    pub managed_tools: Vec<ToolRegistryEntry>,
}

impl Default for MediaPmState {
    fn default() -> Self {
        Self {
            version: defaults::MEDIAPM_STATE_VERSION,
            managed_files: BTreeMap::new(),
            managed_tools: Vec::new(),
        }
    }
}

impl MediaPmState {
    /// Normalizes string fields in managed file records and tool entries.
    pub fn normalize(&mut self) {
        self.managed_files.retain(|path, record| {
            !path.trim().is_empty()
                && !record.media_id.trim().is_empty()
                && !record.hash.trim().is_empty()
        });
        self.managed_tools.retain(|entry| {
            !entry.canonical_version.trim().is_empty()
                || entry.resolved_tag.is_some()
                || entry.resolved_version.is_some()
                || entry.resolved_vcs_hash.is_some()
        });
    }
}

#[cfg(test)]
mod tests_runtime_consumers;

#[cfg(test)]
mod tests {
    use super::*;
    use mediapm_cas::VerifyTriggerStrategy;

    #[test]
    fn v10_contract_rejects_invalid_tool_runtime_counts() {
        for (field, value) in
            [("max_concurrent_calls", "0"), ("max_concurrent_calls", "-1"), ("max_retries", "-1")]
        {
            let source = format!(
                r#"{{ version = 10, tools = {{ "t" = {{ runtime = {{ {field} = {value} }} }} }} }}"#
            );
            let Err(error) = versions::validate_v10_document(&source) else {
                panic!("{field} = {value} must be rejected by the v10 contract")
            };
            assert!(error.to_string().contains(field), "error should name {field}: {error}");
        }

        for (field, value) in [
            ("max_concurrent_calls", "null"),
            ("max_concurrent_calls", "4"),
            ("max_retries", "0"),
            ("max_retries", "3"),
        ] {
            let source = format!(
                r#"{{ version = 10, tools = {{ "t" = {{ runtime = {{ {field} = {value} }} }} }} }}"#
            );
            versions::validate_v10_document(&source).unwrap_or_else(|_| {
                panic!("{field} = {value} must stay valid in the v10 contract")
            });
        }
    }

    #[test]
    fn config_to_verify_strategies_uses_conductor_defaults() {
        let strategies = MediaRuntimeStorage::default().to_verify_strategies();

        assert_eq!(
            strategies,
            vec![
                VerifyTriggerStrategy::Modified,
                VerifyTriggerStrategy::Sample { denominator: 1024 },
                VerifyTriggerStrategy::Stale { timeout: std::time::Duration::from_hours(720) },
            ]
        );
    }

    #[test]
    fn config_to_verify_strategies_disabled_policy_yields_nothing() {
        let mut storage = MediaRuntimeStorage::default();
        storage.cas.verify_on_read = mediapm_utils::Value::Resolved::Explicit(
            mediapm_conductor::config::VerifyOnReadConfig::DISABLED,
        );

        assert_eq!(storage.to_verify_strategies(), Vec::<VerifyTriggerStrategy>::new());
    }

    #[test]
    fn config_to_verify_strategies_reads_false_and_true() {
        let defaults = MediaRuntimeStorage::default().to_verify_strategies();
        for (value, expected) in
            [(serde_json::json!(false), Vec::new()), (serde_json::json!(true), defaults)]
        {
            let storage = MediaRuntimeStorage {
                cas: serde_json::from_value(serde_json::json!({ "verify_on_read": value }))
                    .expect("the shorthand decodes"),
                ..MediaRuntimeStorage::default()
            };
            assert_eq!(storage.to_verify_strategies(), expected);
        }
    }

    #[test]
    fn config_to_verify_strategies_reads_a_partial_object() {
        let storage = MediaRuntimeStorage {
            cas: serde_json::from_value(serde_json::json!({
                "verify_on_read": { "sample": { "denominator": 10 } },
            }))
            .expect("a partial object decodes"),
            ..MediaRuntimeStorage::default()
        };

        assert_eq!(
            storage.to_verify_strategies(),
            vec![
                VerifyTriggerStrategy::Modified,
                VerifyTriggerStrategy::Sample { denominator: 10 },
                VerifyTriggerStrategy::Stale { timeout: std::time::Duration::from_hours(720) },
            ]
        );
    }

    #[test]
    fn config_to_verify_strategies_keeps_max_sample_denominator() {
        let storage = MediaRuntimeStorage {
            cas: serde_json::from_value(serde_json::json!({
                "verify_on_read": { "always": false, "modified": false, "sample": { "denominator": u32::MAX }, "stale": false },
            }))
            .expect("u32::MAX is the largest denominator the CAS accepts"),
            ..MediaRuntimeStorage::default()
        };

        assert_eq!(
            storage.to_verify_strategies(),
            vec![VerifyTriggerStrategy::Sample { denominator: u32::MAX }]
        );
    }

    /// The all-false object is verification off: an empty list, not the
    /// defaults.
    #[test]
    fn config_to_verify_strategies_all_false_is_empty() {
        let storage = MediaRuntimeStorage {
            cas: serde_json::from_value(serde_json::json!({
                "verify_on_read": { "always": false, "modified": false, "sample": false, "stale": false },
            }))
            .expect("the all-false object decodes"),
            ..MediaRuntimeStorage::default()
        };

        assert_eq!(storage.to_verify_strategies(), Vec::<VerifyTriggerStrategy>::new());
    }

    /// Every enabled strategy keeps its parameter and the lifecycle TTL
    /// travels beside it, so neither is dropped on the way to a CAS open.
    #[test]
    fn cas_open_policy_keeps_strategy_parameters_and_the_ttl() {
        let storage = MediaRuntimeStorage {
            cas: mediapm_conductor::config::RuntimeCasConfig {
                verify_on_read: mediapm_utils::Value::Resolved::Explicit(
                    mediapm_conductor::config::VerifyOnReadConfig {
                        always: true,
                        modified: false,
                        sample: Some(mediapm_conductor::config::SampleVerifyConfig {
                            denominator: 7,
                        }),
                        stale: Some(mediapm_conductor::config::StaleVerifyConfig {
                            timeout_seconds: 42,
                        }),
                    },
                ),
                maintenance_interval_seconds: mediapm_utils::Value::Resolved::Explicit(
                    mediapm_conductor::defaults::DEFAULT_CAS_MAINTENANCE_INTERVAL_SECONDS,
                ),
                reconstructed_cache_ttl_seconds: mediapm_utils::Value::Resolved::Explicit(123),
            },
            ..MediaRuntimeStorage::default()
        };

        assert_eq!(
            storage.cas_open_policy(),
            (
                vec![
                    VerifyTriggerStrategy::Always,
                    VerifyTriggerStrategy::Sample { denominator: 7 },
                    VerifyTriggerStrategy::Stale { timeout: std::time::Duration::from_secs(42) },
                ],
                std::time::Duration::from_secs(123),
            )
        );
    }

    /// Absent tool-runtime overrides stay missing and serialize as an empty
    /// object; a stated `null` max-concurrent-calls means explicit unlimited and
    /// is distinct from an absent field.
    #[test]
    fn tool_runtime_override_wire_shape_omits_absent_and_preserves_explicit_null() {
        let absent = ToolRuntimeOverride::default();
        assert!(absent.is_empty());
        assert_eq!(serde_json::to_value(&absent).expect("serialize"), serde_json::json!({}));

        let decoded: ToolRuntimeOverride =
            serde_json::from_value(serde_json::json!({})).expect("decode");
        assert!(decoded.pure.is_missing());
        assert!(decoded.inherited_env_vars.is_missing());
        assert!(decoded.max_concurrent_calls.is_missing());
        assert!(decoded.max_retries.is_missing());
        assert!(decoded.is_empty());

        let explicit_null: ToolRuntimeOverride =
            serde_json::from_value(serde_json::json!({ "max_concurrent_calls": null }))
                .expect("decode");
        assert_eq!(
            explicit_null.max_concurrent_calls,
            mediapm_utils::Value::Raw::Stated(None),
            "null means explicit unlimited"
        );
        assert!(
            explicit_null.max_retries.is_missing(),
            "an absent max_retries must remain missing when another field is explicit"
        );
        assert_eq!(
            serde_json::to_value(&explicit_null).expect("serialize"),
            serde_json::json!({ "max_concurrent_calls": null })
        );
    }

    /// Explicit tool-runtime override values remain stated after round-trip, even
    /// when they equal the effective defaults.
    #[test]
    fn tool_runtime_override_explicit_values_stay_stated_after_round_trip() {
        let source = serde_json::json!({
            "pure": false,
            "inherited_env_vars": [],
            "max_concurrent_calls": null,
            "max_retries": 0
        });
        let decoded: ToolRuntimeOverride = serde_json::from_value(source.clone()).expect("decode");
        assert_eq!(decoded.pure, mediapm_utils::Value::Raw::Stated(false));
        assert_eq!(
            decoded.inherited_env_vars,
            mediapm_utils::Value::Raw::Stated(Vec::<String>::new())
        );
        assert_eq!(decoded.max_concurrent_calls, mediapm_utils::Value::Raw::Stated(None));
        assert_eq!(decoded.max_retries, mediapm_utils::Value::Raw::Stated(0));
        assert_eq!(serde_json::to_value(&decoded).expect("serialize"), source);
    }

    /// Absent tool-requirement fields stay missing and serialize as an empty
    /// object.
    #[test]
    fn tool_requirement_omits_absent_fields_on_serialize() {
        let requirement = ToolRequirement::default();
        assert_eq!(serde_json::to_value(&requirement).expect("serialize"), serde_json::json!({}));

        let decoded: ToolRequirement =
            serde_json::from_value(serde_json::json!({})).expect("decode");
        assert!(decoded.version_spec.is_missing());
        assert!(decoded.dependencies.is_missing());
        assert!(decoded.recheck_seconds.is_missing());
        assert!(decoded.max_input_slots.is_missing());
        assert!(decoded.max_output_slots.is_missing());
        assert!(decoded.payload_staging.is_missing());
        assert!(decoded.runtime.is_missing());
    }

    /// Explicit tool-requirement values remain stated after round-trip, even
    /// when they equal the resolved defaults.
    #[test]
    fn tool_requirement_explicit_default_valued_fields_stay_stated_after_round_trip() {
        let requirement = ToolRequirement {
            version_spec: mediapm_utils::Value::Raw::Stated(
                super::defaults::default_tool_version_spec(),
            ),
            dependencies: mediapm_utils::Value::Raw::Stated(std::collections::BTreeMap::new()),
            recheck_seconds: mediapm_utils::Value::Raw::Stated(ToolRecheck::default()),
            max_input_slots: mediapm_utils::Value::Raw::Stated(
                super::defaults::default_ffmpeg_max_input_slots(),
            ),
            max_output_slots: mediapm_utils::Value::Raw::Stated(
                super::defaults::default_ffmpeg_max_output_slots(),
            ),
            payload_staging: mediapm_utils::Value::Raw::Stated(
                super::defaults::default_config_payload_staging(),
            ),
            runtime: mediapm_utils::Value::Raw::Stated(ToolRuntimeOverride::default()),
        };

        let encoded = serde_json::to_value(&requirement).expect("serialize");
        let object = encoded.as_object().expect("tool requirement serializes as object");
        for key in [
            "version_spec",
            "dependencies",
            "recheck_seconds",
            "max_input_slots",
            "max_output_slots",
            "payload_staging",
            "runtime",
        ] {
            assert!(
                object.contains_key(key),
                "explicit field `{key}` must be serialized: {encoded}"
            );
        }

        let decoded: ToolRequirement = serde_json::from_value(encoded.clone()).expect("decode");
        assert!(decoded.version_spec.is_stated());
        assert!(decoded.dependencies.is_stated());
        assert!(decoded.recheck_seconds.is_stated());
        assert!(decoded.max_input_slots.is_stated());
        assert!(decoded.max_output_slots.is_stated());
        assert!(decoded.payload_staging.is_stated());
        assert!(decoded.runtime.is_stated());
        assert_eq!(serde_json::to_value(&decoded).expect("re-serialize"), encoded);
    }
}

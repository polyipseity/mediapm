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

/// Resolved auth configuration (`runtime.mediapm.auth` in v18).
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

/// Resolved runtime config for mediapm (v18 model).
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
    #[serde(default, skip_serializing_if = "PureOverride::is_inherit")]
    pub pure: PureOverride,
    /// Extra inherited env var names to union with preset/registry names.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inherited_env_vars: Vec<String>,
    /// Max concurrent calls override. Absent means inherit preset/registry default.
    /// `Unlimited` maps to conductor `null` (no cap).
    #[serde(default, skip_serializing_if = "MaxConcurrentCallsOverride::is_inherit")]
    pub max_concurrent_calls: MaxConcurrentCallsOverride,
    /// Max retries override. Absent means inherit preset/registry default.
    #[serde(default, skip_serializing_if = "MaxRetriesOverride::is_inherit")]
    pub max_retries: MaxRetriesOverride,
}

impl ToolRuntimeOverride {
    /// Returns `true` when no field overrides anything.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pure.is_inherit()
            && self.inherited_env_vars.is_empty()
            && self.max_concurrent_calls.is_inherit()
            && self.max_retries.is_inherit()
    }
}

/// Tri-state purity override for a tool runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PureOverride {
    /// Keep the preset/registry value.
    #[default]
    Inherit,
    /// Force an explicit purity value (`true` = pure, `false` = impure).
    Set(bool),
}

impl PureOverride {
    #[must_use]
    pub const fn is_inherit(&self) -> bool {
        matches!(self, Self::Inherit)
    }
}

impl Serialize for PureOverride {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Inherit => serializer.serialize_none(),
            Self::Set(v) => serializer.serialize_bool(*v),
        }
    }
}

impl<'de> Deserialize<'de> for PureOverride {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Option::<bool>::deserialize(deserializer)?;
        Ok(match value {
            None => Self::Inherit,
            Some(v) => Self::Set(v),
        })
    }
}

/// Optional max-concurrent-calls override.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MaxConcurrentCallsOverride {
    /// Keep the preset/registry value.
    #[default]
    Inherit,
    /// Explicitly set (None = unlimited, Some = cap).
    Set(Option<usize>),
}

impl MaxConcurrentCallsOverride {
    #[must_use]
    pub const fn is_inherit(&self) -> bool {
        matches!(self, Self::Inherit)
    }
}

impl Serialize for MaxConcurrentCallsOverride {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Inherit | Self::Set(None) => serializer.serialize_none(), // explicit unlimited; field presence handled by caller
            Self::Set(Some(n)) => serializer.serialize_u64(*n as u64),
        }
    }
}

impl<'de> Deserialize<'de> for MaxConcurrentCallsOverride {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Absent handled by serde default; explicit null => unlimited; number => limited.
        let value = serde_json::Value::deserialize(deserializer)?;
        match value {
            serde_json::Value::Null => Ok(Self::Set(None)),
            serde_json::Value::Number(n) => {
                let Some(u) = n.as_u64() else {
                    return Err(serde::de::Error::custom(
                        "max_concurrent_calls must be null or a positive integer",
                    ));
                };
                let u = usize::try_from(u).map_err(serde::de::Error::custom)?;
                if u == 0 {
                    return Err(serde::de::Error::custom(
                        "max_concurrent_calls must be null or >= 1 (0 is invalid)",
                    ));
                }
                Ok(Self::Set(Some(u)))
            }
            _ => Err(serde::de::Error::custom(
                "max_concurrent_calls must be null or a positive integer",
            )),
        }
    }
}

/// Optional max-retries override.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MaxRetriesOverride {
    /// Keep the preset/registry value.
    #[default]
    Inherit,
    /// Override verbatim.
    Value(usize),
}

impl MaxRetriesOverride {
    #[must_use]
    pub const fn is_inherit(&self) -> bool {
        matches!(self, Self::Inherit)
    }
}

impl Serialize for MaxRetriesOverride {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Inherit => serializer.serialize_none(),
            Self::Value(n) => serializer.serialize_u64(*n as u64),
        }
    }
}

impl<'de> Deserialize<'de> for MaxRetriesOverride {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        match value {
            serde_json::Value::Number(n) => {
                let Some(u) = n.as_u64() else {
                    return Err(serde::de::Error::custom(
                        "max_retries must be a non-negative integer",
                    ));
                };
                let u = usize::try_from(u).map_err(serde::de::Error::custom)?;
                Ok(Self::Value(u))
            }
            _ => Err(serde::de::Error::custom("max_retries must be a non-negative integer")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolRequirement {
    /// Version specification: "latest", "inherit", or { `vcs_hash`?, version?, tag? }.
    #[serde(default = "defaults::default_tool_version_spec")]
    pub version_spec: ConfigVersionSpec,
    /// Cross-tool dependency version selectors.
    #[serde(default)]
    pub dependencies: BTreeMap<String, ConfigVersionSpec>,
    /// When a sync may reuse this tool's deployment instead of resolving again.
    ///
    /// The name is historical: it holds a word or a count of seconds. Renaming it
    /// was the alternative, and it was not worth a second change in the same hop.
    #[serde(
        default,
        with = "custom_deserializers::tool_recheck_wire",
        skip_serializing_if = "ToolRecheck::is_default"
    )]
    pub recheck_seconds: ToolRecheck,
    /// Max ffmpeg input slot count.
    ///
    /// Restricted to `ffmpeg`; other tools must not set this field. Omitted
    /// from serialization when equal to the default so non-ffmpeg tool
    /// requirements stay free of ffmpeg-only fields.
    #[serde(
        default = "defaults::default_ffmpeg_max_input_slots",
        deserialize_with = "custom_deserializers::deserialize_u32_from_number",
        skip_serializing_if = "defaults::is_default_ffmpeg_max_input_slots"
    )]
    pub max_input_slots: u32,
    /// Max ffmpeg output slot count.
    ///
    /// Restricted to `ffmpeg`; other tools must not set this field. Omitted
    /// from serialization when equal to the default so non-ffmpeg tool
    /// requirements stay free of ffmpeg-only fields.
    #[serde(
        default = "defaults::default_ffmpeg_max_output_slots",
        deserialize_with = "custom_deserializers::deserialize_u32_from_number",
        skip_serializing_if = "defaults::is_default_ffmpeg_max_output_slots"
    )]
    pub max_output_slots: u32,
    /// How this tool's payload is staged, or `Inherit` for the library-wide
    /// default in
    /// [`mediapm_conductor::config::RuntimeConductorProvisionedToolsConfig::payload_staging_strategy`].
    ///
    /// Omitted from serialization when inherited, so a document states only the
    /// tools that chose differently.
    #[serde(
        default = "defaults::default_config_payload_staging",
        skip_serializing_if = "defaults::is_inherit_config_payload_staging"
    )]
    pub payload_staging: ConfigPayloadStaging,
    /// Per-field runtime overrides. Absent fields keep preset/registry values.
    #[serde(default, skip_serializing_if = "ToolRuntimeOverride::is_empty")]
    pub runtime: ToolRuntimeOverride,
}

impl Default for ToolRequirement {
    fn default() -> Self {
        Self {
            version_spec: ConfigVersionSpec::Latest,
            dependencies: BTreeMap::new(),
            recheck_seconds: ToolRecheck::Always,
            max_input_slots: defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS,
            max_output_slots: defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS,
            payload_staging: defaults::default_config_payload_staging(),
            runtime: ToolRuntimeOverride::default(),
        }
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
        storage.cas.verify_on_read = mediapm_utils::value::Resolved::Explicit(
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
                verify_on_read: mediapm_utils::value::Resolved::Explicit(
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
                maintenance_interval_seconds: mediapm_utils::value::Resolved::Explicit(
                    mediapm_conductor::defaults::DEFAULT_CAS_MAINTENANCE_INTERVAL_SECONDS,
                ),
                reconstructed_cache_ttl_seconds: mediapm_utils::value::Resolved::Explicit(123),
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
}

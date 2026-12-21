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
pub mod versions;

pub use hierarchy_types::{
    HierarchyEntry, HierarchyEntryKind, HierarchyFolderRenameRule, HierarchyNode,
    HierarchyNodeKind, HierarchyPath, PlaylistFormat, PlaylistItemRef, PlaylistOutputMode,
    SanitizeNamesConfig, flatten_hierarchy_value, nest_hierarchy_value, regex_variant_selector,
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

use crate::error::MediaPmError;

/// Payload staging choice carried by a tool requirement.
///
/// Re-exported because [`ToolRequirement::payload_staging`] is part of the
/// document model, so a caller that builds or inspects a requirement has to be
/// able to name the type without reaching into the conductor crate.
pub use mediapm_conductor::ConfigPayloadStaging;
/// Payload staging strategy a choice resolves to.
///
/// Re-exported beside [`ConfigPayloadStaging`]: both appear on the document
/// surface ([`RuntimeMaterializationConfig::payload_staging`] and
/// [`ToolRequirement::payload_staging`]).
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

/// Rejects a materialization preference order that states nothing.
///
/// An empty list has no method to try, so a run that honoured it would fail
/// every entry, and a repeated method is a list that claims a second chance
/// it does not have. Both are rejected here rather than at the call site so
/// every deserializer of this knob states the same rule.
///
/// # Errors
///
/// Returns the message describing the first violation, suitable for
/// `serde::de::Error::custom`.
pub fn validate_materialization_preference_order(
    methods: &[MaterializationMethod],
) -> Result<(), String> {
    if methods.is_empty() {
        return Err("materialization_preference_order must be non-empty".to_string());
    }

    let mut seen = std::collections::BTreeSet::new();
    for method in methods {
        if !seen.insert(method) {
            return Err(format!(
                "duplicate materialization method '{method:?}' in preference order"
            ));
        }
    }

    Ok(())
}

/// Deserializes the materialization preference order.
///
/// # Errors
///
/// Returns a deserialization error when an entry is neither a method-name
/// string nor an object with a string `method` field, when the resulting list
/// is empty, or when the list repeats a method.
pub fn deserialize_materialization_preference_order<'de, D>(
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

    validate_materialization_preference_order(&methods).map_err(serde::de::Error::custom)?;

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

/// Verify-on-read trigger strategy name (S-E3).
///
/// Mirrors the [`mediapm_cas::VerifyTriggerStrategy`] variant set: `always`,
/// `modified`, `sample`, `stale`.  Unknown names fail fast at the serde
/// boundary instead of being silently ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyStrategy {
    /// Verify every read.
    Always,
    /// Verify when the on-disk artifact differs from the recorded hash.
    Modified,
    /// Verify a sampled fraction of reads.
    Sample,
    /// Verify when the recorded artifact is older than the stale timeout.
    Stale,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimePathsConfig {
    #[serde(default)]
    pub mediapm_dir: PathBuf,
    #[serde(default)]
    pub hierarchy_root_dir: PathBuf,
    #[serde(default)]
    pub mediapm_state_config: PathBuf,
    #[serde(default)]
    pub conductor_config: PathBuf,
    #[serde(default)]
    pub conductor_generated_config: PathBuf,
    #[serde(default)]
    pub conductor_state_config: PathBuf,
    #[serde(default)]
    pub conductor_schema_dir: PathBuf,
    #[serde(default)]
    pub mediapm_schema_dir: PathBuf,
    #[serde(default)]
    pub env_file: PathBuf,
    #[serde(default)]
    pub env_generated_file: PathBuf,
}

/// Resolved auth configuration.
///
/// `file` is an empty path when unset, which the path-override machinery
/// treats as "use the runtime default" (the same rule as other path fields).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// Full path to the versioned credential store.
    ///
    /// An empty path means the default (`<runtime_root>/auth.json`).
    #[serde(default)]
    pub file: PathBuf,
    /// Refresh an expired access token before a credential-using action.
    #[serde(default = "defaults::default_auth_auto_refresh")]
    pub auto_refresh: bool,
    /// Identity-cache TTL in seconds for services that cache identity.
    #[serde(default = "defaults::default_auth_identity_cache_ttl_seconds")]
    pub identity_cache_ttl_seconds: u64,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            file: PathBuf::new(),
            auto_refresh: defaults::default_auth_auto_refresh(),
            identity_cache_ttl_seconds: defaults::default_auth_identity_cache_ttl_seconds(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMaterializationConfig {
    #[serde(
        default = "defaults::default_materialization_preference_order",
        deserialize_with = "deserialize_materialization_preference_order"
    )]
    pub materialization_preference_order: Vec<MaterializationMethod>,
    #[serde(default = "defaults::default_verify_materialization")]
    pub verify_materialization: bool,
    /// Strategy a tool takes when it names none.
    ///
    /// This is the library-wide default every `inherit` tool resolves to, and
    /// `in_place` when the document states nothing.
    #[serde(default = "defaults::default_payload_staging")]
    pub payload_staging: PayloadStaging,
}

/// Builds the config-validation error for a verification list that disables checks.
fn empty_verify_on_read_error() -> MediaPmError {
    MediaPmError::ConfigValidation {
        code: "MPM-E004",
        context: "verify_on_read in mediapm runtime config".to_string(),
        detail: "verify_on_read must be non-empty: name at least one verify strategy".to_string(),
        suggestion: "use one or more of: always, modified, sample, stale".to_string(),
    }
}

/// Builds the config-validation error for a sampling rate the CAS cannot hold.
fn oversized_sample_denominator_error(denominator: u64) -> MediaPmError {
    MediaPmError::ConfigValidation {
        code: "MPM-E004",
        context: "verify_on_read_sample_denominator in mediapm runtime config".to_string(),
        detail: format!(
            "verify_on_read_sample_denominator {denominator} exceeds u32::MAX ({})",
            u32::MAX
        ),
        suggestion: format!("use a denominator from 0 through {}", u32::MAX),
    }
}

/// Refuses verification config that would turn checks off or change the sampled rate.
///
/// This is checked at the config boundary, where the `u64` document value meets
/// the CAS's `u32` denominator, so an oversized value fails instead of being
/// silently clamped to a different sampling rate.
///
/// # Errors
///
/// Returns a [`MediaPmError::ConfigValidation`] when the strategy list is empty
/// or the sample denominator is above `u32::MAX`.
fn validate_verify_config(config: &RuntimeVerificationConfig) -> Result<(), MediaPmError> {
    if config.verify_on_read.is_empty() {
        return Err(empty_verify_on_read_error());
    }
    if config.verify_on_read_sample_denominator > u64::from(u32::MAX) {
        return Err(oversized_sample_denominator_error(config.verify_on_read_sample_denominator));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeVerificationConfig {
    #[serde(default = "defaults::default_verify_on_read")]
    pub verify_on_read: Vec<VerifyStrategy>,
    #[serde(default = "defaults::default_verify_on_read_sample_denominator")]
    pub verify_on_read_sample_denominator: u64,
    #[serde(default = "defaults::default_verify_on_read_stale_timeout_secs")]
    pub verify_on_read_stale_timeout_secs: u64,
}

/// The derived default would zero every field and leave no trigger at all,
/// silently turning verification off for callers that build storage with
/// `..Default::default()`. These are the same values the serde defaults and
/// the conductor surface resolve, so an unset knob always verifies.
impl Default for RuntimeVerificationConfig {
    fn default() -> Self {
        Self {
            verify_on_read: defaults::default_verify_on_read(),
            verify_on_read_sample_denominator: defaults::default_verify_on_read_sample_denominator(
            ),
            verify_on_read_stale_timeout_secs: defaults::default_verify_on_read_stale_timeout_secs(
            ),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeCachingConfig {
    #[serde(default = "defaults::default_reconstructed_cache_ttl_seconds")]
    pub reconstructed_cache_ttl_seconds: u64,
}

/// Runtime lifecycle (instance GC and the background sweep cadence).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeLifecycleConfig {
    /// Conductor instance GC time-to-live in seconds (default 259200, 3 days).
    #[serde(default = "defaults::default_instance_ttl_seconds")]
    pub instance_ttl_seconds: u64,
    /// Seconds between background GC passes (default 86400, one day).
    #[serde(default = "defaults::default_background_gc_interval_seconds")]
    pub background_gc_interval_seconds: u64,
    /// How long an unused provisioned tool entry survives a sweep (default
    /// 86400, one day). Zero expires every entry at the next sweep.
    #[serde(default = "defaults::default_provisioned_tool_ttl_seconds")]
    pub provisioned_tool_ttl_seconds: u64,
}

/// Every lifecycle knob defaults to the documented value rather than `0`.
///
/// The derived `Default` would zero the plain `u64` fields, and this type sits
/// behind `MediaRuntimeStorage::default()`, which every constructor path and
/// the CLI's `MediaRuntimeStorage { ..Default::default() }` build on. A zero
/// TTL handed to the conductor means immediate eviction on the first sweep, so
/// the built-in defaults (259200 / 86400 / 86400) are what an unset lifecycle
/// must resolve to.
impl Default for RuntimeLifecycleConfig {
    fn default() -> Self {
        Self {
            instance_ttl_seconds: defaults::default_instance_ttl_seconds(),
            background_gc_interval_seconds: defaults::default_background_gc_interval_seconds(),
            provisioned_tool_ttl_seconds: defaults::default_provisioned_tool_ttl_seconds(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeEnvironmentConfig {
    #[serde(default)]
    pub inherited_env_vars: BTreeMap<String, Vec<String>>,
    #[serde(default = "defaults::default_profiler_enabled")]
    pub profiler_enabled: bool,
}

/// Policy for the conductor-owned instance-key secret.
///
/// Mirrors the conductor's two policy booleans so a `mediapm.ncl` can narrow
/// the keyed mode just as a conductor document can. Secret bytes never appear
/// here: this is policy only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceKeySecretConfig {
    /// Whether keyed derivation is enabled.
    #[serde(default = "defaults::default_instance_key_secret_use")]
    pub use_secret: bool,
    /// Whether generated-format and entropy checks apply.
    #[serde(default = "defaults::default_instance_key_secret_require_generated_format")]
    pub require_generated_format: bool,
}

impl Default for InstanceKeySecretConfig {
    fn default() -> Self {
        Self {
            use_secret: defaults::default_instance_key_secret_use(),
            require_generated_format:
                defaults::default_instance_key_secret_require_generated_format(),
        }
    }
}

/// Grouped step-output policy shared with the conductor.
///
/// The conductor owns the effective settings at run time; mediapm carries the
/// same grouped fields so a document states one policy and sync stamps it into
/// the generated conductor document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeStepOutputConfig {
    /// Whether a successful run's captured outputs are written.
    #[serde(default = "defaults::default_step_output_save")]
    pub save: bool,
    /// Retention for written run directories, in seconds; `None` never expires.
    #[serde(default = "defaults::default_step_output_retention_seconds")]
    pub retention_seconds: Option<u64>,
}

impl Default for RuntimeStepOutputConfig {
    fn default() -> Self {
        Self {
            save: defaults::default_step_output_save(),
            retention_seconds: defaults::default_step_output_retention_seconds(),
        }
    }
}

/// Runtime storage and behavior overrides for mediapm document processing.
///
/// Fields here use `#[serde(default)]` to fill in defaults when omitted.
/// A path-override field is a plain [`PathBuf`]: an empty one means the field
/// is unset, which is how a document says nothing about that path. The
/// service resolves an empty value to `None` when it builds
/// `MediaPmPathOverrides`, and [`MediaPmPaths`](crate::paths::MediaPmPaths)
/// computes the default for every path whose override is `None`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaRuntimeStorage {
    pub paths: RuntimePathsConfig,
    pub materialization: RuntimeMaterializationConfig,
    pub verification: RuntimeVerificationConfig,
    pub caching: RuntimeCachingConfig,
    pub lifecycle: RuntimeLifecycleConfig,
    pub environment: RuntimeEnvironmentConfig,
    /// Grouped step-output policy mirrored into the conductor document.
    #[serde(default)]
    pub step_output: RuntimeStepOutputConfig,
    /// Auth settings (credential store path, refresh policy, identity cache).
    #[serde(default)]
    pub auth: AuthConfig,
    /// Policy for the conductor-owned instance-key secret.
    #[serde(default)]
    pub instance_key_secret: InstanceKeySecretConfig,
    #[serde(default = "defaults::default_path_sanitization")]
    pub path_sanitization: SanitizeNamesConfig,

    #[serde(default, skip)]
    pub tools: BTreeMap<String, ToolRequirement>,
    /// One of three exceptions to the no-`Option` policy (see
    /// [`Self::self_binary_dir_override`]): a field a caller sets after the
    /// document is resolved, because a cache root is a host fact rather than
    /// document policy. `mediapm --tool-cache-dir` and every hermetic test
    /// route set it; unset resolves the OS user cache.
    #[doc(hidden)]
    #[serde(skip)]
    pub cache_root_override: Option<PathBuf>,
    /// Provisioned-tool TTL set by `--provisioned-tool-ttl-seconds` or its
    /// environment variable.
    ///
    /// The third field a caller sets after the document is resolved, beside
    /// [`Self::cache_root_override`] and
    /// [`Self::self_binary_dir_override`]: an `Option` rather than a
    /// sentinel value, because `0` and the built-in default are both real TTLs
    /// an explicit flag may mean.
    /// [`merge_runtime_storage`](crate::merge_runtime_storage) lets it win over
    /// the document's `lifecycle.provisioned_tool_ttl_seconds`.
    #[doc(hidden)]
    #[serde(skip)]
    pub provisioned_tool_ttl_override: Option<u64>,
    /// Directory standing in for the running binary's directory.
    ///
    /// Another field a caller sets after the document is resolved, beside
    /// [`Self::cache_root_override`]: where the executable's per-platform
    /// siblings live is a host fact, not document policy. The provisioner
    /// resolves `libexec/mediapm/<release-name>` under it. Hermetic tests point
    /// it at stand-in fixtures; unset resolves `MEDIAPM_SELF_BINARY_DIR` first
    /// and the running executable's own directory last.
    #[doc(hidden)]
    #[serde(default, skip)]
    pub self_binary_dir_override: Option<PathBuf>,
}

impl MediaRuntimeStorage {
    /// Map the typed verify-on-read configuration to CAS enum variants.
    ///
    /// The strategy names are closed at the serde boundary (S-E3), so every
    /// decoded name maps to exactly one CAS variant. A zero denominator still
    /// means "sample every read"; values above `u32::MAX` are refused before
    /// the narrowing conversion, never truncated.
    ///
    /// # Errors
    ///
    /// Returns a [`MediaPmError::ConfigValidation`] when the strategy list is
    /// empty or the sample denominator cannot fit in the CAS's `u32` field.
    pub fn to_verify_strategies(
        &self,
    ) -> Result<Vec<mediapm_cas::VerifyTriggerStrategy>, MediaPmError> {
        use mediapm_cas::VerifyTriggerStrategy;

        validate_verify_config(&self.verification)?;
        let denominator = u32::try_from(self.verification.verify_on_read_sample_denominator)
            .map_err(|_| {
                oversized_sample_denominator_error(
                    self.verification.verify_on_read_sample_denominator,
                )
            })?;

        Ok(self
            .verification
            .verify_on_read
            .iter()
            .map(|strategy| match strategy {
                VerifyStrategy::Always => VerifyTriggerStrategy::Always,
                VerifyStrategy::Modified => VerifyTriggerStrategy::Modified,
                VerifyStrategy::Sample => {
                    VerifyTriggerStrategy::Sample { denominator: denominator.max(1) }
                }
                VerifyStrategy::Stale => VerifyTriggerStrategy::Stale {
                    timeout: std::time::Duration::from_secs(
                        self.verification.verify_on_read_stale_timeout_secs,
                    ),
                },
            })
            .collect())
    }
}

impl Default for MediaRuntimeStorage {
    fn default() -> Self {
        MediaRuntimeStorage {
            paths: RuntimePathsConfig::default(),
            materialization: RuntimeMaterializationConfig::default(),
            verification: RuntimeVerificationConfig::default(),
            caching: RuntimeCachingConfig::default(),
            lifecycle: RuntimeLifecycleConfig::default(),
            environment: RuntimeEnvironmentConfig::default(),
            step_output: RuntimeStepOutputConfig::default(),
            auth: AuthConfig::default(),
            instance_key_secret: InstanceKeySecretConfig::default(),
            path_sanitization: defaults::default_path_sanitization(),

            tools: BTreeMap::new(),
            cache_root_override: None,
            provisioned_tool_ttl_override: None,
            self_binary_dir_override: None,
        }
    }
}

#[derive(Debug, Clone)]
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
    /// Explicit impurity override. Absent means inherit preset/registry default.
    #[serde(default, skip_serializing_if = "ImpureOverride::is_inherit")]
    pub impure: ImpureOverride,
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
        self.impure.is_inherit()
            && self.inherited_env_vars.is_empty()
            && self.max_concurrent_calls.is_inherit()
            && self.max_retries.is_inherit()
    }
}

/// Tri-state impurity override for a tool runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ImpureOverride {
    /// Keep the preset/registry value.
    #[default]
    Inherit,
    /// Force an explicit value.
    Set(bool),
}

impl ImpureOverride {
    #[must_use]
    pub const fn is_inherit(&self) -> bool {
        matches!(self, Self::Inherit)
    }
}

impl Serialize for ImpureOverride {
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

impl<'de> Deserialize<'de> for ImpureOverride {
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
    /// default in [`RuntimeMaterializationConfig::payload_staging`].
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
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
    fn config_to_verify_strategies_rejects_empty_verify_on_read() {
        let mut storage = MediaRuntimeStorage::default();
        storage.verification.verify_on_read.clear();

        let error =
            storage.to_verify_strategies().expect_err("an empty strategy list must be rejected");

        assert_eq!(error.code(), "MPM-E004");
        match error {
            MediaPmError::ConfigValidation { code, context, detail, suggestion } => {
                assert_eq!(code, "MPM-E004");
                assert!(context.contains("verify_on_read"));
                assert!(detail.contains("verify_on_read must be non-empty"));
                assert!(suggestion.contains("always"));
            }
            other => panic!("expected a config validation error, got {other:?}"),
        }
    }

    #[test]
    fn config_to_verify_strategies_rejects_oversized_sample_denominator() {
        let mut storage = MediaRuntimeStorage::default();
        storage.verification.verify_on_read = vec![VerifyStrategy::Sample];
        let oversized = u64::from(u32::MAX) + 1;
        storage.verification.verify_on_read_sample_denominator = oversized;

        let error = storage
            .to_verify_strategies()
            .expect_err("a denominator above u32::MAX must be rejected");

        assert_eq!(error.code(), "MPM-E004");
        match error {
            MediaPmError::ConfigValidation { code, context, detail, suggestion } => {
                assert_eq!(code, "MPM-E004");
                assert!(context.contains("verify_on_read_sample_denominator"));
                assert!(detail.contains(&format!("{oversized}")));
                assert!(detail.contains("u32::MAX"));
                assert!(suggestion.contains(&format!("{}", u32::MAX)));
            }
            other => panic!("expected a config validation error, got {other:?}"),
        }
    }

    #[test]
    fn config_to_verify_strategies_keeps_default_strategies() {
        let strategies = MediaRuntimeStorage::default()
            .to_verify_strategies()
            .expect("the default strategy list must stay valid");

        assert_eq!(
            strategies,
            vec![
                VerifyTriggerStrategy::Modified,
                VerifyTriggerStrategy::Sample { denominator: 100 },
            ]
        );
    }

    #[test]
    fn config_to_verify_strategies_keeps_max_sample_denominator() {
        let mut storage = MediaRuntimeStorage::default();
        storage.verification.verify_on_read = vec![VerifyStrategy::Sample];
        storage.verification.verify_on_read_sample_denominator = u64::from(u32::MAX);

        let strategies = storage
            .to_verify_strategies()
            .expect("u32::MAX is the largest denominator the CAS accepts");

        assert_eq!(strategies, vec![VerifyTriggerStrategy::Sample { denominator: u32::MAX }]);
    }
}

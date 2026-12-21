//! Latest runtime storage boundary types and resolver.
//!
//! This module holds the `*Latest` boundary structs for runtime storage
//! overrides and the resolver that maps a boundary value into the resolved
//! [`MediaRuntimeStorage`] model. Keeping these version-specific boundary
//! types here (rather than in `config/mod.rs`) mirrors the conductor
//! convention: `config/mod.rs` owns resolved types only; version-specific
//! types and `From` bridges live under `versions/`.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - This file is the only Rust carrier of the active schema's wire shape. The
//!   versioned *contracts* and every migration are in `v1.ncl`–`v13.ncl`; this
//!   file must never grow a second migration implementation.
//! - `MediaRuntimeStorage::from_boundary` is the one place the boundary family
//!   is resolved into the option-free resolved model; it lives in
//!   `config/mod.rs` and delegates here.
//! - Do not add fields here that the active `v13.ncl` does not also declare. A field the
//!   Nickel contract rejects and the Rust boundary accepts is a document that
//!   validates in one pipeline and fails in the other.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use mediapm_conductor::PayloadStaging;

use super::super::{
    MaterializationMethod, MediaRuntimeStorage, RuntimeBasePaths, SanitizeNamesConfig,
    ToolRequirement, VerifyStrategy, defaults,
};

// The runtime records below and their parent are closed, like every persisted
// boundary shape. `load_mediapm_document` evaluates the Nickel source and
// deserializes the result without applying the active Nickel contract, so this boundary is the
// only place a misspelt key can be rejected: a `materialization` record read
// through a tolerant struct would drop the typo and leave the document running
// the default the user meant to override.

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimePathsConfigLatest {
    #[serde(default)]
    pub mediapm_dir: Option<String>,
    #[serde(default)]
    pub hierarchy_root_dir: Option<String>,
    #[serde(default)]
    pub mediapm_state_config: Option<String>,
    #[serde(default)]
    pub conductor_config: Option<String>,
    #[serde(default)]
    pub conductor_generated_config: Option<String>,
    #[serde(default)]
    pub conductor_state_config: Option<String>,
    #[serde(default)]
    pub conductor_schema_dir: Option<String>,
    #[serde(default)]
    pub mediapm_schema_dir: Option<String>,
    #[serde(default)]
    pub env_file: Option<String>,
    #[serde(default)]
    pub env_generated_file: Option<String>,
}

/// Wire shape of the `auth` config block.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct AuthConfigLatest {
    /// Full path to the versioned credential store.
    ///
    /// `None` means use the default (`<runtime_root>/auth.json`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// Refresh an expired access token before a credential-using action.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_refresh: Option<bool>,
    /// Identity-cache TTL in seconds for services that cache identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_cache_ttl_seconds: Option<u64>,
}

impl AuthConfigLatest {
    /// Returns `true` when no auth knob is set.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.file.is_none()
            && self.auto_refresh.is_none()
            && self.identity_cache_ttl_seconds.is_none()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMaterializationConfigLatest {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_materialization_preference_order"
    )]
    pub materialization_preference_order: Option<Vec<MaterializationMethod>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_materialization: Option<bool>,
    /// Strategy a tool takes when it names none.
    ///
    /// `None` means the document did not choose, and the library-wide default
    /// applies; a present value is the library-wide choice a `"inherit"` tool
    /// resolves to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_staging: Option<PayloadStaging>,
}

/// Deserializes the boundary's optional materialization preference order.
///
/// `None` stays `None`, so an absent knob still means "the default order".
/// A present list goes through the same rule the resolved type uses, because
/// the document path reads this field and never the resolved one: an empty
/// list would otherwise reach the materializer and leave every entry with no
/// method to try.
///
/// # Errors
///
/// Returns a deserialization error when a present list is empty or repeats a
/// method.
fn deserialize_optional_materialization_preference_order<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<MaterializationMethod>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let methods = Option::<Vec<MaterializationMethod>>::deserialize(deserializer)?;

    if let Some(methods) = &methods {
        super::super::validate_materialization_preference_order(methods)
            .map_err(serde::de::Error::custom)?;
    }

    Ok(methods)
}

/// Resolves the library-wide staging strategy a boundary value names.
///
/// An unset boundary field means the default strategy, which is `in_place`.
/// This is the single place that rule lives, so the resolver below and
/// [`super::MediaPmDocument::effective_payload_staging`] cannot disagree about
/// what a document that chose nothing actually asked for.
pub(crate) fn resolved_library_payload_staging(
    materialization: &RuntimeMaterializationConfigLatest,
) -> PayloadStaging {
    materialization.payload_staging.unwrap_or_else(defaults::default_payload_staging)
}

/// Resolves the materialization preference order a boundary value names.
///
/// An unset boundary field means the default order; a present one is returned
/// as written. This is the single place that rule lives, so the resolver below
/// and [`super::resolve_materialization_preference_order`] cannot disagree.
pub(crate) fn resolved_materialization_preference_order(
    materialization: &RuntimeMaterializationConfigLatest,
) -> Vec<MaterializationMethod> {
    materialization
        .materialization_preference_order
        .clone()
        .unwrap_or_else(defaults::default_materialization_preference_order)
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_field_names,
    reason = "the three field names are the schema contract's `verify_on_read` keys; renaming them to satisfy the lint would break schema/Rust parity, and the shared prefix is what makes them read as one group"
)]
pub struct RuntimeVerificationConfigLatest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_on_read: Option<Vec<VerifyStrategy>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_on_read_sample_denominator: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_on_read_stale_timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeCachingConfigLatest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconstructed_cache_ttl_seconds: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_field_names,
    reason = "every lifecycle knob is a duration in seconds; the unit belongs in the name"
)]
pub struct RuntimeLifecycleConfigLatest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_ttl_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_gc_interval_seconds: Option<u64>,
    /// How long an unused provisioned tool entry survives a sweep.
    ///
    /// `None` means the document did not choose, and
    /// [`defaults::default_provisioned_tool_ttl_seconds`] applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provisioned_tool_ttl_seconds: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeEnvironmentConfigLatest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherited_env_vars: Option<BTreeMap<String, Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profiler_enabled: Option<bool>,
}

/// Retention for written step-output run directories.
///
/// Three states, all meaningful: absent (the `Option` around this) keeps the
/// documented default, `null` means "never expire", and a number is the
/// retention in seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StepOutputRetentionLatest {
    /// `null`: never expire.
    Never,
    /// A whole number of seconds.
    Seconds(u64),
}

/// Wire shape of the grouped step-output policy.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeStepOutputConfigLatest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub save: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_step_output_retention"
    )]
    pub retention_seconds: Option<StepOutputRetentionLatest>,
}

/// Deserializes the retention field while preserving the absent/null split.
///
/// A plain `Option<StepOutputRetentionLatest>` reads `null` as the outer
/// `None`, which is indistinguishable from an absent field. Running the
/// `Option<u64>` reader first maps `null` to [`StepOutputRetentionLatest::Never`]
/// and lets `#[serde(default)]` keep meaning "absent".
///
/// # Errors
///
/// Returns a deserialization error when the value is not `null` or an
/// unsigned integer.
fn deserialize_step_output_retention<'de, D>(
    deserializer: D,
) -> Result<Option<StepOutputRetentionLatest>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<u64>::deserialize(deserializer).map(|retention| {
        Some(match retention {
            None => StepOutputRetentionLatest::Never,
            Some(seconds) => StepOutputRetentionLatest::Seconds(seconds),
        })
    })
}

/// Wire shape of the v6 instance-key secret policy.
///
/// Both fields deserialize to the built-in restrictive defaults when absent,
/// matching the conductor boundary and keeping a migrated document loadable.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceKeySecretConfigLatest {
    #[serde(default = "defaults::default_instance_key_secret_use")]
    pub use_secret: bool,
    #[serde(default = "defaults::default_instance_key_secret_require_generated_format")]
    pub require_generated_format: bool,
}

impl Default for InstanceKeySecretConfigLatest {
    fn default() -> Self {
        Self {
            use_secret: defaults::default_instance_key_secret_use(),
            require_generated_format:
                defaults::default_instance_key_secret_require_generated_format(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MediaRuntimeStorageLatest {
    #[serde(default)]
    pub paths: RuntimePathsConfigLatest,
    #[serde(default)]
    pub materialization: RuntimeMaterializationConfigLatest,
    #[serde(default)]
    pub verification: RuntimeVerificationConfigLatest,
    #[serde(default)]
    pub caching: RuntimeCachingConfigLatest,
    #[serde(default)]
    pub lifecycle: RuntimeLifecycleConfigLatest,
    #[serde(default)]
    pub environment: RuntimeEnvironmentConfigLatest,
    #[serde(default)]
    pub step_output: RuntimeStepOutputConfigLatest,
    #[serde(default)]
    pub path_sanitization: Option<SanitizeNamesConfig>,
    #[serde(default)]
    pub instance_key_secret: InstanceKeySecretConfigLatest,

    // Holding field for the boundary conversion (tools live at the document
    // top level, not inside runtime); never serialized.
    #[serde(default, skip_serializing)]
    pub tools: BTreeMap<String, ToolRequirement>,
}

/// Resolves the `auth` block into the option-free model.
#[must_use]
pub fn resolve_auth_config(auth: &AuthConfigLatest) -> super::super::AuthConfig {
    let file = auth.file.clone().map(std::path::PathBuf::from).unwrap_or_default();
    super::super::AuthConfig {
        file,
        auto_refresh: auth.auto_refresh.unwrap_or_else(defaults::default_auth_auto_refresh),
        identity_cache_ttl_seconds: auth
            .identity_cache_ttl_seconds
            .unwrap_or_else(defaults::default_auth_identity_cache_ttl_seconds),
    }
}

/// Resolves a boundary [`MediaRuntimeStorageLatest`] into the resolved
/// [`MediaRuntimeStorage`] model.
///
/// Unset boundary path values map to an empty `PathBuf` so the override
/// machinery (`pick_path`/`opt_path`/`pathbuf_to_opt`) treats them as "no
/// override" and the `MediaPmPaths::from_root` defaults win. Populating
/// defaults here would redirect saves to a different path than the one
/// `MediaPmPaths` exposes for reads.
#[must_use]
#[expect(
    clippy::too_many_lines,
    reason = "the body is a single field-by-field mapping of the boundary model onto the resolved model; splitting it would scatter one mapping table across helpers and hide which boundary field feeds which resolved field"
)]
pub fn resolve_runtime_storage(
    latest: &MediaRuntimeStorageLatest,
    auth: &AuthConfigLatest,
    _base: &RuntimeBasePaths,
) -> MediaRuntimeStorage {
    MediaRuntimeStorage {
        paths: super::super::RuntimePathsConfig {
            mediapm_dir: latest
                .paths
                .mediapm_dir
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            hierarchy_root_dir: latest
                .paths
                .hierarchy_root_dir
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            mediapm_state_config: latest
                .paths
                .mediapm_state_config
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            conductor_config: latest
                .paths
                .conductor_config
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            conductor_generated_config: latest
                .paths
                .conductor_generated_config
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            conductor_state_config: latest
                .paths
                .conductor_state_config
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            conductor_schema_dir: latest
                .paths
                .conductor_schema_dir
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            mediapm_schema_dir: latest
                .paths
                .mediapm_schema_dir
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            env_file: latest
                .paths
                .env_file
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
            env_generated_file: latest
                .paths
                .env_generated_file
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
        },
        materialization: super::super::RuntimeMaterializationConfig {
            materialization_preference_order: resolved_materialization_preference_order(
                &latest.materialization,
            ),
            verify_materialization: latest
                .materialization
                .verify_materialization
                .unwrap_or_else(defaults::default_verify_materialization),
            payload_staging: resolved_library_payload_staging(&latest.materialization),
        },
        verification: super::super::RuntimeVerificationConfig {
            verify_on_read: latest
                .verification
                .verify_on_read
                .clone()
                .unwrap_or_else(defaults::default_verify_on_read),
            verify_on_read_sample_denominator: latest
                .verification
                .verify_on_read_sample_denominator
                .unwrap_or_else(defaults::default_verify_on_read_sample_denominator),
            verify_on_read_stale_timeout_secs: latest
                .verification
                .verify_on_read_stale_timeout_secs
                .unwrap_or_else(defaults::default_verify_on_read_stale_timeout_secs),
        },
        caching: super::super::RuntimeCachingConfig {
            reconstructed_cache_ttl_seconds: latest
                .caching
                .reconstructed_cache_ttl_seconds
                .unwrap_or_else(defaults::default_reconstructed_cache_ttl_seconds),
        },
        lifecycle: super::super::RuntimeLifecycleConfig {
            instance_ttl_seconds: latest
                .lifecycle
                .instance_ttl_seconds
                .unwrap_or_else(defaults::default_instance_ttl_seconds),
            background_gc_interval_seconds: latest
                .lifecycle
                .background_gc_interval_seconds
                .unwrap_or_else(defaults::default_background_gc_interval_seconds),
            provisioned_tool_ttl_seconds: latest
                .lifecycle
                .provisioned_tool_ttl_seconds
                .unwrap_or_else(defaults::default_provisioned_tool_ttl_seconds),
        },
        environment: super::super::RuntimeEnvironmentConfig {
            inherited_env_vars: latest.environment.inherited_env_vars.clone().unwrap_or_default(),
            profiler_enabled: latest
                .environment
                .profiler_enabled
                .unwrap_or_else(defaults::default_profiler_enabled),
        },
        step_output: super::super::RuntimeStepOutputConfig {
            save: latest.step_output.save.unwrap_or_else(defaults::default_step_output_save),
            retention_seconds: match latest.step_output.retention_seconds {
                None => defaults::default_step_output_retention_seconds(),
                Some(StepOutputRetentionLatest::Never) => None,
                Some(StepOutputRetentionLatest::Seconds(seconds)) => Some(seconds),
            },
        },
        auth: resolve_auth_config(auth),
        path_sanitization: latest.path_sanitization.clone().unwrap_or(SanitizeNamesConfig::Inherit),
        instance_key_secret: super::super::InstanceKeySecretConfig {
            use_secret: latest.instance_key_secret.use_secret,
            require_generated_format: latest.instance_key_secret.require_generated_format,
        },

        tools: latest.tools.clone(),
        cache_root_override: None,
        provisioned_tool_ttl_override: None,
        self_binary_dir_override: None,
    }
}

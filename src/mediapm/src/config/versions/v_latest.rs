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
//!   versioned *contracts* and every migration are in `v1.ncl`–`v15.ncl`; this
//!   file must never grow a second migration implementation.
//! - `MediaRuntimeStorage::from_boundary` is the one place the boundary family
//!   is resolved into the option-free resolved model; it lives in
//!   `config/mod.rs` and delegates here.
//! - Do not add fields here that the active `v15.ncl` does not also declare. A field the
//!   Nickel contract rejects and the Rust boundary accepts is a document that
//!   validates in one pipeline and fails in the other.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use mediapm_conductor::config::{InstanceKeySecretConfig, RuntimeCasConfig, StepOutputPolicy};

use super::super::{
    MaterializationMethod, MediaRuntimeStorage, RuntimeBasePaths, SanitizeNamesConfig,
    ToolRequirement, defaults,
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
    /// Directory step outputs are written under.
    ///
    /// `None` means the document omitted the setting and the runtime resolves
    /// `<mediapm dir>/outputs`. An explicit relative value resolves against
    /// the directory holding the outermost Nickel config file; an absolute
    /// path is allowed but not recommended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_outputs: Option<String>,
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

/// Wire shape of the materialization runtime group.
///
/// The conductor-owned staging strategy keeps its type and default; mediapm
/// adds only its own knobs.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMaterializationConfigLatest {
    /// The conductor-owned default staging strategy.
    ///
    /// Spelled out instead of flattened: serde does not enforce
    /// `deny_unknown_fields` across a flattened field, so a misspelt key here
    /// would decode as the default instead of being rejected.
    #[serde(default)]
    pub payload_staging: mediapm_conductor::config::PayloadStaging,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_materialization_preference_order"
    )]
    pub materialization_preference_order: Option<Vec<MaterializationMethod>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_materialization: Option<bool>,
    /// How mediapm sanitizes materialized path components.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_sanitization: Option<SanitizeNamesConfig>,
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
) -> mediapm_conductor::PayloadStaging {
    materialization.payload_staging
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

/// Wire shape of the lifecycle runtime group.
///
/// The conductor-owned timings are spelled out instead of flattened: serde
/// does not enforce `deny_unknown_fields` across a flattened field, so a
/// misspelt key would decode as the default instead of being rejected. The
/// mediapm-only metadata-cache TTL is added here and never appears in a
/// conductor document.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_field_names,
    reason = "the field names are the schema contract's lifecycle keys; renaming them would break schema/Rust parity, and the shared `_seconds` postfix is what makes them read as one group"
)]
pub struct RuntimeLifecycleConfigLatest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_ttl_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_maintenance_interval_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cas_maintenance_interval_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provisioned_tool_ttl_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cas_reconstructed_cache_ttl_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediapm_metadata_cache_ttl_seconds: Option<u64>,
}

/// Wire shape of the environment runtime group.
///
/// The field is spelled out instead of flattening the conductor's group so
/// `deny_unknown_fields` still applies at this boundary.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeEnvironmentConfigLatest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform_inherited_env_vars: Option<mediapm_conductor::config::PlatformInheritedEnvVars>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MediaRuntimeStorageLatest {
    #[serde(default)]
    pub paths: RuntimePathsConfigLatest,
    #[serde(default)]
    pub materialization: RuntimeMaterializationConfigLatest,
    #[serde(default)]
    pub lifecycle: RuntimeLifecycleConfigLatest,
    #[serde(default)]
    pub environment: RuntimeEnvironmentConfigLatest,
    /// Conductor-owned CAS read-verification settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cas: Option<RuntimeCasConfig>,
    /// Conductor-owned step-output policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_outputs: Option<StepOutputPolicy>,
    /// Conductor-owned instance-key secret policy.
    ///
    /// The active contract declares the group with a default record, so the
    /// boundary defaults it too: a document without a version marker is
    /// deserialized without contract validation, and its defaults must agree
    /// with the contract's.
    #[serde(default)]
    pub instance_key_secret: InstanceKeySecretConfig,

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
            conductor: mediapm_conductor::config::RuntimePathsConfig {
                step_outputs: latest
                    .paths
                    .step_outputs
                    .clone()
                    .map(std::path::PathBuf::from)
                    .unwrap_or_default(),
                conductor_config: std::path::PathBuf::new(),
                conductor_generated_config: std::path::PathBuf::new(),
                conductor_state_config: std::path::PathBuf::new(),
                conductor_schema_dir: std::path::PathBuf::new(),
                env_file: std::path::PathBuf::new(),
                env_generated_file: std::path::PathBuf::new(),
            },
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
            conductor: mediapm_conductor::config::RuntimeConductorConfig {
                provisioned_tool_payload_staging: latest.materialization.payload_staging,
            },
            materialization_preference_order: resolved_materialization_preference_order(
                &latest.materialization,
            ),
            verify_materialization: latest
                .materialization
                .verify_materialization
                .unwrap_or_else(defaults::default_verify_materialization),
            path_sanitization: latest
                .materialization
                .path_sanitization
                .clone()
                .unwrap_or_else(defaults::default_path_sanitization),
        },
        lifecycle: super::super::RuntimeLifecycleConfig {
            conductor: mediapm_conductor::config::RuntimeLifecycleConfig {
                instance_ttl_seconds: latest
                    .lifecycle
                    .instance_ttl_seconds
                    .unwrap_or_else(mediapm_conductor::defaults::default_instance_ttl_seconds),
                conductor_maintenance_interval_seconds: latest
                    .lifecycle
                    .conductor_maintenance_interval_seconds
                    .unwrap_or_else(
                        mediapm_conductor::defaults::default_conductor_maintenance_interval_seconds,
                    ),
                cas_maintenance_interval_seconds: latest
                    .lifecycle
                    .cas_maintenance_interval_seconds
                    .unwrap_or_else(
                        mediapm_conductor::defaults::default_cas_maintenance_interval_seconds,
                    ),
                provisioned_tool_ttl_seconds: latest
                    .lifecycle
                    .provisioned_tool_ttl_seconds
                    .unwrap_or_else(
                        mediapm_conductor::defaults::default_provisioned_tool_ttl_seconds,
                    ),
                cas_reconstructed_cache_ttl_seconds: latest
                    .lifecycle
                    .cas_reconstructed_cache_ttl_seconds
                    .unwrap_or_else(
                        mediapm_conductor::defaults::default_cas_reconstructed_cache_ttl_seconds,
                    ),
            },
            mediapm_metadata_cache_ttl_seconds: latest
                .lifecycle
                .mediapm_metadata_cache_ttl_seconds
                .unwrap_or_else(defaults::default_mediapm_metadata_cache_ttl_seconds),
        },
        environment: super::super::RuntimeEnvironmentConfig {
            conductor: mediapm_conductor::config::RuntimePlatformEnvConfig {
                platform_inherited_env_vars: latest
                    .environment
                    .platform_inherited_env_vars
                    .clone()
                    .unwrap_or_default(),
            },
        },
        cas: latest.cas.unwrap_or_default(),
        step_outputs: latest.step_outputs.unwrap_or_default(),
        auth: resolve_auth_config(auth),
        instance_key_secret: latest.instance_key_secret,

        tools: latest.tools.clone(),
        cache_root_override: None,
        provisioned_tool_ttl_override: None,
        self_binary_dir_override: None,
    }
}

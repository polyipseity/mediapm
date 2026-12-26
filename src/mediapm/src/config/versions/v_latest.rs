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
//!   versioned *contracts* and every migration are in `v1.ncl`–`v17.ncl`; this
//!   file must never grow a second migration implementation.
//! - `MediaRuntimeStorage::from_boundary` is the one place the boundary family
//!   is resolved into the option-free resolved model; it lives in
//!   `config/mod.rs` and delegates here.
//! - Do not add fields here that the active `v17.ncl` does not also declare. A field the
//!   Nickel contract rejects and the Rust boundary accepts is a document that
//!   validates in one pipeline and fails in the other.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use mediapm_conductor::config::{InstanceKeySecretConfig, RuntimeCasConfig, StepOutputPolicy};

use super::super::{
    MaterializationMethod, MediaRuntimeStorage, RuntimeBasePaths, SanitizePathsConfig,
    ToolRequirement, defaults,
};

// The runtime records below and their parent are closed, like every persisted
// boundary shape. `load_mediapm_document` evaluates the Nickel source and
// deserializes the result without applying the active Nickel contract, so this boundary is the
// only place a misspelt key can be rejected.

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimePathsConfigLatest {
    /// Conductor-owned path settings (`step_outputs` and conductor config/env paths).
    #[serde(flatten, default)]
    pub conductor: mediapm_conductor::config::RuntimePathsConfig,
    /// Override for the mediapm runtime/state root.
    #[serde(default)]
    pub mediapm_dir: Option<String>,
    /// Override for the materialized library root.
    #[serde(default)]
    pub hierarchy_root_dir: Option<String>,
    /// Override for the mediapm state document.
    #[serde(default)]
    pub mediapm_state_config: Option<String>,
    /// Override for the mediapm contract export directory.
    #[serde(default)]
    pub mediapm_schema_dir: Option<String>,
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
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMaterializationConfigLatest {
    /// Fallback order for filesystem materialization methods.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_strategy_order"
    )]
    pub strategy_order: Option<Vec<MaterializationMethod>>,
    /// Global path sanitization (`"default"` | `false` | object).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_sanitize_paths"
    )]
    pub sanitize_paths: Option<SanitizePathsConfig>,
}

/// Deserializes the boundary's optional materialization strategy order.
fn deserialize_optional_strategy_order<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<MaterializationMethod>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let methods = Option::<Vec<MaterializationMethod>>::deserialize(deserializer)?;

    if let Some(methods) = &methods {
        super::super::validate_strategy_order(methods).map_err(serde::de::Error::custom)?;
    }

    Ok(methods)
}

/// Deserializes the optional global path-sanitization policy, rejecting explicit null.
fn deserialize_optional_sanitize_paths<'de, D>(
    deserializer: D,
) -> Result<Option<SanitizePathsConfig>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct OptionalSanitizePathsVisitor;

    impl<'de> serde::de::Visitor<'de> for OptionalSanitizePathsVisitor {
        type Value = Option<SanitizePathsConfig>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(
                r#""default", false, or a replacement map (omit the field for the default; null is not allowed)"#,
            )
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Err(serde::de::Error::custom(
                "sanitize_paths does not accept null; use \"default\", false, or a replacement map",
            ))
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Err(serde::de::Error::custom(
                "sanitize_paths does not accept null; use \"default\", false, or a replacement map",
            ))
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: serde::Deserializer<'de>,
        {
            SanitizePathsConfig::deserialize(deserializer).map(Some)
        }
    }

    deserializer.deserialize_option(OptionalSanitizePathsVisitor)
}

/// Resolves the materialization strategy order a boundary value names.
pub(crate) fn resolved_strategy_order(
    materialization: &RuntimeMaterializationConfigLatest,
) -> Vec<MaterializationMethod> {
    materialization.strategy_order.clone().unwrap_or_else(defaults::default_strategy_order)
}

/// Wire shape of the lifecycle runtime group.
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
    /// Conductor-owned runtime settings (payload staging).
    #[serde(default)]
    pub conductor: mediapm_conductor::config::RuntimeConductorConfig,
    /// Conductor-owned CAS read-verification settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cas: Option<RuntimeCasConfig>,
    /// Conductor-owned step-output policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_outputs: Option<StepOutputPolicy>,
    /// Conductor-owned instance-key secret policy.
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
#[must_use]
pub fn resolve_runtime_storage(
    latest: &MediaRuntimeStorageLatest,
    auth: &AuthConfigLatest,
    _base: &RuntimeBasePaths,
) -> MediaRuntimeStorage {
    let conductor_paths = &latest.paths.conductor;
    MediaRuntimeStorage {
        paths: super::super::RuntimePathsConfig {
            conductor: mediapm_conductor::config::RuntimePathsConfig {
                step_outputs: conductor_paths.step_outputs.clone(),
                conductor_config: conductor_paths.conductor_config.clone(),
                conductor_generated_config: conductor_paths.conductor_generated_config.clone(),
                conductor_state_config: conductor_paths.conductor_state_config.clone(),
                conductor_schema_dir: conductor_paths.conductor_schema_dir.clone(),
                env_file: conductor_paths.env_file.clone(),
                env_generated_file: conductor_paths.env_generated_file.clone(),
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
            mediapm_schema_dir: latest
                .paths
                .mediapm_schema_dir
                .clone()
                .map(std::path::PathBuf::from)
                .unwrap_or_default(),
        },
        materialization: super::super::RuntimeMaterializationConfig {
            strategy_order: resolved_strategy_order(&latest.materialization),
            sanitize_paths: latest
                .materialization
                .sanitize_paths
                .clone()
                .unwrap_or_else(defaults::default_sanitize_paths),
        },
        lifecycle: super::super::RuntimeLifecycleConfig {
            conductor: mediapm_conductor::config::RuntimeLifecycleConfig {
                instance_ttl_seconds: latest
                    .lifecycle
                    .instance_ttl_seconds
                    .unwrap_or_else(defaults::default_instance_ttl_seconds),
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
                    .unwrap_or_else(defaults::default_provisioned_tool_ttl_seconds),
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
        conductor: latest.conductor,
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

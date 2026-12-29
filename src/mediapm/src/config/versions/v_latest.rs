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
//!   versioned *contracts* and every migration are in `v1.ncl`–`v21.ncl`; this
//!   file must never grow a second migration implementation.
//! - `resolve_runtime_storage` is the one place the boundary family is
//!   resolved into the option-free resolved model; callers outside `versions/`
//!   reach it only through `versions::resolve_runtime_storage`.
//! - Do not add fields here that the active `v21.ncl` contract does not also declare. A field the
//!   Nickel contract rejects and the Rust boundary accepts is a document that
//!   validates in one pipeline and fails in the other.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use mediapm_conductor::config::{RuntimeCasConfig, RuntimeConductorConfig};

use super::super::{
    MaterializationMethod, MediaRuntimeStorage, RuntimeBasePaths, SanitizePathsConfig,
    ToolRequirement, defaults,
};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimePathsConfigLatest {
    /// CAS-owned path settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cas_store_dir: Option<String>,
    /// Conductor-owned path settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_cache_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_config_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_env_example_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_env_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_gitignore_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_provisioned_tools_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_schemas_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_state_config_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conductor_step_outputs_dir: Option<String>,
    /// Mediapm-owned path settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediapm_auth_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediapm_cache_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediapm_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediapm_env_generated_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediapm_generated_conductor_config_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediapm_hierarchy_root_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediapm_schemas_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mediapm_state_config_file: Option<String>,
}

/// Wire shape of `runtime.mediapm.auth`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMediapmAuthConfigLatest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_ttl_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_expired_login: Option<bool>,
}

/// Wire shape of `runtime.mediapm.materialization`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMaterializationConfigLatest {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_strategy_order"
    )]
    pub strategy_order: Option<Vec<MaterializationMethod>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_sanitize_paths"
    )]
    pub sanitize_paths: Option<SanitizePathsConfig>,
}

/// Wire shape of `runtime.mediapm`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMediapmConfigLatest {
    #[serde(default)]
    pub auth: RuntimeMediapmAuthConfigLatest,
    #[serde(default)]
    pub materialization: RuntimeMaterializationConfigLatest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata_cache_ttl_seconds: Option<u64>,
}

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

pub(crate) fn resolved_strategy_order(
    materialization: &RuntimeMaterializationConfigLatest,
) -> Vec<MaterializationMethod> {
    materialization.strategy_order.clone().unwrap_or_else(defaults::default_strategy_order)
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MediaRuntimeStorageLatest {
    #[serde(default)]
    pub cas: RuntimeCasConfig,
    #[serde(default)]
    pub conductor: RuntimeConductorConfig,
    #[serde(default)]
    pub mediapm: RuntimeMediapmConfigLatest,
    #[serde(default)]
    pub paths: RuntimePathsConfigLatest,

    // Holding field for boundary conversion (tools live at top level); never serialized.
    #[serde(default, skip_serializing)]
    pub tools: BTreeMap<String, ToolRequirement>,
}

#[must_use]
pub fn resolve_auth_config(latest: &MediaRuntimeStorageLatest) -> super::super::AuthConfig {
    super::super::AuthConfig {
        file: latest
            .paths
            .mediapm_auth_file
            .clone()
            .map(std::path::PathBuf::from)
            .unwrap_or_default(),
        refresh_expired_login: latest
            .mediapm
            .auth
            .refresh_expired_login
            .unwrap_or_else(defaults::default_auth_refresh_expired_login),
        cache_ttl_seconds: latest
            .mediapm
            .auth
            .cache_ttl_seconds
            .unwrap_or_else(defaults::default_auth_cache_ttl_seconds),
    }
}

#[must_use]
pub fn resolve_runtime_storage(
    latest: &MediaRuntimeStorageLatest,
    _base: &RuntimeBasePaths,
) -> MediaRuntimeStorage {
    let p = &latest.paths;
    let to_path =
        |value: &Option<String>| value.clone().map(std::path::PathBuf::from).unwrap_or_default();
    MediaRuntimeStorage {
        paths: super::super::RuntimePathsConfig {
            cas_store_dir: to_path(&p.cas_store_dir),
            conductor_cache_dir: to_path(&p.conductor_cache_dir),
            conductor_config_file: to_path(&p.conductor_config_file),
            conductor_env_example_file: to_path(&p.conductor_env_example_file),
            conductor_env_file: to_path(&p.conductor_env_file),
            conductor_gitignore_file: to_path(&p.conductor_gitignore_file),
            conductor_provisioned_tools_dir: to_path(&p.conductor_provisioned_tools_dir),
            conductor_schemas_dir: to_path(&p.conductor_schemas_dir),
            conductor_state_config_file: to_path(&p.conductor_state_config_file),
            conductor_step_outputs_dir: to_path(&p.conductor_step_outputs_dir),
            mediapm_cache_dir: to_path(&p.mediapm_cache_dir),
            mediapm_dir: to_path(&p.mediapm_dir),
            mediapm_env_generated_file: to_path(&p.mediapm_env_generated_file),
            mediapm_generated_conductor_config_file: to_path(
                &p.mediapm_generated_conductor_config_file,
            ),
            mediapm_hierarchy_root_dir: to_path(&p.mediapm_hierarchy_root_dir),
            mediapm_schemas_dir: to_path(&p.mediapm_schemas_dir),
            mediapm_state_config_file: to_path(&p.mediapm_state_config_file),
        },
        materialization: super::super::RuntimeMaterializationConfig {
            strategy_order: resolved_strategy_order(&latest.mediapm.materialization),
            sanitize_paths: latest
                .mediapm
                .materialization
                .sanitize_paths
                .clone()
                .unwrap_or_else(defaults::default_sanitize_paths),
        },
        mediapm: super::super::RuntimeMediapmConfig {
            metadata_cache_ttl_seconds: latest
                .mediapm
                .metadata_cache_ttl_seconds
                .unwrap_or_else(defaults::default_mediapm_metadata_cache_ttl_seconds),
        },
        auth: resolve_auth_config(latest),
        cas: latest.cas,
        conductor: latest.conductor.clone(),
        tools: latest.tools.clone(),
        user_cache_dir_override: None,
        user_config_dir_override: None,
        provisioned_tool_ttl_override: None,
        self_binary_dir_override: None,
    }
}

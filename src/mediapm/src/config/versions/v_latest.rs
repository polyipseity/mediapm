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

use mediapm_utils::Value;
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
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub cas_store_dir: Value::Raw<String>,
    /// Conductor-owned path settings.
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub conductor_cache_dir: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub conductor_config_file: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub conductor_env_example_file: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub conductor_env_file: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub conductor_gitignore_file: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub conductor_provisioned_tools_dir: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub conductor_schemas_dir: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub conductor_state_config_file: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub conductor_step_outputs_dir: Value::Raw<String>,
    /// Mediapm-owned path settings.
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub mediapm_auth_file: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub mediapm_cache_dir: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub mediapm_dir: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub mediapm_env_generated_file: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub mediapm_generated_conductor_config_file: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub mediapm_hierarchy_root_dir: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub mediapm_schemas_dir: Value::Raw<String>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_required_path_string"
    )]
    pub mediapm_state_config_file: Value::Raw<String>,
}

/// Wire shape of `runtime.mediapm.auth`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMediapmAuthConfigLatest {
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub cache_ttl_seconds: Value::Raw<u64>,
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub refresh_expired_login: Value::Raw<bool>,
}

/// Wire shape of `runtime.mediapm.materialization`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMaterializationConfigLatest {
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_strategy_order"
    )]
    pub strategy_order: Value::Raw<Vec<MaterializationMethod>>,
    #[serde(
        default,
        skip_serializing_if = "Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_sanitize_paths"
    )]
    pub sanitize_paths: Value::Raw<SanitizePathsConfig>,
}

/// Wire shape of `runtime.mediapm`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuntimeMediapmConfigLatest {
    #[serde(default)]
    pub auth: RuntimeMediapmAuthConfigLatest,
    #[serde(default)]
    pub materialization: RuntimeMaterializationConfigLatest,
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub metadata_cache_ttl_seconds: Value::Raw<u64>,
}

fn deserialize_raw_required_path_string<'de, D>(
    deserializer: D,
) -> Result<Value::Raw<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    if value.trim().is_empty() {
        return Err(serde::de::Error::custom("path must not be empty"));
    }
    Ok(Value::Raw::Stated(value))
}

fn deserialize_raw_strategy_order<'de, D>(
    deserializer: D,
) -> Result<Value::Raw<Vec<MaterializationMethod>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let methods = Vec::<MaterializationMethod>::deserialize(deserializer)?;
    super::super::validate_strategy_order(&methods).map_err(serde::de::Error::custom)?;
    Ok(Value::Raw::Stated(methods))
}

fn deserialize_raw_sanitize_paths<'de, D>(
    deserializer: D,
) -> Result<Value::Raw<SanitizePathsConfig>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(
            "sanitize_paths does not accept null; use \"default\", false, or a replacement map",
        ));
    }
    serde_json::from_value::<SanitizePathsConfig>(value)
        .map(Value::Raw::Stated)
        .map_err(serde::de::Error::custom)
}

pub(crate) fn resolved_strategy_order(
    materialization: &RuntimeMaterializationConfigLatest,
) -> Vec<MaterializationMethod> {
    materialization
        .strategy_order
        .as_stated()
        .cloned()
        .unwrap_or_else(defaults::default_strategy_order)
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MediaRuntimeStorageLatest {
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub cas: Value::Raw<RuntimeCasConfig>,
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub conductor: Value::Raw<RuntimeConductorConfig>,
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub mediapm: Value::Raw<RuntimeMediapmConfigLatest>,
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub paths: Value::Raw<RuntimePathsConfigLatest>,

    // Holding field for boundary conversion (tools live at top level); never serialized.
    #[serde(default, skip_serializing)]
    pub tools: BTreeMap<String, ToolRequirement>,
}

impl MediaRuntimeStorageLatest {
    /// Effective paths (default when omitted).
    #[must_use]
    pub fn paths_value(&self) -> RuntimePathsConfigLatest {
        self.paths.clone().resolve(RuntimePathsConfigLatest::default).into_value()
    }
    /// Mutable paths, creating explicit default when omitted.
    ///
    /// # Panics
    ///
    /// Panics if the paths value is missing after initialization.
    pub fn paths_mut(&mut self) -> &mut RuntimePathsConfigLatest {
        if self.paths.is_missing() {
            self.paths = Value::Raw::Stated(RuntimePathsConfigLatest::default());
        }
        self.paths.as_stated_mut().expect("paths stated")
    }
    /// Effective mediapm group (default when omitted).
    #[must_use]
    pub fn mediapm_value(&self) -> RuntimeMediapmConfigLatest {
        self.mediapm.clone().resolve(RuntimeMediapmConfigLatest::default).into_value()
    }
    /// Mutable mediapm group.
    ///
    /// # Panics
    ///
    /// Panics if the mediapm value is missing after initialization.
    pub fn mediapm_mut(&mut self) -> &mut RuntimeMediapmConfigLatest {
        if self.mediapm.is_missing() {
            self.mediapm = Value::Raw::Stated(RuntimeMediapmConfigLatest::default());
        }
        self.mediapm.as_stated_mut().expect("mediapm stated")
    }
    /// Effective conductor group (default when omitted).
    #[must_use]
    pub fn conductor_value(&self) -> RuntimeConductorConfig {
        self.conductor.clone().resolve(RuntimeConductorConfig::default).into_value()
    }
    /// Mutable conductor group.
    ///
    /// # Panics
    ///
    /// Panics if the conductor value is missing after initialization.
    pub fn conductor_mut(&mut self) -> &mut RuntimeConductorConfig {
        if self.conductor.is_missing() {
            self.conductor = Value::Raw::Stated(RuntimeConductorConfig::default());
        }
        self.conductor.as_stated_mut().expect("conductor stated")
    }
    /// Effective cas group (default when omitted).
    #[must_use]
    pub fn cas_value(&self) -> RuntimeCasConfig {
        self.cas.clone().resolve(RuntimeCasConfig::default).into_value()
    }
    /// Mutable cas group.
    ///
    /// # Panics
    ///
    /// Panics if the CAS value is missing after initialization.
    pub fn cas_mut(&mut self) -> &mut RuntimeCasConfig {
        if self.cas.is_missing() {
            self.cas = Value::Raw::Stated(RuntimeCasConfig::default());
        }
        self.cas.as_stated_mut().expect("cas stated")
    }
}

fn resolve_raw_path(
    raw: &Value::Raw<String>,
    effective: std::path::PathBuf,
) -> Value::Resolved<std::path::PathBuf> {
    match raw {
        Value::Raw::Missing => Value::Resolved::Default(effective),
        Value::Raw::Stated(_) => Value::Resolved::Explicit(effective),
    }
}

fn raw_path_override(raw: &Value::Raw<String>) -> Option<std::path::PathBuf> {
    raw.as_stated().map(std::path::PathBuf::from)
}

pub(super) fn path_overrides_from_raw(
    p: &RuntimePathsConfigLatest,
) -> crate::paths::MediaPmPathOverrides {
    crate::paths::MediaPmPathOverrides {
        mediapm_dir: raw_path_override(&p.mediapm_dir),
        mediapm_hierarchy_root_dir: raw_path_override(&p.mediapm_hierarchy_root_dir),
        mediapm_state_config_file: raw_path_override(&p.mediapm_state_config_file),
        mediapm_schemas_dir: raw_path_override(&p.mediapm_schemas_dir).map_or(
            crate::paths::MediapmSchemasDirOverride::Default,
            crate::paths::MediapmSchemasDirOverride::Path,
        ),
        mediapm_env_generated_file: raw_path_override(&p.mediapm_env_generated_file),
        mediapm_generated_conductor_config_file: raw_path_override(
            &p.mediapm_generated_conductor_config_file,
        ),
        mediapm_auth_file: raw_path_override(&p.mediapm_auth_file),
        mediapm_cache_dir: raw_path_override(&p.mediapm_cache_dir),
        conductor_config_file: raw_path_override(&p.conductor_config_file),
        conductor_schemas_dir: raw_path_override(&p.conductor_schemas_dir),
        conductor_state_config_file: raw_path_override(&p.conductor_state_config_file),
        conductor_env_file: raw_path_override(&p.conductor_env_file),
        conductor_env_example_file: raw_path_override(&p.conductor_env_example_file),
        conductor_gitignore_file: raw_path_override(&p.conductor_gitignore_file),
        conductor_step_outputs_dir: raw_path_override(&p.conductor_step_outputs_dir),
        conductor_provisioned_tools_dir: raw_path_override(&p.conductor_provisioned_tools_dir),
        conductor_cache_dir: raw_path_override(&p.conductor_cache_dir),
        cas_store_dir: raw_path_override(&p.cas_store_dir),
    }
}

#[must_use]
pub fn resolve_auth_config(
    latest: &MediaRuntimeStorageLatest,
    auth_file: std::path::PathBuf,
) -> super::super::AuthConfig {
    let paths = latest.paths_value();
    let mediapm = latest.mediapm_value();
    super::super::AuthConfig {
        file: resolve_raw_path(&paths.mediapm_auth_file, auth_file),
        refresh_expired_login: mediapm
            .auth
            .refresh_expired_login
            .resolve(defaults::default_auth_refresh_expired_login),
        cache_ttl_seconds: mediapm
            .auth
            .cache_ttl_seconds
            .resolve(defaults::default_auth_cache_ttl_seconds),
    }
}

#[must_use]
pub fn resolve_runtime_storage(
    latest: &MediaRuntimeStorageLatest,
    base: &RuntimeBasePaths,
) -> MediaRuntimeStorage {
    let p = latest.paths_value();
    let raw_path_overrides = path_overrides_from_raw(&p);
    let layout = crate::paths::MediaPmPaths::from_root(&base.workspace_root)
        .with_overrides(&raw_path_overrides);
    let mediapm = latest.mediapm_value();
    let conductor = latest.conductor_value();
    let cas = latest.cas_value();
    MediaRuntimeStorage {
        paths: super::super::RuntimePathsConfig {
            cas_store_dir: resolve_raw_path(&p.cas_store_dir, layout.cas_store_dir.clone()),
            conductor_cache_dir: resolve_raw_path(
                &p.conductor_cache_dir,
                layout.conductor_cache_dir.clone(),
            ),
            conductor_config_file: resolve_raw_path(
                &p.conductor_config_file,
                layout.conductor_user_ncl.clone(),
            ),
            conductor_env_example_file: resolve_raw_path(
                &p.conductor_env_example_file,
                layout.env_example_file.clone(),
            ),
            conductor_env_file: resolve_raw_path(&p.conductor_env_file, layout.env_file.clone()),
            conductor_gitignore_file: resolve_raw_path(
                &p.conductor_gitignore_file,
                layout.gitignore_file.clone(),
            ),
            conductor_provisioned_tools_dir: resolve_raw_path(
                &p.conductor_provisioned_tools_dir,
                layout.tools_dir.clone(),
            ),
            conductor_schemas_dir: resolve_raw_path(
                &p.conductor_schemas_dir,
                layout.conductor_schemas_dir.clone(),
            ),
            conductor_state_config_file: resolve_raw_path(
                &p.conductor_state_config_file,
                layout.conductor_state_config.clone(),
            ),
            conductor_step_outputs_dir: resolve_raw_path(
                &p.conductor_step_outputs_dir,
                layout.step_outputs_dir.clone(),
            ),
            mediapm_cache_dir: resolve_raw_path(
                &p.mediapm_cache_dir,
                layout.mediapm_cache_dir.clone(),
            ),
            mediapm_dir: resolve_raw_path(&p.mediapm_dir, layout.runtime_root.clone()),
            mediapm_env_generated_file: resolve_raw_path(
                &p.mediapm_env_generated_file,
                layout.env_generated_file.clone(),
            ),
            mediapm_generated_conductor_config_file: resolve_raw_path(
                &p.mediapm_generated_conductor_config_file,
                layout.conductor_generated_ncl.clone(),
            ),
            mediapm_hierarchy_root_dir: resolve_raw_path(
                &p.mediapm_hierarchy_root_dir,
                layout.hierarchy_root_dir.clone(),
            ),
            mediapm_schemas_dir: resolve_raw_path(
                &p.mediapm_schemas_dir,
                layout
                    .schema_export_dir
                    .clone()
                    .unwrap_or_else(|| layout.runtime_root.join("schemas").join("mediapm")),
            ),
            mediapm_state_config_file: resolve_raw_path(
                &p.mediapm_state_config_file,
                layout.mediapm_state_json.clone(),
            ),
        },
        materialization: super::super::RuntimeMaterializationConfig {
            strategy_order: mediapm
                .materialization
                .strategy_order
                .clone()
                .resolve(defaults::default_strategy_order),
            sanitize_paths: mediapm
                .materialization
                .sanitize_paths
                .clone()
                .resolve(defaults::default_sanitize_paths),
        },
        mediapm: super::super::RuntimeMediapmConfig {
            metadata_cache_ttl_seconds: mediapm
                .metadata_cache_ttl_seconds
                .resolve(defaults::default_mediapm_metadata_cache_ttl_seconds),
        },
        auth: resolve_auth_config(latest, layout.auth_file.clone()),
        cas,
        conductor,
        tools: latest.tools.clone(),
        user_cache_dir_override: None,
        user_config_dir_override: None,
        provisioned_tool_ttl_override: None,
        self_binary_dir_override: None,
    }
}

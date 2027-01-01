//! Latest persisted Nickel envelope shape for conductor configuration documents.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! (The latest-schema bridge rules below are the same policy, stated for this
//! file's specific role.)
//!
//! - This file is the **only** Rust struct bridge for persisted Nickel envelopes.
//! - Keep exactly one latest bridge module (`v_latest.rs`) in this directory.
//! - Historical schema migration must remain in Nickel (`vX.ncl`) and be
//!   evaluated before Rust deserialization.
//! - `mod.rs` should deserialize only into the types defined in this file.
//! - If the latest schema marker changes, update `NICKEL_VERSION_LATEST`, the
//!   Rust structs here, and the corresponding latest `vX.ncl` together.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::config::{
    CaptureKind, ConfigPayloadStaging, DEFAULT_TOOL_MAX_RETRIES, InstanceKeySecretConfig,
    NickelDocument, OutputCaptureSpec, PayloadStaging, RuntimeCasConfig, RuntimeConductorConfig,
    RuntimePathsConfig, SaveMode, StepOutputPolicy, ToolInputKind, ToolInputSpec, ToolKindSpec,
    ToolRuntime, ToolSpec, VerifyOnReadConfig, WorkflowSpec, WorkflowStepSpec,
};
use crate::error::ConductorError;

/// Latest persisted Nickel schema marker supported by the Rust bridge.
pub(crate) const NICKEL_VERSION_LATEST: u32 = 17;

// ---------------------------------------------------------------------------
// Persisted envelope types — these match the current latest Nickel contract
// exactly and are what `serde_json` deserializes after Nickel evaluation.
// ---------------------------------------------------------------------------

/// Latest persisted save mode: a boolean, or `"full"`.
///
/// This is the shared wire contract for output-capture save and
/// `external_data.<key>.save`, the surfaces that use [`SaveModeLatest`].
/// Both accept exactly `true`, `false`, or `"full"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum SaveModeLatest {
    /// Do not persist this output.
    False,
    /// Persist this output normally.
    #[default]
    True,
    /// Force full persistence even when empty or the step fails.
    Full,
}

impl Serialize for SaveModeLatest {
    /// Writes a boolean or `"full"`, matching the Nickel contract.
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::False => serializer.serialize_bool(false),
            Self::True => serializer.serialize_bool(true),
            Self::Full => serializer.serialize_str("full"),
        }
    }
}

impl<'de> Deserialize<'de> for SaveModeLatest {
    /// Decodes a boolean or `"full"`; the legacy string spellings are refused.
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use std::fmt;

        use serde::de::{self, Unexpected, Visitor};

        /// Visitor accepting the two wire shapes of one save mode.
        struct SaveModeVisitor;

        impl Visitor<'_> for SaveModeVisitor {
            type Value = SaveModeLatest;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a boolean or \"full\"")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(if value { SaveModeLatest::True } else { SaveModeLatest::False })
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value == "full" {
                    Ok(SaveModeLatest::Full)
                } else {
                    Err(de::Error::invalid_value(Unexpected::Str(value), &self))
                }
            }
        }

        deserializer.deserialize_any(SaveModeVisitor)
    }
}

impl From<SaveModeLatest> for crate::state::OutputSaveMode {
    fn from(value: SaveModeLatest) -> Self {
        match value {
            SaveModeLatest::True => Self::Saved,
            SaveModeLatest::False => Self::Unsaved,
            SaveModeLatest::Full => Self::Full,
        }
    }
}

impl From<crate::state::OutputSaveMode> for SaveModeLatest {
    fn from(value: crate::state::OutputSaveMode) -> Self {
        match value {
            crate::state::OutputSaveMode::Saved => Self::True,
            crate::state::OutputSaveMode::Unsaved => Self::False,
            crate::state::OutputSaveMode::Full => Self::Full,
        }
    }
}

/// Latest persisted output capture spec.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutputCaptureSpecLatest {
    /// Logical output name.
    pub(crate) name: String,
    /// Capture source selector token.
    pub(crate) capture: String,
    /// Whether to persist this output to CAS.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) save: mediapm_utils::Value::Raw<SaveModeLatest>,
    /// Whether an empty capture result is acceptable.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) allow_empty: mediapm_utils::Value::Raw<bool>,
}

/// Latest persisted tool input kind.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ToolInputKindLatest {
    /// Simple string input.
    #[default]
    String,
    /// Content-addressed file input.
    Content,
    /// Environment variable passthrough.
    Env,
    /// JSON array of strings.
    StringList,
}

/// Latest persisted tool input spec.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct ToolInputSpecLatest {
    /// Declared value kind.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) kind: mediapm_utils::Value::Raw<ToolInputKindLatest>,
    /// Whether this input is required.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) required: mediapm_utils::Value::Raw<bool>,
}

/// Latest persisted input binding (string or array of strings).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum InputBindingLatest {
    /// Single string value.
    String(String),
    /// Array of string values.
    Vec(Vec<String>),
}

impl Default for InputBindingLatest {
    fn default() -> Self {
        Self::String(String::new())
    }
}

impl From<InputBindingLatest> for super::super::InputBinding {
    fn from(b: InputBindingLatest) -> Self {
        match b {
            InputBindingLatest::String(s) => super::super::InputBinding::String(s),
            InputBindingLatest::Vec(v) => super::super::InputBinding::Vec(v),
        }
    }
}

impl From<super::super::InputBinding> for InputBindingLatest {
    fn from(b: super::super::InputBinding) -> Self {
        match b {
            super::super::InputBinding::String(s) => InputBindingLatest::String(s),
            super::super::InputBinding::Vec(v) => InputBindingLatest::Vec(v),
        }
    }
}

/// Latest persisted payload staging strategy.
///
/// This is the document-level default, and its names mirror the payload-staging
/// contract in the latest Nickel contract: `in_place`, `hard_link`, `copy`. An
/// absent field means the document states no default, which resolves to
/// `in_place`. A tool's own field is a [`ConfigPayloadStagingLatest`], whose
/// absent value means `inherit`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PayloadStagingLatest {
    /// Run the command under the provisioned payload directory.
    #[default]
    InPlace,
    /// Link the provisioned payload tree into the step sandbox.
    HardLink,
    /// Write a copy of the content map into the step sandbox.
    Copy,
}

impl From<PayloadStagingLatest> for PayloadStaging {
    fn from(staging: PayloadStagingLatest) -> Self {
        match staging {
            PayloadStagingLatest::InPlace => PayloadStaging::InPlace,
            PayloadStagingLatest::HardLink => PayloadStaging::HardLink,
            PayloadStagingLatest::Copy => PayloadStaging::Copy,
        }
    }
}

impl From<PayloadStaging> for PayloadStagingLatest {
    fn from(staging: PayloadStaging) -> Self {
        match staging {
            PayloadStaging::InPlace => PayloadStagingLatest::InPlace,
            PayloadStaging::HardLink => PayloadStagingLatest::HardLink,
            PayloadStaging::Copy => PayloadStagingLatest::Copy,
        }
    }
}

/// Latest persisted per-tool staging choice.
///
/// The names mirror the config payload-staging contract in the latest Nickel
/// contract: the three staging strategies plus `inherit` for the document's
/// default. An absent field means `inherit`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ConfigPayloadStagingLatest {
    /// Take the document's default staging strategy.
    #[default]
    Inherit,
    /// Run the command under the provisioned payload directory.
    InPlace,
    /// Link the provisioned payload tree into the step sandbox.
    HardLink,
    /// Write a copy of the content map into the step sandbox.
    Copy,
}

/// Widens a resolved strategy into the choice space, for an encoder that has
/// already resolved a tool's choice.
impl From<PayloadStaging> for ConfigPayloadStagingLatest {
    fn from(staging: PayloadStaging) -> Self {
        match staging {
            PayloadStaging::InPlace => ConfigPayloadStagingLatest::InPlace,
            PayloadStaging::HardLink => ConfigPayloadStagingLatest::HardLink,
            PayloadStaging::Copy => ConfigPayloadStagingLatest::Copy,
        }
    }
}

/// Narrows a persisted choice into the resolved type the runtime holds,
/// keeping `inherit` as the choice it is until a document resolves it.
impl From<ConfigPayloadStagingLatest> for ConfigPayloadStaging {
    fn from(staging: ConfigPayloadStagingLatest) -> Self {
        match staging {
            ConfigPayloadStagingLatest::Inherit => ConfigPayloadStaging::Inherit,
            ConfigPayloadStagingLatest::InPlace => ConfigPayloadStaging::InPlace,
            ConfigPayloadStagingLatest::HardLink => ConfigPayloadStaging::HardLink,
            ConfigPayloadStagingLatest::Copy => ConfigPayloadStaging::Copy,
        }
    }
}

/// Latest persisted tool runtime config.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ToolRuntimeLatest {
    /// Content map.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) content_map: mediapm_utils::Value::Raw<BTreeMap<String, String>>,
    /// Explicit purity override. Absent means "use the kind default".
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) pure: mediapm_utils::Value::Raw<bool>,
    /// Inherited env var names to resolve from host environment.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) inherited_env_vars: mediapm_utils::Value::Raw<Vec<String>>,
    /// Maximum concurrent calls allowed for this tool.
    ///
    /// Absent/unlimited by default. Explicit `null` means unlimited.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) max_concurrent_calls: mediapm_utils::Value::Raw<Option<usize>>,
    /// Maximum retry attempts after the first failed attempt.
    ///
    /// Absent means the documented default of three retries. Explicit `null`
    /// is accepted as an explicit statement of the default.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) max_retries: mediapm_utils::Value::Raw<Option<usize>>,
    /// How this tool asks for its payload to be staged, when the document
    /// states it. Absent means `inherit`.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_config_payload_staging"
    )]
    pub(crate) payload_staging: mediapm_utils::Value::Raw<ConfigPayloadStagingLatest>,
}

/// Latest persisted platform-grouped inherited environment-variable names.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct PlatformInheritedEnvVarsLatest {
    /// Variable names inherited on Windows.
    pub(crate) windows: mediapm_utils::Value::Raw<Vec<String>>,
    /// Variable names inherited on Linux.
    pub(crate) linux: mediapm_utils::Value::Raw<Vec<String>>,
    /// Variable names inherited on macOS.
    pub(crate) macos: mediapm_utils::Value::Raw<Vec<String>>,
}

impl serde::Serialize for PlatformInheritedEnvVarsLatest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(None)?;
        if let Some(value) = self.windows.as_stated() {
            map.serialize_entry("windows", value)?;
        }
        if let Some(value) = self.linux.as_stated() {
            map.serialize_entry("linux", value)?;
        }
        if let Some(value) = self.macos.as_stated() {
            map.serialize_entry("macos", value)?;
        }
        map.end()
    }
}

impl<'de> serde::Deserialize<'de> for PlatformInheritedEnvVarsLatest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Repr {
            #[serde(default)]
            windows: mediapm_utils::Value::Raw<Vec<String>>,
            #[serde(default)]
            linux: mediapm_utils::Value::Raw<Vec<String>>,
            #[serde(default)]
            macos: mediapm_utils::Value::Raw<Vec<String>>,
        }

        let repr = Repr::deserialize(deserializer)?;
        for (name, value) in
            [("windows", &repr.windows), ("linux", &repr.linux), ("macos", &repr.macos)]
        {
            if let Some(names) = value.as_stated() {
                if let Some(empty) = names.iter().find(|n| n.is_empty()) {
                    return Err(serde::de::Error::custom(format!(
                        "environment variable names must be non-empty (found empty name {empty:?} in {name})"
                    )));
                }
            }
        }
        Ok(Self { windows: repr.windows, linux: repr.linux, macos: repr.macos })
    }
}

fn resolve_platform_env_names(
    field: &'static str,
    raw: mediapm_utils::Value::Raw<Vec<String>>,
    default: impl FnOnce() -> Vec<String>,
) -> Result<mediapm_utils::Value::Resolved<Vec<String>>, ConductorError> {
    let validated = raw.try_map_stated(|names| {
        if let Some(empty) = names.iter().find(|name| name.is_empty()) {
            return Err(ConductorError::Workflow(format!(
                "environment variable names must be non-empty (found empty name {empty:?}) (field: {field})"
            )));
        }
        Ok(names)
    })?;
    Ok(validated.resolve(default))
}

impl PlatformInheritedEnvVarsLatest {
    fn resolve(self) -> Result<crate::config::PlatformInheritedEnvVars, ConductorError> {
        Ok(crate::config::PlatformInheritedEnvVars {
            windows: resolve_platform_env_names(
                "runtime.conductor.environment.platform_inherited_env_vars.windows",
                self.windows,
                crate::config::default_windows_platform_inherited_env_var_names,
            )?,
            linux: resolve_platform_env_names(
                "runtime.conductor.environment.platform_inherited_env_vars.linux",
                self.linux,
                crate::config::default_linux_platform_inherited_env_var_names,
            )?,
            macos: resolve_platform_env_names(
                "runtime.conductor.environment.platform_inherited_env_vars.macos",
                self.macos,
                crate::config::default_macos_platform_inherited_env_var_names,
            )?,
        })
    }

    fn from_explicit(value: crate::config::PlatformInheritedEnvVars) -> Self {
        Self {
            windows: mediapm_utils::Value::Raw::Stated(value.windows.into_value()),
            linux: mediapm_utils::Value::Raw::Stated(value.linux.into_value()),
            macos: mediapm_utils::Value::Raw::Stated(value.macos.into_value()),
        }
    }
}

impl From<crate::config::PlatformInheritedEnvVars> for PlatformInheritedEnvVarsLatest {
    fn from(value: crate::config::PlatformInheritedEnvVars) -> Self {
        Self {
            windows: mediapm_utils::Value::Raw::from(value.windows),
            linux: mediapm_utils::Value::Raw::from(value.linux),
            macos: mediapm_utils::Value::Raw::from(value.macos),
        }
    }
}

/// Platform environment configuration for the conductor runtime (boundary).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimePlatformEnvConfigLatest {
    /// Platform-keyed inherited env var names (typed; keys closed to
    /// windows/linux/macos, S-D3).
    ///
    /// `Missing` means the document did not state `platform_inherited_env_vars`,
    /// so the resolved runtime falls back to the platform defaults. `Stated`
    /// means the document stated it explicitly and the stated per-platform
    /// lists win (absent platform fields inside the stated value resolve to
    /// their platform defaults).
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) platform_inherited_env_vars:
        mediapm_utils::Value::Raw<PlatformInheritedEnvVarsLatest>,
}

/// Latest persisted conductor-owned secret policy (no secret material).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct InstanceKeySecretConfigLatest {
    /// Whether keyed derivation is enabled.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) use_secret: mediapm_utils::Value::Raw<bool>,
    /// Whether generated-format and entropy checks apply.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) require_generated_format: mediapm_utils::Value::Raw<bool>,
}

impl InstanceKeySecretConfigLatest {
    /// Resolves this wire policy with typed defaults.
    pub(crate) fn resolve(self) -> InstanceKeySecretConfig {
        InstanceKeySecretConfig {
            use_secret: self.use_secret.resolve(|| true),
            require_generated_format: self.require_generated_format.resolve(|| true),
        }
    }
}

impl From<InstanceKeySecretConfigLatest> for InstanceKeySecretConfig {
    fn from(value: InstanceKeySecretConfigLatest) -> Self {
        value.resolve()
    }
}

impl From<InstanceKeySecretConfig> for InstanceKeySecretConfigLatest {
    fn from(value: InstanceKeySecretConfig) -> Self {
        Self {
            use_secret: mediapm_utils::Value::Raw::from(value.use_secret),
            require_generated_format: mediapm_utils::Value::Raw::from(
                value.require_generated_format,
            ),
        }
    }
}

/// Latest persisted step-output policy.
///
/// `enabled` controls whether a successful run's captured outputs are written.
/// It is boolean enablement, not [`SaveModeLatest`] (`true | false | "full"`),
/// which applies to output-capture and `external_data` save settings.
/// `retention_seconds` is nullable: absent = default, explicit null = never
/// expire, explicit number = that many seconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct StepOutputPolicyLatest {
    /// Whether a successful run's captured outputs are written.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) enabled: mediapm_utils::Value::Raw<bool>,
    /// Retention for written run directories.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) retention_seconds: mediapm_utils::Value::Raw<Option<u64>>,
}

impl StepOutputPolicyLatest {
    /// Resolves this wire policy with typed defaults.
    pub(crate) fn resolve(self) -> StepOutputPolicy {
        StepOutputPolicy {
            enabled: self.enabled.resolve(|| crate::defaults::DEFAULT_STEP_OUTPUTS_ENABLED),
            retention_seconds: self
                .retention_seconds
                .resolve(crate::defaults::default_step_output_retention_seconds),
        }
    }
}

fn deserialize_raw_path_string<'de, D>(
    deserializer: D,
) -> Result<mediapm_utils::Value::Raw<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    if value.is_empty() {
        return Err(serde::de::Error::custom("path must not be empty"));
    }
    Ok(mediapm_utils::Value::Raw::Stated(value))
}

fn deserialize_raw_payload_staging<'de, D>(
    deserializer: D,
) -> Result<mediapm_utils::Value::Raw<PayloadStagingLatest>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    deserialize_optional_via_json::<D, PayloadStagingLatest>(deserializer).map(|value| {
        value.map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated)
    })
}

fn deserialize_raw_config_payload_staging<'de, D>(
    deserializer: D,
) -> Result<mediapm_utils::Value::Raw<ConfigPayloadStagingLatest>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    deserialize_optional_via_json::<D, ConfigPayloadStagingLatest>(deserializer).map(|value| {
        value.map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated)
    })
}

/// Latest persisted provisioned-tool settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimeConductorProvisionedToolsConfigLatest {
    /// How a step stages a tool's provisioned payload when the tool names no strategy.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_payload_staging"
    )]
    pub(crate) payload_staging_strategy: mediapm_utils::Value::Raw<PayloadStagingLatest>,
    /// How long an unused provisioned tool entry survives, in seconds.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) ttl_seconds: mediapm_utils::Value::Raw<u64>,
}

/// Latest persisted conductor-owned runtime settings.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimeConductorConfigLatest {
    /// Platform environment configuration (inherited env var names).
    #[serde(default)]
    pub(crate) environment: RuntimePlatformEnvConfigLatest,
    /// Conductor-owned secret policy.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) instance_key_secret: mediapm_utils::Value::Raw<InstanceKeySecretConfigLatest>,
    /// How long an unreferenced instance survives, in seconds.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) instance_ttl_seconds: mediapm_utils::Value::Raw<u64>,
    /// Interval between conductor maintenance passes, in seconds.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) maintenance_interval_seconds: mediapm_utils::Value::Raw<u64>,
    /// Provisioned-tool settings.
    #[serde(default)]
    pub(crate) provisioned_tools: RuntimeConductorProvisionedToolsConfigLatest,
    /// Step-output policy.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) step_outputs: mediapm_utils::Value::Raw<StepOutputPolicyLatest>,
}

/// Latest persisted path settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimePathsConfigLatest {
    /// CAS store directory.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) cas_store_dir: mediapm_utils::Value::Raw<String>,
    /// Conductor-owned cache directory.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_cache_dir: mediapm_utils::Value::Raw<String>,
    /// User conductor config path.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_config_file: mediapm_utils::Value::Raw<String>,
    /// Conductor base directory.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_dir: mediapm_utils::Value::Raw<String>,
    /// Generated env example file path.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_env_example_file: mediapm_utils::Value::Raw<String>,
    /// User env file path.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_env_file: mediapm_utils::Value::Raw<String>,
    /// Generated gitignore file path.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_gitignore_file: mediapm_utils::Value::Raw<String>,
    /// Provisioned tools directory.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_provisioned_tools_dir: mediapm_utils::Value::Raw<String>,
    /// Conductor schema directory.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_schemas_dir: mediapm_utils::Value::Raw<String>,
    /// Conductor state config path.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_state_config_file: mediapm_utils::Value::Raw<String>,
    /// Step-output directory.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        deserialize_with = "deserialize_raw_path_string"
    )]
    pub(crate) conductor_step_outputs_dir: mediapm_utils::Value::Raw<String>,
}

/// Latest persisted CAS settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimeCasConfigLatest {
    /// How cache reads are verified.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) verify_on_read: mediapm_utils::Value::Raw<VerifyOnReadConfig>,
    /// Interval between CAS maintenance passes, in seconds.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) maintenance_interval_seconds: mediapm_utils::Value::Raw<u64>,
    /// TTL of the CAS reconstructed-bytes cache, in seconds.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) reconstructed_cache_ttl_seconds: mediapm_utils::Value::Raw<u64>,
}

/// Deserializes an enum-typed field through JSON.
///
/// The Nickel deserializer hands an enum a bare string, which serde's enum
/// reader refuses; the JSON intermediate is the form it accepts.
fn deserialize_optional_via_json<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let raw = serde_json::Value::deserialize(deserializer)?;
    serde_json::from_value(raw).map(Some).map_err(serde::de::Error::custom)
}

/// Runtime configuration for the conductor itself (not per-tool).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ConductorRuntimeConfigLatest {
    /// CAS read-verification and maintenance settings.
    #[serde(default)]
    pub(crate) cas: RuntimeCasConfigLatest,
    /// Conductor-owned runtime settings.
    #[serde(default)]
    pub(crate) conductor: RuntimeConductorConfigLatest,
    /// Path settings.
    #[serde(default)]
    pub(crate) paths: RuntimePathsConfigLatest,
}

/// Latest persisted tool kind (tagged by `kind` field).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ToolKindLatest {
    /// Builtin tool.
    Builtin {
        /// Versioned builtin identifier (e.g. "echo@v1").
        builtin_id: String,
    },
    /// External executable command.
    Executable {
        /// Executable command (path or name on PATH).
        command: Vec<String>,
        /// Environment variables for the process.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        env_vars: BTreeMap<String, String>,
        /// Accepted exit codes (empty = any non-negative).
        #[serde(default)]
        success_codes: Vec<i32>,
    },
}

/// Latest persisted tool spec.
///
/// Custom Serialize/Deserialize flattens the tagged `kind` enum into a flat
/// record shape matching the Nickel v2 contract: `kind = "builtin"` as a plain
/// string with variant-specific fields (`name`, `command`, etc.) as sibling
/// entries rather than nested under `kind = { kind = "builtin", ... }`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ToolSpecLatest {
    /// Tool kind.
    pub(crate) kind: ToolKindLatest,
    /// Logical tool name (display-only).
    pub(crate) name: String,
    /// Human-readable tool version, absent when the document makes no claim.
    ///
    /// `Missing` is the wire shape for an omitted Nickel `| optional` field.
    /// An empty string is not representable: the Nickel contract types this as
    /// `NonEmptyStringV2 | optional`.
    pub(crate) version: mediapm_utils::Value::Raw<String>,
    /// Declared inputs.
    pub(crate) inputs: mediapm_utils::Value::Raw<BTreeMap<String, ToolInputSpecLatest>>,
    /// Default input values.
    pub(crate) default_inputs: mediapm_utils::Value::Raw<BTreeMap<String, InputBindingLatest>>,
    /// Declared output specs keyed by output name.
    pub(crate) outputs: mediapm_utils::Value::Raw<BTreeMap<String, OutputCaptureSpecLatest>>,
    /// Runtime config.
    pub(crate) runtime: mediapm_utils::Value::Raw<ToolRuntimeLatest>,
}

/// Flat-record keys accepted by `ToolSpecLatest`'s custom Deserialize (S-D2).
const TOOL_SPEC_LATEST_KNOWN_KEYS: [&str; 11] = [
    "kind",
    "name",
    "version",
    "builtin_id",
    "command",
    "env_vars",
    "success_codes",
    "inputs",
    "default_inputs",
    "outputs",
    "runtime",
];

impl Serialize for ToolSpecLatest {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(None)?;

        match &self.kind {
            ToolKindLatest::Builtin { builtin_id } => {
                map.serialize_entry("kind", "builtin")?;
                map.serialize_entry("builtin_id", builtin_id)?;
            }
            ToolKindLatest::Executable { command, env_vars, success_codes } => {
                map.serialize_entry("kind", "executable")?;
                map.serialize_entry("command", command)?;
                if !env_vars.is_empty() {
                    map.serialize_entry("env_vars", env_vars)?;
                }
                if !success_codes.is_empty() {
                    map.serialize_entry("success_codes", success_codes)?;
                }
            }
        }

        map.serialize_entry("name", &self.name)?;

        if let Some(version) = self.version.as_stated() {
            map.serialize_entry("version", version)?;
        }
        if let Some(inputs) = self.inputs.as_stated() {
            map.serialize_entry("inputs", inputs)?;
        }
        if let Some(default_inputs) = self.default_inputs.as_stated() {
            map.serialize_entry("default_inputs", default_inputs)?;
        }
        if let Some(outputs) = self.outputs.as_stated() {
            map.serialize_entry("outputs", outputs)?;
        }
        if let Some(runtime) = self.runtime.as_stated() {
            map.serialize_entry("runtime", runtime)?;
        }

        map.end()
    }
}

impl<'de> Deserialize<'de> for ToolSpecLatest {
    #[expect(clippy::too_many_lines, reason = "custom flattening deserializer is necessarily long")]
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;

        // The Nickel deserializer exports all numbers as f64 (including
        // integers).  serde_json::from_value for Rust integer types (such as
        // `usize` in ToolRuntimeLatest) rejects f64 values.  Walk the value
        // tree and convert any float representing a whole number into its
        // corresponding integer representation so downstream
        // serde_json::from_value calls succeed.
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_precision_loss,
            clippy::cast_sign_loss,
            reason = "f64 bounds approximate u64/i64 limits; the range checks make each cast lossless within its arm"
        )]
        fn normalize_numbers(val: &mut serde_json::Value) {
            const MAX_U64_AS_F64: f64 = u64::MAX as f64;
            const MAX_I64_AS_F64: f64 = i64::MAX as f64;
            const MIN_I64_AS_F64: f64 = i64::MIN as f64;

            match val {
                serde_json::Value::Number(n) => {
                    if let Some(f) = n.as_f64()
                        && f.is_finite()
                        && f.fract() == 0.0
                    {
                        if (0.0..=MAX_U64_AS_F64).contains(&f) {
                            *val = serde_json::Value::Number(serde_json::Number::from(f as u64));
                        } else if (MIN_I64_AS_F64..=MAX_I64_AS_F64).contains(&f) {
                            *val = serde_json::Value::Number(serde_json::Number::from(f as i64));
                        }
                    }
                }
                serde_json::Value::Array(arr) => {
                    arr.iter_mut().for_each(normalize_numbers);
                }
                serde_json::Value::Object(obj) => {
                    obj.values_mut().for_each(normalize_numbers);
                }
                _ => {}
            }
        }

        // Capture the entire record as a JSON value then extract fields.
        // This intermediate step lets us flatten the tagged `kind` enum into a
        // flat string + sibling variant fields.
        let mut value = serde_json::Value::deserialize(deserializer)?;

        normalize_numbers(&mut value);

        let map = value
            .as_object()
            .ok_or_else(|| D::Error::custom("expected a map for ToolSpecLatest"))?;

        let kind_str = map
            .get("kind")
            .and_then(|v| v.as_str())
            .ok_or_else(|| D::Error::missing_field("kind"))?;

        let name = map
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or_else(|| D::Error::missing_field("name"))?
            .to_string();

        let version = map
            .get("version")
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| D::Error::custom("expected version to be a string"))
                    .map(String::from)
            })
            .transpose()?
            .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated);

        let kind = match kind_str {
            "builtin" => {
                let builtin_id = map
                    .get("builtin_id")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| D::Error::missing_field("builtin_id"))?
                    .to_string();
                ToolKindLatest::Builtin { builtin_id }
            }
            "executable" => {
                let command: Vec<String> = map
                    .get("command")
                    .ok_or_else(|| D::Error::missing_field("command"))?
                    .as_array()
                    .ok_or_else(|| D::Error::custom("expected command to be an array of strings"))?
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .ok_or_else(|| {
                                D::Error::custom("expected command element to be a string")
                            })
                            .map(String::from)
                    })
                    .collect::<Result<Vec<_>, _>>()?;

                let env_vars = map
                    .get("env_vars")
                    .map(|v| serde_json::from_value(v.clone()))
                    .transpose()
                    .map_err(|e| D::Error::custom(format!("invalid env_vars: {e}")))?
                    .unwrap_or_default();

                let success_codes = map
                    .get("success_codes")
                    .map(|v| serde_json::from_value(v.clone()))
                    .transpose()
                    .map_err(|e| D::Error::custom(format!("invalid success_codes: {e}")))?
                    .unwrap_or_default();

                ToolKindLatest::Executable { command, env_vars, success_codes }
            }
            other => {
                return Err(D::Error::custom(format!(
                    "unknown tool kind '{other}'; expected 'builtin' or 'executable'"
                )));
            }
        };

        let inputs = map
            .get("inputs")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| D::Error::custom(format!("invalid inputs: {e}")))?
            .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated);

        let default_inputs = map
            .get("default_inputs")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| D::Error::custom(format!("invalid default_inputs: {e}")))?
            .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated);

        let outputs = map
            .get("outputs")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| D::Error::custom(format!("invalid outputs: {e}")))?
            .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated);

        let runtime = map
            .get("runtime")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| D::Error::custom(format!("invalid runtime: {e}")))?
            .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated);

        // S-D2: reject unknown keys on the flat record.  Derive-based
        // `deny_unknown_fields` does not apply to custom Deserialize impls,
        // so the check is manual over the captured map.
        if let Some(unknown) =
            map.keys().find(|k| !TOOL_SPEC_LATEST_KNOWN_KEYS.contains(&k.as_str()))
        {
            return Err(D::Error::custom(format!("unknown field '{unknown}' for ToolSpecLatest")));
        }

        Ok(ToolSpecLatest { kind, name, version, inputs, default_inputs, outputs, runtime })
    }
}

/// Latest persisted step runtime override.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct StepRuntimeLatest {
    /// Retries after the first failed attempt; absent or explicit `null` inherits the tool's value.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) max_retries: mediapm_utils::Value::Raw<Option<usize>>,
}

/// Latest persisted workflow step spec.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowStepSpecLatest {
    /// Step id.
    pub(crate) id: String,
    /// Referenced tool name.
    pub(crate) tool: String,
    /// Input values (string or array of strings).
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) inputs: mediapm_utils::Value::Raw<BTreeMap<String, InputBindingLatest>>,
    /// Output capture specs keyed by output name.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) outputs: mediapm_utils::Value::Raw<BTreeMap<String, OutputCaptureSpecLatest>>,
    /// Runtime overrides for this step.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) runtime: mediapm_utils::Value::Raw<StepRuntimeLatest>,
    /// Explicit dependencies.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) depends_on: mediapm_utils::Value::Raw<Vec<String>>,
}

/// Latest persisted workflow spec.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowSpecLatest {
    /// Workflow name.
    pub(crate) name: String,
    /// Display label.
    ///
    /// Omitted when absent: the v2 Nickel contract types these fields as
    /// `| NonEmptyStringV2 | optional`, which rejects empty strings.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) display_name: mediapm_utils::Value::Raw<String>,
    /// Description.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) description: mediapm_utils::Value::Raw<String>,
    /// Ordered steps.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) steps: mediapm_utils::Value::Raw<Vec<WorkflowStepSpecLatest>>,
}

/// Latest persisted external data entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExternalDataEntryLatest {
    /// CAS hash of the external blob (redundant with map key; kept for
    /// compatibility).
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) hash: mediapm_utils::Value::Raw<mediapm_cas::Hash>,
    /// Human-readable description.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) description: mediapm_utils::Value::Raw<String>,
    /// Save policy for this blob.
    ///
    /// Optional: absent defaults to `Saved` at the decode boundary (explicit
    /// beats implicit).
    #[serde(
        rename = "save",
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing"
    )]
    pub(crate) save_mode: mediapm_utils::Value::Raw<SaveModeLatest>,
}

/// Top-level Nickel envelope for the latest schema version.
///
/// This is the primary deserialization target after Nickel evaluation and
/// migration.  All persisted documents produce this type on decode.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NickelEnvelopeLatest {
    /// Schema version marker.
    pub(crate) version: u32,
    /// Tool definitions keyed by tool name.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) tools: mediapm_utils::Value::Raw<BTreeMap<String, ToolSpecLatest>>,
    /// Workflow definitions.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) workflows: mediapm_utils::Value::Raw<Vec<WorkflowSpecLatest>>,
    /// External data entries keyed by CAS hash.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) external_data:
        mediapm_utils::Value::Raw<BTreeMap<mediapm_cas::Hash, ExternalDataEntryLatest>>,
    /// Conductor-level runtime configuration.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub(crate) runtime: mediapm_utils::Value::Raw<ConductorRuntimeConfigLatest>,
}

/// Envelope serializer that states every top-level field, empty collections
/// included.
///
/// The ordinary [`NickelEnvelopeLatest`] serialization skips an empty `tools`
/// or `external_data` map and keeps `workflows` minimal, which is what a
/// hand-written user document wants. A generated document is the opposite: it
/// must state every schema field so a reader does not have to know this
/// build's defaults, so an empty map is still written as `{}` and an empty
/// workflow list as `[]`.
pub(crate) struct NickelEnvelopeExplicit(pub(crate) NickelEnvelopeLatest);

impl Serialize for NickelEnvelopeExplicit {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(Some(5))?;
        map.serialize_entry("version", &self.0.version)?;
        // Generated documents explicitize the envelope groups even when empty.
        // Per-entry contents keep their own omission rules (tools.* and
        // external_data entries preserve merge-safe omission).
        let tools = self.0.tools.as_stated().cloned().unwrap_or_default();
        let workflows = self.0.workflows.as_stated().cloned().unwrap_or_default();
        let external_data = self.0.external_data.as_stated().cloned().unwrap_or_default();
        let runtime = self.0.runtime.as_stated().cloned().unwrap_or_default();
        map.serialize_entry("tools", &tools)?;
        map.serialize_entry("workflows", &workflows)?;
        map.serialize_entry("external_data", &external_data)?;
        map.serialize_entry("runtime", &runtime)?;
        map.end()
    }
}

// ---------------------------------------------------------------------------
// Bridge: persisted envelope → runtime config types
// ---------------------------------------------------------------------------

impl TryFrom<NickelEnvelopeLatest> for NickelDocument {
    type Error = ConductorError;

    fn try_from(envelope: NickelEnvelopeLatest) -> Result<Self, Self::Error> {
        let tools = envelope.tools.try_map_stated(|tools| {
            tools
                .into_iter()
                .map(|(name, spec)| Ok::<_, ConductorError>((name, tool_spec_from_latest(spec)?)))
                .collect::<Result<BTreeMap<_, _>, _>>()
        })?;
        let workflows = envelope.workflows.try_map_stated(|workflows| {
            workflows.into_iter().map(workflow_spec_from_latest).collect::<Result<Vec<_>, _>>()
        })?;
        let external_data = envelope.external_data.try_map_stated(|external_data| {
            Ok::<_, ConductorError>(
                external_data
                    .into_iter()
                    .map(|(hash, entry)| {
                        let save_mode = entry
                            .save_mode
                            .map_stated(crate::state::OutputSaveMode::from)
                            .resolve(|| crate::state::OutputSaveMode::Saved);
                        (
                            hash,
                            super::super::ExternalDataEntry {
                                description: entry.description.map_stated(Some).resolve(|| None),
                                save_mode,
                            },
                        )
                    })
                    .collect(),
            )
        })?;
        let runtime =
            envelope.runtime.try_map_stated(super::super::ConductorRuntimeConfig::try_from)?;
        Ok(NickelDocument {
            tools: tools.resolve(BTreeMap::new),
            workflows: workflows.resolve(Vec::new),
            external_data: external_data.resolve(BTreeMap::new),
            runtime: runtime.resolve(super::super::ConductorRuntimeConfig::default),
        })
    }
}

impl From<NickelDocument> for NickelEnvelopeLatest {
    fn from(doc: NickelDocument) -> Self {
        // Read the default before moving the document: every tool's staging
        // choice is resolved against it, and the encoder omits the choices that
        // repeat it.
        let document_default =
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value();
        let tools = match doc.tools {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(tools) => mediapm_utils::Value::Raw::Stated(
                tools
                    .into_iter()
                    .map(|(name, spec)| (name, tool_spec_to_latest(spec, document_default)))
                    .collect(),
            ),
        };
        let workflows = match doc.workflows {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(workflows) => {
                mediapm_utils::Value::Raw::Stated(
                    workflows.into_iter().map(workflow_spec_to_latest).collect(),
                )
            }
        };
        let external_data = match doc.external_data {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(external_data) => {
                mediapm_utils::Value::Raw::Stated(
                    external_data
                        .into_iter()
                        .map(|(hash, entry)| {
                            (
                                hash,
                                ExternalDataEntryLatest {
                                    // Redundant with the map key; kept for wire compatibility.
                                    hash: mediapm_utils::Value::Raw::Stated(hash),
                                    description: match entry.description {
                                        mediapm_utils::Value::Resolved::Default(_)
                                        | mediapm_utils::Value::Resolved::Explicit(None) => {
                                            mediapm_utils::Value::Raw::Missing
                                        }
                                        mediapm_utils::Value::Resolved::Explicit(Some(v)) => {
                                            mediapm_utils::Value::Raw::Stated(v)
                                        }
                                    },
                                    save_mode: match entry.save_mode {
                                        mediapm_utils::Value::Resolved::Default(_) => {
                                            mediapm_utils::Value::Raw::Missing
                                        }
                                        mediapm_utils::Value::Resolved::Explicit(v) => {
                                            mediapm_utils::Value::Raw::Stated(v.into())
                                        }
                                    },
                                },
                            )
                        })
                        .collect(),
                )
            }
        };
        let runtime = match doc.runtime {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(runtime) => {
                mediapm_utils::Value::Raw::Stated(runtime.into())
            }
        };
        NickelEnvelopeLatest {
            version: NICKEL_VERSION_LATEST,
            tools,
            workflows,
            external_data,
            runtime,
        }
    }
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------

fn resolve_raw_path(
    field: &'static str,
    raw: mediapm_utils::Value::Raw<String>,
) -> Result<mediapm_utils::Value::Resolved<std::path::PathBuf>, ConductorError> {
    let validated = raw.try_map_stated(|value| {
        mediapm_utils::Value::reject_empty_required_string(field, value)
            .map(std::path::PathBuf::from)
            .map_err(|error| ConductorError::Workflow(format!("{error} (field: {field})")))
    })?;
    Ok(validated.resolve(std::path::PathBuf::new))
}

impl TryFrom<ConductorRuntimeConfigLatest> for super::super::ConductorRuntimeConfig {
    type Error = ConductorError;

    fn try_from(rt: ConductorRuntimeConfigLatest) -> Result<Self, Self::Error> {
        Ok(super::super::ConductorRuntimeConfig {
            cas: RuntimeCasConfig {
                verify_on_read: rt.cas.verify_on_read.resolve(VerifyOnReadConfig::default),
                maintenance_interval_seconds: rt
                    .cas
                    .maintenance_interval_seconds
                    .resolve(crate::defaults::default_cas_maintenance_interval_seconds),
                reconstructed_cache_ttl_seconds: rt
                    .cas
                    .reconstructed_cache_ttl_seconds
                    .resolve(crate::defaults::default_cas_reconstructed_cache_ttl_seconds),
            },
            conductor: RuntimeConductorConfig {
                environment: super::super::RuntimePlatformEnvConfig {
                    platform_inherited_env_vars: match rt
                        .conductor
                        .environment
                        .platform_inherited_env_vars
                    {
                        mediapm_utils::Value::Raw::Missing => {
                            mediapm_utils::Value::Resolved::Default(
                                super::super::PlatformInheritedEnvVars::default(),
                            )
                        }
                        mediapm_utils::Value::Raw::Stated(v) => {
                            mediapm_utils::Value::Resolved::Explicit(v.resolve()?)
                        }
                    },
                },
                instance_key_secret: match rt.conductor.instance_key_secret {
                    mediapm_utils::Value::Raw::Missing => InstanceKeySecretConfig::default(),
                    mediapm_utils::Value::Raw::Stated(v) => InstanceKeySecretConfig::from(v),
                },
                instance_ttl_seconds: rt
                    .conductor
                    .instance_ttl_seconds
                    .resolve(crate::defaults::default_instance_ttl_seconds),
                maintenance_interval_seconds: rt
                    .conductor
                    .maintenance_interval_seconds
                    .resolve(crate::defaults::default_conductor_maintenance_interval_seconds),
                provisioned_tools: super::super::RuntimeConductorProvisionedToolsConfig {
                    payload_staging_strategy: rt
                        .conductor
                        .provisioned_tools
                        .payload_staging_strategy
                        .map_stated(PayloadStaging::from)
                        .resolve(PayloadStaging::default),
                    ttl_seconds: rt
                        .conductor
                        .provisioned_tools
                        .ttl_seconds
                        .resolve(crate::defaults::default_provisioned_tool_ttl_seconds),
                },
                step_outputs: match rt.conductor.step_outputs {
                    mediapm_utils::Value::Raw::Missing => StepOutputPolicy::default(),
                    mediapm_utils::Value::Raw::Stated(v) => v.resolve(),
                },
            },
            paths: RuntimePathsConfig {
                cas_store_dir: resolve_raw_path(
                    "runtime.paths.cas_store_dir",
                    rt.paths.cas_store_dir,
                )?,
                conductor_cache_dir: resolve_raw_path(
                    "runtime.paths.conductor_cache_dir",
                    rt.paths.conductor_cache_dir,
                )?,
                conductor_config_file: resolve_raw_path(
                    "runtime.paths.conductor_config_file",
                    rt.paths.conductor_config_file,
                )?,
                conductor_dir: resolve_raw_path(
                    "runtime.paths.conductor_dir",
                    rt.paths.conductor_dir,
                )?,
                conductor_env_example_file: resolve_raw_path(
                    "runtime.paths.conductor_env_example_file",
                    rt.paths.conductor_env_example_file,
                )?,
                conductor_env_file: resolve_raw_path(
                    "runtime.paths.conductor_env_file",
                    rt.paths.conductor_env_file,
                )?,
                conductor_gitignore_file: resolve_raw_path(
                    "runtime.paths.conductor_gitignore_file",
                    rt.paths.conductor_gitignore_file,
                )?,
                conductor_provisioned_tools_dir: resolve_raw_path(
                    "runtime.paths.conductor_provisioned_tools_dir",
                    rt.paths.conductor_provisioned_tools_dir,
                )?,
                conductor_schemas_dir: resolve_raw_path(
                    "runtime.paths.conductor_schemas_dir",
                    rt.paths.conductor_schemas_dir,
                )?,
                conductor_state_config_file: resolve_raw_path(
                    "runtime.paths.conductor_state_config_file",
                    rt.paths.conductor_state_config_file,
                )?,
                conductor_step_outputs_dir: resolve_raw_path(
                    "runtime.paths.conductor_step_outputs_dir",
                    rt.paths.conductor_step_outputs_dir,
                )?,
            },
        })
    }
}

fn path_to_raw(
    resolved: mediapm_utils::Value::Resolved<std::path::PathBuf>,
) -> mediapm_utils::Value::Raw<String> {
    match resolved {
        mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
        mediapm_utils::Value::Resolved::Explicit(path) => {
            mediapm_utils::Value::Raw::Stated(path.to_string_lossy().into_owned())
        }
    }
}

fn secret_to_raw(
    secret: &InstanceKeySecretConfig,
) -> mediapm_utils::Value::Raw<InstanceKeySecretConfigLatest> {
    if secret.use_secret.is_default() && secret.require_generated_format.is_default() {
        return mediapm_utils::Value::Raw::Missing;
    }
    mediapm_utils::Value::Raw::Stated(InstanceKeySecretConfigLatest {
        use_secret: mediapm_utils::Value::Raw::from(secret.use_secret),
        require_generated_format: mediapm_utils::Value::Raw::from(secret.require_generated_format),
    })
}

fn secret_to_raw_explicit(
    secret: &InstanceKeySecretConfig,
) -> mediapm_utils::Value::Raw<InstanceKeySecretConfigLatest> {
    mediapm_utils::Value::Raw::Stated(InstanceKeySecretConfigLatest {
        use_secret: mediapm_utils::Value::Raw::Stated(secret.use_secret.into_value()),
        require_generated_format: mediapm_utils::Value::Raw::Stated(
            secret.require_generated_format.into_value(),
        ),
    })
}

fn step_outputs_to_raw(
    policy: &StepOutputPolicy,
) -> mediapm_utils::Value::Raw<StepOutputPolicyLatest> {
    let enabled_default = policy.enabled.is_default();
    let retention_default = policy.retention_seconds.is_default();
    if enabled_default && retention_default {
        return mediapm_utils::Value::Raw::Missing;
    }
    mediapm_utils::Value::Raw::Stated(StepOutputPolicyLatest {
        enabled: mediapm_utils::Value::Raw::from(policy.enabled),
        retention_seconds: mediapm_utils::Value::Raw::from(policy.retention_seconds),
    })
}

fn step_outputs_to_raw_explicit(
    policy: &StepOutputPolicy,
) -> mediapm_utils::Value::Raw<StepOutputPolicyLatest> {
    mediapm_utils::Value::Raw::Stated(StepOutputPolicyLatest {
        enabled: mediapm_utils::Value::Raw::Stated(policy.enabled.into_value()),
        retention_seconds: mediapm_utils::Value::Raw::Stated(policy.retention_seconds.into_value()),
    })
}

impl From<super::super::ConductorRuntimeConfig> for ConductorRuntimeConfigLatest {
    fn from(rt: super::super::ConductorRuntimeConfig) -> Self {
        ConductorRuntimeConfigLatest {
            cas: RuntimeCasConfigLatest {
                verify_on_read: mediapm_utils::Value::Raw::from(rt.cas.verify_on_read),
                maintenance_interval_seconds: mediapm_utils::Value::Raw::from(
                    rt.cas.maintenance_interval_seconds,
                ),
                reconstructed_cache_ttl_seconds: mediapm_utils::Value::Raw::from(
                    rt.cas.reconstructed_cache_ttl_seconds,
                ),
            },
            conductor: RuntimeConductorConfigLatest {
                environment: RuntimePlatformEnvConfigLatest {
                    platform_inherited_env_vars: rt
                        .conductor
                        .environment
                        .platform_inherited_env_vars
                        .map(PlatformInheritedEnvVarsLatest::from)
                        .into_raw(),
                },
                instance_key_secret: secret_to_raw(&rt.conductor.instance_key_secret),
                instance_ttl_seconds: mediapm_utils::Value::Raw::from(
                    rt.conductor.instance_ttl_seconds,
                ),
                maintenance_interval_seconds: mediapm_utils::Value::Raw::from(
                    rt.conductor.maintenance_interval_seconds,
                ),
                provisioned_tools: RuntimeConductorProvisionedToolsConfigLatest {
                    payload_staging_strategy: mediapm_utils::Value::Raw::from(
                        rt.conductor
                            .provisioned_tools
                            .payload_staging_strategy
                            .map(PayloadStagingLatest::from),
                    ),
                    ttl_seconds: mediapm_utils::Value::Raw::from(
                        rt.conductor.provisioned_tools.ttl_seconds,
                    ),
                },
                step_outputs: step_outputs_to_raw(&rt.conductor.step_outputs),
            },
            paths: RuntimePathsConfigLatest {
                cas_store_dir: path_to_raw(rt.paths.cas_store_dir),
                conductor_cache_dir: path_to_raw(rt.paths.conductor_cache_dir),
                conductor_config_file: path_to_raw(rt.paths.conductor_config_file),
                conductor_dir: path_to_raw(rt.paths.conductor_dir),
                conductor_env_example_file: path_to_raw(rt.paths.conductor_env_example_file),
                conductor_env_file: path_to_raw(rt.paths.conductor_env_file),
                conductor_gitignore_file: path_to_raw(rt.paths.conductor_gitignore_file),
                conductor_provisioned_tools_dir: path_to_raw(
                    rt.paths.conductor_provisioned_tools_dir,
                ),
                conductor_schemas_dir: path_to_raw(rt.paths.conductor_schemas_dir),
                conductor_state_config_file: path_to_raw(rt.paths.conductor_state_config_file),
                conductor_step_outputs_dir: path_to_raw(rt.paths.conductor_step_outputs_dir),
            },
        }
    }
}

impl ConductorRuntimeConfigLatest {
    /// Converts a resolved runtime config to its wire form with every
    /// conductor-owned setting stated, defaults included.
    ///
    /// # Errors
    ///
    /// Returns a message when a path is not valid UTF-8.
    #[expect(
        clippy::too_many_lines,
        reason = "explicit materialization enumerates every runtime field"
    )]
    pub(crate) fn from_runtime_explicit(
        rt: super::super::ConductorRuntimeConfig,
    ) -> Result<Self, String> {
        let path_string = |name: &str, path: &std::path::Path| -> Result<String, String> {
            let value = path
                .to_str()
                .ok_or_else(|| format!("{name} path {} is not valid UTF-8", path.display()))?;
            if value.trim().is_empty() {
                return Err(format!("{name} must not be empty; omit the field to use the default"));
            }
            Ok(value.to_string())
        };
        let explicit_path = |name: &str,
                             value: mediapm_utils::Value::Resolved<std::path::PathBuf>|
         -> Result<mediapm_utils::Value::Raw<String>, String> {
            match value {
                mediapm_utils::Value::Resolved::Explicit(path) => {
                    Ok(mediapm_utils::Value::Raw::Stated(path_string(name, &path)?))
                }
                mediapm_utils::Value::Resolved::Default(path) => {
                    if path.as_os_str().is_empty() {
                        // Derived runtime paths default to "compute from conductor_dir".
                        // There is no stable concrete string to explicitize before
                        // resolution, so the default stays omitted rather than encoded
                        // as an empty-string sentinel.
                        Ok(mediapm_utils::Value::Raw::Missing)
                    } else {
                        Ok(mediapm_utils::Value::Raw::Stated(path_string(name, &path)?))
                    }
                }
            }
        };
        Ok(Self {
            cas: RuntimeCasConfigLatest {
                verify_on_read: mediapm_utils::Value::Raw::Stated(
                    rt.cas.verify_on_read.into_value().explicitized(),
                ),
                maintenance_interval_seconds: mediapm_utils::Value::Raw::Stated(
                    rt.cas.maintenance_interval_seconds.into_value(),
                ),
                reconstructed_cache_ttl_seconds: mediapm_utils::Value::Raw::Stated(
                    rt.cas.reconstructed_cache_ttl_seconds.into_value(),
                ),
            },
            conductor: RuntimeConductorConfigLatest {
                environment: RuntimePlatformEnvConfigLatest {
                    platform_inherited_env_vars: mediapm_utils::Value::Raw::Stated(
                        PlatformInheritedEnvVarsLatest::from_explicit(
                            rt.conductor.environment.platform_inherited_env_vars.into_value(),
                        ),
                    ),
                },
                instance_key_secret: secret_to_raw_explicit(&rt.conductor.instance_key_secret),
                instance_ttl_seconds: mediapm_utils::Value::Raw::Stated(
                    rt.conductor.instance_ttl_seconds.into_value(),
                ),
                maintenance_interval_seconds: mediapm_utils::Value::Raw::Stated(
                    rt.conductor.maintenance_interval_seconds.into_value(),
                ),
                provisioned_tools: RuntimeConductorProvisionedToolsConfigLatest {
                    payload_staging_strategy: mediapm_utils::Value::Raw::Stated(
                        PayloadStagingLatest::from(
                            rt.conductor.provisioned_tools.payload_staging_strategy.into_value(),
                        ),
                    ),
                    ttl_seconds: mediapm_utils::Value::Raw::Stated(
                        rt.conductor.provisioned_tools.ttl_seconds.into_value(),
                    ),
                },
                step_outputs: step_outputs_to_raw_explicit(&rt.conductor.step_outputs),
            },
            paths: RuntimePathsConfigLatest {
                cas_store_dir: explicit_path("cas store dir", rt.paths.cas_store_dir)?,
                conductor_cache_dir: explicit_path(
                    "conductor cache dir",
                    rt.paths.conductor_cache_dir,
                )?,
                conductor_config_file: explicit_path(
                    "conductor config file",
                    rt.paths.conductor_config_file,
                )?,
                conductor_dir: explicit_path("conductor dir", rt.paths.conductor_dir)?,
                conductor_env_example_file: explicit_path(
                    "conductor env example file",
                    rt.paths.conductor_env_example_file,
                )?,
                conductor_env_file: explicit_path(
                    "conductor env file",
                    rt.paths.conductor_env_file,
                )?,
                conductor_gitignore_file: explicit_path(
                    "conductor gitignore file",
                    rt.paths.conductor_gitignore_file,
                )?,
                conductor_provisioned_tools_dir: explicit_path(
                    "conductor provisioned tools dir",
                    rt.paths.conductor_provisioned_tools_dir,
                )?,
                conductor_schemas_dir: explicit_path(
                    "conductor schema dir",
                    rt.paths.conductor_schemas_dir,
                )?,
                conductor_state_config_file: explicit_path(
                    "conductor state config file",
                    rt.paths.conductor_state_config_file,
                )?,
                conductor_step_outputs_dir: explicit_path(
                    "conductor step outputs dir",
                    rt.paths.conductor_step_outputs_dir,
                )?,
            },
        })
    }
}

fn output_capture_spec_from_latest(
    o: OutputCaptureSpecLatest,
) -> Result<OutputCaptureSpec, ConductorError> {
    let capture = CaptureKind::parse_token(&o.capture).map_err(ConductorError::Workflow)?;
    Ok(OutputCaptureSpec {
        name: o.name,
        capture,
        save: o
            .save
            .map_stated(|v| match v {
                SaveModeLatest::False => SaveMode::False,
                SaveModeLatest::True => SaveMode::True,
                SaveModeLatest::Full => SaveMode::Full,
            })
            .resolve(|| SaveMode::True),
        allow_empty: o.allow_empty.resolve(|| false),
    })
}

fn tool_spec_from_latest(spec: ToolSpecLatest) -> Result<ToolSpec, ConductorError> {
    let outputs = spec.outputs.try_map_stated(|outputs| {
        outputs
            .into_iter()
            .map(|(name, o)| Ok::<_, ConductorError>((name, output_capture_spec_from_latest(o)?)))
            .collect::<Result<BTreeMap<_, _>, _>>()
    })?;
    let inputs = spec.inputs.map_stated(|inputs| {
        inputs
            .into_iter()
            .map(|(name, input)| {
                (
                    name,
                    ToolInputSpec {
                        kind: input
                            .kind
                            .map_stated(|k| match k {
                                ToolInputKindLatest::String => ToolInputKind::String,
                                ToolInputKindLatest::Content => ToolInputKind::Content,
                                ToolInputKindLatest::Env => ToolInputKind::Env,
                                ToolInputKindLatest::StringList => ToolInputKind::StringList,
                            })
                            .resolve(ToolInputKind::default),
                        required: input.required.resolve(|| false),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>()
    });
    let default_inputs = spec.default_inputs.map_stated(|default_inputs| {
        default_inputs
            .into_iter()
            .map(|(k, v)| (k, super::super::InputBinding::from(v)))
            .collect::<BTreeMap<_, _>>()
    });
    let runtime = spec.runtime.map_stated(tool_runtime_from_latest).resolve(ToolRuntime::default);
    Ok(ToolSpec {
        kind: match spec.kind {
            ToolKindLatest::Builtin { builtin_id } => ToolKindSpec::Builtin { builtin_id },
            ToolKindLatest::Executable { command, env_vars, success_codes } => {
                ToolKindSpec::Executable { command, env_vars, success_codes }
            }
        },
        name: spec.name,
        version: spec.version.map_stated(Some).resolve(|| None),
        inputs: inputs.resolve(BTreeMap::new),
        default_inputs: default_inputs.resolve(BTreeMap::new),
        outputs: outputs.resolve(BTreeMap::new),
        runtime,
    })
}

fn output_capture_spec_to_latest(o: OutputCaptureSpec) -> OutputCaptureSpecLatest {
    OutputCaptureSpecLatest {
        name: o.name,
        capture: o.capture.to_token(),
        save: o
            .save
            .map(|v| match v {
                SaveMode::False => SaveModeLatest::False,
                SaveMode::True => SaveModeLatest::True,
                SaveMode::Full => SaveModeLatest::Full,
            })
            .into_raw(),
        allow_empty: o.allow_empty.into_raw(),
    }
}

/// Writes one tool spec into the latest envelope shape.
///
/// `document_default` reaches the runtime conversion, which omits a staging
/// strategy the default already gives.
fn tool_spec_to_latest(spec: ToolSpec, document_default: PayloadStaging) -> ToolSpecLatest {
    ToolSpecLatest {
        kind: match spec.kind {
            ToolKindSpec::Builtin { builtin_id } => ToolKindLatest::Builtin { builtin_id },
            ToolKindSpec::Executable { command, env_vars, success_codes } => {
                ToolKindLatest::Executable { command, env_vars, success_codes }
            }
        },
        name: spec.name,
        version: match spec.version {
            mediapm_utils::Value::Resolved::Explicit(Some(v)) => {
                mediapm_utils::Value::Raw::Stated(v)
            }
            mediapm_utils::Value::Resolved::Default(_)
            | mediapm_utils::Value::Resolved::Explicit(None) => mediapm_utils::Value::Raw::Missing,
        },
        inputs: match spec.inputs {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(inputs) => mediapm_utils::Value::Raw::Stated(
                inputs
                    .into_iter()
                    .map(|(name, input)| {
                        (
                            name,
                            ToolInputSpecLatest {
                                kind: input
                                    .kind
                                    .map(|k| match k {
                                        ToolInputKind::String => ToolInputKindLatest::String,
                                        ToolInputKind::Content => ToolInputKindLatest::Content,
                                        ToolInputKind::Env => ToolInputKindLatest::Env,
                                        ToolInputKind::StringList => {
                                            ToolInputKindLatest::StringList
                                        }
                                    })
                                    .into_raw(),
                                required: input.required.into_raw(),
                            },
                        )
                    })
                    .collect(),
            ),
        },
        default_inputs: match spec.default_inputs {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(default_inputs) => {
                mediapm_utils::Value::Raw::Stated(
                    default_inputs
                        .into_iter()
                        .map(|(k, v)| (k, InputBindingLatest::from(v)))
                        .collect(),
                )
            }
        },
        outputs: match spec.outputs {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(outputs) => mediapm_utils::Value::Raw::Stated(
                outputs
                    .into_iter()
                    .map(|(name, o)| (name, output_capture_spec_to_latest(o)))
                    .collect(),
            ),
        },
        runtime: match spec.runtime {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(runtime) => {
                let latest = tool_runtime_to_latest(runtime, document_default);
                let empty = latest.content_map.is_missing()
                    && latest.pure.is_missing()
                    && latest.inherited_env_vars.is_missing()
                    && latest.max_concurrent_calls.is_missing()
                    && latest.max_retries.is_missing()
                    && latest.payload_staging.is_missing();
                if empty {
                    mediapm_utils::Value::Raw::Missing
                } else {
                    mediapm_utils::Value::Raw::Stated(latest)
                }
            }
        },
    }
}

fn tool_runtime_from_latest(rt: ToolRuntimeLatest) -> ToolRuntime {
    ToolRuntime {
        content_map: rt.content_map.resolve(BTreeMap::new),
        pure: rt.pure.map_stated(Some).resolve(|| None),
        inherited_env_vars: rt.inherited_env_vars.resolve(Vec::new),
        max_concurrent_calls: rt.max_concurrent_calls.resolve(|| None),
        max_retries: rt
            .max_retries
            .resolve_with(
                |value| {
                    Ok::<usize, std::convert::Infallible>(value.unwrap_or(DEFAULT_TOOL_MAX_RETRIES))
                },
                || DEFAULT_TOOL_MAX_RETRIES,
            )
            .unwrap_or_else(|never: std::convert::Infallible| match never {}),
        payload_staging: rt
            .payload_staging
            .map_stated(ConfigPayloadStaging::from)
            .resolve(|| ConfigPayloadStaging::Inherit),
    }
}

/// Writes a tool's runtime, preserving origin for user-document encoding.
/// Generated explicit encoding is handled separately.
fn tool_runtime_to_latest(rt: ToolRuntime, document_default: PayloadStaging) -> ToolRuntimeLatest {
    let resolved_staging = rt.payload_staging.value().resolve(document_default);
    ToolRuntimeLatest {
        content_map: match rt.content_map {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(v) => mediapm_utils::Value::Raw::Stated(v),
        },
        pure: match rt.pure {
            mediapm_utils::Value::Resolved::Default(_)
            | mediapm_utils::Value::Resolved::Explicit(None) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(Some(v)) => {
                mediapm_utils::Value::Raw::Stated(v)
            }
        },
        inherited_env_vars: match rt.inherited_env_vars {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(v) => mediapm_utils::Value::Raw::Stated(v),
        },
        max_concurrent_calls: mediapm_utils::Value::Raw::from(rt.max_concurrent_calls),
        max_retries: match rt.max_retries {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(v) => {
                mediapm_utils::Value::Raw::Stated(Some(v))
            }
        },
        // Keep the documented merge-safe omission: omit when the resolved
        // strategy equals the document default so a generated document does not
        // conflict with a user document that states another default.
        payload_staging: if resolved_staging == document_default {
            mediapm_utils::Value::Raw::Missing
        } else {
            mediapm_utils::Value::Raw::Stated(ConfigPayloadStagingLatest::from(resolved_staging))
        },
    }
}

fn workflow_spec_from_latest(spec: WorkflowSpecLatest) -> Result<WorkflowSpec, ConductorError> {
    let steps = spec.steps.try_map_stated(|steps| {
        steps.into_iter().map(step_spec_from_latest).collect::<Result<Vec<_>, _>>()
    })?;
    Ok(WorkflowSpec {
        name: spec.name,
        display_name: spec.display_name.map_stated(Some).resolve(|| None),
        description: spec.description.map_stated(Some).resolve(|| None),
        steps: steps.resolve(Vec::new),
    })
}

fn workflow_spec_to_latest(spec: WorkflowSpec) -> WorkflowSpecLatest {
    WorkflowSpecLatest {
        name: spec.name,
        display_name: match spec.display_name {
            mediapm_utils::Value::Resolved::Default(_)
            | mediapm_utils::Value::Resolved::Explicit(None) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(Some(v)) => {
                mediapm_utils::Value::Raw::Stated(v)
            }
        },
        description: match spec.description {
            mediapm_utils::Value::Resolved::Default(_)
            | mediapm_utils::Value::Resolved::Explicit(None) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(Some(v)) => {
                mediapm_utils::Value::Raw::Stated(v)
            }
        },
        steps: match spec.steps {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(steps) => mediapm_utils::Value::Raw::Stated(
                steps.into_iter().map(step_spec_to_latest).collect(),
            ),
        },
    }
}

fn step_spec_from_latest(step: WorkflowStepSpecLatest) -> Result<WorkflowStepSpec, ConductorError> {
    let outputs = step.outputs.try_map_stated(|outputs| {
        outputs
            .into_iter()
            .map(|(name, o)| Ok::<_, ConductorError>((name, output_capture_spec_from_latest(o)?)))
            .collect::<Result<BTreeMap<_, _>, _>>()
    })?;
    Ok(WorkflowStepSpec {
        id: step.id,
        tool: step.tool,
        inputs: step
            .inputs
            .map_stated(|inputs| inputs.into_iter().map(|(k, v)| (k, v.into())).collect())
            .resolve(BTreeMap::new),
        outputs: outputs.resolve(BTreeMap::new),
        runtime: step
            .runtime
            .map_stated(step_runtime_from_latest)
            .map_stated(Some)
            .resolve(|| None),
        depends_on: step.depends_on.resolve(Vec::new),
    })
}

fn step_spec_to_latest(step: WorkflowStepSpec) -> WorkflowStepSpecLatest {
    WorkflowStepSpecLatest {
        id: step.id,
        tool: step.tool,
        inputs: match step.inputs {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(inputs) => mediapm_utils::Value::Raw::Stated(
                inputs.into_iter().map(|(k, v)| (k, v.into())).collect(),
            ),
        },
        outputs: match step.outputs {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(outputs) => mediapm_utils::Value::Raw::Stated(
                outputs
                    .into_iter()
                    .map(|(name, o)| (name, output_capture_spec_to_latest(o)))
                    .collect(),
            ),
        },
        runtime: match step.runtime {
            mediapm_utils::Value::Resolved::Default(_)
            | mediapm_utils::Value::Resolved::Explicit(None) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(Some(runtime)) => {
                mediapm_utils::Value::Raw::Stated(step_runtime_to_latest(runtime))
            }
        },
        depends_on: match step.depends_on {
            mediapm_utils::Value::Resolved::Default(_) => mediapm_utils::Value::Raw::Missing,
            mediapm_utils::Value::Resolved::Explicit(v) => mediapm_utils::Value::Raw::Stated(v),
        },
    }
}

fn step_runtime_from_latest(runtime: StepRuntimeLatest) -> crate::config::StepRuntime {
    crate::config::StepRuntime { max_retries: runtime.max_retries.resolve(|| None) }
}

fn step_runtime_to_latest(runtime: crate::config::StepRuntime) -> StepRuntimeLatest {
    StepRuntimeLatest { max_retries: mediapm_utils::Value::Raw::from(runtime.max_retries) }
}

#[cfg(test)]
mod tests {
    //! Tests for latest envelope ↔ runtime config conversion and
    //! serialization round-trip through the Nickel encoding pipeline.
    use super::*;

    /// Verifies that `NickelEnvelopeLatest` round-trips through
    /// `NickelDocument` without data loss.
    #[test]
    fn envelope_round_trip() {
        let envelope = NickelEnvelopeLatest {
            version: NICKEL_VERSION_LATEST,
            tools: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "echo@v1".to_string(),
                ToolSpecLatest {
                    version: mediapm_utils::Value::Raw::Missing,
                    kind: ToolKindLatest::Builtin { builtin_id: "echo@v1".to_string() },
                    name: "echo".to_string(),
                    inputs: mediapm_utils::Value::Raw::Missing,
                    default_inputs: mediapm_utils::Value::Raw::Missing,
                    outputs: mediapm_utils::Value::Raw::Missing,
                    runtime: mediapm_utils::Value::Raw::Missing,
                },
            )])),
            workflows: mediapm_utils::Value::Raw::Stated(vec![]),
            runtime: mediapm_utils::Value::Raw::Stated(ConductorRuntimeConfigLatest::default()),
            external_data: mediapm_utils::Value::Raw::Missing,
        };

        let doc = NickelDocument::try_from(envelope.clone()).expect("envelope converts");
        let back: NickelEnvelopeLatest = doc.into();

        assert_eq!(envelope.version, back.version);
        assert_eq!(envelope.tools.as_stated().map(BTreeMap::len), Some(1));
        let back_tools = back.tools.as_stated().expect("tools stated");
        assert!(back_tools.contains_key("echo@v1"));
        assert_eq!(back_tools["echo@v1"].name, "echo".to_string());

        // S-D4: the tightened serde schema must be lossless — serialize the
        // bridge envelope and re-decode it through the strict structs.
        let json = serde_json::to_value(&back).expect("envelope serializes");
        let redecoded: NickelEnvelopeLatest =
            serde_json::from_value(json).expect("strict envelope must re-decode");
        assert_eq!(redecoded, back, "strict serde round-trip must be lossless");
    }

    /// The conductor wire surface accepts the strategy object and preserves
    /// each enabled strategy with its parameter through the boundary into the
    /// resolved runtime config and back to wire form.
    #[test]
    fn verify_on_read_object_round_trips_at_boundary() {
        let latest: ConductorRuntimeConfigLatest = serde_json::from_value(serde_json::json!({
            "cas": {
                "verify_on_read": {
                    "always": true,
                    "modified": true,
                    "sample": { "denominator": 7 },
                    "stale": { "timeout_seconds": 42 },
                },
            },
        }))
        .expect("the strategy object must decode at the boundary");

        let resolved: crate::config::ConductorRuntimeConfig =
            latest.clone().try_into().expect("runtime resolves");
        assert_eq!(
            resolved.to_verify_strategies(),
            vec![
                mediapm_cas::VerifyTriggerStrategy::Always,
                mediapm_cas::VerifyTriggerStrategy::Modified,
                mediapm_cas::VerifyTriggerStrategy::Sample { denominator: 7 },
                mediapm_cas::VerifyTriggerStrategy::Stale {
                    timeout: std::time::Duration::from_secs(42),
                },
            ]
        );

        let back = serde_json::to_value(&latest).expect("wire config serializes");
        assert_eq!(
            back["cas"]["verify_on_read"],
            serde_json::json!({
                "always": true,
                "modified": {},
                "sample": { "denominator": 7 },
                "stale": { "timeout_seconds": 42 },
            })
        );
    }

    /// A conductor document that names no verify policy resolves to the
    /// documented defaults: modified, a one-in-1024 sample, and a 30-day
    /// stale check, with `always` off.
    #[test]
    fn verify_on_read_absent_resolves_to_the_defaults() {
        let latest: ConductorRuntimeConfigLatest =
            serde_json::from_value(serde_json::json!({})).expect("empty runtime decodes");
        let resolved: crate::config::ConductorRuntimeConfig =
            latest.try_into().expect("runtime resolves");
        assert_eq!(
            *resolved.cas.verify_on_read.value(),
            crate::config::VerifyOnReadConfig::default()
        );
        assert_eq!(
            resolved.to_verify_strategies(),
            vec![
                mediapm_cas::VerifyTriggerStrategy::Modified,
                mediapm_cas::VerifyTriggerStrategy::Sample { denominator: 1024 },
                mediapm_cas::VerifyTriggerStrategy::Stale {
                    timeout: std::time::Duration::from_hours(720),
                },
            ]
        );
    }

    /// `false` and `true` are the two shorthands: every strategy off, and the
    /// defaults.
    #[test]
    fn verify_on_read_shorthands_resolve() {
        let disabled: ConductorRuntimeConfigLatest = serde_json::from_value(serde_json::json!({
            "cas": { "verify_on_read": false },
        }))
        .expect("false decodes");
        let resolved: crate::config::ConductorRuntimeConfig =
            disabled.try_into().expect("runtime resolves");
        assert!(resolved.to_verify_strategies().is_empty(), "false disables every strategy");

        let defaults: ConductorRuntimeConfigLatest = serde_json::from_value(serde_json::json!({
            "cas": { "verify_on_read": true },
        }))
        .expect("true decodes");
        let resolved: crate::config::ConductorRuntimeConfig =
            defaults.try_into().expect("runtime resolves");
        assert_eq!(
            *resolved.cas.verify_on_read.value(),
            crate::config::VerifyOnReadConfig::default()
        );
    }

    /// A misspelled strategy name fails at the boundary instead of silently
    /// turning verification off.
    #[test]
    fn verify_on_read_rejects_unknown_strategy_name() {
        let error = serde_json::from_value::<ConductorRuntimeConfigLatest>(serde_json::json!({
            "cas": { "verify_on_read": { "sometime": true } },
        }))
        .expect_err("unknown verify strategy must be rejected");
        assert!(format!("{error}").contains("sometime"), "unexpected error: {error}");
    }

    /// The object forms of `sample`/`stale` must state a positive parameter.
    #[test]
    fn verify_on_read_rejects_missing_or_bad_parameters() {
        for value in [
            serde_json::json!({ "cas": { "verify_on_read": { "sample": {} } } }),
            serde_json::json!({ "cas": { "verify_on_read": { "stale": {} } } }),
            serde_json::json!({ "cas": { "verify_on_read": { "sample": { "denominator": 0 } } } }),
            serde_json::json!({ "cas": { "verify_on_read": { "stale": { "timeout_seconds": 0 } } } }),
        ] {
            serde_json::from_value::<ConductorRuntimeConfigLatest>(value)
                .expect_err("a missing or non-positive parameter must be rejected");
        }
    }

    /// Verifies the shared generated-file banner: every encoded document
    /// starts with the identical banner, and `encode → decode → encode` is
    /// byte-stable (the `#`-comment banner is ignored by the Nickel
    /// evaluator, so re-encoding reproduces the exact same bytes).
    #[test]
    fn encode_document_banner_round_trip_byte_stable() {
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig::default(),
            ),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        };

        let first = super::super::encode_document(doc.clone()).expect("encode");
        assert!(
            first.starts_with(mediapm_utils::generated::GENERATED_FILE_BANNER.as_bytes()),
            "encoded document must start with the shared generated-file banner",
        );

        let decoded = super::super::decode_document(&first).expect("decode");
        let second = super::super::encode_document(decoded).expect("re-encode");
        assert_eq!(first, second, "encode → decode → encode must be byte-stable");
    }

    #[test]
    fn save_mode_latest_deserializes_from_json_string_full() {
        let mode: SaveModeLatest =
            serde_json::from_value(serde_json::json!("full")).expect("deserialize full string");
        assert_eq!(mode, SaveModeLatest::Full);
    }

    /// The latest save mode writes the Nickel shapes: a boolean for
    /// `true`/`false` and the string `"full"`.
    #[test]
    fn save_mode_latest_uses_the_boolean_and_full_shapes() {
        for (mode, wire) in [
            (SaveModeLatest::False, serde_json::json!(false)),
            (SaveModeLatest::True, serde_json::json!(true)),
            (SaveModeLatest::Full, serde_json::json!("full")),
        ] {
            assert_eq!(serde_json::to_value(mode).expect("serialize"), wire);
            assert_eq!(serde_json::from_value::<SaveModeLatest>(wire).expect("deserialize"), mode);
        }
    }

    /// The legacy string spellings and every other JSON shape are refused, so a
    /// pre-migration value can never decode as if it had been migrated.
    #[test]
    fn save_mode_latest_rejects_legacy_strings_and_other_shapes() {
        for legacy in ["false", "true", "auto"] {
            let error = serde_json::from_value::<SaveModeLatest>(serde_json::json!(legacy))
                .expect_err("a legacy save word must be rejected");
            assert!(error.to_string().contains(legacy), "unexpected error: {error}");
        }
        serde_json::from_value::<SaveModeLatest>(serde_json::json!(1))
            .expect_err("a number is not a save mode");
        serde_json::from_value::<SaveModeLatest>(serde_json::json!(null))
            .expect_err("null is not a save mode");
    }

    /// External-data `save` uses the shared save-mode wire contract: it accepts
    /// exactly `true`, `false`, and `"full"` and rejects malformed values.
    #[test]
    fn external_data_save_policy_round_trips_bool_and_full() {
        for (policy, wire, state) in [
            (
                SaveModeLatest::False,
                serde_json::json!(false),
                crate::state::OutputSaveMode::Unsaved,
            ),
            (SaveModeLatest::True, serde_json::json!(true), crate::state::OutputSaveMode::Saved),
            (SaveModeLatest::Full, serde_json::json!("full"), crate::state::OutputSaveMode::Full),
        ] {
            assert_eq!(serde_json::to_value(policy).expect("serialize"), wire);
            let decoded =
                serde_json::from_value::<SaveModeLatest>(wire.clone()).expect("deserialize");
            assert_eq!(decoded, policy);
            assert_eq!(crate::state::OutputSaveMode::from(decoded), state);
            assert_eq!(SaveModeLatest::from(state), policy);
        }
        for rejected in [
            serde_json::json!("false"),
            serde_json::json!("true"),
            serde_json::json!("auto"),
            serde_json::json!(1),
            serde_json::json!(null),
        ] {
            serde_json::from_value::<SaveModeLatest>(rejected)
                .expect_err("only a boolean or full is an output policy");
        }
    }

    /// A missing `external_data` `save` defaults to `Saved` through document decode.
    #[test]
    fn external_data_save_defaults_to_saved_on_decode() {
        let hash = mediapm_cas::Hash::from_content(b"external-default");
        let text = format!(
            r#"{{
  version = 14,
  external_data = {{
    "{hash}" = {{}},
  }},
}}"#
        );
        let decoded = super::super::decode_document(text.as_bytes()).expect("decode");
        assert_eq!(
            decoded.external_data.value()[&hash].save_mode,
            mediapm_utils::value::Resolved::Default(crate::state::OutputSaveMode::Saved)
        );
    }

    /// Every save mode survives `encode_document` → `decode_document` through
    /// the Nickel rendering and the current contract.
    #[test]
    fn every_save_mode_survives_a_nickel_encode_decode_round_trip() {
        for save in [SaveMode::False, SaveMode::True, SaveMode::Full] {
            let doc = NickelDocument {
                tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                    "t".to_string(),
                    ToolSpec {
                        kind: ToolKindSpec::Executable {
                            command: vec!["true".to_string()],
                            env_vars: BTreeMap::new(),
                            success_codes: vec![0],
                        },
                        name: "t".to_string(),
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "o".to_string(),
                            OutputCaptureSpec {
                                name: "o".to_string(),
                                capture: CaptureKind::Stdout,
                                save: mediapm_utils::value::Resolved::Explicit(save),
                                allow_empty: mediapm_utils::value::Resolved::Explicit(false),
                            },
                        )])),
                        ..ToolSpec::default()
                    },
                )])),
                workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(
                    crate::config::ConductorRuntimeConfig::default(),
                ),
                external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            };

            let bytes = super::super::encode_document(doc).expect("encode");
            let text = String::from_utf8(bytes.clone()).expect("encoded document is UTF-8");
            match save {
                SaveMode::False => {
                    assert!(text.contains("save = false"), "a boolean stays unquoted: {text}");
                    assert!(!text.contains("save = \"false\""), "no legacy word: {text}");
                }
                SaveMode::True => {
                    // Narrow to the capture spec's own record: a `save` anywhere
                    // else in the document would make a whole-text check pass or
                    // fail for an unrelated reason.
                    let spec_start =
                        text.find("o = {").expect("the encoded output spec is present");
                    let spec_end =
                        spec_start + text[spec_start..].find('}').expect("the output spec closes");
                    let spec = &text[spec_start..=spec_end];
                    assert!(
                        spec.contains("capture = \"stdout\""),
                        "the slice is the output capture spec: {spec}"
                    );
                    assert!(
                        spec.contains("save = true"),
                        "explicit save is preserved even when equal to default: {spec}"
                    );
                }
                SaveMode::Full => {
                    assert!(text.contains("save = \"full\""), "full stays a string: {text}");
                }
            }
            let decoded = super::super::decode_document(&bytes).expect("decode");
            assert_eq!(*decoded.tools.value()["t"].outputs.value()["o"].save.value(), save);
        }
    }

    /// An external-data entry's `save = "full"` reaches the encoded document as
    /// that string and decodes back to the same policy.
    #[test]
    fn external_data_full_save_round_trips_through_nickel() {
        let hash = mediapm_cas::Hash::from_content(b"external");
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig::default(),
            ),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                hash,
                super::super::super::ExternalDataEntry {
                    description: mediapm_utils::value::Resolved::Explicit(Some("blob".to_string())),
                    save_mode: mediapm_utils::value::Resolved::Explicit(
                        crate::state::OutputSaveMode::Full,
                    ),
                },
            )])),
        };

        let bytes = super::super::encode_document(doc).expect("encode");
        let text = String::from_utf8(bytes.clone()).expect("encoded document is UTF-8");
        assert!(text.contains("save = \"full\""), "full is written as a string: {text}");
        let decoded = super::super::decode_document(&bytes).expect("decode");
        assert_eq!(
            decoded.external_data.value()[&hash].save_mode,
            mediapm_utils::value::Resolved::Explicit(crate::state::OutputSaveMode::Full)
        );
    }

    #[test]
    fn workflow_output_save_full_nickel_roundtrips() {
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            workflows: mediapm_utils::value::Resolved::Explicit(vec![WorkflowSpec {
                name: "test.workflow".to_string(),
                description: mediapm_utils::value::Resolved::Explicit(None),
                display_name: mediapm_utils::value::Resolved::Explicit(None),
                steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                    id: "step-0".to_string(),
                    tool: "import".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                        "content".to_string(),
                        OutputCaptureSpec {
                            name: "content".to_string(),
                            capture: CaptureKind::parse_token("file:metadata/output.ffmeta")
                                .expect("valid capture"),
                            save: mediapm_utils::value::Resolved::Explicit(SaveMode::Full),
                            allow_empty: mediapm_utils::value::Resolved::Explicit(false),
                        },
                    )])),
                    runtime: mediapm_utils::value::Resolved::Explicit(None),
                    depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                }]),
            }]),
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig::default(),
            ),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        };

        let bytes = super::super::encode_document(doc).expect("encode");
        super::super::decode_document(&bytes).expect("decode nickel roundtrip");
    }

    /// Verifies that a document containing both Builtin and Executable tools
    /// survives a full `encode_document` → `decode_document` round-trip
    /// through the Nickel rendering and evaluation pipeline.
    #[test]
    fn tool_spec_encode_decode_round_trip() {
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
                (
                    "echo@v1".to_string(),
                    ToolSpec {
                        kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
                        name: "echo".to_string(),
                        ..ToolSpec::default()
                    },
                ),
                (
                    "ffmpeg".to_string(),
                    ToolSpec {
                        version: mediapm_utils::value::Resolved::Explicit(None),
                        kind: ToolKindSpec::Executable {
                            command: vec!["ffmpeg".to_string()],
                            env_vars: BTreeMap::from([(
                                "PATH".to_string(),
                                "/usr/bin".to_string(),
                            )]),
                            success_codes: vec![0, 1],
                        },
                        name: "ffmpeg".to_string(),
                        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "input_file".to_string(),
                            ToolInputSpec {
                                kind: mediapm_utils::Value::Resolved::Explicit(
                                    ToolInputKind::Content,
                                ),
                                required: mediapm_utils::Value::Resolved::Explicit(true),
                            },
                        )])),
                        default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "output".to_string(),
                            OutputCaptureSpec {
                                name: "output".to_string(),
                                capture: CaptureKind::Stdout,
                                save: mediapm_utils::value::Resolved::Explicit(SaveMode::False),
                                allow_empty: mediapm_utils::value::Resolved::Explicit(false),
                            },
                        )])),
                        runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                            pure: mediapm_utils::value::Resolved::Explicit(Some(false)),
                            inherited_env_vars: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                            max_concurrent_calls: mediapm_utils::Value::Resolved::Explicit(Some(2)),
                            max_retries: mediapm_utils::Value::Resolved::Explicit(1),
                            ..ToolRuntime::default()
                        }),
                    },
                ),
            ])),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig::default(),
            ),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        };

        let encoded = super::super::encode_document(doc.clone()).expect("encode");
        let decoded = super::super::decode_document(&encoded).expect("decode");

        assert_eq!(doc.tools.value().len(), decoded.tools.value().len(), "tool count mismatch");

        // Verify Builtin tool round-trip.
        let echo_orig = doc.tools.value().get("echo@v1").expect("echo in original");
        let echo_decoded = decoded.tools.value().get("echo@v1").expect("echo in decoded");
        assert_eq!(echo_orig.kind, echo_decoded.kind, "echo kind mismatch");
        assert_eq!(echo_orig.name, echo_decoded.name, "echo name mismatch");

        // Verify Executable tool round-trip.
        let ffmpeg_orig = doc.tools.value().get("ffmpeg").expect("ffmpeg in original");
        let ffmpeg_decoded = decoded.tools.value().get("ffmpeg").expect("ffmpeg in decoded");
        assert_eq!(ffmpeg_orig.kind, ffmpeg_decoded.kind, "ffmpeg kind mismatch");
        assert_eq!(ffmpeg_orig.name, ffmpeg_decoded.name, "ffmpeg name mismatch");
    }

    // ---------------------------------------------------------------------
    // Rust serde strictness (S-D2)
    // ---------------------------------------------------------------------

    /// S-D2: `NickelEnvelopeLatest` rejects unknown fields via serde.
    #[test]
    fn strict_serde_envelope_rejects_unknown_field() {
        let err = serde_json::from_value::<NickelEnvelopeLatest>(serde_json::json!({
            "version": 2,
            "bogus_field": 1,
        }))
        .expect_err("unknown envelope field must be rejected");
        let msg = format!("{err}");
        assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");
    }

    /// S-D2: `ExternalDataEntryLatest` rejects unknown fields via serde.
    #[test]
    fn strict_serde_external_data_entry_rejects_unknown_field() {
        let err = serde_json::from_value::<ExternalDataEntryLatest>(serde_json::json!({
            "description": "x",
            "save": true,
            "bogus_field": 1,
        }))
        .expect_err("unknown external data entry field must be rejected");
        let msg = format!("{err}");
        assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");
    }

    /// S-D2: `ToolSpecLatest` rejects unknown fields. `deny_unknown_fields`
    /// cannot be applied to a custom `Deserialize` impl, so this behavior
    /// must be enforced manually inside the flattening deserializer.
    #[test]
    fn strict_serde_tool_spec_latest_rejects_unknown_field() {
        let err = serde_json::from_value::<ToolSpecLatest>(serde_json::json!({
            "kind": "builtin",
            "builtin_id": "echo@v1",
            "name": "echo",
            "bogus_field": 1,
        }))
        .expect_err("unknown ToolSpecLatest field must be rejected");
        let msg = format!("{err}");
        assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");
    }

    /// S-D2: the remaining latest-version spec structs reject unknown fields
    /// via serde.
    #[test]
    fn strict_serde_latest_specs_reject_unknown_fields() {
        let err = serde_json::from_value::<WorkflowSpecLatest>(serde_json::json!({
            "name": "wf",
            "bogus_field": 1,
        }))
        .expect_err("unknown WorkflowSpecLatest field must be rejected");
        assert!(format!("{err}").contains("bogus_field"));

        let err = serde_json::from_value::<WorkflowStepSpecLatest>(serde_json::json!({
            "id": "s1",
            "tool": "echo",
            "bogus_field": 1,
        }))
        .expect_err("unknown WorkflowStepSpecLatest field must be rejected");
        assert!(format!("{err}").contains("bogus_field"));

        let err = serde_json::from_value::<ToolRuntimeLatest>(serde_json::json!({
            "impure": true,
        }))
        .expect_err("legacy impure field must be rejected in latest ToolRuntimeLatest");
        assert!(format!("{err}").contains("impure"));

        let err = serde_json::from_value::<OutputCaptureSpecLatest>(serde_json::json!({
            "name": "out",
            "capture": "stdout",
            "bogus_field": 1,
        }))
        .expect_err("unknown OutputCaptureSpecLatest field must be rejected");
        assert!(format!("{err}").contains("bogus_field"));

        let err = serde_json::from_value::<ToolInputSpecLatest>(serde_json::json!({
            "kind": "string",
            "bogus_field": 1,
        }))
        .expect_err("unknown ToolInputSpecLatest field must be rejected");
        assert!(format!("{err}").contains("bogus_field"));

        let err = serde_json::from_value::<ConductorRuntimeConfigLatest>(serde_json::json!({
            "bogus_field": 1,
        }))
        .expect_err("unknown ConductorRuntimeConfigLatest field must be rejected");
        assert!(format!("{err}").contains("bogus_field"));
    }

    /// The latest wire shape accepts a partial secret sub-record and resolves
    /// the unstated generated-format check to `true` through the boundary.
    #[test]
    fn instance_key_secret_config_latest_decodes_with_generated_format_default() {
        let latest: ConductorRuntimeConfigLatest = serde_json::from_value(serde_json::json!({
            "conductor": { "instance_key_secret": { "use_secret": false } }
        }))
        .expect("partial instance_key_secret decodes at the boundary");
        let secret = latest
            .conductor
            .instance_key_secret
            .as_stated()
            .expect("stated secret config survives decode");
        assert_eq!(secret.use_secret, mediapm_utils::Value::Raw::Stated(false));
        assert!(secret.require_generated_format.is_missing());

        let resolved: crate::config::ConductorRuntimeConfig =
            latest.try_into().expect("runtime resolves");
        assert!(!*resolved.conductor.instance_key_secret.use_secret.value());
        assert!(*resolved.conductor.instance_key_secret.require_generated_format.value());
    }

    /// The three retention states stay distinct on the wire and resolve to
    /// their three meanings: absent keeps the default, `null` never expires,
    /// and a number is that many seconds.
    #[test]
    fn step_output_retention_states_round_trip() {
        let encode = |policy: StepOutputPolicyLatest| {
            serde_json::to_value(policy).expect("policy serializes")
        };

        let unstated = StepOutputPolicyLatest {
            enabled: mediapm_utils::Value::Raw::Stated(true),
            retention_seconds: mediapm_utils::Value::Raw::Missing,
        };
        assert_eq!(encode(unstated.clone()), serde_json::json!({ "enabled": true }));
        assert_eq!(
            *unstated.clone().resolve().retention_seconds.value(),
            crate::defaults::default_step_output_retention_seconds(),
            "an unstated retention resolves to the default"
        );

        let never = StepOutputPolicyLatest {
            enabled: mediapm_utils::Value::Raw::Stated(true),
            retention_seconds: mediapm_utils::Value::Raw::Stated(None),
        };
        assert_eq!(
            encode(never.clone()),
            serde_json::json!({ "enabled": true, "retention_seconds": null })
        );
        assert_eq!(*never.clone().resolve().retention_seconds.value(), None, "null never expires");

        let seconds = StepOutputPolicyLatest {
            enabled: mediapm_utils::Value::Raw::Stated(false),
            retention_seconds: mediapm_utils::Value::Raw::Stated(Some(60)),
        };
        assert_eq!(
            encode(seconds.clone()),
            serde_json::json!({ "enabled": false, "retention_seconds": 60 })
        );
        assert_eq!(*seconds.resolve().retention_seconds.value(), Some(60));

        let decoded: StepOutputPolicyLatest =
            serde_json::from_value(encode(never)).expect("a null retention decodes back to never");
        assert!(matches!(decoded.retention_seconds, mediapm_utils::Value::Raw::Stated(None)));
    }

    /// Flat runtime keys are not part of the nested runtime boundary: each one
    /// is rejected by name instead of being silently dropped.
    #[test]
    fn runtime_boundary_rejects_the_old_flat_keys() {
        for value in [
            serde_json::json!({ "payload_staging": "copy" }),
            serde_json::json!({ "step_output": { "save": true } }),
            serde_json::json!({ "verify_on_read": ["modified"] }),
            serde_json::json!({ "verify_on_read_sample_denominator": 7 }),
            serde_json::json!({ "verify_on_read_stale_timeout_secs": 42 }),
        ] {
            serde_json::from_value::<ConductorRuntimeConfigLatest>(value).expect_err(
                "a flat runtime key must not be accepted at the nested runtime boundary",
            );
        }
    }

    /// Documents that a boundary `ConductorRuntimeConfigLatest` with no
    /// stated groups resolves to the documented defaults through the `From`
    /// impl (no `Option` leaks into the resolved type).
    #[test]
    fn conductor_runtime_config_from_latest_absent_resolves_defaults() {
        let latest = ConductorRuntimeConfigLatest::default();
        let cfg: crate::config::ConductorRuntimeConfig =
            latest.try_into().expect("runtime resolves");
        assert_eq!(
            *cfg.conductor.provisioned_tools.payload_staging_strategy.value(),
            PayloadStaging::InPlace,
            "a document naming no default stages in place",
        );
        assert!(
            cfg.paths.conductor_step_outputs_dir.value().as_os_str().is_empty(),
            "an omitted step-output path stays the empty placeholder until resolved",
        );
        assert_eq!(
            *cfg.conductor.instance_ttl_seconds.value(),
            crate::defaults::DEFAULT_INSTANCE_TTL_SECONDS,
            "an absent lifecycle group keeps the documented defaults",
        );
        let platform = cfg.conductor.environment.platform_inherited_env_vars.value();
        assert_eq!(
            platform.windows.value().len(),
            46,
            "absent platform_inherited_env_vars resolves to the Windows defaults"
        );
        assert_eq!(
            platform.linux.value().len(),
            51,
            "absent platform_inherited_env_vars resolves to the Linux defaults"
        );
        assert_eq!(
            platform.macos.value().len(),
            40,
            "absent platform_inherited_env_vars resolves to the macOS defaults"
        );
    }

    /// A stated `platform_inherited_env_vars` object preserves per-platform
    /// omission: only the named platform is explicit, others remain defaulted.
    #[test]
    fn platform_inherited_env_vars_preserves_per_platform_omission() {
        let latest: ConductorRuntimeConfigLatest = serde_json::from_value(serde_json::json!({
            "conductor": {
                "environment": {
                    "platform_inherited_env_vars": {
                        "macos": ["PATH"]
                    }
                }
            }
        }))
        .expect("partial platform env map decodes");

        let platform = latest
            .conductor
            .environment
            .platform_inherited_env_vars
            .as_stated()
            .expect("stated platform env map");
        assert!(platform.windows.is_missing());
        assert!(platform.linux.is_missing());
        assert_eq!(platform.macos.as_stated(), Some(&vec!["PATH".to_string()]));

        let resolved: crate::config::ConductorRuntimeConfig =
            latest.try_into().expect("runtime resolves");
        let resolved_platform = resolved.conductor.environment.platform_inherited_env_vars.value();
        assert!(resolved_platform.windows.is_default());
        assert!(resolved_platform.linux.is_default());
        assert_eq!(resolved_platform.macos.value(), &vec!["PATH".to_string()]);
        assert!(resolved_platform.macos.is_explicit());

        // Round-trip back to wire: omitted platforms stay omitted.
        let wire = ConductorRuntimeConfigLatest::from(resolved);
        let wire_platform = wire
            .conductor
            .environment
            .platform_inherited_env_vars
            .as_stated()
            .expect("stated platform env map survives");
        assert!(wire_platform.windows.is_missing());
        assert!(wire_platform.linux.is_missing());
        assert_eq!(wire_platform.macos.as_stated(), Some(&vec!["PATH".to_string()]));
    }

    /// Save/encode preserves stated-empty vs missing container presence.
    #[test]
    fn into_boundary_preserves_stated_empty_vs_missing_containers() {
        let mut doc = NickelDocument::default();
        let env = crate::config::versions::into_boundary(doc.clone());
        assert!(env.tools.is_missing());
        assert!(env.workflows.is_missing());
        assert!(env.external_data.is_missing());
        assert!(env.runtime.is_missing());

        doc.tools = mediapm_utils::value::Resolved::Explicit(BTreeMap::new());
        doc.workflows = mediapm_utils::value::Resolved::Explicit(Vec::new());
        doc.external_data = mediapm_utils::value::Resolved::Explicit(BTreeMap::new());
        doc.runtime = mediapm_utils::value::Resolved::Explicit(
            crate::config::ConductorRuntimeConfig::default(),
        );
        let env = crate::config::versions::into_boundary(doc);
        assert_eq!(env.tools.as_stated().map(BTreeMap::is_empty), Some(true));
        assert_eq!(env.workflows.as_stated().map(Vec::is_empty), Some(true));
        assert_eq!(env.external_data.as_stated().map(BTreeMap::is_empty), Some(true));
        assert!(env.runtime.is_stated());
    }

    /// Verify-on-read round-trips presence: absent object, explicit true/false,
    /// partial object, and explicit-default-equals cases.
    #[test]
    fn verify_on_read_presence_round_trips() {
        use crate::config::{SampleVerifyConfig, VerifyOnReadConfig};

        // absent object
        let latest: ConductorRuntimeConfigLatest =
            serde_json::from_value(serde_json::json!({ "cas": {} })).expect("decode");
        assert!(latest.cas.verify_on_read.is_missing());

        // explicit true (shorthand parses; encoding is the expanded explicit form)
        let v: VerifyOnReadConfig = serde_json::from_value(serde_json::json!(true)).expect("true");
        assert!(v.always.is_explicit());
        assert!(v.modified.is_explicit());
        assert!(v.sample.is_explicit());
        assert!(v.stale.is_explicit());
        assert_eq!(v, VerifyOnReadConfig::default());
        let encoded = serde_json::to_value(v).unwrap();
        let round_trip: VerifyOnReadConfig =
            serde_json::from_value(encoded.clone()).expect("round trip");
        assert_eq!(round_trip, v);
        for key in ["always", "modified", "sample", "stale"] {
            assert!(encoded.get(key).is_some(), "explicit true must emit {key}: {encoded}");
        }

        // explicit false (shorthand parses; encoding is the expanded explicit form)
        let v: VerifyOnReadConfig =
            serde_json::from_value(serde_json::json!(false)).expect("false");
        assert!(v.always.is_explicit());
        assert!(!*v.always.value());
        assert!(!*v.modified.value());
        assert!(v.sample.value().is_none());
        assert!(v.stale.value().is_none());
        let encoded = serde_json::to_value(v).unwrap();
        let round_trip: VerifyOnReadConfig =
            serde_json::from_value(encoded.clone()).expect("round trip");
        assert_eq!(round_trip, v);
        assert_eq!(encoded.get("always"), Some(&serde_json::json!(false)));
        assert_eq!(encoded.get("modified"), Some(&serde_json::json!(false)));
        assert_eq!(encoded.get("sample"), Some(&serde_json::json!(false)));
        assert_eq!(encoded.get("stale"), Some(&serde_json::json!(false)));

        // partial object: only always stated
        let v: VerifyOnReadConfig =
            serde_json::from_value(serde_json::json!({ "always": true })).expect("partial");
        assert!(v.always.is_explicit());
        assert!(*v.always.value());
        assert!(v.modified.is_default());
        assert!(v.sample.is_default());
        assert!(v.stale.is_default());
        assert_eq!(serde_json::to_value(v).unwrap(), serde_json::json!({ "always": true }));

        // explicit-default-equals: modified stated as default ({})
        let v: VerifyOnReadConfig = serde_json::from_value(serde_json::json!({ "modified": {} }))
            .expect("explicit default");
        assert!(v.modified.is_explicit());
        assert!(*v.modified.value());
        assert!(v.always.is_default());
        assert!(v.sample.is_default());
        assert!(v.stale.is_default());
        assert_eq!(serde_json::to_value(v).unwrap(), serde_json::json!({ "modified": {} }));

        // explicit-default-equals: sample stated with default denominator
        let v: VerifyOnReadConfig =
            serde_json::from_value(serde_json::json!({ "sample": { "denominator": 1024 } }))
                .expect("explicit default sample");
        assert!(v.sample.is_explicit());
        assert_eq!(*v.sample.value(), Some(SampleVerifyConfig { denominator: 1024 }));
        assert!(v.always.is_default());
        assert_eq!(
            serde_json::to_value(v).unwrap(),
            serde_json::json!({ "sample": { "denominator": 1024 } })
        );
    }

    /// An explicit step-output path survives the boundary round trip, while
    /// an omitted path stays omitted.
    #[test]
    fn step_outputs_path_round_trips_at_boundary() {
        let stated: ConductorRuntimeConfigLatest = serde_json::from_value(serde_json::json!({
            "paths": { "conductor_step_outputs_dir": "custom/outputs" },
        }))
        .expect("an explicit step-output path decodes");
        let resolved: crate::config::ConductorRuntimeConfig =
            stated.try_into().expect("runtime resolves");
        assert_eq!(
            resolved.paths.conductor_step_outputs_dir.value(),
            &std::path::PathBuf::from("custom/outputs")
        );
        assert!(resolved.paths.conductor_step_outputs_dir.is_explicit());

        let back: ConductorRuntimeConfigLatest = resolved.into();
        assert_eq!(
            back.paths.conductor_step_outputs_dir.as_stated().map(String::as_str),
            Some("custom/outputs")
        );

        let omitted: ConductorRuntimeConfigLatest =
            crate::config::ConductorRuntimeConfig::default().into();
        assert!(
            omitted.paths.conductor_step_outputs_dir.is_missing(),
            "a defaulted path is not written"
        );
    }

    use proptest::prelude::*;

    proptest! {
        /// Documents that the `SaveMode` to `SaveModeLatest` conversion is lossless
        /// in both directions.
        #[test]
        fn save_mode_conversion_roundtrip(mode: SaveMode) {
            let latest: SaveModeLatest = match mode {
                SaveMode::True => SaveModeLatest::True,
                SaveMode::False => SaveModeLatest::False,
                SaveMode::Full => SaveModeLatest::Full,
            };
            let back = match latest {
                SaveModeLatest::True => SaveMode::True,
                SaveModeLatest::False => SaveMode::False,
                SaveModeLatest::Full => SaveMode::Full,
            };
            prop_assert_eq!(mode, back, "SaveMode roundtrip failed for mode={:?}", mode);

            let state = crate::state::OutputSaveMode::from(latest);
            let latest_back = SaveModeLatest::from(state);
            let state_back = crate::state::OutputSaveMode::from(latest_back);
            prop_assert_eq!(state, state_back, "state roundtrip failed for mode={:?}", mode);
        }
    }
}

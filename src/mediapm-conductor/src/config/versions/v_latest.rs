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
    RuntimeLifecycleConfig, RuntimePathsConfig, SaveMode, StepOutputPolicy, ToolInputKind,
    ToolInputSpec, ToolKindSpec, ToolRuntime, ToolSpec, VerifyOnReadConfig, WorkflowSpec,
    WorkflowStepSpec,
};
use crate::error::ConductorError;

/// Latest persisted Nickel schema marker supported by the Rust bridge.
pub(crate) const NICKEL_VERSION_LATEST: u32 = 13;

// ---------------------------------------------------------------------------
// Persisted envelope types — these match the `v4.ncl` Nickel contract exactly
// and are what `serde_json` deserializes after Nickel evaluation.
// ---------------------------------------------------------------------------

/// Latest persisted output policy: a boolean, or `"full"`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OutputPolicyLatest {
    /// Boolean save mode.
    Bool(bool),
    /// Full-data-preferred save mode.
    Full,
}

impl Serialize for OutputPolicyLatest {
    /// Writes a boolean or `"full"`; a unit variant inside an untagged enum
    /// would serialize as `null`, which the Nickel contract never accepts.
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Bool(flag) => serializer.serialize_bool(*flag),
            Self::Full => serializer.serialize_str("full"),
        }
    }
}

impl<'de> Deserialize<'de> for OutputPolicyLatest {
    /// Decodes a boolean or `"full"`; any other value is an error rather than
    /// a fallback, so a misspelt policy fails where it is written.
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use std::fmt;

        use serde::de::{self, Unexpected, Visitor};

        /// Visitor accepting the two wire shapes of one output policy.
        struct OutputPolicyVisitor;

        impl Visitor<'_> for OutputPolicyVisitor {
            type Value = OutputPolicyLatest;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a boolean or \"full\"")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OutputPolicyLatest::Bool(value))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value == "full" {
                    Ok(OutputPolicyLatest::Full)
                } else {
                    Err(de::Error::invalid_value(Unexpected::Str(value), &self))
                }
            }
        }

        deserializer.deserialize_any(OutputPolicyVisitor)
    }
}

/// Latest persisted save mode: a boolean, or `"full"`.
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
    /// Writes a boolean or `"full"`, matching the v11 Nickel contract.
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

/// Latest persisted output capture spec.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutputCaptureSpecLatest {
    /// Logical output name.
    pub(crate) name: String,
    /// Capture source selector token.
    pub(crate) capture: String,
    /// Whether to persist this output to CAS.
    #[serde(default = "default_save_output", skip_serializing_if = "is_save_mode_true_latest")]
    pub(crate) save: SaveModeLatest,
    /// Whether an empty capture result is acceptable.
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) allow_empty: bool,
}

const fn default_save_output() -> SaveModeLatest {
    SaveModeLatest::True
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if invokes the predicate with &T"
)]
const fn is_save_mode_true_latest(v: &SaveModeLatest) -> bool {
    matches!(*v, SaveModeLatest::True)
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if invokes the predicate with &T"
)]
const fn is_false(v: &bool) -> bool {
    !*v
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ToolInputSpecLatest {
    /// Declared value kind.
    #[serde(default)]
    pub(crate) kind: ToolInputKindLatest,
    /// Whether this input is required.
    #[serde(default)]
    pub(crate) required: bool,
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
/// This is the document-level default, and its names mirror the
/// `PayloadStagingV4` contract in `v4.ncl`: `in_place`, `hard_link`, `copy`. An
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
/// The names mirror the `ConfigPayloadStagingV4` contract in `v4.ncl`: the three
/// strategies `PayloadStagingV4` accepts, plus `inherit` for the document's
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) content_map: BTreeMap<String, String>,
    /// Impure flag. `None` means "use the kind default".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) impure: Option<bool>,
    /// Inherited env var names to resolve from host environment.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) inherited_env_vars: Vec<String>,
    /// Maximum concurrent calls allowed for this tool.
    ///
    /// `None` means unlimited, which is also the default. `0` is refused at
    /// load by the contract.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_concurrent_calls: Option<usize>,
    /// Maximum retry attempts after the first failed attempt.
    ///
    /// `None` means the document states no override, which resolves to the
    /// documented default of three retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_retries: Option<usize>,
    /// How this tool asks for its payload to be staged, when the document
    /// states it. `None` means `inherit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) payload_staging: Option<ConfigPayloadStagingLatest>,
}

/// Platform environment configuration for the conductor runtime (boundary).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimePlatformEnvConfigLatest {
    /// Platform-keyed inherited env var names (typed; keys closed to
    /// windows/linux/macos, S-D3).
    ///
    /// `None` means the document did not state `platform_inherited_env_vars`,
    /// so the resolved runtime falls back to the platform defaults. `Some`
    /// means the document stated it explicitly and the stated per-platform
    /// lists win (absent platform fields inside the stated value resolve to
    /// their platform defaults).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) platform_inherited_env_vars: Option<super::super::PlatformInheritedEnvVars>,
}

/// Latest persisted conductor-owned secret policy (no secret material).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InstanceKeySecretConfigLatest {
    /// Whether keyed derivation is enabled.
    #[serde(default = "default_instance_key_secret_use_latest")]
    pub(crate) use_secret: bool,
    /// Whether generated-format and entropy checks apply.
    #[serde(default = "default_instance_key_secret_require_generated_latest")]
    pub(crate) require_generated_format: bool,
}

const fn default_instance_key_secret_use_latest() -> bool {
    true
}

const fn default_instance_key_secret_require_generated_latest() -> bool {
    true
}

impl Default for InstanceKeySecretConfigLatest {
    fn default() -> Self {
        Self { use_secret: true, require_generated_format: true }
    }
}

impl From<InstanceKeySecretConfigLatest> for InstanceKeySecretConfig {
    fn from(value: InstanceKeySecretConfigLatest) -> Self {
        Self {
            use_secret: value.use_secret,
            require_generated_format: value.require_generated_format,
        }
    }
}

impl From<InstanceKeySecretConfig> for InstanceKeySecretConfigLatest {
    fn from(value: InstanceKeySecretConfig) -> Self {
        Self {
            use_secret: value.use_secret,
            require_generated_format: value.require_generated_format,
        }
    }
}

/// Latest persisted retention for step-output run directories.
///
/// The three states are distinct on the wire: an absent field keeps the
/// default, `null` means "never expire", and a number is a count of seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum RetentionSecondsLatest {
    /// The document states no retention, so the default applies.
    #[default]
    Unstated,
    /// The document states `null`: written directories never expire.
    Never,
    /// The document states a number of seconds.
    Seconds(u64),
}

impl RetentionSecondsLatest {
    const fn is_unstated(&self) -> bool {
        matches!(self, Self::Unstated)
    }
}

impl<'de> Deserialize<'de> for RetentionSecondsLatest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // `Option<u64>` maps `null` to `None`; absence never reaches here
        // because the field is `#[serde(default)]`.
        Ok(match Option::<u64>::deserialize(deserializer)? {
            None => RetentionSecondsLatest::Never,
            Some(seconds) => RetentionSecondsLatest::Seconds(seconds),
        })
    }
}

impl Serialize for RetentionSecondsLatest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            RetentionSecondsLatest::Unstated | RetentionSecondsLatest::Never => {
                serializer.serialize_none()
            }
            RetentionSecondsLatest::Seconds(seconds) => serializer.serialize_u64(*seconds),
        }
    }
}

/// Latest persisted step-output policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StepOutputPolicyLatest {
    /// Whether a successful run's captured outputs are written.
    #[serde(default = "default_step_output_save_latest")]
    pub(crate) save: bool,
    /// Retention for written run directories.
    #[serde(default, skip_serializing_if = "RetentionSecondsLatest::is_unstated")]
    pub(crate) retention_seconds: RetentionSecondsLatest,
}

const fn default_step_output_save_latest() -> bool {
    crate::defaults::DEFAULT_STEP_OUTPUT_SAVE
}

impl Default for StepOutputPolicyLatest {
    fn default() -> Self {
        Self {
            save: crate::defaults::DEFAULT_STEP_OUTPUT_SAVE,
            retention_seconds: RetentionSecondsLatest::Unstated,
        }
    }
}

impl StepOutputPolicyLatest {
    /// The policy this entry resolves to, with an unstated retention replaced
    /// by the documented default.
    ///
    /// Two documents can state the same effective policy differently
    /// (`{ save }` versus `{ save, retention_seconds = 604800 }`), so merge and
    /// resolution compare this value rather than the wire shape.
    pub(crate) fn resolved(self) -> StepOutputPolicy {
        StepOutputPolicy {
            save: self.save,
            retention_seconds: match self.retention_seconds {
                RetentionSecondsLatest::Unstated => {
                    crate::defaults::default_step_output_retention_seconds()
                }
                RetentionSecondsLatest::Never => None,
                RetentionSecondsLatest::Seconds(seconds) => Some(seconds),
            },
        }
    }
}

/// Latest persisted conductor-owned runtime settings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimeConductorConfigLatest {
    /// How a step stages a tool's provisioned payload when the tool names no strategy.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_via_json"
    )]
    pub(crate) provisioned_tool_payload_staging: Option<PayloadStagingLatest>,
}

/// Latest persisted path settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimePathsConfigLatest {
    /// Step-output directory, as the document spells it. `None` means omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) step_outputs: Option<String>,
    /// User conductor config path, as the document spells it. `None` means omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) conductor_config: Option<String>,
    /// Generated conductor config path, as the document spells it. `None` means omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) conductor_generated_config: Option<String>,
    /// Conductor state config path, as the document spells it. `None` means omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) conductor_state_config: Option<String>,
    /// Conductor schema directory, as the document spells it. `None` means omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) conductor_schema_dir: Option<String>,
    /// User env file path, as the document spells it. `None` means omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) env_file: Option<String>,
    /// Generated env file path, as the document spells it. `None` means omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) env_generated_file: Option<String>,
}

/// Latest persisted lifecycle timings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimeLifecycleConfigLatest {
    /// How long an unreferenced instance survives, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "instance_ttl_seconds")]
    pub(crate) instance_ttl: Option<u64>,
    /// Interval between conductor maintenance passes, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "conductor_maintenance_interval_seconds")]
    pub(crate) conductor_maintenance_interval: Option<u64>,
    /// Interval between CAS maintenance passes, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "cas_maintenance_interval_seconds")]
    pub(crate) cas_maintenance_interval: Option<u64>,
    /// How long an unused provisioned tool entry survives, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "provisioned_tool_ttl_seconds")]
    pub(crate) provisioned_tool_ttl: Option<u64>,
    /// TTL of the CAS reconstructed-bytes cache, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "cas_reconstructed_cache_ttl_seconds")]
    pub(crate) cas_reconstructed_cache_ttl: Option<u64>,
}

/// Latest persisted CAS settings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimeCasConfigLatest {
    /// How cache reads are verified. `None` means the document states no
    /// policy, which resolves to the defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) verify_on_read: Option<VerifyOnReadConfig>,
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
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub(crate) struct ConductorRuntimeConfigLatest {
    /// Platform environment configuration (inherited env var names).
    #[serde(default)]
    pub(crate) environment: RuntimePlatformEnvConfigLatest,
    /// Conductor-owned runtime settings.
    #[serde(default)]
    pub(crate) conductor: RuntimeConductorConfigLatest,
    /// Path settings.
    #[serde(default)]
    pub(crate) paths: RuntimePathsConfigLatest,
    /// Lifecycle timings.
    #[serde(default)]
    pub(crate) lifecycle: RuntimeLifecycleConfigLatest,
    /// CAS read-verification settings.
    #[serde(default)]
    pub(crate) cas: RuntimeCasConfigLatest,
    /// Step-output policy. `None` means the document states no policy, which
    /// resolves to the defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) step_outputs: Option<StepOutputPolicyLatest>,
    /// Conductor-owned secret policy. `None` means the document states no
    /// policy, which resolves to the defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) instance_key_secret: Option<InstanceKeySecretConfigLatest>,
}

impl<'de> Deserialize<'de> for ConductorRuntimeConfigLatest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::{Error as _, MapAccess, Visitor};
        use std::fmt;

        struct ConductorRuntimeConfigLatestVisitor;

        impl<'de> Visitor<'de> for ConductorRuntimeConfigLatestVisitor {
            type Value = ConductorRuntimeConfigLatest;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("conductor runtime config object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut config = ConductorRuntimeConfigLatest::default();

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "environment" => {
                            config.environment = map.next_value()?;
                        }
                        "conductor" => {
                            config.conductor = map.next_value()?;
                        }
                        "paths" => {
                            config.paths = map.next_value()?;
                        }
                        "lifecycle" => {
                            config.lifecycle = map.next_value()?;
                        }
                        "cas" => {
                            config.cas = map.next_value()?;
                        }
                        "step_outputs" => {
                            config.step_outputs = Some(map.next_value()?);
                        }
                        "instance_key_secret" => {
                            config.instance_key_secret = Some(map.next_value()?);
                        }
                        other => {
                            return Err(A::Error::unknown_field(
                                other,
                                &[
                                    "environment",
                                    "conductor",
                                    "paths",
                                    "lifecycle",
                                    "cas",
                                    "step_outputs",
                                    "instance_key_secret",
                                ],
                            ));
                        }
                    }
                }

                Ok(config)
            }
        }

        deserializer.deserialize_map(ConductorRuntimeConfigLatestVisitor)
    }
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
    /// `None` is the wire shape for an omitted Nickel `| optional` field, the
    /// same convention `WorkflowSpecLatest::display_name` uses. An empty
    /// string is not representable: the Nickel contract types this as
    /// `NonEmptyStringV2 | optional`.
    pub(crate) version: Option<String>,
    /// Declared inputs.
    pub(crate) inputs: BTreeMap<String, ToolInputSpecLatest>,
    /// Default input values.
    pub(crate) default_inputs: BTreeMap<String, InputBindingLatest>,
    /// Declared output specs keyed by output name.
    pub(crate) outputs: BTreeMap<String, OutputCaptureSpecLatest>,
    /// Runtime config.
    pub(crate) runtime: ToolRuntimeLatest,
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

        if let Some(version) = &self.version {
            map.serialize_entry("version", version)?;
        }
        if !self.inputs.is_empty() {
            map.serialize_entry("inputs", &self.inputs)?;
        }
        if !self.default_inputs.is_empty() {
            map.serialize_entry("default_inputs", &self.default_inputs)?;
        }
        if !self.outputs.is_empty() {
            map.serialize_entry("outputs", &self.outputs)?;
        }
        map.serialize_entry("runtime", &self.runtime)?;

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
            .transpose()?;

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
            .unwrap_or_default();

        let default_inputs = map
            .get("default_inputs")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| D::Error::custom(format!("invalid default_inputs: {e}")))?
            .unwrap_or_default();

        let outputs = map
            .get("outputs")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| D::Error::custom(format!("invalid outputs: {e}")))?
            .unwrap_or_default();

        let runtime = map
            .get("runtime")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| D::Error::custom(format!("invalid runtime: {e}")))?
            .unwrap_or_default();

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
    /// Retries after the first failed attempt; `None` inherits the tool's value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_retries: Option<usize>,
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) inputs: BTreeMap<String, InputBindingLatest>,
    /// Output capture specs keyed by output name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) outputs: BTreeMap<String, OutputCaptureSpecLatest>,
    /// Runtime overrides for this step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) runtime: Option<StepRuntimeLatest>,
    /// Explicit dependencies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) depends_on: Vec<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) display_name: Option<String>,
    /// Description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) description: Option<String>,
    /// Impure flag.
    #[serde(default)]
    pub(crate) impure: bool,
    /// Ordered steps.
    #[serde(default)]
    pub(crate) steps: Vec<WorkflowStepSpecLatest>,
}

/// Latest persisted external data entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExternalDataEntryLatest {
    /// CAS hash of the external blob (redundant with map key; kept for
    /// compatibility).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) hash: Option<mediapm_cas::Hash>,
    /// Human-readable description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) description: Option<String>,
    /// Save policy for this blob.
    ///
    /// Optional: absent defaults to `Saved` at the decode boundary (explicit
    /// beats implicit).
    #[serde(rename = "save", default, skip_serializing_if = "Option::is_none")]
    pub(crate) save_mode: Option<OutputPolicyLatest>,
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) tools: BTreeMap<String, ToolSpecLatest>,
    /// Workflow definitions.
    #[serde(default)]
    pub(crate) workflows: Vec<WorkflowSpecLatest>,
    /// External data entries keyed by CAS hash.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) external_data: BTreeMap<mediapm_cas::Hash, ExternalDataEntryLatest>,
    /// Conductor-level runtime configuration.
    #[serde(default)]
    pub(crate) runtime: ConductorRuntimeConfigLatest,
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
        map.serialize_entry("tools", &self.0.tools)?;
        map.serialize_entry("workflows", &self.0.workflows)?;
        map.serialize_entry("external_data", &self.0.external_data)?;
        map.serialize_entry("runtime", &self.0.runtime)?;
        map.end()
    }
}

// ---------------------------------------------------------------------------
// Bridge: persisted envelope → runtime config types
// ---------------------------------------------------------------------------

impl TryFrom<NickelEnvelopeLatest> for NickelDocument {
    type Error = ConductorError;

    fn try_from(envelope: NickelEnvelopeLatest) -> Result<Self, Self::Error> {
        let tools = envelope
            .tools
            .into_iter()
            .map(|(name, spec)| Ok::<_, ConductorError>((name, tool_spec_from_latest(spec)?)))
            .collect::<Result<BTreeMap<_, _>, _>>()?;
        let workflows = envelope
            .workflows
            .into_iter()
            .map(workflow_spec_from_latest)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(NickelDocument {
            tools,
            workflows,
            external_data: envelope
                .external_data
                .into_iter()
                .map(|(hash, entry)| {
                    (
                        hash,
                        super::super::ExternalDataEntry {
                            description: entry.description,
                            save_mode: entry.save_mode.map_or(
                                crate::state::OutputSaveMode::Saved,
                                |save_mode| match save_mode {
                                    OutputPolicyLatest::Bool(true) => {
                                        crate::state::OutputSaveMode::Saved
                                    }
                                    OutputPolicyLatest::Bool(false) => {
                                        crate::state::OutputSaveMode::Unsaved
                                    }
                                    OutputPolicyLatest::Full => crate::state::OutputSaveMode::Full,
                                },
                            ),
                        },
                    )
                })
                .collect(),
            runtime: envelope.runtime.into(),
        })
    }
}

impl From<NickelDocument> for NickelEnvelopeLatest {
    fn from(doc: NickelDocument) -> Self {
        // Read the default before moving the document: every tool's staging
        // choice is resolved against it, and the encoder omits the choices that
        // repeat it.
        let document_default = doc.runtime.conductor.provisioned_tool_payload_staging;
        NickelEnvelopeLatest {
            version: NICKEL_VERSION_LATEST,
            tools: doc
                .tools
                .into_iter()
                .map(|(name, spec)| (name, tool_spec_to_latest(spec, document_default)))
                .collect(),
            workflows: doc.workflows.into_iter().map(workflow_spec_to_latest).collect(),
            external_data: doc
                .external_data
                .into_iter()
                .map(|(hash, entry)| {
                    (
                        hash,
                        ExternalDataEntryLatest {
                            hash: Some(hash),
                            description: entry.description,
                            save_mode: Some(match entry.save_mode {
                                crate::state::OutputSaveMode::Saved => {
                                    OutputPolicyLatest::Bool(true)
                                }
                                crate::state::OutputSaveMode::Unsaved => {
                                    OutputPolicyLatest::Bool(false)
                                }
                                crate::state::OutputSaveMode::Full => OutputPolicyLatest::Full,
                            }),
                        },
                    )
                })
                .collect(),
            runtime: doc.runtime.into(),
        }
    }
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------

impl From<ConductorRuntimeConfigLatest> for super::super::ConductorRuntimeConfig {
    fn from(rt: ConductorRuntimeConfigLatest) -> Self {
        super::super::ConductorRuntimeConfig {
            environment: super::super::RuntimePlatformEnvConfig {
                // Absent `platform_inherited_env_vars` resolves to the platform
                // defaults; an explicitly stated value wins as-is (absent
                // platform fields inside it resolve to their platform defaults
                // via serde defaults on `PlatformInheritedEnvVars`).
                platform_inherited_env_vars: rt
                    .environment
                    .platform_inherited_env_vars
                    .unwrap_or_default(),
            },
            conductor: RuntimeConductorConfig {
                // `None` (absent in config) resolves to `in_place`.
                provisioned_tool_payload_staging: rt
                    .conductor
                    .provisioned_tool_payload_staging
                    .map_or(PayloadStaging::default(), PayloadStaging::from),
            },
            paths: RuntimePathsConfig {
                // An omitted path is the empty sentinel, which the runtime
                // resolves to its conductor-owned default.
                step_outputs: rt
                    .paths
                    .step_outputs
                    .map_or_else(std::path::PathBuf::new, std::path::PathBuf::from),
                conductor_config: rt
                    .paths
                    .conductor_config
                    .map_or_else(std::path::PathBuf::new, std::path::PathBuf::from),
                conductor_generated_config: rt
                    .paths
                    .conductor_generated_config
                    .map_or_else(std::path::PathBuf::new, std::path::PathBuf::from),
                conductor_state_config: rt
                    .paths
                    .conductor_state_config
                    .map_or_else(std::path::PathBuf::new, std::path::PathBuf::from),
                conductor_schema_dir: rt
                    .paths
                    .conductor_schema_dir
                    .map_or_else(std::path::PathBuf::new, std::path::PathBuf::from),
                env_file: rt
                    .paths
                    .env_file
                    .map_or_else(std::path::PathBuf::new, std::path::PathBuf::from),
                env_generated_file: rt
                    .paths
                    .env_generated_file
                    .map_or_else(std::path::PathBuf::new, std::path::PathBuf::from),
            },
            lifecycle: RuntimeLifecycleConfig {
                instance_ttl_seconds: rt
                    .lifecycle
                    .instance_ttl
                    .unwrap_or_else(crate::defaults::default_instance_ttl_seconds),
                conductor_maintenance_interval_seconds: rt
                    .lifecycle
                    .conductor_maintenance_interval
                    .unwrap_or_else(
                        crate::defaults::default_conductor_maintenance_interval_seconds,
                    ),
                cas_maintenance_interval_seconds: rt
                    .lifecycle
                    .cas_maintenance_interval
                    .unwrap_or_else(crate::defaults::default_cas_maintenance_interval_seconds),
                provisioned_tool_ttl_seconds: rt
                    .lifecycle
                    .provisioned_tool_ttl
                    .unwrap_or_else(crate::defaults::default_provisioned_tool_ttl_seconds),
                cas_reconstructed_cache_ttl_seconds: rt
                    .lifecycle
                    .cas_reconstructed_cache_ttl
                    .unwrap_or_else(crate::defaults::default_cas_reconstructed_cache_ttl_seconds),
            },
            cas: RuntimeCasConfig { verify_on_read: rt.cas.verify_on_read.unwrap_or_default() },
            step_outputs: rt
                .step_outputs
                .map_or_else(StepOutputPolicy::default, StepOutputPolicyLatest::resolved),
            instance_key_secret: rt
                .instance_key_secret
                .map_or_else(InstanceKeySecretConfig::default, InstanceKeySecretConfig::from),
        }
    }
}

impl From<super::super::ConductorRuntimeConfig> for ConductorRuntimeConfigLatest {
    fn from(rt: super::super::ConductorRuntimeConfig) -> Self {
        let path_string = |path: &std::path::Path| {
            path.to_str().and_then(|value| (!value.is_empty()).then(|| value.to_string()))
        };
        ConductorRuntimeConfigLatest {
            environment: RuntimePlatformEnvConfigLatest {
                // Always emit the stated per-platform lists so the wire
                // document carries the defaults explicitly when they apply.
                platform_inherited_env_vars: Some(rt.environment.platform_inherited_env_vars),
            },
            conductor: RuntimeConductorConfigLatest {
                // `in_place` is what an absent field means, so writing it would
                // restate the default the contract already carries.
                provisioned_tool_payload_staging: (rt.conductor.provisioned_tool_payload_staging
                    != PayloadStaging::InPlace)
                    .then(|| {
                        PayloadStagingLatest::from(rt.conductor.provisioned_tool_payload_staging)
                    }),
            },
            paths: RuntimePathsConfigLatest {
                step_outputs: path_string(&rt.paths.step_outputs),
                conductor_config: path_string(&rt.paths.conductor_config),
                conductor_generated_config: path_string(&rt.paths.conductor_generated_config),
                conductor_state_config: path_string(&rt.paths.conductor_state_config),
                conductor_schema_dir: path_string(&rt.paths.conductor_schema_dir),
                env_file: path_string(&rt.paths.env_file),
                env_generated_file: path_string(&rt.paths.env_generated_file),
            },
            lifecycle: RuntimeLifecycleConfigLatest {
                instance_ttl: (rt.lifecycle.instance_ttl_seconds
                    != crate::defaults::DEFAULT_INSTANCE_TTL_SECONDS)
                    .then_some(rt.lifecycle.instance_ttl_seconds),
                conductor_maintenance_interval: (rt
                    .lifecycle
                    .conductor_maintenance_interval_seconds
                    != crate::defaults::DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS)
                    .then_some(rt.lifecycle.conductor_maintenance_interval_seconds),
                cas_maintenance_interval: (rt.lifecycle.cas_maintenance_interval_seconds
                    != crate::defaults::DEFAULT_CAS_MAINTENANCE_INTERVAL_SECONDS)
                    .then_some(rt.lifecycle.cas_maintenance_interval_seconds),
                provisioned_tool_ttl: (rt.lifecycle.provisioned_tool_ttl_seconds
                    != crate::defaults::DEFAULT_PROVISIONED_TOOL_TTL_SECONDS)
                    .then_some(rt.lifecycle.provisioned_tool_ttl_seconds),
                cas_reconstructed_cache_ttl: (rt.lifecycle.cas_reconstructed_cache_ttl_seconds
                    != crate::defaults::DEFAULT_CAS_RECONSTRUCTED_CACHE_TTL_SECONDS)
                    .then_some(rt.lifecycle.cas_reconstructed_cache_ttl_seconds),
            },
            cas: RuntimeCasConfigLatest {
                // The default policy is already what an absent field means.
                verify_on_read: (rt.cas.verify_on_read != VerifyOnReadConfig::default())
                    .then_some(rt.cas.verify_on_read),
            },
            // An all-default policy is already what an absent field means.
            step_outputs: (rt.step_outputs != StepOutputPolicy::default()).then_some(
                StepOutputPolicyLatest {
                    save: rt.step_outputs.save,
                    retention_seconds: match rt.step_outputs.retention_seconds {
                        None => RetentionSecondsLatest::Never,
                        Some(seconds)
                            if Some(seconds)
                                == crate::defaults::default_step_output_retention_seconds() =>
                        {
                            RetentionSecondsLatest::Unstated
                        }
                        Some(seconds) => RetentionSecondsLatest::Seconds(seconds),
                    },
                },
            ),
            // An all-default policy is already what an absent field means.
            instance_key_secret: (rt.instance_key_secret != InstanceKeySecretConfig::default())
                .then(|| InstanceKeySecretConfigLatest::from(rt.instance_key_secret)),
        }
    }
}

impl ConductorRuntimeConfigLatest {
    /// Converts a resolved runtime config to its wire form with every
    /// conductor-owned setting stated, defaults included.
    ///
    /// The [`From`] conversion above omits values equal to their defaults so a
    /// hand-written user document stays minimal and an absent field keeps its
    /// contract default. A machine-generated document is the opposite: it must
    /// record the effective policy in full, so a later build that changes a
    /// default cannot silently change what the document means.
    ///
    /// `paths.step_outputs` is written as given: the caller owns resolving an
    /// omitted setting to the explicit path it stands for, because only the
    /// caller knows the conductor directory and config directory it resolves
    /// against.
    ///
    /// # Errors
    ///
    /// Returns a message when the step-outputs path is not valid UTF-8: the
    /// document is text, so a path it cannot spell is refused rather than
    /// written lossily.
    pub(crate) fn from_runtime_explicit(
        rt: super::super::ConductorRuntimeConfig,
    ) -> Result<Self, String> {
        let path_string = |name: &str, path: &std::path::Path| -> Result<String, String> {
            path.to_str()
                .ok_or_else(|| format!("{name} path {} is not valid UTF-8", path.display()))
                .map(str::to_string)
        };
        let step_outputs = path_string("step outputs", &rt.paths.step_outputs)?;
        let conductor_config = path_string("conductor config", &rt.paths.conductor_config)?;
        let conductor_generated_config =
            path_string("conductor generated config", &rt.paths.conductor_generated_config)?;
        let conductor_state_config =
            path_string("conductor state config", &rt.paths.conductor_state_config)?;
        let conductor_schema_dir =
            path_string("conductor schema dir", &rt.paths.conductor_schema_dir)?;
        let env_file = path_string("env file", &rt.paths.env_file)?;
        let env_generated_file = path_string("env generated file", &rt.paths.env_generated_file)?;
        Ok(Self {
            environment: RuntimePlatformEnvConfigLatest {
                platform_inherited_env_vars: Some(rt.environment.platform_inherited_env_vars),
            },
            conductor: RuntimeConductorConfigLatest {
                provisioned_tool_payload_staging: Some(PayloadStagingLatest::from(
                    rt.conductor.provisioned_tool_payload_staging,
                )),
            },
            paths: RuntimePathsConfigLatest {
                step_outputs: Some(step_outputs),
                conductor_config: Some(conductor_config),
                conductor_generated_config: Some(conductor_generated_config),
                conductor_state_config: Some(conductor_state_config),
                conductor_schema_dir: Some(conductor_schema_dir),
                env_file: Some(env_file),
                env_generated_file: Some(env_generated_file),
            },
            lifecycle: RuntimeLifecycleConfigLatest {
                instance_ttl: Some(rt.lifecycle.instance_ttl_seconds),
                conductor_maintenance_interval: Some(
                    rt.lifecycle.conductor_maintenance_interval_seconds,
                ),
                cas_maintenance_interval: Some(rt.lifecycle.cas_maintenance_interval_seconds),
                provisioned_tool_ttl: Some(rt.lifecycle.provisioned_tool_ttl_seconds),
                cas_reconstructed_cache_ttl: Some(rt.lifecycle.cas_reconstructed_cache_ttl_seconds),
            },
            cas: RuntimeCasConfigLatest { verify_on_read: Some(rt.cas.verify_on_read) },
            step_outputs: Some(StepOutputPolicyLatest {
                save: rt.step_outputs.save,
                retention_seconds: match rt.step_outputs.retention_seconds {
                    None => RetentionSecondsLatest::Never,
                    Some(seconds) => RetentionSecondsLatest::Seconds(seconds),
                },
            }),
            instance_key_secret: Some(InstanceKeySecretConfigLatest::from(rt.instance_key_secret)),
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
        save: match o.save {
            SaveModeLatest::False => SaveMode::False,
            SaveModeLatest::True => SaveMode::True,
            SaveModeLatest::Full => SaveMode::Full,
        },
        allow_empty: o.allow_empty,
    })
}

fn tool_spec_from_latest(spec: ToolSpecLatest) -> Result<ToolSpec, ConductorError> {
    let outputs = spec
        .outputs
        .into_iter()
        .map(|(name, o)| Ok::<_, ConductorError>((name, output_capture_spec_from_latest(o)?)))
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    Ok(ToolSpec {
        kind: match spec.kind {
            ToolKindLatest::Builtin { builtin_id } => ToolKindSpec::Builtin { builtin_id },
            ToolKindLatest::Executable { command, env_vars, success_codes } => {
                ToolKindSpec::Executable { command, env_vars, success_codes }
            }
        },
        name: spec.name,
        version: spec.version,
        inputs: spec
            .inputs
            .into_iter()
            .map(|(name, input)| {
                (
                    name,
                    ToolInputSpec {
                        kind: match input.kind {
                            ToolInputKindLatest::String => ToolInputKind::String,
                            ToolInputKindLatest::Content => ToolInputKind::Content,
                            ToolInputKindLatest::Env => ToolInputKind::Env,
                            ToolInputKindLatest::StringList => ToolInputKind::StringList,
                        },
                        required: input.required,
                    },
                )
            })
            .collect(),
        default_inputs: spec
            .default_inputs
            .into_iter()
            .map(|(k, v)| (k, super::super::InputBinding::from(v)))
            .collect(),
        outputs,
        runtime: tool_runtime_from_latest(spec.runtime),
    })
}

fn output_capture_spec_to_latest(o: OutputCaptureSpec) -> OutputCaptureSpecLatest {
    OutputCaptureSpecLatest {
        name: o.name,
        capture: o.capture.to_token(),
        save: match o.save {
            SaveMode::False => SaveModeLatest::False,
            SaveMode::True => SaveModeLatest::True,
            SaveMode::Full => SaveModeLatest::Full,
        },
        allow_empty: o.allow_empty,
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
        version: spec.version,
        inputs: spec
            .inputs
            .into_iter()
            .map(|(name, input)| {
                (
                    name,
                    ToolInputSpecLatest {
                        kind: match input.kind {
                            ToolInputKind::String => ToolInputKindLatest::String,
                            ToolInputKind::Content => ToolInputKindLatest::Content,
                            ToolInputKind::Env => ToolInputKindLatest::Env,
                            ToolInputKind::StringList => ToolInputKindLatest::StringList,
                        },
                        required: input.required,
                    },
                )
            })
            .collect(),
        default_inputs: spec
            .default_inputs
            .into_iter()
            .map(|(k, v)| (k, InputBindingLatest::from(v)))
            .collect(),
        outputs: spec
            .outputs
            .into_iter()
            .map(|(name, o)| (name, output_capture_spec_to_latest(o)))
            .collect(),
        runtime: tool_runtime_to_latest(spec.runtime, document_default),
    }
}

fn tool_runtime_from_latest(rt: ToolRuntimeLatest) -> ToolRuntime {
    ToolRuntime {
        content_map: rt.content_map,
        impure: rt.impure,
        inherited_env_vars: rt.inherited_env_vars,
        max_concurrent_calls: rt.max_concurrent_calls,
        max_retries: rt.max_retries.unwrap_or(DEFAULT_TOOL_MAX_RETRIES),
        payload_staging: rt
            .payload_staging
            .map_or(ConfigPayloadStaging::Inherit, ConfigPayloadStaging::from),
    }
}

/// Writes a tool's runtime, omitting a staging choice that repeats the
/// document's default.
///
/// A generated document states the default once, on
/// [`ConductorRuntimeConfigLatest`], and a tool's strategy only when it differs
/// from that default, so a tool that inherits and a tool that asks for exactly
/// what the default already gives it both serialize as absent. Decoding either
/// absence yields `inherit`, which resolves back to the same strategy: the
/// omission loses nothing and an encode → decode → encode round trip is a fixed
/// point.
///
/// The document-level half of the rule, in the `From` impl below, is what keeps
/// a user document loadable. mediapm merges the user's document over the
/// generated one, the merge rejects a field set to two different values, and a
/// generated document that stated `in_place` every time would collide with a
/// user document that legally states `copy`.
/// Writes a tool runtime, omitting the two policy values that restate the
/// defaults so a generated document cannot collide with a user document that
/// legally states them.
fn tool_runtime_to_latest(rt: ToolRuntime, document_default: PayloadStaging) -> ToolRuntimeLatest {
    let resolved = rt.payload_staging.resolve(document_default);
    ToolRuntimeLatest {
        content_map: rt.content_map,
        impure: rt.impure,
        inherited_env_vars: rt.inherited_env_vars,
        max_concurrent_calls: rt.max_concurrent_calls,
        max_retries: (rt.max_retries != DEFAULT_TOOL_MAX_RETRIES).then_some(rt.max_retries),
        payload_staging: (resolved != document_default)
            .then(|| ConfigPayloadStagingLatest::from(resolved)),
    }
}

fn workflow_spec_from_latest(spec: WorkflowSpecLatest) -> Result<WorkflowSpec, ConductorError> {
    Ok(WorkflowSpec {
        name: spec.name,
        display_name: spec.display_name,
        description: spec.description,
        impure: spec.impure,
        steps: spec.steps.into_iter().map(step_spec_from_latest).collect::<Result<Vec<_>, _>>()?,
    })
}

fn workflow_spec_to_latest(spec: WorkflowSpec) -> WorkflowSpecLatest {
    WorkflowSpecLatest {
        name: spec.name,
        display_name: spec.display_name,
        description: spec.description,
        impure: spec.impure,
        steps: spec.steps.into_iter().map(step_spec_to_latest).collect(),
    }
}

fn step_spec_from_latest(step: WorkflowStepSpecLatest) -> Result<WorkflowStepSpec, ConductorError> {
    let outputs = step
        .outputs
        .into_iter()
        .map(|(name, o)| Ok::<_, ConductorError>((name, output_capture_spec_from_latest(o)?)))
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    Ok(WorkflowStepSpec {
        id: step.id,
        tool: step.tool,
        inputs: step.inputs.into_iter().map(|(k, v)| (k, v.into())).collect(),
        outputs,
        runtime: step.runtime.map(step_runtime_from_latest),
        depends_on: step.depends_on,
    })
}

fn step_spec_to_latest(step: WorkflowStepSpec) -> WorkflowStepSpecLatest {
    WorkflowStepSpecLatest {
        id: step.id,
        tool: step.tool,
        inputs: step.inputs.into_iter().map(|(k, v)| (k, v.into())).collect(),
        outputs: step
            .outputs
            .into_iter()
            .map(|(name, o)| (name, output_capture_spec_to_latest(o)))
            .collect(),
        runtime: step.runtime.map(step_runtime_to_latest),
        depends_on: step.depends_on,
    }
}

fn step_runtime_from_latest(runtime: StepRuntimeLatest) -> crate::config::StepRuntime {
    crate::config::StepRuntime { max_retries: runtime.max_retries }
}

fn step_runtime_to_latest(runtime: crate::config::StepRuntime) -> StepRuntimeLatest {
    StepRuntimeLatest { max_retries: runtime.max_retries }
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
            tools: BTreeMap::from([(
                "echo@v1".to_string(),
                ToolSpecLatest {
                    version: None,
                    kind: ToolKindLatest::Builtin { builtin_id: "echo@v1".to_string() },
                    name: "echo".to_string(),
                    inputs: BTreeMap::new(),
                    default_inputs: BTreeMap::new(),
                    outputs: BTreeMap::new(),
                    runtime: ToolRuntimeLatest::default(),
                },
            )]),
            workflows: vec![],
            runtime: ConductorRuntimeConfigLatest::default(),
            external_data: BTreeMap::new(),
        };

        let doc = NickelDocument::try_from(envelope.clone()).expect("envelope converts");
        let back: NickelEnvelopeLatest = doc.into();

        assert_eq!(envelope.version, back.version);
        assert_eq!(envelope.tools.len(), back.tools.len());
        assert!(back.tools.contains_key("echo@v1"));
        assert_eq!(back.tools["echo@v1"].name, "echo".to_string());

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

        let resolved: crate::config::ConductorRuntimeConfig = latest.clone().into();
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
        let resolved: crate::config::ConductorRuntimeConfig = latest.into();
        assert_eq!(resolved.cas.verify_on_read, crate::config::VerifyOnReadConfig::default());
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
        let resolved: crate::config::ConductorRuntimeConfig = disabled.into();
        assert!(resolved.to_verify_strategies().is_empty(), "false disables every strategy");

        let defaults: ConductorRuntimeConfigLatest = serde_json::from_value(serde_json::json!({
            "cas": { "verify_on_read": true },
        }))
        .expect("true decodes");
        let resolved: crate::config::ConductorRuntimeConfig = defaults.into();
        assert_eq!(resolved.cas.verify_on_read, crate::config::VerifyOnReadConfig::default());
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
            tools: BTreeMap::new(),
            workflows: vec![],
            runtime: crate::config::ConductorRuntimeConfig::default(),
            external_data: BTreeMap::new(),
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

    /// The latest save mode writes the v11 Nickel shapes: a boolean for
    /// `true`/`false` and the string `"full"`, never the legacy words.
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

    /// External-data `save` round-trips through the boundary shapes instead of
    /// matching no string and encoding as `null`.
    #[test]
    fn external_data_save_policy_round_trips_bool_and_full() {
        for (policy, wire) in [
            (OutputPolicyLatest::Bool(false), serde_json::json!(false)),
            (OutputPolicyLatest::Bool(true), serde_json::json!(true)),
            (OutputPolicyLatest::Full, serde_json::json!("full")),
        ] {
            assert_eq!(serde_json::to_value(&policy).expect("serialize"), wire);
            assert_eq!(
                serde_json::from_value::<OutputPolicyLatest>(wire).expect("deserialize"),
                policy
            );
        }
        for rejected in
            [serde_json::json!("false"), serde_json::json!("true"), serde_json::json!("auto")]
        {
            serde_json::from_value::<OutputPolicyLatest>(rejected)
                .expect_err("only a boolean or full is an output policy");
        }
    }

    /// Every save mode survives `encode_document` → `decode_document` through
    /// the Nickel rendering and v11 contract.
    #[test]
    fn every_save_mode_survives_a_nickel_encode_decode_round_trip() {
        for save in [SaveMode::False, SaveMode::True, SaveMode::Full] {
            let doc = NickelDocument {
                tools: BTreeMap::from([(
                    "t".to_string(),
                    ToolSpec {
                        kind: ToolKindSpec::Executable {
                            command: vec!["true".to_string()],
                            env_vars: BTreeMap::new(),
                            success_codes: vec![0],
                        },
                        name: "t".to_string(),
                        outputs: BTreeMap::from([(
                            "o".to_string(),
                            OutputCaptureSpec {
                                name: "o".to_string(),
                                capture: CaptureKind::Stdout,
                                save,
                                allow_empty: false,
                            },
                        )]),
                        ..ToolSpec::default()
                    },
                )]),
                workflows: vec![],
                runtime: crate::config::ConductorRuntimeConfig::default(),
                external_data: BTreeMap::new(),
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
                    assert!(!spec.contains("save"), "the default save is elided: {spec}");
                }
                SaveMode::Full => {
                    assert!(text.contains("save = \"full\""), "full stays a string: {text}");
                }
            }
            let decoded = super::super::decode_document(&bytes).expect("decode");
            assert_eq!(decoded.tools["t"].outputs["o"].save, save);
        }
    }

    /// An external-data entry's `save = "full"` reaches the encoded document as
    /// that string and decodes back to the same policy.
    #[test]
    fn external_data_full_save_round_trips_through_nickel() {
        let hash = mediapm_cas::Hash::from_content(b"external");
        let doc = NickelDocument {
            tools: BTreeMap::new(),
            workflows: vec![],
            runtime: crate::config::ConductorRuntimeConfig::default(),
            external_data: BTreeMap::from([(
                hash,
                super::super::super::ExternalDataEntry {
                    description: Some("blob".to_string()),
                    save_mode: crate::state::OutputSaveMode::Full,
                },
            )]),
        };

        let bytes = super::super::encode_document(doc).expect("encode");
        let text = String::from_utf8(bytes.clone()).expect("encoded document is UTF-8");
        assert!(text.contains("save = \"full\""), "full is written as a string: {text}");
        let decoded = super::super::decode_document(&bytes).expect("decode");
        assert_eq!(decoded.external_data[&hash].save_mode, crate::state::OutputSaveMode::Full);
    }

    #[test]
    fn workflow_output_save_full_nickel_roundtrips() {
        let doc = NickelDocument {
            tools: BTreeMap::new(),
            workflows: vec![WorkflowSpec {
                name: "test.workflow".to_string(),
                description: None,
                display_name: None,
                impure: false,
                steps: vec![WorkflowStepSpec {
                    id: "step-0".to_string(),
                    tool: "import".to_string(),
                    inputs: BTreeMap::new(),
                    outputs: BTreeMap::from([(
                        "content".to_string(),
                        OutputCaptureSpec {
                            name: "content".to_string(),
                            capture: CaptureKind::parse_token("file:metadata/output.ffmeta")
                                .expect("valid capture"),
                            save: SaveMode::Full,
                            allow_empty: false,
                        },
                    )]),
                    runtime: None,
                    depends_on: vec![],
                }],
            }],
            runtime: crate::config::ConductorRuntimeConfig::default(),
            external_data: BTreeMap::new(),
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
            tools: BTreeMap::from([
                (
                    "echo@v1".to_string(),
                    ToolSpec {
                        version: None,
                        kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
                        name: "echo".to_string(),
                        inputs: BTreeMap::new(),
                        default_inputs: BTreeMap::new(),
                        outputs: BTreeMap::new(),
                        runtime: ToolRuntime::default(),
                    },
                ),
                (
                    "ffmpeg".to_string(),
                    ToolSpec {
                        version: None,
                        kind: ToolKindSpec::Executable {
                            command: vec!["ffmpeg".to_string()],
                            env_vars: BTreeMap::from([(
                                "PATH".to_string(),
                                "/usr/bin".to_string(),
                            )]),
                            success_codes: vec![0, 1],
                        },
                        name: "ffmpeg".to_string(),
                        inputs: BTreeMap::from([(
                            "input_file".to_string(),
                            ToolInputSpec { kind: ToolInputKind::Content, required: true },
                        )]),
                        default_inputs: BTreeMap::new(),
                        outputs: BTreeMap::from([(
                            "output".to_string(),
                            OutputCaptureSpec {
                                name: "output".to_string(),
                                capture: CaptureKind::Stdout,
                                save: SaveMode::False,
                                allow_empty: false,
                            },
                        )]),
                        runtime: ToolRuntime {
                            content_map: BTreeMap::new(),
                            impure: Some(true),
                            inherited_env_vars: Vec::new(),
                            max_concurrent_calls: Some(2),
                            max_retries: 1,
                            ..ToolRuntime::default()
                        },
                    },
                ),
            ]),
            workflows: vec![],
            runtime: crate::config::ConductorRuntimeConfig::default(),
            external_data: BTreeMap::new(),
        };

        let encoded = super::super::encode_document(doc.clone()).expect("encode");
        let decoded = super::super::decode_document(&encoded).expect("decode");

        assert_eq!(doc.tools.len(), decoded.tools.len(), "tool count mismatch");

        // Verify Builtin tool round-trip.
        let echo_orig = doc.tools.get("echo@v1").expect("echo in original");
        let echo_decoded = decoded.tools.get("echo@v1").expect("echo in decoded");
        assert_eq!(echo_orig.kind, echo_decoded.kind, "echo kind mismatch");
        assert_eq!(echo_orig.name, echo_decoded.name, "echo name mismatch");

        // Verify Executable tool round-trip.
        let ffmpeg_orig = doc.tools.get("ffmpeg").expect("ffmpeg in original");
        let ffmpeg_decoded = decoded.tools.get("ffmpeg").expect("ffmpeg in decoded");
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
            "bogus_field": 1,
        }))
        .expect_err("unknown ToolRuntimeLatest field must be rejected");
        assert!(format!("{err}").contains("bogus_field"));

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
            "instance_key_secret": { "use_secret": false }
        }))
        .expect("partial instance_key_secret decodes at the boundary");
        let secret = latest.instance_key_secret.expect("stated secret config survives decode");
        assert!(!secret.use_secret);
        assert!(secret.require_generated_format);

        let resolved: crate::config::ConductorRuntimeConfig = latest.into();
        assert!(!resolved.instance_key_secret.use_secret);
        assert!(resolved.instance_key_secret.require_generated_format);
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
            save: true,
            retention_seconds: RetentionSecondsLatest::Unstated,
        };
        assert_eq!(encode(unstated), serde_json::json!({ "save": true }));
        assert_eq!(
            unstated.resolved().retention_seconds,
            crate::defaults::default_step_output_retention_seconds(),
            "an unstated retention resolves to the default"
        );

        let never =
            StepOutputPolicyLatest { save: true, retention_seconds: RetentionSecondsLatest::Never };
        assert_eq!(encode(never), serde_json::json!({ "save": true, "retention_seconds": null }));
        assert_eq!(never.resolved().retention_seconds, None, "null never expires");

        let seconds = StepOutputPolicyLatest {
            save: false,
            retention_seconds: RetentionSecondsLatest::Seconds(60),
        };
        assert_eq!(encode(seconds), serde_json::json!({ "save": false, "retention_seconds": 60 }));
        assert_eq!(seconds.resolved().retention_seconds, Some(60));

        let decoded: StepOutputPolicyLatest =
            serde_json::from_value(encode(never)).expect("a null retention decodes back to never");
        assert_eq!(decoded.retention_seconds, RetentionSecondsLatest::Never);
    }

    /// The v11 flat keys are not part of the v12 boundary: each one is
    /// rejected by name instead of being silently dropped.
    #[test]
    fn runtime_boundary_rejects_the_old_flat_keys() {
        for value in [
            serde_json::json!({ "payload_staging": "copy" }),
            serde_json::json!({ "step_output": { "save": true } }),
            serde_json::json!({ "verify_on_read": ["modified"] }),
            serde_json::json!({ "verify_on_read_sample_denominator": 7 }),
            serde_json::json!({ "verify_on_read_stale_timeout_secs": 42 }),
        ] {
            serde_json::from_value::<ConductorRuntimeConfigLatest>(value)
                .expect_err("a v11 flat key must not be accepted at the v12 boundary");
        }
    }

    /// Documents that a boundary `ConductorRuntimeConfigLatest` with no
    /// stated groups resolves to `in_place`, the platform-default inherited
    /// env names, and the lifecycle defaults through the `From` impl (no
    /// `Option` leaks into the resolved type).
    #[test]
    fn conductor_runtime_config_from_latest_absent_resolves_defaults() {
        let latest = ConductorRuntimeConfigLatest::default();
        let cfg: crate::config::ConductorRuntimeConfig = latest.into();
        assert_eq!(
            cfg.conductor.provisioned_tool_payload_staging,
            PayloadStaging::InPlace,
            "a document naming no default stages in place",
        );
        assert!(
            cfg.paths.step_outputs.as_os_str().is_empty(),
            "an omitted step-output path stays the empty sentinel",
        );
        assert_eq!(
            cfg.lifecycle,
            crate::config::RuntimeLifecycleConfig::default(),
            "an absent lifecycle group keeps the documented defaults",
        );
        assert_eq!(
            cfg.environment.platform_inherited_env_vars.windows.len(),
            46,
            "absent platform_inherited_env_vars resolves to the Windows defaults"
        );
        assert_eq!(
            cfg.environment.platform_inherited_env_vars.linux.len(),
            51,
            "absent platform_inherited_env_vars resolves to the Linux defaults"
        );
        assert_eq!(
            cfg.environment.platform_inherited_env_vars.macos.len(),
            40,
            "absent platform_inherited_env_vars resolves to the macOS defaults"
        );
    }

    /// An explicit step-output path survives the boundary round trip, while
    /// the omitted sentinel is never written back.
    #[test]
    fn step_outputs_path_round_trips_at_boundary() {
        let stated: ConductorRuntimeConfigLatest = serde_json::from_value(serde_json::json!({
            "paths": { "step_outputs": "custom/outputs" },
        }))
        .expect("an explicit step-output path decodes");
        let resolved: crate::config::ConductorRuntimeConfig = stated.into();
        assert_eq!(resolved.paths.step_outputs, std::path::PathBuf::from("custom/outputs"));

        let back: ConductorRuntimeConfigLatest = resolved.into();
        assert_eq!(back.paths.step_outputs, Some("custom/outputs".to_string()));

        let omitted: ConductorRuntimeConfigLatest =
            crate::config::ConductorRuntimeConfig::default().into();
        assert_eq!(omitted.paths.step_outputs, None, "the empty sentinel is not written");
    }

    use proptest::prelude::*;

    proptest! {
        /// Documents that the `SaveMode` to `SaveModeLatest` conversion is lossless
        /// in both directions: this boundary has no `From` impl, so the mapping is
        /// written out here to pin the variant correspondence.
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
        }
    }
}

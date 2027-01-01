//! Runtime configuration document model.
//!
//! This module provides the simplified conductor configuration surface used by
//! runtime planning and CLI workflows.  Key simplifications relative to the
//! old three-document model:
//!
//! - No `Option` wrappers on config fields where sensible defaults exist;
//!   defaults are centralized in `crate::defaults`.
//! - Per-tool `runtime` (replaces the old separate `tool_configs` map) —
//!   runtime-execution tuning now lives inline on each tool.
//! - No `PlatformInheritedEnvVars` — simplified to a single flat map.
//! - No `fp-library` optics; versioning follows `mediapm-cas` pattern.

//!
//! This module holds the resolved (option-free) types only. The active
//! `*Latest` wire family lives in the `v_latest` file inside [`versions`] and
//! is reached exclusively through the unversioned entry points in
//! [`versions`] (`versions::from_boundary`, `versions::into_boundary`,
//! `versions::merge_document_sources`). No versioned symbol is re-exported
//! from here, and no code in this module names a versioned wire type in
//! either direction.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub mod documents;

pub(crate) use documents::NickelDocument;
pub(crate) mod nickel_io;
pub mod source;
pub mod versions;

// `OutputPolicy` was removed as a duplicate of `SaveMode`; `SaveMode` is the
// shared domain save-mode contract (`true | false | "full"`).

/// Tool content map entry: relative path → CAS hash or inline content
/// description string.
pub type ToolContentMap = BTreeMap<String, String>;

/// External data entry: CAS hash → description + save mode.
///
/// Describes how a CAS-referenced blob that is NOT part of any tool content
/// map should be retained and persisted.  Entries are declared in config so
/// conductor GC does not prune these hashes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalDataEntry {
    /// Human-readable description of this external data.
    ///
    /// Optional: present only when the source config document carries one.
    /// Descriptions are never merged or compared across documents; they are
    /// preserved per hash at save time from the file being overwritten.
    #[serde(default = "default_external_data_description_resolved")]
    pub description: mediapm_utils::Value::Resolved<Option<String>>,
    /// Save policy governing this blob.
    #[serde(default = "default_external_data_save_mode_resolved")]
    pub save_mode: mediapm_utils::Value::Resolved<crate::state::OutputSaveMode>,
}

fn default_external_data_description_resolved() -> mediapm_utils::Value::Resolved<Option<String>> {
    mediapm_utils::Value::Resolved::Default(None)
}

fn default_external_data_save_mode_resolved()
-> mediapm_utils::Value::Resolved<crate::state::OutputSaveMode> {
    mediapm_utils::Value::Resolved::Default(crate::state::OutputSaveMode::Saved)
}

/// Kind of tool input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ToolInputKind {
    /// Simple key-value string pair.
    #[default]
    String,
    /// File content addressed by CAS hash.
    Content,
    /// Environment variable passthrough.
    Env,
    /// JSON array of strings (e.g., `["--arg1", "--arg2"]`).
    StringList,
}

/// Specification for one tool input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolInputSpec {
    /// Declared value kind for this input.
    #[serde(
        default = "default_tool_input_kind_resolved",
        skip_serializing_if = "is_tool_input_kind_default_resolved"
    )]
    pub kind: mediapm_utils::Value::Resolved<ToolInputKind>,
    /// Whether this input is required for every tool call.
    #[serde(
        default = "default_tool_input_required_resolved",
        skip_serializing_if = "is_tool_input_required_default_resolved"
    )]
    pub required: mediapm_utils::Value::Resolved<bool>,
}

fn default_tool_input_kind_resolved() -> mediapm_utils::Value::Resolved<ToolInputKind> {
    mediapm_utils::Value::Resolved::Default(ToolInputKind::default())
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if invokes the predicate with &T"
)]
fn is_tool_input_kind_default_resolved(v: &mediapm_utils::Value::Resolved<ToolInputKind>) -> bool {
    matches!(v, mediapm_utils::Value::Resolved::Default(ToolInputKind::String))
}

fn default_tool_input_required_resolved() -> mediapm_utils::Value::Resolved<bool> {
    mediapm_utils::Value::Resolved::Default(false)
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if invokes the predicate with &T"
)]
fn is_tool_input_required_default_resolved(v: &mediapm_utils::Value::Resolved<bool>) -> bool {
    matches!(v, mediapm_utils::Value::Resolved::Default(false))
}

impl Default for ToolInputSpec {
    fn default() -> Self {
        Self {
            kind: default_tool_input_kind_resolved(),
            required: default_tool_input_required_resolved(),
        }
    }
}

/// Whether to persist a captured output to CAS: a boolean, or `"full"`.
///
/// Every mode writes the capture when the step runs; the mode decides how long
/// the bytes live and whether the store may re-encode them, never whether they
/// are produced.
///
/// - `False`: the bytes stop being garbage-collection roots once the producing
///   instance is superseded.
/// - `True` (default): the bytes are retained as a saved artifact.
/// - `Full`: as `True`, and the object's only permitted base is recorded as
///   the empty object in the CAS, so the maintenance optimizer never stores it
///   as a delta against another blob. It may still serve as another object's
///   delta base.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SaveMode {
    /// Drop the bytes once the producing instance is superseded.
    False,
    /// Retain the bytes as a saved artifact.
    #[default]
    True,
    /// Retain the bytes and never re-encode the object as a delta.
    Full,
}

impl Serialize for SaveMode {
    /// Writes a boolean, or `"full"`, so a document keeps the shape the user
    /// wrote and the legacy `"false"`/`"true"` strings never reappear.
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

impl<'de> Deserialize<'de> for SaveMode {
    /// Decodes a boolean or `"full"`.
    ///
    /// The legacy string spellings are refused rather than reinterpreted: the
    /// v10 → v11 migration rewrites them, so one surviving here is a document
    /// this build must not read as if it had been migrated.
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use std::fmt;

        use serde::de::{self, Unexpected, Visitor};

        /// Visitor accepting the two wire shapes of one save mode.
        struct SaveModeVisitor;

        impl Visitor<'_> for SaveModeVisitor {
            type Value = SaveMode;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a boolean or \"full\"")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(if value { SaveMode::True } else { SaveMode::False })
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value == "full" {
                    Ok(SaveMode::Full)
                } else {
                    Err(de::Error::invalid_value(Unexpected::Str(value), &self))
                }
            }
        }

        deserializer.deserialize_any(SaveModeVisitor)
    }
}

// (save/allow_empty defaults live on OutputCaptureSpec as Resolved values.)

/// Input binding: a single string or an array of strings.
///
/// Used in `default_inputs` to support both scalar and list defaults.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum InputBinding {
    /// Single string value.
    String(String),
    /// Array of string values (JSON-encoded for template splat resolution).
    Vec(Vec<String>),
}

impl Default for InputBinding {
    fn default() -> Self {
        Self::String(String::new())
    }
}

impl From<String> for InputBinding {
    fn from(s: String) -> Self {
        Self::String(s)
    }
}

impl From<&str> for InputBinding {
    fn from(s: &str) -> Self {
        Self::String(s.to_owned())
    }
}

impl From<Vec<String>> for InputBinding {
    fn from(v: Vec<String>) -> Self {
        Self::Vec(v)
    }
}

/// Capture kind for a step output.
///
/// The token is the kind and the kind is the layout: folder-style captures
/// encode whether the topmost folder is included in the token itself. Parsing
/// splits on the first `:` and rejoins the remainder, so a pattern or path that
/// contains `:` survives intact. Unknown prefixes and empty remainders are
/// rejected with the offending token named.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CaptureKind {
    /// Capture the child process's standard output stream.
    Stdout,
    /// Capture the child process's standard error stream.
    Stderr,
    /// Capture the child process's exit code as text.
    ProcessCode,
    /// Capture bytes from one sandbox file at `<path>`.
    File(String),
    /// Capture bytes from the single sandbox file matching `<pattern>`.
    FileRegex(String),
    /// Zip everything under `<path>`, with member paths relative to the sandbox root.
    Folder(String),
    /// Zip everything under `<path>`, with member paths relative to `<path>`.
    FolderFlat(String),
    /// Zip the matching folder, with member paths relative to the sandbox root.
    FolderRegex(String),
    /// Zip the matching folder, with member paths relative to that folder.
    FolderFlatRegex(String),
}

impl CaptureKind {
    /// Parses one capture token into a [`CaptureKind`].
    ///
    /// # Errors
    ///
    /// Returns an error naming the token when the prefix is unknown or the
    /// remainder after the first `:` is empty for a kind that requires one.
    pub fn parse_token(token: &str) -> Result<Self, String> {
        match token {
            "stdout" => Ok(Self::Stdout),
            "stderr" => Ok(Self::Stderr),
            "process_code" => Ok(Self::ProcessCode),
            _ => {
                let Some((prefix, remainder)) = token.split_once(':') else {
                    return Err(format!("unknown capture token '{token}'"));
                };
                if remainder.is_empty() {
                    return Err(format!(
                        "capture token '{token}' has an empty remainder after '{prefix}:'"
                    ));
                }
                let subject = format!("capture token '{token}'");
                match prefix {
                    "file" => {
                        validate_sandbox_relative_path(remainder, &subject)?;
                        Ok(Self::File(remainder.to_string()))
                    }
                    "file_regex" => Ok(Self::FileRegex(remainder.to_string())),
                    "folder" => {
                        validate_sandbox_relative_path(remainder, &subject)?;
                        Ok(Self::Folder(remainder.to_string()))
                    }
                    "folder_flat" => {
                        validate_sandbox_relative_path(remainder, &subject)?;
                        Ok(Self::FolderFlat(remainder.to_string()))
                    }
                    "folder_regex" => Ok(Self::FolderRegex(remainder.to_string())),
                    "folder_flat_regex" => Ok(Self::FolderFlatRegex(remainder.to_string())),
                    _ => Err(format!("unknown capture token '{token}'")),
                }
            }
        }
    }

    /// Renders this capture kind back to its token form.
    #[must_use]
    pub fn to_token(&self) -> String {
        match self {
            Self::Stdout => "stdout".to_string(),
            Self::Stderr => "stderr".to_string(),
            Self::ProcessCode => "process_code".to_string(),
            Self::File(path) => format!("file:{path}"),
            Self::FileRegex(pattern) => format!("file_regex:{pattern}"),
            Self::Folder(path) => format!("folder:{path}"),
            Self::FolderFlat(path) => format!("folder_flat:{path}"),
            Self::FolderRegex(pattern) => format!("folder_regex:{pattern}"),
            Self::FolderFlatRegex(pattern) => format!("folder_flat_regex:{pattern}"),
        }
    }

    /// Returns whether the capture reads a folder family.
    ///
    /// Folder-family captures may legitimately match nothing depending on what a
    /// tool produced; file captures either read one file or read none.
    #[must_use]
    pub const fn is_folder_family(&self) -> bool {
        matches!(
            self,
            Self::Folder(_) | Self::FolderFlat(_) | Self::FolderRegex(_) | Self::FolderFlatRegex(_)
        )
    }

    /// Returns the path/pattern remainder for kinds that carry one.
    #[must_use]
    pub fn remainder(&self) -> Option<&str> {
        match self {
            Self::Stdout | Self::Stderr | Self::ProcessCode => None,
            Self::File(value)
            | Self::FileRegex(value)
            | Self::Folder(value)
            | Self::FolderFlat(value)
            | Self::FolderRegex(value)
            | Self::FolderFlatRegex(value) => Some(value),
        }
    }
}

/// Validates that a sandbox-relative path stays inside the sandbox.
///
/// Refuses an empty path, an absolute path, a drive or UNC prefix, any `..`
/// component, and a backslash separator. A leading `./` and a trailing `/`
/// are ordinary spellings and stay accepted.
///
/// `subject` names the token or selector being validated and is included in
/// the error so callers can report which input broke which rule.
///
/// # Errors
///
/// Returns an error naming `subject` and the broken rule when `path` is not a
/// sandbox-relative path.
pub(crate) fn validate_sandbox_relative_path(path: &str, subject: &str) -> Result<(), String> {
    if path.is_empty() {
        return Err(format!("{subject} must not be an empty path"));
    }
    if path.contains('\\') {
        return Err(format!("{subject} must not contain a backslash separator"));
    }
    if path.starts_with("//")
        || path
            .as_bytes()
            .get(1)
            .is_some_and(|byte| *byte == b':' && path.as_bytes()[0].is_ascii_alphabetic())
    {
        return Err(format!("{subject} must not contain a drive or UNC prefix"));
    }
    if std::path::Path::new(path).is_absolute() {
        return Err(format!("{subject} must not be an absolute path"));
    }
    for component in std::path::Path::new(path).components() {
        match component {
            std::path::Component::ParentDir => {
                return Err(format!("{subject} must not contain a '..' component"));
            }
            std::path::Component::Prefix(_) | std::path::Component::RootDir => {
                return Err(format!("{subject} must not be an absolute path"));
            }
            std::path::Component::CurDir | std::path::Component::Normal(_) => {}
        }
    }
    Ok(())
}

impl std::fmt::Display for CaptureKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_token())
    }
}

impl std::str::FromStr for CaptureKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_token(s)
    }
}

impl Serialize for CaptureKind {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.to_token())
    }
}

impl<'de> Deserialize<'de> for CaptureKind {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let token = String::deserialize(deserializer)?;
        Self::parse_token(&token).map_err(serde::de::Error::custom)
    }
}

/// Capture/output spec for a step.
///
/// Describes how output bytes are captured from a tool execution via a parsed
/// [`CaptureKind`] token plus persistence/tolerance settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputCaptureSpec {
    /// Logical output name.
    pub name: String,
    /// Parsed capture source selector.
    pub capture: CaptureKind,
    /// The persistence intent this record carries: a boolean, or `"full"`.
    ///
    /// It decides retention and encoding, not capture: every capture is written
    /// to the CAS whatever this says, and no reader consults it to decide what a
    /// step may reuse or materialize. `False` keeps the bytes only while the
    /// producing instance is reachable, so the conductor's GC reclaims them once
    /// that instance is superseded. `Full` records the empty object as the
    /// object's only permitted base, so the optimizer never stores it as a delta
    /// against another blob.
    ///
    /// This is the one field a step may set on a name its tool already
    /// declares: the tool owns the capture itself (selector and `allow_empty`)
    /// and the step owns only whether the bytes are kept. Persistence is a
    /// decision about the store, not about what the work produces.
    #[serde(
        default = "default_save_mode_resolved",
        skip_serializing_if = "is_save_mode_true_resolved"
    )]
    pub save: mediapm_utils::Value::Resolved<SaveMode>,
    /// Whether an empty capture result (e.g. missing file) is acceptable.
    /// When `true`, an empty result is stored as empty bytes instead of
    /// silently skipping the output.
    #[serde(
        default = "default_allow_empty_resolved",
        skip_serializing_if = "is_allow_empty_default_resolved"
    )]
    pub allow_empty: mediapm_utils::Value::Resolved<bool>,
}

fn default_save_mode_resolved() -> mediapm_utils::Value::Resolved<SaveMode> {
    mediapm_utils::Value::Resolved::Default(SaveMode::True)
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if invokes the predicate with &T"
)]
fn is_save_mode_true_resolved(v: &mediapm_utils::Value::Resolved<SaveMode>) -> bool {
    matches!(v, mediapm_utils::Value::Resolved::Default(SaveMode::True))
}

fn default_allow_empty_resolved() -> mediapm_utils::Value::Resolved<bool> {
    mediapm_utils::Value::Resolved::Default(false)
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if invokes the predicate with &T"
)]
fn is_allow_empty_default_resolved(v: &mediapm_utils::Value::Resolved<bool>) -> bool {
    matches!(v, mediapm_utils::Value::Resolved::Default(false))
}

impl Default for OutputCaptureSpec {
    fn default() -> Self {
        Self {
            name: String::new(),
            capture: CaptureKind::Stdout,
            save: default_save_mode_resolved(),
            allow_empty: default_allow_empty_resolved(),
        }
    }
}

/// How a step obtains the payload of the tool it executes.
///
/// The payload itself is named by [`ToolRuntime::content_map`]. This enum
/// decides what a step does with that payload: run the command under the
/// provisioned directory, link that directory into the step sandbox, or write a
/// copy of the content map into the sandbox.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadStaging {
    /// Run the command under the provisioned payload directory, so nothing is
    /// written into the step sandbox for the tool. Requires a provisioned
    /// payload directory.
    #[default]
    InPlace,
    /// Link the provisioned payload tree into the step sandbox, so the files
    /// share the provisioned inodes. Requires a provisioned payload directory,
    /// and the tree it links is the one the content map names: an entry the
    /// directory does not hold is refused before the link pass rather than left
    /// missing from the sandbox.
    ///
    /// A file the filesystem refuses to link — a payload directory and a sandbox
    /// on different volumes — is copied instead of failing the step, so this
    /// strategy always produces the tree; the copy costs the bytes the link
    /// would have shared.
    HardLink,
    /// Write a copy of the content map into the step sandbox, unpacking
    /// archives as the content map declares. Needs no payload directory.
    Copy,
}

impl PayloadStaging {
    /// Returns the strategy's persisted name, which is the name the Nickel
    /// contract uses.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InPlace => "in_place",
            Self::HardLink => "hard_link",
            Self::Copy => "copy",
        }
    }
}

/// How a document asks for a tool's payload to be staged.
///
/// This is the *choice* a document states; [`PayloadStaging`] is the *resolved*
/// strategy a step executes. [`Self::Inherit`] means the tool takes the
/// document's default — [`RuntimeConductorProvisionedToolsConfig::payload_staging_strategy`] — and the
/// other three state a strategy outright. The distinction cannot outlive the
/// document boundary: [`Self::resolve`] turns a choice into a concrete
/// [`PayloadStaging`] while the document is read, so nothing downstream of the
/// document — a step worker in particular — can hold an unresolved strategy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigPayloadStaging {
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

impl ConfigPayloadStaging {
    /// Returns the choice's persisted name, which is the name the Nickel
    /// contract uses.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Inherit => "inherit",
            Self::InPlace => "in_place",
            Self::HardLink => "hard_link",
            Self::Copy => "copy",
        }
    }

    /// Resolves this choice against the default the document states.
    ///
    /// [`Self::Inherit`] answers the default and every other variant answers
    /// itself, so the result is always a strategy the executor can run.
    #[must_use]
    pub const fn resolve(self, document_default: PayloadStaging) -> PayloadStaging {
        match self {
            Self::Inherit => document_default,
            Self::InPlace => PayloadStaging::InPlace,
            Self::HardLink => PayloadStaging::HardLink,
            Self::Copy => PayloadStaging::Copy,
        }
    }
}

/// Default maximum retries for a tool after the first failed attempt.
///
/// Three is the documented default: enough to ride out a transient failure
/// without making a broken step expensive to notice.
pub const DEFAULT_TOOL_MAX_RETRIES: usize = 3;

/// Runtime configuration for a tool (replaces the old separate `tool_configs`
/// map in the V1 schema).
///
/// The `runtime` property on a tool holds fields that must NOT be part of the
/// tool-call-instance identity computation.  Changes to runtime fields affect
/// scheduling and sandbox materialization but do not invalidate cached outputs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolRuntime {
    /// Content map: relative path → CAS hash or inline base64 payload.
    ///
    /// Keys ending with `/` designate directory extraction targets (ZIP
    /// payload).  Key `./` unpacks into the sandbox root.  Runtime rejects
    /// conflicts where two entries would write the same file path.
    #[serde(default = "default_tool_content_map_resolved")]
    pub content_map: mediapm_utils::Value::Resolved<BTreeMap<String, String>>,
    /// Explicit purity override for this tool.
    ///
    /// `None` means "use the kind default": builtin tools resolve to the
    /// registry's declared purity/impurity, executable tools resolve to pure.
    /// An explicit value wins. `Some(true)` forces pure, `Some(false)` forces
    /// impure. Resolution happens before identity derivation so
    /// retries/provenance see the resolved value; keeping `None` distinct from
    /// `Some(false)` preserves "absent" in serialized documents.
    #[serde(default = "default_tool_pure_resolved")]
    pub pure: mediapm_utils::Value::Resolved<Option<bool>>,
    /// Environment variable names to inherit from the host process.
    ///
    /// These are resolved at `to_unified()` time against the current host
    /// environment and merged with runtime-wide inherited env vars. They are not
    /// the last word on a tool's environment: a literal of the same key in the
    /// kind's `env_vars` is folded after them and wins.
    #[serde(default = "default_tool_inherited_env_vars_resolved")]
    pub inherited_env_vars: mediapm_utils::Value::Resolved<Vec<String>>,
    /// Maximum concurrent calls allowed for this tool.
    ///
    /// `None` means unlimited, which is also the default. A document that wants a
    /// cap states a positive count; `0` is refused at load rather than silently
    /// meaning unlimited, because the two are different intents.
    #[serde(default = "default_tool_max_concurrent_calls")]
    pub max_concurrent_calls: mediapm_utils::Value::Resolved<Option<usize>>,
    /// Maximum retry attempts for this tool after the first failed attempt.
    #[serde(default = "default_tool_max_retries")]
    pub max_retries: mediapm_utils::Value::Resolved<usize>,
    /// How this tool asks for its payload to be staged.
    ///
    /// The default is [`ConfigPayloadStaging::Inherit`], which takes
    /// [`RuntimeConductorProvisionedToolsConfig::payload_staging_strategy`]; a document that states no
    /// default there stages in place. `in_place` and `hard_link` both read the
    /// provisioned payload directory, which is derived from the tools root and
    /// the conductor tool id at use time; a document that carries a content map
    /// and asks for one of them fails validation at load when that directory is
    /// not usable, rather than silently copying.
    #[serde(default = "default_tool_payload_staging")]
    pub payload_staging: mediapm_utils::Value::Resolved<ConfigPayloadStaging>,
}

fn default_tool_content_map_resolved() -> mediapm_utils::Value::Resolved<BTreeMap<String, String>> {
    mediapm_utils::Value::Resolved::Default(BTreeMap::new())
}

fn default_tool_pure_resolved() -> mediapm_utils::Value::Resolved<Option<bool>> {
    mediapm_utils::Value::Resolved::Default(None)
}

fn default_tool_inherited_env_vars_resolved() -> mediapm_utils::Value::Resolved<Vec<String>> {
    mediapm_utils::Value::Resolved::Default(Vec::new())
}

const fn default_tool_max_retries() -> mediapm_utils::Value::Resolved<usize> {
    mediapm_utils::Value::Resolved::Default(DEFAULT_TOOL_MAX_RETRIES)
}

const fn default_tool_max_concurrent_calls() -> mediapm_utils::Value::Resolved<Option<usize>> {
    mediapm_utils::Value::Resolved::Default(None)
}

const fn default_tool_payload_staging() -> mediapm_utils::Value::Resolved<ConfigPayloadStaging> {
    mediapm_utils::Value::Resolved::Default(ConfigPayloadStaging::Inherit)
}

impl Default for ToolRuntime {
    fn default() -> Self {
        Self {
            content_map: default_tool_content_map_resolved(),
            pure: default_tool_pure_resolved(),
            inherited_env_vars: default_tool_inherited_env_vars_resolved(),
            max_concurrent_calls: default_tool_max_concurrent_calls(),
            // Three retries is the documented default and the only reason this is
            // hand-written: a derived `Default` would say zero and quietly make
            // the default dead.
            max_retries: default_tool_max_retries(),
            payload_staging: default_tool_payload_staging(),
        }
    }
}

/// Platform-grouped inherited environment-variable names (S-D3).
///
/// Keys are closed to the three supported platforms (`windows`, `linux`,
/// `macos`), mirroring the v2 Nickel `PlatformInheritedEnvVarsV2` contract.
/// Unknown platform keys are rejected at the serde boundary and env var
/// names must be non-empty. An absent platform field resolves to that
/// platform's default list; an explicitly stated empty array means the tool
/// inherits no names from that platform.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PlatformInheritedEnvVars {
    /// Variable names inherited on Windows.
    #[serde(
        default = "default_windows_platform_inherited_env_vars_resolved",
        skip_serializing_if = "is_platform_env_list_default_resolved"
    )]
    pub windows: mediapm_utils::Value::Resolved<Vec<String>>,
    /// Variable names inherited on Linux.
    #[serde(
        default = "default_linux_platform_inherited_env_vars_resolved",
        skip_serializing_if = "is_platform_env_list_default_resolved"
    )]
    pub linux: mediapm_utils::Value::Resolved<Vec<String>>,
    /// Variable names inherited on macOS.
    #[serde(
        default = "default_macos_platform_inherited_env_vars_resolved",
        skip_serializing_if = "is_platform_env_list_default_resolved"
    )]
    pub macos: mediapm_utils::Value::Resolved<Vec<String>>,
}

impl<'de> Deserialize<'de> for PlatformInheritedEnvVars {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Repr {
            #[serde(default = "default_windows_platform_inherited_env_vars_resolved")]
            windows: mediapm_utils::Value::Resolved<Vec<String>>,
            #[serde(default = "default_linux_platform_inherited_env_vars_resolved")]
            linux: mediapm_utils::Value::Resolved<Vec<String>>,
            #[serde(default = "default_macos_platform_inherited_env_vars_resolved")]
            macos: mediapm_utils::Value::Resolved<Vec<String>>,
        }

        let repr = Repr::deserialize(deserializer)?;
        for (name, value) in [
            ("windows", &repr.windows),
            ("linux", &repr.linux),
            ("macos", &repr.macos),
        ] {
            if let Some(empty) = value.value().iter().find(|n| n.is_empty()) {
                return Err(serde::de::Error::custom(format!(
                    "environment variable names must be non-empty (found empty name {empty:?} in {name})"
                )));
            }
        }
        Ok(Self { windows: repr.windows, linux: repr.linux, macos: repr.macos })
    }
}

fn default_windows_platform_inherited_env_vars_resolved()
-> mediapm_utils::Value::Resolved<Vec<String>> {
    mediapm_utils::Value::Resolved::Default(default_windows_platform_inherited_env_var_names())
}

fn default_linux_platform_inherited_env_vars_resolved()
-> mediapm_utils::Value::Resolved<Vec<String>> {
    mediapm_utils::Value::Resolved::Default(default_linux_platform_inherited_env_var_names())
}

fn default_macos_platform_inherited_env_vars_resolved()
-> mediapm_utils::Value::Resolved<Vec<String>> {
    mediapm_utils::Value::Resolved::Default(default_macos_platform_inherited_env_var_names())
}

fn is_platform_env_list_default_resolved(
    v: &mediapm_utils::Value::Resolved<Vec<String>>,
) -> bool {
    matches!(v, mediapm_utils::Value::Resolved::Default(_))
}

impl Default for PlatformInheritedEnvVars {
    fn default() -> Self {
        Self {
            windows: default_windows_platform_inherited_env_vars_resolved(),
            linux: default_linux_platform_inherited_env_vars_resolved(),
            macos: default_macos_platform_inherited_env_vars_resolved(),
        }
    }
}

/// Returns the default inherited environment-variable names for Windows.
#[must_use]
pub fn default_windows_platform_inherited_env_var_names() -> Vec<String> {
    WINDOWS_PLATFORM_INHERITED_ENV_VAR_NAMES.iter().map(|&name| name.to_string()).collect()
}

/// Returns the default inherited environment-variable names for Linux.
#[must_use]
pub fn default_linux_platform_inherited_env_var_names() -> Vec<String> {
    LINUX_PLATFORM_INHERITED_ENV_VAR_NAMES.iter().map(|&name| name.to_string()).collect()
}

/// Returns the default inherited environment-variable names for macOS.
#[must_use]
pub fn default_macos_platform_inherited_env_var_names() -> Vec<String> {
    MACOS_PLATFORM_INHERITED_ENV_VAR_NAMES.iter().map(|&name| name.to_string()).collect()
}

impl PlatformInheritedEnvVars {
    /// Returns `true` when no platform has configured env var names.
    ///
    /// This is the explicitly-empty state and is no longer the default: an
    /// absent field resolves to the platform defaults instead.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.windows.value().is_empty()
            && self.linux.value().is_empty()
            && self.macos.value().is_empty()
    }

    /// Returns the env var names configured for `platform` (`"windows"`,
    /// `"linux"`, or `"macos"`), or `None` for any other platform string.
    #[must_use]
    pub fn env_names_for(&self, platform: &str) -> Option<&Vec<String>> {
        match platform {
            "windows" => Some(self.windows.value()),
            "linux" => Some(self.linux.value()),
            "macos" => Some(self.macos.value()),
            _ => None,
        }
    }
}

/// Deserializes a tool's literal environment map, rejecting a name a child
/// process cannot be handed unambiguously.
///
/// An empty name reaches `Command::env` as a junk `=value` entry, a `=` splits
/// the name a second time on Windows, and a NUL fails the spawn with an error
/// that names no document key. All three are refused here, where the error can
/// still name the tool's field, rather than at the spawn site.
fn deserialize_env_var_map<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;

    let map = BTreeMap::<String, String>::deserialize(deserializer)?;
    for name in map.keys() {
        if name.is_empty() {
            return Err(D::Error::custom(
                "environment variable names must be non-empty (found an empty name)",
            ));
        }
        if name.contains('=') {
            return Err(D::Error::custom(format!(
                "environment variable name {name:?} must not contain '=', which separates a name \
                 from its value in a child's environment"
            )));
        }
        if name.contains('\0') {
            return Err(D::Error::custom(format!(
                "environment variable name {name:?} must not contain a NUL"
            )));
        }
    }
    Ok(map)
}

/// Platform environment configuration for the conductor runtime.
///
/// Groups the platform-keyed inherited env var names under a single
/// sub-record so the top-level [`ConductorRuntimeConfig`] stays flat for
/// scalar flags while platform-specific data is namespaced.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimePlatformEnvConfig {
    /// Platform-keyed inherited env var names.
    ///
    /// Keys are closed to `windows`/`linux`/`macos`; each value lists
    /// environment variable *names* to inherit from the host process.  These
    /// are resolved at `to_unified()` time against the current platform.
    /// Absent from the wire means "use platform defaults"; the resolved
    /// config always carries the effective lists.
    #[serde(default = "default_platform_inherited_env_vars_resolved")]
    pub platform_inherited_env_vars: mediapm_utils::Value::Resolved<PlatformInheritedEnvVars>,
}

fn default_platform_inherited_env_vars_resolved()
-> mediapm_utils::Value::Resolved<PlatformInheritedEnvVars> {
    mediapm_utils::Value::Resolved::Default(PlatformInheritedEnvVars::default())
}

impl Default for RuntimePlatformEnvConfig {
    fn default() -> Self {
        Self { platform_inherited_env_vars: default_platform_inherited_env_vars_resolved() }
    }
}

/// Conductor-owned secret policy for instance-key derivation.
///
/// This carries only policy booleans: the secret bytes live beside the state
/// file and never enter a config document. Each field carries default/explicit
/// origin so user-document saves preserve omission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceKeySecretConfig {
    /// Whether keyed derivation is enabled.
    pub use_secret: mediapm_utils::Value::Resolved<bool>,
    /// Whether generated-format and entropy checks apply.
    pub require_generated_format: mediapm_utils::Value::Resolved<bool>,
}

impl Default for InstanceKeySecretConfig {
    fn default() -> Self {
        Self {
            use_secret: mediapm_utils::Value::Resolved::Default(true),
            require_generated_format: mediapm_utils::Value::Resolved::Default(true),
        }
    }
}

/// Verify-on-read policy for CAS-backed reads.
///
/// Each field is one CAS trigger strategy: `always` and `modified` are plain
/// switches, and `sample`/`stale` carry their parameter when enabled.
/// Strategies are independent and OR together, so a read is verified when any
/// enabled strategy asks for it. Every strategy disabled is a valid policy: it
/// turns verification off.
///
/// Per-strategy origin is preserved so an omitted key inside a stated object
/// stays omitted on save, while an explicitly stated key keeps its origin even
/// when it equals the default.
#[derive(Debug, Clone, Copy, Eq)]
pub struct VerifyOnReadConfig {
    /// Verify every read.
    pub always: mediapm_utils::Value::Resolved<bool>,
    /// Verify a read whose artifact changed since it was last recorded.
    pub modified: mediapm_utils::Value::Resolved<bool>,
    /// Verify a sampled fraction of reads, when enabled.
    pub sample: mediapm_utils::Value::Resolved<Option<SampleVerifyConfig>>,
    /// Verify a read of an artifact older than the timeout, when enabled.
    pub stale: mediapm_utils::Value::Resolved<Option<StaleVerifyConfig>>,
}

impl PartialEq for VerifyOnReadConfig {
    fn eq(&self, other: &Self) -> bool {
        self.always.value() == other.always.value()
            && self.modified.value() == other.modified.value()
            && self.sample.value() == other.sample.value()
            && self.stale.value() == other.stale.value()
    }
}

/// Parameters of the sampled verify-on-read strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SampleVerifyConfig {
    /// One read in `denominator` is verified.
    pub denominator: u32,
}

impl Default for SampleVerifyConfig {
    fn default() -> Self {
        Self { denominator: crate::defaults::DEFAULT_VERIFY_SAMPLE_DENOMINATOR }
    }
}

/// Parameters of the stale verify-on-read strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaleVerifyConfig {
    /// A read is verified when the artifact's age exceeds this many seconds.
    pub timeout_seconds: u64,
}

impl Default for StaleVerifyConfig {
    fn default() -> Self {
        Self { timeout_seconds: crate::defaults::DEFAULT_VERIFY_STALE_TIMEOUT_SECONDS }
    }
}

impl Default for VerifyOnReadConfig {
    fn default() -> Self {
        Self {
            always: mediapm_utils::Value::Resolved::Default(false),
            modified: mediapm_utils::Value::Resolved::Default(true),
            sample: mediapm_utils::Value::Resolved::Default(Some(SampleVerifyConfig::default())),
            stale: mediapm_utils::Value::Resolved::Default(Some(StaleVerifyConfig::default())),
        }
    }
}

impl VerifyOnReadConfig {
    /// Every strategy disabled: verification is off.
    pub const DISABLED: Self = Self {
        always: mediapm_utils::Value::Resolved::Explicit(false),
        modified: mediapm_utils::Value::Resolved::Explicit(false),
        sample: mediapm_utils::Value::Resolved::Explicit(None),
        stale: mediapm_utils::Value::Resolved::Explicit(None),
    };

    pub(crate) fn explicit_default() -> Self {
        Self {
            always: mediapm_utils::Value::Resolved::Explicit(false),
            modified: mediapm_utils::Value::Resolved::Explicit(true),
            sample: mediapm_utils::Value::Resolved::Explicit(Some(SampleVerifyConfig::default())),
            stale: mediapm_utils::Value::Resolved::Explicit(Some(StaleVerifyConfig::default())),
        }
    }

    /// Marks every strategy as explicitly stated, preserving each value.
    #[doc(hidden)]
    pub fn explicitized(self) -> Self {
        Self {
            always: mediapm_utils::Value::Resolved::Explicit(*self.always.value()),
            modified: mediapm_utils::Value::Resolved::Explicit(*self.modified.value()),
            sample: mediapm_utils::Value::Resolved::Explicit(*self.sample.value()),
            stale: mediapm_utils::Value::Resolved::Explicit(*self.stale.value()),
        }
    }

    /// Maps the policy to the CAS trigger strategies it enables.
    ///
    /// The result is the OR of the enabled strategies: the CAS verifies a read
    /// when any returned strategy matches.
    #[must_use]
    pub fn to_verify_strategies(self) -> Vec<mediapm_cas::VerifyTriggerStrategy> {
        use mediapm_cas::VerifyTriggerStrategy;

        let mut strategies = Vec::new();
        if *self.always.value() {
            strategies.push(VerifyTriggerStrategy::Always);
        }
        if *self.modified.value() {
            strategies.push(VerifyTriggerStrategy::Modified);
        }
        if let Some(sample) = self.sample.value() {
            strategies.push(VerifyTriggerStrategy::Sample { denominator: sample.denominator });
        }
        if let Some(stale) = self.stale.value() {
            strategies.push(VerifyTriggerStrategy::Stale {
                timeout: std::time::Duration::from_secs(stale.timeout_seconds),
            });
        }
        strategies
    }

    /// Reads the documented wire forms: `false`, `true`, or a strategy object.
    ///
    /// A strategy object is partial: omitted strategies keep the default.
    /// `always`/`modified` accept only a boolean or an empty object, while
    /// `sample`/`stale` state their parameter in object form.
    fn from_wire_value(value: &serde_json::Value) -> Result<Self, String> {
        match value {
            serde_json::Value::Bool(false) => Ok(Self::DISABLED),
            serde_json::Value::Bool(true) => Ok(Self::explicit_default()),
            serde_json::Value::Object(map) => {
                let mut config = Self::default();
                for (name, stated) in map {
                    match name.as_str() {
                        "always" => {
                            config.always = mediapm_utils::Value::Resolved::Explicit(
                                parse_parameterless_verify_strategy("always", stated)?,
                            );
                        }
                        "modified" => {
                            config.modified = mediapm_utils::Value::Resolved::Explicit(
                                parse_parameterless_verify_strategy("modified", stated)?,
                            );
                        }
                        "sample" => {
                            config.sample = mediapm_utils::Value::Resolved::Explicit(
                                parse_sample_verify_strategy(stated)?,
                            );
                        }
                        "stale" => {
                            config.stale = mediapm_utils::Value::Resolved::Explicit(
                                parse_stale_verify_strategy(stated)?,
                            );
                        }
                        other => {
                            return Err(format!(
                                "verify_on_read has no strategy {other:?}; expected always, \
                                 modified, sample, or stale"
                            ));
                        }
                    }
                }
                Ok(config)
            }
            other => Err(format!(
                "verify_on_read must be false, true, or an object of strategies, not {other}"
            )),
        }
    }
}

/// Reads one parameter-free strategy: a boolean, or `{}` for enabled.
fn parse_parameterless_verify_strategy(
    name: &str,
    value: &serde_json::Value,
) -> Result<bool, String> {
    match value {
        serde_json::Value::Bool(enabled) => Ok(*enabled),
        serde_json::Value::Object(map) if map.is_empty() => Ok(true),
        serde_json::Value::Object(_) => Err(format!(
            "verify_on_read.{name} takes no parameters: use a boolean or an empty object"
        )),
        other => {
            Err(format!("verify_on_read.{name} must be a boolean or an empty object, not {other}"))
        }
    }
}

/// Reads the sampled strategy: `false`, `true`, or `{ denominator }`.
fn parse_sample_verify_strategy(
    value: &serde_json::Value,
) -> Result<Option<SampleVerifyConfig>, String> {
    match value {
        serde_json::Value::Bool(false) => Ok(None),
        serde_json::Value::Bool(true) => Ok(Some(SampleVerifyConfig::default())),
        serde_json::Value::Object(map) => {
            if let Some(key) = map.keys().find(|key| key.as_str() != "denominator") {
                return Err(format!(
                    "verify_on_read.sample has no parameter {key:?}; only denominator is accepted"
                ));
            }
            let raw = map.get("denominator").ok_or_else(|| {
                "verify_on_read.sample states an object, so it must state denominator".to_string()
            })?;
            let denominator = wire_integer(raw).ok_or_else(|| {
                format!("verify_on_read.sample.denominator must be an integer, not {raw}")
            })?;
            if denominator == 0 {
                return Err("verify_on_read.sample.denominator must be at least 1".to_string());
            }
            let denominator = u32::try_from(denominator).map_err(|_| {
                format!(
                    "verify_on_read.sample.denominator {denominator} exceeds u32::MAX ({})",
                    u32::MAX
                )
            })?;
            Ok(Some(SampleVerifyConfig { denominator }))
        }
        other => Err(format!("verify_on_read.sample must be a boolean or an object, not {other}")),
    }
}

/// Reads the stale strategy: `false`, `true`, or `{ timeout_seconds }`.
fn parse_stale_verify_strategy(
    value: &serde_json::Value,
) -> Result<Option<StaleVerifyConfig>, String> {
    match value {
        serde_json::Value::Bool(false) => Ok(None),
        serde_json::Value::Bool(true) => Ok(Some(StaleVerifyConfig::default())),
        serde_json::Value::Object(map) => {
            if let Some(key) = map.keys().find(|key| key.as_str() != "timeout_seconds") {
                return Err(format!(
                    "verify_on_read.stale has no parameter {key:?}; only timeout_seconds is \
                     accepted"
                ));
            }
            let raw = map.get("timeout_seconds").ok_or_else(|| {
                "verify_on_read.stale states an object, so it must state timeout_seconds"
                    .to_string()
            })?;
            let timeout_seconds = wire_integer(raw).ok_or_else(|| {
                format!("verify_on_read.stale.timeout_seconds must be an integer, not {raw}")
            })?;
            if timeout_seconds == 0 {
                return Err("verify_on_read.stale.timeout_seconds must be at least 1".to_string());
            }
            Ok(Some(StaleVerifyConfig { timeout_seconds }))
        }
        other => Err(format!("verify_on_read.stale must be a boolean or an object, not {other}")),
    }
}

/// Reads a non-negative whole number from a Nickel-exported JSON value.
///
/// Nickel exports every number as a float, so an integer arrives as `7.0`;
/// `serde_json::Value::as_u64` would refuse it.
fn wire_integer(value: &serde_json::Value) -> Option<u64> {
    let number = value.as_f64()?;
    if !number.is_finite() || number.fract() != 0.0 || number < 0.0 {
        return None;
    }
    // The value is a whole non-negative float, so its decimal text is the
    // integer it spells; parsing refuses anything that does not fit `u64`
    // without a lossy cast.
    number.to_string().parse().ok()
}

impl<'de> Deserialize<'de> for VerifyOnReadConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = serde_json::Value::deserialize(deserializer)?;
        Self::from_wire_value(&raw).map_err(serde::de::Error::custom)
    }
}

impl Serialize for VerifyOnReadConfig {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        // Emit the expanded object form whenever any strategy is explicit so
        // generated docs and explicit user saves name every stated key.
        // Omitted (default) strategies are skipped, preserving user-doc origin.
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(None)?;
        if self.always.is_explicit() {
            map.serialize_entry("always", self.always.value())?;
        }
        if self.modified.is_explicit() {
            let v: serde_json::Value = if *self.modified.value() {
                serde_json::json!({})
            } else {
                serde_json::Value::Bool(false)
            };
            map.serialize_entry("modified", &v)?;
        }
        if self.sample.is_explicit() {
            let v: serde_json::Value = match self.sample.value() {
                Some(sample) => serde_json::json!({ "denominator": sample.denominator }),
                None => serde_json::Value::Bool(false),
            };
            map.serialize_entry("sample", &v)?;
        }
        if self.stale.is_explicit() {
            let v: serde_json::Value = match self.stale.value() {
                Some(stale) => serde_json::json!({ "timeout_seconds": stale.timeout_seconds }),
                None => serde_json::Value::Bool(false),
            };
            map.serialize_entry("stale", &v)?;
        }
        map.end()
    }
}

/// Policy for the conductor-owned step-output directory.
///
/// `enabled` decides whether a successful run's captured outputs are written,
/// and `retention_seconds` how long written run directories are kept: `None`
/// never expires them, and an absent field keeps the seven-day default.
///
/// This is boolean enablement, not [`SaveMode`] (`true | false | "full"`),
/// which applies to output-capture and `external_data` save settings.
/// Fields carry default/explicit origin so user-document saves preserve omission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StepOutputPolicy {
    /// Whether a successful run's captured outputs are written.
    pub enabled: mediapm_utils::Value::Resolved<bool>,
    /// Retention for written run directories, in seconds; `None` never expires.
    /// `Resolved::Default` means the field was absent; `Resolved::Explicit(None)`
    /// means explicit `null` (never expire).
    pub retention_seconds: mediapm_utils::Value::Resolved<Option<u64>>,
}

impl Default for StepOutputPolicy {
    fn default() -> Self {
        Self {
            enabled: mediapm_utils::Value::Resolved::Default(
                crate::defaults::DEFAULT_STEP_OUTPUTS_ENABLED,
            ),
            retention_seconds: mediapm_utils::Value::Resolved::Default(
                crate::defaults::default_step_output_retention_seconds(),
            ),
        }
    }
}

/// Conductor-owned provisioned-tool settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimeConductorProvisionedToolsConfig {
    /// How a step stages a tool's provisioned payload when the tool names no strategy of
    /// its own.
    pub payload_staging_strategy: mediapm_utils::Value::Resolved<PayloadStaging>,
    /// How long an unused provisioned tool entry survives, in seconds.
    pub ttl_seconds: mediapm_utils::Value::Resolved<u64>,
}

impl Default for RuntimeConductorProvisionedToolsConfig {
    fn default() -> Self {
        Self {
            payload_staging_strategy: mediapm_utils::Value::Resolved::Default(
                PayloadStaging::default(),
            ),
            ttl_seconds: mediapm_utils::Value::Resolved::Default(
                crate::defaults::DEFAULT_PROVISIONED_TOOL_TTL_SECONDS,
            ),
        }
    }
}

/// Conductor-owned runtime settings shared by conductor consumers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeConductorConfig {
    /// Platform environment configuration (inherited env var names).
    #[serde(default)]
    pub environment: RuntimePlatformEnvConfig,
    /// Policy for the conductor-owned instance-key secret.
    #[serde(default)]
    pub instance_key_secret: InstanceKeySecretConfig,
    /// How long an unreferenced instance survives, in seconds.
    #[serde(default = "default_instance_ttl_seconds_resolved")]
    pub instance_ttl_seconds: mediapm_utils::Value::Resolved<u64>,
    /// Interval between conductor maintenance passes, in seconds.
    #[serde(default = "default_conductor_maintenance_interval_seconds_resolved")]
    pub maintenance_interval_seconds: mediapm_utils::Value::Resolved<u64>,
    /// Provisioned-tool settings.
    #[serde(default)]
    pub provisioned_tools: RuntimeConductorProvisionedToolsConfig,
    /// Whether and how long captured step outputs are written.
    #[serde(default)]
    pub step_outputs: StepOutputPolicy,
}

fn default_instance_ttl_seconds_resolved() -> mediapm_utils::Value::Resolved<u64> {
    mediapm_utils::Value::Resolved::Default(crate::defaults::DEFAULT_INSTANCE_TTL_SECONDS)
}

fn default_conductor_maintenance_interval_seconds_resolved() -> mediapm_utils::Value::Resolved<u64>
{
    mediapm_utils::Value::Resolved::Default(
        crate::defaults::DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS,
    )
}

impl Default for RuntimeConductorConfig {
    fn default() -> Self {
        Self {
            environment: RuntimePlatformEnvConfig::default(),
            instance_key_secret: InstanceKeySecretConfig::default(),
            instance_ttl_seconds: default_instance_ttl_seconds_resolved(),
            maintenance_interval_seconds: default_conductor_maintenance_interval_seconds_resolved(),
            provisioned_tools: RuntimeConductorProvisionedToolsConfig::default(),
            step_outputs: StepOutputPolicy::default(),
        }
    }
}

/// Path settings shared by conductor consumers.
///
/// Each field carries default/explicit origin so user-document saves preserve
/// omission and explicit values keep their exact spelling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimePathsConfig {
    /// CAS store directory.
    pub cas_store_dir: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// Conductor-owned cache directory.
    pub conductor_cache_dir: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// User conductor config path.
    pub conductor_config_file: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// Conductor base directory.
    pub conductor_dir: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// Generated env example file path.
    pub conductor_env_example_file: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// User env file path.
    pub conductor_env_file: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// Generated gitignore file path.
    pub conductor_gitignore_file: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// Provisioned tools directory.
    pub conductor_provisioned_tools_dir: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// Conductor schema directory.
    pub conductor_schemas_dir: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// Conductor state config path.
    pub conductor_state_config_file: mediapm_utils::Value::Resolved<std::path::PathBuf>,
    /// Step-output directory.
    pub conductor_step_outputs_dir: mediapm_utils::Value::Resolved<std::path::PathBuf>,
}

impl Default for RuntimePathsConfig {
    fn default() -> Self {
        let p = || mediapm_utils::Value::Resolved::Default(std::path::PathBuf::new());
        Self {
            cas_store_dir: p(),
            conductor_cache_dir: p(),
            conductor_config_file: p(),
            conductor_dir: p(),
            conductor_env_example_file: p(),
            conductor_env_file: p(),
            conductor_gitignore_file: p(),
            conductor_provisioned_tools_dir: p(),
            conductor_schemas_dir: p(),
            conductor_state_config_file: p(),
            conductor_step_outputs_dir: p(),
        }
    }
}

/// CAS read-verification and maintenance settings shared by conductor consumers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimeCasConfig {
    /// How cache reads are verified.
    pub verify_on_read: mediapm_utils::Value::Resolved<VerifyOnReadConfig>,
    /// Interval between CAS maintenance passes, in seconds.
    pub maintenance_interval_seconds: mediapm_utils::Value::Resolved<u64>,
    /// TTL of the CAS reconstructed-bytes cache, in seconds.
    pub reconstructed_cache_ttl_seconds: mediapm_utils::Value::Resolved<u64>,
}

impl Default for RuntimeCasConfig {
    fn default() -> Self {
        Self {
            verify_on_read: mediapm_utils::Value::Resolved::Default(VerifyOnReadConfig::default()),
            maintenance_interval_seconds: mediapm_utils::Value::Resolved::Default(
                crate::defaults::DEFAULT_CAS_MAINTENANCE_INTERVAL_SECONDS,
            ),
            reconstructed_cache_ttl_seconds: mediapm_utils::Value::Resolved::Default(
                crate::defaults::DEFAULT_CAS_RECONSTRUCTED_CACHE_TTL_SECONDS,
            ),
        }
    }
}

/// Runtime configuration for the conductor itself (not per-tool).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConductorRuntimeConfig {
    /// CAS read-verification and maintenance settings.
    #[serde(default)]
    pub cas: RuntimeCasConfig,
    /// Conductor-owned runtime settings.
    #[serde(default)]
    pub conductor: RuntimeConductorConfig,
    /// Path settings.
    #[serde(default)]
    pub paths: RuntimePathsConfig,
}

impl ConductorRuntimeConfig {
    /// Maps the verify-on-read policy to CAS enum variants.
    #[must_use]
    pub fn to_verify_strategies(&self) -> Vec<mediapm_cas::VerifyTriggerStrategy> {
        self.cas.verify_on_read.value().to_verify_strategies()
    }
}

/// Kind of tool definition.
///
/// Only two kinds: builtin (built into conductor-builtins crates) or
/// executable (an external command).  Whether a tool is downloaded and cached
/// by conductor is orthogonal to its kind — that is controlled by the
/// runtime content map.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolKindSpec {
    /// Built-in tool known to conductor-builtins crates.
    Builtin {
        /// Versioned builtin identifier (e.g. "echo@v1").
        builtin_id: String,
    },
    /// External executable command (on PATH or with an absolute path).
    Executable {
        /// Executable command (path or name on PATH).
        command: Vec<String>,
        /// Environment variables for the process a step spawns, stated as literal values.
        ///
        /// These are the document's own statement about a name's value, so they
        /// outrank every other source of a tool's environment: an inherited name
        /// of the same key ([`ToolRuntime::inherited_env_vars`], which copies
        /// whatever the host holds) and a platform default both give way.
        ///
        /// An empty value means "inherit the host's value". It is resolved when
        /// the document is converted for a run, so the map then carries the
        /// host's value at that moment; a name the host does not define stays
        /// empty, which is the marker the spawn site reads as "leave it unset".
        ///
        /// Names are validated on decode: an empty name, or one carrying `=` or a
        /// NUL, is refused rather than handed to the child as an ambiguity.
        #[serde(
            default,
            skip_serializing_if = "BTreeMap::is_empty",
            deserialize_with = "deserialize_env_var_map"
        )]
        env_vars: BTreeMap<String, String>,
        /// Accepted exit codes (empty = any non-negative).
        #[serde(default)]
        success_codes: Vec<i32>,
    },
}

/// Specification for a tool.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolSpec {
    /// Tool kind (builtin, executable).
    pub kind: ToolKindSpec,
    /// Logical tool name (display-only).
    pub name: String,
    /// Human-readable tool version, absent when the document makes no claim.
    ///
    /// Merged and compared like `kind` and `name`, so a version declared in
    /// one document reaches every merged spec. `None` is the wire shape for
    /// an omitted Nickel `| optional` field; an empty string is not
    /// representable.
    #[serde(
        default = "default_tool_version_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub version: mediapm_utils::Value::Resolved<Option<String>>,
    /// Declared input specifications keyed by input name.
    #[serde(
        default = "default_tool_inputs_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub inputs: mediapm_utils::Value::Resolved<BTreeMap<String, ToolInputSpec>>,
    /// Default input values applied when workflow steps omit matching keys.
    #[serde(
        default = "default_tool_default_inputs_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub default_inputs: mediapm_utils::Value::Resolved<BTreeMap<String, InputBinding>>,
    /// Declared output specifications for this tool keyed by output name.
    #[serde(
        default = "default_tool_outputs_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub outputs: mediapm_utils::Value::Resolved<BTreeMap<String, OutputCaptureSpec>>,
    /// Runtime configuration (`content_map`, pure override, concurrency, retry, etc.).
    #[serde(
        default = "default_tool_runtime_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub runtime: mediapm_utils::Value::Resolved<ToolRuntime>,
}

fn default_tool_version_resolved() -> mediapm_utils::Value::Resolved<Option<String>> {
    mediapm_utils::Value::Resolved::defaulted(None)
}

fn default_tool_inputs_resolved() -> mediapm_utils::Value::Resolved<BTreeMap<String, ToolInputSpec>>
{
    mediapm_utils::Value::Resolved::defaulted(BTreeMap::new())
}

fn default_tool_default_inputs_resolved()
-> mediapm_utils::Value::Resolved<BTreeMap<String, InputBinding>> {
    mediapm_utils::Value::Resolved::defaulted(BTreeMap::new())
}

fn default_tool_outputs_resolved()
-> mediapm_utils::Value::Resolved<BTreeMap<String, OutputCaptureSpec>> {
    mediapm_utils::Value::Resolved::defaulted(BTreeMap::new())
}

fn default_tool_runtime_resolved() -> mediapm_utils::Value::Resolved<ToolRuntime> {
    mediapm_utils::Value::Resolved::defaulted(ToolRuntime::default())
}

impl Default for ToolSpec {
    fn default() -> Self {
        Self {
            kind: ToolKindSpec::default(),
            name: String::new(),
            version: default_tool_version_resolved(),
            inputs: default_tool_inputs_resolved(),
            default_inputs: default_tool_default_inputs_resolved(),
            outputs: default_tool_outputs_resolved(),
            runtime: default_tool_runtime_resolved(),
        }
    }
}

impl ToolSpec {
    /// Returns the effective impurity for this tool.
    ///
    /// An explicit `runtime.pure` override wins (`true` => pure, `false` =>
    /// impure). Otherwise builtins use the registry's declared impurity and
    /// executable tools default to pure.
    #[must_use]
    pub fn effective_impure(&self) -> bool {
        if let Some(pure) = *self.runtime.value().pure.value() {
            return !pure;
        }
        match &self.kind {
            ToolKindSpec::Builtin { builtin_id } => {
                crate::tools::builtin_registration(builtin_id).is_some_and(|entry| entry.is_impure)
            }
            ToolKindSpec::Executable { .. } => false,
        }
    }
}

impl Default for ToolKindSpec {
    fn default() -> Self {
        Self::Executable { command: Vec::new(), env_vars: BTreeMap::new(), success_codes: vec![0] }
    }
}

/// Specification for a complete workflow DAG.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowSpec {
    /// Logical workflow name (used for invocation).
    pub name: String,
    /// Human-readable display label.
    ///
    /// Optional: present only when the source config document carries one.
    /// Display labels are never merged or compared across documents; they are
    /// preserved per name at save time from the file being overwritten.
    #[serde(
        default = "default_workflow_display_name_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub display_name: mediapm_utils::Value::Resolved<Option<String>>,
    /// Human-readable workflow description.
    ///
    /// Optional: present only when the source config document carries one.
    /// Descriptions are never merged or compared across documents; they are
    /// preserved per name at save time from the file being overwritten.
    #[serde(
        default = "default_workflow_description_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub description: mediapm_utils::Value::Resolved<Option<String>>,
    /// Ordered list of workflow steps before topological sorting.
    #[serde(
        default = "default_workflow_steps_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub steps: mediapm_utils::Value::Resolved<Vec<WorkflowStepSpec>>,
}

fn default_workflow_display_name_resolved() -> mediapm_utils::Value::Resolved<Option<String>> {
    mediapm_utils::Value::Resolved::Default(None)
}

fn default_workflow_description_resolved() -> mediapm_utils::Value::Resolved<Option<String>> {
    mediapm_utils::Value::Resolved::Default(None)
}

fn default_workflow_steps_resolved() -> mediapm_utils::Value::Resolved<Vec<WorkflowStepSpec>> {
    mediapm_utils::Value::Resolved::Default(Vec::new())
}

impl Default for WorkflowSpec {
    fn default() -> Self {
        Self {
            name: String::new(),
            display_name: default_workflow_display_name_resolved(),
            description: default_workflow_description_resolved(),
            steps: default_workflow_steps_resolved(),
        }
    }
}

/// What a step is allowed to override about its tool's runtime.
///
/// Retries are the only member. Impurity and the concurrency cap are properties
/// of the tool call itself, not of one invocation of it, so a document that
/// states either on a step fails to load instead of being ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StepRuntime {
    /// Retries after the first failed attempt; `None` inherits the tool's value.
    #[serde(default = "default_step_runtime_max_retries_resolved")]
    pub max_retries: mediapm_utils::Value::Resolved<Option<usize>>,
}

fn default_step_runtime_max_retries_resolved() -> mediapm_utils::Value::Resolved<Option<usize>> {
    mediapm_utils::Value::Resolved::Default(None)
}

impl Default for StepRuntime {
    fn default() -> Self {
        Self { max_retries: default_step_runtime_max_retries_resolved() }
    }
}

/// Specification for one workflow step (tool call reference).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowStepSpec {
    /// Unique step identifier within one workflow.
    pub id: String,
    /// Referenced tool name (must match a declared `ToolSpec.name`).
    pub tool: String,
    /// Input values keyed by logical tool-input name.
    #[serde(
        default = "default_step_inputs_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub inputs: mediapm_utils::Value::Resolved<BTreeMap<String, InputBinding>>,
    /// Capture specs keyed by output name.
    ///
    /// A name the tool declares takes the tool's selector and tolerance with
    /// this step's `save`; a name only this step declares takes this whole
    /// spec. See `merge_output_specs` in the step executor.
    #[serde(
        default = "default_step_outputs_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub outputs: mediapm_utils::Value::Resolved<BTreeMap<String, OutputCaptureSpec>>,
    /// Runtime overrides for this step. Absent means inherit everything from the tool.
    #[serde(
        default = "default_step_runtime_override_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub runtime: mediapm_utils::Value::Resolved<Option<StepRuntime>>,
    /// Explicit execution-order dependencies on prior step ids.
    ///
    /// Every `${step_output.<step_id>...}` reference in `inputs` must have a
    /// matching `depends_on` entry.
    #[serde(
        default = "default_step_depends_on_resolved",
        skip_serializing_if = "mediapm_utils::Value::Resolved::is_default"
    )]
    pub depends_on: mediapm_utils::Value::Resolved<Vec<String>>,
}

fn default_step_inputs_resolved() -> mediapm_utils::Value::Resolved<BTreeMap<String, InputBinding>>
{
    mediapm_utils::Value::Resolved::Default(BTreeMap::new())
}

fn default_step_outputs_resolved()
-> mediapm_utils::Value::Resolved<BTreeMap<String, OutputCaptureSpec>> {
    mediapm_utils::Value::Resolved::Default(BTreeMap::new())
}

fn default_step_runtime_override_resolved() -> mediapm_utils::Value::Resolved<Option<StepRuntime>> {
    mediapm_utils::Value::Resolved::Default(None)
}

fn default_step_depends_on_resolved() -> mediapm_utils::Value::Resolved<Vec<String>> {
    mediapm_utils::Value::Resolved::Default(Vec::new())
}

/// Default inherited environment-variable names for Linux.
const LINUX_PLATFORM_INHERITED_ENV_VAR_NAMES: &[&str] = &[
    // Spawn and identity.
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "TMPDIR",
    "TEMP",
    "TMP",
    // Locale and terminal.
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "LC_MESSAGES",
    "TZ",
    "TERM",
    // Network.
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NIX_SSL_CERT_FILE",
    "CURL_CA_BUNDLE",
    "REQUESTS_CA_BUNDLE",
    // Stores and trust.
    "XDG_CACHE_HOME",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_RUNTIME_DIR",
    "DENO_DIR",
    "DENO_CERT",
    "DENO_TLS_CA_STORE",
    "NODE_EXTRA_CA_CERTS",
    // Fonts and ffmpeg logging.
    "FONTCONFIG_FILE",
    "FONTCONFIG_PATH",
    "AV_LOG_FORCE_NOCOLOR",
    "AV_LOG_FORCE_COLOR",
    // GPU and display, reachable through the preset's `hwaccel`.
    "LIBVA_DRIVER_NAME",
    "LIBVA_DRIVERS_PATH",
    "VK_ICD_FILENAMES",
    "VK_DRIVER_FILES",
    "CUDA_VISIBLE_DEVICES",
    "NVIDIA_VISIBLE_DEVICES",
    "NVIDIA_DRIVER_CAPABILITIES",
    "ROCR_VISIBLE_DEVICES",
    "HIP_VISIBLE_DEVICES",
    "DISPLAY",
    "WAYLAND_DISPLAY",
];

/// Default inherited environment-variable names for macOS.
///
/// The same as Linux without the GPU and display group. The same tools run
/// there through `VideoToolbox`, which takes no driver-selection variable, and
/// CUDA is not a macOS concern.
const MACOS_PLATFORM_INHERITED_ENV_VAR_NAMES: &[&str] = &[
    // Spawn and identity.
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "TMPDIR",
    "TEMP",
    "TMP",
    // Locale and terminal.
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "LC_MESSAGES",
    "TZ",
    "TERM",
    // Network.
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NIX_SSL_CERT_FILE",
    "CURL_CA_BUNDLE",
    "REQUESTS_CA_BUNDLE",
    // Stores and trust.
    "XDG_CACHE_HOME",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_RUNTIME_DIR",
    "DENO_DIR",
    "DENO_CERT",
    "DENO_TLS_CA_STORE",
    "NODE_EXTRA_CA_CERTS",
    // Fonts and ffmpeg logging.
    "FONTCONFIG_FILE",
    "FONTCONFIG_PATH",
    "AV_LOG_FORCE_NOCOLOR",
    "AV_LOG_FORCE_COLOR",
];

/// Default inherited environment-variable names for Windows.
const WINDOWS_PLATFORM_INHERITED_ENV_VAR_NAMES: &[&str] = &[
    // Spawn and shell.
    "PATH",
    "SYSTEMROOT",
    "WINDIR",
    "SYSTEMDRIVE",
    "COMSPEC",
    "PATHEXT",
    // Identity and home.
    "USERPROFILE",
    "USERNAME",
    "USERDOMAIN",
    "HOMEDRIVE",
    "HOMEPATH",
    "HOME",
    // Folders.
    "APPDATA",
    "LOCALAPPDATA",
    "PROGRAMDATA",
    "PROGRAMFILES",
    "PROGRAMFILES(X86)",
    "COMMONPROGRAMFILES",
    "ALLUSERSPROFILE",
    "PUBLIC",
    // Temp and locale.
    "TEMP",
    "TMP",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TZ",
    // Network, one spelling each because Windows folds case.
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "CURL_CA_BUNDLE",
    "REQUESTS_CA_BUNDLE",
    // Stores and trust.
    "DENO_DIR",
    "DENO_CERT",
    "DENO_TLS_CA_STORE",
    "NODE_EXTRA_CA_CERTS",
    // Fonts and ffmpeg logging.
    "FONTCONFIG_FILE",
    "FONTCONFIG_PATH",
    "AV_LOG_FORCE_NOCOLOR",
    "AV_LOG_FORCE_COLOR",
    // OS facts and GPU.
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
    "OS",
    "CUDA_VISIBLE_DEVICES",
];

/// Returns the default inherited environment-variable names for `platform`.
///
/// The key is the platform name (`windows`, `linux`, or `macos`), not the
/// host. An unknown platform yields an empty list. This is the one source of
/// truth for the document's `platform_inherited_env_vars` defaults.
#[must_use]
pub fn default_platform_inherited_env_var_names(platform: &str) -> &'static [&'static str] {
    match platform {
        "windows" => WINDOWS_PLATFORM_INHERITED_ENV_VAR_NAMES,
        "linux" => LINUX_PLATFORM_INHERITED_ENV_VAR_NAMES,
        "macos" => MACOS_PLATFORM_INHERITED_ENV_VAR_NAMES,
        _ => &[],
    }
}

/// Returns the host platform key used by platform-inherited environment names.
#[must_use]
pub fn host_platform_inherited_env_var_key() -> &'static str {
    if cfg!(target_os = "windows") {
        "windows"
    } else if cfg!(target_os = "macos") {
        "macos"
    } else {
        "linux"
    }
}

/// Returns platform-default inherited environment-variable names for this host.
///
/// The names come from [`default_platform_inherited_env_var_names`]; values are
/// left empty and resolved from the host environment when a tool runs.
#[must_use]
pub fn default_runtime_inherited_env_vars() -> BTreeMap<String, String> {
    default_platform_inherited_env_var_names(host_platform_inherited_env_var_key())
        .iter()
        .map(|&name| (name.to_string(), String::new()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verifies default `ToolRuntime` leaves impurity unset and uses three retries.
    #[test]
    fn tool_runtime_defaults() {
        let rt = ToolRuntime::default();
        assert_eq!(rt.pure, mediapm_utils::value::Resolved::Default(None));
        assert_eq!(*rt.max_retries.value(), DEFAULT_TOOL_MAX_RETRIES);
        assert_eq!(*rt.max_concurrent_calls.value(), None);
        assert!(rt.content_map.value().is_empty());
    }

    /// Verifies `default_runtime_inherited_env_vars` returns the host
    /// platform's default inherited env var names.
    #[test]
    fn default_inherited_env_vars_are_platform_appropriate() {
        let vars = default_runtime_inherited_env_vars();
        assert!(vars.contains_key("PATH"), "PATH must be present on all platforms");
        assert!(
            vars.values().all(String::is_empty),
            "names are resolved from the host at execution time, so defaults carry empty values"
        );
        if cfg!(windows) {
            assert_eq!(vars.len(), 46);
            assert!(vars.contains_key("SYSTEMROOT"));
        } else if cfg!(target_os = "macos") {
            assert_eq!(vars.len(), 40);
            assert!(vars.contains_key("HOME"));
            assert!(!vars.contains_key("DISPLAY"), "macOS defaults omit the GPU and display group");
        } else {
            assert_eq!(vars.len(), 51);
            assert!(vars.contains_key("HOME"));
            assert!(
                vars.contains_key("DISPLAY"),
                "Linux defaults include the GPU and display group"
            );
        }
    }

    /// Pins the Linux default list exactly.
    #[test]
    fn default_platform_inherited_env_var_names_linux_are_pinned() {
        let linux = default_platform_inherited_env_var_names("linux");
        assert_eq!(linux.len(), 51, "linux default list length");
        assert_eq!(
            linux,
            &[
                // Spawn and identity.
                "PATH",
                "HOME",
                "USER",
                "LOGNAME",
                "SHELL",
                "TMPDIR",
                "TEMP",
                "TMP",
                // Locale and terminal.
                "LANG",
                "LC_ALL",
                "LC_CTYPE",
                "LC_MESSAGES",
                "TZ",
                "TERM",
                // Network.
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "ALL_PROXY",
                "NO_PROXY",
                "http_proxy",
                "https_proxy",
                "all_proxy",
                "no_proxy",
                "SSL_CERT_FILE",
                "SSL_CERT_DIR",
                "NIX_SSL_CERT_FILE",
                "CURL_CA_BUNDLE",
                "REQUESTS_CA_BUNDLE",
                // Stores and trust.
                "XDG_CACHE_HOME",
                "XDG_CONFIG_HOME",
                "XDG_DATA_HOME",
                "XDG_STATE_HOME",
                "XDG_RUNTIME_DIR",
                "DENO_DIR",
                "DENO_CERT",
                "DENO_TLS_CA_STORE",
                "NODE_EXTRA_CA_CERTS",
                // Fonts and ffmpeg logging.
                "FONTCONFIG_FILE",
                "FONTCONFIG_PATH",
                "AV_LOG_FORCE_NOCOLOR",
                "AV_LOG_FORCE_COLOR",
                // GPU and display, reachable through the preset's `hwaccel`.
                "LIBVA_DRIVER_NAME",
                "LIBVA_DRIVERS_PATH",
                "VK_ICD_FILENAMES",
                "VK_DRIVER_FILES",
                "CUDA_VISIBLE_DEVICES",
                "NVIDIA_VISIBLE_DEVICES",
                "NVIDIA_DRIVER_CAPABILITIES",
                "ROCR_VISIBLE_DEVICES",
                "HIP_VISIBLE_DEVICES",
                "DISPLAY",
                "WAYLAND_DISPLAY",
            ]
        );
    }

    /// Pins the macOS default list and its relationship to Linux.
    #[test]
    fn default_platform_inherited_env_var_names_macos_are_pinned() {
        let linux = default_platform_inherited_env_var_names("linux");
        let macos = default_platform_inherited_env_var_names("macos");
        assert_eq!(macos.len(), 40, "macos default list length");
        assert_eq!(
            macos,
            &[
                // Spawn and identity.
                "PATH",
                "HOME",
                "USER",
                "LOGNAME",
                "SHELL",
                "TMPDIR",
                "TEMP",
                "TMP",
                // Locale and terminal.
                "LANG",
                "LC_ALL",
                "LC_CTYPE",
                "LC_MESSAGES",
                "TZ",
                "TERM",
                // Network.
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "ALL_PROXY",
                "NO_PROXY",
                "http_proxy",
                "https_proxy",
                "all_proxy",
                "no_proxy",
                "SSL_CERT_FILE",
                "SSL_CERT_DIR",
                "NIX_SSL_CERT_FILE",
                "CURL_CA_BUNDLE",
                "REQUESTS_CA_BUNDLE",
                // Stores and trust.
                "XDG_CACHE_HOME",
                "XDG_CONFIG_HOME",
                "XDG_DATA_HOME",
                "XDG_STATE_HOME",
                "XDG_RUNTIME_DIR",
                "DENO_DIR",
                "DENO_CERT",
                "DENO_TLS_CA_STORE",
                "NODE_EXTRA_CA_CERTS",
                // Fonts and ffmpeg logging.
                "FONTCONFIG_FILE",
                "FONTCONFIG_PATH",
                "AV_LOG_FORCE_NOCOLOR",
                "AV_LOG_FORCE_COLOR",
            ]
        );
        assert_eq!(
            &linux[..40],
            macos,
            "macOS is the Linux list without the GPU and display group"
        );
        assert_eq!(
            &linux[40..],
            &[
                "LIBVA_DRIVER_NAME",
                "LIBVA_DRIVERS_PATH",
                "VK_ICD_FILENAMES",
                "VK_DRIVER_FILES",
                "CUDA_VISIBLE_DEVICES",
                "NVIDIA_VISIBLE_DEVICES",
                "NVIDIA_DRIVER_CAPABILITIES",
                "ROCR_VISIBLE_DEVICES",
                "HIP_VISIBLE_DEVICES",
                "DISPLAY",
                "WAYLAND_DISPLAY",
            ],
            "Linux differs from macOS only by the GPU and display group"
        );
    }

    /// Pins the Windows default list and its case-folding invariants.
    #[test]
    fn default_platform_inherited_env_var_names_windows_are_pinned() {
        let windows = default_platform_inherited_env_var_names("windows");
        assert_eq!(windows.len(), 46, "windows default list length");
        assert_eq!(
            windows,
            &[
                // Spawn and shell.
                "PATH",
                "SYSTEMROOT",
                "WINDIR",
                "SYSTEMDRIVE",
                "COMSPEC",
                "PATHEXT",
                // Identity and home.
                "USERPROFILE",
                "USERNAME",
                "USERDOMAIN",
                "HOMEDRIVE",
                "HOMEPATH",
                "HOME",
                // Folders.
                "APPDATA",
                "LOCALAPPDATA",
                "PROGRAMDATA",
                "PROGRAMFILES",
                "PROGRAMFILES(X86)",
                "COMMONPROGRAMFILES",
                "ALLUSERSPROFILE",
                "PUBLIC",
                // Temp and locale.
                "TEMP",
                "TMP",
                "LANG",
                "LC_ALL",
                "LC_CTYPE",
                "TZ",
                // Network, one spelling each because Windows folds case.
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "ALL_PROXY",
                "NO_PROXY",
                "SSL_CERT_FILE",
                "SSL_CERT_DIR",
                "CURL_CA_BUNDLE",
                "REQUESTS_CA_BUNDLE",
                // Stores and trust.
                "DENO_DIR",
                "DENO_CERT",
                "DENO_TLS_CA_STORE",
                "NODE_EXTRA_CA_CERTS",
                // Fonts and ffmpeg logging.
                "FONTCONFIG_FILE",
                "FONTCONFIG_PATH",
                "AV_LOG_FORCE_NOCOLOR",
                "AV_LOG_FORCE_COLOR",
                // OS facts and GPU.
                "NUMBER_OF_PROCESSORS",
                "PROCESSOR_ARCHITECTURE",
                "OS",
                "CUDA_VISIBLE_DEVICES",
            ]
        );

        assert!(
            default_platform_inherited_env_var_names("unknown").is_empty(),
            "an unknown platform yields an empty list"
        );

        // Windows folds case, so a name that duplicates another across case
        // would be read twice and the fold would silently drop one value.
        let mut folded: Vec<String> =
            windows.iter().map(|name| name.to_ascii_lowercase()).collect();
        let before = folded.len();
        folded.sort();
        folded.dedup();
        assert_eq!(folded.len(), before, "windows list duplicates a name across case");
    }

    // ── InputBinding ──────────────────────────────────────────────────────

    /// Verifies `InputBinding::default()` is `String("")`.
    #[test]
    fn input_binding_default_is_empty_string() {
        let binding = InputBinding::default();
        assert_eq!(binding, InputBinding::String(String::new()));
    }

    /// Verifies `From<String>` produces the `String` variant.
    #[test]
    fn input_binding_from_string() {
        let binding = InputBinding::from("hello".to_string());
        assert_eq!(binding, InputBinding::String("hello".to_string()));
    }

    /// Verifies `From<Vec<String>>` produces the `Vec` variant.
    #[test]
    fn input_binding_from_vec() {
        let binding = InputBinding::from(vec!["a".to_string(), "b".to_string()]);
        assert_eq!(binding, InputBinding::Vec(vec!["a".to_string(), "b".to_string()]));
    }

    /// Verifies `InputBinding::String` serializes to a plain JSON string.
    #[test]
    fn input_binding_string_serde() {
        let binding = InputBinding::String("test-value".to_string());
        let json = serde_json::to_string(&binding).expect("serialize");
        assert_eq!(json, "\"test-value\"");
        let back: InputBinding = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, binding);
    }

    /// Verifies `InputBinding::Vec` serializes to a JSON array of strings.
    #[test]
    fn input_binding_vec_serde() {
        let binding = InputBinding::Vec(vec!["x".to_string(), "y".to_string()]);
        let json = serde_json::to_string(&binding).expect("serialize");
        assert_eq!(json, "[\"x\",\"y\"]");
        let back: InputBinding = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, binding);
    }

    /// Verifies that an empty JSON string deserializes as `String("")`.
    #[test]
    fn input_binding_empty_string_deser() {
        let binding: InputBinding = serde_json::from_str("\"\"").expect("deserialize empty string");
        assert_eq!(binding, InputBinding::String(String::new()));
    }

    /// Verifies that an empty JSON array deserializes as `Vec(vec![])`.
    #[test]
    fn input_binding_empty_vec_deser() {
        let binding: InputBinding = serde_json::from_str("[]").expect("deserialize empty array");
        assert_eq!(binding, InputBinding::Vec(vec![]));
    }

    // ── Property-based tests (proptest) ───────────────────────────────

    use proptest::prelude::*;

    proptest! {
        /// `SaveMode` round-trips through serde_json without data loss.
        #[test]
        fn save_mode_serde_roundtrip(mode: SaveMode) {
            let json = serde_json::to_string(&mode).expect("serialize");
            let back: SaveMode = serde_json::from_str(&json).expect("deserialize");
            prop_assert_eq!(mode, back,
                "SaveMode serde roundtrip failed: {:?} -> {:?} -> {:?}", mode, json, back);
        }

        /// `OutputCaptureSpec` round-trips through serde_json without data loss.
        #[test]
        fn output_capture_spec_serde_roundtrip(spec: OutputCaptureSpec) {
            let json = serde_json::to_string(&spec).expect("serialize");
            let back: OutputCaptureSpec = serde_json::from_str(&json).expect("deserialize");
            let spec_debug = format!("{spec:?}");
            let back_debug = format!("{back:?}");
            prop_assert_eq!(spec, back,
                "OutputCaptureSpec serde roundtrip failed: {} -> {} -> {}", spec_debug, json, back_debug);
        }
    }

    impl proptest::arbitrary::Arbitrary for SaveMode {
        type Parameters = ();
        type Strategy = proptest::strategy::BoxedStrategy<Self>;

        fn arbitrary_with((): ()) -> Self::Strategy {
            use proptest::strategy::Strategy;
            prop_oneof![Just(SaveMode::True), Just(SaveMode::False), Just(SaveMode::Full),].boxed()
        }
    }

    impl proptest::arbitrary::Arbitrary for CaptureKind {
        type Parameters = ();
        type Strategy = proptest::strategy::BoxedStrategy<Self>;

        fn arbitrary_with((): ()) -> Self::Strategy {
            use proptest::prelude::*;
            let regex_remainder = "[a-zA-Z0-9_./:-]{1,24}";
            let path_segment = "[a-zA-Z0-9_-]{1,8}";
            let safe_path = (
                proptest::bool::ANY,
                proptest::collection::vec(path_segment, 1..4),
                proptest::bool::ANY,
            )
                .prop_map(|(leading_dot, segments, trailing_slash)| {
                    let mut path = if leading_dot { "./".to_string() } else { String::new() };
                    path.push_str(&segments.join("/"));
                    if trailing_slash {
                        path.push('/');
                    }
                    path
                });
            prop_oneof![
                Just(CaptureKind::Stdout),
                Just(CaptureKind::Stderr),
                Just(CaptureKind::ProcessCode),
                safe_path.clone().prop_map(CaptureKind::File),
                regex_remainder.prop_map(CaptureKind::FileRegex),
                safe_path.clone().prop_map(CaptureKind::Folder),
                safe_path.prop_map(CaptureKind::FolderFlat),
                regex_remainder.prop_map(CaptureKind::FolderRegex),
                regex_remainder.prop_map(CaptureKind::FolderFlatRegex),
            ]
            .boxed()
        }
    }

    impl proptest::arbitrary::Arbitrary for OutputCaptureSpec {
        type Parameters = ();
        type Strategy = proptest::strategy::BoxedStrategy<Self>;

        fn arbitrary_with((): ()) -> Self::Strategy {
            use proptest::strategy::Strategy;
            (any::<String>(), any::<CaptureKind>(), any::<SaveMode>(), any::<bool>())
                .prop_map(|(name, capture, save, allow_empty)| OutputCaptureSpec {
                    name,
                    capture,
                    save: mediapm_utils::value::Resolved::Explicit(save),
                    allow_empty: mediapm_utils::value::Resolved::Explicit(allow_empty),
                })
                .boxed()
        }
    }

    // ── OutputCaptureSpec serde ───────────────────────────────────────────

    #[test]
    fn output_capture_spec_full_roundtrip() {
        let spec = OutputCaptureSpec {
            name: "output1".to_string(),
            capture: CaptureKind::Stdout,
            save: mediapm_utils::value::Resolved::Explicit(SaveMode::Full),
            allow_empty: mediapm_utils::value::Resolved::Explicit(true),
        };
        let json = serde_json::to_string(&spec).expect("serialize");
        let back: OutputCaptureSpec = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(spec, back);
    }

    #[test]
    fn output_capture_spec_defaults_roundtrip() {
        let spec = OutputCaptureSpec::default();
        let json = serde_json::to_string(&spec).expect("serialize");
        let back: OutputCaptureSpec = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(spec, back);
    }

    #[test]
    fn output_capture_spec_explicit_default_save_is_present_in_json() {
        let spec = OutputCaptureSpec {
            name: "out".to_string(),
            capture: CaptureKind::Stdout,
            save: mediapm_utils::value::Resolved::Explicit(SaveMode::True),
            ..Default::default()
        };
        let json = serde_json::to_string(&spec).expect("serialize");
        assert!(json.contains("\"save\""), "explicit save=True should be present: {json}");
    }

    #[test]
    fn output_capture_spec_false_save_present_in_json() {
        let spec = OutputCaptureSpec {
            name: "out".to_string(),
            capture: CaptureKind::Stdout,
            save: mediapm_utils::value::Resolved::Explicit(SaveMode::False),
            ..Default::default()
        };
        let json = serde_json::to_string(&spec).expect("serialize");
        assert!(json.contains("\"save\""), "save=False should be present: {json}");
    }

    #[test]
    fn output_capture_spec_full_save_present_in_json() {
        let spec = OutputCaptureSpec {
            name: "out".to_string(),
            capture: CaptureKind::Stdout,
            save: mediapm_utils::value::Resolved::Explicit(SaveMode::Full),
            ..Default::default()
        };
        let json = serde_json::to_string(&spec).expect("serialize");
        assert!(json.contains("\"save\""), "save=Full should be present: {json}");
    }

    // ── ConductorRuntimeConfig (resolved, no-Option) ─────────────────────

    /// Every enabled strategy maps to the CAS enum with its configured
    /// parameter.
    #[test]
    fn conductor_runtime_config_maps_all_verify_strategies_to_cas() {
        let config: ConductorRuntimeConfig = serde_json::from_value(serde_json::json!({
            "cas": {
                "verify_on_read": {
                    "always": true,
                    "modified": true,
                    "sample": { "denominator": 7 },
                    "stale": { "timeout_seconds": 42 },
                },
            },
        }))
        .expect("all four strategies decode");
        assert_eq!(
            config.to_verify_strategies(),
            vec![
                mediapm_cas::VerifyTriggerStrategy::Always,
                mediapm_cas::VerifyTriggerStrategy::Modified,
                mediapm_cas::VerifyTriggerStrategy::Sample { denominator: 7 },
                mediapm_cas::VerifyTriggerStrategy::Stale {
                    timeout: std::time::Duration::from_secs(42),
                },
            ]
        );
    }

    /// `false` disables every strategy and is a valid policy: verification
    /// simply stays off.
    #[test]
    fn conductor_runtime_config_all_disabled_verify_is_valid() {
        let config: ConductorRuntimeConfig = serde_json::from_value(serde_json::json!({
            "cas": { "verify_on_read": false },
        }))
        .expect("an all-disabled policy decodes");
        assert_eq!(config.to_verify_strategies().len(), 0);
    }

    /// `true` selects the documented defaults.
    #[test]
    fn conductor_runtime_config_true_verify_selects_defaults() {
        let config: ConductorRuntimeConfig = serde_json::from_value(serde_json::json!({
            "cas": { "verify_on_read": true },
        }))
        .expect("the shorthand decodes");
        assert_eq!(*config.cas.verify_on_read.value(), VerifyOnReadConfig::default());
    }

    /// A strategy name outside the closed set is an error, not a silently
    /// ignored trigger.
    #[test]
    fn conductor_runtime_config_rejects_unknown_verify_strategy() {
        let error = serde_json::from_value::<ConductorRuntimeConfig>(serde_json::json!({
            "cas": { "verify_on_read": { "sometime": true } },
        }))
        .expect_err("an unknown strategy must be rejected");
        assert!(format!("{error}").contains("sometime"), "unexpected error: {error}");
    }

    /// `always` and `modified` take no parameters, so a non-empty object is
    /// rejected instead of being read as enabled.
    #[test]
    fn conductor_runtime_config_rejects_parameterized_parameterless_strategy() {
        let error = serde_json::from_value::<ConductorRuntimeConfig>(serde_json::json!({
            "cas": { "verify_on_read": { "modified": { "denominator": 7 } } },
        }))
        .expect_err("a parameterized parameter-free strategy must be rejected");
        assert!(
            format!("{error}").contains("modified"),
            "the error must name the strategy: {error}"
        );
    }

    /// A denominator above `u32::MAX` cannot reach the CAS, so the boundary
    /// refuses it rather than clamping to a different rate.
    #[test]
    fn conductor_runtime_config_rejects_oversized_sample_denominator() {
        let oversized = u64::from(u32::MAX) + 1;
        let error = serde_json::from_value::<ConductorRuntimeConfig>(serde_json::json!({
            "cas": { "verify_on_read": { "sample": { "denominator": oversized } } },
        }))
        .expect_err("an oversized denominator must be rejected");
        assert!(
            format!("{error}").contains("denominator"),
            "the error must name the parameter: {error}"
        );
    }

    /// A zero denominator or timeout states no rate, so it is refused.
    #[test]
    fn conductor_runtime_config_rejects_zero_verify_parameters() {
        for value in [
            serde_json::json!({ "cas": { "verify_on_read": { "sample": { "denominator": 0 } } } }),
            serde_json::json!({ "cas": { "verify_on_read": { "stale": { "timeout_seconds": 0 } } } }),
        ] {
            serde_json::from_value::<ConductorRuntimeConfig>(value)
                .expect_err("a zero parameter must be rejected");
        }
    }

    /// The largest denominator the CAS can represent still decodes unchanged.
    #[test]
    fn conductor_runtime_config_accepts_max_sample_denominator() {
        let config: ConductorRuntimeConfig = serde_json::from_value(serde_json::json!({
            "cas": { "verify_on_read": { "sample": { "denominator": u32::MAX } } },
        }))
        .expect("the largest u32 denominator must decode");
        assert_eq!(
            *config.cas.verify_on_read.value().sample.value(),
            Some(SampleVerifyConfig { denominator: u32::MAX })
        );
    }

    /// An unset conductor runtime resolves to the documented default policy:
    /// `modified`, a one-in-1024 `sample`, and a 30-day `stale` check.
    #[test]
    fn conductor_runtime_config_default_maps_to_the_default_policy() {
        assert_eq!(
            ConductorRuntimeConfig::default().to_verify_strategies(),
            vec![
                mediapm_cas::VerifyTriggerStrategy::Modified,
                mediapm_cas::VerifyTriggerStrategy::Sample { denominator: 1024 },
                mediapm_cas::VerifyTriggerStrategy::Stale {
                    timeout: std::time::Duration::from_hours(720),
                },
            ]
        );
    }

    /// A partial strategy object keeps the defaults of the strategies it
    /// omits.
    #[test]
    fn conductor_runtime_config_partial_verify_object_keeps_defaults() {
        let config: ConductorRuntimeConfig = serde_json::from_value(serde_json::json!({
            "cas": { "verify_on_read": { "sample": { "denominator": 10 } } },
        }))
        .expect("a partial object decodes");
        let expected = VerifyOnReadConfig {
            sample: mediapm_utils::Value::Resolved::Explicit(Some(SampleVerifyConfig {
                denominator: 10,
            })),
            ..VerifyOnReadConfig::default()
        };
        let actual = *config.cas.verify_on_read.value();
        assert_eq!(actual, expected);
        assert!(actual.sample.is_explicit());
        assert!(actual.always.is_default());
        assert!(actual.modified.is_default());
        assert!(actual.stale.is_default());
    }

    /// Documents that the resolved `ConductorRuntimeConfig` carries plain
    /// values (not `Option`): the platform env-var lists are the document
    /// defaults and the payload staging default is `in_place`.
    #[test]
    fn conductor_runtime_config_default_has_platform_default_inherited_env_vars() {
        let cfg = ConductorRuntimeConfig::default();
        assert_eq!(
            *cfg.conductor.provisioned_tools.payload_staging_strategy.value(),
            PayloadStaging::InPlace
        );
        let platform = cfg.conductor.environment.platform_inherited_env_vars.value();
        assert_eq!(platform.windows.value().len(), 46);
        assert_eq!(platform.linux.value().len(), 51);
        assert_eq!(platform.macos.value().len(), 40);
        assert!(
            !platform.is_empty(),
            "default platform lists are present, so the struct is not empty"
        );
    }

    /// The runtime TTL/interval defaults are the documented values, stated once so a
    /// silent change to any default fails a test.
    #[test]
    fn runtime_defaults_are_the_documented_values() {
        let cfg = ConductorRuntimeConfig::default();
        assert_eq!(*cfg.conductor.instance_ttl_seconds.value(), 86_400);
        assert_eq!(*cfg.conductor.maintenance_interval_seconds.value(), 86_400);
        assert_eq!(*cfg.cas.maintenance_interval_seconds.value(), 86_400);
        assert_eq!(*cfg.conductor.provisioned_tools.ttl_seconds.value(), 86_400);
        assert_eq!(*cfg.cas.reconstructed_cache_ttl_seconds.value(), 3_600);
    }

    /// The verify defaults: `modified` on, a one-in-1024 sample, a 30-day
    /// stale check, `always` off.
    #[test]
    fn verify_on_read_defaults_are_the_documented_values() {
        let policy = VerifyOnReadConfig::default();
        assert!(!*policy.always.value());
        assert!(*policy.modified.value());
        assert_eq!(*policy.sample.value(), Some(SampleVerifyConfig { denominator: 1024 }));
        assert_eq!(*policy.stale.value(), Some(StaleVerifyConfig { timeout_seconds: 2_592_000 }));
    }

    /// The resolved runtime config enables the conductor-owned secret and its
    /// generated-format check unless a document says otherwise.
    #[test]
    fn instance_key_secret_config_defaults_enable_secret_and_generated_format() {
        let cfg = ConductorRuntimeConfig::default();
        assert_eq!(
            cfg.conductor.instance_key_secret,
            InstanceKeySecretConfig {
                use_secret: mediapm_utils::Value::Resolved::Default(true),
                require_generated_format: mediapm_utils::Value::Resolved::Default(true),
            }
        );
    }

    /// A document that states only `use_secret: false` keeps the generated
    /// format check enabled: the two defaults are independent, and a partial
    /// sub-record must not turn the other one off.
    #[test]
    fn instance_key_secret_config_decodes_with_generated_format_default() {
        let doc = crate::config::versions::from_boundary(
            r"{
              version = 17,
              runtime = {
                conductor = { instance_key_secret = { use_secret = false } },
              },
            }",
        )
        .expect("partial instance_key_secret decodes");
        assert!(!*doc.runtime.value().conductor.instance_key_secret.use_secret.value());
        assert!(
            *doc.runtime.value().conductor.instance_key_secret.require_generated_format.value()
        );
        assert!(doc.runtime.value().conductor.instance_key_secret.use_secret.is_explicit());
        assert!(
            doc.runtime.value().conductor.instance_key_secret.require_generated_format.is_default()
        );
    }

    /// The secret sub-record is closed, so a misspelled policy key fails at the
    /// config boundary instead of being ignored.
    #[test]
    fn instance_key_secret_config_rejects_unknown_field() {
        let error = crate::config::versions::from_boundary(
            r"{
              version = 17,
              runtime = {
                conductor = { instance_key_secret = { use_secret = false, typo = true } },
              },
            }",
        )
        .expect_err("unknown instance_key_secret field must be rejected");
        let message = format!("{error}");
        assert!(
            message.contains("typo") || message.to_lowercase().contains("unknown"),
            "unexpected error: {message}"
        );
    }

    /// Absent `platform_inherited_env_vars` resolves to the platform defaults,
    /// a stated list wins, and an explicitly empty array yields an empty
    /// environment for that platform.
    #[test]
    fn platform_inherited_env_vars_absent_uses_defaults_and_explicit_empty_wins() {
        let absent: RuntimePlatformEnvConfig =
            serde_json::from_str("{}").expect("absent platform_inherited_env_vars");
        assert!(absent.platform_inherited_env_vars.is_default());
        assert_eq!(absent.platform_inherited_env_vars.value().windows.value().len(), 46);
        assert_eq!(absent.platform_inherited_env_vars.value().linux.value().len(), 51);
        assert_eq!(absent.platform_inherited_env_vars.value().macos.value().len(), 40);

        let stated: RuntimePlatformEnvConfig = serde_json::from_str(
            r#"{"platform_inherited_env_vars":{"linux":["PATH"],"macos":[]}}"#,
        )
        .expect("stated platform_inherited_env_vars");
        assert!(stated.platform_inherited_env_vars.is_explicit());
        assert_eq!(
            stated.platform_inherited_env_vars.value().linux.value(),
            &vec!["PATH".to_string()]
        );
        assert!(
            stated.platform_inherited_env_vars.value().macos.value().is_empty(),
            "an explicitly empty array yields an empty environment for that platform"
        );
        assert_eq!(
            stated.platform_inherited_env_vars.value().windows.value().len(),
            46,
            "an absent platform field inside a stated block resolves to that platform's defaults"
        );
        // Per-platform presence is explicit where stated.
        assert!(stated.platform_inherited_env_vars.value().linux.is_explicit());
        assert!(stated.platform_inherited_env_vars.value().macos.is_explicit());
        assert!(stated.platform_inherited_env_vars.value().windows.is_default());
    }

    // ── CaptureKind (T1) ──────────────────────────────────────────────────

    #[test]
    fn capture_kind_roundtrips_all_eight_tokens() {
        let cases = [
            ("stdout", CaptureKind::Stdout),
            ("stderr", CaptureKind::Stderr),
            ("process_code", CaptureKind::ProcessCode),
            ("file:out.mkv", CaptureKind::File("out.mkv".to_string())),
            (
                "file_regex:^downloads/.+[.]json$",
                CaptureKind::FileRegex("^downloads/.+[.]json$".to_string()),
            ),
            ("folder:downloads", CaptureKind::Folder("downloads".to_string())),
            ("folder_flat:downloads", CaptureKind::FolderFlat("downloads".to_string())),
            ("folder_regex:^downloads/.+$", CaptureKind::FolderRegex("^downloads/.+$".to_string())),
            (
                "folder_flat_regex:^downloads/.+$",
                CaptureKind::FolderFlatRegex("^downloads/.+$".to_string()),
            ),
        ];
        for (token, expected) in cases {
            let parsed = CaptureKind::parse_token(token).expect(token);
            assert_eq!(parsed, expected, "parse mismatch for {token}");
            assert_eq!(parsed.to_token(), token, "render mismatch for {token}");
            let json = serde_json::to_string(&OutputCaptureSpec {
                name: "x".to_string(),
                capture: parsed.clone(),
                ..OutputCaptureSpec::default()
            })
            .expect("serialize");
            assert!(
                json.contains(&format!("\"capture\":\"{}\"", token.replace('\\', "\\\\"))),
                "{json}"
            );
        }
    }

    #[test]
    fn capture_kind_preserves_remainder_after_first_colon() {
        let token = "folder_flat_regex:^foo:bar:(.+)$";
        let parsed = CaptureKind::parse_token(token).expect("parse");
        assert_eq!(parsed, CaptureKind::FolderFlatRegex("^foo:bar:(.+)$".to_string()));
        assert_eq!(parsed.to_token(), token);
    }

    #[test]
    fn capture_kind_rejects_unknown_prefix_naming_token() {
        let err = CaptureKind::parse_token("bogus:path").expect_err("must fail");
        assert!(err.contains("unknown capture token"), "{err}");
        assert!(err.contains("bogus:path"), "{err}");
    }

    #[test]
    fn capture_kind_rejects_unknown_bare_token_naming_token() {
        let err = CaptureKind::parse_token("nope").expect_err("must fail");
        assert!(err.contains("unknown capture token"), "{err}");
        assert!(err.contains("nope"), "{err}");
    }

    #[test]
    fn capture_kind_rejects_empty_remainder_naming_token() {
        for token in [
            "file:",
            "file_regex:",
            "folder:",
            "folder_flat:",
            "folder_regex:",
            "folder_flat_regex:",
        ] {
            let err = CaptureKind::parse_token(token).expect_err(token);
            assert!(err.contains("empty remainder"), "{err}: {token}");
            assert!(err.contains(token), "{err}: {token}");
        }
    }

    #[test]
    fn output_capture_spec_rejects_unknown_capture_token() {
        let err =
            serde_json::from_str::<OutputCaptureSpec>(r#"{"name":"x","capture":"wat:thing"}"#)
                .expect_err("must fail");
        let msg = err.to_string();
        assert!(msg.contains("unknown capture token"), "{msg}");
        assert!(msg.contains("wat:thing"), "{msg}");
    }

    #[test]
    fn capture_kind_refuses_escaping_paths_for_file_folder_and_folder_flat() {
        let cases = [
            ("/abs/path", "must not be an absolute path"),
            ("..", "must not contain a '..' component"),
            ("a/../b", "must not contain a '..' component"),
            ("C:/drive", "must not contain a drive or UNC prefix"),
            ("C:drive", "must not contain a drive or UNC prefix"),
            ("back\\slash", "must not contain a backslash separator"),
        ];
        for (path, expected_rule) in cases {
            for prefix in ["file", "folder", "folder_flat"] {
                let token = format!("{prefix}:{path}");
                let err = CaptureKind::parse_token(&token)
                    .expect_err(&format!("token '{token}' must be refused"));
                assert!(
                    err.contains(&format!("capture token '{token}'")),
                    "error must name token '{token}': {err}"
                );
                assert!(err.contains(expected_rule), "expected rule '{expected_rule}' in: {err}");
            }
        }
    }

    #[test]
    fn capture_kind_accepts_nested_relative_paths_for_file_folder_and_folder_flat() {
        for prefix in ["file", "folder", "folder_flat"] {
            for path in ["nested/path/file.txt", "./nested/path", "nested/path/"] {
                let token = format!("{prefix}:{path}");
                let parsed = CaptureKind::parse_token(&token)
                    .unwrap_or_else(|err| panic!("token '{token}' must be accepted: {err}"));
                assert_eq!(parsed.remainder(), Some(path), "remainder for {token}");
            }
        }
    }
}

//! Default constant values for mediapm configuration fields.
//!
//! These constants supply the default values used by `#[serde(default)]`
//! throughout the config layer. Boundary callers may also reference them
//! directly when constructing config objects outside deserialization.

use mediapm_conductor::{ConfigPayloadStaging, PayloadStaging};

use super::MaterializationMethod;
use super::VerifyStrategy;
use super::hierarchy_types::SanitizeNamesConfig;

/// Current persisted schema marker for `mediapm.ncl`.
pub const MEDIAPM_DOCUMENT_VERSION: u32 = 13;

/// Serde default function for `version` field.
#[must_use]
pub fn default_mediapm_document_version() -> u32 {
    MEDIAPM_DOCUMENT_VERSION
}

/// Whether captured step outputs are written by default.
///
/// The conductor owns the effective policy; mediapm carries the same default
/// so the generated conductor document records the value a document that says
/// nothing actually uses.
#[must_use]
pub const fn default_step_output_save() -> bool {
    mediapm_conductor::defaults::default_step_output_save()
}

/// Default retention for written step-output run directories, in seconds.
#[must_use]
pub const fn default_step_output_retention_seconds() -> Option<u64> {
    mediapm_conductor::defaults::default_step_output_retention_seconds()
}

/// Default max number of ffmpeg indexed input slots when `tools.ffmpeg`
/// does not provide an explicit override.
///
/// 64 accommodates wide fan-out (large multi-input filter graphs, per-stream
/// remuxes) without forcing every document to raise the limit. A document that
/// omits `max_input_slots` now means 64.
pub const DEFAULT_FFMPEG_MAX_INPUT_SLOTS: u32 = 64;

/// Serde default function for max ffmpeg input slots.
#[must_use]
pub fn default_ffmpeg_max_input_slots() -> u32 {
    DEFAULT_FFMPEG_MAX_INPUT_SLOTS
}

/// Default max number of ffmpeg indexed output slots when `tools.ffmpeg`
/// does not provide an explicit override.
///
/// 64 matches the input-slot default so multi-output transcodes (chapter
/// splits, format fan-out) are not capped below the input fan-out. A document
/// that omits `max_output_slots` now means 64.
pub const DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS: u32 = 64;

/// Serde default function for max ffmpeg output slots.
#[must_use]
pub fn default_ffmpeg_max_output_slots() -> u32 {
    DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS
}

/// Serde `skip_serializing_if` predicate: true when the input-slot count
/// equals its default, so the field is omitted from serialized output.
///
/// Slot fields only apply to `ffmpeg`; omitting them on serialization keeps
/// non-ffmpeg tool requirements free of fields the schema restricts to
/// ffmpeg, and lets presence-based validation distinguish "unset" from
/// "explicitly default".
#[must_use]
pub fn is_default_ffmpeg_max_input_slots(value: &u32) -> bool {
    *value == DEFAULT_FFMPEG_MAX_INPUT_SLOTS
}

/// Serde `skip_serializing_if` predicate: true when the output-slot count
/// equals its default, so the field is omitted from serialized output.
#[must_use]
pub fn is_default_ffmpeg_max_output_slots(value: &u32) -> bool {
    *value == DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS
}

/// Default runtime materialization fallback order.
///
/// The order is intentionally deterministic so managed-file realization remains
/// predictable across hosts and repeated sync runs.
pub const DEFAULT_MATERIALIZATION_PREFERENCE_ORDER: [MaterializationMethod; 4] = [
    MaterializationMethod::Hardlink,
    MaterializationMethod::Symlink,
    MaterializationMethod::Reflink,
    MaterializationMethod::Copy,
];

/// Default verify-on-read strategy list.
pub const DEFAULT_VERIFY_ON_READ: [VerifyStrategy; 2] =
    [VerifyStrategy::Modified, VerifyStrategy::Sample];

/// Default verify-on-read sampling denominator (1 out of N reads).
pub const DEFAULT_VERIFY_ON_READ_SAMPLE_DENOMINATOR: u64 = 100;

/// Default stale timeout (seconds) for the "stale" verify-on-read strategy.
pub const DEFAULT_VERIFY_ON_READ_STALE_TIMEOUT_SECS: u64 = 604_800;

/// Default reconstructed cache TTL (seconds).
/// Renamed from `DEFAULT_RECONSTRUCTED_BYTES_CACHE_TTL_SECS` to match CAS crate naming.
pub const DEFAULT_RECONSTRUCTED_CACHE_TTL_SECONDS: u64 = 3600;

/// Default TTL (seconds) for GitHub metadata entries in the user-wide tool
/// cache (1 day).
///
/// Metadata answers what the latest release of a tool is; a day keeps it
/// useful without letting a release go unnoticed for long. The content TTL is
/// separate and longer, because downloaded payloads are content-addressed.
pub const DEFAULT_TOOL_METADATA_CACHE_TTL_SECONDS: u64 = 86_400;

/// Whether instance keys use the conductor-owned secret by default.
pub const DEFAULT_INSTANCE_KEY_SECRET_USE: bool = true;

/// Whether the generated secret format is required by default.
pub const DEFAULT_INSTANCE_KEY_SECRET_REQUIRE_GENERATED_FORMAT: bool = true;

/// Serde default function for instance-key secret use.
#[must_use]
pub fn default_instance_key_secret_use() -> bool {
    DEFAULT_INSTANCE_KEY_SECRET_USE
}

/// Serde default function for the generated-format check.
#[must_use]
pub fn default_instance_key_secret_require_generated_format() -> bool {
    DEFAULT_INSTANCE_KEY_SECRET_REQUIRE_GENERATED_FORMAT
}

/// Default instance GC time-to-live in seconds (3 days).
///
/// A cached step is content-addressed, so this only governs how long an
/// unreferenced instance survives; three days keeps a working set warm across a
/// long weekend without pinning a store that has moved on.
pub const DEFAULT_INSTANCE_TTL_SECONDS: u64 = 259_200;

/// Default interval between background GC passes in seconds (1 day).
pub const DEFAULT_BACKGROUND_GC_INTERVAL_SECONDS: u64 = 86_400;

/// Default TTL (seconds) for unused provisioned tool entries in a workspace.
///
/// The conductor owns the sweep and its constant, so this delegates rather
/// than restating the number: a document that says nothing and a conductor
/// built with no override must age entries the same way.
pub const DEFAULT_PROVISIONED_TOOL_TTL_SECONDS: u64 =
    mediapm_conductor::provision::DEFAULT_PROVISION_TTL_SECONDS;

/// Serde default function for `runtime.lifecycle.provisioned_tool_ttl_seconds`.
#[must_use]
pub const fn default_provisioned_tool_ttl_seconds() -> u64 {
    DEFAULT_PROVISIONED_TOOL_TTL_SECONDS
}

/// Default profiler enabled state.
pub const DEFAULT_PROFILER_ENABLED: bool = false;

/// Default verify-materialization state.
pub const DEFAULT_VERIFY_MATERIALIZATION: bool = false;

/// Current persisted schema marker for `state.json`.
///
/// V5 removed the per-media `workflow_states` map: the conductor records what
/// each tool-call instance produced, so a copy in this document was a second
/// place for the same facts to live and drift.
pub const MEDIAPM_STATE_VERSION: u32 = 5;

/// Serde default function for state `version` field.
#[must_use]
pub fn default_mediapm_state_version() -> u32 {
    MEDIAPM_STATE_VERSION
}

/// Default path sanitization mode.
#[must_use]
pub fn default_path_sanitization() -> SanitizeNamesConfig {
    SanitizeNamesConfig::Inherit
}

/// Serde default function returning the materialization preference order.
#[must_use]
pub fn default_materialization_preference_order() -> Vec<MaterializationMethod> {
    DEFAULT_MATERIALIZATION_PREFERENCE_ORDER.to_vec()
}

/// Serde default function returning the verify-on-read strategy list.
#[must_use]
pub fn default_verify_on_read() -> Vec<VerifyStrategy> {
    DEFAULT_VERIFY_ON_READ.to_vec()
}

/// Serde default function returning the verify-on-read sampling denominator.
#[must_use]
pub fn default_verify_on_read_sample_denominator() -> u64 {
    DEFAULT_VERIFY_ON_READ_SAMPLE_DENOMINATOR
}

/// Serde default function returning the verify-on-read stale timeout seconds.
#[must_use]
pub fn default_verify_on_read_stale_timeout_secs() -> u64 {
    DEFAULT_VERIFY_ON_READ_STALE_TIMEOUT_SECS
}

/// Serde default function returning the reconstructed cache TTL seconds.
#[must_use]
pub fn default_reconstructed_cache_ttl_seconds() -> u64 {
    DEFAULT_RECONSTRUCTED_CACHE_TTL_SECONDS
}

/// Serde default function returning the tool metadata cache TTL seconds.
#[must_use]
pub fn default_tool_metadata_cache_ttl_seconds() -> u64 {
    DEFAULT_TOOL_METADATA_CACHE_TTL_SECONDS
}

/// Serde default function returning the instance TTL seconds.
#[must_use]
pub fn default_instance_ttl_seconds() -> u64 {
    DEFAULT_INSTANCE_TTL_SECONDS
}

/// Serde default function returning the background GC interval seconds.
#[must_use]
pub fn default_background_gc_interval_seconds() -> u64 {
    DEFAULT_BACKGROUND_GC_INTERVAL_SECONDS
}

/// Serde default function returning the profiler enabled state.
#[must_use]
pub fn default_profiler_enabled() -> bool {
    DEFAULT_PROFILER_ENABLED
}

/// Serde default function returning the verify-materialization state.
#[must_use]
pub fn default_verify_materialization() -> bool {
    DEFAULT_VERIFY_MATERIALIZATION
}

/// Default payload staging strategy: run the command under the provisioned
/// payload directory, so nothing is written into the step sandbox.
///
/// `in_place` is the strategy every document that predates the field ran with,
/// so a document that states nothing keeps behaving exactly as it did.
#[must_use]
pub fn default_payload_staging() -> PayloadStaging {
    PayloadStaging::InPlace
}

/// Serde default function returning the per-tool staging choice: inherit the
/// library-wide default.
///
/// A tool requirement that names no strategy takes the one the library names,
/// so `inherit` is the only default that does not decide something the document
/// did not.
#[must_use]
pub fn default_config_payload_staging() -> ConfigPayloadStaging {
    ConfigPayloadStaging::Inherit
}

/// Serde `skip_serializing_if` predicate: true when a tool takes the
/// library-wide staging default.
///
/// A tool that names no choice says nothing about staging, so writing
/// `payload_staging = "inherit"` into every requirement would make a document
/// restate the default on every tool that never asked.
#[must_use]
pub fn is_inherit_config_payload_staging(value: &ConfigPayloadStaging) -> bool {
    *value == ConfigPayloadStaging::Inherit
}

/// Default version spec for managed tools — "latest".
#[must_use]
pub fn default_tool_version_spec() -> mediapm_conductor::tools::provider::ConfigVersionSpec {
    mediapm_conductor::tools::provider::ConfigVersionSpec::Latest
}

/// Default auto-refresh setting for auth credentials.
///
/// When `true`, an expired access token is refreshed before any action that
/// needs a credential.
pub const DEFAULT_AUTH_AUTO_REFRESH: bool = true;

/// Serde default function for `auth.auto_refresh`.
#[must_use]
pub fn default_auth_auto_refresh() -> bool {
    DEFAULT_AUTH_AUTO_REFRESH
}

/// Default identity-cache TTL in seconds for any service that caches identity.
///
/// One day keeps a display name warm across routine runs without pinning a
/// stale name forever. Services that do not cache identity ignore this value.
pub const DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS: u64 = 86_400;

/// Serde default function for `auth.identity_cache_ttl_seconds`.
#[must_use]
pub fn default_auth_identity_cache_ttl_seconds() -> u64 {
    DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS
}

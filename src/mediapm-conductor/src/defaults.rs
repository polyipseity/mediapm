//! Centralized defaults for all conductor configuration.
//!
//! All config defaults live here so core config types can drop `Option`
//! wrappers and use concrete values directly.

use mediapm_cas::VerifyTriggerStrategy;

use crate::config::VerifyOnReadConfig;

/// Default conductor config directory name.
pub const DEFAULT_CONDUCTOR_DIR_NAME: &str = ".conductor";

/// Default CAS store directory inside `conductor_dir`.
pub const DEFAULT_CAS_STORE_DIR_NAME: &str = "store";

/// Default temporary files directory inside `conductor_dir`.
pub const DEFAULT_CONDUCTOR_TMP_DIR_NAME: &str = "tmp";

/// Default schema export directory inside `conductor_dir`.
pub const DEFAULT_CONDUCTOR_SCHEMA_DIR_NAME: &str = "schemas";

/// Default tools materialization directory inside `conductor_dir`.
pub const DEFAULT_CONDUCTOR_TOOLS_DIR_NAME: &str = "tools";

/// Default conductor state file name inside a runtime root.
pub const DEFAULT_CONDUCTOR_STATE_FILE_NAME: &str = "state.json";

/// Default maximum concurrent worker tasks.
pub const DEFAULT_WORKER_POOL_SIZE: usize = 4;

/// Default timeout for actor/task RPC calls (milliseconds).
pub const DEFAULT_RPC_TIMEOUT_MS: u64 = 300_000;

/// Default EWMA alpha for adaptive scheduler.
pub const DEFAULT_EWMA_ALPHA: f64 = 0.35;

/// Default estimated runtime in ms for unknown-cost steps.
pub const DEFAULT_UNKNOWN_STEP_COST_MS: f64 = 10.0;

/// Default scheduler trace ring-buffer capacity.
pub const DEFAULT_SCHEDULER_TRACE_CAPACITY: usize = 1024;

/// Default conductor maintenance interval in seconds (24h).
pub const DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS: u64 = 86_400;

/// Default conductor GC TTL (grace period) in seconds (3 days).
///
/// Instances unreferenced after this window are evicted. This is the same
/// grace period as [`DEFAULT_INSTANCE_TTL_SECONDS`], the
/// `runtime.lifecycle.instance_ttl_seconds` default: the facade's sweep and the
/// document policy must not disagree about how long an unreferenced instance
/// lives, so one constant carries both names.
pub const DEFAULT_CONDUCTOR_GC_TTL_SECONDS: u64 = DEFAULT_INSTANCE_TTL_SECONDS;

/// Default instance TTL in seconds (3 days).
///
/// This is the `runtime.lifecycle.instance_ttl_seconds` default: instances
/// unreferenced for this long are evicted.
pub const DEFAULT_INSTANCE_TTL_SECONDS: u64 = 259_200;

/// Default interval between CAS maintenance passes in seconds (24h).
pub const DEFAULT_CAS_MAINTENANCE_INTERVAL_SECONDS: u64 = 86_400;

/// Default TTL for unused provisioned tool entries in seconds (24h).
pub const DEFAULT_PROVISIONED_TOOL_TTL_SECONDS: u64 = 86_400;

/// Serde default for `runtime.lifecycle.instance_ttl_seconds`.
#[must_use]
pub const fn default_instance_ttl_seconds() -> u64 {
    DEFAULT_INSTANCE_TTL_SECONDS
}

/// Serde default for `runtime.lifecycle.conductor_maintenance_interval_seconds`.
#[must_use]
pub const fn default_conductor_maintenance_interval_seconds() -> u64 {
    DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS
}

/// Serde default for `runtime.lifecycle.cas_maintenance_interval_seconds`.
#[must_use]
pub const fn default_cas_maintenance_interval_seconds() -> u64 {
    DEFAULT_CAS_MAINTENANCE_INTERVAL_SECONDS
}

/// Serde default for `runtime.lifecycle.provisioned_tool_ttl_seconds`.
#[must_use]
pub const fn default_provisioned_tool_ttl_seconds() -> u64 {
    DEFAULT_PROVISIONED_TOOL_TTL_SECONDS
}

/// Serde default for `runtime.lifecycle.cas_reconstructed_cache_ttl_seconds`.
#[must_use]
pub const fn default_cas_reconstructed_cache_ttl_seconds() -> u64 {
    DEFAULT_CAS_RECONSTRUCTED_CACHE_TTL_SECONDS
}

/// Default TTL for the CAS reconstructed-bytes cache in seconds (1h).
pub const DEFAULT_CAS_RECONSTRUCTED_CACHE_TTL_SECONDS: u64 = 3_600;

/// Default maximum concurrent extraction tasks for tool content cache.
pub const DEFAULT_TOOL_CACHE_MAX_CONCURRENT: usize = 8;

/// Default generic cache entry TTL in seconds (7 days).
///
/// This is the fallback for a cache domain with no dedicated TTL, and the
/// engine-wide default of [`crate::cache::ENTRY_TTL_SECONDS`].
pub const DEFAULT_CACHE_ENTRY_TTL_SECONDS: u64 = 604_800;

/// Default tool content (downloaded payload) cache TTL in seconds (7 days).
///
/// Payloads are content-addressed, so a domain holding them can keep an entry
/// much longer than one holding a resolved answer.
pub const DEFAULT_TOOL_CONTENT_CACHE_TTL_SECONDS: u64 = 604_800;

/// Default tool metadata (resolved version/tag) cache TTL in seconds (1 day).
///
/// A day keeps a resolved answer useful without letting a release go
/// unnoticed for long.
pub const DEFAULT_TOOL_METADATA_CACHE_TTL_SECONDS: u64 = 86_400;

/// Default interval between background cache prune passes in seconds (1 day).
///
/// This schedules the background loop only: it shortens no domain TTL and
/// gates no manual prune.
pub const DEFAULT_CACHE_PRUNE_INTERVAL_SECONDS: u64 = 86_400;

/// Default denominator for the sampled verify-on-read strategy.
///
/// A one-in-1024 sample keeps verification cheap while still checking a
/// deterministic spread of reads.
pub const DEFAULT_VERIFY_SAMPLE_DENOMINATOR: u32 = 1024;

/// Default stale timeout, in seconds, for the stale verify-on-read strategy
/// (30 days).
pub const DEFAULT_VERIFY_STALE_TIMEOUT_SECONDS: u64 = 2_592_000;

/// Strategies a cache uses when the caller names none.
///
/// Derives from the same [`VerifyOnReadConfig`] default a document without a
/// policy resolves to, so an open that does not carry a document verifies the
/// same way as an unset document.
#[must_use]
pub fn default_verify_strategies() -> Vec<VerifyTriggerStrategy> {
    VerifyOnReadConfig::default().to_verify_strategies()
}

/// Default (primary) output variant name.
pub const DEFAULT_OUTPUT_VARIANT: &str = "primary";

/// Whether captured step outputs are written by default.
pub const DEFAULT_STEP_OUTPUT_SAVE: bool = true;

/// Default retention for written step-output run directories, in seconds
/// (seven days).
pub const DEFAULT_STEP_OUTPUT_RETENTION_SECONDS: u64 = 604_800;

/// Serde default for the step-output save switch.
#[must_use]
pub const fn default_step_output_save() -> bool {
    DEFAULT_STEP_OUTPUT_SAVE
}

/// Serde default for the step-output retention in seconds.
#[must_use]
pub const fn default_step_output_retention_seconds() -> Option<u64> {
    Some(DEFAULT_STEP_OUTPUT_RETENTION_SECONDS)
}

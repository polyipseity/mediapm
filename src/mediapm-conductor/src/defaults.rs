//! Centralized defaults for all conductor configuration.
//!
//! All config defaults live here so core config types can drop `Option`
//! wrappers and use concrete values directly.

use mediapm_cas::VerifyTriggerStrategy;

use crate::config::VerifyStrategy;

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

/// Default GC interval in seconds (24h).
pub const DEFAULT_CONDUCTOR_GC_INTERVAL_SECONDS: u64 = 86_400;

/// Default conductor GC TTL (grace period) in seconds (7 days).
/// Instances unreferenced after this window are evicted.
pub const DEFAULT_CONDUCTOR_GC_TTL_SECONDS: u64 = 604_800;

/// Default maximum concurrent extraction tasks for tool content cache.
pub const DEFAULT_TOOL_CACHE_MAX_CONCURRENT: usize = 8;

/// Default verify-on-read strategies for conductor caches.
///
/// Matches the mediapm surface: check once after a restart or a changed
/// artifact, plus a deterministic one-in-a-hundred sample.
pub const DEFAULT_VERIFY_ON_READ: [VerifyStrategy; 2] =
    [VerifyStrategy::Modified, VerifyStrategy::Sample];

/// Default denominator for the sampled verify-on-read strategy.
///
/// Typed as the CAS denominator so the default cannot state a rate the CAS
/// cannot represent.
pub const DEFAULT_VERIFY_ON_READ_SAMPLE_DENOMINATOR: u32 = 100;

/// Default stale timeout, in seconds, for the stale verify-on-read strategy.
pub const DEFAULT_VERIFY_ON_READ_STALE_TIMEOUT_SECS: u64 = 604_800;

/// Serde default for the verify-on-read strategy list.
#[must_use]
pub fn default_verify_on_read() -> Vec<VerifyStrategy> {
    DEFAULT_VERIFY_ON_READ.to_vec()
}

/// Serde default for the sampled verify-on-read denominator.
#[must_use]
pub fn default_verify_on_read_sample_denominator() -> u64 {
    u64::from(DEFAULT_VERIFY_ON_READ_SAMPLE_DENOMINATOR)
}

/// Serde default for the stale verify-on-read timeout in seconds.
#[must_use]
pub fn default_verify_on_read_stale_timeout_secs() -> u64 {
    DEFAULT_VERIFY_ON_READ_STALE_TIMEOUT_SECS
}

/// Strategies a cache uses when the caller names none.
///
/// Derives from the same constants as the config defaults, so an open that
/// does not carry a document verifies the same way as an unset document.
#[must_use]
pub fn default_verify_strategies() -> Vec<VerifyTriggerStrategy> {
    vec![
        VerifyTriggerStrategy::Modified,
        VerifyTriggerStrategy::Sample {
            denominator: DEFAULT_VERIFY_ON_READ_SAMPLE_DENOMINATOR.max(1),
        },
    ]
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

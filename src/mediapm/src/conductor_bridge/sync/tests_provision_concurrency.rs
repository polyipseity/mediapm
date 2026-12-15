//! The bound on how many provisioning entries run at once.
//!
//! Tool sync has no reader of its own: `TaskPool::for_tool_provisioning` owns
//! `MEDIAPM_TOOL_PROVISION_CONCURRENCY`, so these tests pin the routing policy
//! at the sync seam. An unset (or zero) value means every entry starts; a
//! positive value caps the concurrent entries.

use mediapm_conductor::TaskPool;
use mediapm_conductor::task_pool::ENV_TOOL_PROVISION_CONCURRENCY;

/// Restores one environment variable on drop.
///
/// The caller holds the process env lock for the guard's whole lifetime.
struct EnvVarGuard {
    /// Value the variable held before the mutation, if any.
    previous: Option<std::ffi::OsString>,
}

impl EnvVarGuard {
    /// Sets the concurrency cap to `value` for the guard's lifetime.
    fn set(value: &str) -> Self {
        let previous = std::env::var_os(ENV_TOOL_PROVISION_CONCURRENCY);
        // SAFETY: the caller holds the process-wide env lock.
        unsafe { std::env::set_var(ENV_TOOL_PROVISION_CONCURRENCY, value) };
        Self { previous }
    }

    /// Removes the concurrency cap for the guard's lifetime.
    fn remove() -> Self {
        let previous = std::env::var_os(ENV_TOOL_PROVISION_CONCURRENCY);
        // SAFETY: the caller holds the process-wide env lock.
        unsafe { std::env::remove_var(ENV_TOOL_PROVISION_CONCURRENCY) };
        Self { previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        // SAFETY: the caller still holds the process-wide env lock.
        unsafe {
            match &self.previous {
                Some(value) => std::env::set_var(ENV_TOOL_PROVISION_CONCURRENCY, value),
                None => std::env::remove_var(ENV_TOOL_PROVISION_CONCURRENCY),
            }
        }
    }
}

#[test]
fn tool_provisioning_pool_is_uncapped_by_default() {
    let _env = crate::example_isolation::lock_process_env();
    let _guard = EnvVarGuard::remove();
    assert_eq!(
        TaskPool::for_tool_provisioning().io_cap(),
        None,
        "unset means every entry starts, with no host-derived default cap"
    );
}

#[test]
fn tool_provisioning_pool_honours_the_env_cap() {
    let _env = crate::example_isolation::lock_process_env();
    let _guard = EnvVarGuard::set("2");
    assert_eq!(
        TaskPool::for_tool_provisioning().io_cap(),
        Some(2),
        "a positive value caps the concurrent entries"
    );
}

#[test]
fn tool_provisioning_pool_treats_zero_as_uncapped() {
    let _env = crate::example_isolation::lock_process_env();
    let _guard = EnvVarGuard::set("0");
    assert_eq!(
        TaskPool::for_tool_provisioning().io_cap(),
        None,
        "zero means every entry starts, like unset"
    );
}

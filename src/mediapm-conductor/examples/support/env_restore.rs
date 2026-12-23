//! Environment-variable guard shared by the conductor examples' tests.

use std::ffi::OsString;

/// An environment variable removed for a test and restored when it drops.
///
/// The caller holds the process-wide environment lock for at least as long
/// as this guard lives: the lock local is declared first, and locals drop
/// in reverse declaration order, so the restore runs while the lock is
/// still held.
pub(crate) struct EnvVarRestore {
    /// Variable this guard owns.
    name: &'static str,
    /// Value the variable held before this guard removed it.
    previous: Option<OsString>,
}

impl EnvVarRestore {
    /// Removes `name` for the guard's lifetime.
    pub(crate) fn unset(name: &'static str) -> Self {
        let previous = std::env::var_os(name);
        // SAFETY: the caller holds the process-wide environment lock.
        unsafe { std::env::remove_var(name) };
        Self { name, previous }
    }
}

impl Drop for EnvVarRestore {
    fn drop(&mut self) {
        // SAFETY: the caller's lock guard is still held; see the struct docs.
        match &self.previous {
            Some(value) => unsafe { std::env::set_var(self.name, value) },
            None => unsafe { std::env::remove_var(self.name) },
        }
    }
}

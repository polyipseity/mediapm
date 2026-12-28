//! Isolation helpers for `mediapm` examples and examples-as-tests.
//!
//! Sets `MEDIAPM_EXAMPLE_*` env overrides to [`mediapm_utils::temp`] directories
//! and also overrides the real user-scope env vars (`MEDIAPM_USER_CACHE_DIR`,
//! `MEDIAPM_USER_CONFIG_DIR`) so isolated runs never touch real OS user dirs.
//! Explicit `cargo run --example` runs (no guard) resolve the real OS user cache
//! unless `MEDIAPM_EXAMPLE_CACHE_ROOT` is set; the real user config/cache dirs
//! are then resolved from platform dirs or the real `MEDIAPM_USER_*` env vars.
//! See `.agents/instructions/temp-and-paths.instructions.md`.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

pub use mediapm_utils::temp::remove_dir_all_with_retry;

/// Env var overriding the example output root (workspace directory the example mutates).
pub const OUTPUT_ROOT_ENV: &str = "MEDIAPM_EXAMPLE_OUTPUT_ROOT";

/// Env var overriding the user-level tool download cache root for example runs.
pub const CACHE_ROOT_ENV: &str = "MEDIAPM_EXAMPLE_CACHE_ROOT";

/// Env var overriding the user-scope config root directory for example runs.
pub const USER_CONFIG_DIR_ENV: &str = crate::config::user_config::USER_CONFIG_DIR_ENV;

/// Env var overriding the user-scope cache root directory for CLI/runtime runs.
pub const USER_CACHE_DIR_ENV: &str = "MEDIAPM_USER_CACHE_DIR";

/// Process-wide lock serializing `MEDIAPM_EXAMPLE_*` env mutation.
///
/// Examples-as-tests run embedded in one process and can execute in parallel
/// (cargo test threads; nextest runs one process per test). Every
/// [`IsolatedExampleRoots`] guard holds this lock for its whole lifetime, and
/// tests that mutate env directly must hold it via [`lock_process_env`], so an
/// env read inside a test can never observe another test's overrides or a
/// guard's half-restored state.
static ENV_LOCK: LazyLock<parking_lot::ReentrantMutex<()>> =
    LazyLock::new(|| parking_lot::ReentrantMutex::new(()));

/// Acquires the process-wide env lock for direct env mutation outside a guard.
pub fn lock_process_env() -> parking_lot::ReentrantMutexGuard<'static, ()> {
    ENV_LOCK.lock()
}

/// Borrows the process-wide env lock.
///
/// [`lock_process_env`] acquires it; this accessor hands out the same static to
/// a caller that must name the mutex it locks rather than take an implicit one.
/// `mediapm-test-support`'s `SeamGuard::new` takes its lock as a required
/// argument and is that caller: the provider seam tests below hold this lock
/// while reading the seam variables, so a seam guard taken under an independent
/// mutex would race them.
#[must_use]
pub fn env_lock() -> &'static parking_lot::ReentrantMutex<()> {
    &ENV_LOCK
}

/// Example user-level tool download cache root.
///
/// Honors [`CACHE_ROOT_ENV`] (set by [`IsolatedExampleRoots::with_cache`] for
/// hermetic examples-as-test runs) and otherwise resolves the real persistent
/// OS user-level cache via
/// [`mediapm_conductor::cache_user_level::default_mediapm_user_download_cache_root`],
/// so explicit `cargo run --example` runs share the cache with regular mediapm
/// syncs and persist downloaded tools across runs.
///
/// # Panics
///
/// Panics when the env override is unset and the OS cache directory cannot be
/// determined (mirrors the production sync error).
#[must_use]
pub fn user_level_cache_root() -> PathBuf {
    std::env::var_os(CACHE_ROOT_ENV).map_or_else(
        || {
            mediapm_conductor::cache_user_level::default_mediapm_user_download_cache_root()
                .expect("could not determine default user-level tool cache root")
        },
        PathBuf::from,
    )
}

/// Whether the example runs against an isolated (hermetic) cache root.
///
/// True exactly when [`CACHE_ROOT_ENV`] is present, i.e. inside
/// examples-as-tests using [`IsolatedExampleRoots::with_cache`]. Explicit
/// `cargo run --example` runs (env unset) resolve `false`, meaning the real
/// user-level cache is in use.
#[must_use]
pub fn uses_isolated_cache_root() -> bool {
    std::env::var_os(CACHE_ROOT_ENV).is_some()
}

/// RAII guard pointing example env vars at unique prefixed tempdirs for one test run.
pub struct IsolatedExampleRoots {
    output_dir: mediapm_utils::temp::ManagedTempDir,
    cache_dir: Option<mediapm_utils::temp::ManagedTempDir>,
    user_config_dir: Option<mediapm_utils::temp::ManagedTempDir>,
    previous_output_root: Option<OsString>,
    previous_cache_root: Option<OsString>,
    previous_user_cache_dir: Option<OsString>,
    previous_user_config_dir: Option<OsString>,
    // Declared last so it drops last: env restore and tempdir cleanup in
    // `Drop` run while the process-wide env lock is still held.
    _env_lock: parking_lot::ReentrantMutexGuard<'static, ()>,
}

impl IsolatedExampleRoots {
    /// Isolates output, user-level tool-download cache, and user config roots.
    ///
    /// # Panics
    ///
    /// Panics when a prefixed tempdir cannot be created.
    #[must_use]
    pub fn with_cache() -> Self {
        let env_lock = lock_process_env();
        let output_dir = mediapm_utils::temp::output_dir().expect("create temp output root");
        let cache_dir = mediapm_utils::temp::cache_dir().expect("create temp cache root");
        let user_config_dir = mediapm_utils::temp::output_dir().expect("create temp config root");
        let previous_output_root = std::env::var_os(OUTPUT_ROOT_ENV);
        let previous_cache_root = std::env::var_os(CACHE_ROOT_ENV);
        let previous_user_cache_dir = std::env::var_os(USER_CACHE_DIR_ENV);
        let previous_user_config_dir = std::env::var_os(USER_CONFIG_DIR_ENV);
        // SAFETY: test/example guard scopes env overrides to this struct's lifetime.
        unsafe {
            std::env::set_var(OUTPUT_ROOT_ENV, output_dir.path());
            std::env::set_var(CACHE_ROOT_ENV, cache_dir.path());
            std::env::set_var(USER_CACHE_DIR_ENV, cache_dir.path());
            std::env::set_var(USER_CONFIG_DIR_ENV, user_config_dir.path());
        }
        Self {
            output_dir,
            cache_dir: Some(cache_dir),
            user_config_dir: Some(user_config_dir),
            previous_output_root,
            previous_cache_root,
            previous_user_cache_dir,
            previous_user_config_dir,
            _env_lock: env_lock,
        }
    }

    /// Isolates the output root and user-scope cache/config roots.
    ///
    /// # Panics
    ///
    /// Panics when a prefixed tempdir cannot be created.
    #[must_use]
    pub fn output_only() -> Self {
        let env_lock = lock_process_env();
        let output_dir = mediapm_utils::temp::output_dir().expect("create temp output root");
        let cache_dir = mediapm_utils::temp::cache_dir().expect("create temp cache root");
        let user_config_dir = mediapm_utils::temp::output_dir().expect("create temp config root");
        let previous_output_root = std::env::var_os(OUTPUT_ROOT_ENV);
        let previous_cache_root = std::env::var_os(CACHE_ROOT_ENV);
        let previous_user_cache_dir = std::env::var_os(USER_CACHE_DIR_ENV);
        let previous_user_config_dir = std::env::var_os(USER_CONFIG_DIR_ENV);
        // SAFETY: test/example guard scopes env overrides to this struct's lifetime.
        unsafe {
            std::env::set_var(OUTPUT_ROOT_ENV, output_dir.path());
            std::env::set_var(CACHE_ROOT_ENV, cache_dir.path());
            std::env::set_var(USER_CACHE_DIR_ENV, cache_dir.path());
            std::env::set_var(USER_CONFIG_DIR_ENV, user_config_dir.path());
        }
        Self {
            output_dir,
            cache_dir: Some(cache_dir),
            user_config_dir: Some(user_config_dir),
            previous_output_root,
            previous_cache_root,
            previous_user_cache_dir,
            previous_user_config_dir,
            _env_lock: env_lock,
        }
    }

    /// Isolated output root path (the effective workspace / output directory).
    #[must_use]
    pub fn output_root_path(&self) -> &Path {
        self.output_dir.path()
    }

    /// Isolated user-level download cache path.
    #[must_use]
    pub fn cache_root_path(&self) -> Option<&Path> {
        self.cache_dir.as_ref().map(|cache_dir| cache_dir.path())
    }

    /// Isolated user-scope config directory path.
    #[must_use]
    pub fn user_config_dir_path(&self) -> Option<&Path> {
        self.user_config_dir.as_ref().map(|dir| dir.path())
    }
}

impl Drop for IsolatedExampleRoots {
    fn drop(&mut self) {
        // SAFETY: restore prior env values before deleting tempdirs.
        unsafe {
            match &self.previous_output_root {
                Some(value) => std::env::set_var(OUTPUT_ROOT_ENV, value),
                None => std::env::remove_var(OUTPUT_ROOT_ENV),
            }
            match &self.previous_cache_root {
                Some(value) => std::env::set_var(CACHE_ROOT_ENV, value),
                None => std::env::remove_var(CACHE_ROOT_ENV),
            }
            match &self.previous_user_cache_dir {
                Some(value) => std::env::set_var(USER_CACHE_DIR_ENV, value),
                None => std::env::remove_var(USER_CACHE_DIR_ENV),
            }
            match &self.previous_user_config_dir {
                Some(value) => std::env::set_var(USER_CONFIG_DIR_ENV, value),
                None => std::env::remove_var(USER_CONFIG_DIR_ENV),
            }
        }

        let _ = remove_dir_all_with_retry(self.output_dir.path());
        if let Some(cache_dir) = &self.cache_dir {
            let _ = remove_dir_all_with_retry(cache_dir.path());
        }
        if let Some(user_config_dir) = &self.user_config_dir {
            let _ = remove_dir_all_with_retry(user_config_dir.path());
        }
    }
}

/// Creates a prefixed output tempdir for share-violation fallbacks during manual runs.
///
/// # Errors
///
/// Returns [`std::io::Error`] when the directory cannot be created.
pub fn isolated_output_dir() -> std::io::Result<(mediapm_utils::temp::ManagedTempDir, PathBuf)> {
    let dir = mediapm_utils::temp::output_dir()?;
    let path = dir.path().to_path_buf();
    Ok((dir, path))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Restores `CACHE_ROOT_ENV` to its prior value; every env-mutating test
    /// below holds [`lock_process_env`] for its whole body.
    fn restore_cache_root_env(previous: Option<OsString>) {
        // SAFETY: env mutation is serialized by the process-wide env lock.
        unsafe {
            match previous {
                Some(value) => std::env::set_var(CACHE_ROOT_ENV, value),
                None => std::env::remove_var(CACHE_ROOT_ENV),
            }
        }
    }

    #[test]
    fn user_level_cache_root_unset_uses_real_user_cache() {
        let _lock = lock_process_env();
        let previous = std::env::var_os(CACHE_ROOT_ENV);
        // SAFETY: env mutation is serialized by the process-wide env lock.
        unsafe {
            std::env::remove_var(CACHE_ROOT_ENV);
        }
        let expected =
            mediapm_conductor::cache_user_level::default_mediapm_user_download_cache_root()
                .expect("could not determine default user-level tool cache root");
        assert_eq!(user_level_cache_root(), expected);
        restore_cache_root_env(previous);
    }

    #[test]
    fn user_level_cache_dir_override_wins() {
        let _lock = lock_process_env();
        let previous = std::env::var_os(CACHE_ROOT_ENV);
        // SAFETY: env mutation is serialized by the process-wide env lock.
        unsafe {
            std::env::set_var(CACHE_ROOT_ENV, "/tmp/example-cache-override");
        }
        assert_eq!(user_level_cache_root(), PathBuf::from("/tmp/example-cache-override"));
        restore_cache_root_env(previous);
    }

    #[test]
    fn uses_isolated_cache_root_true_when_env_set() {
        let _lock = lock_process_env();
        let previous = std::env::var_os(CACHE_ROOT_ENV);
        // SAFETY: env mutation is serialized by the process-wide env lock.
        unsafe {
            std::env::set_var(CACHE_ROOT_ENV, "/tmp/example-cache-override");
        }
        assert!(uses_isolated_cache_root());
        restore_cache_root_env(previous);
    }

    #[test]
    fn uses_isolated_cache_root_false_when_unset() {
        let _lock = lock_process_env();
        let previous = std::env::var_os(CACHE_ROOT_ENV);
        // SAFETY: env mutation is serialized by the process-wide env lock.
        unsafe {
            std::env::remove_var(CACHE_ROOT_ENV);
        }
        assert!(!uses_isolated_cache_root());
        restore_cache_root_env(previous);
    }

    #[test]
    fn isolated_roots_restore_env_and_cleanup() {
        let previous_output = std::env::var_os(OUTPUT_ROOT_ENV);
        let previous_cache = std::env::var_os(CACHE_ROOT_ENV);
        let previous_user_cache = std::env::var_os(USER_CACHE_DIR_ENV);
        let previous_config = std::env::var_os(USER_CONFIG_DIR_ENV);
        let guard = IsolatedExampleRoots::with_cache();
        assert!(std::env::var_os(OUTPUT_ROOT_ENV).is_some());
        assert!(std::env::var_os(CACHE_ROOT_ENV).is_some());
        assert!(std::env::var_os(USER_CACHE_DIR_ENV).is_some());
        assert!(std::env::var_os(USER_CONFIG_DIR_ENV).is_some());
        drop(guard);
        assert_eq!(std::env::var_os(OUTPUT_ROOT_ENV), previous_output);
        assert_eq!(std::env::var_os(CACHE_ROOT_ENV), previous_cache);
        assert_eq!(std::env::var_os(USER_CACHE_DIR_ENV), previous_user_cache);
        assert_eq!(std::env::var_os(USER_CONFIG_DIR_ENV), previous_config);
    }

    #[test]
    fn isolated_roots_override_cache_and_config_dirs_in_temp_roots() {
        let real_cache =
            mediapm_conductor::cache_user_level::default_mediapm_user_download_cache_root();
        let real_config = crate::config::user_config::user_config_dir_with(None).ok();
        let guard = IsolatedExampleRoots::with_cache();
        let cache = guard.cache_root_path().expect("cache root");
        let config = guard.user_config_dir_path().expect("config root");
        assert!(cache.is_absolute());
        assert!(config.is_absolute());
        assert_ne!(Some(cache), real_cache.as_deref());
        if let Some(real_config) = real_config.as_deref() {
            assert_ne!(config, real_config);
        }
        assert_eq!(std::env::var_os(USER_CACHE_DIR_ENV).as_deref(), Some(cache.as_os_str()));
        assert_eq!(std::env::var_os(USER_CONFIG_DIR_ENV).as_deref(), Some(config.as_os_str()));
        assert_ne!(cache, guard.output_root_path(), "output-root isolation stays separate");
        assert_ne!(config, guard.output_root_path(), "output-root isolation stays separate");

        // Ensure layout in isolated dirs creates files there only.
        let paths =
            crate::global::ensure_global_directory_layout_with_overrides(Some(cache), Some(config))
                .expect("ensure isolated layout");
        assert!(paths.tool_cache_store_dir().is_dir());
        assert!(paths.user_config_file().is_file());
        assert!(cache.join("schemas/user-cache-tools/v2.schema.json").is_file());
        assert!(cache.join("schemas/user-cache-tool-metadata/v2.schema.json").is_file());
        assert!(config.join("schemas/user-config/v1.schema.json").is_file());
        assert!(config.join("config.json").is_file());
        assert!(!cache.join("tools.v2.schema.json").exists());
        assert!(!cache.join("tool_metadata.v2.schema.json").exists());
        assert!(!config.join("config.v1.schema.json").exists());
    }
}

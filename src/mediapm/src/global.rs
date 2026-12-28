//! User-scoped global directory layout for `mediapm`.
//!
//! This module centralizes where cross-workspace, user-owned `mediapm` cache
//! artifacts live.
//!
//! Cache layout under the resolved root:
//! - `<root>/cache/store/` — CAS payload objects
//! - `<root>/cache/tools.json` — default managed-tool metadata index
//!
//! This user-level managed-download cache is intentionally separate from the
//! workspace conductor tool-content cache (`<mediapm_dir>/tools/` for
//! mediapm-driven runs, `<conductor_dir>/tools/` for standalone conductor).
//! These cache domains must never be treated as interchangeable paths.

use std::path::{Path, PathBuf};

use mediapm_conductor::cache::Cache;
use mediapm_conductor::cache_user_level::default_mediapm_user_download_cache_root;
use mediapm_conductor::error::ConductorError;

use crate::config::MediaRuntimeStorage;
use crate::config::user_config::UserCacheTimings;

/// TTL policy for the domains of the user-wide tool download cache.
///
/// The policy itself is conductor-owned
/// ([`mediapm_conductor::cache_user_level::CacheTtls`]); re-exporting it keeps
/// every mediapm path that names `crate::global::CacheTtls` working unchanged.
pub use mediapm_conductor::cache_user_level::CacheTtls;

impl From<UserCacheTimings> for CacheTtls {
    /// Maps the resolved user-scope timings onto the conductor cache policy.
    ///
    /// The generic entry TTL is the fallback for a domain without a dedicated
    /// TTL, while the tool content and tool metadata domains use their
    /// dedicated fields. The prune interval is carried for the background loop
    /// and does not affect any domain TTL.
    fn from(timings: UserCacheTimings) -> Self {
        Self {
            entry_seconds: timings.cache_entry_ttl_seconds,
            metadata_seconds: timings.tool_metadata_cache_ttl_seconds,
            content_seconds: timings.tool_content_cache_ttl_seconds,
            prune_interval_seconds: timings.cache_prune_interval_seconds,
        }
    }
}

/// Compatibility forwarder for the former inherent
/// `CacheTtls::from_user_timings`.
///
/// `CacheTtls` is now conductor-owned while `UserCacheTimings` stays
/// mediapm-owned, so the constructor cannot be inherent on the foreign type.
/// This extension trait keeps the old callable name for code that imports it.
pub trait CacheTtlsFromUserTimings {
    /// Maps the resolved user-scope timings onto the conductor cache policy.
    #[must_use]
    fn from_user_timings(timings: UserCacheTimings) -> Self;
}

impl CacheTtlsFromUserTimings for CacheTtls {
    fn from_user_timings(timings: UserCacheTimings) -> Self {
        Self::from(timings)
    }
}

/// Git hash of the mediapm build, embedded at compile time.
/// Used as the canonical version for builtin tools (media-tagger).
/// Empty (`""`) when git was unavailable at build time.
pub const MEDIAPM_GIT_HASH: &str = env!("MEDIAPM_GIT_HASH");

/// Canonical user-scope directory paths for one user profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaPmGlobalPaths {
    /// User-scope cache root directory.
    pub user_cache_dir: PathBuf,
    /// User-scope config root directory.
    pub user_config_dir: PathBuf,
}

impl MediaPmGlobalPaths {
    /// Builds canonical global paths from one OS cache-base directory.
    #[must_use]
    pub fn from_cache_base_dir(cache_base_dir: impl Into<PathBuf>) -> Self {
        let user_cache_dir = cache_base_dir.into().join("mediapm");
        let (user_config_dir, _config_file) = default_user_config_paths();
        Self { user_cache_dir, user_config_dir }
    }

    /// Builds canonical global paths from one data-base directory.
    #[must_use]
    pub fn from_data_base_dir(data_base_dir: impl Into<PathBuf>) -> Self {
        Self::from_cache_base_dir(data_base_dir)
    }

    /// Builds canonical global paths from one resolved cache root.
    #[must_use]
    pub fn from_user_tool_cache_dir(user_tool_cache_dir: impl Into<PathBuf>) -> Self {
        let user_cache_dir = user_tool_cache_dir.into();
        let (user_config_dir, _config_file) = default_user_config_paths();
        Self { user_cache_dir, user_config_dir }
    }

    fn with_user_config_dir(mut self, user_config_dir: PathBuf) -> Self {
        self.user_config_dir = user_config_dir;
        self
    }

    /// Returns the user config file path inside the config dir.
    #[must_use]
    pub fn user_config_file(&self) -> PathBuf {
        self.user_config_dir.join("config.json")
    }

    /// Returns the internal tool-cache store directory.
    #[must_use]
    pub fn tool_cache_store_dir(&self) -> PathBuf {
        self.user_tool_cache_dir().join("store")
    }

    /// Returns the internal tool metadata/content index directory.
    #[must_use]
    pub fn user_tool_cache_dir(&self) -> PathBuf {
        self.user_cache_dir.clone()
    }

    /// Returns the internal tool cache index path.
    #[must_use]
    pub fn tool_cache_index(&self) -> PathBuf {
        self.user_tool_cache_dir().join("tools.json")
    }

    /// Resolves default global-directory paths for the current user profile.
    #[must_use]
    pub fn resolve_default() -> Option<Self> {
        Self::resolve_with_overrides(None, None)
    }

    /// Resolves global-directory paths, honoring a caller-supplied cache root.
    #[must_use]
    pub fn resolve(cache_root_override: Option<&Path>) -> Option<Self> {
        Self::resolve_with_overrides(cache_root_override, None)
    }

    /// Resolves global-directory paths, honoring cache-root and config-dir overrides.
    #[must_use]
    pub fn resolve_with_overrides(
        cache_root_override: Option<&Path>,
        user_config_dir_override: Option<&Path>,
    ) -> Option<Self> {
        let mut paths = match cache_root_override {
            Some(root) => Self::from_user_tool_cache_dir(root),
            None => {
                default_mediapm_user_download_cache_root().map(Self::from_user_tool_cache_dir)?
            }
        };
        if let Some(dir) = user_config_dir_override {
            paths = paths.with_user_config_dir(dir.to_path_buf());
        } else {
            let (user_config_dir, _file) = default_user_config_paths();
            paths.user_config_dir = user_config_dir;
        }
        Some(paths)
    }
}

fn default_user_config_paths() -> (PathBuf, PathBuf) {
    let dir = crate::config::user_config::user_config_dir_with(None)
        .unwrap_or_else(|_| PathBuf::from("mediapm"));
    let file = dir.join("config.json");
    (dir, file)
}

/// Ensures that the global directory layout exists on disk.
///
/// # Errors
///
/// Returns `std::io::Error` if directory creation fails or the global cache
/// root cannot be resolved.
pub fn ensure_global_directory_layout(
    cache_root_override: Option<&Path>,
) -> Result<(), std::io::Error> {
    let _ = ensure_global_directory_layout_with_overrides(cache_root_override, None)
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    Ok(())
}

/// Ensures the global cache layout and user config dir/file exist.
///
/// Cache directories are always created. The user config file is created only
/// when missing; an existing config is preserved.
///
/// # Errors
///
/// Returns an error if directory creation fails or the config cannot be
/// resolved or written.
pub fn ensure_global_directory_layout_with_overrides(
    cache_root_override: Option<&Path>,
    user_config_dir_override: Option<&Path>,
) -> Result<MediaPmGlobalPaths, anyhow::Error> {
    let paths =
        MediaPmGlobalPaths::resolve_with_overrides(cache_root_override, user_config_dir_override)
            .ok_or_else(|| {
            anyhow::anyhow!("cannot resolve global cache root or user config directory")
        })?;
    migrate_legacy_cache_layout(&paths.user_cache_dir)?;
    std::fs::create_dir_all(paths.tool_cache_store_dir()).map_err(|source| {
        anyhow::anyhow!(
            "creating global tool cache store '{}' failed: {source}",
            paths.tool_cache_store_dir().display()
        )
    })?;
    ensure_user_cache_index_schemas(&paths.user_cache_dir)?;
    crate::config::user_config::load_user_config_at(&paths.user_config_file()).map_err(
        |error| {
            anyhow::anyhow!(
                "initializing user config '{}' failed: {error}",
                paths.user_config_file().display()
            )
        },
    )?;
    Ok(paths)
}

fn migrate_legacy_cache_layout(user_cache_dir: &Path) -> Result<(), anyhow::Error> {
    let legacy = user_cache_dir.join("cache");
    if !legacy.is_dir() {
        return Ok(());
    }
    for name in ["tools.json", "tool_metadata.json"] {
        let from = legacy.join(name);
        let to = user_cache_dir.join(name);
        if from.is_file() && !to.exists() && std::fs::rename(&from, &to).is_err() {
            std::fs::copy(&from, &to).and_then(|_| std::fs::remove_file(&from)).map_err(
                |source| {
                    anyhow::anyhow!(
                        "migrating legacy cache file '{}' failed: {source}",
                        from.display()
                    )
                },
            )?;
        }
    }
    let legacy_store = legacy.join("store");
    let new_store = user_cache_dir.join("store");
    if legacy_store.is_dir()
        && !new_store.exists()
        && std::fs::rename(&legacy_store, &new_store).is_err()
    {
        copy_dir_recursive(&legacy_store, &new_store).map_err(|source| {
            anyhow::anyhow!(
                "migrating legacy cache store '{}' failed: {source}",
                legacy_store.display()
            )
        })?;
        let _ = std::fs::remove_dir_all(&legacy_store);
    }
    let _ = std::fs::remove_dir(&legacy);
    Ok(())
}

fn ensure_user_cache_index_schemas(user_cache_dir: &Path) -> Result<(), anyhow::Error> {
    for (domain, index_file) in [
        (
            crate::user_cache_schema::UserCacheDomain::Tools,
            mediapm_conductor::cache_user_level::TOOL_CONTENT_INDEX_FILE_NAME,
        ),
        (
            crate::user_cache_schema::UserCacheDomain::ToolMetadata,
            mediapm_conductor::cache_user_level::TOOL_METADATA_INDEX_FILE_NAME,
        ),
    ] {
        let index_path = user_cache_dir.join(index_file);
        let stem = index_path.file_stem().and_then(|s| s.to_str()).unwrap_or("index");
        // Write all readable schema versions next to data file.
        let mut current_schema_name = None;
        for (version, schema) in crate::user_cache_schema::json_schema_values(domain) {
            let name = format!("{stem}.v{version}.schema.json");
            let schema_path = user_cache_dir.join(&name);
            let mut bytes = serde_json::to_vec_pretty(&schema).map_err(|e| {
                anyhow::anyhow!("encoding user cache schema '{}': {e}", schema_path.display())
            })?;
            bytes.push(b'\n');
            if !std::fs::read(&schema_path).is_ok_and(|existing| existing == bytes) {
                mediapm_utils::fs::write_bytes_atomically(&schema_path, &bytes).map_err(|e| {
                    anyhow::anyhow!("writing user cache schema '{}': {e}", schema_path.display())
                })?;
            }
            current_schema_name = Some(name);
        }
        let Some(current_schema_name) = current_schema_name else {
            continue;
        };
        // If index exists, ensure it has $schema pointing to current schema.
        if index_path.is_file() {
            let raw = std::fs::read(&index_path).map_err(|e| {
                anyhow::anyhow!("reading user cache index '{}': {e}", index_path.display())
            })?;
            if let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(&raw)
                && value.get("$schema").is_none()
                && let Some(obj) = value.as_object_mut()
            {
                obj.insert(
                    "$schema".to_string(),
                    serde_json::Value::String(current_schema_name.clone()),
                );
                let mut bytes = serde_json::to_vec_pretty(&value).map_err(|e| {
                    anyhow::anyhow!("encoding user cache index '{}': {e}", index_path.display())
                })?;
                bytes.push(b'\n');
                mediapm_utils::fs::write_bytes_atomically(&index_path, &bytes).map_err(|e| {
                    anyhow::anyhow!("writing user cache index '{}': {e}", index_path.display())
                })?;
            }
        }
    }
    Ok(())
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &to)?;
        } else {
            std::fs::copy(entry.path(), &to)?;
        }
    }
    std::fs::remove_dir_all(src)?;
    Ok(())
}

/// Opens the user-level tool cache **without** the background prune loop.
///
/// `cache_root` is the tool-cache directory, `cache_ttls` the run's resolved
/// user-wide TTL policy, and `runtime` the resolved runtime storage: its
/// `cas.verify_on_read` strategies and reconstructed-bytes cache TTL reach the
/// opened store. Status, prune, and the tool check all open through here, so
/// the policy cannot drift between them.
///
/// # Errors
///
/// Returns [`ConductorError`] if the cache cannot be opened.
pub(crate) async fn open_user_tool_cache(
    cache_root: &Path,
    cache_ttls: CacheTtls,
    runtime: &MediaRuntimeStorage,
) -> Result<Cache, ConductorError> {
    let (verify_strategies, reconstructed_cache_ttl) = runtime.cas_open_policy();
    let cache = Cache::open_without_background_with_strategies_and_cache_ttl(
        cache_root,
        &cache_ttls.domains(),
        verify_strategies,
        reconstructed_cache_ttl,
    )
    .await?;
    #[cfg(test)]
    opened_cache_policy::record(cache.cas().reconstructed_cache_ttl());
    Ok(cache)
}

/// Records the reconstructed-bytes cache TTL each user-level cache open
/// resolved, in seconds.
///
/// Thread-local because lib tests run in parallel, and each async test drives
/// its open on its own thread. A site that stops opening through
/// [`open_user_tool_cache`] records nothing, so its test fails.
#[cfg(test)]
pub(crate) mod opened_cache_policy {
    use std::cell::Cell;
    use std::time::Duration;

    thread_local! {
        static LAST_TTL_SECONDS: Cell<Option<u64>> = const { Cell::new(None) };
    }

    /// Records the TTL one open resolved, in seconds; `0` means the cache is
    /// disabled.
    pub(crate) fn record(ttl: Option<Duration>) {
        LAST_TTL_SECONDS.with(|last| last.set(Some(ttl.map_or(0, |ttl| ttl.as_secs()))));
    }

    /// Returns the last recorded TTL in seconds and clears it.
    pub(crate) fn take() -> Option<u64> {
        LAST_TTL_SECONDS.with(Cell::take)
    }
}

/// Returns the status of the global tool cache.
///
/// Opens the user-level cache **without** starting the background prune loop
/// (a short-lived CLI must not spawn a lingering thread), then reports the
/// real entry counts from each domain index plus the cache root/store/index
/// paths.
///
/// When `cache_root_override` is `Some`, the cache is opened at that root
/// instead of the resolved default. `cache_ttls` is the run's resolved
/// user-wide TTL policy, so the status reads the domains the run would use.
///
/// # Errors
///
/// Returns [`ConductorError`] if the global cache root cannot be resolved or
/// the cache cannot be opened.
pub async fn global_tool_cache_status(
    cache_root_override: Option<&Path>,
    cache_ttls: CacheTtls,
    runtime: &MediaRuntimeStorage,
) -> Result<GlobalToolCacheStatus, ConductorError> {
    let paths = MediaPmGlobalPaths::resolve(cache_root_override)
        .ok_or_else(|| ConductorError::Workflow("cannot resolve global cache root".to_string()))?;
    let cache = open_user_tool_cache(&paths.user_tool_cache_dir(), cache_ttls, runtime).await?;
    let mut entry_count = 0u64;
    for domain in cache_ttls.domains() {
        entry_count = entry_count.saturating_add(cache.entry_count(&domain.domain) as u64);
    }
    Ok(GlobalToolCacheStatus {
        user_tool_cache_dir: paths.user_tool_cache_dir(),
        store_dir: paths.tool_cache_store_dir(),
        index: paths.tool_cache_index(),
        entry_count,
        reconstructed_cache_ttl: cache.cas().reconstructed_cache_ttl(),
    })
}

/// Status of the global tool cache.
#[derive(Debug, Clone)]
pub struct GlobalToolCacheStatus {
    /// Root cache directory (`<root>/cache`).
    pub user_tool_cache_dir: PathBuf,
    /// CAS payload subdirectory (`<user_tool_cache_dir>/store`).
    pub store_dir: PathBuf,
    /// Metadata index file path (`<user_tool_cache_dir>/tools.json`).
    pub index: PathBuf,
    /// Number of entries in the tool cache index.
    pub entry_count: u64,
    /// TTL of the reconstructed-bytes cache the open resolved, or `None` when
    /// the configured TTL disabled it.
    pub reconstructed_cache_ttl: Option<std::time::Duration>,
}

/// Prunes expired entries from the global tool cache.
///
/// Opens the user-level cache **without** starting the background prune loop,
/// then prunes both cache domains and reports the removed entry and payload
/// counts. An explicit prune always runs: only the background loop paces
/// itself, and it does so in memory.
///
/// When `cache_root_override` is `Some`, the cache is opened at that root
/// instead of the resolved default. `cache_ttls` is the run's resolved
/// user-wide TTL policy, so the prune applies exactly the TTLs the run uses
/// (a `0` TTL expires every entry).
///
/// # Errors
///
/// Returns [`ConductorError`] if the global cache root cannot be resolved or
/// the cache cannot be opened.
pub async fn global_tool_cache_prune_expired(
    cache_root_override: Option<&Path>,
    cache_ttls: CacheTtls,
    runtime: &MediaRuntimeStorage,
) -> Result<GlobalToolCachePruneSummary, ConductorError> {
    let paths = MediaPmGlobalPaths::resolve(cache_root_override)
        .ok_or_else(|| ConductorError::Workflow("cannot resolve global cache root".to_string()))?;
    let cache = open_user_tool_cache(&paths.user_tool_cache_dir(), cache_ttls, runtime).await?;
    let mut removed_entries = 0usize;
    let mut removed_payloads = 0usize;
    for domain in cache_ttls.domains() {
        let report = cache.prune_expired_entries(&domain.domain).await?;
        removed_entries = removed_entries.saturating_add(report.removed_entries);
        removed_payloads = removed_payloads.saturating_add(report.removed_payloads);
    }
    Ok(GlobalToolCachePruneSummary { removed_entries, removed_payloads })
}

/// Summary of global tool cache pruning.
#[derive(Debug, Clone)]
pub struct GlobalToolCachePruneSummary {
    /// Number of entries removed.
    pub removed_entries: usize,
    /// Number of payload files removed.
    pub removed_payloads: usize,
}

/// Clears the global tool cache entirely.
///
/// `cache_root_override` names the tool-cache directory to clear when the
/// caller named one; unset resolves the OS user cache.
///
/// # Errors
///
/// Returns `std::io::Error` if the cache cannot be cleared or the root
/// cannot be resolved.
pub fn global_tool_cache_clear(cache_root_override: Option<&Path>) -> Result<(), std::io::Error> {
    let paths = MediaPmGlobalPaths::resolve(cache_root_override).ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::NotFound, "cannot resolve global cache root")
    })?;
    if paths.user_cache_dir.is_dir() {
        std::fs::remove_dir_all(&paths.user_cache_dir)?;
    }
    std::fs::create_dir_all(paths.tool_cache_store_dir())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::{
        CacheTtls, CacheTtlsFromUserTimings, MEDIAPM_GIT_HASH, MediaPmGlobalPaths,
        global_tool_cache_prune_expired, global_tool_cache_status, opened_cache_policy,
    };

    use mediapm_conductor::cache::Cache;

    /// The runtime policy a test opens with when it is not about verification:
    /// conductor defaults, which keep the CAS defaults.
    fn runtime() -> crate::config::MediaRuntimeStorage {
        crate::config::MediaRuntimeStorage::default()
    }

    /// The runtime policy a test opens with when it is about the CAS open:
    /// `always` verification and a reconstructed-bytes TTL that differ from
    /// every default, so an open that keeps the defaults is caught.
    fn runtime_with_non_default_open_policy() -> crate::config::MediaRuntimeStorage {
        crate::config::MediaRuntimeStorage {
            cas: mediapm_conductor::config::RuntimeCasConfig {
                verify_on_read: mediapm_conductor::config::VerifyOnReadConfig {
                    always: true,
                    ..mediapm_conductor::config::VerifyOnReadConfig::default()
                },
                maintenance_interval_seconds:
                    mediapm_conductor::defaults::DEFAULT_CAS_MAINTENANCE_INTERVAL_SECONDS,
                reconstructed_cache_ttl_seconds: 123,
            },
            ..crate::config::MediaRuntimeStorage::default()
        }
    }

    #[test]
    fn from_cache_base_dir_uses_mediapm_cache_root() {
        let base = PathBuf::from("/tmp/cache-base");
        let paths = MediaPmGlobalPaths::from_cache_base_dir(&base);
        assert_eq!(paths.user_cache_dir, base.join("mediapm"));
        assert_eq!(paths.user_tool_cache_dir(), base.join("mediapm"));
        assert_eq!(paths.tool_cache_store_dir(), base.join("mediapm").join("store"));
        assert_eq!(paths.tool_cache_index(), base.join("mediapm").join("tools.json"));
    }

    #[test]
    fn from_user_tool_cache_dir_uses_given_dir() {
        let user_cache_dir = PathBuf::from("/tmp/cache-base/mediapm");
        let paths = MediaPmGlobalPaths::from_user_tool_cache_dir(&user_cache_dir);
        assert_eq!(paths.user_cache_dir, user_cache_dir);
        assert_eq!(paths.user_tool_cache_dir(), PathBuf::from("/tmp/cache-base/mediapm"));
    }

    #[test]
    fn mediapm_git_hash_is_defined() {
        // The constant exists and compiles; it may be "" in environments
        // without .git at build time. Just verify it doesn't panic.
        let _ = MEDIAPM_GIT_HASH;
    }

    #[tokio::test]
    async fn global_tool_cache_status_reports_real_entry_count() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        // Seed the cache with N entries via the real Cache engine.
        let cache = Cache::open_without_background(root.path(), &CacheTtls::default().domains())
            .await
            .expect("open cache");
        cache.store_bytes("tools", "tool-a", b"a").await;
        cache.store_bytes("tools", "tool-b", b"b").await;
        cache.store_bytes("tool_metadata", "meta-a", b"m").await;
        drop(cache);

        let status = global_tool_cache_status(Some(root.path()), CacheTtls::default(), &runtime())
            .await
            .expect("status");
        assert_eq!(status.entry_count, 3, "status must report the seeded entry count");
    }

    /// The user-level cache open applies the resolved runtime policy: the
    /// document's non-default reconstructed-bytes TTL reaches the opened
    /// cache, so an open that silently kept the CAS default fails here.
    #[tokio::test]
    async fn global_tool_cache_status_opens_with_the_runtime_policy() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");

        let status = global_tool_cache_status(
            Some(root.path()),
            CacheTtls::default(),
            &runtime_with_non_default_open_policy(),
        )
        .await
        .expect("status");
        assert_eq!(
            status.reconstructed_cache_ttl,
            Some(std::time::Duration::from_secs(123)),
            "the runtime's reconstructed-bytes cache TTL reaches the opened user-level cache",
        );
    }

    /// The prune open applies the resolved runtime policy too: the non-default
    /// reconstructed-bytes TTL reaches the opened cache, so a prune that
    /// silently kept the CAS default fails here.
    #[tokio::test]
    async fn global_tool_cache_prune_expired_opens_with_the_runtime_policy() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let _ = opened_cache_policy::take();
        global_tool_cache_prune_expired(
            Some(root.path()),
            CacheTtls::default(),
            &runtime_with_non_default_open_policy(),
        )
        .await
        .expect("prune");
        assert_eq!(
            opened_cache_policy::take(),
            Some(123),
            "the runtime's reconstructed-bytes cache TTL reaches the pruned user-level cache",
        );
    }

    #[tokio::test]
    async fn global_tool_cache_prune_expired_removes_expired_entries() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        // Seed entries via the real global domains (7d / 1d TTL). Freshly
        // stored entries are NOT expired, so we backdate the on-disk index
        // rows for two of them to simulate staleness before pruning.
        let cache = Cache::open_without_background(root.path(), &CacheTtls::default().domains())
            .await
            .expect("open cache");
        cache.store_bytes("tools", "expired-tool", b"x").await;
        cache.store_bytes("tool_metadata", "expired-meta", b"y").await;
        // A fresh entry in the 7-day `tools` domain must survive the prune.
        cache.store_bytes("tools", "fresh-tool", b"z").await;
        drop(cache);

        // Backdate only the target entries so they fall outside the domain
        // TTL window, leaving the fresh entry untouched.
        backdate_index_entries(
            &root.path().join("tools.json"),
            8 * 24 * 60 * 60,
            &["expired-tool"],
        );
        backdate_index_entries(
            &root.path().join("tool_metadata.json"),
            2 * 24 * 60 * 60,
            &["expired-meta"],
        );

        let summary =
            global_tool_cache_prune_expired(Some(root.path()), CacheTtls::default(), &runtime())
                .await
                .expect("prune");
        assert!(
            summary.removed_entries >= 2,
            "prune must remove the two expired entries, got {}",
            summary.removed_entries
        );
        assert!(
            summary.removed_payloads >= 2,
            "prune must remove the two unreferenced payloads, got {}",
            summary.removed_payloads
        );

        // After prune, the fresh entry remains.
        let status = global_tool_cache_status(Some(root.path()), CacheTtls::default(), &runtime())
            .await
            .expect("status");
        assert_eq!(status.entry_count, 1, "fresh entry must survive the prune");
    }

    /// The resolved policy is what the domains carry: an override replaces the
    /// document value per setting, and an explicit `0` is a value, not an
    /// absence.
    #[test]
    fn cache_ttls_map_user_timings_by_domain() {
        let defaults = CacheTtls::default();
        assert_eq!(
            defaults,
            CacheTtls {
                entry_seconds: mediapm_conductor::defaults::DEFAULT_CACHE_ENTRY_TTL_SECONDS,
                metadata_seconds:
                    mediapm_conductor::defaults::DEFAULT_TOOL_METADATA_CACHE_TTL_SECONDS,
                content_seconds:
                    mediapm_conductor::defaults::DEFAULT_TOOL_CONTENT_CACHE_TTL_SECONDS,
                prune_interval_seconds:
                    mediapm_conductor::defaults::DEFAULT_CACHE_PRUNE_INTERVAL_SECONDS,
            }
        );

        let timings = crate::config::user_config::UserCacheTimings {
            cache_entry_ttl_seconds: 1,
            tool_content_cache_ttl_seconds: 2,
            tool_metadata_cache_ttl_seconds: 3,
            cache_prune_interval_seconds: 4,
        };
        let resolved = CacheTtls::from(timings);
        assert_eq!(resolved, CacheTtls::from_user_timings(timings));
        assert_eq!(
            resolved,
            CacheTtls {
                entry_seconds: 1,
                metadata_seconds: 3,
                content_seconds: 2,
                prune_interval_seconds: 4,
            }
        );
        assert_eq!(
            resolved.entry_ttl_for_domain("a_future_domain"),
            1,
            "a domain without a dedicated field falls back to the generic entry TTL"
        );
        assert_eq!(resolved.entry_ttl_for_domain("tools"), 2);
        assert_eq!(resolved.entry_ttl_for_domain("tool_metadata"), 3);
        assert_eq!(
            resolved.prune_interval_seconds, 4,
            "the prune interval is carried for the background loop, not folded into a domain TTL"
        );
    }

    /// The domain configs carry the resolved TTLs, so the opened cache's
    /// per-domain policy is the override and not the built-in default.
    #[test]
    fn cache_ttls_domains_carry_the_resolved_values() {
        let ttls = CacheTtls {
            entry_seconds: 33,
            metadata_seconds: 11,
            content_seconds: 22,
            prune_interval_seconds: 44,
        };
        let domains = ttls.domains();
        let metadata =
            domains.iter().find(|d| d.domain == "tool_metadata").expect("metadata domain");
        let content = domains.iter().find(|d| d.domain == "tools").expect("content domain");
        assert_eq!(metadata.index_file_name, "tool_metadata.json");
        assert_eq!(metadata.entry_ttl_seconds, 11);
        assert_eq!(content.index_file_name, "tools.json");
        assert_eq!(content.entry_ttl_seconds, 22);
    }

    /// The resolved user timings reach the conductor-owned domain configs, and
    /// both cache layouts keep their existing paths: workspace
    /// `.mediapm/cache/{store,yt-dlp,media-tagger,mediapm}` and user-level
    /// `<os cache>/mediapm/cache` with `store/`, `tools.json`, and
    /// `tool_metadata.json` under it.
    #[test]
    fn resolved_user_values_reach_conductor_domains_and_cache_paths_stay_unchanged() {
        let timings = crate::config::user_config::UserCacheTimings {
            cache_entry_ttl_seconds: 10,
            tool_content_cache_ttl_seconds: 20,
            tool_metadata_cache_ttl_seconds: 30,
            cache_prune_interval_seconds: 40,
        };
        let ttls = CacheTtls::from(timings);
        assert_eq!(ttls.content_domain().entry_ttl_seconds, 20);
        assert_eq!(ttls.metadata_domain().entry_ttl_seconds, 30);
        assert_eq!(ttls.prune_interval_seconds, 40);

        let workspace = crate::MediaPmPaths::from_root(std::path::PathBuf::from("/tmp/ws"));
        let cache = workspace.workspace_cache_dir();
        assert_eq!(cache, std::path::PathBuf::from("/tmp/ws/.mediapm/cache"));
        assert_eq!(workspace.workspace_cache_store_dir(), cache.join("store"));
        assert_eq!(workspace.workspace_yt_dlp_cache_dir(), cache.join("yt-dlp"));
        assert_eq!(workspace.workspace_media_tagger_cache_dir(), cache.join("media-tagger"));
        assert_eq!(workspace.workspace_mediapm_cache_dir(), cache.join("mediapm"));

        let user = MediaPmGlobalPaths::from_user_tool_cache_dir(std::path::PathBuf::from(
            "/tmp/os-cache/mediapm",
        ));
        assert_eq!(user.user_cache_dir, std::path::PathBuf::from("/tmp/os-cache/mediapm"));
        assert_eq!(user.tool_cache_store_dir(), user.user_tool_cache_dir().join("store"));
        assert_eq!(user.tool_cache_index(), user.user_tool_cache_dir().join("tools.json"));
        assert_eq!(
            ttls.metadata_domain().index_file_name,
            "tool_metadata.json",
            "the metadata index keeps its name beside tools.json"
        );
    }

    /// A zero TTL expires everything at the boundary: a just-written entry has
    /// age `0 == ttl 0`, and the prune's comparison is `last_access <= cutoff`.
    #[tokio::test]
    async fn zero_ttl_expires_a_just_written_entry() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let ttls = CacheTtls { metadata_seconds: 0, content_seconds: 0, ..CacheTtls::default() };
        let cache =
            Cache::open_without_background(root.path(), &ttls.domains()).await.expect("open cache");
        cache.store_bytes("tools", "fresh-tool", b"x").await;
        cache.store_bytes("tool_metadata", "fresh-meta", b"y").await;
        assert_eq!(
            cache.lookup_bytes("tools", "fresh-tool").await,
            None,
            "age 0 is not less than ttl 0, so the entry is stale at the boundary"
        );
        cache.shutdown().await;
        drop(cache);

        let summary = global_tool_cache_prune_expired(Some(root.path()), ttls, &runtime())
            .await
            .expect("prune");
        assert_eq!(summary.removed_entries, 2, "every entry is expired under a zero TTL");
    }

    /// A TTL override reaches the opened domain: an entry the default content
    /// TTL would expire survives under a year-long one.
    #[tokio::test]
    async fn content_ttl_override_changes_what_the_prune_removes() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(root.path(), &CacheTtls::default().domains())
            .await
            .expect("open cache");
        cache.store_bytes("tools", "eight-days-old", b"x").await;
        drop(cache);
        backdate_index_entries(
            &root.path().join("tools.json"),
            8 * 24 * 60 * 60,
            &["eight-days-old"],
        );

        let long_ttls = CacheTtls { content_seconds: 365 * 24 * 60 * 60, ..CacheTtls::default() };
        let summary = global_tool_cache_prune_expired(Some(root.path()), long_ttls, &runtime())
            .await
            .expect("prune");
        assert_eq!(
            summary.removed_entries, 0,
            "under the override the entry is younger than its domain TTL"
        );

        let summary =
            global_tool_cache_prune_expired(Some(root.path()), CacheTtls::default(), &runtime())
                .await
                .expect("prune");
        assert_eq!(
            summary.removed_entries, 1,
            "under the default 7-day TTL the same entry is expired"
        );
    }

    /// Global init creates the cache layout and the user config file
    /// when missing.
    #[test]
    fn global_init_creates_user_config_dir_file_and_schema_when_missing() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("custom-config");

        let paths = super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("init global layout");

        assert_eq!(paths.user_cache_dir, cache_root);
        assert_eq!(paths.user_config_dir, config_dir);
        let config_file = config_dir.join("config.json");
        assert_eq!(paths.user_config_file(), config_file);
        assert!(paths.tool_cache_store_dir().is_dir(), "cache store dir created");
        assert!(config_file.is_file(), "config file created");

        let config_text = std::fs::read_to_string(&config_file).expect("read config");
        let config: serde_json::Value = serde_json::from_str(&config_text).expect("json");
        assert_eq!(config["version"], 1);

        // Re-init preserves existing config content.
        std::fs::write(&config_file, config_text.replace("604800", "42")).expect("mutate config");
        let _ = super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("re-init");
        let preserved = std::fs::read_to_string(&config_file).expect("read preserved");
        assert!(preserved.contains("42"), "existing config must be preserved");
    }

    /// Resolved global paths report the user config dir from the override.
    #[test]
    fn global_paths_report_user_config_dir_from_override() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache");
        let config_dir = dir.path().join("cfg");
        let paths = super::MediaPmGlobalPaths::resolve_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("resolve");
        assert_eq!(paths.user_config_dir, config_dir);
        assert_eq!(paths.user_config_file(), config_dir.join("config.json"));
    }

    /// Rewrites an index file so the named entries' `last_access_unix_seconds`
    /// are shifted backwards by `age_seconds`, simulating staleness for prune
    /// tests. Entries not named are left untouched.
    fn backdate_index_entries(index_path: &Path, age_seconds: u64, keys: &[&str]) {
        use std::io::Write;

        let raw = std::fs::read_to_string(index_path).expect("read index");
        let mut value: serde_json::Value = serde_json::from_str(&raw).expect("parse index json");
        let now = mediapm_utils::Timestamp::now().as_unix_secs();
        if let Some(entries) = value.get_mut("entries").and_then(|e| e.as_object_mut()) {
            for key in keys {
                if let Some(entry) = entries.get_mut(*key).and_then(|e| e.as_object_mut()) {
                    entry.insert(
                        "last_access_unix_seconds".to_string(),
                        serde_json::Value::Number((now.saturating_sub(age_seconds)).into()),
                    );
                }
            }
        }
        let rendered = serde_json::to_string_pretty(&value).expect("re-encode index");
        let mut file = std::fs::File::create(index_path).expect("rewrite index");
        file.write_all(rendered.as_bytes()).expect("write index");
    }
}

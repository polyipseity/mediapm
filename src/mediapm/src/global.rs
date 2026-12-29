//! User-scoped global directory layout for `mediapm`.
//!
//! This module centralizes where cross-workspace, user-owned `mediapm` cache
//! and config artifacts live.
//!
//! User cache layout under the resolved cache root:
//! - `<root>/store/` — CAS payload objects
//! - `<root>/tools.json` — managed-tool content cache index
//! - `<root>/tool_metadata.json` — managed-tool metadata cache index
//! - `<root>/schemas/user-cache-tools/vN.schema.json` — exported cache schemas
//! - `<root>/schemas/user-cache-tool-metadata/vN.schema.json`
//!
//! User config layout under the resolved config root:
//! - `<root>/config.json` — user-scope config
//! - `<root>/schemas/user-config/vN.schema.json`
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
    /// Builds canonical global paths from one resolved user cache root.
    ///
    /// The config dir is left unset until [`Self::resolve_with_overrides`]
    /// supplies it or `Self::with_user_config_dir` is called.
    #[must_use]
    pub fn from_user_cache_dir(user_cache_dir: impl Into<PathBuf>) -> Self {
        let user_cache_dir = user_cache_dir.into();
        Self { user_cache_dir, user_config_dir: PathBuf::new() }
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
        self.user_cache_dir.join("store")
    }

    /// Returns the internal tool cache index path.
    #[must_use]
    pub fn tool_cache_index(&self) -> PathBuf {
        self.user_cache_dir.join("tools.json")
    }

    /// Resolves default global-directory paths for the current user profile.
    #[must_use]
    pub fn resolve_default() -> Option<Self> {
        Self::resolve_with_overrides(None, None)
    }

    /// Resolves global-directory paths, honoring a caller-supplied user cache dir.
    #[must_use]
    pub fn resolve(user_cache_dir_override: Option<&Path>) -> Option<Self> {
        Self::resolve_with_overrides(user_cache_dir_override, None)
    }

    /// Resolves global-directory paths, honoring cache-dir and config-dir overrides.
    ///
    /// This is side-effect free: it computes paths only.
    #[must_use]
    pub fn resolve_with_overrides(
        user_cache_dir_override: Option<&Path>,
        user_config_dir_override: Option<&Path>,
    ) -> Option<Self> {
        let mut paths = match user_cache_dir_override {
            Some(root) => Self::from_user_cache_dir(root),
            None => default_mediapm_user_download_cache_root().map(Self::from_user_cache_dir)?,
        };
        let user_config_dir = match user_config_dir_override {
            Some(dir) => dir.to_path_buf(),
            None => default_user_config_dir().ok()?,
        };
        paths = paths.with_user_config_dir(user_config_dir);
        Some(paths)
    }
}

fn default_user_config_dir() -> Result<PathBuf, crate::config::user_config::UserConfigError> {
    crate::config::user_config::user_config_dir_with(None)
}

/// Ensures the global cache layout and user config dir/file exist.
///
/// Order and failure semantics (strict):
/// 1. Resolve paths and read/decode any existing user config before any
///    mutation. Unsupported or malformed config fails fast with zero
///    directory, rename, data, schema, or cleanup mutations.
/// 2. Migrate legacy cache data (`<user_cache_dir>/cache/` -> `<user_cache_dir>/`).
/// 3. Per cache domain: migrate index data when possible and persist only when
///    changed (stamping the current `$schema` ref), then write all readable
///    schema versions under `schemas/<schema-id>/` (skipping byte-identical
///    files) and remove stale generated `v<digits>.schema.json` files only
///    inside that schema-id dir. Malformed cache indexes are preserved while
///    schemas are normalized.
/// 4. Ensure/save user config (data -> schemas -> stale-schema-dir cleanup).
///    Missing config is generated; existing config is normalized/re-saved.
/// 5. Migration-only non-recursive cleanup of legacy adjacent schema files in
///    the user config dir, user cache dir, and legacy `<user_cache_dir>/cache/`
///    dir, then remove the legacy `cache/` dir only if empty. Unknown files are
///    preserved. This cleanup runs even when no data migration was needed and
///    is idempotent. No ongoing adjacent schema management remains.
///
/// # Errors
///
/// Returns an error if paths cannot be resolved, user config is
/// unsupported/malformed, or any migration/write/cleanup step fails.
pub fn ensure_global_directory_layout_with_overrides(
    user_cache_dir_override: Option<&Path>,
    user_config_dir_override: Option<&Path>,
) -> Result<MediaPmGlobalPaths, anyhow::Error> {
    let paths = MediaPmGlobalPaths::resolve_with_overrides(
        user_cache_dir_override,
        user_config_dir_override,
    )
    .ok_or_else(|| anyhow::anyhow!("cannot resolve global user cache or user config directory"))?;

    // 1. Validate/decode existing user config before any mutation.
    let existing_user_config = match std::fs::read(paths.user_config_file()) {
        Ok(bytes) => Some(crate::config::user_config::decode_user_config_bytes(
            &paths.user_config_file(),
            &bytes,
        )?),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => None,
        Err(source) => {
            return Err(crate::config::user_config::UserConfigError::Io {
                operation: "read user config",
                path: paths.user_config_file(),
                source,
            }
            .into());
        }
    };

    // 2. Migrate legacy cache data.
    migrate_legacy_cache_layout(&paths.user_cache_dir)?;

    // Create cache store dir (runtime layout).
    std::fs::create_dir_all(paths.tool_cache_store_dir()).map_err(|source| {
        anyhow::anyhow!(
            "creating global tool cache store '{}' failed: {source}",
            paths.tool_cache_store_dir().display()
        )
    })?;

    // 3. Cache index data migration + schema export/cleanup.
    ensure_user_cache_indexes_and_schemas(&paths.user_cache_dir)?;

    // 4. Ensure/save user config (data -> schemas -> cleanup).
    let config = existing_user_config.unwrap_or_default();
    crate::config::user_config::save_user_config_at(&paths.user_config_file(), &config).map_err(
        |error| {
            anyhow::anyhow!(
                "writing user config '{}' failed: {error}",
                paths.user_config_file().display()
            )
        },
    )?;

    // 5. Migration-only legacy adjacent cleanup.
    cleanup_legacy_adjacent_user_schemas(&paths.user_config_dir, &paths.user_cache_dir)?;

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
    if legacy_store.is_dir() {
        if new_store.exists() {
            // Destination already exists: the legacy store is a leftover from a
            // previous interrupted/partial migration. Remove it so the legacy
            // cache/ dir can become empty and be cleaned up.
            std::fs::remove_dir_all(&legacy_store).map_err(|source| {
                anyhow::anyhow!(
                    "removing leftover legacy cache store '{}' failed: {source}",
                    legacy_store.display()
                )
            })?;
        } else if std::fs::rename(&legacy_store, &new_store).is_err() {
            copy_dir_recursive(&legacy_store, &new_store).map_err(|source| {
                anyhow::anyhow!(
                    "migrating legacy cache store '{}' failed: {source}",
                    legacy_store.display()
                )
            })?;
            let _ = std::fs::remove_dir_all(&legacy_store);
        }
    }
    // Legacy dir removal happens in the migration-only cleanup phase after
    // schema writes, so known legacy schema files there can be cleaned first.
    Ok(())
}

fn ensure_user_cache_indexes_and_schemas(user_cache_dir: &Path) -> Result<(), anyhow::Error> {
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
        let schema_id = domain.schema_id();
        let schema_ref = mediapm_conductor::cache_user_level::cache_index_schema_ref(
            schema_id,
            mediapm_conductor::cache_user_level::CACHE_INDEX_SCHEMA_VERSION,
        );

        // Migrate data first: persist cache v1->v2 immediately when encountered.
        // Only mutate when the version is readable/expected (v1 migrates to v2;
        // current v2 may be re-stamped only when needed). Malformed JSON and
        // unknown/unsupported versions are preserved untouched while schema
        // files are still normalized.
        if index_path.is_file() {
            let raw = std::fs::read(&index_path).map_err(|e| {
                anyhow::anyhow!("reading user cache index '{}': {e}", index_path.display())
            })?;
            if let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(&raw) {
                let version = value.get("version").and_then(serde_json::Value::as_u64);
                let version_is_readable = matches!(version, Some(1 | 2));
                if version_is_readable {
                    let mut changed = false;
                    if let Some(obj) = value.as_object_mut() {
                        if version == Some(1) {
                            obj.insert("version".to_string(), serde_json::Value::from(2_u64));
                            changed = true;
                        }
                        let wanted = serde_json::Value::String(schema_ref.clone());
                        if obj.get("$schema") != Some(&wanted) {
                            obj.insert("$schema".to_string(), wanted);
                            changed = true;
                        }
                    }
                    if changed {
                        let mut bytes = serde_json::to_vec_pretty(&value).map_err(|e| {
                            anyhow::anyhow!(
                                "encoding user cache index '{}': {e}",
                                index_path.display()
                            )
                        })?;
                        bytes.push(b'\n');
                        mediapm_utils::fs::write_bytes_if_changed(&index_path, &bytes).map_err(
                            |e| {
                                anyhow::anyhow!(
                                    "writing migrated user cache index '{}': {e}",
                                    index_path.display()
                                )
                            },
                        )?;
                    }
                }
                // Unknown/unsupported version (or unparseable version field):
                // preserve the index bytes untouched while still normalizing
                // schema dirs below.
            }
        }

        // Write all readable schema versions under schemas/<schema-id>/ and remove
        // stale generated schema files only inside that schema-id dir.
        crate::user_cache_schema::write_schema_dir(
            user_cache_dir,
            schema_id,
            "v",
            &crate::user_cache_schema::json_schema_values(domain),
        )
        .map_err(|e| {
            anyhow::anyhow!(
                "writing user cache schema dir '{}' for '{}': {e}",
                user_cache_dir.join("schemas").join(schema_id).display(),
                index_path.display()
            )
        })?;
    }
    Ok(())
}

fn cleanup_legacy_adjacent_user_schemas(
    user_config_dir: &Path,
    user_cache_dir: &Path,
) -> Result<(), anyhow::Error> {
    cleanup_legacy_adjacent_config_schemas_in_dir(user_config_dir)?;
    cleanup_legacy_adjacent_cache_schemas_in_dir(user_cache_dir)?;

    let legacy_cache_dir = user_cache_dir.join("cache");
    if legacy_cache_dir.is_dir() {
        cleanup_legacy_adjacent_cache_schemas_in_dir(&legacy_cache_dir)?;
        match std::fs::remove_dir(&legacy_cache_dir) {
            Ok(()) => {}
            Err(source)
                if source.kind() == std::io::ErrorKind::NotFound
                    || source.kind() == std::io::ErrorKind::DirectoryNotEmpty =>
            {
                // Missing is benign; non-empty means unknown files remain.
            }
            Err(source) => {
                return Err(anyhow::anyhow!(
                    "removing legacy cache dir '{}' failed: {source}",
                    legacy_cache_dir.display()
                ));
            }
        }
    } else if legacy_cache_dir.exists() {
        // Not a directory: leave it untouched.
    }
    Ok(())
}

fn cleanup_legacy_adjacent_config_schemas_in_dir(dir: &Path) -> Result<(), anyhow::Error> {
    remove_legacy_adjacent_schema_files_matching(dir, &["config.v"])
}

fn cleanup_legacy_adjacent_cache_schemas_in_dir(dir: &Path) -> Result<(), anyhow::Error> {
    remove_legacy_adjacent_schema_files_matching(dir, &["tools.v", "tool_metadata.v"])
}

fn remove_legacy_adjacent_schema_files_matching(
    dir: &Path,
    prefixes: &[&str],
) -> Result<(), anyhow::Error> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(anyhow::anyhow!(
                "reading directory '{}' for legacy schema cleanup: {source}",
                dir.display()
            ));
        }
    };
    for entry in entries {
        let entry = entry.map_err(|source| {
            anyhow::anyhow!(
                "reading directory entry in '{}' for legacy schema cleanup: {source}",
                dir.display()
            )
        })?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if !is_legacy_adjacent_schema_name(name, prefixes) {
            continue;
        }
        std::fs::remove_file(entry.path()).map_err(|source| {
            anyhow::anyhow!(
                "removing legacy adjacent schema '{}' failed: {source}",
                entry.path().display()
            )
        })?;
    }
    Ok(())
}

fn is_legacy_adjacent_schema_name(name: &str, prefixes: &[&str]) -> bool {
    prefixes.iter().any(|prefix| {
        let Some(rest) = name.strip_prefix(prefix) else {
            return false;
        };
        let Some(digits) = rest.strip_suffix(".schema.json") else {
            return false;
        };
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
    })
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
/// Resolves the user cache/config paths, then opens the user-level cache
/// **without** starting the background prune loop (a short-lived CLI must not
/// spawn a lingering thread) and reports the real entry counts from each domain
/// index plus the cache root/store/index paths. The caller ensures the global
/// layout when needed; this function does not create config or schema files.
///
/// # Errors
///
/// Returns [`ConductorError`] if the global cache root cannot be resolved or
/// opened.
pub async fn global_tool_cache_status(
    user_cache_dir_override: Option<&Path>,
    user_config_dir_override: Option<&Path>,
    cache_ttls: CacheTtls,
    runtime: &MediaRuntimeStorage,
) -> Result<GlobalToolCacheStatus, ConductorError> {
    let paths = MediaPmGlobalPaths::resolve_with_overrides(
        user_cache_dir_override,
        user_config_dir_override,
    )
    .ok_or_else(|| {
        ConductorError::Workflow(
            "cannot resolve global user cache or user config directory".to_string(),
        )
    })?;
    let cache = open_user_tool_cache(&paths.user_cache_dir, cache_ttls, runtime).await?;
    let mut entry_count = 0u64;
    for domain in cache_ttls.domains() {
        entry_count = entry_count.saturating_add(cache.entry_count(&domain.domain) as u64);
    }
    Ok(GlobalToolCacheStatus {
        user_cache_dir: paths.user_cache_dir.clone(),
        store_dir: paths.tool_cache_store_dir(),
        index: paths.tool_cache_index(),
        entry_count,
        reconstructed_cache_ttl: cache.cas().reconstructed_cache_ttl(),
    })
}

/// Status of the global tool cache.
#[derive(Debug, Clone)]
pub struct GlobalToolCacheStatus {
    /// Root user cache directory.
    pub user_cache_dir: PathBuf,
    /// CAS payload subdirectory (`<user_cache_dir>/store`).
    pub store_dir: PathBuf,
    /// Metadata index file path (`<user_cache_dir>/tools.json`).
    pub index: PathBuf,
    /// Number of entries in the tool cache index.
    pub entry_count: u64,
    /// TTL of the reconstructed-bytes cache the open resolved, or `None` when
    /// the configured TTL disabled it.
    pub reconstructed_cache_ttl: Option<std::time::Duration>,
}

/// Prunes expired entries from the global tool cache.
///
/// Resolves the user cache/config paths, then opens the user-level cache
/// **without** starting the background prune loop, prunes both cache domains,
/// and reports the removed entry and payload counts. An explicit prune always
/// runs: only the background loop paces itself, and it does so in memory. The
/// caller ensures the global layout when needed; this function does not create
/// config or schema files.
///
/// # Errors
///
/// Returns [`ConductorError`] if the global cache root cannot be resolved or
/// opened.
pub async fn global_tool_cache_prune_expired(
    user_cache_dir_override: Option<&Path>,
    user_config_dir_override: Option<&Path>,
    cache_ttls: CacheTtls,
    runtime: &MediaRuntimeStorage,
) -> Result<GlobalToolCachePruneSummary, ConductorError> {
    let paths = MediaPmGlobalPaths::resolve_with_overrides(
        user_cache_dir_override,
        user_config_dir_override,
    )
    .ok_or_else(|| {
        ConductorError::Workflow(
            "cannot resolve global user cache or user config directory".to_string(),
        )
    })?;
    let cache = open_user_tool_cache(&paths.user_cache_dir, cache_ttls, runtime).await?;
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
/// Clears only the user cache content, then re-runs ensure to recreate the
/// cache directory, data indexes, schemas, and a default config when missing.
/// The user config file is preserved.
///
/// # Errors
///
/// Returns an error if the cache cannot be cleared or the layout cannot be
/// resolved or recreated.
pub fn global_tool_cache_clear(
    user_cache_dir_override: Option<&Path>,
    user_config_dir_override: Option<&Path>,
) -> Result<(), anyhow::Error> {
    let paths = MediaPmGlobalPaths::resolve_with_overrides(
        user_cache_dir_override,
        user_config_dir_override,
    )
    .ok_or_else(|| anyhow::anyhow!("cannot resolve global user cache or user config directory"))?;
    if paths.user_cache_dir.is_dir() {
        std::fs::remove_dir_all(&paths.user_cache_dir).map_err(|source| {
            anyhow::anyhow!(
                "removing global user cache dir '{}' failed: {source}",
                paths.user_cache_dir.display()
            )
        })?;
    }
    ensure_global_directory_layout_with_overrides(
        Some(paths.user_cache_dir.as_path()),
        Some(paths.user_config_dir.as_path()),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::{
        CacheTtls, MEDIAPM_GIT_HASH, MediaPmGlobalPaths, global_tool_cache_prune_expired,
        global_tool_cache_status, opened_cache_policy,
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
                verify_on_read: mediapm_utils::Value::Resolved::Explicit(
                    mediapm_conductor::config::VerifyOnReadConfig {
                        always: true,
                        ..mediapm_conductor::config::VerifyOnReadConfig::default()
                    },
                ),
                maintenance_interval_seconds: mediapm_utils::Value::Resolved::Explicit(
                    mediapm_conductor::defaults::DEFAULT_CAS_MAINTENANCE_INTERVAL_SECONDS,
                ),
                reconstructed_cache_ttl_seconds: mediapm_utils::Value::Resolved::Explicit(123),
            },
            ..crate::config::MediaRuntimeStorage::default()
        }
    }

    #[test]
    fn from_user_cache_dir_uses_given_dir() {
        let user_cache_dir = PathBuf::from("/tmp/cache-base/mediapm");
        let paths = MediaPmGlobalPaths::from_user_cache_dir(&user_cache_dir);
        assert_eq!(paths.user_cache_dir, user_cache_dir);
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

        let config_dir = root.path().join("config");
        let status = global_tool_cache_status(
            Some(root.path()),
            Some(config_dir.as_path()),
            CacheTtls::default(),
            &runtime(),
        )
        .await
        .expect("status");
        assert_eq!(status.entry_count, 3, "status must report the seeded entry count");
    }

    /// The user-level cache open applies the resolved runtime policy: the
    /// document's non-default reconstructed-bytes TTL reaches the opened
    /// cache, so an open that silently kept the CAS default fails here.
    /// Status reports without creating the user config/cache schema layout; the
    /// caller ensures layout (`resolve_cache_ttls` / explicit ensure) so status
    /// must not duplicate that work.
    #[tokio::test]
    async fn global_tool_cache_status_does_not_ensure_the_global_layout() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(root.path(), &CacheTtls::default().domains())
            .await
            .expect("open cache");
        cache.store_bytes("tools", "tool-a", b"a").await;
        drop(cache);

        let config_dir = root.path().join("config");
        let status = global_tool_cache_status(
            Some(root.path()),
            Some(config_dir.as_path()),
            CacheTtls::default(),
            &runtime(),
        )
        .await
        .expect("status");
        assert_eq!(status.entry_count, 1);
        assert!(
            !config_dir.exists(),
            "status must not create the user config layout; the caller owns ensure"
        );
    }

    /// Prune-expired reports without creating the user config/cache schema
    /// layout; the caller ensures layout so prune must not duplicate that work.
    #[tokio::test]
    async fn global_tool_cache_prune_expired_does_not_ensure_the_global_layout() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(root.path(), &CacheTtls::default().domains())
            .await
            .expect("open cache");
        cache.store_bytes("tools", "tool-a", b"a").await;
        drop(cache);

        let config_dir = root.path().join("config");
        let summary = global_tool_cache_prune_expired(
            Some(root.path()),
            Some(config_dir.as_path()),
            CacheTtls::default(),
            &runtime(),
        )
        .await
        .expect("prune");
        assert_eq!(summary.removed_entries, 0);
        assert!(
            !config_dir.exists(),
            "prune-expired must not create the user config layout; the caller owns ensure"
        );
    }

    #[tokio::test]
    async fn global_tool_cache_status_opens_with_the_runtime_policy() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");

        let config_dir = root.path().join("config");
        let status = global_tool_cache_status(
            Some(root.path()),
            Some(config_dir.as_path()),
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
        let config_dir = root.path().join("config");
        let _ = opened_cache_policy::take();
        global_tool_cache_prune_expired(
            Some(root.path()),
            Some(config_dir.as_path()),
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

        let config_dir = root.path().join("config");
        let summary = global_tool_cache_prune_expired(
            Some(root.path()),
            Some(config_dir.as_path()),
            CacheTtls::default(),
            &runtime(),
        )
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
        let status = global_tool_cache_status(
            Some(root.path()),
            Some(config_dir.as_path()),
            CacheTtls::default(),
            &runtime(),
        )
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

        let user = MediaPmGlobalPaths::from_user_cache_dir(std::path::PathBuf::from(
            "/tmp/os-cache/mediapm",
        ));
        assert_eq!(user.user_cache_dir, std::path::PathBuf::from("/tmp/os-cache/mediapm"));
        assert_eq!(user.tool_cache_store_dir(), user.user_cache_dir.join("store"));
        assert_eq!(user.tool_cache_index(), user.user_cache_dir.join("tools.json"));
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

        let config_dir = root.path().join("config");
        let summary = global_tool_cache_prune_expired(
            Some(root.path()),
            Some(config_dir.as_path()),
            ttls,
            &runtime(),
        )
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
        let config_dir = root.path().join("config");
        let summary = global_tool_cache_prune_expired(
            Some(root.path()),
            Some(config_dir.as_path()),
            long_ttls,
            &runtime(),
        )
        .await
        .expect("prune");
        assert_eq!(
            summary.removed_entries, 0,
            "under the override the entry is younger than its domain TTL"
        );

        let config_dir = root.path().join("config");
        let summary = global_tool_cache_prune_expired(
            Some(root.path()),
            Some(config_dir.as_path()),
            CacheTtls::default(),
            &runtime(),
        )
        .await
        .expect("prune");
        assert_eq!(
            summary.removed_entries, 1,
            "under the default 7-day TTL the same entry is expired"
        );
    }

    /// Global init creates the cache layout and the user config file
    /// when missing, including the new schema dirs.
    #[test]
    fn global_init_creates_user_config_dir_file_and_schema_dirs_when_missing() {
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
        assert_eq!(config["$schema"], "schemas/user-config/v1.schema.json");
        assert!(
            config_dir.join("schemas/user-config/v1.schema.json").is_file(),
            "user config schema dir created"
        );
        assert!(
            cache_root.join("schemas/user-cache-tools/v1.schema.json").is_file(),
            "cache tools v1 schema created"
        );
        assert!(
            cache_root.join("schemas/user-cache-tools/v2.schema.json").is_file(),
            "cache tools v2 schema created"
        );
        assert!(
            cache_root.join("schemas/user-cache-tool-metadata/v1.schema.json").is_file(),
            "cache tool metadata v1 schema created"
        );
        assert!(
            cache_root.join("schemas/user-cache-tool-metadata/v2.schema.json").is_file(),
            "cache tool metadata v2 schema created"
        );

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

    /// Resolving global paths is side-effect free (used by `global path`).
    #[test]
    fn resolve_with_overrides_is_side_effect_free() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache");
        let config_dir = dir.path().join("cfg");
        let paths = super::MediaPmGlobalPaths::resolve_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("resolve");
        assert_eq!(paths.user_cache_dir, cache_root);
        assert_eq!(paths.user_config_dir, config_dir);
        assert!(!dir.path().join("cache").exists(), "cache dir must not be created");
        assert!(!dir.path().join("cfg").exists(), "config dir must not be created");
    }

    /// Ensure migrates a v1 cache index to v2 immediately and stamps schema.
    #[test]
    fn ensure_persists_cache_index_v1_to_v2_migration_immediately() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&cache_root).expect("cache dir");
        let index_path = cache_root.join("tools.json");
        std::fs::write(
            &index_path,
            r#"{
  "version": 1,
  "entries": {
    "tool-a": {
      "hash": "blake3:abc",
      "last_access_unix_seconds": 1
    }
  }
}
"#,
        )
        .expect("seed v1 index");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure");

        let migrated: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&index_path).expect("read index"))
                .expect("json");
        assert_eq!(migrated["version"], 2, "v1 index must be migrated to v2 immediately");
        assert_eq!(migrated["$schema"], "schemas/user-cache-tools/v2.schema.json");
        assert_eq!(migrated["entries"]["tool-a"]["hash"], "blake3:abc");
        assert!(cache_root.join("schemas/user-cache-tools/v1.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tools/v2.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tool-metadata/v1.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tool-metadata/v2.schema.json").is_file());
        // No adjacent schema files at root.
        assert!(!cache_root.join("tools.v2.schema.json").exists());
        assert!(!cache_root.join("tool_metadata.v2.schema.json").exists());
    }

    /// Ensure removes obsolete schema files but keeps readable schema versions.
    #[test]
    fn ensure_removes_obsolete_cache_schema_files_and_keeps_readable_versions() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&cache_root).expect("cache dir");
        std::fs::create_dir_all(cache_root.join("schemas/user-cache-tools")).expect("schema dir");
        std::fs::write(cache_root.join("schemas/user-cache-tools/v0.schema.json"), "{}\n")
            .expect("stale");
        std::fs::write(cache_root.join("schemas/user-cache-tools/v999.schema.json"), "{}\n")
            .expect("stale");
        std::fs::write(cache_root.join("schemas/user-cache-tools/README.txt"), "keep\n")
            .expect("unknown");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure");

        assert!(!cache_root.join("schemas/user-cache-tools/v0.schema.json").exists());
        assert!(!cache_root.join("schemas/user-cache-tools/v999.schema.json").exists());
        assert!(cache_root.join("schemas/user-cache-tools/v1.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tools/v2.schema.json").is_file());
        assert_eq!(
            std::fs::read_to_string(cache_root.join("schemas/user-cache-tools/README.txt"))
                .expect("read"),
            "keep\n",
            "unknown files in schema dir must be preserved"
        );
    }

    /// Malformed cache index is preserved (not deleted/replaced) by ensure.
    #[test]
    fn ensure_preserves_malformed_cache_index() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&cache_root).expect("cache dir");
        let broken = "{ not json";
        std::fs::write(cache_root.join("tools.json"), broken).expect("seed broken");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure");

        assert_eq!(
            std::fs::read_to_string(cache_root.join("tools.json")).expect("read"),
            broken,
            "malformed cache index must be preserved"
        );
        assert!(
            cache_root.join("schemas/user-cache-tools/v2.schema.json").is_file(),
            "schemas still normalized"
        );
        assert!(cache_root.join("schemas/user-cache-tools").is_dir());
    }

    /// Unknown/unsupported cache index version is preserved untouched while schemas are normalized.
    #[test]
    fn ensure_preserves_unknown_version_cache_index_without_mutation() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&cache_root).expect("cache dir");

        let version_99 = "{\n  \"version\": 99,\n  \"entries\": {\"keep\": true}\n}\n";
        let string_version = "{\n  \"version\": \"2\",\n  \"entries\": {\"keep\": true}\n}\n";
        std::fs::write(cache_root.join("tools.json"), version_99).expect("seed v99");
        std::fs::write(cache_root.join("tool_metadata.json"), string_version)
            .expect("seed string version");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure");

        assert_eq!(
            std::fs::read_to_string(cache_root.join("tools.json")).expect("read"),
            version_99,
            "unknown numeric version index must not be mutated"
        );
        assert_eq!(
            std::fs::read_to_string(cache_root.join("tool_metadata.json")).expect("read"),
            string_version,
            "string version index must not be mutated"
        );
        assert!(
            cache_root.join("schemas/user-cache-tools/v2.schema.json").is_file(),
            "tools schemas still normalized"
        );
        assert!(
            cache_root.join("schemas/user-cache-tool-metadata/v2.schema.json").is_file(),
            "tool metadata schemas still normalized"
        );
    }

    /// Ensure fails fast on unsupported user config version and makes zero mutations.
    #[test]
    fn ensure_fails_fast_on_unsupported_user_config_version_with_zero_mutations() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).expect("config dir");
        let config_path = config_dir.join("config.json");
        std::fs::write(
            &config_path,
            r#"{"version":2,"user_cache_entry_ttl_seconds":1,"user_tool_content_cache_ttl_seconds":2,"user_tool_metadata_cache_ttl_seconds":3,"user_cache_prune_interval_seconds":4}"#,
        )
        .expect("seed v2 config");
        // Legacy layout that would be migrated/cleaned if ensure mutated.
        let legacy_cache = cache_root.join("cache");
        std::fs::create_dir_all(legacy_cache.join("store")).expect("legacy store");
        std::fs::write(legacy_cache.join("tools.json"), r#"{"version":1,"entries":{}}"#)
            .expect("legacy index");
        std::fs::write(legacy_cache.join("tools.v2.schema.json"), "old\n").expect("legacy schema");
        std::fs::write(config_dir.join("config.v0.schema.json"), "old\n").expect("adjacent");
        std::fs::write(cache_root.join("tools.v2.schema.json"), "old\n").expect("adjacent");

        let config_meta_before = std::fs::metadata(&config_path).expect("config meta");
        let legacy_meta_before = std::fs::metadata(&legacy_cache).expect("legacy meta");

        let error = super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect_err("unsupported config version must fail");
        assert!(error.to_string().contains("version"), "{error}");

        // Zero mutations: no dirs created/renamed, no schemas written, no cleanup.
        assert!(legacy_cache.join("tools.json").exists(), "legacy index untouched");
        assert!(legacy_cache.join("store").is_dir(), "legacy store untouched");
        assert!(legacy_cache.join("tools.v2.schema.json").exists(), "legacy schema untouched");
        assert!(
            config_dir.join("config.v0.schema.json").exists(),
            "adjacent config schema untouched"
        );
        assert!(
            cache_root.join("tools.v2.schema.json").exists(),
            "adjacent cache schema untouched"
        );
        assert!(!cache_root.join("schemas").exists(), "no schema dirs created");
        assert!(!cache_root.join("store").exists(), "no store dir created");
        assert_eq!(
            std::fs::metadata(&config_path).expect("config meta after").modified().ok(),
            config_meta_before.modified().ok(),
            "config file must not be rewritten"
        );
        assert_eq!(
            std::fs::metadata(&legacy_cache).expect("legacy meta after").modified().ok(),
            legacy_meta_before.modified().ok(),
            "legacy cache dir must not be mutated"
        );
    }

    /// Ensure fails fast on malformed user config with zero mutations.
    #[test]
    fn ensure_fails_fast_on_malformed_user_config_with_zero_mutations() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).expect("config dir");
        let config_path = config_dir.join("config.json");
        std::fs::write(&config_path, "{ not json").expect("seed malformed");
        let legacy_cache = cache_root.join("cache");
        std::fs::create_dir_all(&legacy_cache).expect("legacy cache");
        std::fs::write(legacy_cache.join("tools.v1.schema.json"), "old\n").expect("legacy schema");

        let error = super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect_err("malformed config must fail");
        let msg = error.to_string();
        assert!(
            msg.contains("config")
                || msg.contains("JSON")
                || msg.contains("parse")
                || msg.contains("decode"),
            "{msg}"
        );
        assert_eq!(std::fs::read_to_string(&config_path).expect("read"), "{ not json");
        assert!(legacy_cache.join("tools.v1.schema.json").exists(), "legacy schema untouched");
        assert!(!cache_root.join("schemas").exists(), "no schema dirs created");
    }

    /// Migration-only cleanup removes exact legacy adjacent schema patterns and
    /// removes legacy cache dir only when empty; it runs even without data migration.
    #[test]
    fn ensure_migration_only_legacy_adjacent_cleanup_is_exact_and_idempotent() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&cache_root).expect("cache root");
        std::fs::create_dir_all(&config_dir).expect("config dir");

        // Legacy adjacent files in config dir.
        std::fs::write(config_dir.join("config.v0.schema.json"), "old\n").expect("seed");
        std::fs::write(config_dir.join("config.v12.schema.json"), "old\n").expect("seed");
        std::fs::write(config_dir.join("config.v1.schema.json.bak"), "keep\n").expect("seed");
        std::fs::write(config_dir.join("config.schema.json"), "keep\n").expect("seed");
        std::fs::write(config_dir.join("config.v.schema.json"), "keep\n").expect("seed");
        std::fs::write(config_dir.join("notes.txt"), "keep\n").expect("seed");

        // Legacy adjacent files in cache dir.
        std::fs::write(cache_root.join("tools.v0.schema.json"), "old\n").expect("seed");
        std::fs::write(cache_root.join("tools.v999.schema.json"), "old\n").expect("seed");
        std::fs::write(cache_root.join("tool_metadata.v1.schema.json"), "old\n").expect("seed");
        std::fs::write(cache_root.join("tools.v2.schema.json.bak"), "keep\n").expect("seed");
        std::fs::write(cache_root.join("tool_metadata.schema.json"), "keep\n").expect("seed");
        std::fs::write(cache_root.join("random.txt"), "keep\n").expect("seed");

        // Legacy cache dir with only known schema patterns -> should be removed when empty.
        let legacy = cache_root.join("cache");
        std::fs::create_dir_all(&legacy).expect("legacy dir");
        std::fs::write(legacy.join("tools.v1.schema.json"), "old\n").expect("seed");
        std::fs::write(legacy.join("tool_metadata.v2.schema.json"), "old\n").expect("seed");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure");

        // Exact matches removed.
        assert!(!config_dir.join("config.v0.schema.json").exists());
        assert!(!config_dir.join("config.v12.schema.json").exists());
        assert!(!cache_root.join("tools.v0.schema.json").exists());
        assert!(!cache_root.join("tools.v999.schema.json").exists());
        assert!(!cache_root.join("tool_metadata.v1.schema.json").exists());
        // Non-matching preserved.
        assert!(config_dir.join("config.v1.schema.json.bak").exists());
        assert!(config_dir.join("config.schema.json").exists());
        assert!(config_dir.join("config.v.schema.json").exists());
        assert!(config_dir.join("notes.txt").exists());
        assert!(cache_root.join("tools.v2.schema.json.bak").exists());
        assert!(cache_root.join("tool_metadata.schema.json").exists());
        assert!(cache_root.join("random.txt").exists());
        // Legacy cache dir removed because it became empty after cleaning known patterns.
        assert!(!legacy.exists(), "legacy cache dir should be removed when empty");

        // Idempotent.
        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure again");
        assert!(config_dir.join("config.v1.schema.json.bak").exists());
    }

    /// Legacy cache dir is not removed when unknown files remain.
    #[test]
    fn ensure_keeps_legacy_cache_dir_when_not_empty() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        let legacy = cache_root.join("cache");
        std::fs::create_dir_all(&legacy).expect("legacy dir");
        std::fs::write(legacy.join("tools.v1.schema.json"), "old\n").expect("seed");
        std::fs::write(legacy.join("keep-me.txt"), "keep\n").expect("seed");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure");

        assert!(!legacy.join("tools.v1.schema.json").exists(), "known pattern cleaned");
        assert!(legacy.join("keep-me.txt").exists(), "unknown file preserved");
        assert!(legacy.is_dir(), "legacy dir kept because not empty");
    }

    /// When both legacy `cache/store` and new `store` exist, the leftover legacy
    /// store is removed so the legacy cache dir can be cleaned up (migration-only
    /// cleanup removes the empty legacy dir).
    #[test]
    fn ensure_removes_leftover_legacy_store_when_new_store_exists() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");

        let new_store = cache_root.join("store");
        std::fs::create_dir_all(&new_store).expect("new store");
        std::fs::write(new_store.join("keep.bin"), b"new").expect("new payload");

        let legacy = cache_root.join("cache");
        let legacy_store = legacy.join("store");
        std::fs::create_dir_all(&legacy_store).expect("legacy store");
        std::fs::write(legacy_store.join("stale.bin"), b"old").expect("legacy payload");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure");

        assert!(new_store.join("keep.bin").is_file(), "new store content must be preserved");
        assert_eq!(std::fs::read(new_store.join("keep.bin")).expect("read new payload"), b"new");
        assert!(!legacy_store.exists(), "leftover legacy store must be removed");
        assert!(
            !legacy.exists(),
            "legacy cache dir should be removed once the leftover store is gone"
        );
    }

    /// Workspace `export_config_contracts` keeps independent root schema layout while
    /// user-dir schemas coexist in the user config/cache dirs.
    #[test]
    fn workspace_export_coexists_with_user_dir_schemas() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        let workspace_export = dir.path().join("workspace-export");
        let conductor_export = dir.path().join("conductor-export");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure user dirs");

        crate::export_config_contracts(Some(&workspace_export), Some(&conductor_export))
            .expect("workspace export");

        // User-dir schemas exist in the new layout.
        assert!(config_dir.join("schemas/user-config/v1.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tools/v2.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tool-metadata/v2.schema.json").is_file());

        // Workspace export keeps independent root schema layout (not under schemas/).
        assert!(workspace_export.join("user-config/v1.schema.json").is_file());
        assert!(workspace_export.join("user-cache-tools/v1.schema.json").is_file());
        assert!(workspace_export.join("user-cache-tools/v2.schema.json").is_file());
        assert!(workspace_export.join("user-cache-tool-metadata/v1.schema.json").is_file());
        assert!(workspace_export.join("user-cache-tool-metadata/v2.schema.json").is_file());
        assert!(
            !workspace_export.join("schemas/user-config/v1.schema.json").exists(),
            "workspace export must not use user-dir schemas/ layout"
        );
    }

    /// Clear removes only cache content and recreates cache+config defaults, preserving config file.
    #[test]
    fn clear_preserves_user_config_and_recreates_cache_layout() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure");
        let config_file = config_dir.join("config.json");
        std::fs::write(
            &config_file,
            r#"{"$schema":"schemas/user-config/v1.schema.json","version":1,"user_cache_entry_ttl_seconds":42,"user_tool_content_cache_ttl_seconds":604800,"user_tool_metadata_cache_ttl_seconds":86400,"user_cache_prune_interval_seconds":86400}
"#,
        )
        .expect("custom config");
        std::fs::write(cache_root.join("tools.json"), "broken").expect("junk cache");

        super::global_tool_cache_clear(Some(cache_root.as_path()), Some(config_dir.as_path()))
            .expect("clear");

        let preserved = std::fs::read_to_string(&config_file).expect("read config");
        assert!(preserved.contains("\"user_cache_entry_ttl_seconds\": 42"), "config preserved");
        assert!(cache_root.join("store").is_dir(), "cache store recreated");
        assert!(
            cache_root.join("schemas/user-cache-tools/v2.schema.json").is_file(),
            "schema recreated"
        );
        assert!(
            cache_root.join("schemas/user-cache-tool-metadata/v2.schema.json").is_file(),
            "schema recreated"
        );
        assert!(!cache_root.join("tools.v2.schema.json").exists(), "no adjacent schema");
    }
    /// Already-v2 cache with stale legacy adjacent schemas is normalized and cleaned.
    #[test]
    fn ensure_cleans_legacy_adjacent_schemas_even_when_cache_already_v2() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&cache_root).expect("cache dir");
        std::fs::write(
            cache_root.join("tools.json"),
            "{\n  \"$schema\": \"schemas/user-cache-tools/v2.schema.json\",\n  \"version\": 2,\n  \"entries\": {}\n}\n",
        )
        .expect("seed v2");
        std::fs::write(cache_root.join("tools.v2.schema.json"), "old\n").expect("stale adjacent");
        std::fs::write(cache_root.join("tool_metadata.v1.schema.json"), "old\n")
            .expect("stale adjacent");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("ensure");

        let index: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(cache_root.join("tools.json")).unwrap())
                .unwrap();
        assert_eq!(index["$schema"], "schemas/user-cache-tools/v2.schema.json");
        assert_eq!(index["version"], 2);
        assert!(!cache_root.join("tools.v2.schema.json").exists());
        assert!(!cache_root.join("tool_metadata.v1.schema.json").exists());
    }

    /// Byte-identical cache index/schema writes preserve mtimes.
    #[test]
    fn ensure_preserves_mtime_for_unchanged_cache_index_and_schemas() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");

        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("first ensure");

        // Make a v2 index with current schema ref so it is unchanged.
        let index_path = cache_root.join("tools.json");
        std::fs::write(
            &index_path,
            "{\n  \"$schema\": \"schemas/user-cache-tools/v2.schema.json\",\n  \"version\": 2,\n  \"entries\": {}\n}\n",
        )
        .expect("write normalized index");
        let schema_path = cache_root.join("schemas/user-cache-tools/v2.schema.json");
        let index_meta_before = std::fs::metadata(&index_path).expect("index meta");
        let schema_meta_before = std::fs::metadata(&schema_path).expect("schema meta");

        std::thread::sleep(std::time::Duration::from_millis(20));
        super::ensure_global_directory_layout_with_overrides(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("second ensure");

        let index_meta_after = std::fs::metadata(&index_path).expect("index meta after");
        let schema_meta_after = std::fs::metadata(&schema_path).expect("schema meta after");
        assert_eq!(
            index_meta_before.modified().ok(),
            index_meta_after.modified().ok(),
            "unchanged cache index must not be rewritten"
        );
        assert_eq!(
            schema_meta_before.modified().ok(),
            schema_meta_after.modified().ok(),
            "unchanged cache schema must not be rewritten"
        );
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

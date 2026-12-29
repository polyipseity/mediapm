//! User-level download cache wrapper.
//!
//! A thin newtype wrapper around the generic [`Cache`] that anchors the cache
//! root at a user-level directory (OS cache dir).

use std::ops::Deref;
use std::path::{Path, PathBuf};

use crate::cache::{Cache, CacheDomainConfig};
use crate::error::ConductorError;

/// Cache domain holding downloaded tool payloads.
pub const TOOL_CONTENT_DOMAIN: &str = "tools";
/// Cache domain holding resolved tool version/tag answers.
pub const TOOL_METADATA_DOMAIN: &str = "tool_metadata";
/// Index file for the tool content domain.
pub const TOOL_CONTENT_INDEX_FILE_NAME: &str = "tools.json";
/// Index file for the tool metadata domain.
pub const TOOL_METADATA_INDEX_FILE_NAME: &str = "tool_metadata.json";
/// Schema directory id for the user-cache tools index (`tools.json`).
pub const USER_CACHE_TOOLS_SCHEMA_ID: &str = "user-cache-tools";
/// Schema directory id for the user-cache tool metadata index (`tool_metadata.json`).
pub const USER_CACHE_TOOL_METADATA_SCHEMA_ID: &str = "user-cache-tool-metadata";
/// Current user-cache index schema version, tied to cache index format version 2.
pub const CACHE_INDEX_SCHEMA_VERSION: u32 = 2;

/// Returns the relative `$schema` ref for a user-cache index schema file.
///
/// The ref is resolved relative to the cache index JSON file and points into
/// the user-scope schema directory: `schemas/<schema-id>/v<version>.schema.json`.
#[must_use]
pub fn cache_index_schema_ref(schema_id: &str, version: u32) -> String {
    format!("schemas/{schema_id}/v{version}.schema.json")
}

/// TTL policy for the domains of the user-wide download cache.
///
/// The `tools` domain holds downloaded payloads and `tool_metadata` holds
/// resolved version/tag answers. A domain without a dedicated field falls back
/// to `entry_seconds`, which is the rule a future cache type follows: add a
/// dedicated field only when that domain's lifetime genuinely differs from the
/// generic one, and document why; otherwise the generic entry TTL applies.
/// This policy is independent of `recheck`: the recheck gate decides whether a
/// recorded deployment is reused, while a cached answer is fresh purely by its
/// age against these TTLs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheTtls {
    /// Fallback maximum age for a domain with no dedicated TTL, in seconds.
    pub entry_seconds: u64,
    /// Maximum age of a `tool_metadata` entry, in seconds.
    pub metadata_seconds: u64,
    /// Maximum age of a `tools` entry, in seconds.
    pub content_seconds: u64,
    /// Interval between background prune passes, in seconds.
    ///
    /// This never shortens a domain TTL and never gates a manual prune: it
    /// schedules the background loop only.
    pub prune_interval_seconds: u64,
}

impl Default for CacheTtls {
    fn default() -> Self {
        Self {
            entry_seconds: crate::defaults::DEFAULT_CACHE_ENTRY_TTL_SECONDS,
            metadata_seconds: crate::defaults::DEFAULT_TOOL_METADATA_CACHE_TTL_SECONDS,
            content_seconds: crate::defaults::DEFAULT_TOOL_CONTENT_CACHE_TTL_SECONDS,
            prune_interval_seconds: crate::defaults::DEFAULT_CACHE_PRUNE_INTERVAL_SECONDS,
        }
    }
}

impl CacheTtls {
    /// Maximum age for one cache domain, in seconds.
    ///
    /// Dedicated domains keep their own field; anything else gets the generic
    /// entry TTL.
    #[must_use]
    pub fn entry_ttl_for_domain(self, domain: &str) -> u64 {
        match domain {
            TOOL_CONTENT_DOMAIN => self.content_seconds,
            TOOL_METADATA_DOMAIN => self.metadata_seconds,
            _ => self.entry_seconds,
        }
    }

    /// Domain config for the downloaded payloads (`tools.json`).
    #[must_use]
    pub fn content_domain(self) -> CacheDomainConfig {
        CacheDomainConfig {
            domain: TOOL_CONTENT_DOMAIN.to_string(),
            index_file_name: TOOL_CONTENT_INDEX_FILE_NAME.to_string(),
            entry_ttl_seconds: self.entry_ttl_for_domain(TOOL_CONTENT_DOMAIN),
            index_schema_ref: Some(cache_index_schema_ref(
                USER_CACHE_TOOLS_SCHEMA_ID,
                CACHE_INDEX_SCHEMA_VERSION,
            )),
        }
    }

    /// Domain config for the resolved version/tag answers (`tool_metadata.json`).
    #[must_use]
    pub fn metadata_domain(self) -> CacheDomainConfig {
        CacheDomainConfig {
            domain: TOOL_METADATA_DOMAIN.to_string(),
            index_file_name: TOOL_METADATA_INDEX_FILE_NAME.to_string(),
            entry_ttl_seconds: self.entry_ttl_for_domain(TOOL_METADATA_DOMAIN),
            index_schema_ref: Some(cache_index_schema_ref(
                USER_CACHE_TOOL_METADATA_SCHEMA_ID,
                CACHE_INDEX_SCHEMA_VERSION,
            )),
        }
    }

    /// Domain configs for one cache root holding both domains.
    ///
    /// This is the single place the domain names, index files and TTL wiring
    /// are written down, so every open site describes the same cache.
    #[must_use]
    pub fn domains(self) -> Vec<CacheDomainConfig> {
        vec![self.content_domain(), self.metadata_domain()]
    }
}

/// Returns the default user-scope cache root for `mediapm` invocations.
///
/// Path: `<os-cache-dir>/mediapm`
#[must_use]
pub fn default_mediapm_user_download_cache_root() -> Option<PathBuf> {
    dirs::cache_dir().map(|root| root.join("mediapm"))
}

/// User-level download cache wrapping the generic Cache engine.
///
/// All Cache methods are accessible via Deref.
#[derive(Clone)]
pub struct UserLevelCache(Cache);

impl Deref for UserLevelCache {
    type Target = Cache;
    fn deref(&self) -> &Cache {
        &self.0
    }
}

impl UserLevelCache {
    /// Wraps an existing [`Cache`] instance as a user-level cache.
    #[must_use]
    pub fn from_cache(cache: Cache) -> Self {
        Self(cache)
    }

    /// Reports whether a background prune loop is running for this cache.
    ///
    /// Short-lived callers that open without background use this to prove the
    /// no-background contract.
    #[must_use]
    pub fn has_background_prune_guard(&self) -> bool {
        self.0.get_bg_guard().is_some()
    }

    /// Opens at an explicit root with custom index file and TTL.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when filesystem preparation or CAS opening
    /// fails.
    pub async fn open(
        root: &Path,
        index_file_name: &str,
        entry_ttl_seconds: u64,
    ) -> Result<Self, ConductorError> {
        Cache::open(
            root,
            &[CacheDomainConfig {
                domain: "default".to_string(),
                index_file_name: index_file_name.to_string(),
                entry_ttl_seconds,
                index_schema_ref: None,
            }],
        )
        .await
        .map(Self)
    }

    /// Opens a user-level cache for the duration of `body` and shuts it down
    /// before returning.
    ///
    /// The cache is opened as a loop-starting cache. After `body` resolves,
    /// [`Cache::shutdown`] is awaited so background maintenance and any
    /// dispatched index writes are quiesced before the cache drops.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when opening the cache fails.
    pub async fn with_open<R, F>(
        root: &Path,
        index_file_name: &str,
        entry_ttl_seconds: u64,
        body: F,
    ) -> Result<R, ConductorError>
    where
        F: for<'a> FnOnce(&'a Self) -> std::pin::Pin<Box<dyn std::future::Future<Output = R> + 'a>>,
    {
        let cache = Self::open(root, index_file_name, entry_ttl_seconds).await?;
        let result = body(&cache).await;
        cache.shutdown().await;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CacheTtls, TOOL_CONTENT_DOMAIN, TOOL_CONTENT_INDEX_FILE_NAME, TOOL_METADATA_DOMAIN,
        TOOL_METADATA_INDEX_FILE_NAME, UserLevelCache, default_mediapm_user_download_cache_root,
    };

    /// The policy defaults come from the conductor's central defaults, and a
    /// domain without a dedicated field falls back to the generic entry TTL.
    #[test]
    fn cache_ttls_default_from_conductor_defaults_and_select_by_domain() {
        assert_eq!(
            CacheTtls::default(),
            CacheTtls {
                entry_seconds: crate::defaults::DEFAULT_CACHE_ENTRY_TTL_SECONDS,
                metadata_seconds: crate::defaults::DEFAULT_TOOL_METADATA_CACHE_TTL_SECONDS,
                content_seconds: crate::defaults::DEFAULT_TOOL_CONTENT_CACHE_TTL_SECONDS,
                prune_interval_seconds: crate::defaults::DEFAULT_CACHE_PRUNE_INTERVAL_SECONDS,
            }
        );
        let ttls = CacheTtls {
            entry_seconds: 1,
            metadata_seconds: 2,
            content_seconds: 3,
            prune_interval_seconds: 4,
        };
        assert_eq!(ttls.entry_ttl_for_domain("a_future_domain"), 1);
        assert_eq!(ttls.entry_ttl_for_domain(TOOL_CONTENT_DOMAIN), 3);
        assert_eq!(ttls.entry_ttl_for_domain(TOOL_METADATA_DOMAIN), 2);

        let domains = ttls.domains();
        assert_eq!(domains.len(), 2);
        assert_eq!(domains[0].domain, TOOL_CONTENT_DOMAIN);
        assert_eq!(domains[0].index_file_name, TOOL_CONTENT_INDEX_FILE_NAME);
        assert_eq!(domains[0].entry_ttl_seconds, 3);
        assert_eq!(domains[1].domain, TOOL_METADATA_DOMAIN);
        assert_eq!(domains[1].index_file_name, TOOL_METADATA_INDEX_FILE_NAME);
        assert_eq!(domains[1].entry_ttl_seconds, 2);
    }

    /// Protects the default mediapm user cache root.
    #[test]
    fn default_cache_roots_use_flat_cache_layout() {
        let mediapm_root = default_mediapm_user_download_cache_root();
        if let Some(mediapm_root) = mediapm_root {
            assert!(
                mediapm_root.ends_with("mediapm"),
                "mediapm user cache root must end with 'mediapm', got: {}",
                mediapm_root.display()
            );
        }
    }

    /// The scoped user-level helper opens a loop-starting cache, runs the body,
    /// drains on return, and propagates open errors.
    #[tokio::test]
    async fn user_level_cache_with_open_runs_body_drains_and_propagates_open_error() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let value = UserLevelCache::with_open(root.path(), "tools.json", 3600, |cache| {
            Box::pin(async move {
                cache.store_bytes("default", "scoped-key", b"scoped").await;
                cache.lookup_bytes("default", "scoped-key").await
            })
        })
        .await
        .expect("with_open");
        assert_eq!(value, Some(b"scoped".to_vec()));

        let store_path = root.path().join("blocked-store");
        std::fs::create_dir_all(&store_path).expect("create dir");
        let blocked = store_path.join("store");
        std::fs::write(&blocked, b"not a directory").expect("create blocking file");
        let result =
            UserLevelCache::with_open(&store_path, "tools.json", 3600, |_cache| Box::pin(async {}))
                .await;
        assert!(result.is_err(), "open failure must propagate from scoped helper");
    }
}

//! CAS-backed multi-domain cache engine.
//!
//! Provides a generic CAS-backed cache for reusing payload bytes across
//! conductor subsystems. A single [`Cache`] manages multiple named domains,
//! each with its own index file and TTL policy, all backed by one shared
//! CAS `store/` directory.
//!
//! Cache layout:
//!
//! - `<root>/store/` — CAS payload objects (shared across all domains).
//! - `<root>/*.json` — key-to-hash metadata index files, one per domain.
//!
//! Where the root is placed determines the effective scope (user-level cache,
//! workspace cache, project cache, etc.).
//!
//! The user-level cache wrapper is in [`crate::cache_user_level`].

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mediapm_cas::{
    BackgroundMaintenanceGuard, CasApi, CasError, FileSystemCas, Hash, VerifyTriggerStrategy,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::error::ConductorError;

/// Current on-disk index format marker.
///
/// Version 2 dropped the persisted prune timestamp: an explicit prune has no
/// cooldown, and the background loop keeps its interval in memory, so nothing
/// reads a stored run time any more.
const INDEX_VERSION: u32 = crate::cache_user_level::CACHE_INDEX_SCHEMA_VERSION;
/// First index format, which also persisted a prune timestamp.
///
/// Read for compatibility so an upgrade keeps the entries instead of treating
/// the file as unreadable; the next write publishes [`INDEX_VERSION`].
const LEGACY_INDEX_VERSION: u32 = 1;
/// Default metadata index file name.
const DEFAULT_INDEX_FILE_NAME: &str = "tools.json";

/// Directory under the workspace cache root that holds conductor maintenance
/// bookkeeping.
pub const CONDUCTOR_MAINTENANCE_DIR_NAME: &str = "conductor";

/// File name of the persisted conductor maintenance cursor.
pub const CONDUCTOR_MAINTENANCE_CURSOR_FILE_NAME: &str = "maintenance.json";

/// Workspace cache root for a conductor runtime directory.
///
/// The runtime directory owns its cache tree at `<runtime>/cache`, the same
/// layout `MediaPmPaths` uses in mediapm. The maintenance cursor lives there
/// rather than in the runtime root's state files, because it is disposable
/// bookkeeping and not orchestration state.
#[must_use]
pub fn workspace_cache_root(runtime_dir: &Path) -> PathBuf {
    runtime_dir.join("cache")
}

/// Path of the conductor maintenance cursor under `cache_root`.
///
/// See `crate::maintenance` for why the progress is persisted and why
/// deleting the file is safe.
#[must_use]
pub fn maintenance_cursor_path(cache_root: &Path) -> PathBuf {
    cache_root.join(CONDUCTOR_MAINTENANCE_DIR_NAME).join(CONDUCTOR_MAINTENANCE_CURSOR_FILE_NAME)
}

/// Default interval between cache prune cycles (24 hours).
const CACHE_PRUNE_INTERVAL_SECONDS: u64 = crate::defaults::DEFAULT_CACHE_PRUNE_INTERVAL_SECONDS;

/// Fixed entry TTL for automatic cache eviction (7 days).
pub const ENTRY_TTL_SECONDS: u64 = crate::defaults::DEFAULT_CACHE_ENTRY_TTL_SECONDS;
/// Minimum interval between persisted access-timestamp updates (5 minutes).
const TOUCH_PERSIST_INTERVAL_SECONDS: u64 = 5 * 60;

/// Summary of one cache-prune operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CachePruneReport {
    /// Number of logical key entries removed from index metadata.
    pub removed_entries: usize,
    /// Number of CAS payload objects removed from `store/`.
    pub removed_payloads: usize,
}

/// Configuration for one named cache domain within a [`Cache`].
///
/// Each domain has its own index file, TTL policy, and in-memory index.
/// All domains share the same CAS `store/` directory within the cache root.
#[derive(Debug, Clone)]
pub struct CacheDomainConfig {
    /// Logical domain identifier (used as the `domain` parameter in all
    /// `Cache` methods).
    pub domain: String,
    /// File name for the JSON metadata index (e.g. `"tools.json"`).
    /// Will be normalized to ensure a `.json` extension.
    pub index_file_name: String,
    /// Entry TTL in seconds for automatic cache eviction in this domain.
    pub entry_ttl_seconds: u64,
    /// Optional `$schema` reference written into the index file.
    pub index_schema_ref: Option<String>,
}

/// Internal state for one named cache domain.
struct DomainState {
    /// Path to the JSON metadata index file on disk.
    index_path: PathBuf,
    /// In-memory index guarded for concurrent worker access.
    index: Arc<Mutex<CacheIndex>>,
    /// Entry TTL in seconds for automatic cache eviction.
    entry_ttl_seconds: u64,
    /// Optional `$schema` reference written into the index file.
    index_schema_ref: Option<String>,
    /// Unix seconds of the last `touch()`-driven index persistence.
    /// 0 means "not persisted yet" — first `touch()` after construction
    /// or restart always persists.
    last_touch_persist: AtomicU64,
    /// Index writes this domain has dispatched to the blocking pool and not yet
    /// seen finish.
    ///
    /// Shared by every clone of this state, so the background prune task, a
    /// foreground prune, and the [`Cache`] handle that waits on it count the
    /// same writes.
    in_flight_writes: Arc<InFlightIndexWrites>,
}

impl Clone for DomainState {
    fn clone(&self) -> Self {
        Self {
            index_path: self.index_path.clone(),
            index: self.index.clone(),
            entry_ttl_seconds: self.entry_ttl_seconds,
            index_schema_ref: self.index_schema_ref.clone(),
            last_touch_persist: AtomicU64::new(self.last_touch_persist.load(Ordering::Relaxed)),
            in_flight_writes: Arc::clone(&self.in_flight_writes),
        }
    }
}

/// Index writes a domain has handed to the blocking pool and not yet seen
/// finish, with a wakeup for a waiter that must observe the count reach zero.
///
/// [`BackgroundMaintenanceGuard::shutdown`] settles the task, not the closures it
/// dispatched: an abort cannot cancel work the pool has already accepted, so a
/// write that is queued but not started still runs whenever the pool reaches it.
/// While it is queued it holds no mutex, so probing one proves nothing about it.
/// This count is what records it, because the reservation is taken before the
/// dispatch rather than inside the closure.
///
/// Exactly one dispatch site writes an index through the pool: Phase 2 of
/// [`prune_expired_inner_core`]. The Phase 3 scan there only reads indexes, and
/// `open_domain_setup`'s creation write is awaited before any [`DomainState`]
/// exists. The other writers (`touch`, `touch_index_entry`, `remove_index_entry`
/// and the [`Drop`] flush) write inline on the thread that called them with the
/// domain mutex held, so they never reach the pool and reserve nothing; the
/// mutex probe in [`Cache::shutdown`] is what covers a concurrent one of those.
#[derive(Debug, Default)]
struct InFlightIndexWrites {
    /// Dispatched write closures still running or still queued.
    pending: AtomicUsize,
    /// Wakes a waiter whenever a closure finishes, so a waiter that registered
    /// before the count reached zero is not lost.
    drained: Notify,
}

impl InFlightIndexWrites {
    /// Reserves one slot before the closure is handed to the pool.
    ///
    /// The returned lease releases the slot when it drops, which is the end of
    /// the write closure. Reserving here rather than inside the closure is the
    /// point: a write the pool has not started yet is one
    /// [`Cache::shutdown`] must still wait for.
    fn reserve(self: &Arc<Self>) -> InFlightIndexWrite {
        self.pending.fetch_add(1, Ordering::AcqRel);
        InFlightIndexWrite { writes: Arc::clone(self) }
    }

    /// Waits until no dispatched write is outstanding.
    ///
    /// Returns immediately when nothing is in flight. Each iteration registers
    /// interest before reading the count, so a completion between the two calls
    /// still wakes this waiter through `notify_waiters`.
    ///
    /// The wait has no ceiling, and needs none. Every reservation is owned by
    /// the closure it stands for: a dispatch site reserves immediately before
    /// the dispatch and moves the lease into the closure, which is what Phase 2
    /// of [`prune_expired_inner_core`] does, so the release is tied to that
    /// closure's lifetime and happens whether the closure runs to completion,
    /// panics, or is dropped unrun because the pool discarded it. The count
    /// therefore falls to zero without help, and this loop terminates.
    ///
    /// A dispatch site added later keeps that true by doing the same: reserve
    /// immediately before [`spawn_blocking`](tokio::task::spawn_blocking) and
    /// move the lease into the closure. A reservation kept by the dispatching
    /// task instead has no release tied to the work it counts, and that is the
    /// only shape that could hang this wait; no such site exists today.
    async fn wait_until_drained(&self) {
        loop {
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.pending.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// One reservation in [`InFlightIndexWrites`], released when the write it
/// stands for finishes.
struct InFlightIndexWrite {
    /// The counter this reservation holds a slot in.
    writes: Arc<InFlightIndexWrites>,
}

impl Drop for InFlightIndexWrite {
    fn drop(&mut self) {
        self.writes.pending.fetch_sub(1, Ordering::AcqRel);
        self.writes.drained.notify_waiters();
    }
}

/// Cancellation signal shared by the background prune loop and its owner.
///
/// The flag is the state the loop reads between passes, and the notify is what
/// wakes a loop already waiting for the next interval, so a cancelled loop
/// leaves the wait instead of sleeping it out. It is in memory only: a
/// cancelled loop keeps nothing on disk to resume from.
#[derive(Debug, Default)]
struct PruneCancel {
    /// Set once cancellation is requested; never cleared.
    cancelled: Arc<AtomicBool>,
    /// Wakes a loop waiting for the next interval.
    wake: Notify,
}

impl PruneCancel {
    /// Requests cancellation and wakes a waiting loop. Idempotent.
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        self.wake.notify_waiters();
    }

    /// Whether cancellation was requested.
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    /// Resolves once cancellation was requested.
    ///
    /// Interest is registered before the flag is read, so a [`Self::cancel`]
    /// between the two calls still wakes this waiter.
    async fn cancelled(&self) {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

/// Spawns the background prune loop and wraps it in its guard.
///
/// The first pass runs immediately, so opening a cache starts with a prune.
/// Each later pass waits `interval` counted from the previous pass's
/// completion, and the wait is [`PruneCancel`]-selected so cancellation ends
/// the loop promptly instead of after the interval.
fn spawn_prune_loop(
    cas: FileSystemCas,
    domains: BTreeMap<String, DomainState>,
    clock: Clock,
    interval: Duration,
    cancel: &Arc<PruneCancel>,
    #[cfg(test)] prune_passes: Option<Arc<AtomicU64>>,
) -> BackgroundMaintenanceGuard {
    let loop_cancel = Arc::clone(cancel);
    let domain_names: Vec<String> = domains.keys().cloned().collect();
    let handle = tokio::spawn(async move {
        loop {
            if loop_cancel.is_cancelled() {
                break;
            }
            for domain in &domain_names {
                let _ = prune_expired_inner_core(&cas, &domains, domain, clock.now()).await;
            }
            #[cfg(test)]
            if let Some(prune_passes) = &prune_passes {
                prune_passes.fetch_add(1, Ordering::SeqCst);
            }
            // Rest between passes: the wait starts only now that this pass
            // finished, never when it started.
            tokio::select! {
                () = tokio::time::sleep(interval) => {}
                () = loop_cancel.cancelled() => break,
            }
        }
    });
    BackgroundMaintenanceGuard::new(Arc::clone(&cancel.cancelled), handle)
}

/// Generic CAS-backed multi-domain cache.
///
/// Manages multiple named domains, each with its own index file and TTL,
/// all backed by one shared CAS `store/` directory.
///
/// Wrap it in a domain-typed struct (e.g.
/// [`UserLevelCache`](crate::cache_user_level::UserLevelCache)) to attach
/// scope-specific constructors and policies.
#[derive(Clone)]
pub struct Cache {
    /// Shared CAS store that persists cached payload bytes for all domains.
    cas: FileSystemCas,
    /// Map of named domains to their index state and TTL.
    domains: BTreeMap<String, DomainState>,
    /// Background maintenance guard for periodic prune, if started.
    bg_guard: Option<Arc<BackgroundMaintenanceGuard>>,
    /// Root directory this cache was opened at.
    ///
    /// Used by [`Drop`] to skip the index flush when the root has been
    /// removed while a handle is still alive: flushing would recreate the
    /// root as an index-only orphan directory.
    root: PathBuf,
    /// Source of every expiry timestamp this cache reads.
    clock: Clock,
    /// Whether [`Self::shutdown`] completed for this cache instance.
    ///
    /// Shared across clones so a shutdown on one handle satisfies the last
    /// handle that drops.
    shutdown_completed: Arc<AtomicBool>,
    /// Identity token whose strong count tracks live [`Cache`] handles for
    /// this instance; the final drop observes a count of one.
    lifecycle_token: Arc<()>,
    /// Interval between background prune passes.
    ///
    /// Resolved policy, kept so a test can observe that the caller's value was
    /// threaded into the loop rather than the engine default.
    prune_interval: Duration,
    /// Cancellation signal shared with the background prune loop.
    prune_cancel: Arc<PruneCancel>,
}

/// Creates the CAS store and loads all domain index files.
///
/// Test-only opener for tests that are not about the reconstructed-bytes
/// cache: it opens with the CAS library's default reconstructed-bytes cache
/// TTL. Production callers state the TTL they resolved and go through
/// [`open_domain_setup_with_cache_ttl`].
#[cfg(test)]
async fn open_domain_setup(
    root: &Path,
    domains: &[CacheDomainConfig],
    verify_strategies: Vec<VerifyTriggerStrategy>,
) -> Result<(FileSystemCas, BTreeMap<String, DomainState>), ConductorError> {
    open_domain_setup_with_cache_ttl(
        root,
        domains,
        verify_strategies,
        mediapm_cas::defaults::CACHE_TTL,
    )
    .await
}

/// Creates the CAS store with an explicit reconstructed-bytes cache TTL and
/// loads all domain index files.
async fn open_domain_setup_with_cache_ttl(
    root: &Path,
    domains: &[CacheDomainConfig],
    verify_strategies: Vec<VerifyTriggerStrategy>,
    cache_ttl: Duration,
) -> Result<(FileSystemCas, BTreeMap<String, DomainState>), ConductorError> {
    let store_dir = root.join("store");
    fs::create_dir_all(&store_dir).map_err(|source| ConductorError::Io {
        operation: "creating cache store directory".to_string(),
        path: store_dir.clone(),
        source,
    })?;
    let cas =
        FileSystemCas::open_with_strategies_and_cache_ttl(&store_dir, verify_strategies, cache_ttl)
            .await
            .map_err(|source| {
                ConductorError::Workflow(format!(
                    "opening cache CAS store at '{}' failed: {source}",
                    store_dir.display()
                ))
            })?;

    let mut domains_map = BTreeMap::new();
    for config in domains {
        let normalized_index_file_name = normalize_index_file_name(&config.index_file_name);
        let index_path = root.join(normalized_index_file_name);
        let index = load_index_file(&index_path).await;
        if !index_path.exists() {
            let ip = index_path.clone();
            let idx = index.clone();
            let schema_ref = config.index_schema_ref.clone();
            match tokio::task::spawn_blocking(move || {
                write_index_file(&ip, &idx, schema_ref.as_deref())
            })
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(
                        "cache index '{}' could not be created at open, so this run starts empty: {error}",
                        index_path.display()
                    );
                }
                Err(join_error) => {
                    tracing::warn!(
                        "cache index '{}' creation task panicked: {join_error}",
                        index_path.display()
                    );
                }
            }
        }
        domains_map.insert(
            config.domain.clone(),
            DomainState {
                index_path,
                index: Arc::new(Mutex::new(index)),
                entry_ttl_seconds: config.entry_ttl_seconds,
                index_schema_ref: config.index_schema_ref.clone(),
                last_touch_persist: AtomicU64::new(0),
                in_flight_writes: Arc::new(InFlightIndexWrites::default()),
            },
        );
    }

    Ok((cas, domains_map))
}

/// Core prune logic for one domain.
///
/// The background maintenance loop and the foreground prune both run this, so
/// there is one definition of what expires and what is reclaimed.
///
/// Takes the CAS store and domain map directly instead of a full [`Cache`]:
/// the background prune task captures owned clones, so it never keeps a
/// `Cache` alive past its owning scope. A lingering `Cache` clone would run
/// its [`Drop`] index flush at teardown — after the owning `TempDir`
/// already removed the directory — and `write_index_file`'s `create_dir_all`
/// would recreate it as an index-only orphan under `$TMPDIR`. The [`Drop`]
/// root-exists guard is the primary defense; this capture pattern avoids the
/// flush at teardown entirely.
///
/// Synchronous filesystem I/O is offloaded to [`tokio::task::spawn_blocking`]
/// to avoid blocking the async runtime.
async fn prune_expired_inner_core(
    cas: &FileSystemCas,
    domains: &BTreeMap<String, DomainState>,
    domain: &str,
    now: u64,
) -> Result<CachePruneReport, ConductorError> {
    // ── Phase 1: collect expired entries and snapshot the index ──
    //
    // All domain_state borrows are dropped before any await so the
    // resulting Future is Send (required by tokio::spawn background
    // loop).
    let (index_path, expired_keys, expired_hashes) = {
        let domain_state = domains
            .get(domain)
            .ok_or_else(|| ConductorError::Workflow(format!("unknown cache domain '{domain}'")))?;
        let cutoff = now.saturating_sub(domain_state.entry_ttl_seconds);
        let index_path = domain_state.index_path.clone();
        let mut index = domain_state.index.lock().map_err(|_| {
            ConductorError::Internal("locking cache index mutex failed".to_string())
        })?;
        let mut expired_keys = Vec::new();
        let mut expired_hashes = Vec::new();
        for (key, entry) in &index.entries {
            if entry.last_access_unix_seconds <= cutoff {
                expired_keys.push(key.clone());
                expired_hashes.push(entry.hash.clone());
            }
        }
        for key in &expired_keys {
            index.entries.remove(key);
        }
        // domain_state and index (MutexGuard) dropped here. The snapshot is
        // deliberately *not* taken here: Phase 2 re-reads the live index
        // under the same lock it writes under.
        (index_path, expired_keys, expired_hashes)
    };

    // ── Phase 2: persist the mutated index via spawn_blocking ──
    //
    // The write happens while the domain's index mutex is held, and the mutex
    // is taken *and released inside the closure* so no `MutexGuard` ever
    // crosses the `.await` below. That is what makes two writers to one
    // domain impossible to order wrongly: whoever holds the mutex snapshots
    // and writes as one step, so the next writer to take the mutex both sees
    // the previous write's rows and cannot be overtaken by it.
    //
    // Releasing the mutex before the write instead (as this phase once did)
    // let a background pass publish a snapshot older than a concurrent
    // `store_bytes` that had already persisted a newer one, which erased a
    // live row from the file. Phase 3 then scans the file, legitimately does
    // not find that row's hash, and Phase 4 reclaims a payload the cache
    // still references. Guarded by
    // `concurrent_index_persists_publish_in_mutation_order`.
    //
    // The file I/O still runs on a blocking thread, so holding the mutex
    // across it never blocks a tokio worker thread.
    let write_state = domains
        .get(domain)
        .ok_or_else(|| ConductorError::Workflow(format!("unknown cache domain '{domain}'")))?
        .clone();
    // Reserve before the dispatch, not inside the closure: a closure the pool
    // has accepted but not started survives the task's abort, and while it is
    // queued it holds no mutex, so [`Cache::shutdown`] can only wait for it
    // through this count.
    let write_lease = write_state.in_flight_writes.reserve();
    tokio::task::spawn_blocking(move || {
        let index = write_state.index.lock().map_err(|_| {
            ConductorError::Internal("locking cache index mutex failed".to_string())
        })?;
        let result = write_index_file(
            &write_state.index_path,
            &index,
            write_state.index_schema_ref.as_deref(),
        );
        drop(write_lease);
        result
    })
    .await
    .map_err(|e| ConductorError::Workflow(format!("prune index join error: {e}")))??;

    if expired_keys.is_empty() {
        return Ok(CachePruneReport::default());
    }

    // ── Phase 3: collect active hash references via spawn_blocking ──
    let cache_root = index_path.parent().unwrap_or(Path::new("")).to_path_buf();
    let active_hash_union =
        tokio::task::spawn_blocking(move || collect_referenced_hashes_from_indexes(&cache_root))
            .await
            .map_err(|e| ConductorError::Workflow(format!("prune hash-scan join error: {e}")))?;

    // ── Phase 4: async CAS payload removal ──
    let mut removed_payloads = 0usize;
    for hash_text in expired_hashes {
        if active_hash_union.contains(&hash_text) {
            continue;
        }
        let Ok(hash) = Hash::from_str(hash_text.trim()) else {
            continue;
        };
        if cas.stat(hash).await.is_ok() && cas.delete(hash).await.is_ok() {
            removed_payloads = removed_payloads.saturating_add(1);
        }
    }
    Ok(CachePruneReport { removed_entries: expired_keys.len(), removed_payloads })
}

impl Cache {
    /// Opens a multi-domain cache at the given root directory.
    ///
    /// Creates the CAS `store/` directory and loads all domain index files.
    /// Starts a background prune loop that iterates ALL domains periodically.
    /// Reads are verified under the resolved default strategies; a caller with
    /// a config document should pass its strategies to [`Self::open_with_strategies`].
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when filesystem preparation or CAS opening
    /// fails.
    pub async fn open(root: &Path, domains: &[CacheDomainConfig]) -> Result<Self, ConductorError> {
        Self::open_with_strategies(root, domains, crate::defaults::default_verify_strategies())
            .await
    }

    /// Opens a loop-starting cache with explicit CAS verify strategies.
    ///
    /// The strategies are the resolved config policy, not raw config values:
    /// callers map their document through `to_verify_strategies()` first.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when filesystem preparation or CAS opening
    /// fails.
    pub async fn open_with_strategies(
        root: &Path,
        domains: &[CacheDomainConfig],
        verify_strategies: Vec<VerifyTriggerStrategy>,
    ) -> Result<Self, ConductorError> {
        Self::open_with_strategies_and_cache_ttl(
            root,
            domains,
            verify_strategies,
            mediapm_cas::defaults::CACHE_TTL,
        )
        .await
    }

    /// Opens a loop-starting cache with explicit CAS verify strategies and
    /// reconstructed-bytes cache TTL.
    ///
    /// The TTL is the resolved
    /// `runtime.lifecycle.cas_reconstructed_cache_ttl_seconds` policy. The
    /// background prune loop keeps the engine's default interval; a caller
    /// with a resolved prune interval uses
    /// [`Self::open_with_strategies_cache_ttl_and_prune_interval`].
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when filesystem preparation or CAS opening
    /// fails.
    pub async fn open_with_strategies_and_cache_ttl(
        root: &Path,
        domains: &[CacheDomainConfig],
        verify_strategies: Vec<VerifyTriggerStrategy>,
        cache_ttl: Duration,
    ) -> Result<Self, ConductorError> {
        Self::open_with_strategies_cache_ttl_and_prune_interval(
            root,
            domains,
            verify_strategies,
            cache_ttl,
            Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS),
        )
        .await
    }

    /// Opens a loop-starting cache with explicit CAS verify strategies,
    /// reconstructed-bytes cache TTL, and background prune interval.
    ///
    /// `prune_interval` is the resolved
    /// `user_cache_prune_interval_seconds` policy. It schedules the background
    /// prune loop only: it shortens no domain TTL and gates no manual prune.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when filesystem preparation or CAS opening
    /// fails.
    pub async fn open_with_strategies_cache_ttl_and_prune_interval(
        root: &Path,
        domains: &[CacheDomainConfig],
        verify_strategies: Vec<VerifyTriggerStrategy>,
        cache_ttl: Duration,
        prune_interval: Duration,
    ) -> Result<Self, ConductorError> {
        let (cas, domains_map) =
            open_domain_setup_with_cache_ttl(root, domains, verify_strategies, cache_ttl).await?;
        let prune_cancel = Arc::new(PruneCancel::default());
        let mut cache = Self {
            cas,
            domains: domains_map,
            bg_guard: None,
            root: root.to_path_buf(),
            clock: Clock::system(),
            shutdown_completed: Arc::new(AtomicBool::new(false)),
            lifecycle_token: Arc::new(()),
            prune_interval,
            prune_cancel: Arc::clone(&prune_cancel),
        };

        // The loop gets owned clones of the CAS, domains and clock instead of
        // a `Cache` clone: a captured clone would keep the last `Cache` alive
        // until runtime teardown, at which point its Drop index flush would
        // recreate a tempdir the owning scope already removed (orphan leak of
        // index-only directories under `$TMPDIR`).
        cache.bg_guard = Some(Arc::new(spawn_prune_loop(
            cache.cas.clone(),
            cache.domains.clone(),
            cache.clock.clone(),
            cache.prune_interval,
            &prune_cancel,
            #[cfg(test)]
            None,
        )));
        Ok(cache)
    }

    /// Opens a multi-domain cache at the given root **without** starting the
    /// background prune loop.
    ///
    /// Intended for short-lived CLI invocations (e.g. `mediapm global
    /// tool-cache status` / `prune`) where a lingering background thread would
    /// outlive the process and hold the CAS lock. Pruning is performed only
    /// on explicit demand via [`Cache::prune_expired_entries`].
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when filesystem preparation or CAS opening
    /// fails.
    pub async fn open_without_background(
        root: &Path,
        domains: &[CacheDomainConfig],
    ) -> Result<Self, ConductorError> {
        Self::open_without_background_with_strategies(
            root,
            domains,
            crate::defaults::default_verify_strategies(),
        )
        .await
    }

    /// Opens a short-lived cache with explicit CAS verify strategies.
    ///
    /// This keeps the no-background-loop contract of
    /// [`Self::open_without_background`] while letting a config document choose
    /// how reads are checked.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when filesystem preparation or CAS opening
    /// fails.
    pub async fn open_without_background_with_strategies(
        root: &Path,
        domains: &[CacheDomainConfig],
        verify_strategies: Vec<VerifyTriggerStrategy>,
    ) -> Result<Self, ConductorError> {
        Self::open_without_background_with_strategies_and_cache_ttl(
            root,
            domains,
            verify_strategies,
            mediapm_cas::defaults::CACHE_TTL,
        )
        .await
    }

    /// Opens a short-lived cache with explicit CAS verify strategies and
    /// reconstructed-bytes cache TTL.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when filesystem preparation or CAS opening
    /// fails.
    pub async fn open_without_background_with_strategies_and_cache_ttl(
        root: &Path,
        domains: &[CacheDomainConfig],
        verify_strategies: Vec<VerifyTriggerStrategy>,
        cache_ttl: Duration,
    ) -> Result<Self, ConductorError> {
        let (cas, domains_map) =
            open_domain_setup_with_cache_ttl(root, domains, verify_strategies, cache_ttl).await?;
        Ok(Self {
            cas,
            domains: domains_map,
            bg_guard: None,
            root: root.to_path_buf(),
            clock: Clock::system(),
            shutdown_completed: Arc::new(AtomicBool::new(false)),
            lifecycle_token: Arc::new(()),
            prune_interval: Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS),
            prune_cancel: Arc::new(PruneCancel::default()),
        })
    }

    /// Stops the background prune loop and waits for the index writes it
    /// dispatched on the blocking pool.
    ///
    /// Dropping the cache only requests cancellation
    /// ([`BackgroundMaintenanceGuard::cancel`]), and the runtime acts on that
    /// request at the task's next scheduling point rather than when it is
    /// made. A caller that must observe the stop therefore cannot rely on
    /// `Drop`: this method is the awaited stop, and when it returns the task is
    /// gone.
    ///
    /// The loop's task owns a [`FileSystemCas`] clone of this cache's store, so
    /// the store's advisory lock stays held until that task is dropped, which is
    /// why a caller that opens the same store path again in this process has to
    /// call this first. Concurrent callers are not supported, matching the
    /// guard's own contract.
    ///
    /// What a return proves is narrower than "the root is free":
    ///
    /// - It releases nothing. The lock goes when the last [`Cache`] or
    ///   [`FileSystemCas`] handle drops, and this takes `&self`; a caller that
    ///   reopens the same store drops every handle after this returns.
    /// - It does not make the root removable. On Windows a directory an open
    ///   handle holds cannot be removed at all, so a caller that deletes the
    ///   root drops its handles first on every platform rather than relying on
    ///   this call (`temp-and-paths.instructions.md`).
    /// - It does quiesce index writes. Once it returns, no index write this
    ///   cache dispatched is still running, apart from a foreground call the
    ///   caller makes itself afterwards.
    ///
    /// Awaiting the guard settles the task, not the file work it dispatched: a
    /// prune pass hands its index write to the blocking pool, and an abort
    /// cannot cancel a closure the pool has already accepted, so that write
    /// runs to completion either way. Two waits cover it, and each covers a
    /// shape the other cannot:
    ///
    /// 1. The domain's in-flight count reaches zero. A closure still queued on
    ///    the pool holds no mutex, so only a reservation taken before the
    ///    dispatch records it; `InFlightIndexWrites` holds that count.
    /// 2. The domain's index mutex can be taken. The synchronous writers
    ///    (`touch`, `touch_index_entry`, `remove_index_entry` and the [`Drop`]
    ///    flush) write inline on the thread that called them with the mutex held
    ///    across `write_index_file`, and reserve nothing, so a concurrent one of
    ///    those is visible to this probe alone.
    ///
    /// Foreground cache operations still work afterwards; only the periodic
    /// prune loop stops. Calling it more than once is safe: the guard takes its
    /// task handle once, so a later call's guard step returns as soon as the
    /// cancellation flag is set, while both waits below still run and complete
    /// immediately once nothing is in flight.
    ///
    /// # Panics
    ///
    /// Panics when called outside a Tokio runtime, because the mutex probe
    /// dispatches to the blocking pool and
    /// [`tokio::task::spawn_blocking`] panics with no runtime to dispatch to.
    pub async fn shutdown(&self) {
        // Wake a loop that is waiting for the next interval before the guard
        // aborts it, so the wait ends through its own cancellation branch.
        self.prune_cancel.cancel();
        if let Some(guard) = self.bg_guard.as_ref() {
            guard.shutdown().await;
        }
        for state in self.domains.values() {
            // First the writes the abort above could not cancel. A write the
            // pool has accepted but not started holds no mutex, so this count
            // is the only record of it.
            state.in_flight_writes.wait_until_drained().await;
            // Then the mutex, which is what covers an inline writer running on
            // another task's thread. The guard is dropped inside the closure,
            // and a poisoned mutex still proves no writer holds it.
            let index = Arc::clone(&state.index);
            let _ = tokio::task::spawn_blocking(move || drop(index.lock())).await;
        }
        self.shutdown_completed.store(true, Ordering::SeqCst);
    }

    /// Opens a loop-starting cache for the duration of `body` and shuts it down
    /// before returning.
    ///
    /// After `body` resolves, [`Self::shutdown`] is awaited so background
    /// maintenance and any dispatched index writes are quiesced before the
    /// cache drops.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when opening the cache fails.
    pub async fn with_open<R, F>(
        root: &Path,
        domains: &[CacheDomainConfig],
        body: F,
    ) -> Result<R, ConductorError>
    where
        F: for<'a> FnOnce(&'a Self) -> std::pin::Pin<Box<dyn std::future::Future<Output = R> + 'a>>,
    {
        let cache = Self::open(root, domains).await?;
        let result = body(&cache).await;
        cache.shutdown().await;
        Ok(result)
    }

    /// Returns a reference to the underlying CAS store.
    #[must_use]
    pub fn cas(&self) -> &FileSystemCas {
        &self.cas
    }

    /// Test-only: returns the interval the background prune loop sleeps.
    #[cfg(test)]
    fn prune_interval(&self) -> Duration {
        self.prune_interval
    }

    /// Looks up cached payload bytes for one logical key in a domain.
    ///
    /// This is the fresh-only view: an entry whose age has reached its domain
    /// TTL is a miss here, even before the prune pass removes it. The TTL
    /// boundary is the prune's own comparison, so a read and a prune agree on
    /// what is expired. The TTL is a maximum age, not a lifetime: a caller may
    /// touch an entry on access (the payload cache does; the metadata resolver
    /// does not), so only an entry left untouched past the TTL expires, and
    /// re-downloading it then is intended. A caller that may
    /// serve expired bytes as a last resort
    /// (the tool metadata resolver, when the network is down) uses
    /// [`Cache::lookup_bytes_with_age`] instead.
    ///
    /// Corrupt or unreferenced key rows are treated as cache misses and
    /// cleaned up lazily so execution can continue without hard failures.
    #[must_use]
    pub async fn lookup_bytes(&self, domain: &str, key: &str) -> Option<Vec<u8>> {
        let (bytes, age_seconds) = self.lookup_bytes_with_age(domain, key).await?;
        let ttl_seconds = self.domain_entry_ttl_seconds(domain)?;
        (age_seconds < ttl_seconds).then_some(bytes)
    }

    /// Looks up cached payload bytes together with the entry's age.
    ///
    /// The age is the number of seconds since the entry's last recorded write
    /// or access (`last_access_unix_seconds`), measured on the cache's clock:
    /// the same timestamp and comparison the prune pass uses to decide
    /// expiry, so `age >= domain_entry_ttl_seconds` means the entry is stale.
    ///
    /// Unlike [`Cache::lookup_bytes`], this lets a caller decide between a
    /// fresh entry (serve it) and a stale one (prefer the network, fall back
    /// to it only on failure).
    #[must_use]
    pub async fn lookup_bytes_with_age(&self, domain: &str, key: &str) -> Option<(Vec<u8>, u64)> {
        let domain_state = self.domains.get(domain)?;
        let (hash, age_seconds) = {
            let index = domain_state.index.lock().ok()?;
            let entry = index.entries.get(key)?.clone();
            let Ok(hash) = Hash::from_str(entry.hash.trim()) else {
                // Hash text corrupted — remove the bad entry.
                drop(index);
                self.remove_index_entry(domain, key);
                return None;
            };
            let age_seconds = self.clock.now().saturating_sub(entry.last_access_unix_seconds);
            (hash, age_seconds)
        };
        match self.cas.get(hash).await {
            Ok(bytes) => Some((bytes.to_vec(), age_seconds)),
            Err(CasError::NotFound(_)) => {
                // Payload disappeared — remove stale entry.
                self.remove_index_entry(domain, key);
                None
            }
            Err(e) => {
                // Transient CAS error — log and return miss
                // without deleting entry (may succeed next time).
                tracing::warn!("cache lookup failed for domain={domain} key={key}: {e}");
                None
            }
        }
    }

    /// Returns the configured entry TTL in seconds for one domain.
    ///
    /// `None` when the domain is not registered. Paired with
    /// [`Cache::lookup_bytes_with_age`] so a caller can classify an entry as
    /// fresh or stale with the same boundary the prune uses.
    #[must_use]
    pub fn domain_entry_ttl_seconds(&self, domain: &str) -> Option<u64> {
        self.domains.get(domain).map(|state| state.entry_ttl_seconds)
    }

    /// Stores payload bytes under one logical key in a domain.
    ///
    /// Write failures are intentionally tolerated so callers can continue
    /// even when cache persistence is temporarily unavailable.
    pub async fn store_bytes(&self, domain: &str, key: &str, payload: &[u8]) {
        if payload.is_empty() {
            return;
        }
        let Some(_domain_state) = self.domains.get(domain) else {
            return;
        };
        let Ok(hash) = self.cas.put(payload.to_vec().into()).await else {
            return;
        };
        self.touch_index_entry(domain, key, hash);
    }

    /// Returns current number of logical cache-key rows in a domain's index
    /// metadata.
    #[must_use]
    pub fn entry_count(&self, domain: &str) -> usize {
        self.domains
            .get(domain)
            .and_then(|ds| ds.index.lock().ok())
            .map_or(0, |index| index.entries.len())
    }

    /// Updates `last_access_unix_seconds` for a key in a domain without
    /// changing its hash. Persists the index with domain-level throttling.
    pub fn touch(&self, domain: &str, key: &str) {
        let Some(domain_state) = self.domains.get(domain) else {
            return;
        };
        let now = self.clock.now();

        // Check throttle before acquiring the index lock.
        let should_persist = {
            let last = domain_state.last_touch_persist.load(Ordering::Relaxed);
            if now.saturating_sub(last) >= TOUCH_PERSIST_INTERVAL_SECONDS {
                domain_state.last_touch_persist.store(now, Ordering::Relaxed);
                true
            } else {
                false
            }
        };

        // Update timestamp in memory (always).
        let Ok(mut index) = domain_state.index.lock() else {
            return;
        };
        let Some(entry) = index.entries.get_mut(key) else {
            return;
        };
        entry.last_access_unix_seconds = now;

        // Persist if throttle allows. The MutexGuard stays held across the
        // write so this persist cannot be overtaken by, or overtake, another
        // writer to the same domain — see
        // `concurrent_index_persists_publish_in_mutation_order`.
        if should_persist
            && let Err(e) = write_index_file(
                &domain_state.index_path,
                &index,
                domain_state.index_schema_ref.as_deref(),
            )
        {
            tracing::warn!("cache touch persist failed for domain {domain}: {e}");
        }
    }

    /// Removes expired index rows and their unreferenced CAS payloads for
    /// one domain.
    ///
    /// Runs every time it is called: an explicit prune has no cooldown, so
    /// back-to-back calls each scan. Only the background loop paces itself,
    /// and it keeps that interval in memory.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError`] when the domain is unknown or index locking
    /// or persistence fails.
    pub async fn prune_expired_entries(
        &self,
        domain: &str,
    ) -> Result<CachePruneReport, ConductorError> {
        let now = self.clock.now();
        self.prune_expired_inner(domain, now).await
    }

    /// Core prune logic for one domain.
    ///
    /// This is the foreground path into [`prune_expired_inner_core`]; the
    /// background maintenance loop calls that free function itself.
    ///
    /// Synchronous filesystem I/O (index write, hash-refererence scan) is
    /// offloaded to [`tokio::task::spawn_blocking`] to avoid blocking the
    /// async runtime.
    async fn prune_expired_inner(
        &self,
        domain: &str,
        now: u64,
    ) -> Result<CachePruneReport, ConductorError> {
        // Delegate to the free core so the background task can capture the
        // CAS + domain map directly instead of a full `Cache` clone (see
        // `prune_expired_inner_core` for the leak rationale).
        prune_expired_inner_core(&self.cas, &self.domains, domain, now).await
    }

    /// Removes one key row from a domain's cache index metadata.
    fn remove_index_entry(&self, domain: &str, key: &str) {
        let Some(domain_state) = self.domains.get(domain) else {
            return;
        };
        let Ok(mut index) = domain_state.index.lock() else {
            return;
        };
        if index.entries.remove(key).is_none() {
            return;
        }
        // Persist under the index mutex so this write cannot be overtaken by,
        // or overtake, another writer to the same domain — see
        // `concurrent_index_persists_publish_in_mutation_order`.
        if let Err(e) = write_index_file(
            &domain_state.index_path,
            &index,
            domain_state.index_schema_ref.as_deref(),
        ) {
            tracing::warn!("cache index remove persist failed for domain {domain}: {e}");
        }
    }

    /// Upserts one key row in a domain's cache index metadata and bumps
    /// access timestamp.
    fn touch_index_entry(&self, domain: &str, key: &str, hash: Hash) {
        let Some(domain_state) = self.domains.get(domain) else {
            return;
        };
        let Ok(mut index) = domain_state.index.lock() else {
            return;
        };
        let now = self.clock.now();
        let hash_text = hash.to_string();
        let mut should_persist = true;
        if let Some(existing) = index.entries.get_mut(key) {
            let hash_changed = existing.hash != hash_text;
            existing.hash = hash_text;
            let elapsed = now.saturating_sub(existing.last_access_unix_seconds);
            existing.last_access_unix_seconds = now;
            should_persist = hash_changed || elapsed >= TOUCH_PERSIST_INTERVAL_SECONDS;
        } else {
            index.entries.insert(
                key.to_string(),
                CacheIndexEntry { hash: hash_text, last_access_unix_seconds: now },
            );
        }
        // Persist under the index mutex so this write cannot be overtaken by,
        // or overtake, another writer to the same domain. Snapshotting the
        // index and writing it after releasing the mutex let a background
        // prune pass publish a state older than a concurrent `store_bytes`
        // that had already persisted a newer one, erasing a live row from the
        // file the prune's own reference scan reads — see
        // `concurrent_index_persists_publish_in_mutation_order`.
        if should_persist
            && let Err(e) = write_index_file(
                &domain_state.index_path,
                &index,
                domain_state.index_schema_ref.as_deref(),
            )
        {
            tracing::warn!("cache index persist failed for domain {domain}: {e}");
        }
    }
}

/// Returns a safe JSON filename for one cache index.
#[must_use]
fn normalize_index_file_name(value: &str) -> String {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return DEFAULT_INDEX_FILE_NAME.to_string();
    }
    let candidate = Path::new(trimmed)
        .file_name()
        .and_then(OsStr::to_str)
        .filter(|name| !name.trim().is_empty())
        .unwrap_or(DEFAULT_INDEX_FILE_NAME);
    if Path::new(candidate)
        .extension()
        .and_then(OsStr::to_str)
        .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
    {
        candidate.to_string()
    } else {
        format!("{candidate}.json")
    }
}

/// Persisted cache index file envelope (`*.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[schemars(
    title = "mediapm user cache index v2",
    description = "Generic structure of a mediapm user cache index (version 2). Exporters apply domain-specific names and descriptions."
)]
struct CacheIndex {
    /// JSON Schema reference (relative path). Accepted and emitted by conductor.
    #[serde(default, rename = "$schema", skip_serializing_if = "Option::is_none")]
    #[schemars(rename = "$schema")]
    schema: Option<String>,
    /// Envelope version marker ([`INDEX_VERSION`] when written).
    version: u32,
    /// Cache metadata rows keyed by logical identity key.
    #[serde(default)]
    entries: BTreeMap<String, CacheIndexEntry>,
}

impl Default for CacheIndex {
    fn default() -> Self {
        Self { schema: None, version: INDEX_VERSION, entries: BTreeMap::new() }
    }
}

impl CacheIndex {
    /// Whether this envelope uses a format this build can read.
    fn is_readable_version(&self) -> bool {
        self.version == INDEX_VERSION || self.version == LEGACY_INDEX_VERSION
    }

    /// Migrates a readable envelope to [`INDEX_VERSION`].
    ///
    /// [`LEGACY_INDEX_VERSION`] also persisted a prune timestamp. Serde
    /// ignores that unknown field, and the rows carry over unchanged, so an
    /// upgrade keeps its cache instead of treating the file as unreadable and
    /// re-downloading everything. The next write publishes
    /// [`INDEX_VERSION`].
    fn migrated(mut self) -> Self {
        if self.version == LEGACY_INDEX_VERSION {
            self.version = INDEX_VERSION;
        }
        self
    }
}

/// One logical cache metadata row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
struct CacheIndexEntry {
    /// CAS multihash text pointing at payload bytes in `store/`.
    hash: String,
    /// Last successful read/write access timestamp (Unix seconds).
    last_access_unix_seconds: u64,
}

/// Historical v1 cache index envelope (schema-only).
///
/// Version 1 persisted a prune timestamp; the live reader ignores that unknown
/// field and migrates rows to v2.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[schemars(
    title = "mediapm user cache index v1",
    description = "Generic structure of a mediapm user cache index (version 1, historical). Exporters apply domain-specific names and descriptions."
)]
struct CacheIndexV1Schema {
    /// Envelope version marker (1).
    version: u32,
    /// Cache metadata rows keyed by logical identity key.
    #[serde(default)]
    entries: BTreeMap<String, CacheIndexEntry>,
}

fn cache_index_v1_json_schema_value() -> serde_json::Value {
    let mut value = serde_json::to_value(schemars::schema_for!(CacheIndexV1Schema))
        .expect("cache index v1 schema serializes");
    if let Some(properties) = value
        .as_object_mut()
        .and_then(|object| object.get_mut("properties"))
        .and_then(|v| v.as_object_mut())
    {
        properties.insert(
            "version".to_owned(),
            serde_json::json!({
                "type": "integer",
                "const": 1,
                "format": "uint32",
                "minimum": 0,
                "description": "Envelope version marker (1)."
            }),
        );
    }
    value
}

fn cache_index_v2_json_schema_value() -> serde_json::Value {
    let mut value = serde_json::to_value(schemars::schema_for!(CacheIndex))
        .expect("cache index v2 schema serializes");
    if let Some(properties) = value
        .as_object_mut()
        .and_then(|object| object.get_mut("properties"))
        .and_then(|v| v.as_object_mut())
    {
        properties.insert(
            "version".to_owned(),
            serde_json::json!({
                "type": "integer",
                "const": 2,
                "format": "uint32",
                "minimum": 0,
                "description": "Envelope version marker."
            }),
        );
    }
    value
}

/// Returns generic JSON Schemas for every readable user cache index version.
///
/// The schemas describe the structural cache-index envelope only. Callers that
/// export a persisted index file must set a domain-specific title and
/// description naming the owning scope and exact data path.
#[must_use]
pub fn cache_index_json_schema_values() -> Vec<(u32, serde_json::Value)> {
    vec![(1, cache_index_v1_json_schema_value()), (2, cache_index_v2_json_schema_value())]
}

/// Returns JSON Schemas for every readable user cache index version with
/// caller-supplied domain metadata.
#[must_use]
pub fn cache_index_json_schema_values_with_metadata(
    title_prefix: &str,
    description: &str,
) -> Vec<(u32, serde_json::Value)> {
    cache_index_json_schema_values()
        .into_iter()
        .map(|(version, mut value)| {
            if let Some(object) = value.as_object_mut() {
                object.insert(
                    "title".to_owned(),
                    serde_json::Value::String(format!("{title_prefix} v{version}")),
                );
                object.insert(
                    "description".to_owned(),
                    serde_json::Value::String(description.to_owned()),
                );
            }
            (version, value)
        })
        .collect()
}

/// Loads one index file from disk asynchronously, falling back to an empty
/// index when absent or malformed.
#[must_use]
async fn load_index_file(index_path: &Path) -> CacheIndex {
    let Ok(raw) = tokio::fs::read_to_string(index_path).await else {
        return CacheIndex::default();
    };
    let Ok(parsed) = serde_json::from_str::<CacheIndex>(&raw) else {
        return CacheIndex::default();
    };
    if parsed.is_readable_version() { parsed.migrated() } else { CacheIndex::default() }
}

/// Synchronous version of [`load_index_file`] for use inside
/// [`spawn_blocking`](tokio::task::spawn_blocking) closures.
#[must_use]
fn load_index_file_sync(index_path: &Path) -> CacheIndex {
    let Ok(raw) = fs::read_to_string(index_path) else {
        return CacheIndex::default();
    };
    let Ok(parsed) = serde_json::from_str::<CacheIndex>(&raw) else {
        return CacheIndex::default();
    };
    if parsed.is_readable_version() { parsed.migrated() } else { CacheIndex::default() }
}

/// Collects active hash references from all index files under one cache
/// root.
///
/// Malformed or version-incompatible index files are ignored so pruning stays
/// best-effort and never blocks provisioning.
#[must_use]
fn collect_referenced_hashes_from_indexes(cache_root: &Path) -> BTreeSet<String> {
    let mut referenced = BTreeSet::new();
    let Ok(entries) = fs::read_dir(cache_root) else {
        return referenced;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let is_index = path
            .extension()
            .and_then(OsStr::to_str)
            .is_some_and(|ext| ext.eq_ignore_ascii_case("json"));
        if !is_index {
            continue;
        }
        let index = load_index_file_sync(&path);
        for row in index.entries.values() {
            referenced.insert(row.hash.clone());
        }
    }
    referenced
}

/// Writes one index envelope through the shared atomic publish when bytes change.
///
/// The replacement is a single rename, so a reader observes either the previous
/// index or the new one and never a missing file. That matters beyond this
/// writer: `collect_referenced_hashes_from_indexes` reads only the `*.json`
/// files under the cache root and maps a missing one to an empty index, so a
/// window in which the file does not exist makes a prune scan treat a live
/// reference as absent and delete a payload that is still indexed. Identical
/// bytes keep the existing inode and modification time.
fn write_index_file(
    index_path: &Path,
    index: &CacheIndex,
    index_schema_ref: Option<&str>,
) -> Result<(), ConductorError> {
    let parent = index_path.parent().ok_or_else(|| {
        ConductorError::Workflow(format!(
            "resolving cache index parent directory for '{}' failed",
            index_path.display()
        ))
    })?;
    fs::create_dir_all(parent).map_err(|source| ConductorError::Io {
        operation: "creating cache index parent directory".to_string(),
        path: parent.to_path_buf(),
        source,
    })?;

    let mut index_to_write = index.clone();
    if let Some(schema_ref) = index_schema_ref {
        index_to_write.schema = Some(schema_ref.to_owned());
    }
    let rendered = serde_json::to_string_pretty(&index_to_write)
        .map_err(|error| ConductorError::Serialization(format!("encoding cache index: {error}")))?;
    mediapm_utils::fs::write_bytes_if_changed(index_path, format!("{rendered}\n").as_bytes())
        .map_err(|source| ConductorError::Io {
            operation: "replacing cache index".to_string(),
            path: index_path.to_path_buf(),
            source,
        })?;
    Ok(())
}

/// Returns current Unix timestamp in seconds.
#[must_use]
fn now_unix_seconds() -> u64 {
    mediapm_utils::Timestamp::now().as_unix_secs()
}

/// Where the cache reads the current second.
///
/// Every expiry decision compares against this, so a test can say which second
/// it means instead of sleeping towards one. Cheap to clone, and the clone the
/// background task holds reads the same source as the handle's.
#[derive(Clone)]
struct Clock(Arc<dyn Fn() -> u64 + Send + Sync>);

impl Clock {
    /// The wall clock, truncated to whole seconds.
    fn system() -> Self {
        Self(Arc::new(now_unix_seconds))
    }

    /// The current second.
    fn now(&self) -> u64 {
        (self.0)()
    }
}

/// A clock a test advances by hand.
#[cfg(test)]
struct TestClock(Arc<AtomicU64>);

#[cfg(test)]
impl TestClock {
    /// Start at `second`.
    fn new(second: u64) -> Self {
        Self(Arc::new(AtomicU64::new(second)))
    }

    /// The handle to hand the cache.
    fn handle(&self) -> Clock {
        let value = Arc::clone(&self.0);
        Clock(Arc::new(move || value.load(Ordering::Relaxed)))
    }

    /// Move the clock to `second`.
    fn set(&self, second: u64) {
        self.0.store(second, Ordering::Relaxed);
    }
}

impl Cache {
    /// Returns a clone of the background guard Arc, when the background prune
    /// loop is running.
    #[must_use]
    pub(crate) fn get_bg_guard(&self) -> Option<Arc<BackgroundMaintenanceGuard>> {
        self.bg_guard.clone()
    }
}

/// Flushes all domain indexes on drop so throttle-deferred writes are not lost.
impl Drop for Cache {
    fn drop(&mut self) {
        const LOOP_SHUTDOWN_MESSAGE: &str = "loop-starting cache dropped without completed shutdown; call Cache::shutdown().await before drop";

        let is_last_handle = Arc::strong_count(&self.lifecycle_token) == 1;
        let is_loop_starting = self.bg_guard.is_some();
        let shutdown_completed = self.shutdown_completed.load(Ordering::SeqCst);
        let is_misuse = is_last_handle && is_loop_starting && !shutdown_completed;

        if is_misuse {
            // Best-effort cooperative cancellation before reporting/panicking so
            // cleanup is not worse than today's drop behavior.
            if let Some(guard) = self.bg_guard.as_ref() {
                guard.cancel();
            }
            if std::thread::panicking() {
                tracing::error!("{LOOP_SHUTDOWN_MESSAGE}");
                eprintln!("{LOOP_SHUTDOWN_MESSAGE}");
                return;
            }
            panic!("{LOOP_SHUTDOWN_MESSAGE}");
        }

        // Stop the maintenance task before touching the tree, but only when this
        // is the last cache handle holding the guard: `Cache` is `Clone` and the
        // guard is an `Arc`, so an unconditional cancel here would stop the loop
        // out from under every surviving clone. Cancelling is synchronous and
        // idempotent with the guard's own `Drop`; work the task already handed
        // to `spawn_blocking` still runs to completion, by the guard's contract.
        if let Some(guard) = self.bg_guard.as_ref()
            && Arc::strong_count(guard) == 1
        {
            guard.cancel();
        }
        // Skip the flush when the root no longer exists: a flush would
        // recreate it via `write_index_file`'s `create_dir_all` as an
        // index-only orphan directory (no `store/`). The index is
        // meaningless outside a live root, so a vanished root means the
        // owning scope already cleaned up — recreate nothing.
        match self.root.try_exists() {
            Ok(true) => {}
            _ => return,
        }
        for (domain, state) in &self.domains {
            // The guard stays held across the write so the teardown flush
            // cannot publish a state older than a persist that is still in
            // flight for the same domain — see
            // `concurrent_index_persists_publish_in_mutation_order`.
            let Ok(guard) = state.index.lock() else {
                tracing::warn!("cache domain {domain} mutex poisoned on drop, skipping");
                continue;
            };
            if let Err(e) =
                write_index_file(&state.index_path, &guard, state.index_schema_ref.as_deref())
            {
                tracing::warn!("cache domain {domain} flush on drop failed: {e}");
            }
        }
    }
}

#[cfg(test)]
impl Cache {
    /// Test-only: returns the last-access timestamp for a cache entry in a
    /// domain.
    #[must_use]
    pub(crate) fn get_entry_last_access(&self, domain: &str, key: &str) -> Option<u64> {
        let domain_state = self.domains.get(domain)?;
        domain_state.index.lock().ok()?.entries.get(key).map(|e| e.last_access_unix_seconds)
    }

    /// Test-only: returns the hash text for a cache entry in a domain.
    #[must_use]
    pub(crate) fn get_entry_hash(&self, domain: &str, key: &str) -> Option<String> {
        let domain_state = self.domains.get(domain)?;
        domain_state.index.lock().ok()?.entries.get(key).map(|e| e.hash.clone())
    }

    /// Test-only: cancels the prune loop through its own signal without
    /// aborting its task, so a test can observe the loop leaving its wait.
    fn cancel_prune_loop_cooperatively(&self) {
        self.prune_cancel.cancel();
    }

    /// Test-only: returns the number of index writes this domain has dispatched
    /// to the blocking pool and not yet seen finish.
    #[must_use]
    fn in_flight_pending(&self, domain: &str) -> Option<usize> {
        self.domains.get(domain).map(|state| state.in_flight_writes.pending.load(Ordering::Acquire))
    }

    /// Test-only: returns the domain's index mutex handle so a test can block a
    /// dispatched index writer inside the closure after it takes the lease.
    #[must_use]
    fn domain_index_mutex(&self, domain: &str) -> Option<Arc<Mutex<CacheIndex>>> {
        self.domains.get(domain).map(|state| Arc::clone(&state.index))
    }

    /// Test-only: opens a cache at `root` over `clock`, for tests that need to
    /// say which second they mean instead of sleeping towards one.
    ///
    /// Starts no background loop: a test that owns the clock must not race a
    /// loop that would prune on a second the test never set.
    async fn with_test_clock(
        root: &Path,
        domains: &[CacheDomainConfig],
        clock: &TestClock,
    ) -> Self {
        let (cas, domains_map) =
            open_domain_setup(root, domains, Vec::new()).await.expect("open cache");
        Self {
            cas,
            domains: domains_map,
            bg_guard: None,
            root: root.to_path_buf(),
            clock: clock.handle(),
            shutdown_completed: Arc::new(AtomicBool::new(false)),
            lifecycle_token: Arc::new(()),
            prune_interval: Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS),
            prune_cancel: Arc::new(PruneCancel::default()),
        }
    }

    /// Test-only: opens a cache at `root` over `clock` and starts the real
    /// background prune loop on that same clock, so the loop's
    /// `prune_interval` sleep runs on tokio's timer.
    ///
    /// That is what lets a paused-time test step to the next maintenance tick:
    /// the loop reads the test clock for expiry and tokio's (frozen) clock for
    /// its interval. `prune_passes` counts completed passes, so a test can wait
    /// for a pass instead of assuming one ran.
    async fn with_test_clock_and_loop(
        root: &Path,
        domains: &[CacheDomainConfig],
        clock: &TestClock,
        prune_passes: Arc<AtomicU64>,
        prune_interval: Duration,
    ) -> Self {
        let (cas, domains_map) =
            open_domain_setup(root, domains, Vec::new()).await.expect("open cache");
        let prune_cancel = Arc::new(PruneCancel::default());
        let mut cache = Self {
            cas,
            domains: domains_map,
            bg_guard: None,
            root: root.to_path_buf(),
            clock: clock.handle(),
            shutdown_completed: Arc::new(AtomicBool::new(false)),
            lifecycle_token: Arc::new(()),
            prune_interval,
            prune_cancel: Arc::clone(&prune_cancel),
        };
        cache.bg_guard = Some(Arc::new(spawn_prune_loop(
            cache.cas.clone(),
            cache.domains.clone(),
            cache.clock.clone(),
            cache.prune_interval,
            &prune_cancel,
            Some(prune_passes),
        )));
        cache
    }

    /// Test-only: opens cache with a configurable background maintenance
    /// interval for a single domain named `"test"`, using the given verify
    /// strategies for the underlying CAS.
    pub(crate) async fn open_with_verify_strategies(
        root: &Path,
        index_file_name: &str,
        entry_ttl_seconds: u64,
        verify_strategies: Vec<VerifyTriggerStrategy>,
        maintenance_interval_seconds: u64,
    ) -> Result<Self, ConductorError> {
        let config = CacheDomainConfig {
            domain: "test".to_string(),
            index_file_name: index_file_name.to_string(),
            entry_ttl_seconds,
            index_schema_ref: None,
        };
        let (cas, domains_map) = open_domain_setup(root, &[config], verify_strategies).await?;
        let prune_cancel = Arc::new(PruneCancel::default());
        let mut cache = Self {
            cas,
            domains: domains_map,
            bg_guard: None,
            root: root.to_path_buf(),
            clock: Clock::system(),
            shutdown_completed: Arc::new(AtomicBool::new(false)),
            lifecycle_token: Arc::new(()),
            prune_interval: Duration::from_secs(maintenance_interval_seconds),
            prune_cancel: Arc::clone(&prune_cancel),
        };
        cache.bg_guard = Some(Arc::new(spawn_prune_loop(
            cache.cas.clone(),
            cache.domains.clone(),
            cache.clock.clone(),
            cache.prune_interval,
            &prune_cancel,
            #[cfg(test)]
            None,
        )));
        Ok(cache)
    }

    /// Test-only: opens cache with a configurable background maintenance
    /// interval for a single domain named `"test"`.
    pub(crate) async fn open_with_ttl_and_maintenance_interval(
        root: &Path,
        index_file_name: &str,
        entry_ttl_seconds: u64,
        maintenance_interval_seconds: u64,
    ) -> Result<Self, ConductorError> {
        let config = CacheDomainConfig {
            domain: "test".to_string(),
            index_file_name: index_file_name.to_string(),
            entry_ttl_seconds,
            index_schema_ref: None,
        };
        let (cas, domains_map) = open_domain_setup(root, &[config], Vec::new()).await?;
        let prune_cancel = Arc::new(PruneCancel::default());
        let mut cache = Self {
            cas,
            domains: domains_map,
            bg_guard: None,
            root: root.to_path_buf(),
            clock: Clock::system(),
            shutdown_completed: Arc::new(AtomicBool::new(false)),
            lifecycle_token: Arc::new(()),
            prune_interval: Duration::from_secs(maintenance_interval_seconds),
            prune_cancel: Arc::clone(&prune_cancel),
        };
        cache.bg_guard = Some(Arc::new(spawn_prune_loop(
            cache.cas.clone(),
            cache.domains.clone(),
            cache.clock.clone(),
            cache.prune_interval,
            &prune_cancel,
            None,
        )));
        Ok(cache)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CACHE_PRUNE_INTERVAL_SECONDS, Cache, CacheDomainConfig, ENTRY_TTL_SECONDS,
        TOUCH_PERSIST_INTERVAL_SECONDS, TestClock, maintenance_cursor_path, workspace_cache_root,
    };
    use mediapm_cas::{CasApi, FileSystemCas, Hash, VerifyTriggerStrategy};
    use std::collections::BTreeSet;
    use std::str::FromStr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    // Compile-time assertions: TTL constants must be at least one day/hour/minute.
    const _: () = assert!(ENTRY_TTL_SECONDS >= 24 * 60 * 60);
    const _: () = assert!(TOUCH_PERSIST_INTERVAL_SECONDS >= 60);

    // Teardown contract for every test in this module: a cache opened by an
    // opener that starts the maintenance loop is stopped with
    // `cache.shutdown().await` before its `ManagedTempDir` can drop. Dropping
    // the cache only requests the stop, and a pass in flight writes the index
    // on the blocking pool, so a root removed first is recreated as an
    // index-only orphan that the janitor gate reports. A mid-test `drop(cache)`
    // that reopens the same store needs the same await, because the loop's
    // task holds a CAS clone of that store.

    /// The cursor lives under the workspace cache root, not the runtime root.
    #[test]
    fn the_maintenance_cursor_is_under_the_cache_root() {
        let runtime = std::path::Path::new(".mediapm");
        let cache_root = workspace_cache_root(runtime);
        assert_eq!(cache_root, runtime.join("cache"));
        assert_eq!(
            maintenance_cursor_path(&cache_root),
            runtime.join("cache").join("conductor").join("maintenance.json"),
        );
    }

    /// The opener records the caller's resolved interval, not the engine
    /// default, and the default opener still records the engine default.
    #[tokio::test]
    async fn open_records_the_configured_prune_interval() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let domains = [CacheDomainConfig {
            domain: "test".to_string(),
            index_file_name: "tools.json".to_string(),
            entry_ttl_seconds: ENTRY_TTL_SECONDS,
            index_schema_ref: None,
        }];
        let cache = Cache::open_with_strategies_cache_ttl_and_prune_interval(
            root.path(),
            &domains,
            Vec::new(),
            mediapm_cas::defaults::CACHE_TTL,
            Duration::from_secs(7),
        )
        .await
        .expect("open cache");
        assert_eq!(cache.prune_interval(), Duration::from_secs(7));
        cache.shutdown().await;
        drop(cache);

        let default_cache = Cache::open_with_strategies_and_cache_ttl(
            root.path(),
            &domains,
            Vec::new(),
            mediapm_cas::defaults::CACHE_TTL,
        )
        .await
        .expect("open default cache");
        assert_eq!(
            default_cache.prune_interval(),
            Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS)
        );
        default_cache.shutdown().await;
    }

    /// Protects shared-cache behavior: key-based round trips return
    /// the original payload bytes.
    #[tokio::test]
    async fn cache_round_trips_bytes_by_logical_key() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let payload = b"shared-cache".to_vec();
        let key = "test-tool-v1.0.0";
        cache.store_bytes("test", key, &payload).await;
        let retrieved = cache.lookup_bytes("test", key).await;
        assert_eq!(retrieved, Some(payload.clone()), "round-trip must return original bytes");
        cache.prune_expired_entries("test").await.expect("prune should succeed");
        // Immediate prune should not remove fresh entry
        let retrieved_after = cache.lookup_bytes("test", key).await;
        assert_eq!(retrieved_after, Some(payload), "fresh entry must survive prune");
        cache.shutdown().await;
    }

    /// A dispatched index write the pool has not started yet must hold
    /// [`Cache::shutdown`] open.
    ///
    /// Awaiting the guard settles the task, not the closure it handed to the
    /// blocking pool, and a queued closure holds no mutex: a probe of the domain
    /// mutex takes it freely and returns while the write is still pending. This
    /// test stages exactly that shape, so the bounded wait below fails with a
    /// message naming the missing wait rather than timing out on a green run:
    /// without the in-flight count `shutdown` returns before the oneshot is
    /// released.
    #[tokio::test]
    async fn shutdown_waits_for_a_dispatched_index_write() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        // No background loop: the subject is the wait for one dispatch, and a
        // loop would add passes of its own to the counts this test reads.
        let cache = Cache::open_without_background(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let state = cache.domains.get("test").expect("test domain must exist");
        let in_flight = Arc::clone(&state.in_flight_writes);
        let index = Arc::clone(&state.index);
        let (release, parked) = tokio::sync::oneshot::channel::<()>();
        // Stand in for a prune pass's Phase 2 dispatch: the slot is reserved
        // before the closure reaches the pool, and the closure touches the
        // index mutex only after the oneshot, as a queued write has not touched
        // it at all.
        let lease = in_flight.reserve();
        let writer = tokio::task::spawn_blocking(move || {
            let _lease = lease;
            let _ = parked.blocking_recv();
            drop(index.lock());
        });

        let mut shutdown = Box::pin(cache.shutdown());
        let early = tokio::time::timeout(Duration::from_millis(200), &mut shutdown).await;
        assert!(
            early.is_err(),
            "shutdown returned while a dispatched index write was still queued: it waited on \
             the domain mutex, which a queued write does not hold, so the in-flight count is \
             not being awaited"
        );
        release.send(()).expect("the parked writer must still be waiting on the oneshot");
        tokio::time::timeout(Duration::from_secs(10), &mut shutdown)
            .await
            .expect("shutdown must return once the in-flight write finishes");
        writer.await.expect("the writer task must not panic");
    }

    /// Regression: teardown must not recreate an already-removed cache dir.
    ///
    /// The background prune task must not keep a full `Cache` clone alive
    /// past its owning scope: a lingering clone would run [`Drop`] index
    /// flush at runtime teardown, after the owning `TempDir` already removed
    /// the directory, and `write_index_file`'s `create_dir_all` would
    /// recreate it as an orphan containing only index files (no `store/`).
    ///
    /// This pins the drop ordering, not a late write: the loop is stopped
    /// first, so no background write can still be pending here. The cache drop
    /// flushes while the dir exists, the dir is removed, and the guard is
    /// dropped last, which is the step that must not recreate the directory. A
    /// late write is unreachable once [`Cache::shutdown`] has waited for the
    /// in-flight count (`shutdown_waits_for_a_dispatched_index_write` below),
    /// so staging one here would need a cache that skips that wait on purpose.
    #[tokio::test]
    async fn cache_teardown_does_not_recreate_removed_tempdir() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let root_path = root.path().to_path_buf();
        let mut cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        // Dirty the index so any late flush would actually write (and thus
        // recreate the parent directory).
        cache.store_bytes("test", "teardown-key", b"payload").await;
        cache.shutdown().await;

        // Detach the background guard to control teardown ordering: cache
        // drop flushes while the dir exists, the tempdir is then removed,
        // and the guard drop aborts the prune task whose captured clones
        // drop last — the step that must not recreate the directory.
        let guard = cache.bg_guard.take();
        drop(cache);
        drop(root);
        drop(guard);
        tokio::task::yield_now().await;

        assert!(
            !root_path.exists(),
            "cache teardown recreated a removed tempdir (index-only orphan leak)"
        );
    }

    /// Regression: dropping a cache whose root was removed must not recreate
    /// the directory.
    ///
    /// The [`Drop`](Drop) implementation flushes every domain index via
    /// `write_index_file`, whose `create_dir_all` would recreate a removed
    /// root as an index-only orphan. The root-exists guard skips the flush
    /// when the root is gone, so a live cache handle whose owning `TempDir`
    /// was already dropped cannot leak an orphan directory.
    #[tokio::test]
    async fn cache_drop_skips_flush_when_root_removed() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let root_path = root.path().to_path_buf();
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        // Dirty the index so a flush (if it ran) would actually write and
        // recreate the parent directory.
        cache.store_bytes("test", "removed-root-key", b"payload").await;

        // Stop the loop and drain the WAL first: both are file work the cache
        // still has in flight, and the root goes away while the handle lives.
        cache.shutdown().await;
        cache.cas.flush().await.expect("flush wal to committed blobs");

        // Remove the root while the cache handle is still alive — the exact
        // teardown ordering of test helpers that drop their TempDir before
        // their Cache (locals drop in reverse declaration order).
        std::fs::remove_dir_all(&root_path).expect("remove root");
        drop(cache);
        drop(root);

        assert!(
            !root_path.exists(),
            "cache drop recreated a removed root (index-only orphan leak)"
        );
    }

    /// Verifies that querying a non-existent key returns None.
    #[tokio::test]
    async fn lookup_bytes_nonexistent_key_returns_none() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let retrieved = cache.lookup_bytes("test", "no-such-key").await;
        assert!(retrieved.is_none(), "nonexistent key must return None");
        cache.shutdown().await;
    }

    /// The age-aware lookup reports the seconds since the entry's last write,
    /// which is the number a caller compares against the domain TTL.
    #[tokio::test]
    async fn lookup_bytes_with_age_reports_seconds_since_write() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000);
        let cache = Cache::with_test_clock(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 100,
                index_schema_ref: None,
            }],
            &clock,
        )
        .await;
        cache.store_bytes("test", "key", b"data").await;
        clock.set(1_025);
        assert_eq!(
            cache.lookup_bytes_with_age("test", "key").await,
            Some((b"data".to_vec(), 25)),
            "the age is the seconds elapsed since the entry was written"
        );
        assert_eq!(cache.domain_entry_ttl_seconds("test"), Some(100));
        assert_eq!(cache.domain_entry_ttl_seconds("no-such-domain"), None);
        cache.shutdown().await;
    }

    /// The plain lookup is fresh-only at the TTL boundary, while the
    /// age-aware lookup still returns the expired entry for a caller that may
    /// serve it as a last resort.
    #[tokio::test]
    async fn lookup_bytes_with_age_returns_expired_entry() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000);
        let cache = Cache::with_test_clock(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 10,
                index_schema_ref: None,
            }],
            &clock,
        )
        .await;
        cache.store_bytes("test", "key", b"data").await;
        // At the TTL boundary the prune's own comparison (`last_access <=
        // cutoff`) calls the entry expired.
        clock.set(1_010);
        assert_eq!(
            cache.lookup_bytes("test", "key").await,
            None,
            "the plain lookup treats an entry at its TTL as a miss"
        );
        assert_eq!(
            cache.lookup_bytes_with_age("test", "key").await,
            Some((b"data".to_vec(), 10)),
            "the age-aware lookup still returns the expired entry for a fallback caller"
        );
        cache.shutdown().await;
    }

    /// Verifies that storing a second value under the same key overwrites the
    /// first and that the new payload is returned on lookup.
    #[tokio::test]
    async fn store_bytes_overwrite_updates_payload() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let key = "overwrite-key";
        cache.store_bytes("test", key, b"first-value").await;
        cache.store_bytes("test", key, b"second-value").await;
        let retrieved = cache.lookup_bytes("test", key).await;
        assert_eq!(retrieved, Some(b"second-value".to_vec()), "second store must overwrite first");
        cache.shutdown().await;
    }

    /// Verifies that prune removes entries whose TTL has expired (TTL = 0).
    #[tokio::test]
    async fn prune_expired_removes_expired_entries() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        // Use zero TTL so entries expire immediately.
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 0,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let key = "expiring-key";
        cache.store_bytes("test", key, b"ephemeral").await;
        // Entry was stored with last_access = now; with TTL = 0, cutoff = now,
        // so the entry is eligible for pruning on the first prune call.
        let report = cache.prune_expired_entries("test").await.expect("prune should succeed");
        assert!(report.removed_entries >= 1, "expired entry must be pruned");
        let retrieved = cache.lookup_bytes("test", key).await;
        assert!(retrieved.is_none(), "pruned entry must not be retrievable");
        cache.shutdown().await;
    }

    /// Verifies that `prune_expired_entries` on a fresh empty cache does not
    /// crash or error.
    #[tokio::test]
    async fn prune_on_empty_cache_does_not_crash() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let report =
            cache.prune_expired_entries("test").await.expect("prune on empty cache must succeed");
        assert_eq!(report.removed_entries, 0, "no entries in empty cache");
        assert_eq!(report.removed_payloads, 0, "no payloads in empty cache");
        cache.shutdown().await;
    }

    /// Verifies that storing empty bytes is a no-op (`entry_count` unchanged).
    #[tokio::test]
    async fn store_empty_bytes_does_not_create_entry() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        cache.store_bytes("test", "empty-key", b"").await;
        assert_eq!(cache.entry_count("test"), 0, "empty payload must not create an entry");
        assert!(
            cache.lookup_bytes("test", "empty-key").await.is_none(),
            "empty key must not be findable"
        );
        cache.shutdown().await;
    }

    /// A touch moves the entry's last access forward, and the boundary is exact.
    ///
    /// At second resolution the cutoff is `now - ttl` and the comparison is
    /// `<=`, so an entry touched at `T` is still live when the prune reads `T`
    /// and expires when it reads `T + ttl`. Writing both readings down is the
    /// point: with a real clock this test could only assert the first, because
    /// whether it saw `T` or `T + ttl` depended on where the wall clock stood.
    ///
    /// The prunes go through [`Cache::prune_expired_entries`], the same entry
    /// point the loop's core uses, so both readings consult the entry.
    #[tokio::test]
    async fn touch_bumps_last_access_and_prevents_prune() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000);
        let cache = Cache::with_test_clock(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 1,
                index_schema_ref: None,
            }],
            &clock,
        )
        .await;

        clock.set(1_000);
        cache.store_bytes("test", "key", b"data").await;
        clock.set(1_001);
        cache.touch("test", "key");

        let report = cache.prune_expired_entries("test").await.expect("prune");
        assert_eq!(report.removed_entries, 0, "the touch refreshed this entry");
        assert_eq!(cache.lookup_bytes("test", "key").await, Some(b"data".to_vec()));

        clock.set(1_002);
        let report = cache.prune_expired_entries("test").await.expect("prune");
        assert_eq!(report.removed_entries, 1, "one ttl past the touch it expires");
    }

    /// Verifies that `lookup_bytes()` does not update `last_access`.
    ///
    /// The stamp is whole seconds and the lookup is fast, so the clock is
    /// stepped between the store and the lookup: a bump would then land on the
    /// next second and be visible, rather than hiding behind an unchanged stamp.
    #[tokio::test]
    async fn lookup_bytes_does_not_bump_last_access() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_005);
        let cache = Cache::with_test_clock(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
            &clock,
        )
        .await;

        cache.store_bytes("test", "key", b"data").await;
        let before = cache.get_entry_last_access("test", "key").expect("entry exists");

        clock.set(1_006);
        let _ = cache.lookup_bytes("test", "key").await;
        let after = cache.get_entry_last_access("test", "key").expect("entry still exists");
        assert_eq!(before, after, "lookup_bytes must not bump last_access");
    }

    /// A touch stamps the second the clock reads, so a test can step past the
    /// old stamp instead of sleeping until the wall clock agrees.
    ///
    /// Verifies that `touch()` bumps `last_access`.
    #[tokio::test]
    async fn touch_bumps_last_access() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000);
        let cache = Cache::with_test_clock(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
            &clock,
        )
        .await;

        cache.store_bytes("test", "key", b"data").await;
        let before = cache.get_entry_last_access("test", "key").expect("entry exists");

        clock.set(1_001);

        cache.touch("test", "key");
        let after = cache.get_entry_last_access("test", "key").expect("entry still exists");
        assert!(after > before, "touch must bump last_access");
    }

    /// Verifies that pruning one domain does not delete payloads referenced
    /// by another domain sharing the same CAS store.
    #[tokio::test]
    async fn prune_cross_index_payload_gc_keeps_shared_references() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        // A hand-driven clock and no background loop. The payload assertion
        // compares the entry's age, and a real clock can tick to the next
        // second between the store and the lookup; the loop would also prune
        // both zero-TTL domains on its own schedule.
        let clock = TestClock::new(1_000_000);
        let cache = Cache::with_test_clock(
            root.path(),
            &[
                CacheDomainConfig {
                    domain: "content".to_string(),
                    index_file_name: "tools.json".to_string(),
                    entry_ttl_seconds: 0,
                    index_schema_ref: None,
                },
                CacheDomainConfig {
                    domain: "metadata".to_string(),
                    index_file_name: "tool_metadata.json".to_string(),
                    entry_ttl_seconds: 0,
                    index_schema_ref: None,
                },
            ],
            &clock,
        )
        .await;

        let payload = b"shared-payload".to_vec();
        cache.store_bytes("content", "key-a", &payload).await;
        cache.store_bytes("metadata", "key-b", &payload).await;

        // Prune content domain — key-a removed, but payload must survive
        // because metadata domain still references the same hash.
        let report = cache.prune_expired_entries("content").await.expect("prune content");
        assert!(report.removed_entries >= 1, "key-a must be pruned");

        // Payload still accessible via metadata domain; the zero TTL makes
        // the fresh-only lookup miss it, so the raw view is what proves the
        // bytes survived.
        let retrieved = cache.lookup_bytes_with_age("metadata", "key-b").await;
        assert_eq!(retrieved, Some((payload, 0)), "payload must survive cross-domain GC");
        cache.shutdown().await;
    }

    /// Pins the cross-domain payload-retention contract in the *drained*
    /// state, which [`prune_cross_index_payload_gc_keeps_shared_references`]
    /// only reaches by luck.
    ///
    /// `Cache::store_bytes` appends to the CAS WAL, so right after a store the
    /// payload can still be reconstructed from the WAL even if a prune has
    /// reclaimed the committed object. The racy test therefore passes for two
    /// different reasons — the payload survived, or a later WAL replay
    /// resurrected it — and cannot distinguish them. Draining the store up
    /// front makes the committed blob the only copy, so `removed_payloads`
    /// and the metadata lookup are statements about the prune decision alone.
    ///
    /// This is a contract-strengthening test, not the deterministic guard for
    /// the intermittent failure: it passes with the CAS full-object
    /// immutability guard reverted (observed), because the reclaim decision
    /// there depends on a background-interleaving this test does not force.
    /// The deterministic guard for that mechanism lives at the CAS boundary,
    /// in
    /// `storage::blob_store::fs::tests::rewriting_an_existing_full_object_preserves_hardlink_identity`.
    #[tokio::test]
    async fn prune_keeps_shared_payload_after_the_wal_is_drained() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[
                CacheDomainConfig {
                    domain: "content".to_string(),
                    index_file_name: "tools.json".to_string(),
                    entry_ttl_seconds: 0,
                    index_schema_ref: None,
                },
                CacheDomainConfig {
                    domain: "metadata".to_string(),
                    index_file_name: "tool_metadata.json".to_string(),
                    entry_ttl_seconds: 3600,
                    index_schema_ref: None,
                },
            ],
        )
        .await
        .expect("open cache");

        let payload = b"shared-payload-drained".to_vec();
        cache.store_bytes("content", "key-a", &payload).await;
        cache.store_bytes("metadata", "key-b", &payload).await;

        // Force the background WAL consumer to commit both puts. After this
        // the payload is a real CAS object, so a prune that deletes it is
        // observable deterministically instead of racing a WAL replay.
        cache.cas.flush().await.expect("flush wal to committed blobs");

        let report = cache.prune_expired_entries("content").await.expect("prune content");
        assert!(report.removed_entries >= 1, "key-a must be pruned");
        assert_eq!(report.removed_payloads, 0, "shared payload must not be reclaimed");

        let retrieved = cache.lookup_bytes("metadata", "key-b").await;
        assert_eq!(retrieved, Some(payload), "payload must survive cross-domain GC");
        cache.shutdown().await;
    }

    /// Exercises the prune path the background maintenance loop actually runs,
    /// which [`background_maintenance_cross_index_preserves_blob`] claims to
    /// cover but never does.
    ///
    /// That test hand-calls [`Cache::prune_expired_entries`], the foreground
    /// entry point, while the loop calls
    /// [`Cache::prune_expired_inner`] for every domain with no gate at all.
    /// Driving the loop's own function is what makes the cross-domain
    /// reference check an assertion about the background maintenance path
    /// rather than about a foreground prune that happens to share its logic.
    ///
    /// It is also the one form of this test that cannot be decided by
    /// scheduling. The background loop is an actor whose first pass runs
    /// whenever the runtime first yields, so the test drives the loop's own
    /// function, [`Cache::prune_expired_inner`], directly against a cache
    /// opened with [`Cache::open_without_background`]. That is the same entry
    /// point the loop calls, with the same absence of a cooldown gate, and it
    /// is decided by this test rather than by a background task's timing.
    ///
    /// The previous form opened the background loop and then waited with a
    /// single `tokio::task::yield_now()`. That wait is not a wait: one yield
    /// cannot drain a pass that awaits `spawn_blocking` once per domain, so
    /// whether the spawn-time pass had already consumed the row depended on
    /// how many domains the cache had and on blocking-thread scheduling. The
    /// row removal asserted below was therefore sometimes performed by the
    /// loop and sometimes here, which is the ambiguity this test exists to
    /// remove.
    ///
    /// The WAL is drained first for the same reason as in
    /// [`prune_keeps_shared_payload_after_the_wal_is_drained`]: an undrained
    /// payload is reconstructible from the WAL, so a reclaim would be masked.
    ///
    /// # What this test does not cover
    ///
    /// This test pins the prune path's own decision, not the durability of the
    /// reference set that decision reads. That set is built by
    /// [`collect_referenced_hashes_from_indexes`], which reads only the
    /// `*.json` files under the cache root and reads a missing file as an
    /// empty index, so it is correct only while every index file is present: a
    /// scan overlapping the rewrite of another domain's index would see a live
    /// reference as absent and reclaim a payload that is still indexed. That
    /// invariant belongs to the writer, and its deterministic guards are
    /// [`index_rewrite_never_hides_a_live_reference_from_the_prune_scan`] (the
    /// file must always be present) and
    /// [`concurrent_index_persists_publish_in_mutation_order`] (a persist must
    /// never publish a state older than one already published). The
    /// unrelated CAS full-object immutability guard has its own deterministic
    /// guard at the CAS boundary, in
    /// `storage::blob_store::fs::tests::rewriting_an_existing_full_object_preserves_hardlink_identity`.
    #[tokio::test]
    async fn background_prune_path_preserves_a_blob_shared_with_another_domain() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(
            root.path(),
            &[
                CacheDomainConfig {
                    domain: "content".to_string(),
                    index_file_name: "tools.json".to_string(),
                    entry_ttl_seconds: 0,
                    index_schema_ref: None,
                },
                CacheDomainConfig {
                    domain: "metadata".to_string(),
                    index_file_name: "tool_metadata.json".to_string(),
                    entry_ttl_seconds: 3600,
                    index_schema_ref: None,
                },
            ],
        )
        .await
        .expect("open cache");

        let payload = b"cross-index-background-path".to_vec();
        cache.store_bytes("content", "key-a", &payload).await;
        cache.store_bytes("metadata", "key-b", &payload).await;
        cache.cas.flush().await.expect("flush wal to committed blobs");

        // The loop's own entry point: no cooldown gate, every domain.
        let report = cache
            .prune_expired_inner("content", super::now_unix_seconds())
            .await
            .expect("background prune path");
        assert_eq!(
            report.removed_entries, 1,
            "the background prune path must reclaim the expired content row"
        );
        assert_eq!(report.removed_payloads, 0, "shared payload must not be reclaimed");
        assert!(
            cache.lookup_bytes("content", "key-a").await.is_none(),
            "expired entry in content domain must be pruned"
        );
        assert_eq!(
            cache.lookup_bytes("metadata", "key-b").await,
            Some(payload),
            "payload must survive cross-domain GC on the background prune path"
        );
    }

    /// Pins the invariant that rewriting an index never leaves its
    /// destination file absent, because the prune reference scan reads only
    /// the `*.json` files under the cache root and reads a missing file as an
    /// empty index.
    ///
    /// # Why the window is reachable in production
    ///
    /// [`prune_expired_inner_core`] Phase 2 rewrites the index of **every**
    /// domain on **every** pass, before its `expired_keys.is_empty()` early
    /// return, and the background maintenance loop walks all domains with no
    /// cooldown gate. Phase 3's [`collect_referenced_hashes_from_indexes`]
    /// then decides which expired payloads are unreferenced, and Phase 4
    /// issues a `cas.delete` for each. When the only surviving reference to
    /// a payload lives in the domain whose index is being rewritten at that
    /// moment, a rewrite that is not a single atomic replacement makes the
    /// scan read a live reference as absent, and the prune deletes a payload
    /// that is still indexed.
    ///
    /// # How the overlap is forced
    ///
    /// A rewriting thread performs the other domain's Phase 2 write back to
    /// back while a scanning thread runs the real Phase 3 scan. The reference
    /// under assertion lives only in the file the writer rewrites, so the scan
    /// can miss it only while that file is missing. Three constants bound the
    /// run. `MAX_REWRITES` is a hard cap for a host where overlap is never
    /// observed. `MIN_ROUNDS` is a floor of rewrite pairs so the test still
    /// exercises many rewrite and replace cycles before it may stop.
    /// `MIN_OVERLAPPING_SCANS` is the number of proven overlapping samples the
    /// scanner must collect. `MIN_SCANS` keeps the scanner taking observations
    /// after the writer finishes when overlap was never observed. The scanner
    /// tells the writer to stop after it has collected enough overlapping
    /// samples, and the writer keeps rewriting until it has reached the floor.
    /// A run that never observes overlap hits the cap and fails its own
    /// assertion.
    #[test]
    fn index_rewrite_never_hides_a_live_reference_from_the_prune_scan() {
        /// Hard cap for a host where overlap is never observed.
        const MAX_REWRITES: u64 = 4096;
        /// Floor of rewrite pairs so the test still exercises many rewrite and
        /// replace cycles before it may stop.
        const MIN_ROUNDS: u64 = 64;
        /// Number of proven overlapping samples the scanner must collect.
        const MIN_OVERLAPPING_SCANS: usize = 32;
        /// Scans still taken after the writer finished when overlap was never
        /// observed, so the scanner does not stop before it has taken enough
        /// observations.
        const MIN_SCANS: usize = 8;

        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let content_path = root.path().join("tools.json");
        let metadata_path = root.path().join("tool_metadata.json");

        // The expired content row is already gone from the content index by
        // the time Phase 3 scans, so the payload's only surviving reference
        // is the metadata row, exactly the production shape.
        let live_hash = Hash::from_bytes([42u8; 32]).to_string();
        let content_index = super::CacheIndex {
            schema: None,
            version: super::INDEX_VERSION,
            entries: std::collections::BTreeMap::from([(
                "unrelated-key".to_string(),
                super::CacheIndexEntry {
                    hash: Hash::from_bytes([7u8; 32]).to_string(),
                    last_access_unix_seconds: 1,
                },
            )]),
        };
        let metadata_index = super::CacheIndex {
            schema: None,
            version: super::INDEX_VERSION,
            entries: std::collections::BTreeMap::from([(
                "live-key".to_string(),
                super::CacheIndexEntry { hash: live_hash.clone(), last_access_unix_seconds: 1 },
            )]),
        };
        super::write_index_file(&content_path, &content_index, None).expect("seed content index");
        super::write_index_file(&metadata_path, &metadata_index, None)
            .expect("seed metadata index");

        let stop = std::sync::atomic::AtomicBool::new(false);
        let (missed, scans, scans_during_rewrites) = std::thread::scope(|scope| {
            let writer_path = metadata_path.clone();
            let stop_flag = &stop;
            let writer = scope.spawn(move || {
                let mut round: u64 = 0;
                while round < MAX_REWRITES
                    && !(stop_flag.load(Ordering::Relaxed) && round >= MIN_ROUNDS)
                {
                    let mut index = metadata_index.clone();
                    // Vary the bytes so every round really replaces the
                    // destination instead of rewriting identical content.
                    index.entries.insert(
                        "rewrite-round".to_string(),
                        super::CacheIndexEntry {
                            hash: Hash::from_bytes([7u8; 32]).to_string(),
                            last_access_unix_seconds: round + 1,
                        },
                    );
                    super::write_index_file(&writer_path, &index, None)
                        .expect("rewrite the metadata index");
                    round += 1;
                }
            });

            let mut missed = 0usize;
            let mut scans = 0usize;
            let mut scans_during_rewrites = 0usize;
            loop {
                let references = super::collect_referenced_hashes_from_indexes(root.path());
                scans += 1;
                let writer_finished = writer.is_finished();
                if !writer_finished {
                    scans_during_rewrites += 1;
                    if scans_during_rewrites >= MIN_OVERLAPPING_SCANS {
                        stop.store(true, Ordering::Relaxed);
                    }
                }
                if !references.contains(&live_hash) {
                    missed += 1;
                }

                if stop.load(Ordering::Relaxed) && writer_finished {
                    break;
                }
                if writer_finished && scans >= MIN_SCANS {
                    break;
                }
            }
            writer.join().expect("index rewriting thread");
            (missed, scans, scans_during_rewrites)
        });

        assert!(
            scans_during_rewrites >= MIN_OVERLAPPING_SCANS,
            "the prune scan never collected enough samples while an index rewrite was in flight, \
             so the race window was not exercised ({scans} scans, {scans_during_rewrites} of them \
             during a rewrite)"
        );
        assert_eq!(
            missed, 0,
            "an index rewrite must replace its destination atomically: {missed} of {scans} prune \
             scans could not see the live reference, so the prune would issue a cas.delete for a \
             payload that is still indexed"
        );
        assert!(
            super::collect_referenced_hashes_from_indexes(root.path()).contains(&live_hash),
            "the live reference must be readable once every rewrite has landed"
        );
    }

    /// Pins the invariant that an index persist publishes its snapshot in
    /// mutation order, so a writer can never replace the file with a state
    /// older than one another writer already published.
    ///
    /// # Why a stale publish is data loss
    ///
    /// [`prune_expired_inner_core`] decides what to reclaim from the *file*,
    /// not from the in-memory index: Phase 3 reads every `*.json` under the
    /// cache root through [`collect_referenced_hashes_from_indexes`], and
    /// Phase 4 issues a `cas.delete` for each expired hash the scan does not
    /// find. A persist that lands an older snapshot therefore deletes a row
    /// that is still live in memory, the scan that follows legitimately does
    /// not see that row's hash, and the prune reclaims a payload the cache
    /// still points at. This is reachable without any window in which the file
    /// is absent: the background maintenance loop calls
    /// `prune_expired_inner_core` for every domain with no cooldown gate,
    /// while foreground `store_bytes` persists the same domain concurrently.
    ///
    /// # How the overlap is forced
    ///
    /// [`Cache::touch_index_entry`] is the persist every foreground
    /// `store_bytes` routes through, and it is a plain synchronous call, so
    /// several writer threads drive it directly against one domain. Each
    /// writer inserts a key nothing else inserts, so the published key set is
    /// monotonically growing in mutation order and any shrink is an
    /// out-of-order publish. The observer reads the file only, so every
    /// sample is a complete published state — `write_index_file` replaces the
    /// destination with one atomic rename. This is the same "drive the racing
    /// operation explicitly instead of waiting for it" shape as
    /// `index_rewrite_never_hides_a_live_reference_from_the_prune_scan` and
    /// `hardlink_survives_later_wal_consumer_drain_of_the_same_blob` in
    /// `mediapm`'s `materializer/file_ops.rs`: no sleeps, and the run is
    /// bounded so it terminates even when an assertion fails.
    ///
    /// The writers contend for the domain's index mutex, so their writes
    /// overlap in time and the last rename to land is decided by the
    /// filesystem rather than by mutation order. With the mutex released
    /// before the write, the earlier snapshot renaming last is the common case
    /// rather than a rare one, which is what makes the negative control
    /// reliable.
    #[tokio::test]
    async fn concurrent_index_persists_publish_in_mutation_order() {
        /// Persists each writer thread performs. The loop is bounded so the
        /// test terminates even when an assertion fails.
        const ROUNDS: u64 = 150;
        /// Writers running at once. One writer cannot reorder anything, so
        /// the count is what makes the race possible at all.
        const WRITERS: u64 = 3;
        /// Samples still taken after the writers finished, so a writer that
        /// outran the observer cannot leave the race unobserved.
        const MIN_OBSERVATIONS: usize = 8;
        const DOMAIN: &str = "content";

        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        // No background loop: this test drives the persist path directly, so
        // nothing else competes for the same index file.
        let cache = Cache::open_without_background(
            root.path(),
            &[CacheDomainConfig {
                domain: DOMAIN.to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let index_path = root.path().join("tools.json");

        let stop = std::sync::atomic::AtomicBool::new(false);
        let (shrinks, observations, observations_while_writing) = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for writer in 0..WRITERS {
                let cache = &cache;
                let stop_flag = &stop;
                handles.push(scope.spawn(move || {
                    for round in 0..ROUNDS {
                        if stop_flag.load(Ordering::Relaxed) {
                            return;
                        }
                        // A key only this writer inserts, so the published key
                        // set grows with every persist and never shrinks on
                        // its own.
                        let key = format!("writer-{writer}-key-{round}");
                        let hash = Hash::from_bytes(
                            [u8::try_from((writer * ROUNDS + round) % 251).unwrap_or(0); 32],
                        );
                        cache.touch_index_entry(DOMAIN, &key, hash);
                    }
                }));
            }

            let mut published = BTreeSet::new();
            let mut shrinks = 0usize;
            let mut observations = 0usize;
            let mut observations_while_writing = 0usize;
            while observations < MIN_OBSERVATIONS || handles.iter().any(|h| !h.is_finished()) {
                let on_disk: BTreeSet<String> =
                    super::load_index_file_sync(&index_path).entries.into_keys().collect();
                observations += 1;
                if handles.iter().any(|h| !h.is_finished()) {
                    observations_while_writing += 1;
                }
                if !published.is_subset(&on_disk) {
                    shrinks += 1;
                }
                published = on_disk;
            }
            stop.store(true, Ordering::Relaxed);
            (shrinks, observations, observations_while_writing)
        });

        assert!(
            observations_while_writing > 0,
            "the observer never sampled while a writer was still persisting, so the race was not \
             exercised ({observations} observations, {observations_while_writing} of them during \
             a write)"
        );
        assert_eq!(
            shrinks, 0,
            "an index persist must publish under the domain index mutex: {shrinks} of \
             {observations} samples saw a previously published row disappear from the file, so a \
             prune scan running over that state reclaims a payload the cache still references"
        );

        let expected: BTreeSet<String> = (0..WRITERS)
            .flat_map(|writer| (0..ROUNDS).map(move |round| format!("writer-{writer}-key-{round}")))
            .collect();
        let published: BTreeSet<String> =
            super::load_index_file_sync(&index_path).entries.into_keys().collect();
        let lost: Vec<&String> = expected.difference(&published).collect();
        assert!(
            lost.is_empty(),
            "the persisted index must carry every row the in-memory index holds, but {} rows are \
             missing: {lost:?}",
            lost.len()
        );
    }

    /// Verifies that prune deletes the CAS payload blob when no index
    /// references its hash.
    #[tokio::test]
    async fn prune_expired_removes_payload_blob_from_cas() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 0,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let payload = b"ephemeral-blob".to_vec();
        cache.store_bytes("test", "expiring-key", &payload).await;

        // Capture the hash before prune.
        let hash_text = cache.get_entry_hash("test", "expiring-key").expect("entry must exist");

        // Prune.
        let report = cache.prune_expired_entries("test").await.expect("prune");
        assert!(report.removed_entries >= 1, "expired entry must be pruned");
        assert!(report.removed_payloads >= 1, "payload blob must be reported as removed");

        // Drop cache to release directory lock before opening fresh CAS. The
        // await first: the loop's task holds a CAS clone of this store, so a
        // cancelled-but-live task keeps the lock the reopen needs.
        cache.shutdown().await;
        drop(cache);

        // Verify blob is gone from CAS by opening a fresh FileSystemCas on the
        // same store directory and attempting to get the hash.
        let store_dir = root.path().join("store");
        let fresh_cas = FileSystemCas::open(&store_dir).await.expect("open fresh cas");
        let hash = Hash::from_str(&hash_text).expect("valid hash");
        let result = fresh_cas.get(hash).await;
        assert!(result.is_err(), "blob must be physically deleted from CAS after prune");
    }

    /// Verifies that `open_without_background` opens the cache without spawning
    /// a background prune loop (no guard is installed).
    #[tokio::test]
    async fn cache_open_without_background_no_prune_loop() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 0,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache without background");
        assert!(
            cache.get_bg_guard().is_none(),
            "open_without_background must not install a background prune loop"
        );
    }

    /// Verifies that a manual prune has no cooldown: back-to-back calls each
    /// remove the entries that expired since the previous one.
    #[tokio::test]
    async fn manual_prune_repeats_back_to_back_without_cooldown() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 0,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache without background");

        cache.store_bytes("test", "expiring-key", b"ephemeral").await;
        let first = cache.prune_expired_entries("test").await.expect("first prune");
        assert!(first.removed_entries >= 1, "expired entry must be pruned");
        // The prune's own index write must have given its reservation back by
        // the time the call returns. This catches a reservation that is taken
        // and never released; it cannot catch a missing reservation on its own,
        // because a count nothing ever raised is also zero.
        let state = cache.domains.get("test").expect("test domain must exist");
        assert_eq!(
            state.in_flight_writes.pending.load(Ordering::Acquire),
            0,
            "a prune pass must release the index write reservation it took"
        );

        // Store a fresh entry, then prune again at once: no cooldown may
        // swallow the second call.
        cache.store_bytes("test", "expiring-key-2", b"ephemeral-2").await;
        let second = cache.prune_expired_entries("test").await.expect("second prune");
        assert!(
            second.removed_entries >= 1,
            "a second manual prune must run and remove the newly expired entry"
        );
    }

    /// Verifies that `prune_expired_entries` reports removed payloads when
    /// the expired entry's blob is unreferenced by any domain.
    #[tokio::test]
    async fn prune_expired_reports_payloads() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 0,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache without background");

        let payload = b"ephemeral-blob".to_vec();
        cache.store_bytes("test", "expiring-key", &payload).await;
        let hash_text = cache.get_entry_hash("test", "expiring-key").expect("entry must exist");

        let report = cache.prune_expired_entries("test").await.expect("prune");
        assert!(report.removed_entries >= 1, "expired entry must be pruned");
        assert!(
            report.removed_payloads >= 1,
            "unreferenced payload blob must be reported as removed"
        );

        drop(cache);
        let store_dir = root.path().join("store");
        let fresh_cas = FileSystemCas::open(&store_dir).await.expect("open fresh cas");
        let hash = Hash::from_str(&hash_text).expect("valid hash");
        assert!(
            fresh_cas.get(hash).await.is_err(),
            "blob must be physically deleted from CAS after the prune"
        );
    }

    /// A production prune dispatch must reserve its in-flight slot before the
    /// blocking index-write closure can run to completion.
    ///
    /// The domain index mutex is taken first and held while the prune is
    /// dispatched. The real [`Cache::prune_expired_entries`] path drives
    /// [`super::prune_expired_inner_core`], which reserves in
    /// [`super::InFlightIndexWrites`] before handing Phase 2 to the blocking
    /// pool, so the spawned closure blocks on that mutex after taking the
    /// lease. Holding the mutex up front makes the check deterministic: a
    /// reservation taken before the closure is visible as pending while the
    /// mutex is held, whereas an implementation that reserved inside the
    /// closure would never show pending == 1 while the mutex is held.
    #[tokio::test(flavor = "current_thread")]
    async fn prune_dispatch_reserves_in_flight_slot_before_blocking_work() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache without background");

        assert_eq!(
            cache.in_flight_pending("test"),
            Some(0),
            "no index write is in flight before pruning"
        );

        let index_mutex = cache.domain_index_mutex("test").expect("domain index mutex");
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel::<Result<(), &'static str>>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let mutex_holder = tokio::task::spawn_blocking(move || {
            let Ok(guard) = index_mutex.lock() else {
                let _ = locked_tx.send(Err("index mutex poisoned"));
                return;
            };
            let _ = locked_tx.send(Ok(()));
            let _ = release_rx.recv_timeout(Duration::from_secs(10));
            drop(guard);
        });

        tokio::time::timeout(Duration::from_secs(10), locked_rx)
            .await
            .expect("mutex holder did not report lock state")
            .expect("mutex holder channel closed")
            .expect("mutex holder failed to lock the domain index mutex");

        let prune_cache = cache.clone();
        let mut prune_task =
            tokio::spawn(async move { prune_cache.prune_expired_entries("test").await });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if cache.in_flight_pending("test") == Some(1) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "reservation never observed while the domain index mutex was held"
            );
            tokio::task::yield_now().await;
        }

        assert_eq!(
            cache.in_flight_pending("test"),
            Some(1),
            "production prune dispatch must reserve an in-flight slot before the blocking index write runs"
        );
        assert!(
            !prune_task.is_finished(),
            "prune must remain blocked while the domain index mutex is held"
        );

        let _ = release_tx.send(());

        let report = tokio::time::timeout(Duration::from_secs(10), &mut prune_task)
            .await
            .expect("prune task must complete after releasing the domain index mutex")
            .expect("prune task must not panic")
            .expect("immediate prune should succeed");
        assert_eq!(report, super::CachePruneReport::default());
        assert_eq!(
            cache.in_flight_pending("test"),
            Some(0),
            "in-flight reservation must be released after prune completion"
        );

        tokio::time::timeout(Duration::from_secs(10), mutex_holder)
            .await
            .expect("mutex holder task must complete")
            .expect("mutex holder task must not panic");
    }

    /// Verifies that when two keys in the same index share the same hash
    /// and both expire, the payload blob is only deleted once.
    #[tokio::test]
    async fn prune_expired_same_hash_multiple_keys_survives_one_expiry() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 0,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let payload = b"shared-payload".to_vec();
        cache.store_bytes("test", "key-a", &payload).await;
        // Store the same payload under a different key.
        cache.store_bytes("test", "key-b", &payload).await;

        // Prune — both entries are expired (TTL=0).
        let report = cache.prune_expired_entries("test").await.expect("prune");
        assert!(report.removed_entries >= 2, "both expired entries must be pruned");
        // The hash of key-a and key-b are identical; at most one blob should
        // be removed. With blob-level dedup, cas.delete() is idempotent.
        assert!(report.removed_payloads <= 1, "shared payload must be deleted at most once");

        // Both keys gone from index.
        assert!(cache.lookup_bytes("test", "key-a").await.is_none());
        assert!(cache.lookup_bytes("test", "key-b").await.is_none());
        cache.shutdown().await;
    }

    /// Verifies that a blob referenced by two separate domain index files
    /// survives when only one domain is pruned.
    ///
    /// Both keys are stored at second `1_000_000`; the prune reads the next
    /// second, one ttl past the content row and far short of the metadata
    /// row.
    ///
    #[tokio::test]
    async fn prune_expired_cross_index_shared_hash_preserves_blob() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000_000);
        let cache = Cache::with_test_clock(
            root.path(),
            &[
                CacheDomainConfig {
                    domain: "content".to_string(),
                    index_file_name: "tools.json".to_string(),
                    entry_ttl_seconds: 1,
                    index_schema_ref: None,
                },
                CacheDomainConfig {
                    domain: "metadata".to_string(),
                    index_file_name: "tool_metadata.json".to_string(),
                    entry_ttl_seconds: 3600,
                    index_schema_ref: None,
                },
            ],
            &clock,
        )
        .await;

        let payload = b"cross-index-shared".to_vec();
        cache.store_bytes("content", "key-a", &payload).await;
        cache.store_bytes("metadata", "key-b", &payload).await;

        // One second past the store puts the content row past its ttl.
        clock.set(1_000_001);

        // Prune content domain — key-a expires, but blob is referenced by
        // metadata domain.
        let report = cache.prune_expired_entries("content").await.expect("prune content");
        assert!(report.removed_entries >= 1);
        assert_eq!(report.removed_payloads, 0, "blob must survive cross-domain reference");

        // Blob still retrievable via metadata domain.
        let retrieved = cache.lookup_bytes("metadata", "key-b").await;
        assert_eq!(retrieved, Some(payload));
    }

    /// Verifies that a blob referenced by two domain index files is deleted
    /// when BOTH domains expire their references.
    #[tokio::test]
    async fn prune_expired_removes_blob_when_no_index_references_hash() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[
                CacheDomainConfig {
                    domain: "content".to_string(),
                    index_file_name: "tools.json".to_string(),
                    entry_ttl_seconds: 0,
                    index_schema_ref: None,
                },
                CacheDomainConfig {
                    domain: "metadata".to_string(),
                    index_file_name: "tool_metadata.json".to_string(),
                    entry_ttl_seconds: 0,
                    index_schema_ref: None,
                },
            ],
        )
        .await
        .expect("open cache");

        let payload = b"double-expired".to_vec();
        cache.store_bytes("content", "key-a", &payload).await;
        cache.store_bytes("metadata", "key-b", &payload).await;

        // Capture hash before prune.
        let hash_text = cache.get_entry_hash("content", "key-a").expect("entry");

        // Prune both domains.
        cache.prune_expired_entries("content").await.expect("prune content");
        cache.prune_expired_entries("metadata").await.expect("prune metadata");

        // Drop cache to release directory lock before opening fresh CAS. The
        // await first: the loop's task holds a CAS clone of this store, so a
        // cancelled-but-live task keeps the lock the reopen needs.
        cache.shutdown().await;
        drop(cache);

        // Blob must be gone from CAS.
        let store_dir = root.path().join("store");
        let fresh_cas = FileSystemCas::open(&store_dir).await.expect("open fresh cas");
        let hash = Hash::from_str(&hash_text).expect("valid hash");
        assert!(
            fresh_cas.get(hash).await.is_err(),
            "blob must be deleted when all references expire"
        );
    }

    /// Pins that a prune pass persists no checkpoint: the index keeps only
    /// its format version and rows.
    ///
    /// The background loop's schedule lives in memory, so nothing on disk may
    /// record when a pass ran or where it stopped; a later run would otherwise
    /// resume from stale work instead of starting a fresh pass. The assertion
    /// reads the index file back, so it covers what was published rather than
    /// what the in-memory index holds.
    #[tokio::test]
    async fn a_prune_persists_no_checkpoint_fields() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000);
        let cache = Cache::with_test_clock(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 0,
                index_schema_ref: Some("schemas/user-cache-tools/v2.schema.json".to_string()),
            }],
            &clock,
        )
        .await;
        cache.store_bytes("test", "expiring-key", b"ephemeral").await;

        // The background loop's exact call: the free core, no cooldown gate.
        let report = super::prune_expired_inner_core(
            &cache.cas,
            &cache.domains,
            "test",
            clock.handle().now(),
        )
        .await
        .expect("background prune pass");
        assert_eq!(report.removed_entries, 1, "the pass under test has to have pruned something");

        let raw = std::fs::read_to_string(root.path().join("tools.json")).expect("read index");
        let persisted: serde_json::Value = serde_json::from_str(&raw).expect("parse index");
        let keys: BTreeSet<&str> = persisted
            .as_object()
            .expect("index is a JSON object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            BTreeSet::from(["$schema", "entries", "version"]),
            "the index must hold rows, version, and the relative schema ref, no prune checkpoint"
        );
        assert_eq!(persisted["$schema"], "schemas/user-cache-tools/v2.schema.json");
        assert_eq!(persisted["version"], super::INDEX_VERSION);
    }

    /// A v1 index keeps its rows: the reader accepts the first format, drops
    /// the prune timestamp this build no longer writes, and the reference scan
    /// still sees the hash so a prune cannot reclaim a live payload. A
    /// subsequent write publishes the v2 envelope.
    #[tokio::test]
    async fn legacy_index_version_keeps_entries_and_references() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let index_path = root.path().join("tools.json");

        // Seed a real payload and v2-shaped index through the cache so the
        // store contains the referenced object.
        let seed_cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 86_400,
                index_schema_ref: Some("schemas/user-cache-tools/v2.schema.json".to_string()),
            }],
        )
        .await
        .expect("open seed cache");
        seed_cache.store_bytes("test", "key", b"legacy-payload").await;
        seed_cache.shutdown().await;
        drop(seed_cache);

        let seeded: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&index_path).expect("read seeded index"))
                .expect("parse seeded index");
        let hash = seeded["entries"]["key"]["hash"].as_str().expect("seeded hash").to_string();

        // Rewrite the index as the exact v1 shape, including the prune
        // timestamp field that v2 no longer writes. Use a fresh access time so
        // the read-path TTL check does not hide a migration failure.
        let fresh_access = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_secs();
        std::fs::write(
            &index_path,
            format!(
                "{{\"version\":1,\"last_prune_unix_seconds\":1000,\"entries\":{{\"key\":{{\"hash\":\"{hash}\",\"last_access_unix_seconds\":{fresh_access}}}}}}}"
            ),
        )
        .expect("seed v1 index");

        // Sync load path (used by prune reference scans) migrates in memory.
        let loaded = super::load_index_file_sync(&index_path);
        assert_eq!(
            loaded.version,
            super::INDEX_VERSION,
            "a readable legacy index migrates in memory"
        );
        assert_eq!(loaded.entries.len(), 1, "the legacy rows must survive the upgrade");
        assert!(
            super::collect_referenced_hashes_from_indexes(root.path()).contains(&hash),
            "the prune scan must still see a legacy index's references"
        );

        // Async/real cache path: a v1 index is readable and the next write
        // publishes v2 without the prune checkpoint field.
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 86_400,
                index_schema_ref: Some("schemas/user-cache-tools/v2.schema.json".to_string()),
            }],
        )
        .await
        .expect("open cache");
        let loaded_payload = cache
            .lookup_bytes("test", "key")
            .await
            .expect("legacy entry must remain readable through the real cache path");
        assert_eq!(
            loaded_payload, b"legacy-payload",
            "the migrated entry must still resolve to its payload"
        );

        cache.store_bytes("test", "fresh", b"fresh-payload").await;
        cache.shutdown().await;

        let raw = std::fs::read_to_string(&index_path).expect("read migrated index");
        let persisted: serde_json::Value =
            serde_json::from_str(&raw).expect("parse migrated index");
        let keys: BTreeSet<&str> = persisted
            .as_object()
            .expect("index is a JSON object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            BTreeSet::from(["$schema", "entries", "version"]),
            "a migrated index must be rewritten without the v1 prune checkpoint field, but with the current schema ref"
        );
        assert_eq!(persisted["$schema"], "schemas/user-cache-tools/v2.schema.json");
        assert_eq!(persisted["version"], super::INDEX_VERSION);
        assert_eq!(
            persisted["entries"]["key"]["hash"].as_str(),
            Some(hash.as_str()),
            "the legacy row must survive the v2 rewrite"
        );
        assert!(
            persisted["entries"]["fresh"]["hash"].is_string(),
            "the write that published v2 must still persist new rows"
        );
    }

    /// An index written by a newer format is unreadable, so it loads empty
    /// rather than being guessed at.
    #[test]
    fn unknown_index_version_loads_empty() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let index_path = root.path().join("tools.json");
        std::fs::write(&index_path, "{\"version\":99,\"entries\":{}}").expect("seed future index");
        assert!(super::load_index_file_sync(&index_path).entries.is_empty());
    }

    /// Verifies that the background prune loop removes expired entries.
    ///
    /// The loop's interval is virtual: the test pauses tokio's clock and
    /// advances one maintenance tick, so no real second passes.
    #[tokio::test(start_paused = true)]
    async fn background_prune_removes_expired_entries() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000);
        let prune_passes = Arc::new(AtomicU64::new(0));
        let cache = Cache::with_test_clock_and_loop(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 1,
                index_schema_ref: None,
            }],
            &clock,
            Arc::clone(&prune_passes),
            Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS),
        )
        .await;
        cache.store_bytes("test", "expiring-key", b"ephemeral").await;
        // The age-aware view ignores the ttl, so this row is visible until a
        // prune pass removes it: the row going missing below is the loop's
        // work, not an expiry-aware read.
        assert!(
            cache.lookup_bytes_with_age("test", "expiring-key").await.is_some(),
            "entry must exist before the maintenance tick"
        );
        // One second past the store puts the row past its ttl.
        clock.set(1_001);
        // Drive the loop's sleep to its next deadline. The loop prunes before
        // it sleeps, so a tick that lands before that sleep exists advances
        // nothing it waits on; two advances cover either position.
        tokio::time::advance(Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS)).await;
        tokio::time::advance(Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS)).await;
        // Bounded wait for the pass: the prune's index write runs on a blocking
        // thread, so the advance's single yield does not always reach it. Each
        // virtual millisecond is instant.
        for _ in 0..128 {
            if cache.lookup_bytes_with_age("test", "expiring-key").await.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            cache.lookup_bytes_with_age("test", "expiring-key").await.is_none(),
            "expired entry must be pruned by background task within 128 virtual waits"
        );
        cache.shutdown().await;
    }

    /// Verifies that the background prune loop preserves fresh entries.
    ///
    /// The loop's interval is virtual: the test pauses tokio's clock and
    /// advances one maintenance tick, so no real second passes.
    #[tokio::test(start_paused = true)]
    async fn background_prune_preserves_fresh_entries() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000);
        let prune_passes = Arc::new(AtomicU64::new(0));
        let cache = Cache::with_test_clock_and_loop(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: 86_400,
                index_schema_ref: None,
            }],
            &clock,
            Arc::clone(&prune_passes),
            Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS),
        )
        .await;
        cache.store_bytes("test", "fresh-key", b"fresh").await;
        // A second of movement, still 86_399 inside the ttl.
        clock.set(1_001);
        let passes_before = prune_passes.load(Ordering::SeqCst);
        // Same two-advance reasoning as `background_prune_removes_expired_entries`.
        tokio::time::advance(Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS)).await;
        tokio::time::advance(Duration::from_secs(CACHE_PRUNE_INTERVAL_SECONDS)).await;
        // Wait for a pass that started after the store, so the surviving entry
        // below was actually seen by a prune rather than never examined.
        for _ in 0..128 {
            if prune_passes.load(Ordering::SeqCst) > passes_before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            prune_passes.load(Ordering::SeqCst) > passes_before,
            "a background prune pass must run within 128 virtual waits"
        );
        assert!(
            cache.lookup_bytes("test", "fresh-key").await.is_some(),
            "fresh entry must survive background prune"
        );
        cache.shutdown().await;
    }

    /// The loop sleeps the interval the cache was opened with, not the engine
    /// default: with paused time no extra pass runs before that interval and
    /// one runs after it.
    #[tokio::test(start_paused = true)]
    async fn background_prune_sleeps_the_configured_interval() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000);
        let prune_passes = Arc::new(AtomicU64::new(0));
        let cache = Cache::with_test_clock_and_loop(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
            &clock,
            Arc::clone(&prune_passes),
            Duration::from_secs(7),
        )
        .await;
        // The first pass runs immediately on open.
        for _ in 0..128 {
            if prune_passes.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let after_first = prune_passes.load(Ordering::SeqCst);
        assert!(after_first > 0, "the first pass must run on open");
        // Less than the configured interval: the loop is still asleep.
        tokio::time::advance(Duration::from_secs(6)).await;
        for _ in 0..16 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            prune_passes.load(Ordering::SeqCst),
            after_first,
            "no pass may run before the configured interval"
        );
        // The remaining second reaches the deadline.
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..128 {
            if prune_passes.load(Ordering::SeqCst) > after_first {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            prune_passes.load(Ordering::SeqCst) > after_first,
            "a pass must run after the configured interval"
        );
        cache.shutdown().await;
    }

    /// A cancelled prune loop leaves its interval wait instead of sleeping it
    /// out, and persists no checkpoint or pause artifact.
    #[tokio::test(start_paused = true)]
    async fn cancelling_the_prune_loop_mid_wait_exits_promptly() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let clock = TestClock::new(1_000);
        let prune_passes = Arc::new(AtomicU64::new(0));
        let cache = Cache::with_test_clock_and_loop(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
            &clock,
            Arc::clone(&prune_passes),
            // Long enough that only cancellation can end the wait below.
            Duration::from_secs(3_600),
        )
        .await;
        // The first pass runs on open; wait for it so the loop is parked in
        // its wait when cancellation arrives.
        for _ in 0..128 {
            if prune_passes.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(prune_passes.load(Ordering::SeqCst) > 0, "the first pass must run on open");
        let guard = cache.get_bg_guard().expect("background guard");

        // Cooperative cancellation only: no abort, so the loop can stop only
        // by selecting the cancellation branch of its wait.
        cache.cancel_prune_loop_cooperatively();
        for _ in 0..128 {
            if guard.is_finished() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            guard.is_finished(),
            "the loop must exit at its wait when cancelled, not after the interval"
        );

        // A later run must start fresh: nothing may record where this one stopped.
        let names: BTreeSet<String> = std::fs::read_dir(root.path())
            .expect("read cache root")
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names,
            BTreeSet::from(["store".to_string(), "tools.json".to_string()]),
            "the cancelled loop must leave no checkpoint or pause artifact"
        );
        cache.shutdown().await;
    }

    /// Verifies that shutting down a loop-starting cache stops the background
    /// prune task cooperatively before the final handle drops.
    #[tokio::test]
    async fn background_prune_guard_shutdown_stops_task() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_with_ttl_and_maintenance_interval(
            root.path(),
            "tools.json",
            86400,
            1, // maintenance interval = 1s
        )
        .await
        .expect("open cache");
        let cancelled_flag = {
            let g = cache.get_bg_guard().expect("bg_guard must exist");
            g.cancelled.clone()
        };
        cache.shutdown().await;
        assert!(cancelled_flag.load(Ordering::SeqCst), "bg_guard must be cancelled after shutdown");
    }

    /// Verifies that cross-domain GC via background prune preserves blobs
    /// referenced by another domain.
    #[tokio::test]
    async fn background_maintenance_cross_index_preserves_blob() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[
                CacheDomainConfig {
                    domain: "content".to_string(),
                    index_file_name: "tools.json".to_string(),
                    entry_ttl_seconds: 0,
                    index_schema_ref: None,
                },
                CacheDomainConfig {
                    domain: "metadata".to_string(),
                    index_file_name: "tool_metadata.json".to_string(),
                    entry_ttl_seconds: 3600,
                    index_schema_ref: None,
                },
            ],
        )
        .await
        .expect("open cache");

        let payload = b"cross-index-background".to_vec();
        cache.store_bytes("content", "key-a", &payload).await;
        cache.store_bytes("metadata", "key-b", &payload).await;

        let hash_text = cache.get_entry_hash("content", "key-a").expect("entry must exist");

        // Prune content domain — key-a expires (TTL=0), but blob is referenced
        // by the metadata domain. The background prune loop uses the same
        // cross-domain hash-referencing logic as manual prune_expired_entries.
        let report = cache.prune_expired_entries("content").await.expect("prune content");
        assert!(report.removed_entries >= 1);
        assert_eq!(report.removed_payloads, 0, "blob must survive cross-domain reference");

        // content domain's entry should be gone.
        assert!(
            cache.lookup_bytes("content", "key-a").await.is_none(),
            "expired entry in content domain must be pruned"
        );

        // The blob must still be retrievable via the metadata domain.
        let retrieved = cache.lookup_bytes("metadata", "key-b").await;
        assert_eq!(retrieved, Some(payload), "blob must survive cross-domain GC");

        // The blob must still exist on disk. The await comes before the drop:
        // the loop's task holds a CAS clone of this store, which keeps the
        // lock the reopen below needs.
        cache.shutdown().await;
        drop(cache);
        let store_dir = root.path().join("store");
        let fresh_cas = FileSystemCas::open(&store_dir).await.expect("open fresh cas");
        let hash = Hash::from_str(&hash_text).expect("valid hash");
        assert!(
            fresh_cas.get(hash).await.is_ok(),
            "blob must still exist on disk after cross-domain GC"
        );
    }

    /// Verifies that cache data persists across a close-reopen cycle.
    ///
    /// Opens a cache, writes an entry, drops the cache handle, then re-opens
    /// at the same root and verifies the entry (both index metadata and
    /// payload bytes) is still accessible. This exercises the CAS store +
    /// JSON index file round-trip.
    #[tokio::test]
    async fn cross_session_persistence_preserves_data() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");

        // ── Session 1: store entries ──
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache session 1");
        cache.store_bytes("test", "persist-key", b"persistent data").await;
        let entry_count = cache.entry_count("test");
        assert_eq!(entry_count, 1, "session 1 must have 1 entry");
        // The stop has to be observed before the reopen: the loop's task holds
        // a CAS clone of this store, and a cancelled-but-live task keeps the
        // lock session 2 opens against.
        cache.shutdown().await;
        drop(cache);

        // ── Session 2: re-open and verify ──
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache session 2");
        assert_eq!(cache.entry_count("test"), 1, "session 2 must see the same entry count");
        let retrieved = cache.lookup_bytes("test", "persist-key").await;
        assert_eq!(
            retrieved,
            Some(b"persistent data".to_vec()),
            "payload must survive close-reopen"
        );
        cache.shutdown().await;
    }

    /// Verifies that `touch()` persists the updated timestamp across cache
    /// open/close cycles via the `Drop` flush.
    ///
    /// Session one stores at `1_000` and touches at `1_001`; session two
    /// reopens over the same root and the same clock, so the persisted stamp
    /// is the touch's second rather than whichever second the reopen happened
    /// in.
    #[tokio::test]
    async fn touch_persists_across_restart() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let domain = "test";
        let key = "touch-survive-key";
        let clock = TestClock::new(1_000);

        // ── First session ──
        let cache = Cache::with_test_clock(
            root.path(),
            &[CacheDomainConfig {
                domain: domain.to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
            &clock,
        )
        .await;
        let payload = b"touch-persistence-payload".to_vec();
        cache.store_bytes(domain, key, &payload).await;
        let original_access =
            cache.get_entry_last_access(domain, key).expect("entry exists after store");

        // One second on, so the touch's stamp is observably later.
        clock.set(1_001);

        cache.touch(domain, key);
        drop(cache); // Drop flushes indexes

        // ── Second session ──
        let cache = Cache::with_test_clock(
            root.path(),
            &[CacheDomainConfig {
                domain: domain.to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
            &clock,
        )
        .await;

        let retrieved = cache.lookup_bytes(domain, key).await;
        assert_eq!(retrieved, Some(payload), "payload must survive restart");

        let new_access =
            cache.get_entry_last_access(domain, key).expect("entry exists after restart");
        assert!(
            new_access > original_access,
            "touch must persist last_access bump across restart: {new_access} <= {original_access}"
        );
    }

    /// Verifies that a `touch()` within the throttle window still persists
    /// on `Drop`, so no timestamp update is lost on clean shutdown.
    #[tokio::test]
    async fn store_survives_restart_with_in_memory_touch() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let domain = "test";
        let key = "store-touch-key";

        // ── First session ──
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: domain.to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let payload = b"store-then-touch-payload".to_vec();
        cache.store_bytes(domain, key, &payload).await;

        // Second touch within the same second — throttle window (5 min)
        // guarantees this is NOT persisted via `touch()` itself.
        cache.touch(domain, key);
        // Without Drop-flush this in-memory-only update would be lost. The
        // await first, for the same CAS clone and store lock the reopen below
        // needs.
        cache.shutdown().await;
        drop(cache);

        // ── Second session ──
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: domain.to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("reopen cache");

        let retrieved = cache.lookup_bytes(domain, key).await;
        assert_eq!(
            retrieved,
            Some(payload),
            "payload must survive restart when touch() was in-memory-only"
        );
        cache.shutdown().await;
    }

    /// Verifies that `lookup_bytes` keeps the index entry intact when the
    /// underlying CAS returns a transient error (non-`NotFound`).
    ///
    /// Opens the cache with [`VerifyTriggerStrategy::Always`] so that every
    /// read triggers content-hash verification. After corrupting the blob
    /// file on disk, the CAS read returns [`CasError::CorruptObject`] —
    /// `lookup_bytes` must return `None` but leave the index entry in place
    /// so a future retry can succeed.
    #[tokio::test]
    async fn lookup_bytes_keeps_entry_on_transient_cas_error() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_with_verify_strategies(
            root.path(),
            "tools.json",
            ENTRY_TTL_SECONDS,
            vec![VerifyTriggerStrategy::Always],
            3600,
        )
        .await
        .expect("open cache with always-verify");

        // Use a payload larger than WAL_INLINE_LIMIT (1 MiB) so put()
        // writes directly to the blob store and the WAL entry is
        // PresentExternal (never read from WAL inline).
        let wal_inline_limit: usize = 1024 * 1024;
        let mut payload = vec![0xabu8; wal_inline_limit + 1];
        payload[0] = 0x42;
        payload[wal_inline_limit] = 0x99;

        cache.store_bytes("test", "key-a", &payload).await;
        let hash_text =
            cache.get_entry_hash("test", "key-a").expect("entry must exist after store");

        // Parse the hash text (stored as `"blake3:<hex>"` from Display).
        let hash: Hash = hash_text.parse().expect("valid hash text");

        // Derive the blob path from the CAS itself (authoritative).
        let blob_path = cache
            .cas()
            .object_path_for_hash(hash)
            .expect("object path must exist after materialization for large object");

        // Overwrite the blob with garbage to trigger CorruptObject on next read.
        // The store writes objects read-only, so the test plants its bytes the
        // way a damaged disk would: by making the file writable first.
        make_writable(&blob_path);
        tokio::fs::write(&blob_path, b"garbage data").await.expect("overwrite blob with garbage");

        // lookup_bytes must return None (transient error surfaced as miss).
        let retrieved = cache.lookup_bytes("test", "key-a").await;
        assert!(retrieved.is_none(), "corrupted blob must produce a cache miss");

        // The index entry must survive — transient errors do NOT remove it.
        let survived = cache.get_entry_hash("test", "key-a");
        assert!(survived.is_some(), "index entry must survive transient CAS error");
        cache.shutdown().await;
    }

    /// Makes a stored object writable so a test can plant corrupt bytes in it.
    ///
    /// A stored object is read-only because the store writes it that way, so a test
    /// that simulates a damaged blob has to clear the mode first; the store's own
    /// tests do the same through a private helper.
    fn make_writable(path: &std::path::Path) {
        let mut permissions = std::fs::metadata(path).expect("blob metadata").permissions();
        #[expect(
            clippy::permissions_set_readonly_false,
            reason = "the test plants corrupt bytes in a stored object, and the read-only attribute is the gate it has to clear on any platform"
        )]
        permissions.set_readonly(false);
        std::fs::set_permissions(path, permissions).expect("make the blob writable");
    }

    /// `Cache::open` verifies a read against the recorded hash under the
    /// resolved defaults, so a blob overwritten behind the cache's back is a
    /// miss rather than corrupt bytes.
    #[tokio::test]
    async fn cache_open_verifies_corrupted_blob_under_resolved_defaults() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "default".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");

        let payload = vec![0xabu8; 1024 * 1024 + 1];
        cache.store_bytes("default", "corrupt-open", &payload).await;
        let hash: Hash = cache
            .get_entry_hash("default", "corrupt-open")
            .expect("entry exists")
            .parse()
            .expect("hash text");
        let blob_path = cache.cas().object_path_for_hash(hash).expect("object path");
        make_writable(&blob_path);
        tokio::fs::write(&blob_path, b"garbage data").await.expect("overwrite blob");

        assert!(
            cache.lookup_bytes("default", "corrupt-open").await.is_none(),
            "the default verify strategies must reject a corrupted blob"
        );
        cache.shutdown().await;
    }

    /// The short-lived opener verifies too: skipping the prune loop must not
    /// skip integrity verification on read.
    #[tokio::test]
    async fn cache_open_without_background_verifies_corrupted_blob_under_resolved_defaults() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(
            root.path(),
            &[CacheDomainConfig {
                domain: "default".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");

        let payload = vec![0xabu8; 1024 * 1024 + 1];
        cache.store_bytes("default", "corrupt-cli", &payload).await;
        let hash: Hash = cache
            .get_entry_hash("default", "corrupt-cli")
            .expect("entry exists")
            .parse()
            .expect("hash text");
        let blob_path = cache.cas().object_path_for_hash(hash).expect("object path");
        make_writable(&blob_path);
        tokio::fs::write(&blob_path, b"garbage data").await.expect("overwrite blob");

        assert!(
            cache.lookup_bytes("default", "corrupt-cli").await.is_none(),
            "the default verify strategies must reject a corrupted blob"
        );
    }

    /// The configured strategy reaches the CAS read path: `always` rejects a
    /// blob whose mtime is unchanged, where the default `modified` policy
    /// would trust it after the first read.
    #[tokio::test]
    async fn cache_open_with_strategies_uses_configured_always() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_with_strategies(
            root.path(),
            &[CacheDomainConfig {
                domain: "default".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .expect("open cache");

        let payload = vec![0xabu8; 1024 * 1024 + 1];
        cache.store_bytes("default", "always-open", &payload).await;
        assert_eq!(
            cache.lookup_bytes("default", "always-open").await,
            Some(payload.clone()),
            "first read seeds the modified strategy's mtime"
        );
        let hash: Hash = cache
            .get_entry_hash("default", "always-open")
            .expect("entry exists")
            .parse()
            .expect("hash text");
        let blob_path = cache.cas().object_path_for_hash(hash).expect("object path");
        let mtime =
            std::fs::metadata(&blob_path).expect("blob metadata").modified().expect("mtime");
        make_writable(&blob_path);
        tokio::fs::write(&blob_path, b"garbage data").await.expect("overwrite blob");
        std::fs::File::options()
            .write(true)
            .open(&blob_path)
            .expect("reopen blob")
            .set_modified(mtime)
            .expect("restore mtime");

        assert!(
            cache.lookup_bytes("default", "always-open").await.is_none(),
            "configured Always must verify even when mtime is unchanged"
        );
        cache.shutdown().await;
    }

    /// The short-lived opener takes the same configured strategies; a
    /// configured `always` must be observable there too.
    #[tokio::test]
    async fn cache_open_without_background_with_strategies_uses_configured_always() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background_with_strategies(
            root.path(),
            &[CacheDomainConfig {
                domain: "default".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .expect("open cache");

        let payload = vec![0xabu8; 1024 * 1024 + 1];
        cache.store_bytes("default", "always-cli", &payload).await;
        assert_eq!(
            cache.lookup_bytes("default", "always-cli").await,
            Some(payload),
            "first read seeds the modified strategy's mtime"
        );
        let hash: Hash = cache
            .get_entry_hash("default", "always-cli")
            .expect("entry exists")
            .parse()
            .expect("hash text");
        let blob_path = cache.cas().object_path_for_hash(hash).expect("object path");
        let mtime =
            std::fs::metadata(&blob_path).expect("blob metadata").modified().expect("mtime");
        make_writable(&blob_path);
        tokio::fs::write(&blob_path, b"garbage data").await.expect("overwrite blob");
        std::fs::File::options()
            .write(true)
            .open(&blob_path)
            .expect("reopen blob")
            .set_modified(mtime)
            .expect("restore mtime");

        assert!(
            cache.lookup_bytes("default", "always-cli").await.is_none(),
            "configured Always must verify even when mtime is unchanged"
        );
    }

    /// Dropping a loop-starting cache as the last live handle without a
    /// completed shutdown is misuse and must panic with a clear message.
    #[tokio::test]
    #[should_panic(
        expected = "loop-starting cache dropped without completed shutdown; call Cache::shutdown().await before drop"
    )]
    async fn dropping_loop_starting_cache_without_shutdown_panics() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        drop(cache);
    }

    /// Dropping an undrained loop-starting cache as the last live handle while
    /// the thread is already unwinding must not double-panic; the original
    /// panic must propagate.
    #[test]
    fn drop_during_unwind_does_not_double_panic() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let runtime = tokio::runtime::Runtime::new().expect("runtime");
            runtime.block_on(async {
                let _cache = Cache::open(
                    root.path(),
                    &[CacheDomainConfig {
                        domain: "test".to_string(),
                        index_file_name: "tools.json".to_string(),
                        entry_ttl_seconds: ENTRY_TTL_SECONDS,
                        index_schema_ref: None,
                    }],
                )
                .await
                .expect("open cache");
                // Keep shutdown incomplete: the misuse branch runs while the
                // thread is unwinding, so it must log/return and not replace
                // this panic.
                panic!("original panic");
            });
        }));

        let panic = payload.expect_err("original panic must propagate");
        let message = panic
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| panic.downcast_ref::<String>().map(String::as_str));
        assert_eq!(
            message,
            Some("original panic"),
            "misuse drop during unwind must not replace the original panic"
        );
    }

    /// A completed shutdown makes dropping the last loop-starting handle safe.
    #[tokio::test]
    async fn shutdown_then_drop_loop_starting_cache_is_ok() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        cache.shutdown().await;
        drop(cache);
    }

    /// Dropping a clone before the original is shut down is not misuse; only
    /// the final drop after shutdown must be required.
    #[tokio::test]
    async fn clone_drop_before_original_shutdown_is_ok() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        let clone = cache.clone();
        drop(clone);
        cache.shutdown().await;
        drop(cache);
    }

    /// A cache opened without the background loop is exempt from the
    /// loop-starting shutdown requirement.
    #[tokio::test]
    async fn open_without_background_drop_without_shutdown_is_ok() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open_without_background(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        drop(cache);
    }

    /// Repeated shutdowns are idempotent for loop-starting caches.
    #[tokio::test]
    async fn double_shutdown_is_idempotent() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = Cache::open(
            root.path(),
            &[CacheDomainConfig {
                domain: "test".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open cache");
        cache.shutdown().await;
        cache.shutdown().await;
        drop(cache);
    }

    /// The scoped helper opens a loop-starting cache, runs the body, drains on
    /// return, and propagates the body result.
    ///
    /// Successful return implies [`Cache::shutdown`] completed for the opened
    /// cache before control returned to the caller.
    #[tokio::test]
    async fn cache_with_open_runs_body_and_drains_before_return() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let domains = [CacheDomainConfig {
            domain: "test".to_string(),
            index_file_name: "tools.json".to_string(),
            entry_ttl_seconds: ENTRY_TTL_SECONDS,
            index_schema_ref: None,
        }];
        let value = Cache::with_open(root.path(), &domains, |cache| {
            Box::pin(async move {
                cache.store_bytes("test", "scoped-key", b"scoped").await;
                cache.lookup_bytes("test", "scoped-key").await
            })
        })
        .await
        .expect("with_open");
        assert_eq!(value, Some(b"scoped".to_vec()));
    }

    /// The scoped helper propagates open errors.
    #[tokio::test]
    async fn cache_with_open_propagates_open_error() {
        let root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let store_path = root.path().join("store");
        std::fs::write(&store_path, b"not a directory").expect("create blocking file");
        let domains = [CacheDomainConfig {
            domain: "test".to_string(),
            index_file_name: "tools.json".to_string(),
            entry_ttl_seconds: ENTRY_TTL_SECONDS,
            index_schema_ref: None,
        }];
        let result = Cache::with_open(root.path(), &domains, |_cache| Box::pin(async {})).await;
        assert!(result.is_err(), "open failure must propagate from scoped helper");
    }
}

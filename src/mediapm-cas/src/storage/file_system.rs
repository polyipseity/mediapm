//! File-system CAS — persistent store using file-based journal, blob
//! store, and file-system-backed index.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use super::blob_store::{BlobStore, FileSystemBlobStore};
use super::directory_lock::DirectoryLockGuard;
use super::maintenance::{MaintenanceControl, MaintenanceCursor, MaintenanceHandle};
use super::metadata_store::{FileSystemMetadataStore, MetadataStore};
use super::store::CasStore;
use super::wal::FileWal;
use super::wal::Wal;
use crate::api::{CasApi, ObjectEncoding, VerifyTriggerStrategy};
use crate::background::BackgroundMaintenanceGuard;
use crate::config::CasOpenOptions;
use crate::error::CasError;
use crate::hash::Hash;
use crate::io_gate::CasIoGate;
use crate::storage::metadata_store::MetadataEntry;

/// Marker for the set of live [`FileSystemCas`] handles.
///
/// Only `FileSystemCas` values hold this, never the stores it owns, so
/// [`Arc::strong_count`] is exactly the number of live handles to the store.
/// That is what lets [`Drop`] tell the last handle from a clone.
#[derive(Debug)]
struct HandleToken;

/// File-system backed CAS store.
///
/// Wraps [`CasStore`] with a [`FileWal`] for WAL persistence, a
/// [`FileSystemBlobStore`] for payload persistence, and a
/// `FileSystemMetadataStore` for metadata + constraint lookup with per-
/// directory persistent snapshots alongside blob files.
///
/// Spawns one background convergence loop on open. It replays WAL entries and
/// settles pending objects whenever work is queued, then sleeps until woken.
///
/// # Teardown
///
/// The convergence loop holds an owned `Arc` to the store, so it can outlive
/// the caller's handle; dropping the last handle cancels it and closes
/// the store's internal mutation gate, which waits for every already-dispatched
/// file-system mutation and refuses new ones. After the last handle drops, no
/// code path can recreate anything under the store's directory — which is
/// what makes it safe for the owner of that directory (a test's `TempDir`, for
/// example) to remove it straight after the handle. See the crate's `io_gate`
/// module for the contract and why `Drop` can rely on it.
pub struct FileSystemCas {
    store: Arc<CasStore<FileWal, FileSystemMetadataStore, FileSystemBlobStore>>,
    bg_guard: Arc<BackgroundMaintenanceGuard>,
    dir_lock: Arc<DirectoryLockGuard>,
    /// Mutation gate shared with the WAL and blob store.
    io_gate: Arc<CasIoGate>,
    /// Shared by every clone of this handle, and by nothing else.
    handles: Arc<HandleToken>,
    /// Trigger and observation surface of the maintenance loop.
    maintenance: MaintenanceHandle,
}

impl Clone for FileSystemCas {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            bg_guard: self.bg_guard.clone(),
            dir_lock: self.dir_lock.clone(),
            io_gate: Arc::clone(&self.io_gate),
            handles: Arc::clone(&self.handles),
            maintenance: self.maintenance.clone(),
        }
    }
}

impl Drop for FileSystemCas {
    /// Quiesce the store when the **last** handle drops.
    ///
    /// A clone dropping while another handle is alive must not close the
    /// store, so the work is gated on this being the only remaining handle.
    /// Both steps are synchronous: `cancel` requests the abort and closing the
    /// mutation gate waits for the blocking-pool work the aborted task already
    /// dispatched, which abort alone would not cover.
    fn drop(&mut self) {
        if Arc::strong_count(&self.handles) == 1 {
            self.bg_guard.cancel();
            self.io_gate.close();
        }
    }
}

impl std::ops::Deref for FileSystemCas {
    type Target = CasStore<FileWal, FileSystemMetadataStore, FileSystemBlobStore>;
    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

impl FileSystemCas {
    /// Open or create a file-system CAS store at `dir` with the given
    /// verify strategies, spawning the background convergence loop.
    ///
    /// `bg_interval` is kept for callers of this signature. The convergence
    /// loop no longer ticks on it: it sleeps only when no work is queued. The
    /// scheduled maintenance interval is a separate open option
    /// ([`CasOpenOptions::maintenance_interval`]), so this method keeps the
    /// default one.
    ///
    /// The loop starts after a 500 ms setup grace period so fast construction
    /// flows finish before it races them. It runs as a deferred background
    /// task, not synchronously during open, so the store is readable
    /// immediately after construction.
    ///
    /// # Errors
    ///
    /// Returns [`CasError::LockContention`] if the directory is already
    /// locked by another [`FileSystemCas`] instance. Share the
    /// [`Arc<FileSystemCas>`] between consumers instead of opening multiple.
    pub async fn open_with_strategies_and_interval(
        dir: &Path,
        verify_strategies: Vec<VerifyTriggerStrategy>,
        _bg_interval: Duration,
    ) -> Result<Self, CasError> {
        Self::open_with_options(
            dir,
            &CasOpenOptions { verify_strategies, ..CasOpenOptions::default() },
        )
        .await
    }

    /// Open or create a file-system CAS store at `dir` with the given verify
    /// strategies and reconstructed-bytes cache TTL.
    ///
    /// `cache_ttl` is the resolved
    /// `runtime.lifecycle.cas_reconstructed_cache_ttl_seconds` policy; a zero
    /// TTL disables the reconstructed-bytes cache. A caller with no runtime
    /// document passes [`crate::defaults::CACHE_TTL`].
    ///
    /// # Errors
    ///
    /// Returns [`CasError::LockContention`] if the directory is already
    /// locked by another [`FileSystemCas`] instance.
    pub async fn open_with_strategies_and_cache_ttl(
        dir: &Path,
        verify_strategies: Vec<VerifyTriggerStrategy>,
        cache_ttl: Duration,
    ) -> Result<Self, CasError> {
        Self::open_with_options(
            dir,
            &CasOpenOptions { verify_strategies, cache_ttl, ..CasOpenOptions::default() },
        )
        .await
    }

    /// Open or create a file-system CAS store at `dir` with explicit options,
    /// spawning the background loop.
    ///
    /// The loop serves convergence (WAL replay and pending hashes) and, every
    /// [`CasOpenOptions::maintenance_interval`] counted after a pass
    /// completes, one full cooperative maintenance pass. A request from
    /// [`request_maintenance`](Self::request_maintenance) runs a pass
    /// immediately, which is how a caller hands CAS maintenance off without
    /// waiting for the interval. A zero interval disables only the scheduled
    /// pass.
    ///
    /// # Errors
    ///
    /// Returns [`CasError::LockContention`] if the directory is already
    /// locked by another [`FileSystemCas`] instance.
    pub async fn open_with_options(dir: &Path, options: &CasOpenOptions) -> Result<Self, CasError> {
        // One gate for the whole store: the WAL, the blob store, and the
        // metadata store (which writes through the blob store) all lease
        // against it, so closing it quiesces every file-system mutation the
        // store can issue without a live handle.
        let io_gate = Arc::new(CasIoGate::new());
        let wal = FileWal::create_gated(
            dir.to_path_buf(),
            FileWal::DEFAULT_MAX_SEGMENT_SIZE,
            Arc::clone(&io_gate),
        )
        .await?;
        let start_pos = wal.consumed_position().await;
        let blob = FileSystemBlobStore::create_gated(
            dir.join("blobs"),
            options.verify_strategies.clone(),
            Arc::clone(&io_gate),
        )
        .await?;
        let metadata = FileSystemMetadataStore::new(blob.clone())?;
        metadata.rebuild_from_wal(&wal).await?;
        let store = Arc::new(CasStore::new(wal, metadata, blob, start_pos, options.cache_ttl));

        // Spawn the single background loop: wake-driven convergence plus the
        // scheduled/triggered full maintenance pass. This flag belongs to the
        // guard; foreground replay and drains keep their own cancellation
        // state.
        let cancelled = Arc::new(AtomicBool::new(false));
        let maintenance = MaintenanceHandle::default();
        let cursor = MaintenanceCursor::with_schema_file(
            dir,
            options.maintenance_cursor_schema_file.clone(),
        );
        let interval = options.maintenance_interval;
        let store_clone = store.clone();
        let cancelled_clone = Arc::clone(&cancelled);
        let maintenance_clone = maintenance.clone();
        let handle = tokio::spawn(Self::run_background_maintenance_loop(
            store_clone,
            Arc::clone(&cancelled_clone),
            maintenance_clone,
            cursor,
            interval,
        ));
        let guard = BackgroundMaintenanceGuard::new(cancelled, handle);

        // Acquire exclusive directory lock (intra-process then inter-process).
        // The lock is held for the full CAS lifetime via Arc sharing.
        let dir_lock = Arc::new(DirectoryLockGuard::lock(dir).await?);

        Ok(Self {
            store,
            bg_guard: Arc::new(guard),
            dir_lock,
            io_gate,
            handles: Arc::new(HandleToken),
            maintenance,
        })
    }

    /// Runs the background maintenance loop until cancelled.
    async fn run_background_maintenance_loop(
        store_clone: Arc<CasStore<FileWal, FileSystemMetadataStore, FileSystemBlobStore>>,
        cancelled_clone: Arc<AtomicBool>,
        maintenance_clone: MaintenanceHandle,
        cursor: MaintenanceCursor,
        interval: Duration,
    ) {
        // Brief setup grace period, not an interval: once the loop starts
        // it waits on work, and a wake during this window is retained.
        tokio::time::sleep(Duration::from_millis(500)).await;
        // Sweep legacy metadata snapshots before the first convergence
        // pass: a store last written by a build that used the old format
        // keeps those files until something rewrites them, and until then
        // both formats coexist on disk.
        if cancelled_clone.load(Ordering::Relaxed) {
            return;
        }
        if let Err(error) = store_clone.metadata_store().migrate_legacy_snapshots().await {
            tracing::warn!(error = %error, "legacy metadata snapshot sweep failed");
        }
        // An interrupted pass left a cursor, and its remaining work is
        // already overdue: resume it after the grace period instead of
        // waiting a whole interval. A corrupt cursor loads as absent and
        // simply waits for the interval, which is its safe fallback. A zero
        // interval schedules nothing at all, resume included: the caller
        // opted out of automatic passes and can still request one.
        let mut deadline = if interval.is_zero() {
            None
        } else if cursor.load().await.is_some() {
            Some(tokio::time::Instant::now())
        } else {
            Some(tokio::time::Instant::now() + interval)
        };
        loop {
            if cancelled_clone.load(Ordering::Relaxed) {
                break;
            }
            let requested = maintenance_clone.take_request();
            let due = deadline.is_some_and(|d| tokio::time::Instant::now() >= d);
            if requested || due {
                let should_break = Self::run_one_background_maintenance_pass(
                    &store_clone,
                    &cancelled_clone,
                    &maintenance_clone,
                    &cursor,
                    interval,
                    &mut deadline,
                )
                .await;
                if should_break {
                    break;
                }
                continue;
            }
            if store_clone.bg_engine().has_pending_work().await {
                let _ = store_clone.bg_engine().converge_once().await;
                continue;
            }
            tokio::select! {
                () = store_clone.bg_engine().wait_for_work() => {}
                () = maintenance_clone.wait_for_wake() => {}
                () = sleep_until_deadline(deadline) => {}
            }
        }
    }

    /// Runs one background maintenance pass and updates the next deadline.
    ///
    /// Returns `true` when the loop must stop.
    async fn run_one_background_maintenance_pass(
        store_clone: &Arc<CasStore<FileWal, FileSystemMetadataStore, FileSystemBlobStore>>,
        cancelled_clone: &Arc<AtomicBool>,
        maintenance_clone: &MaintenanceHandle,
        cursor: &MaintenanceCursor,
        interval: Duration,
        deadline: &mut Option<tokio::time::Instant>,
    ) -> bool {
        // Serialize the whole pass with foreground
        // `run_maintenance_cycle()`: hold the pass lock across
        // cursor load, pass execution, and cursor/deadline
        // handling so a foreground pass cannot overlap. Do not hold
        // it across the idle wait below.
        let _pass_guard = store_clone.bg_engine().maintenance_pass_lock().lock().await;
        let resume = cursor.load().await.unwrap_or_default();
        let control = MaintenanceControl::new(
            cursor.clone(),
            maintenance_clone.pause_flag(),
            Arc::clone(cancelled_clone),
            resume,
        );
        #[cfg(test)]
        maintenance_clone.record_started_pass();
        #[cfg(test)]
        maintenance_clone.hold_at_pass_gate().await;
        let pass = store_clone.bg_engine().run_maintenance_pass(&control).await;
        #[cfg(test)]
        maintenance_clone.record_finished_pass();
        match pass {
            Ok(outcome) if outcome.completed => {
                cursor.clear().await;
                maintenance_clone.record_completed_pass();
                // The interval is rest between passes, so it is
                // measured from this pass's completion, not from
                // its start.
                *deadline = next_maintenance_deadline(interval);
            }
            Ok(_paused) => {
                // The cursor holds the resume point. A trigger
                // continues it, and the next open resumes it
                // immediately, so no interval is armed here:
                // restarting one would delay the resume and, while
                // the pause holds, launch a pass per interval.
                *deadline = None;
            }
            Err(error) => {
                if cancelled_clone.load(Ordering::Relaxed) {
                    // Orderly teardown interrupted this pass (for
                    // example a queued mutation cancelled while the
                    // store is being dropped). The cursor keeps the
                    // resume point; this is not a failed pass.
                    tracing::debug!(
                        error = %error,
                        "CAS maintenance pass interrupted by shutdown"
                    );
                    return true;
                }
                // Non-fatal: the store stays usable and the
                // cursor keeps the resume point for the next
                // attempt. Retried at the next interval rather
                // than immediately so a persistent error cannot
                // spin.
                tracing::error!(error = %error, "CAS maintenance pass failed");
                *deadline = next_maintenance_deadline(interval);
            }
        }
        false
    }

    /// Request one full maintenance pass now.
    ///
    /// This is the handoff a caller uses when it wants CAS maintenance without
    /// running it itself: the request wakes the loop, which runs the pass in
    /// the background. Requests coalesce, and each pass is idempotent.
    pub fn request_maintenance(&self) {
        self.maintenance.request();
    }

    /// Full maintenance passes this store's loop has completed.
    ///
    /// Counts completed passes only: a pass that yielded at a unit boundary is
    /// resumed later and counted once.
    #[must_use]
    pub fn maintenance_completed_passes(&self) -> u64 {
        self.maintenance.completed_passes()
    }

    /// Deterministically stop background maintenance and quiesce the store.
    ///
    /// Aborts the convergence loop and awaits its task, then closes the
    /// mutation gate so no file-system write it dispatched is still running.
    /// Pending convergence is not drained: it is redundant state recorded in
    /// the journal and is settled on the next open. When this returns, the
    /// store's directory is inert, so the caller may remove it immediately.
    ///
    /// Dropping the last handle already does both of these things; `close` is
    /// for callers that want the guarantee *before* the handle goes out of
    /// scope, or that want the loop to be observed as fully stopped rather than
    /// merely aborted. It consumes the handle, so no clone can keep writing
    /// into a store the caller has already retired.
    pub async fn close(self) {
        self.bg_guard.shutdown().await;
        self.io_gate.close();
    }

    /// Rewrite every directory holding a legacy metadata snapshot to the
    /// current format. Returns how many were migrated.
    ///
    /// Public because the sweep is also a one-shot maintenance action: `open`
    /// runs it in the background, and a test or a command can ask for it
    /// deterministically instead of waiting for an interval.
    ///
    /// # Errors
    ///
    /// Delegates to the metadata store, which reports an unreadable snapshot
    /// rather than skipping it.
    pub async fn migrate_legacy_metadata_snapshots(&self) -> Result<usize, CasError> {
        self.metadata_store().migrate_legacy_snapshots().await
    }

    /// Open or create a file-system CAS store at `dir` with the given
    /// verify strategies, spawning the background convergence loop.
    /// # Errors
    ///
    /// Returns [`CasError::LockContention`] if the directory is already
    /// locked by another [`FileSystemCas`] instance.
    ///
    /// Delegates to WAL creation, blob store creation, and metadata rebuild.
    pub async fn open_with_strategies(
        dir: &Path,
        verify_strategies: Vec<VerifyTriggerStrategy>,
    ) -> Result<Self, CasError> {
        Self::open_with_strategies_and_interval(dir, verify_strategies, Duration::from_mins(5))
            .await
    }

    /// Open or create a file-system CAS store at `dir` with no
    /// integrity verification enabled, spawning the convergence loop.
    /// # Errors
    ///
    /// Returns [`CasError::LockContention`] if the directory is already
    /// locked by another [`FileSystemCas`] instance.
    ///
    /// Delegates to [`open_with_strategies`](Self::open_with_strategies).
    pub async fn open(dir: &Path) -> Result<Self, CasError> {
        Self::open_with_strategies(dir, Vec::new()).await
    }

    /// Return the on-disk path for a hash's full blob (without `.diff`),
    /// if this store can materialize it. In-memory stores return `None`.
    ///
    /// The caller should verify the path exists before using it for
    /// materialization (e.g., hardlink, symlink, reflink). Returns the path
    /// even when the blob is stored as delta — check `exists` vs the
    /// concrete file.
    #[must_use]
    pub fn object_path_for_hash(&self, hash: Hash) -> Option<PathBuf> {
        self.blob().materialized_path(&hash)
    }

    /// Return the on-disk path for a hash's delta blob (`.diff`), if this
    /// store can materialize it. In-memory stores return `None`.
    ///
    /// Symmetric with [`object_path_for_hash`](Self::object_path_for_hash): it
    /// answers where this form would live, not whether the file exists.
    #[must_use]
    pub fn delta_path_for_hash(&self, hash: Hash) -> Option<PathBuf> {
        self.blob().materialized_delta_path(&hash)
    }

    /// Ensure the blob for `hash` is materialized in the blob store on
    /// disk, even if it was originally committed as a WAL-only small blob.
    ///
    /// # Errors
    ///
    /// Returns [`CasError::NotFound`] if the hash does not exist, or
    /// delegates to blob store and metadata store operations.
    ///
    /// After calling this, [`object_path_for_hash`](Self::object_path_for_hash)
    /// will return a path whose file exists and can be used for
    /// hardlink/symlink/reflink materialization.
    pub async fn ensure_blob_materialized(&self, hash: Hash) -> Result<(), CasError> {
        // Fast path: already materialized in the blob store.
        if self.blob().materialized_path(&hash).is_some_and(|p| p.is_file()) {
            return Ok(());
        }

        // Slow path: read bytes from CAS (WAL fallback handles small
        // blobs) and write them to the blob store + metadata.
        let data = self.get(hash).await?;
        self.blob().write(hash, ObjectEncoding::Full, data.clone()).await?;
        self.metadata_store()
            .put(hash, MetadataEntry { len: data.len() as u64, encoding: ObjectEncoding::Full })
            .await?;
        Ok(())
    }

    /// Test-only: returns a reference to the background maintenance guard.
    #[must_use]
    pub fn bg_guard_ref(&self) -> &Arc<BackgroundMaintenanceGuard> {
        &self.bg_guard
    }
}

/// Deadline of the next scheduled maintenance pass, or `None` when the
/// scheduled pass is disabled.
fn next_maintenance_deadline(interval: Duration) -> Option<tokio::time::Instant> {
    if interval.is_zero() { None } else { Some(tokio::time::Instant::now() + interval) }
}

/// Sleep until `deadline`, or forever when there is none.
async fn sleep_until_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    //! Loop-level proof for the file-system store.
    //!
    //! Every test that waits on the loop runs on paused time: the clock moves
    //! only where the test advances it, so waits are bounded series of yields
    //! and interval assertions are exact instead of real-time races.

    use std::path::Path;
    use std::time::Duration;

    use bytes::Bytes;

    use super::FileSystemCas;
    use crate::api::{CasApi, CasConvergenceApi, CasMaintenanceApi, ConstraintApi, ObjectEncoding};
    use crate::config::CasOpenOptions;
    use crate::hash::Hash;
    use crate::storage::maintenance::{MaintenanceCursor, MaintenancePhase, MaintenanceProgress};

    /// The loop's setup grace before it starts its first pass cycle.
    const SETUP_GRACE: Duration = Duration::from_millis(500);

    /// Open a store with an explicit scheduled-maintenance interval.
    async fn open_with_interval(dir: &Path, interval: Duration) -> FileSystemCas {
        FileSystemCas::open_with_options(
            dir,
            &CasOpenOptions { maintenance_interval: interval, ..CasOpenOptions::default() },
        )
        .await
        .unwrap()
    }

    /// The persisted cursor, if there is one.
    async fn cursor_of(dir: &Path) -> Option<MaintenanceProgress> {
        MaintenanceCursor::with_schema_file(dir, None).load().await
    }

    /// Path of the persisted cursor.
    fn cursor_path(dir: &Path) -> std::path::PathBuf {
        MaintenanceCursor::with_schema_file(dir, None).path().to_path_buf()
    }

    /// Yield enough times for the loop task to reach its next await point.
    async fn settle() {
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
    }

    /// Advance past the loop's setup grace under paused time.
    ///
    /// The grace timer is created when the loop task first runs, so the task
    /// is settled before each advance. Two advances cover either side of that
    /// registration: the first may land before the timer exists, and the
    /// second then passes it. Extra time is harmless for every caller, which
    /// either has a much longer interval or waits for the pass it triggers.
    async fn past_setup_grace() {
        settle().await;
        tokio::time::advance(SETUP_GRACE).await;
        settle().await;
        tokio::time::advance(SETUP_GRACE + Duration::from_millis(1)).await;
        settle().await;
    }

    /// Poll a synchronous condition while yielding to the runtime.
    ///
    /// Under paused time this is deterministic: the clock does not move
    /// unless the test advances it.
    async fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
        for _ in 0..1_000_000 {
            if ready() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("timed out waiting for {what}");
    }

    /// Advance paused time in `step`s until `ready` holds.
    ///
    /// Retries because a timer may not be armed yet: an advance either fires
    /// it or moves the clock closer to the deadline armed after it.
    async fn advance_until(what: &str, step: Duration, mut ready: impl FnMut() -> bool) {
        for _ in 0..1000 {
            if ready() {
                return;
            }
            tokio::time::advance(step).await;
            for _ in 0..1000 {
                if ready() {
                    return;
                }
                tokio::task::yield_now().await;
            }
        }
        panic!("timed out waiting for {what}");
    }

    /// Poll until the cursor file appears.
    ///
    /// Checks the path synchronously, so the wait itself never blocks: the
    /// only blocking work in flight is the pass writing the cursor.
    async fn wait_for_cursor_file(dir: &Path) {
        let path = cursor_path(dir);
        wait_until("the maintenance cursor", || path.exists()).await;
    }

    /// Poll until the cursor file is gone.
    ///
    /// Checks the path synchronously: reading through the async cursor while a
    /// long interval is armed would let paused time auto-advance to it.
    async fn wait_for_no_cursor(dir: &Path) {
        let path = cursor_path(dir);
        wait_until("the maintenance cursor to clear", || !path.exists()).await;
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

    impl CapturedLogs {
        fn messages(&self) -> Vec<(tracing::Level, String)> {
            self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
        }

        fn contains_message(&self, needle: &str) -> bool {
            self.messages().iter().any(|(_, message)| message.contains(needle))
        }
    }

    struct CapturedLogsVisitor(String);

    impl tracing::field::Visit for CapturedLogsVisitor {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            if field.name() == "message" {
                self.0 = format!("{value:?}");
            } else {
                let _ = write!(self.0, " {}={value:?}", field.name());
            }
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            use std::fmt::Write as _;
            if field.name() == "message" {
                self.0 = value.to_owned();
            } else {
                let _ = write!(self.0, " {}={value}", field.name());
            }
        }
    }

    impl tracing::Subscriber for CapturedLogs {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _attrs: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut visitor = CapturedLogsVisitor(String::new());
            event.record(&mut visitor);
            let message =
                if visitor.0.is_empty() { event.metadata().name().to_owned() } else { visitor.0 };
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((*event.metadata().level(), message));
        }

        fn enter(&self, _span: &tracing::span::Id) {}

        fn exit(&self, _span: &tracing::span::Id) {}
    }

    /// A teardown-interrupted maintenance pass must not be reported as a
    /// failed pass. The cursor keeps the resume point so the next open can
    /// continue.
    #[tokio::test(start_paused = true)]
    async fn teardown_during_inflight_maintenance_pass_does_not_log_error() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), Duration::ZERO).await;
        past_setup_grace().await;

        let gate = cas.maintenance.arm_pass_gate();
        cas.request_maintenance();
        gate.entered.notified().await;

        // Write objects while the background loop is parked at the pass gate,
        // so the pass sees unconsumed WAL work when it resumes.
        for index in 0..4 {
            cas.put(Bytes::from(format!("teardown-{index}"))).await.unwrap();
        }

        let logs = CapturedLogs::default();
        let log_guard = tracing::subscriber::set_default(logs.clone());

        // Mark teardown first (the real drop path sets this flag), then close
        // the I/O gate so the in-flight pass returns an interruption error
        // when it resumes. The background handle is intentionally not aborted:
        // the loop must observe the error and exit on its own.
        cas.bg_guard.cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
        cas.io_gate.close();
        gate.release.notify_one();

        wait_until("background maintenance loop to stop", || cas.bg_guard.is_finished()).await;

        drop(log_guard);

        assert!(
            !logs.contains_message("CAS maintenance pass failed"),
            "teardown interruption must not be logged as a failed pass: {:?}",
            logs.messages()
        );
        assert!(
            logs.contains_message("CAS maintenance pass interrupted by shutdown"),
            "teardown interruption should be logged at debug: {:?}",
            logs.messages()
        );
        assert!(
            cursor_of(dir.path()).await.is_some(),
            "an interrupted pass must leave its resume point for the next open"
        );

        drop(cas);

        // The next open resumes the cursor cleanly.
        let cas = open_with_interval(dir.path(), Duration::from_hours(24)).await;
        past_setup_grace().await;
        wait_until("resumed pass on open", || cas.maintenance_completed_passes() >= 1).await;
        assert!(!cursor_path(dir.path()).exists(), "the resumed pass clears the cursor");
        for index in 0..4 {
            let bytes = Bytes::from(format!("teardown-{index}"));
            let hash = crate::hash::Hash::from_content(&bytes);
            assert_eq!(
                cas.get(hash).await.unwrap(),
                bytes,
                "object {hash} must survive teardown interruption"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_leaves_pending_convergence_undrained() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = FileSystemCas::open_with_strategies_and_interval(
            dir.path(),
            Vec::new(),
            Duration::from_millis(1),
        )
        .await
        .unwrap();
        let observer = cas.clone();

        let initial = cas.convergence_status().await;
        assert!(initial.idle, "a fresh store must start idle");

        for index in 0..32 {
            let data = Bytes::from(format!("shutdown-pending-{index}"));
            cas.put(data).await.unwrap();
        }
        let pending = cas.convergence_status().await;
        assert!(!pending.idle, "pending writes must make the status non-idle");

        cas.close().await;

        let after = observer.convergence_status().await;
        assert!(!after.idle, "close must not drain pending convergence");
        assert!(
            after.pending_wal_entries > 0 || after.pending_hashes > 0,
            "pending state must survive shutdown: {after:?}"
        );
        assert_eq!(
            after.last_converged_epoch, pending.last_converged_epoch,
            "close must not publish a converged epoch for work it did not do"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn background_loop_wakes_for_pending_work_without_an_interval_tick() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = FileSystemCas::open_with_strategies_and_interval(
            dir.path(),
            Vec::new(),
            Duration::from_secs(3600),
        )
        .await
        .unwrap();

        // Past the setup grace period. The interval is an hour, so a store
        // that still ticks on a timer cannot converge inside this test.
        past_setup_grace().await;
        assert!(cas.convergence_status().await.idle, "store with no work must be idle");

        let base_content = Bytes::from(vec![b'W'; 4096]);
        let mut target_bytes = vec![b'W'; 2048];
        target_bytes.extend_from_slice(b"WAKE");
        target_bytes.extend_from_slice(&vec![b'W'; 2048 - b"WAKE".len()]);
        let target_content = Bytes::from(target_bytes);
        let base = cas.put(base_content).await.unwrap();
        let target = cas.put(target_content.clone()).await.unwrap();
        cas.set_constraint(base, [Hash::empty()].into()).await.unwrap();
        cas.set_constraint(target, [base].into()).await.unwrap();

        for _ in 0..100_000 {
            if cas.convergence_status().await.idle {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            cas.convergence_status().await.idle,
            "pending work must wake the loop without waiting for the interval"
        );

        assert_eq!(cas.get(target).await.unwrap(), target_content);
        assert!(
            matches!(cas.stat(target).await.unwrap().encoding, ObjectEncoding::Delta { .. }),
            "the background loop must converge the constraint into a delta"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn scheduled_pass_runs_at_the_interval_and_again_after_completion() {
        const INTERVAL: Duration = Duration::from_millis(100);
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), INTERVAL).await;
        past_setup_grace().await;
        advance_until("first scheduled pass", INTERVAL, || cas.maintenance_completed_passes() >= 1)
            .await;

        // Hold a paused pass for longer than the interval. If the interval ran
        // from that pass's start, or restarted when it returned, the loop
        // would keep launching passes while the pause holds; a completed pass
        // is what arms the next deadline.
        cas.maintenance.request_pause();
        cas.request_maintenance();
        wait_until("the paused pass to return", || cas.maintenance.finished_passes() >= 2).await;
        let started = cas.maintenance.started_passes();
        assert_eq!(started, 2, "one completed pass plus one paused pass");
        tokio::time::advance(INTERVAL * 3).await;
        settle().await;
        assert_eq!(
            cas.maintenance.started_passes(),
            started,
            "a paused pass must not be retried on the interval"
        );

        // A trigger resumes it, and the next scheduled pass measures its
        // interval from that pass's completion.
        cas.maintenance.resume();
        cas.request_maintenance();
        wait_until("pass after the pause", || cas.maintenance_completed_passes() >= 2).await;
        assert_eq!(cas.maintenance_completed_passes(), 2);
        assert!(!cursor_path(dir.path()).exists(), "a completed pass clears the cursor");
    }

    /// A pass that spans several intervals arms the next one at completion.
    ///
    /// The pre-pass test gate holds the loop at the pass boundary (before the
    /// pass body runs) across three interval advances. The proof is
    /// pass-level: no second pass starts while a pass is held, and the next
    /// scheduled pass is due one interval after the held pass completes, not
    /// from its start and not immediately.
    #[tokio::test(start_paused = true)]
    async fn interval_starts_after_a_pass_completes() {
        const INTERVAL: Duration = Duration::from_millis(100);
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), INTERVAL).await;
        past_setup_grace().await;

        let gate = cas.maintenance.arm_pass_gate();
        cas.request_maintenance();
        gate.entered.notified().await;
        assert!(
            cas.maintenance.started_passes() > cas.maintenance.finished_passes(),
            "the gated pass must be running"
        );
        let started = cas.maintenance.started_passes();
        let completed = cas.maintenance_completed_passes();

        // The pass spans several intervals. If the deadline ran from its
        // start, each of these would launch another pass.
        tokio::time::advance(INTERVAL * 3).await;
        settle().await;
        assert_eq!(
            cas.maintenance.started_passes(),
            started,
            "a running pass must not be retried on the interval"
        );

        gate.release.notify_one();
        wait_until("the gated pass to complete", || cas.maintenance_completed_passes() > completed)
            .await;

        // One tick short of the rest after completion: nothing starts.
        tokio::time::advance(INTERVAL.saturating_sub(Duration::from_millis(1))).await;
        settle().await;
        assert_eq!(
            cas.maintenance.started_passes(),
            started,
            "the next pass is due one interval after this one completed"
        );

        // The final tick reaches the deadline armed at completion.
        tokio::time::advance(Duration::from_millis(1)).await;
        wait_until("the next scheduled pass", || cas.maintenance.started_passes() > started).await;
    }

    #[tokio::test(start_paused = true)]
    async fn zero_interval_disables_the_scheduled_pass_but_not_the_trigger() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), Duration::ZERO).await;
        past_setup_grace().await;
        assert_eq!(cas.maintenance_completed_passes(), 0, "zero interval means no scheduled pass");

        cas.request_maintenance();
        wait_until("triggered pass", || cas.maintenance_completed_passes() >= 1).await;
    }

    #[tokio::test(start_paused = true)]
    async fn trigger_runs_a_pass_before_the_interval() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), Duration::from_hours(1)).await;
        past_setup_grace().await;
        assert_eq!(cas.maintenance_completed_passes(), 0, "an hour has not passed");

        cas.request_maintenance();
        wait_until("triggered pass", || cas.maintenance_completed_passes() >= 1).await;
    }

    #[tokio::test(start_paused = true)]
    async fn paused_pass_keeps_its_cursor_and_resumes_on_the_next_request() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), Duration::ZERO).await;
        for index in 0..4 {
            cas.put(Bytes::from(format!("pause-{index}"))).await.unwrap();
        }
        past_setup_grace().await;

        // A pass with units to visit must observe the pause at its first unit
        // boundary and leave its cursor behind instead of counting as complete.
        cas.maintenance.request_pause();
        cas.request_maintenance();
        wait_until("the paused pass to return", || cas.maintenance.finished_passes() >= 1).await;
        assert_eq!(cas.maintenance_completed_passes(), 0, "a paused pass is not a completed pass");
        // Exact resume point: the WAL phase records its phase only, because the
        // WAL checkpoint already owns the replay position.
        assert_eq!(
            cursor_of(dir.path()).await,
            Some(MaintenanceProgress { phase: MaintenancePhase::Wal, after: None }),
            "a paused pass leaves the exact resume point in the cursor"
        );

        cas.maintenance.resume();
        cas.request_maintenance();
        wait_until("resumed pass", || cas.maintenance_completed_passes() >= 1).await;
        wait_for_no_cursor(dir.path()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn foreground_writes_spanning_a_paused_pass_are_safe() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), Duration::ZERO).await;
        let mut hashes = Vec::new();
        for index in 0..4 {
            hashes.push(cas.put(Bytes::from(format!("spanning-{index}"))).await.unwrap());
        }
        past_setup_grace().await;

        cas.maintenance.request_pause();
        cas.request_maintenance();
        wait_until("the paused pass to return", || cas.maintenance.finished_passes() >= 1).await;

        // Foreground work while the pass is suspended with a resume point.
        let extra = cas.put(Bytes::from_static(b"written during the pass")).await.unwrap();
        hashes.push(extra);
        cas.set_constraint(extra, [hashes[0]].into()).await.unwrap();
        for hash in &hashes {
            assert!(cas.get(*hash).await.is_ok(), "object {hash} must stay readable mid-pass");
        }

        cas.maintenance.resume();
        cas.request_maintenance();
        wait_until("resumed pass", || cas.maintenance_completed_passes() >= 1).await;
        for hash in &hashes {
            assert!(cas.get(*hash).await.is_ok(), "object {hash} must survive the resumed pass");
        }
        assert_eq!(cas.get_constraint(extra).await.unwrap(), [hashes[0]].into());
    }

    #[tokio::test(start_paused = true)]
    async fn foreground_writes_during_a_running_pass_are_safe() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), Duration::ZERO).await;
        // Enough targets that the pass runs for many units, so the write lands
        // inside the running window instead of after a single await.
        let mut hashes = Vec::new();
        for index in 0..64 {
            hashes.push(cas.put(Bytes::from(format!("running-{index}"))).await.unwrap());
        }
        past_setup_grace().await;

        cas.request_maintenance();
        wait_until("the pass to start", || {
            cas.maintenance.started_passes() > cas.maintenance.finished_passes()
        })
        .await;
        let extra = cas.put(Bytes::from_static(b"written during a running pass")).await.unwrap();
        cas.set_constraint(extra, [hashes[0]].into()).await.unwrap();
        hashes.push(extra);

        // Pin that the background pass was still in flight after the
        // foreground write, so the overlap is asserted rather than inferred
        // from the target count.
        assert_eq!(
            cas.maintenance.finished_passes(),
            0,
            "the background pass must still be running during the foreground write"
        );

        wait_until("the pass to finish", || cas.maintenance.finished_passes() >= 1).await;
        for hash in &hashes {
            assert!(cas.get(*hash).await.is_ok(), "object {hash} must survive the pass");
        }
        assert_eq!(cas.get_constraint(extra).await.unwrap(), [hashes[0]].into());
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_mid_pass_leaves_a_resumable_cursor() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), Duration::ZERO).await;
        let mut hashes = Vec::new();
        for index in 0..4 {
            hashes.push(cas.put(Bytes::from(format!("cancel-{index}"))).await.unwrap());
        }
        past_setup_grace().await;
        cas.maintenance.request_pause();
        cas.request_maintenance();
        wait_for_cursor_file(dir.path()).await;

        cas.close().await;
        assert!(
            cursor_of(dir.path()).await.is_some(),
            "a stopped pass must leave its resume point for the next open"
        );

        // Reopening resumes a cursor promptly even though the interval is a
        // day: the work is already overdue.
        let cas = open_with_interval(dir.path(), Duration::from_hours(24)).await;
        past_setup_grace().await;
        wait_until("resumed pass on open", || cas.maintenance_completed_passes() >= 1).await;
        assert!(!cursor_path(dir.path()).exists(), "the resumed pass clears the cursor");
        for hash in &hashes {
            assert!(cas.get(*hash).await.is_ok(), "object {hash} must survive interruption");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn corrupt_cursor_falls_back_to_a_full_pass() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        tokio::fs::write(dir.path().join("maintenance.json"), b"{corrupt").await.unwrap();
        let cas = open_with_interval(dir.path(), Duration::ZERO).await;
        let hash = cas.put(Bytes::from_static(b"corrupt-cursor")).await.unwrap();
        past_setup_grace().await;

        cas.request_maintenance();
        wait_until("fallback pass", || cas.maintenance_completed_passes() >= 1).await;
        assert_eq!(cas.get(hash).await.unwrap(), Bytes::from_static(b"corrupt-cursor"));
    }

    /// A foreground full maintenance cycle must not overlap with a background
    /// pass. The background loop holds the shared pass lock across the whole
    /// pass, so a foreground cycle blocks until the background pass releases it.
    #[tokio::test(start_paused = true)]
    async fn foreground_maintenance_cycle_does_not_run_concurrently_with_background_pass() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), Duration::from_hours(1)).await;
        past_setup_grace().await;

        let gate = cas.maintenance.arm_pass_gate();
        cas.request_maintenance();
        gate.entered.notified().await;
        assert!(
            cas.maintenance.started_passes() > cas.maintenance.finished_passes(),
            "the gated background pass must be running"
        );
        assert_eq!(cas.maintenance_completed_passes(), 0, "no pass should have completed yet");

        let foreground = {
            let cas = cas.clone();
            tokio::spawn(async move { cas.run_maintenance_cycle().await })
        };

        for _ in 0..3 {
            tokio::time::advance(Duration::from_millis(50)).await;
            settle().await;
        }
        assert!(
            !foreground.is_finished(),
            "foreground pass must wait while background pass holds the lock/gate"
        );
        assert_eq!(cas.maintenance_completed_passes(), 0, "background pass is still gated");

        gate.release.notify_one();
        let result = foreground.await.unwrap();
        assert!(result.is_ok(), "foreground maintenance cycle should succeed: {result:?}");
        assert!(
            cas.maintenance_completed_passes() >= 1,
            "at least one pass should complete after the gate is released"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cursor_deleted_while_the_loop_is_stopped_starts_a_full_pass() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cas = open_with_interval(dir.path(), Duration::ZERO).await;
        let hash = cas.put(Bytes::from_static(b"deleted-cursor")).await.unwrap();
        past_setup_grace().await;

        // Leave a resume point, stop the loop, then delete it.
        cas.maintenance.request_pause();
        cas.request_maintenance();
        wait_until("the paused pass to return", || cas.maintenance.finished_passes() >= 1).await;
        assert!(cursor_of(dir.path()).await.is_some(), "the paused pass left a cursor");
        cas.close().await;
        tokio::fs::remove_file(cursor_path(dir.path())).await.unwrap();
        assert_eq!(
            cursor_of(dir.path()).await,
            None,
            "the cursor is gone while the loop is stopped"
        );

        // A deleted cursor is the ordinary full pass, not a prompt resume.
        let cas = open_with_interval(dir.path(), Duration::from_hours(24)).await;
        past_setup_grace().await;
        assert_eq!(
            cas.maintenance_completed_passes(),
            0,
            "a deleted cursor must not resume like an interrupted pass"
        );
        cas.request_maintenance();
        wait_until("triggered pass", || cas.maintenance_completed_passes() >= 1).await;
        assert_eq!(cas.get(hash).await.unwrap(), Bytes::from_static(b"deleted-cursor"));
        assert!(!cursor_path(dir.path()).exists());
    }
}

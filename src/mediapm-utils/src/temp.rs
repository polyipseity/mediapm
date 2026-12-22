//! Prefixed temporary directories for mediapm tests, examples, and runtime sandboxes.
//!
//! Every mediapm-owned temp path under `$TMPDIR` uses the single prefix `mediapm-`
//! followed by a role suffix, so `scripts/clean-mediapm-temp.sh` (POSIX) or
//! `scripts/clean-mediapm-temp.ps1` (Windows) can remove orphans with one `mediapm-*` glob.

use std::fs;
use std::hash::{Hash, Hasher};
use std::io;
use std::io::Write as _;
use std::panic::Location;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

/// Single prefix for every mediapm-owned temp root (`mediapm-{role}-{unique}`).
///
/// The janitor globs and `is_managed_path` derive from this constant.
pub const MEDIAPM_TEMP_PREFIX: &str = "mediapm-";

/// File a surviving temp root is recorded in, inside the process temp dir.
///
/// A root that survives removal is normally reported on stderr, which a test
/// harness captures and discards for passing tests. This log is the durable
/// copy the janitor gate reads back, so a leak is attributable from CI output
/// instead of only from the directory that was left behind.
pub const TEMP_SURVIVORS_LOG_FILE_NAME: &str = "mediapm-temp-survivors.log";

/// A role-prefixed temp directory whose removal retries instead of giving up.
///
/// A plain [`tempfile::TempDir`] removes its tree with a single `remove_dir_all`
/// and discards the outcome, so a write that lands just after the tree was
/// removed leaves an orphan under `$TMPDIR` for the janitor to reclaim later —
/// see `temp-and-paths.instructions.md`, "Why a temp root that a late
/// writer can reach is removed with retries". Cache roots are written by
/// background maintenance, whose last write can outlive the owner's drop, so a
/// cache root is removed through [`remove_dir_all_with_retry`]: it clears
/// readonly bits and retries a tree a lingering handle is still holding. An
/// output root reaches the same helper for its own two reasons, named on
/// [`output_dir`].
///
/// Everything else about the directory is the wrapped [`tempfile::TempDir`],
/// reached through [`Deref`](std::ops::Deref), so `path()` and the coercions a
/// `&TempDir` accepts keep working at every call site.
///
/// A tree that still exists after the retries is reported on stderr with its
/// path, the caller that created it, and the last removal error, so a surviving
/// root can be attributed instead of silently becoming a janitor orphan.
#[derive(Debug)]
pub struct ManagedTempDir {
    /// The wrapped directory. Taken at most once, by [`Drop`], which then owns
    /// the removal itself.
    dir: Option<tempfile::TempDir>,
    /// Caller that created the root, used only for the survival report.
    created_at: &'static Location<'static>,
}

impl ManagedTempDir {
    /// Wraps an already-created directory so its removal takes this module's
    /// retrying path.
    ///
    /// The role helpers build their own directories under `$TMPDIR`. This exists
    /// for the caller that has to place one under a parent of its choosing, which
    /// today is the conductor's isolated scratch workspace in tests.
    ///
    /// The caller's location is recorded as the creation site for a later
    /// survival report; a `#[track_caller]` role helper passes its own caller
    /// through to this constructor.
    #[must_use]
    #[track_caller]
    pub fn new(dir: tempfile::TempDir) -> Self {
        Self { dir: Some(dir), created_at: Location::caller() }
    }
}

impl std::ops::Deref for ManagedTempDir {
    type Target = tempfile::TempDir;

    fn deref(&self) -> &Self::Target {
        self.dir.as_ref().expect("the directory is only taken by drop")
    }
}

impl AsRef<Path> for ManagedTempDir {
    fn as_ref(&self) -> &Path {
        self.path()
    }
}

impl Drop for ManagedTempDir {
    fn drop(&mut self) {
        let Some(dir) = self.dir.take() else {
            return;
        };
        let path = dir.path().to_path_buf();
        // Hand the removal to this module's retrying path. `forget` keeps the
        // wrapped `TempDir` from making its own single attempt afterwards: the
        // tree is already gone when the retry succeeds, and a second removal
        // would report nothing the first one did not.
        std::mem::forget(dir);
        let _ = remove_managed_dir(&path, self.created_at, |path| fs::remove_dir_all(path));
    }
}

/// Removes one managed root, recording a survivor instead of only printing it.
///
/// Takes the removal as a parameter so the survivor record can be exercised
/// with an injected failure: the retry policy's own seam is the same one, and a
/// real removal failure cannot be staged on every host.
fn remove_managed_dir(
    path: &Path,
    created_at: &'static Location<'static>,
    remove: impl FnMut(&Path) -> io::Result<()>,
) -> io::Result<()> {
    match remove_dir_all_with_retry_using(path, remove) {
        Ok(()) => Ok(()),
        Err(error) => {
            report_survivor(path, created_at, &error);
            Err(error)
        }
    }
}

/// Reports a root that survived removal on stderr and in the survivor log.
///
/// The stderr write is ignored rather than panicking: this runs inside `Drop`,
/// where an unwritable stderr would turn a leak into an abort.
fn report_survivor(path: &Path, created_at: &'static Location<'static>, error: &io::Error) {
    let thread = thread::current();
    let thread_name = thread.name().unwrap_or("<unnamed>");
    let _ = writeln!(
        io::stderr(),
        "mediapm temp root survived removal: {} (created at {}:{}): {}",
        path.display(),
        created_at.file(),
        created_at.line(),
        error
    );
    append_survivor_log(path, created_at, thread_name, error);
}

/// Appends one survivor record to the log in the process temp dir, best effort.
///
/// The record goes to [`std::env::temp_dir()`], the directory the janitor
/// sweeps and the gate reads the log from, not beside the surviving root: a
/// root is not always a direct child of that directory (the conductor's runtime
/// tmp root is `<conductor_dir>/tmp`), so a record written beside it would
/// never be read back. A failure to write is reported on stderr and never
/// propagated: this runs inside `Drop`, where a panic would abort the process.
fn append_survivor_log(
    path: &Path,
    created_at: &'static Location<'static>,
    thread_name: &str,
    error: &io::Error,
) {
    let log_path = std::env::temp_dir().join(TEMP_SURVIVORS_LOG_FILE_NAME);
    let record = format!(
        "path={} created_at={}:{} pid={} thread={thread_name} error={error}\n",
        path.display(),
        created_at.file(),
        created_at.line(),
        std::process::id()
    );
    let appended = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .and_then(|mut file| file.write_all(record.as_bytes()));
    if let Err(log_error) = appended {
        let _ = writeln!(
            io::stderr(),
            "failed to record the surviving temp root in {}: {log_error}",
            log_path.display()
        );
    }
}

/// Creates a unique output workspace directory under `$TMPDIR`.
///
/// Returns a [`ManagedTempDir`] for two reasons that a cache root's own
/// contract does not cover. An output root usually holds a CAS store, whose
/// blobs are committed read-only, and Windows refuses to unlink a read-only
/// file, so a single `remove_dir_all` leaves the whole tree behind; the retrying
/// removal clears those attributes first. And an output root can have a late
/// writer of its own, a background task whose last write lands after the owner
/// dropped it, which is the case every retrying removal exists for.
///
/// # Errors
///
/// Returns [`io::Error`] when the directory cannot be created.
#[track_caller]
pub fn output_dir() -> io::Result<ManagedTempDir> {
    let dir =
        tempfile::Builder::new().prefix(&format!("{MEDIAPM_TEMP_PREFIX}output-")).tempdir()?;
    Ok(ManagedTempDir::new(dir))
}

/// Creates a unique user-level download cache directory under `$TMPDIR`.
///
/// # Errors
///
/// Returns [`io::Error`] when the directory cannot be created.
#[track_caller]
pub fn cache_dir() -> io::Result<ManagedTempDir> {
    let dir = tempfile::Builder::new().prefix(&format!("{MEDIAPM_TEMP_PREFIX}cache-")).tempdir()?;
    Ok(ManagedTempDir::new(dir))
}

/// Returns the stable conductor/mediapm runtime tmp root for one workspace.
#[must_use]
pub fn runtime_dir_for_workspace(workspace_root: &Path) -> PathBuf {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    workspace_root.hash(&mut hasher);
    let key = format!("{:016x}", hasher.finish());
    std::env::temp_dir().join(format!("{MEDIAPM_TEMP_PREFIX}runtime-{key}"))
}

/// Returns true when the final path component uses the mediapm temp prefix.
#[must_use]
pub fn is_managed_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with(MEDIAPM_TEMP_PREFIX))
}

/// Preserves the underlying removal error as the source of a retry failure.
///
/// `io::Error::new(kind, message)` would keep the kind but drop
/// `raw_os_error()` and the source chain. Wrapping the original error keeps
/// both reachable through `io::Error::source()` while the display names the
/// attempts actually made and the time actually spent.
#[derive(Debug)]
struct RemovalFailed {
    attempts: usize,
    elapsed_ms: u64,
    source: io::Error,
}

impl std::fmt::Display for RemovalFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let attempts = if self.attempts == 1 { "attempt" } else { "attempts" };
        write!(f, "{} (after {} {attempts} over {}ms)", self.source, self.attempts, self.elapsed_ms)
    }
}

impl std::error::Error for RemovalFailed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Maximum removal attempts before giving up on a transient handle hold.
const REMOVE_DIR_ALL_ATTEMPTS: usize = 30;
/// Backoff between removal attempts.
const REMOVE_DIR_ALL_BACKOFF_MS: u64 = 100;

/// Worst-case retry budget in milliseconds: `(ATTEMPTS - 1) * BACKOFF_MS`.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "used by tests to pin the configured retry budget")
)]
const REMOVE_DIR_ALL_BUDGET_MS: u64 =
    (REMOVE_DIR_ALL_ATTEMPTS as u64 - 1) * REMOVE_DIR_ALL_BACKOFF_MS;

/// Removes one managed temp root, recording a survivor beside it on failure.
///
/// [`remove_dir_all_with_retry`] keeps the retry policy but only returns the
/// error, so an owner that removes its root outside [`ManagedTempDir`] (the
/// conductor's runtime tmp tree) would leave the survivor log empty and the
/// attribution on stderr alone. This is that owner's entry point: same
/// removal, plus the durable record.
///
/// The recorded site is this call's caller, not the root's creation site: the
/// root is not owned by a [`ManagedTempDir`], so there is no creation record
/// to read back. The survivor log's `created_at` field therefore means "the
/// location recorded for this survivor" -- creation for a [`ManagedTempDir`],
/// the removal request here -- and either way it names the owner to inspect.
///
/// # Errors
///
/// Returns the last [`io::Error`] when removal fails after all attempts.
#[track_caller]
pub fn remove_managed_temp_root(path: &Path) -> io::Result<()> {
    remove_managed_dir(path, Location::caller(), |path| fs::remove_dir_all(path))
}

/// Removes a directory tree with readonly-bit clearing and bounded retries.
///
/// A tree a Windows process still holds (a step child whose working directory is
/// the sandbox, or a handle the kernel has not released yet after the child
/// exits) fails removal with a sharing violation. The previous 240 ms budget was
/// too short for that on loaded CI, so the tree survived and the janitor gate
/// reported it as a leftover. The budget stays bounded under 3 s: the retry is
/// there to wait for a handle to drain, not to wait for an unrelated live
/// process.
///
/// # Errors
///
/// Returns the last [`io::Error`] when removal fails after all attempts. The
/// error message names the attempts made and the time spent so a survivor can
/// be diagnosed from the log alone.
pub fn remove_dir_all_with_retry(path: &Path) -> io::Result<()> {
    remove_dir_all_with_retry_using(path, |path| fs::remove_dir_all(path))
}

/// [`remove_dir_all_with_retry`] over an injectable removal.
///
/// The retry policy is the subject of its regression tests, and the Windows
/// transient it waits for (a delete-pending child) cannot be staged on every
/// host, so tests inject the removal instead of the clock.
fn remove_dir_all_with_retry_using(
    path: &Path,
    mut remove: impl FnMut(&Path) -> io::Result<()>,
) -> io::Result<()> {
    const ATTEMPTS: usize = REMOVE_DIR_ALL_ATTEMPTS;
    const BACKOFF_MS: u64 = REMOVE_DIR_ALL_BACKOFF_MS;

    if !path.exists() {
        return Ok(());
    }

    let mut last_error: Option<io::Error> = None;
    let start = Instant::now();
    let mut attempts = 0usize;

    for attempt in 0..ATTEMPTS {
        attempts = attempt + 1;
        match remove(path) {
            Ok(()) => return Ok(()),
            Err(error) => {
                if !path.exists() {
                    return Ok(());
                }
                let retryable = is_retryable_os_error(&error);
                last_error = Some(error);
                if !retryable || attempt + 1 == ATTEMPTS {
                    break;
                }
                clear_readonly_bits_recursively(path);
                thread::sleep(Duration::from_millis(BACKOFF_MS));
            }
        }
    }

    match last_error {
        Some(error) => {
            // The measured time can only exceed the configured budget by the
            // removal work itself, but saturate rather than wrap if it does.
            let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
            Err(io::Error::other(RemovalFailed { attempts, elapsed_ms, source: error }))
        }
        None => Ok(()),
    }
}

/// Returns true for OS errors where a bounded retry may succeed.
///
/// `remove_dir_all` on Unix can transiently fail with `EBUSY`, `EPERM`, or
/// `EACCES` when a lingering background task still holds a handle into the
/// tree (e.g. a spawned maintenance task racing test teardown); retrying
/// after a bounded backoff clears those. On Windows the classic transient is
/// `ERROR_SHARING_VIOLATION` (raw code 32). macOS raw 32 is `EPIPE`, which
/// `remove_dir_all` never produces, so it is deliberately NOT retryable on
/// Unix — classifying it so would mask a real failure.
///
/// [`io::ErrorKind::DirectoryNotEmpty`] is retryable too: on Windows a child
/// that was just unlinked keeps its name until the last handle closes, so
/// removing the parent answers `ERROR_DIR_NOT_EMPTY` during that window. The
/// error means "not finished yet", never "this can never work", and the retry
/// is bounded like every other one.
fn is_retryable_os_error(error: &io::Error) -> bool {
    if matches!(error.kind(), io::ErrorKind::PermissionDenied | io::ErrorKind::DirectoryNotEmpty) {
        return true;
    }
    let Some(code) = error.raw_os_error() else {
        return false;
    };
    #[cfg(unix)]
    {
        // POSIX errno values shared by macOS and Linux.
        const EBUSY: i32 = 16;
        const EPERM: i32 = 1;
        const EACCES: i32 = 13;
        code == EBUSY || code == EPERM || code == EACCES
    }
    #[cfg(windows)]
    {
        // ERROR_SHARING_VIOLATION.
        code == 32
    }
}

#[expect(
    clippy::permissions_set_readonly_false,
    reason = "cleanup retries must clear readonly flags on output trees so repeated demo runs can remove prior trees"
)]
fn clear_readonly_bits_recursively(path: &Path) {
    if !path.exists() {
        return;
    }

    let mut stack = vec![path.to_path_buf()];
    while let Some(next) = stack.pop() {
        if let Ok(metadata) = fs::metadata(&next) {
            let mut permissions = metadata.permissions();
            if permissions.readonly() {
                permissions.set_readonly(false);
                let _ = fs::set_permissions(&next, permissions);
            }
        }

        if next.is_dir()
            && let Ok(entries) = fs::read_dir(&next)
        {
            for entry in entries.flatten() {
                stack.push(entry.path());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn output_dir_uses_role_prefix() {
        let dir = output_dir().expect("output dir");
        let name = dir.path().file_name().and_then(|n| n.to_str()).expect("file name");
        assert!(name.starts_with(&format!("{MEDIAPM_TEMP_PREFIX}output-")));
        assert!(is_managed_path(dir.path()));
    }

    #[test]
    fn cache_dir_uses_role_prefix() {
        let dir = cache_dir().expect("cache dir");
        let name = dir.path().file_name().and_then(|n| n.to_str()).expect("file name");
        assert!(name.starts_with(MEDIAPM_TEMP_PREFIX));
    }

    /// A cache root leaves nothing behind, readonly contents included.
    ///
    /// The tree a cache owns is exactly the one a background writer can still
    /// have a handle inside, so its removal must take the retrying route rather
    /// than one `remove_dir_all` attempt whose failure nobody reads.
    #[test]
    fn cache_dir_removes_readonly_contents_on_drop() {
        let dir = cache_dir().expect("cache dir");
        let path = dir.path().to_path_buf();
        let nested = path.join("store").join("blobs");
        fs::create_dir_all(&nested).expect("nested store");
        let blob = nested.join("object");
        fs::write(&blob, b"payload").expect("write a blob");
        let mut permissions = fs::metadata(&blob).expect("blob metadata").permissions();
        permissions.set_readonly(true);
        fs::set_permissions(&blob, permissions).expect("mark the blob readonly");

        drop(dir);

        assert!(!path.exists(), "a managed cache dir must remove its whole tree on drop");
    }

    /// An output root leaves nothing behind, readonly contents included.
    ///
    /// The tree an output root owns usually holds a CAS store, whose blobs
    /// are committed read-only, so the readonly clearing [`output_dir`] names
    /// as its first reason has to be what removes them: one `remove_dir_all`
    /// attempt leaves the tree on Windows.
    #[test]
    fn output_dir_removes_readonly_contents_on_drop() {
        let dir = output_dir().expect("output dir");
        let path = dir.path().to_path_buf();
        let nested = path.join("store").join("blobs");
        fs::create_dir_all(&nested).expect("nested store");
        let blob = nested.join("object");
        fs::write(&blob, b"payload").expect("write a blob");
        let mut permissions = fs::metadata(&blob).expect("blob metadata").permissions();
        permissions.set_readonly(true);
        fs::set_permissions(&blob, permissions).expect("mark the blob readonly");

        drop(dir);

        assert!(!path.exists(), "a managed output dir must remove its whole tree on drop");
    }

    #[test]
    fn runtime_dir_for_workspace_is_stable_and_prefixed() {
        let root = PathBuf::from("/tmp/mediapm-workspace-fixture");
        let first = runtime_dir_for_workspace(&root);
        let second = runtime_dir_for_workspace(&root);
        assert_eq!(first, second);
        let name = first.file_name().and_then(|n| n.to_str()).expect("file name");
        assert!(name.starts_with(MEDIAPM_TEMP_PREFIX));
    }

    #[test]
    fn is_managed_path_rejects_unrelated_temp_children() {
        let unrelated = PathBuf::from("/tmp/.tmpUnrelated");
        assert!(!is_managed_path(&unrelated));
    }

    /// Serializes the tests that write the shared survivor log.
    ///
    /// The log lives in the process temp dir, so a test that stages a survivor
    /// and then removes its record must not interleave with another one in
    /// this binary.
    fn survivor_log_guard() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A root that survives removal is recorded in the process temp log.
    ///
    /// The failure is injected through the same removal seam the retry tests
    /// use: a real `remove_dir_all` failure (a held handle) cannot be staged
    /// on every host. The record goes to the shared log the janitor gate
    /// reads, so the test removes it again before asserting.
    #[test]
    fn a_surviving_temp_root_is_recorded_in_the_temp_log() {
        let _guard = survivor_log_guard();
        let root = output_dir().expect("output dir");
        let survivor = root.path().join(format!("{MEDIAPM_TEMP_PREFIX}output-nested"));
        fs::create_dir(&survivor).expect("nested root");
        let created_at = Location::caller();

        let error = remove_managed_dir(&survivor, created_at, |_| {
            Err(io::Error::other("injected removal failure"))
        })
        .expect_err("the injected removal failure must be returned");

        assert!(survivor.exists(), "the injected removal must leave the root in place");
        assert!(error.to_string().contains("injected removal failure"));
        let log = fs::read_to_string(std::env::temp_dir().join(TEMP_SURVIVORS_LOG_FILE_NAME))
            .expect("survivor log in the process temp dir");
        remove_survivor_log_entry(&survivor);
        assert!(log.contains(&format!("path={} ", survivor.display())), "log: {log}");
        assert!(log.contains(&format!("created_at={}:", created_at.file())), "log: {log}");
        assert!(log.contains(&format!("pid={}", std::process::id())), "log: {log}");
        assert!(log.contains("thread="), "log: {log}");
    }

    #[test]
    fn remove_retry_classifies_permission_denied() {
        assert!(is_retryable_os_error(&io::Error::from(io::ErrorKind::PermissionDenied)));
    }

    /// A delete-pending child leaves the parent non-empty, which is transient.
    #[test]
    fn remove_retry_classifies_directory_not_empty() {
        assert!(
            is_retryable_os_error(&io::Error::from(io::ErrorKind::DirectoryNotEmpty)),
            "a directory that still holds a delete-pending child must be retried"
        );
    }

    /// A transient "directory not empty" must be retried, not reported.
    ///
    /// This is the reported CI leftover's shape: an output root holding
    /// `tmp/sandbox`, the conductor runtime tmp tree under a step sandbox.
    /// Windows keeps a deleted child's name until the last handle closes, so
    /// removing the parent answers `ERROR_DIR_NOT_EMPTY` for a while after the
    /// child was unlinked; treating that as permanent abandoned the tree on the
    /// first attempt. The window needs Windows handle semantics, so the removal
    /// is injected: it answers the transient for the first attempts and then
    /// removes for real.
    #[test]
    fn a_transient_not_empty_is_retried_until_the_tree_is_gone() {
        let root = output_dir().expect("output dir");
        let output_root = root.path().to_path_buf();
        let sandbox = output_root.join("tmp").join("sandbox");
        fs::create_dir_all(&sandbox).expect("create the reported leftover shape");
        fs::write(sandbox.join("payload"), b"payload").expect("write a sandbox file");

        let attempts = std::cell::Cell::new(0_u32);
        remove_dir_all_with_retry_using(&output_root, |path| {
            let attempt = attempts.get();
            attempts.set(attempt + 1);
            if attempt < 3 {
                return Err(io::Error::from(io::ErrorKind::DirectoryNotEmpty));
            }
            fs::remove_dir_all(path)
        })
        .expect("the retry must outwait the delete-pending window");

        assert!(!output_root.exists(), "the output root must be gone, not just its children");
        assert_eq!(attempts.get(), 4, "three transient failures then one real removal");
    }

    #[cfg(unix)]
    #[test]
    fn remove_retry_classifies_unix_transient_errors() {
        // EBUSY / EPERM / EACCES are transient remove_dir_all failures on
        // macOS and Linux (lingering handles racing teardown).
        for code in [16, 1, 13] {
            assert!(
                is_retryable_os_error(&io::Error::from_raw_os_error(code)),
                "raw OS error {code} must be classified retryable"
            );
        }
        // macOS raw 32 is EPIPE; remove_dir_all never produces it, so it
        // must NOT be retryable (retrying would mask a real failure).
        assert!(!is_retryable_os_error(&io::Error::from_raw_os_error(32)));
    }

    #[cfg(windows)]
    #[test]
    fn remove_retry_classifies_sharing_violation() {
        assert!(is_retryable_os_error(&io::Error::from_raw_os_error(32)));
    }

    /// A transient sharing-violation hold must not outlive the retry budget.
    ///
    /// This is the regression for the surviving sandbox writer: a step child (or
    /// a Windows handle released after it exits) holds a sandbox cwd long enough
    /// that the old 6-attempt/40 ms budget gave up and left
    /// `{conductor_tmp_dir}/sandbox` behind for the janitor. The hold here is a
    /// parent-directory permission denial restored from another thread, which
    /// produces the same retryable `PermissionDenied` shape on Unix; the fix is
    /// the longer bounded budget, not an unbounded retry.
    #[cfg(unix)]
    #[test]
    fn regression_surviving_sandbox_writer_outlasts_transient_handle_lock() {
        let root = output_dir().expect("output dir");
        let parent = root.path().join("locked-parent");
        let victim = parent.join("sandbox");
        fs::create_dir_all(victim.join("nested")).expect("create the victim tree");
        fs::write(victim.join("nested").join("payload"), b"payload").expect("write payload");

        let mut parent_permissions = fs::metadata(&parent).expect("parent metadata").permissions();
        parent_permissions.set_readonly(true);
        fs::set_permissions(&parent, parent_permissions).expect("lock the parent");

        let unlock_parent = parent.clone();
        let unlocker = std::thread::spawn(move || {
            use std::os::unix::fs::PermissionsExt;
            std::thread::sleep(std::time::Duration::from_millis(500));
            let permissions = std::fs::Permissions::from_mode(0o755);
            fs::set_permissions(&unlock_parent, permissions).expect("unlock the parent");
        });

        remove_dir_all_with_retry(&victim).expect("retry budget must outwait the transient hold");
        unlocker.join().expect("unlocker thread");

        assert!(!victim.exists(), "the victim tree must be gone after the retry succeeds");
    }

    /// I14: the configured retry budget stays under 3 s. This pins the
    /// configured total, not wall-clock, so the worst case is bounded without
    /// a timing-flaky measurement.
    #[test]
    fn remove_retry_budget_stays_under_three_seconds() {
        const { assert!(REMOVE_DIR_ALL_BUDGET_MS < 3_000) };
        assert_eq!(REMOVE_DIR_ALL_BUDGET_MS, 2_900);
    }

    /// I13: the removal-failure wrapper preserves an injected platform-independent
    /// `io::Error` through the source chain. The error is injected, not derived
    /// from a unix errno, so this pins the error path on Windows CI too.
    #[test]
    fn removal_failure_preserves_injected_error_through_source_chain() {
        let injected = io::Error::new(io::ErrorKind::PermissionDenied, "injected removal error");
        let wrapped =
            io::Error::other(RemovalFailed { attempts: 3, elapsed_ms: 200, source: injected });

        let expected = "after 3 attempts over 200ms";
        let message = wrapped.to_string();
        assert!(
            message.contains(expected),
            "message must name the attempts and the time: {message}"
        );
        assert!(
            message.contains("injected removal error"),
            "message must include the injected source: {message}"
        );

        let source = std::error::Error::source(&wrapped)
            .expect("the removal failure must preserve the injected error as its source");
        let inner = source
            .downcast_ref::<io::Error>()
            .expect("the preserved source must be the underlying io::Error");
        assert_eq!(inner.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(inner.to_string(), "injected removal error");
    }

    /// The failure message reports the attempts actually made and the time
    /// actually spent, not the configured maximum.
    ///
    /// Two retryable failures force two backoffs, then a non-retryable one
    /// stops the loop, so the wrapper must say three attempts and at least the
    /// two 100 ms sleeps it waited.
    #[test]
    fn removal_failure_reports_the_attempts_made_and_the_time_spent() {
        let root = output_dir().expect("output dir");
        let mut calls = 0usize;
        let error = remove_dir_all_with_retry_using(root.path(), |_| {
            calls += 1;
            match calls {
                1 | 2 => Err(io::Error::from(io::ErrorKind::PermissionDenied)),
                _ => Err(io::Error::new(io::ErrorKind::InvalidInput, "final failure")),
            }
        })
        .expect_err("the injected removal never succeeds");

        let message = error.to_string();
        let prefix = "after 3 attempts over ";
        let start = message.find(prefix).expect("message names the attempts") + prefix.len();
        let end = message[start..].find("ms)").expect("message names the elapsed time") + start;
        let elapsed_ms: u64 = message[start..end].parse().expect("elapsed time is a number");
        assert!(elapsed_ms >= 200, "two backoffs must be measured, got {elapsed_ms}ms");
        assert!(
            elapsed_ms < 2_900,
            "measured time stays under the configured budget: {elapsed_ms}ms"
        );
    }

    /// A removal that fails keeps the underlying OS error.
    ///
    /// The formatted message names the attempts actually made and the time
    /// spent, but callers and diagnostics still need the original error, its
    /// kind, and its `raw_os_error()` through the source chain. A regular file
    /// where a directory belongs is the portable failure: every platform
    /// refuses that removal with its own OS error, so the chain is pinned on
    /// Windows CI too, where a locked Unix parent cannot be staged.
    #[test]
    fn removal_failure_keeps_the_underlying_os_error() {
        let root = output_dir().expect("output dir");
        let not_a_directory = root.path().join("regular-file");
        fs::write(&not_a_directory, b"payload").expect("write the stand-in for a directory");

        let error = remove_dir_all_with_retry(&not_a_directory)
            .expect_err("a regular file cannot be removed as a directory");

        let message = error.to_string();
        // A regular file is refused on the first attempt, so the message must
        // report one attempt rather than the configured maximum.
        assert!(
            message.contains("after 1 attempt over "),
            "message must name the attempt actually made: {message}"
        );
        let source = std::error::Error::source(&error)
            .expect("the removal failure must preserve the underlying error as its source");
        let inner = source
            .downcast_ref::<io::Error>()
            .expect("the preserved source must be the underlying io::Error");
        assert!(
            inner.raw_os_error().is_some(),
            "the underlying OS error code must remain reachable through the source chain: {inner:?}"
        );
        #[cfg(unix)]
        assert_eq!(
            inner.kind(),
            io::ErrorKind::NotADirectory,
            "the file stands where a directory belongs, so the OS answers ENOTDIR: {inner:?}"
        );
    }

    /// Collects every `mediapm-*` glob stem (trailing `*`) from a janitor
    /// script. The only glob form is `mediapm-*`, so each occurrence of
    /// `mediapm-` immediately followed by `*` contributes the stem
    /// `mediapm-`. Path mentions (e.g. `src/mediapm-utils/src/temp.rs`
    /// comments) have no trailing `*` and are excluded.
    fn mediapm_glob_stems(script: &str) -> BTreeSet<&str> {
        let mut stems = BTreeSet::new();
        let mut offset = 0;
        while let Some(relative) = script[offset..].find("mediapm-") {
            let start = offset + relative;
            let after = start + "mediapm-".len();
            if script[after..].starts_with('*') {
                stems.insert(&script[start..after]);
            }
            offset = after;
        }
        stems
    }

    #[test]
    fn janitor_glob_stems_match_prefix_contract() {
        // The janitor scripts cannot import the Rust constant, so they
        // hardcode the `mediapm-*` glob; this test pins it to the single
        // source of truth (`temp.rs`) so the glob set drifting from
        // `mediapm-` in either janitor fails the suite.
        let bash = include_str!("../../../scripts/clean-mediapm-temp.sh");
        let powershell = include_str!("../../../scripts/clean-mediapm-temp.ps1");
        let expected = BTreeSet::from([MEDIAPM_TEMP_PREFIX]);
        assert_eq!(
            mediapm_glob_stems(bash),
            expected,
            "bash janitor glob set must match the temp.rs prefix contract"
        );
        assert_eq!(
            mediapm_glob_stems(powershell),
            expected,
            "PowerShell janitor glob set must match the temp.rs prefix contract"
        );
    }

    /// Tells a test process to run the child branch instead of the harness
    /// branch. libtest captures a test's stderr without exposing it to the
    /// test, so a spawned copy of the binary is the only way to read it.
    const CHILD_MODE_ENV: &str = "MEDIAPM_TEMP_DROP_CHILD_MODE";
    #[cfg(any(target_os = "macos", windows))]
    const SURVIVING_CHILD: &str = "surviving";
    const CLEAN_CHILD: &str = "clean";
    #[cfg(any(target_os = "macos", windows))]
    const HELD_FILE: &str = "held-by-test";

    /// Spawns this test binary in one child mode with its output piped back.
    fn spawn_drop_child(test_name: &str, mode: &str) -> std::process::Output {
        std::process::Command::new(std::env::current_exe().expect("test executable"))
            .arg("--exact")
            .arg(format!("temp::tests::{test_name}"))
            .arg("--nocapture")
            .env(CHILD_MODE_ENV, mode)
            .output()
            .expect("spawn drop-test child")
    }

    /// Reads a `KEY=value` line written by the child to its stdout.
    fn child_value<'a>(stdout: &'a str, key: &str) -> &'a str {
        stdout
            .lines()
            .find_map(|line| line.strip_prefix(&format!("{key}=")))
            .unwrap_or_else(|| panic!("child did not report {key}: {stdout}"))
    }

    /// Keeps a file inside the root unremovable for the drop under test.
    ///
    /// An open descriptor alone does not stop `unlink` on macOS, so the
    /// fixture also sets `uchg` (`man 1 chflags`); the kernel then refuses
    /// removal with `EPERM` for as long as the flag is set.
    #[cfg(target_os = "macos")]
    struct HeldFile {
        path: PathBuf,
        _file: fs::File,
    }

    #[cfg(target_os = "macos")]
    fn hold_file(root: &Path) -> HeldFile {
        let path = root.join(HELD_FILE);
        fs::write(&path, b"held").expect("write held file");
        let file = fs::File::open(&path).expect("open held file");
        let status = std::process::Command::new("chflags")
            .arg("uchg")
            .arg(&path)
            .status()
            .expect("set uchg on held file");
        assert!(status.success(), "chflags uchg must succeed");
        HeldFile { path, _file: file }
    }

    #[cfg(target_os = "macos")]
    impl Drop for HeldFile {
        fn drop(&mut self) {
            let status = std::process::Command::new("chflags")
                .arg("nouchg")
                .arg(&self.path)
                .status()
                .expect("clear uchg on held file");
            assert!(status.success(), "chflags nouchg must succeed");
        }
    }

    /// Holds a Windows file handle that blocks deletion until it closes.
    #[cfg(windows)]
    struct HeldFile {
        _file: fs::File,
    }

    #[cfg(windows)]
    fn hold_file(root: &Path) -> HeldFile {
        use std::os::windows::fs::OpenOptionsExt;

        let path = root.join(HELD_FILE);
        fs::write(&path, b"held").expect("write held file");
        let file = fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&path)
            .expect("open held file without delete sharing");
        HeldFile { _file: file }
    }

    /// Clears the fixture's OS-level block so the leaked root can be removed.
    #[cfg(any(target_os = "macos", windows))]
    fn cleanup_surviving_root(path: &Path) {
        #[cfg(target_os = "macos")]
        {
            let status = std::process::Command::new("chflags")
                .arg("nouchg")
                .arg(path.join(HELD_FILE))
                .status()
                .expect("clear uchg for cleanup");
            assert!(status.success(), "cleanup must clear uchg");
        }
        fs::remove_dir_all(path).expect("remove surviving test root");
        remove_survivor_log_entry(path);
    }

    /// Whether the survivor log in the process temp dir holds a record for it.
    ///
    /// Path-specific rather than "the log exists", so an entry another test
    /// or process left in the shared temp log cannot make a clean drop look
    /// like a survivor.
    fn survivor_log_records(root: &Path) -> bool {
        let Ok(contents) =
            fs::read_to_string(std::env::temp_dir().join(TEMP_SURVIVORS_LOG_FILE_NAME))
        else {
            return false;
        };
        contents.contains(&format!("path={} ", root.display()))
    }

    /// Drops this test's record from the survivor log in the process temp dir.
    ///
    /// The deliberate survivor's root is removed by the caller, so its record
    /// would otherwise be a stale entry the janitor gate reprints on a later
    /// failure and misreads as a fresh leak.
    fn remove_survivor_log_entry(root: &Path) {
        let log_path = std::env::temp_dir().join(TEMP_SURVIVORS_LOG_FILE_NAME);
        let Ok(contents) = fs::read_to_string(&log_path) else { return };
        let marker = format!("path={} ", root.display());
        let mut kept = String::new();
        for line in contents.lines().filter(|line| !line.starts_with(&marker)) {
            kept.push_str(line);
            kept.push('\n');
        }
        if kept.is_empty() {
            let _ = fs::remove_file(&log_path);
        } else if let Err(error) = fs::write(&log_path, kept) {
            eprintln!("failed to rewrite the survivor log {}: {error}", log_path.display());
        }
    }

    /// Child branch: drop a root whose removal fails while a file is held.
    #[cfg(any(target_os = "macos", windows))]
    fn run_surviving_root_child() {
        let creation_line = line!() + 1;
        let dir = output_dir().expect("output dir"); // creation site under test
        let path = dir.path().to_path_buf();
        let held = hold_file(&path);
        let last_error = fs::remove_dir_all(&path).expect_err("removal must fail while held");
        println!("PATH={}", path.display());
        println!("ERROR={last_error}");
        println!("CREATION={}:{}", file!(), creation_line);
        drop(dir);
        drop(held);
    }

    /// A root that survives removal reports path, creation site, and error once.
    ///
    /// The break this catches: `ManagedTempDir::drop` discarding the removal
    /// error, leaving CI unable to name the owner of a leaked temp root.
    #[cfg(any(target_os = "macos", windows))]
    #[test]
    fn drop_reports_surviving_root_in_one_line() {
        if std::env::var(CHILD_MODE_ENV).as_deref() == Ok(SURVIVING_CHILD) {
            run_surviving_root_child();
            return;
        }

        let output = spawn_drop_child("drop_reports_surviving_root_in_one_line", SURVIVING_CHILD);
        let _guard = survivor_log_guard();
        assert!(
            output.status.success(),
            "child failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).expect("utf8 child stdout");
        let path = child_value(&stdout, "PATH");
        let root_survived = Path::new(path).exists();
        // Clean up before asserting: a failing attribution check must not
        // leave this deliberately surviving root for the janitor.
        cleanup_surviving_root(Path::new(path));

        let last_error = child_value(&stdout, "ERROR");
        let creation_site = child_value(&stdout, "CREATION");
        let stderr = String::from_utf8(output.stderr).expect("utf8 child stderr");
        let lines: Vec<&str> = stderr.lines().collect();
        assert_eq!(lines.len(), 1, "attribution must be one line: {stderr:?}");
        assert!(lines[0].contains(path), "line must name the root: {stderr:?}");
        assert!(lines[0].contains(creation_site), "line must name the creation site: {stderr:?}");
        assert!(lines[0].contains(last_error), "line must name the last removal error: {stderr:?}");
        assert!(root_survived, "the root must actually survive");
    }

    /// Child branch for the quiet-root case: drop a normally removable root.
    fn run_clean_root_child() {
        let dir = output_dir().expect("output dir");
        let path = dir.path().to_path_buf();
        drop(dir);
        println!("PATH={}", path.display());
        println!("RECORDED={}", survivor_log_records(&path));
    }

    /// A root that removes cleanly writes nothing to stderr, leaves nothing,
    /// and records nothing in the survivor log.
    ///
    /// The break this catches: an attribution line emitted on the success path,
    /// which would make the janitor's stderr gate unusable, or a survivor
    /// record written for a root that was removed, which would make the log
    /// name a leak that does not exist.
    #[test]
    fn drop_clean_root_is_silent() {
        if std::env::var(CHILD_MODE_ENV).as_deref() == Ok(CLEAN_CHILD) {
            run_clean_root_child();
            return;
        }

        let output = spawn_drop_child("drop_clean_root_is_silent", CLEAN_CHILD);
        assert!(
            output.status.success(),
            "child failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).expect("utf8 child stdout");
        let path = child_value(&stdout, "PATH");
        let stderr = String::from_utf8(output.stderr).expect("utf8 child stderr");
        assert!(stderr.is_empty(), "clean drop must not write stderr: {stderr:?}");
        assert!(!Path::new(path).exists(), "clean drop must leave no root");
        assert_eq!(child_value(&stdout, "RECORDED"), "false", "a removed root is no survivor");
    }

    /// The public removal entry point records a survivor like `Drop` does.
    ///
    /// The conductor removes its runtime tmp root outside [`ManagedTempDir`],
    /// so this helper is the only thing standing between that failure and an
    /// empty survivor log. A regular file where a directory belongs is the
    /// portable removal failure (every platform refuses it), so the record is
    /// asserted on Windows CI too.
    #[test]
    fn a_failed_root_removal_is_recorded_by_the_public_helper() {
        let _guard = survivor_log_guard();
        let root = output_dir().expect("output dir");
        let not_a_directory = root.path().join("regular-file");
        fs::write(&not_a_directory, b"payload").expect("write the stand-in for a root");

        remove_managed_temp_root(&not_a_directory)
            .expect_err("a regular file cannot be removed as a directory");

        let log = fs::read_to_string(std::env::temp_dir().join(TEMP_SURVIVORS_LOG_FILE_NAME))
            .expect("survivor log in the process temp dir");
        remove_survivor_log_entry(&not_a_directory);
        assert!(
            log.contains(&format!("path={} ", not_a_directory.display())),
            "the survivor log must name the root: {log}"
        );
        assert!(log.contains("created_at="), "the record must name the removal site: {log}");
    }
}

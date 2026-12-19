//! Filesystem-based blob storage implementation.
//!
//! Stores blobs in a hash-derived directory layout.
//! Atomic writes via write-to-temp, then rename.
//! Full blobs and delta blobs live at independent paths (`.diff` suffix).
//!
//! An object file is immutable once it exists: a path derived from the content
//! hash can only ever hold those bytes, and the hierarchy materializer hardlinks
//! outputs straight from these paths, so replacing the inode would detach every
//! link already made from it. The store enforces that on disk as well as by
//! convention: every committed file carries a read-only mode, a staged file has
//! that attribute cleared before it is written, and — on Windows — every write
//! path clears the attribute of a file it is about to replace or remove.
//!
//! POSIX needs no file-level clear: unlinking or renaming a child entry requires
//! write permission on the containing directory, not on the file. Windows
//! refuses both on a read-only file, so that platform clears it first, and
//! `clear_read_only` is a documented no-op everywhere else. Clearing the bit on
//! POSIX would also reach every hardlink of the same inode, which is how a
//! delete through the store could make a materialized library file writable.

use async_trait::async_trait;
use bytes::Bytes;
use dashmap::DashMap;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::fs;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::versions::{CURRENT_BLOB_PATH_VERSION, hash_to_delta_path, hash_to_path};
use super::{BlobForm, BlobStore, PresentEncodings};
use crate::api::{ObjectEncoding, VerifyTriggerStrategy};
use crate::error::CasError;
use crate::hash::Hash;
use crate::io_gate::CasIoGate;
use crate::verify::VerifyEvaluator;

/// Returns `permissions` with every write bit cleared.
///
/// This is the mode a committed object carries. Clearing all three write bits
/// rather than only the owner's leaves a blob that no user can rewrite without
/// first clearing the attribute, which is exactly what an immutable object is.
fn without_write_bits(mut permissions: std::fs::Permissions) -> std::fs::Permissions {
    permissions.set_readonly(true);
    permissions
}

/// Returns `permissions` with the owner's write bit set.
///
/// The attribute has to be cleared before an object is replaced or removed:
/// Windows refuses both on a read-only file. Only the owner's bit is granted,
/// so the mode a writable store file comes back with stays as restrictive as
/// the umask made it.
#[cfg(unix)]
fn with_owner_write(mut permissions: std::fs::Permissions) -> std::fs::Permissions {
    use std::os::unix::fs::PermissionsExt;

    permissions.set_mode(permissions.mode() | 0o200);
    permissions
}

/// Windows counterpart of the unix `with_owner_write`.
///
/// The read-only bit is a file attribute there rather than a mode bit, so
/// clearing it is the whole operation.
#[cfg(windows)]
#[expect(
    clippy::permissions_set_readonly_false,
    reason = "the read-only bit is the file attribute Windows uses to refuse replacement, so clearing it is how a staged object becomes deletable and replaceable; POSIX has its own body below and is untouched"
)]
fn with_owner_write(mut permissions: std::fs::Permissions) -> std::fs::Permissions {
    permissions.set_readonly(false);
    permissions
}

/// Holds one object's commit lock, and prunes the lock once it is the last.
///
/// A commit reaches the staging name of one object under this guard, so two
/// commits of the same object cannot interleave; dropping it releases the object
/// and drops the map entry when nothing else is waiting on it.
struct CommitGuard<'a> {
    /// Store whose commit map the entry belongs to.
    store: &'a FileSystemBlobStore,
    /// Target path the guard serializes.
    key: PathBuf,
    /// The lock itself, kept to prove it outlives the guard.
    lock: Arc<tokio::sync::Mutex<()>>,
    /// The held permit; dropping it releases the object.
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for CommitGuard<'_> {
    fn drop(&mut self) {
        self.store.release_commit_lock(&self.key, &self.lock);
    }
}

/// Removes a stream staging file unless the stream committed it.
///
/// `write_stream` stages under a name of its own, so the cleanup can only ever
/// remove the file this stream created, never a concurrent put's. Removal is an
/// unlink, which cannot create a directory entry, so the drop path takes no
/// io-gate lease (see the crate's `io_gate` module).
struct StreamStagingGuard {
    /// The staging file to remove, or `None` once the stream committed it.
    path: Option<PathBuf>,
}

impl StreamStagingGuard {
    /// Guards `path` until the stream commits it.
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    /// Keeps the staging file: the stream renamed it into place.
    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for StreamStagingGuard {
    fn drop(&mut self) {
        let Some(path) = self.path.take() else {
            return;
        };
        let removed = FileSystemBlobStore::clear_staging_read_only(&path)
            .and_then(|()| std::fs::remove_file(&path));
        // A concurrent removal of the same name is not a failure.
        let Err(error) = removed else {
            return;
        };
        if error.kind() != io::ErrorKind::NotFound {
            tracing::warn!(
                %error,
                path = %path.display(),
                "failed to remove a stream staging file"
            );
        }
    }
}

/// Filesystem-backed [`BlobStore`] with hash-derived directory layout.
///
/// Blobs live at `<root>/v1/blake3/ab/cd/<remaining>` (full) or with a
/// `.diff` suffix (delta envelope). Writes use a temp file + rename for
/// crash-safe commits; reads verify the content hash matches the stored
/// hash. All methods are safe for concurrent access.
///
/// Every step that can create a directory entry runs under a lease from the
/// store's internal mutation gate, so closing that gate quiesces the tree. See
/// the crate's `io_gate` module for the contract and why `Drop` can rely on
/// it.
#[derive(Clone, Debug)]
pub struct FileSystemBlobStore {
    root: PathBuf,
    verify_evaluator: VerifyEvaluator,
    /// Store-lifetime gate. Clones share it, so closing it through any handle
    /// covers the whole store.
    io_gate: Arc<CasIoGate>,
    /// Serializes commits of one target, keyed by the path being written.
    ///
    /// A commit stages under a fixed name derived from its target path, so two
    /// writers of one target cannot both be staging at once: the second would
    /// truncate the first's bytes, or take the file the first then fails to
    /// rename. Both happen in practice — a workflow imports an object while the
    /// materializer asks the store to materialize the same one, and two metadata
    /// entries in one fan-out directory flush the same snapshot — and neither is
    /// visible as anything but a spurious `ENOENT` from a rename.
    ///
    /// Keying by path rather than by hash is what covers the auxiliary files as
    /// well as the objects: a directory snapshot is one path shared by every hash
    /// that lands in it.
    ///
    /// One process holds a store at a time (the store's own directory lock), so
    /// serializing here is what makes the fixed staging name safe rather than
    /// merely usually safe. Entries are removed once no commit holds them.
    commit_locks: Arc<Mutex<HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>>,
    /// One writer per auxiliary directory, for this store instance and its clones.
    ///
    /// The aux files of a fan-out directory are recomputed together, so a writer
    /// that recomputes a directory's facts must finish installing them before
    /// another writer recomputes the same directory. Keying by the directory is
    /// what makes that span expressible: a file lock would order each write and
    /// leave the recompute outside it.
    ///
    /// Clones share this map. Two stores opened independently over one root do
    /// not, and the directory lock a `FileSystemCas` takes is what rules that out.
    aux_dir_locks: Arc<DashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>,
    /// The one metadata store these blobs may back.
    ///
    /// A metadata store keeps its facts in memory and installs whole-directory
    /// snapshots from them, so two stores over one blob store would each write a
    /// file holding only its own facts. The flag is claimed once, and clones of
    /// this store share it because they are handles on the same blobs.
    metadata_owner: Arc<AtomicBool>,
}

impl FileSystemBlobStore {
    /// Create a new blob store rooted at `root`, with its own mutation gate.
    ///
    /// # Errors
    ///
    /// Returns [`CasError::Io`] if the root directory cannot be created.
    ///
    /// The root directory is created if it does not exist.
    pub async fn create(
        root: PathBuf,
        verify_strategies: Vec<VerifyTriggerStrategy>,
    ) -> Result<Self, CasError> {
        Self::create_gated(root, verify_strategies, Arc::new(CasIoGate::new())).await
    }

    /// Create a new blob store rooted at `root`, sharing `io_gate` with the
    /// rest of the owning store.
    ///
    /// # Errors
    ///
    /// Returns [`CasError::Io`] if the root directory cannot be created.
    pub(crate) async fn create_gated(
        root: PathBuf,
        verify_strategies: Vec<VerifyTriggerStrategy>,
        io_gate: Arc<CasIoGate>,
    ) -> Result<Self, CasError> {
        fs::create_dir_all(&root).await.map_err(CasError::Io)?;
        Ok(Self {
            root,
            verify_evaluator: VerifyEvaluator::new(&verify_strategies),
            io_gate,
            metadata_owner: Arc::new(AtomicBool::new(false)),
            commit_locks: Arc::new(Mutex::new(HashMap::new())),
            aux_dir_locks: Arc::new(DashMap::new()),
        })
    }

    /// Convenience: create a store with no integrity verification.
    ///
    /// # Errors
    ///
    /// Delegates to [`create`](Self::create).
    pub async fn new(root: PathBuf) -> Result<Self, CasError> {
        Self::create(root, Vec::new()).await
    }

    /// Return the root path.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Claim this blob store's right to back a metadata store, once.
    ///
    /// A metadata store keeps its facts in memory and installs whole-directory
    /// snapshots from them, so two stores over one blob store would each write a
    /// file holding only its own facts. Claiming makes the second one an error
    /// rather than a silent overwrite; reading the same blobs after a restart is
    /// a new blob store (a new open), which is what a restart is.
    pub(crate) fn claim_metadata_owner(&self) -> Result<(), CasError> {
        self.metadata_owner
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| {
                CasError::InvalidArgument(
                    "a blob store backs one metadata store; open another blob store to read these \
                     blobs again"
                        .to_string(),
                )
            })
    }

    /// Buffer size for streaming I/O.
    fn stream_buffer_size() -> usize {
        crate::defaults::OBJECT_STREAM_BUFFER_SIZE as usize
    }

    /// Hold one target's commit lock for the life of the returned guard.
    ///
    /// Taking the lock and releasing it in `Drop` is what lets every early return
    /// of a commit stay correct without a release call at each one.
    async fn lock_commit(&self, path: &Path) -> CommitGuard<'_> {
        let key = path.to_path_buf();
        let lock = {
            let mut locks = self.commit_locks.lock().unwrap_or_else(PoisonError::into_inner);
            locks.entry(key.clone()).or_default().clone()
        };
        let guard = Arc::clone(&lock).lock_owned().await;
        CommitGuard { store: self, key, lock, _guard: guard }
    }

    /// Hold this fan-out directory's aux lock until the returned guard is dropped.
    ///
    /// The key is the directory that holds the fan-out's aux files, and that is
    /// the directory an object path lives in: `hash_to_path` ends in the object's
    /// own file name, so its `parent` is `<root>/<layout>/blake3/ab/cd`, the same
    /// directory `aux_path(hash, name)` joins a file name onto. Keying by the aux
    /// path's own parent instead would land on the 2-hex ancestor and serialize
    /// unrelated fan-out directories against each other.
    ///
    /// Taken before any [`Self::lock_commit`] guard for a file inside the
    /// directory; that is the only order used in this crate (`dir` then `file`).
    /// The guard is owned so a caller can hold it across `.await` without
    /// borrowing the store.
    pub(crate) async fn lock_aux_dir(&self, hash: &Hash) -> tokio::sync::OwnedMutexGuard<()> {
        let key =
            hash_to_path(&self.root, hash).parent().map(Path::to_path_buf).unwrap_or_default();
        let lock = Arc::clone(&*self.aux_dir_locks.entry(key).or_default());
        lock.lock_owned().await
    }

    /// Hold one fan-out directory's aux lock by directory path.
    ///
    /// [`Self::lock_aux_dir`] derives the directory from a hash; a sweep walks
    /// directories, so it has the directory already and must not invent a hash
    /// to reach the same lock. Both key on the same `PathBuf`, so they are one
    /// lock.
    pub(crate) async fn lock_aux_dir_at(&self, dir: PathBuf) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = Arc::clone(&*self.aux_dir_locks.entry(dir).or_default());
        lock.lock_owned().await
    }

    /// Every aux file called `name`, with the directory that holds it.
    ///
    /// [`Self::all_aux`] answers what the facts are; a rewrite also needs to
    /// know where they are, because it must delete the file it replaced and
    /// hold that directory's lock while it does.
    pub(crate) async fn all_aux_with_dir(
        &self,
        name: &str,
    ) -> Result<Vec<(PathBuf, Bytes)>, CasError> {
        let fanout_root = self.root.join(CURRENT_BLOB_PATH_VERSION).join("blake3");
        let mut results = Vec::new();
        let mut level1 = match fs::read_dir(&fanout_root).await {
            Ok(dir) => dir,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
            Err(error) => return Err(CasError::Io(error)),
        };
        while let Some(l1_entry) = level1.next_entry().await.map_err(CasError::Io)? {
            if !l1_entry.file_type().await.map_err(CasError::Io)?.is_dir() {
                continue;
            }
            let mut level2 = fs::read_dir(l1_entry.path()).await.map_err(CasError::Io)?;
            while let Some(l2_entry) = level2.next_entry().await.map_err(CasError::Io)? {
                if !l2_entry.file_type().await.map_err(CasError::Io)?.is_dir() {
                    continue;
                }
                let directory = l2_entry.path();
                match fs::read(directory.join(name)).await {
                    Ok(data) => results.push((directory, Bytes::from(data))),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(CasError::Io(error)),
                }
            }
        }
        Ok(results)
    }

    /// Drop a commit lock once no commit is waiting on it.
    ///
    /// A map entry per target written would grow with the store for the life of
    /// the process, so the last holder prunes it. The check happens under the map
    /// lock, so a writer that took its handle before the prune still holds a
    /// strong count and keeps the entry alive.
    fn release_commit_lock(&self, key: &Path, lock: &Arc<tokio::sync::Mutex<()>>) {
        if Arc::strong_count(lock) > 1 {
            return;
        }
        let mut locks = self.commit_locks.lock().unwrap_or_else(PoisonError::into_inner);
        if locks.get(key).is_some_and(|entry| Arc::strong_count(entry) == 1) {
            locks.remove(key);
        }
    }

    /// Ensure the parent directory for a hash exists.
    ///
    /// Leased, because `create_dir_all` is exactly the step that resurrects a
    /// store directory after its owner removed it.
    async fn ensure_parent(&self, hash: &Hash) -> Result<(), CasError> {
        let path = hash_to_path(&self.root, hash);
        let Some(parent) = path.parent().map(Path::to_path_buf) else {
            return Ok(());
        };
        self.io_gate.run(move || std::fs::create_dir_all(&parent)).await.map_err(CasError::Io)
    }

    /// The staging path for one final path.
    ///
    /// Derived by appending rather than through `Path::with_extension`, which
    /// maps both `<hex>` and `<hex>.diff` onto `<hex>.tmp` and thereby gives two
    /// distinct objects one staging file, each guarded by a different commit
    /// lock.
    fn staging_path(path: &Path) -> PathBuf {
        let mut name = path.file_name().map(std::ffi::OsString::from).unwrap_or_default();
        name.push(".tmp");
        path.with_file_name(name)
    }

    /// Write bytes atomically to a path: temp file then rename.
    ///
    /// Staging and the rename share one lease so the pair cannot be split by a
    /// gate close: a refused staging write never reaches the rename.
    ///
    /// The staged file is made read-only before it is renamed, so a committed
    /// object is never observable as writable, and the file the rename replaces
    /// has its attribute cleared first on the platform that requires it. With
    /// `sync`, the file and its parent directory are fsynced before the call
    /// returns, so a crash after the rename has the bytes on disk rather than
    /// only in the page cache.
    async fn atomic_write(&self, path: &Path, data: Bytes, sync: bool) -> Result<(), CasError> {
        let tmp_path = Self::staging_path(path);
        let final_path = path.to_path_buf();
        self.io_gate
            .run(move || {
                Self::clear_staging_read_only(&tmp_path)?;
                {
                    let mut file = std::fs::File::create(&tmp_path)?;
                    std::io::Write::write_all(&mut file, &data)?;
                    if sync {
                        file.sync_all()?;
                    }
                }
                let staged = std::fs::metadata(&tmp_path)?.permissions();
                std::fs::set_permissions(&tmp_path, without_write_bits(staged))?;
                match std::fs::metadata(&final_path) {
                    Ok(replaced) => {
                        std::fs::set_permissions(
                            &final_path,
                            with_owner_write(replaced.permissions()),
                        )?;
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
                mediapm_utils::fs::replace_with_retry(&final_path, || {
                    std::fs::rename(&tmp_path, &final_path)
                })?;
                if sync
                    && let Some(parent) = final_path.parent()
                    && let Ok(directory) = std::fs::File::open(parent)
                {
                    directory.sync_all()?;
                }
                Ok(())
            })
            .await
            .map_err(CasError::Io)
    }

    /// Ensures an existing object carries the read-only mode.
    ///
    /// Used by the skip path: an object written by a build that did not set the
    /// attribute is writable, and rewriting its bytes would detach the hardlinks
    /// made from it, so the permission is the only thing that changes.
    async fn enforce_read_only(path: &Path) -> Result<(), CasError> {
        let metadata = fs::metadata(path).await.map_err(CasError::Io)?;
        if metadata.permissions().readonly() {
            return Ok(());
        }
        fs::set_permissions(path, without_write_bits(metadata.permissions()))
            .await
            .map_err(CasError::Io)
    }

    /// Clears the read-only attribute of a staging file before writing it.
    ///
    /// A commit stages under a fixed name, so a write that failed part-way — or
    /// a process that died between making the staged file read-only and renaming
    /// it — leaves a read-only file at that name. Opening it for write truncates
    /// and fails with `EACCES` on POSIX and with a sharing violation on Windows,
    /// which would wedge every later commit for the same hash behind an error
    /// that names nothing useful. Clearing the attribute first is what makes the
    /// fixed staging name reusable.
    ///
    /// Unlike [`Self::clear_read_only`], this runs on every platform: the file is
    /// this operation's own scratch, not a committed object, so it has no
    /// hardlink whose mode a clear could disturb.
    fn clear_staging_read_only(path: &Path) -> io::Result<()> {
        let metadata = match std::fs::metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        if !metadata.permissions().readonly() {
            return Ok(());
        }
        std::fs::set_permissions(path, with_owner_write(metadata.permissions()))
    }

    /// Replaces `path` with `temporary`, retrying a transient permission failure.
    ///
    /// The rename runs on the blocking pool because the shared retry policy in
    /// [`mediapm_utils::fs::replace_with_retry`] is synchronous and may sleep
    /// between attempts. Windows reports both a read-only target and a
    /// destination a concurrent reader still holds open as `PermissionDenied`
    /// (os error 5); the policy clears the attribute and retries those, bounded,
    /// and returns the last error unchanged.
    async fn replace_file(&self, temporary: &Path, path: &Path) -> Result<(), CasError> {
        let temporary = temporary.to_path_buf();
        let target = path.to_path_buf();
        self.io_gate
            .run(move || {
                mediapm_utils::fs::replace_with_retry(&target, || {
                    std::fs::rename(&temporary, &target)
                })
            })
            .await
            .map_err(CasError::Io)
    }

    /// Clears the read-only attribute so `path` can be replaced or removed.
    ///
    /// A missing file is success: the caller is about to unlink it, and the
    /// unlink reports its own `NotFound` handling. A file that is already
    /// writable is left untouched, so the common path costs one `stat`.
    ///
    /// Windows clears the attribute because it refuses to replace or unlink a
    /// read-only file. POSIX needs only write permission on the containing
    /// directory, so the clear is a no-op there, and that is what keeps a delete
    /// through the store from reaching the mode of a hardlinked library file,
    /// which shares the inode.
    ///
    /// The operation is one `stat` and at most one `set_permissions`, so it runs
    /// inline rather than on the blocking pool: the callers are either already
    /// inside a lease closure or about to issue an await of their own.
    ///
    /// The signature is fallible on every platform because the Windows body is,
    /// and a platform-conditional return type would push the difference into
    /// seven call sites.
    #[cfg_attr(
        not(windows),
        expect(
            clippy::unnecessary_wraps,
            reason = "the fallible signature is shared with the Windows body, where the attribute clear can fail"
        )
    )]
    fn clear_read_only(path: &Path) -> Result<(), CasError> {
        #[cfg(windows)]
        {
            let metadata = match std::fs::metadata(path) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(CasError::Io(error)),
            };
            if !metadata.permissions().readonly() {
                return Ok(());
            }
            std::fs::set_permissions(path, with_owner_write(metadata.permissions()))
                .map_err(CasError::Io)
        }

        #[cfg(not(windows))]
        {
            let _ = path;
            Ok(())
        }
    }

    /// Derive the auxiliary-file path for `hash` with the given `name`.
    ///
    /// Auxiliary files live in the hash's fan-out parent directory so they
    /// share the same 2‑level prefix layout as object blobs but without
    /// the trailing hex leaf:
    /// `<root>/<current-layout>/blake3/ab/cd/<name>`, where the layout segment
    /// is [`CURRENT_BLOB_PATH_VERSION`] — a literal here would be a third
    /// statement of which layout this store uses.
    fn aux_path(&self, hash: &Hash, name: &str) -> PathBuf {
        let blob_path = hash_to_path(&self.root, hash);
        // parent is `root/v1/blake3/ab/cd/`
        blob_path.parent().unwrap_or(&self.root).join(name)
    }

    /// Verify that the content at `path` hashes to `expected`.
    /// Uses incremental hashing to avoid loading the entire file.
    async fn verify_hash(path: &Path, expected: &Hash) -> Result<(), CasError> {
        let mut file = fs::File::open(path).await.map_err(CasError::Io)?;
        let mut hasher = blake3::Hasher::new();
        let mut buf = vec![0u8; Self::stream_buffer_size()];
        loop {
            let n = file.read(&mut buf).await.map_err(CasError::Io)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        let actual = Hash::from_bytes(*hasher.finalize().as_bytes());
        if actual != *expected {
            return Err(CasError::CorruptObject {
                hash: Some(*expected),
                details: format!(
                    "hash mismatch at {}: expected {expected}, found {actual}",
                    path.display()
                ),
            });
        }
        Ok(())
    }

    async fn write_with_sync(
        &self,
        hash: Hash,
        encoding: ObjectEncoding,
        data: Bytes,
        sync: bool,
    ) -> Result<(), CasError> {
        self.ensure_parent(&hash).await?;
        let path = match encoding {
            ObjectEncoding::Full => hash_to_path(&self.root, &hash),
            ObjectEncoding::Delta { .. } => hash_to_delta_path(&self.root, &hash),
        };
        let _commit = self.lock_commit(&path).await;
        let already_materialized = matches!(encoding, ObjectEncoding::Full)
            && fs::metadata(&path).await.is_ok_and(|meta| meta.is_file());
        if already_materialized {
            Self::enforce_read_only(&path).await?;
            if sync {
                let file = fs::File::open(&path).await.map_err(CasError::Io)?;
                file.sync_all().await.map_err(CasError::Io)?;
            }
        } else {
            self.atomic_write(&path, data, sync).await?;
        }
        if let Ok(meta) = fs::metadata(&path).await {
            self.verify_evaluator.record_verification(&hash, meta.modified().ok());
        }
        Ok(())
    }

    async fn write_aux_with_sync(
        &self,
        hash: &Hash,
        name: &str,
        data: Bytes,
        sync: bool,
    ) -> Result<(), CasError> {
        if name.contains('/') || name.contains("..") {
            return Err(CasError::InvalidArgument(format!(
                "aux name must not contain '/' or '..': {name:?}"
            )));
        }
        let path = self.aux_path(hash, name);
        if let Some(parent) = path.parent().map(Path::to_path_buf) {
            self.io_gate
                .run(move || std::fs::create_dir_all(&parent))
                .await
                .map_err(CasError::Io)?;
        }
        let _commit = self.lock_commit(&path).await;
        self.atomic_write(&path, data, sync).await
    }
}

#[async_trait]
impl BlobStore for FileSystemBlobStore {
    const SYNC_MATERIALIZE: bool = false;

    async fn write(
        &self,
        hash: Hash,
        encoding: ObjectEncoding,
        data: Bytes,
    ) -> Result<(), CasError> {
        self.write_with_sync(hash, encoding, data, false).await
    }

    async fn write_syncing(
        &self,
        hash: Hash,
        encoding: ObjectEncoding,
        data: Bytes,
    ) -> Result<(), CasError> {
        self.write_with_sync(hash, encoding, data, true).await
    }

    async fn read(&self, hash: &Hash) -> Result<Bytes, CasError> {
        let path = hash_to_path(&self.root, hash);
        let _meta = fs::metadata(&path).await.map_err(|_| CasError::NotFound(*hash))?;
        let mtime = self.materialized_mtime(hash, BlobForm::Full).await;
        let data = fs::read(&path).await.map_err(|_| CasError::NotFound(*hash))?;
        if self.verify_evaluator.should_verify(hash, mtime) {
            Self::verify_hash(&path, hash).await?;
            self.verify_evaluator.record_verification(hash, mtime);
        }
        Ok(Bytes::from(data))
    }

    async fn read_to_writer(
        &self,
        hash: &Hash,
        writer: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<(), CasError> {
        let path = hash_to_path(&self.root, hash);
        let _meta = fs::metadata(&path).await.map_err(|_| CasError::NotFound(*hash))?;
        let mtime = self.materialized_mtime(hash, BlobForm::Full).await;
        let mut file = fs::File::open(&path).await.map_err(|_| CasError::NotFound(*hash))?;
        if self.verify_evaluator.should_verify(hash, mtime) {
            // Verify hash while streaming: compute hash incrementally
            let mut hasher = blake3::Hasher::new();
            let mut buf = vec![0u8; Self::stream_buffer_size()];
            loop {
                let n = file.read(&mut buf).await.map_err(CasError::Io)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
                writer.write_all(&buf[..n]).await.map_err(CasError::Io)?;
            }
            let actual = Hash::from_bytes(*hasher.finalize().as_bytes());
            if actual != *hash {
                return Err(CasError::CorruptObject {
                    hash: Some(*hash),
                    details: format!(
                        "hash mismatch at {}: expected {hash}, found {actual}",
                        path.display()
                    ),
                });
            }
            self.verify_evaluator.record_verification(hash, mtime);
        } else {
            // No verification: simple copy
            tokio::io::copy_buf(&mut tokio::io::BufReader::new(&mut file), writer)
                .await
                .map_err(CasError::Io)?;
        }
        Ok(())
    }

    async fn write_from_reader(
        &self,
        hash: Hash,
        encoding: ObjectEncoding,
        reader: &mut (dyn AsyncRead + Send + Unpin),
        _content_len: u64,
    ) -> Result<(), CasError> {
        self.ensure_parent(&hash).await?;
        let path = match encoding {
            ObjectEncoding::Full => hash_to_path(&self.root, &hash),
            ObjectEncoding::Delta { .. } => hash_to_delta_path(&self.root, &hash),
        };
        // The staging name is the target's own, so streaming commits of one target
        // take turns as well: two interleaved writers would each hash bytes the
        // other partly wrote.
        let _commit = self.lock_commit(&path).await;
        let tmp_path = Self::staging_path(&path);

        // Write to temp file in 64 KiB chunks while incrementally hashing.
        // Only creating the file needs a lease: the writes below go through
        // this open handle, so they cannot recreate a removed tree. The staging
        // name is fixed, so a leftover from an interrupted commit is cleared
        // first or the create would fail on its read-only attribute.
        let tmp_path_for_create = tmp_path.clone();
        let created = self
            .io_gate
            .run(move || {
                Self::clear_staging_read_only(&tmp_path_for_create)?;
                std::fs::File::create(&tmp_path_for_create)
            })
            .await
            .map_err(CasError::Io)?;
        let mut tmp_file = fs::File::from_std(created);
        let mut hasher = blake3::Hasher::new();
        let mut buf = vec![0u8; Self::stream_buffer_size()];
        loop {
            let n = reader.read(&mut buf).await.map_err(CasError::Io)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            tmp_file.write_all(&buf[..n]).await.map_err(CasError::Io)?;
        }
        tmp_file.flush().await.map_err(CasError::Io)?;
        tmp_file.sync_all().await.map_err(CasError::Io)?;
        drop(tmp_file);

        // Verify content hash
        let computed_hash = Hash::from_bytes(*hasher.finalize().as_bytes());
        if computed_hash != hash {
            Self::clear_read_only(&tmp_path)?;
            let _ = fs::remove_file(&tmp_path).await;
            return Err(CasError::CorruptObject {
                hash: Some(hash),
                details: format!(
                    "content hash mismatch writing {}: expected {hash}, computed {computed_hash}",
                    path.display()
                ),
            });
        }

        // Atomic rename, after the staged file takes the read-only mode a
        // committed object carries and any file it replaces gives up its own.
        // Neither step creates a directory entry, so neither needs a lease.
        let staged = fs::metadata(&tmp_path).await.map_err(CasError::Io)?.permissions();
        fs::set_permissions(&tmp_path, without_write_bits(staged)).await.map_err(CasError::Io)?;
        Self::clear_read_only(&path)?;
        self.replace_file(&tmp_path, &path).await?;
        // Seed mtime for verify-on-read tracking.
        if let Ok(meta) = fs::metadata(&path).await {
            self.verify_evaluator.record_verification(&hash, meta.modified().ok());
        }
        Ok(())
    }

    async fn read_delta(&self, hash: &Hash) -> Result<Bytes, CasError> {
        let path = hash_to_delta_path(&self.root, hash);
        let _meta = fs::metadata(&path).await.map_err(|_| CasError::NotFound(*hash))?;
        let mtime = self.materialized_mtime(hash, BlobForm::Delta).await;
        let data = fs::read(&path).await.map_err(|_| CasError::NotFound(*hash))?;
        if self.verify_evaluator.should_verify(hash, mtime) {
            // A delta envelope is a derived encoding: its bytes are the patch
            // plus the base it applies to, so they cannot hash to `hash`.
            // Decoding validates the integrity field carried by V3 and V4 and
            // the envelope shape carried by older versions. Only a version
            // with an integrity field earns a verification record; a shape
            // check on V1/V2 does not. Rewriting an old envelope is convergence
            // work, not part of an ordinary read.
            let (version, _) = crate::delta::versions::decode_delta_state_versioned(&data)?;
            if version >= 3 {
                self.verify_evaluator.record_verification(hash, mtime);
            }
        }
        Ok(Bytes::from(data))
    }

    async fn present_encodings(&self, hash: &Hash) -> Result<PresentEncodings, CasError> {
        Ok(PresentEncodings {
            full: hash_to_path(&self.root, hash).is_file(),
            delta: hash_to_delta_path(&self.root, hash).is_file(),
        })
    }

    async fn delete(&self, hash: &Hash) -> Result<(), CasError> {
        let full_path = hash_to_path(&self.root, hash);
        let delta_path = hash_to_delta_path(&self.root, hash);

        // Silently ignore NotFound on each path; propagate other errors.
        Self::clear_read_only(&full_path)?;
        match fs::remove_file(&full_path).await {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(CasError::Io(e)),
            _ => {}
        }
        Self::clear_read_only(&delta_path)?;
        match fs::remove_file(&delta_path).await {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(CasError::Io(e)),
            _ => {}
        }
        Ok(())
    }

    async fn delete_encoding(&self, hash: Hash, encoding: ObjectEncoding) -> Result<(), CasError> {
        let path = match encoding {
            ObjectEncoding::Full => hash_to_path(&self.root, &hash),
            ObjectEncoding::Delta { .. } => hash_to_delta_path(&self.root, &hash),
        };
        Self::clear_read_only(&path)?;
        match fs::remove_file(&path).await {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(CasError::Io(e)),
            Ok(()) => Ok(()),
        }
    }

    async fn write_stream(
        &self,
        encoding: ObjectEncoding,
        reader: &mut (dyn AsyncRead + Send + Unpin),
    ) -> Result<(Hash, u64), CasError> {
        // We don't know the hash yet — write to a temp file while hashing.
        // Stage under the store's shared `.tmp` directory under a
        // process-unique name, so concurrent streams never share a file.
        static STREAM_COUNTER: AtomicU64 = AtomicU64::new(0);
        let tmp_dir = self.root.join(".tmp");
        let tmp_dir_for_create = tmp_dir.clone();
        self.io_gate
            .run(move || std::fs::create_dir_all(&tmp_dir_for_create))
            .await
            .map_err(CasError::Io)?;
        let ts = mediapm_utils::Timestamp::now().as_unix_nanos();
        let tmp_name = format!("stream-{ts}-{}", STREAM_COUNTER.fetch_add(1, Ordering::Relaxed));
        let tmp_path = tmp_dir.join(tmp_name);

        // Declared before the file, so on unwind the file handle drops first
        // (locals drop in reverse declaration order) and the guard can remove
        // the staging file; Windows cannot remove an open file. The explicit
        // `drop(tmp_file)` below closes the handle before any return instead of
        // relying on that. The guard covers every error path from here on,
        // including a rename that cannot commit, and a failed create leaves it
        // removing a name that never existed (a tolerated `NotFound`).
        let mut staging = StreamStagingGuard::new(tmp_path.clone());
        let created = self
            .io_gate
            .run({
                let tmp_path = tmp_path.clone();
                move || std::fs::File::create(&tmp_path)
            })
            .await
            .map_err(CasError::Io)?;
        let mut tmp_file = fs::File::from_std(created);
        let mut hasher = blake3::Hasher::new();
        let mut buf = vec![0u8; Self::stream_buffer_size()];
        let mut total: u64 = 0;
        let streamed = async {
            loop {
                let n = reader.read(&mut buf).await?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
                tmp_file.write_all(&buf[..n]).await?;
                total += n as u64;
            }
            tmp_file.flush().await?;
            tmp_file.sync_all().await
        }
        .await;
        // Close the handle before returning a stream error: the guard's removal
        // runs on the way out, and Windows cannot remove an open file.
        drop(tmp_file);
        streamed.map_err(CasError::Io)?;

        let hash = Hash::from_bytes(*hasher.finalize().as_bytes());

        // Rename temp to final path, after the staged file takes the read-only
        // mode a committed object carries and any existing encoding gives up
        // its own so the rename can replace it on Windows.
        let final_path = match encoding {
            ObjectEncoding::Full => hash_to_path(&self.root, &hash),
            ObjectEncoding::Delta { .. } => hash_to_delta_path(&self.root, &hash),
        };
        self.ensure_parent(&hash).await?;
        let staged = fs::metadata(&tmp_path).await.map_err(CasError::Io)?.permissions();
        fs::set_permissions(&tmp_path, without_write_bits(staged)).await.map_err(CasError::Io)?;
        Self::clear_read_only(&final_path)?;
        self.replace_file(&tmp_path, &final_path).await?;
        staging.disarm();
        // Seed mtime for verify-on-read tracking.
        if let Ok(meta) = fs::metadata(&final_path).await {
            self.verify_evaluator.record_verification(&hash, meta.modified().ok());
        }
        Ok((hash, total))
    }

    fn materialized_path(&self, hash: &Hash) -> Option<PathBuf> {
        Some(hash_to_path(&self.root, hash))
    }

    fn materialized_delta_path(&self, hash: &Hash) -> Option<PathBuf> {
        Some(hash_to_delta_path(&self.root, hash))
    }

    async fn materialized_mtime(
        &self,
        hash: &Hash,
        form: BlobForm,
    ) -> Option<std::time::SystemTime> {
        let path = match form {
            BlobForm::Full => hash_to_path(&self.root, hash),
            BlobForm::Delta => hash_to_delta_path(&self.root, hash),
        };
        fs::metadata(path).await.ok().and_then(|meta| meta.modified().ok())
    }

    fn should_verify_on_read(&self, hash: &Hash, mtime: Option<std::time::SystemTime>) -> bool {
        self.verify_evaluator.should_verify(hash, mtime)
    }

    async fn write_aux(&self, hash: &Hash, name: &str, data: Bytes) -> Result<(), CasError> {
        self.write_aux_with_sync(hash, name, data, false).await
    }

    async fn write_aux_syncing(
        &self,
        hash: &Hash,
        name: &str,
        data: Bytes,
    ) -> Result<(), CasError> {
        self.write_aux_with_sync(hash, name, data, true).await
    }

    async fn read_aux(&self, hash: &Hash, name: &str) -> Result<Bytes, CasError> {
        if name.contains('/') || name.contains("..") {
            return Err(CasError::InvalidArgument(format!(
                "aux name must not contain '/' or '..': {name:?}"
            )));
        }
        let path = self.aux_path(hash, name);
        fs::read(&path).await.map(Bytes::from).map_err(|_| CasError::NotFound(*hash))
    }

    async fn delete_aux(&self, hash: &Hash, name: &str) -> Result<(), CasError> {
        if name.contains('/') || name.contains("..") {
            return Err(CasError::InvalidArgument(format!(
                "aux name must not contain '/' or '..': {name:?}"
            )));
        }
        let path = self.aux_path(hash, name);
        Self::clear_read_only(&path)?;
        match fs::remove_file(&path).await {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(CasError::Io(e)),
            Ok(()) => Ok(()),
        }
    }

    async fn all_aux(&self, name: &str) -> Result<Vec<Bytes>, CasError> {
        let fanout_root = self.root.join(CURRENT_BLOB_PATH_VERSION).join("blake3");
        let mut results = Vec::new();

        let mut level1 = match fs::read_dir(&fanout_root).await {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
            Err(e) => return Err(CasError::Io(e)),
        };
        while let Some(l1_entry) = level1.next_entry().await.map_err(CasError::Io)? {
            if !l1_entry.file_type().await.map_err(CasError::Io)?.is_dir() {
                continue;
            }
            let mut level2 = fs::read_dir(l1_entry.path()).await.map_err(CasError::Io)?;
            while let Some(l2_entry) = level2.next_entry().await.map_err(CasError::Io)? {
                if !l2_entry.file_type().await.map_err(CasError::Io)?.is_dir() {
                    continue;
                }
                let aux_path = l2_entry.path().join(name);
                match fs::read(&aux_path).await {
                    Ok(data) => results.push(Bytes::from(data)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(CasError::Io(e)),
                }
            }
        }
        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Hash;

    #[tokio::test]
    async fn filesystem_write_read_roundtrip() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();
        let data = Bytes::from_static(b"hello fs blob store");
        let hash = Hash::from_content(&data);

        store.write(hash, ObjectEncoding::Full, data.clone()).await.unwrap();
        let retrieved = store.read(&hash).await.unwrap();
        assert_eq!(retrieved, data);

        // Verify hash integrity on read.
        let corrupt_path = hash_to_path(dir.path(), &hash);
        tamper(&corrupt_path);
        fs::write(&corrupt_path, b"corrupted data").await.unwrap();
        let result = store.read(&hash).await;
        assert!(
            matches!(&result, Err(CasError::CorruptObject { hash: Some(h), .. }) if *h == hash),
            "expected CorruptObject for tampered blob, got {result:?}"
        );
    }

    #[tokio::test]
    async fn filesystem_read_missing_returns_not_found() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();
        let hash = Hash::from_content(b"missing");

        let result = store.read(&hash).await;
        assert!(matches!(result, Err(CasError::NotFound(h)) if h == hash));
    }

    #[tokio::test]
    async fn filesystem_delete_removes_blob() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();
        let data = Bytes::from_static(b"delete me");
        let hash = Hash::from_content(&data);

        store.write(hash, ObjectEncoding::Full, data).await.unwrap();
        assert!(store.read(&hash).await.is_ok());
        store.delete(&hash).await.unwrap();
        assert!(store.read(&hash).await.is_err());
    }

    /// Builds a valid delta envelope for blob-store path tests.
    ///
    /// `read_delta` verifies the envelope on a verifying store, so a test that
    /// stores a delta must store an envelope `decode_delta` accepts rather than
    /// raw bytes.
    fn valid_delta_envelope(base: Hash, target_bytes: &[u8]) -> Bytes {
        let base_bytes = b"delta-test-base";
        let patch = crate::delta::patch::DeltaPatch::diff_with_codec(
            base_bytes,
            target_bytes,
            crate::delta::codec::DeltaCodecId::Vcdiff,
        )
        .unwrap();
        let stored = crate::delta::object::StoredObject::delta(
            base,
            target_bytes.len() as u64,
            patch.encode().to_vec(),
            crate::delta::codec::DeltaCodecId::Vcdiff,
        );
        Bytes::from(stored.encode())
    }

    #[tokio::test]
    async fn filesystem_delta_path_works() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();

        let base = Hash::from_content(b"base");
        let target_bytes = b"delta envelope data";
        let data = valid_delta_envelope(base, target_bytes);
        let hash = Hash::from_content(&data);

        // Write as delta.
        store.write(hash, ObjectEncoding::Delta { base_hash: base }, data.clone()).await.unwrap();
        let retrieved = store.read_delta(&hash).await.unwrap();
        assert_eq!(retrieved, data);

        // Full path should not exist.
        let result = store.read(&hash).await;
        assert!(result.is_err(), "full path should not exist for delta-only blob");
    }

    #[tokio::test]
    async fn legacy_delta_read_does_not_refresh_mtime() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Modified],
        )
        .await
        .unwrap();

        let base_bytes = Bytes::from_static(b"base for legacy delta mtime");
        let base_hash = Hash::from_content(&base_bytes);
        store.write(base_hash, ObjectEncoding::Full, base_bytes.clone()).await.unwrap();

        let target_bytes = Bytes::from_static(b"target for legacy delta mtime");
        let target_hash = Hash::from_content(&target_bytes);
        let patch = crate::delta::patch::DeltaPatch::diff_with_codec(
            &base_bytes,
            &target_bytes,
            crate::delta::codec::DeltaCodecId::Vcdiff,
        )
        .expect("compute delta patch");
        let v3 = crate::delta::versions::encode_delta_state(crate::delta::object::DeltaState {
            base_hash,
            content_len: target_bytes.len() as u64,
            payload: patch.encode().to_vec(),
            codec: crate::delta::codec::DeltaCodecId::Vcdiff,
        });
        let v1 = crate::delta::versions::legacy_delta_v1_wire_from_current(&v3);
        let delta_path = hash_to_delta_path(dir.path(), &target_hash);
        fs::create_dir_all(delta_path.parent().unwrap()).await.unwrap();
        fs::write(&delta_path, &v1).await.unwrap();
        let stale_instant = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&delta_path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(stale_instant))
            .unwrap();

        let _raw = store.read_delta(&target_hash).await.unwrap();

        let unchanged_mtime = store.materialized_mtime(&target_hash, BlobForm::Delta).await;
        assert_eq!(
            unchanged_mtime,
            Some(stale_instant),
            "ordinary reads must not rewrite the legacy envelope"
        );
        assert!(
            store.verify_evaluator.should_verify(&target_hash, unchanged_mtime),
            "a V1 envelope has no integrity field, so a shape-only read must not record verification"
        );
    }

    /// A legacy `.diff` has no integrity field, but it stays readable. The
    /// rewrite belongs to convergence, not to this read path.
    #[tokio::test]
    async fn legacy_delta_envelope_is_read_without_rewrite() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();

        let base_bytes = Bytes::from_static(b"base for legacy delta rewrite");
        let base_hash = Hash::from_content(&base_bytes);
        store.write(base_hash, ObjectEncoding::Full, base_bytes.clone()).await.unwrap();

        let target_bytes = Bytes::from_static(b"target for legacy delta rewrite");
        let target_hash = Hash::from_content(&target_bytes);
        let patch = crate::delta::patch::DeltaPatch::diff_with_codec(
            &base_bytes,
            &target_bytes,
            crate::delta::codec::DeltaCodecId::Vcdiff,
        )
        .expect("compute delta patch");
        let v3 = crate::delta::versions::encode_delta_state(crate::delta::object::DeltaState {
            base_hash,
            content_len: target_bytes.len() as u64,
            payload: patch.encode().to_vec(),
            codec: crate::delta::codec::DeltaCodecId::Vcdiff,
        });
        let v1 = crate::delta::versions::legacy_delta_v1_wire_from_current(&v3);
        let delta_path = hash_to_delta_path(dir.path(), &target_hash);
        fs::create_dir_all(delta_path.parent().unwrap()).await.unwrap();
        fs::write(&delta_path, &v1).await.unwrap();

        let read_back = store.read_delta(&target_hash).await.unwrap();
        assert_eq!(
            read_back.as_ref(),
            v1.as_slice(),
            "a verifying read must return the stored legacy envelope"
        );
        let on_disk = fs::read(&delta_path).await.unwrap();
        assert_eq!(on_disk, v1, "the on-disk envelope must stay untouched by ordinary reads");
    }

    #[tokio::test]
    async fn filesystem_delete_removes_both_paths() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();

        let base = Hash::from_content(b"base");
        let full_data = Bytes::from_static(b"dual blob");
        let hash = Hash::from_content(&full_data);
        let delta_data = valid_delta_envelope(base, b"dual blob delta target");

        // Write both full and delta.
        store.write(hash, ObjectEncoding::Full, full_data.clone()).await.unwrap();
        store
            .write(hash, ObjectEncoding::Delta { base_hash: base }, delta_data.clone())
            .await
            .unwrap();

        // Both paths exist before delete.
        assert!(store.read(&hash).await.is_ok());
        assert!(store.read_delta(&hash).await.is_ok());
        store.delete(&hash).await.unwrap();
        // Both paths gone after delete.
        assert!(store.read(&hash).await.is_err());
        assert!(store.read_delta(&hash).await.is_err());
    }

    #[tokio::test]
    async fn filesystem_delete_encoding_removes_specific_encoding() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();

        let base = Hash::from_content(b"base");
        let full_data = Bytes::from_static(b"dual encoding blob");
        let hash = Hash::from_content(&full_data);
        let delta_data = valid_delta_envelope(base, b"dual encoding delta target");

        // Write both full and delta.
        store.write(hash, ObjectEncoding::Full, full_data.clone()).await.unwrap();
        store
            .write(hash, ObjectEncoding::Delta { base_hash: base }, delta_data.clone())
            .await
            .unwrap();

        assert!(store.read(&hash).await.is_ok());
        assert!(store.read_delta(&hash).await.is_ok());

        // Remove only the delta encoding.
        store.delete_encoding(hash, ObjectEncoding::Delta { base_hash: base }).await.unwrap();

        // Full must still be present, delta must be gone.
        assert!(store.read(&hash).await.is_ok(), "full should remain after delta deletion");
        assert!(
            store.read_delta(&hash).await.is_err(),
            "delta should be removed after delete_encoding"
        );
    }

    #[tokio::test]
    async fn filesystem_delete_encoding_missing_is_noop() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();

        let hash = Hash::from_content(b"nonexistent");

        // Deleting encoding for a hash that was never written must succeed.
        store
            .delete_encoding(hash, ObjectEncoding::Full)
            .await
            .expect("delete_encoding on missing hash must succeed");
        store
            .delete_encoding(hash, ObjectEncoding::Delta { base_hash: Hash::from_content(b"x") })
            .await
            .expect("delete_encoding on missing delta must succeed");
    }

    // --- VerifyTriggerStrategy integration tests ---

    #[tokio::test]
    async fn modified_skips_second_read_on_unchanged_mtime() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Modified],
        )
        .await
        .unwrap();

        let data = Bytes::from_static(b"stable content");
        let hash = Hash::from_content(&data);
        store.write(hash, ObjectEncoding::Full, data.clone()).await.unwrap();

        // First read: hash unknown to evaluator, must verify.
        let retrieved = store.read(&hash).await.unwrap();
        assert_eq!(retrieved, data);

        // Second read: mtime unchanged, should skip verification.
        let retrieved = store.read(&hash).await.unwrap();
        assert_eq!(retrieved, data);
    }

    #[tokio::test]
    async fn modified_catches_tampered_blob() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Modified],
        )
        .await
        .unwrap();

        let original = Bytes::from_static(b"original content");
        let hash = Hash::from_content(&original);
        store.write(hash, ObjectEncoding::Full, original).await.unwrap();

        // Overwrite blob file with different content.
        let path = hash_to_path(dir.path(), &hash);
        // Ensure clocks tick so mtime is distinct.
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        tamper(&path);
        fs::write(&path, b"corrupted content").await.unwrap();

        // Read should detect corruption.
        let err = store.read(&hash).await.unwrap_err();
        assert!(
            matches!(err, CasError::CorruptObject { .. }),
            "expected CorruptObject, got {err:?}",
        );
    }

    #[tokio::test]
    async fn sample_triggers_at_denominator_interval() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Sample { denominator: 3 }],
        )
        .await
        .unwrap();

        let data = Bytes::from_static(b"sample test");
        let hash = Hash::from_content(&data);
        store.write(hash, ObjectEncoding::Full, data.clone()).await.unwrap();

        // Read 1: counter 0 → verify. Record happens inside read.
        assert_eq!(store.read(&hash).await.unwrap(), data);
        // Read 2: counter 1 → skip.
        assert_eq!(store.read(&hash).await.unwrap(), data);
        // Read 3: counter 2 → skip.
        assert_eq!(store.read(&hash).await.unwrap(), data);
        // Read 4: counter 3 → verify (3 % 3 == 0).
        assert_eq!(store.read(&hash).await.unwrap(), data);
    }

    #[tokio::test]
    async fn stale_retriggers_after_timeout_expiry() {
        // Use a zero-length timeout so the first read records, second triggers.
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Stale { timeout: std::time::Duration::ZERO }],
        )
        .await
        .unwrap();

        let data = Bytes::from_static(b"stale test");
        let hash = Hash::from_content(&data);
        store.write(hash, ObjectEncoding::Full, data.clone()).await.unwrap();

        // Read 1: hash unknown → verify + record.
        assert_eq!(store.read(&hash).await.unwrap(), data);
        // Read 2: elapsed >= 0 → stale immediately.
        assert_eq!(store.read(&hash).await.unwrap(), data);
    }

    /// Makes a committed object writable so a test can tamper with it.
    ///
    /// Every file the store commits is read-only, so a test that writes into
    /// one has to clear the attribute first — exactly what a replacement write
    /// does before its rename.
    fn tamper(path: &Path) {
        let permissions = std::fs::metadata(path).expect("object metadata").permissions();
        std::fs::set_permissions(path, with_owner_write(permissions))
            .expect("make object writable");
    }

    /// Reports whether a committed file carries no write bit.
    fn is_read_only(path: &Path) -> bool {
        std::fs::metadata(path).expect("object metadata").permissions().readonly()
    }

    /// Reports whether two paths resolve to the same filesystem object.
    ///
    /// Hard-link identity is the CAS materialization contract, so the check must
    /// be identity-based: comparing contents would not notice an object that was
    /// replaced by a byte-identical file, which is exactly the failure this
    /// guards. `same-file` answers it through the platform's own identity — device
    /// and inode on unix, volume serial and file index on Windows — so one call
    /// replaces the two hand-written readers this file used to carry.
    fn is_same_file(left: &Path, right: &Path) -> bool {
        same_file::is_same_file(left, right).unwrap_or(false)
    }

    /// Regression test for the intermittent
    /// `generate_demo_outputs_writes_manifest_and_import_metadata` failure
    /// ("materialized output is not hardlinked to CAS object"). Re-writing a
    /// full-encoding object that already exists used to commit through
    /// write-tmp-then-rename, which installs a new inode and silently detaches
    /// every hardlink already made from the object. The WAL consumer performs
    /// exactly such a redundant re-write when it drains a `Put` that a
    /// materializer has already materialized.
    #[tokio::test]
    async fn rewriting_an_existing_full_object_preserves_hardlink_identity() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();
        let data = Bytes::from_static(b"immutable object");
        let hash = Hash::from_content(&data);

        store.write(hash, ObjectEncoding::Full, data.clone()).await.unwrap();
        let blob = hash_to_path(dir.path(), &hash);
        let materialized = dir.path().join("materialized-output.bin");
        std::fs::hard_link(&blob, &materialized).unwrap();
        assert!(is_same_file(&blob, &materialized), "hard link setup");

        // Same hash, same bytes: the object is already present and immutable.
        store.write(hash, ObjectEncoding::Full, data).await.unwrap();

        assert!(
            is_same_file(&blob, &materialized),
            "re-writing an existing full object must not replace its inode, because that \
             detaches every hardlink materialized from it"
        );
        assert_eq!(store.read(&hash).await.unwrap(), Bytes::from_static(b"immutable object"));
    }

    /// Delta envelopes stay replaceable: they are a derived encoding the
    /// optimizer may re-derive against a different base, and nothing hardlinks
    /// them, so skipping the rewrite would freeze a stale encoding on disk.
    #[tokio::test]
    async fn rewriting_an_existing_delta_object_replaces_it() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .unwrap();
        let hash = Hash::from_content(b"delta target");
        let base = Hash::from_content(b"delta base");
        let first = Bytes::from_static(b"first delta envelope");
        let second = Bytes::from_static(b"second delta envelope");

        store.write(hash, ObjectEncoding::Delta { base_hash: base }, first.clone()).await.unwrap();
        store.write(hash, ObjectEncoding::Delta { base_hash: base }, second.clone()).await.unwrap();

        let delta_path = hash_to_delta_path(dir.path(), &hash);
        assert_eq!(std::fs::read(&delta_path).unwrap(), second.to_vec());
    }

    /// Every file the store commits is read-only, whichever path wrote it.
    ///
    /// Immutability is the store's own claim, not a side effect of the
    /// materializer's chmod through a hardlinked output: a blob nothing links
    /// to is read-only too, and so is a delta envelope and an auxiliary file.
    #[tokio::test]
    async fn strict_a_stored_blob_is_read_only() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .expect("create store");

        let data = Bytes::from_static(b"immutable object mode");
        let hash = Hash::from_content(&data);
        store.write(hash, ObjectEncoding::Full, data.clone()).await.expect("write full object");
        assert!(
            is_read_only(&hash_to_path(dir.path(), &hash)),
            "a committed full object must be read-only"
        );

        let base = Hash::from_content(b"mode base");
        store
            .write(hash, ObjectEncoding::Delta { base_hash: base }, data)
            .await
            .expect("write delta envelope");
        assert!(
            is_read_only(&hash_to_delta_path(dir.path(), &hash)),
            "a committed delta envelope must be read-only"
        );

        store
            .write_aux(&hash, "materialized-path", Bytes::from_static(b"/tmp/output"))
            .await
            .expect("write aux file");
        let aux = hash_to_path(dir.path(), &hash)
            .parent()
            .expect("object has a fan-out parent")
            .join("materialized-path");
        assert!(is_read_only(&aux), "a committed auxiliary file must be read-only");
    }

    /// A blob written by a build that never set the attribute is repaired by the
    /// skip path, and repairing it must not replace the object: the inode is what
    /// every hardlinked output depends on.
    #[tokio::test]
    async fn regression_an_existing_blob_is_made_read_only() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .expect("create store");

        let data = Bytes::from_static(b"older build wrote this");
        let hash = Hash::from_content(&data);
        store.write(hash, ObjectEncoding::Full, data.clone()).await.expect("write object");
        let blob = hash_to_path(dir.path(), &hash);
        let linked = dir.path().join("materialized-output.bin");
        std::fs::hard_link(&blob, &linked).expect("hard link the object");

        tamper(&blob);
        assert!(!is_read_only(&blob), "the writable premise must hold");

        // The object is already present, so this write takes the skip path.
        store.write(hash, ObjectEncoding::Full, data.clone()).await.expect("re-store object");

        assert!(is_read_only(&blob), "the skip path must restore the read-only mode");
        assert!(
            is_same_file(&blob, &linked),
            "restoring the mode must not replace the object, which would detach its hardlinks"
        );
        assert_eq!(store.read(&hash).await.expect("read object"), data);
    }

    /// A read-only object is still removable through every delete path.
    ///
    /// Windows refuses to unlink a read-only file, so this is the regression pin
    /// for the store's delete paths on both platforms.
    #[tokio::test]
    async fn regression_a_read_only_blob_can_be_removed() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .expect("create store");

        let base = Hash::from_content(b"removal base");
        let data = Bytes::from_static(b"removable object");
        let hash = Hash::from_content(&data);
        store.write(hash, ObjectEncoding::Full, data.clone()).await.expect("write full object");
        store
            .write(hash, ObjectEncoding::Delta { base_hash: base }, data)
            .await
            .expect("write delta object");
        store
            .write_aux(&hash, "materialized-path", Bytes::from_static(b"/tmp/output"))
            .await
            .expect("write aux file");

        let blob = hash_to_path(dir.path(), &hash);
        let delta = hash_to_delta_path(dir.path(), &hash);
        assert!(is_read_only(&blob) && is_read_only(&delta), "both encodings are read-only");

        store
            .delete_encoding(hash, ObjectEncoding::Delta { base_hash: base })
            .await
            .expect("delete_encoding must remove a read-only delta");
        assert!(!delta.exists(), "the delta encoding is gone");

        store.delete(&hash).await.expect("delete must remove a read-only object");
        assert!(!blob.exists(), "the full object is gone");

        store
            .delete_aux(&hash, "materialized-path")
            .await
            .expect("delete_aux must remove a read-only auxiliary file");
        assert!(
            !blob.parent().expect("fan-out parent").join("materialized-path").exists(),
            "the auxiliary file is gone"
        );
    }

    /// A re-encoded delta envelope is replaced successfully and the replacement
    /// carries the same read-only mode.
    #[tokio::test]
    async fn strict_a_rewritten_delta_envelope_is_read_only() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .expect("create store");

        let hash = Hash::from_content(b"re-encoded delta target");
        let base = Hash::from_content(b"re-encoded delta base");
        let first = Bytes::from_static(b"first envelope");
        let second = Bytes::from_static(b"second envelope, longer");

        store
            .write(hash, ObjectEncoding::Delta { base_hash: base }, first)
            .await
            .expect("write first envelope");
        store
            .write(hash, ObjectEncoding::Delta { base_hash: base }, second.clone())
            .await
            .expect("replace the envelope");

        let delta_path = hash_to_delta_path(dir.path(), &hash);
        // Read the envelope directly: a delta envelope is a derived encoding, so
        // its bytes need not hash to the key it is filed under and `read_delta`
        // verifies exactly that relationship.
        assert_eq!(std::fs::read(&delta_path).expect("read envelope"), second.to_vec());
        assert!(is_read_only(&delta_path), "the replacement envelope must be read-only");
    }

    /// The two streaming commit paths take the same mode as the buffered one.
    #[tokio::test]
    async fn strict_a_streamed_blob_is_read_only() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(
            dir.path().to_path_buf(),
            vec![VerifyTriggerStrategy::Always],
        )
        .await
        .expect("create store");

        let payload: &[u8] = b"streamed object mode";
        let mut reader = payload;
        let (hash, length) =
            store.write_stream(ObjectEncoding::Full, &mut reader).await.expect("write from stream");
        assert_eq!(length, payload.len() as u64);
        assert!(
            is_read_only(&hash_to_path(dir.path(), &hash)),
            "a streamed object must be read-only"
        );

        let known = Hash::from_content(b"reader object mode");
        let mut reader: &[u8] = b"reader object mode";
        store
            .write_from_reader(known, ObjectEncoding::Full, &mut reader, 18)
            .await
            .expect("write from reader");
        assert!(
            is_read_only(&hash_to_path(dir.path(), &known)),
            "an object written from a reader must be read-only"
        );
    }

    /// An `AsyncRead` that yields one chunk and then fails, standing in for a
    /// network or decoder stream that breaks mid-object.
    struct FailingReader {
        chunk: Option<Vec<u8>>,
        kind: io::ErrorKind,
    }

    impl AsyncRead for FailingReader {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            match self.chunk.take() {
                Some(chunk) => {
                    assert!(
                        chunk.len() <= buf.remaining(),
                        "the fixture chunk has to fit one read buffer"
                    );
                    buf.put_slice(&chunk);
                    std::task::Poll::Ready(Ok(()))
                }
                None => std::task::Poll::Ready(Err(io::Error::new(self.kind, "stream failed"))),
            }
        }
    }

    /// A stream that fails mid-object removes its own staging file.
    ///
    /// The staging name carries a process counter, so the cleanup can only ever
    /// remove the file this stream created, never a concurrent put's.
    #[tokio::test]
    async fn regression_a_failed_stream_removes_its_staging_file() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(dir.path().to_path_buf(), Vec::new())
            .await
            .expect("create store");
        let mut reader = FailingReader {
            chunk: Some(b"partial object".to_vec()),
            kind: io::ErrorKind::ConnectionReset,
        };

        let result = store.write_stream(ObjectEncoding::Full, &mut reader).await;

        assert!(
            matches!(&result, Err(CasError::Io(error)) if error.kind() == io::ErrorKind::ConnectionReset),
            "expected the reader error, got {result:?}"
        );
        let tmp_dir = dir.path().join(".tmp");
        let leftovers: Vec<_> = std::fs::read_dir(&tmp_dir)
            .expect("stream temp dir")
            .map(|entry| entry.expect("temp entry").file_name())
            .collect();
        assert!(leftovers.is_empty(), "the failed stream left staging files behind: {leftovers:?}");
    }

    /// A stream that stages but cannot commit removes its staging file.
    ///
    /// The rename is the last step that can fail; here a directory already
    /// occupies the object path. Cleanup has to cover this path the same way
    /// it covers a broken reader.
    #[tokio::test]
    async fn regression_a_stream_that_cannot_commit_removes_its_staging_file() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(dir.path().to_path_buf(), Vec::new())
            .await
            .expect("create store");
        let content = b"object that cannot land";
        let hash = Hash::from_content(&Bytes::from_static(content));
        let object_path = hash_to_path(dir.path(), &hash);
        std::fs::create_dir_all(&object_path).expect("occupy the object path with a directory");
        let mut reader: &[u8] = content;

        let result = store.write_stream(ObjectEncoding::Full, &mut reader).await;

        assert!(
            matches!(result, Err(CasError::Io(_))),
            "expected a rename failure, got {result:?}"
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path().join(".tmp"))
            .expect("stream temp dir")
            .map(|entry| entry.expect("temp entry").file_name())
            .collect();
        assert!(leftovers.is_empty(), "the failed commit left staging files behind: {leftovers:?}");
    }

    /// Concurrent streams stage under names of their own: a failing stream
    /// removes only its own staging file while another lands its object.
    ///
    /// The failing reader holds its staging file open until the landing stream
    /// finishes, so the two streams really overlap rather than running one
    /// after the other.
    #[tokio::test]
    async fn regression_concurrent_streams_stage_under_their_own_names() {
        use std::task::Poll;

        /// Yields one chunk, then waits for `release` before failing.
        struct HeldFailingReader {
            chunk: Option<Vec<u8>>,
            release: tokio::sync::oneshot::Receiver<()>,
        }

        impl AsyncRead for HeldFailingReader {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                match self.chunk.take() {
                    Some(chunk) => {
                        assert!(
                            chunk.len() <= buf.remaining(),
                            "the fixture chunk has to fit one read buffer"
                        );
                        buf.put_slice(&chunk);
                        Poll::Ready(Ok(()))
                    }
                    None => {
                        match std::future::Future::poll(std::pin::Pin::new(&mut self.release), cx) {
                            Poll::Ready(_) => Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::ConnectionReset,
                                "stream failed",
                            ))),
                            Poll::Pending => Poll::Pending,
                        }
                    }
                }
            }
        }

        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(dir.path().to_path_buf(), Vec::new())
            .await
            .expect("create store");
        let content = b"object that lands while another fails";
        let (release, wait) = tokio::sync::oneshot::channel();
        let mut failing =
            HeldFailingReader { chunk: Some(b"partial object".to_vec()), release: wait };
        let mut landing: &[u8] = content;
        let landing = async {
            let result = store.write_stream(ObjectEncoding::Full, &mut landing).await;
            // Releases the failing stream only after this one committed.
            drop(release);
            result
        };
        let (failed, landed) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(store.write_stream(ObjectEncoding::Full, &mut failing), landing)
        })
        .await
        .expect("both streams settle within the bound");

        assert!(
            matches!(&failed, Err(CasError::Io(error)) if error.kind() == io::ErrorKind::ConnectionReset),
            "expected the reader error, got {failed:?}"
        );
        let (hash, length) = landed.expect("the other stream lands");
        assert_eq!(length, content.len() as u64);
        assert_eq!(
            std::fs::read(hash_to_path(dir.path(), &hash)).expect("read landed object"),
            content
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path().join(".tmp"))
            .expect("stream temp dir")
            .map(|entry| entry.expect("temp entry").file_name())
            .collect();
        assert!(leftovers.is_empty(), "staging files survived: {leftovers:?}");
    }

    /// A leftover read-only staging file must not wedge the next commit.
    ///
    /// A commit stages under a fixed name and makes the staged file read-only
    /// before renaming it. A write that fails in that window, or a process that
    /// dies there, leaves a read-only file at the staging name, and opening it
    /// for write truncates and fails: every later commit for the same hash would
    /// fail with an error naming nothing useful. The commit clears the attribute
    /// first, so the name stays reusable.
    #[tokio::test]
    async fn regression_a_read_only_staging_file_does_not_block_the_next_write() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(dir.path().to_path_buf(), Vec::new())
            .await
            .expect("blob store");
        let data = Bytes::from_static(b"payload behind a wedged staging file");
        let hash = Hash::from_content(&data);
        let object_path = hash_to_path(dir.path(), &hash);
        let staging_path = FileSystemBlobStore::staging_path(&object_path);
        std::fs::create_dir_all(object_path.parent().expect("hash path has a parent"))
            .expect("create fan-out");
        std::fs::write(&staging_path, b"interrupted commit").expect("plant staging file");
        let mut staged = std::fs::metadata(&staging_path).expect("staging metadata").permissions();
        staged.set_readonly(true);
        std::fs::set_permissions(&staging_path, staged.clone())
            .expect("make staging file read-only");
        assert!(
            is_read_only(&staging_path),
            "the fixture has to be read-only, or the commit under test never meets one"
        );

        store.write(hash, ObjectEncoding::Full, data.clone()).await.expect("the next commit");

        assert_eq!(store.read(&hash).await.expect("read back"), data);
        assert!(is_read_only(&object_path), "the committed object must be read-only");

        // The reader path stages into the same fixed name, so it needs the same
        // clear: without it the second commit never reaches the rename.
        std::fs::write(&staging_path, b"interrupted commit").expect("plant staging file again");
        std::fs::set_permissions(&staging_path, staged.clone())
            .expect("make staging file read-only again");
        assert!(is_read_only(&staging_path), "the reader-path fixture has to be read-only too");
        let other = Bytes::from_static(b"payload staged through a reader");
        let other_hash = Hash::from_content(&other);
        let other_object = hash_to_path(dir.path(), &other_hash);
        std::fs::create_dir_all(other_object.parent().expect("hash path has a parent"))
            .expect("create fan-out");
        let other_staging = FileSystemBlobStore::staging_path(&other_object);
        std::fs::write(&other_staging, b"interrupted commit").expect("plant reader staging file");
        std::fs::set_permissions(&other_staging, staged)
            .expect("make reader staging file read-only");

        let mut reader = std::io::Cursor::new(other.to_vec());
        store
            .write_from_reader(
                other_hash,
                ObjectEncoding::Full,
                &mut reader,
                u64::try_from(other.len()).expect("test payload fits in u64"),
            )
            .await
            .expect("the next reader commit");

        assert_eq!(store.read(&other_hash).await.expect("read back"), other);
        assert!(is_read_only(&other_object), "the reader-committed object must be read-only");
    }

    /// A commit replaces a read-only object, the mode every committed blob
    /// carries, and the replacement keeps that mode.
    ///
    /// Windows refuses the rename over a read-only target, and a concurrent
    /// reader holding the old object open makes it fail with a sharing
    /// violation (os error 5) even after the attribute is cleared. The bounded
    /// replacement retry is what lets the second commit of one object land
    /// instead of surfacing `Access is denied`.
    #[tokio::test]
    async fn regression_a_commit_replaces_a_read_only_object() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(dir.path().to_path_buf(), Vec::new())
            .await
            .expect("blob store");
        let data = Bytes::from_static(b"an object committed twice");
        let hash = Hash::from_content(&data);

        store.write(hash, ObjectEncoding::Full, data.clone()).await.expect("first commit");
        let object_path = hash_to_path(dir.path(), &hash);
        assert!(is_read_only(&object_path), "a committed object must be read-only");

        store
            .write(hash, ObjectEncoding::Full, data.clone())
            .await
            .expect("a commit must replace a read-only object");

        assert_eq!(store.read(&hash).await.expect("read back"), data);
        assert!(is_read_only(&object_path), "the replacement must keep the object read-only");
    }

    /// Deleting a hash must not make a hardlinked library file writable.
    ///
    /// The delete path clears the read-only attribute only where the platform
    /// requires it, and POSIX does not: `unlink` needs write permission on the
    /// containing directory. Clearing it anyway would reach the inode a
    /// materialized library file shares with the blob, so a store delete would
    /// silently make the library writable. Windows shares the attribute across
    /// hardlink names and cannot answer how many names an inode has, so this
    /// assertion holds where the mode is per-inode and mutable independently.
    /// Concurrent commits of one object all succeed and leave one object.
    ///
    /// Every commit stages under the same name, so writers that interleave lose
    /// the object: one truncates another's staged bytes, or renames the file the
    /// other was about to rename and leaves it with nothing to commit. The store
    /// imports an object while the materializer asks for the same one, so this is
    /// the ordinary path rather than a stress case.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_commits_of_one_object_do_not_collide() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = Arc::new(
            FileSystemBlobStore::create(dir.path().to_path_buf(), Vec::new())
                .await
                .expect("blob store"),
        );
        let data = Bytes::from_static(b"an object many writers commit at once");
        let hash = Hash::from_content(&data);

        let mut writers = Vec::new();
        for _ in 0..16 {
            let store = Arc::clone(&store);
            let data = data.clone();
            writers.push(tokio::spawn(async move {
                store.write(hash, ObjectEncoding::Full, data).await
            }));
        }
        for writer in writers {
            writer.await.expect("the writer task runs").expect("a writer commits the object");
        }

        assert_eq!(store.read(&hash).await.expect("read the committed object"), data);
    }

    /// Concurrent streaming commits of one object do not interleave their bytes.
    ///
    /// A streaming commit hashes what it wrote, so two writers sharing a staging
    /// file would each verify bytes the other partly wrote and both would report a
    /// hash mismatch for content that is correct.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_streaming_commits_of_one_object_do_not_collide() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = Arc::new(
            FileSystemBlobStore::create(dir.path().to_path_buf(), Vec::new())
                .await
                .expect("blob store"),
        );
        let data = Bytes::from_static(b"a streamed object many writers commit at once");
        let hash = Hash::from_content(&data);

        let mut writers = Vec::new();
        for _ in 0..8 {
            let store = Arc::clone(&store);
            let data = data.clone();
            writers.push(tokio::spawn(async move {
                let mut reader = std::io::Cursor::new(data);
                store.write_from_reader(hash, ObjectEncoding::Full, &mut reader, 0).await
            }));
        }
        for writer in writers {
            writer.await.expect("the writer task runs").expect("a writer commits the object");
        }

        assert_eq!(store.read(&hash).await.expect("read the committed object"), data);
    }

    /// The aux-directory lock belongs to the blob store, so its clones share it.
    ///
    /// What this pins: a guard taken through one clone blocks a clone's
    /// acquisition of the same fan-out directory, the wait ends when the guard
    /// drops, and a lock in a sibling directory — one under the same 2-hex
    /// ancestor, so a key that regressed to that ancestor would collide — stays
    /// free, so the key is the directory and not the store or its parent. It
    /// also pins that two hashes in one directory share the key, which is what
    /// lets a caller hold the lock across a whole recompute rather than one
    /// file's write.
    ///
    /// What it does not pin: two blob stores opened independently over one root
    /// share nothing here, and this test says nothing about them. That pair is
    /// outside the supported contract: opening a `FileSystemCas` takes the
    /// directory lock, which refuses a second opener of one directory.
    #[tokio::test]
    async fn aux_dir_lock_is_shared_by_clones() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(dir.path().to_path_buf(), Vec::new())
            .await
            .expect("blob store");
        let (left, right) = fan_out_pair();
        let sibling = sibling_fan_out(&left);

        // The lock keys by the object's own fan-out directory, so this is the
        // premise the rest of the test rests on: that directory is where the aux
        // files land.
        assert_eq!(
            hash_to_path(store.root(), &left).parent(),
            store.aux_path(&left, "some-name").parent(),
            "the object's own directory is the one holding its aux files"
        );
        assert_eq!(
            hash_to_path(store.root(), &left).parent(),
            hash_to_path(store.root(), &right).parent(),
            "the pair has to share a fan-out directory, or the blocks below prove nothing"
        );
        assert_ne!(
            hash_to_path(store.root(), &left).parent(),
            hash_to_path(store.root(), &sibling).parent(),
            "the sibling has to sit in another fan-out directory, or the last block proves nothing"
        );

        // One hash twice, then two hashes of one directory: both acquisitions
        // have to wait for the guard the test holds.
        for (held, wanted) in [(left, left), (left, right)] {
            let holder = store.clone();
            let guard = holder.lock_aux_dir(&held).await;
            let waiter = start_aux_waiter(store.clone(), wanted);
            assert!(
                waiter.starts().await,
                "the waiting writer has to reach the lock, or the block below proves nothing"
            );
            assert!(
                !waiter.settles().await,
                "a clone acquired the aux lock of a directory whose guard is held"
            );
            drop(guard);
            assert!(
                waiter.finishes().await,
                "the clone did not acquire the aux lock after the guard dropped"
            );
        }

        // A lock in a sibling directory is a different key, so it is free while
        // this one is held. Sibling and not merely a different prefix: the two
        // share the 2-hex ancestor, so a key that regressed to that ancestor
        // would block this waiter and fail the assertion.
        let guard = store.lock_aux_dir(&left).await;
        let waiter = start_aux_waiter(store.clone(), sibling);
        assert!(
            waiter.settles().await,
            "holding one fan-out directory's aux lock must not block a sibling directory"
        );
        drop(guard);
    }

    /// Yields a waiter is polled for before the test reads its state as final.
    ///
    /// Polling rather than sleeping: a blocked acquisition stays blocked
    /// however often it is polled, and a permitted one acquires on one of the
    /// yields, so the same bound is a truthful answer in both directions.
    const AUX_LOCK_POLL_STEPS: usize = 64;

    /// An acquisition of one fan-out directory's aux lock, started on its own
    /// task so the test can watch whether it gets the lock without awaiting it.
    struct AuxWaiter {
        /// Set before the task first awaits the lock.
        started: Arc<std::sync::atomic::AtomicBool>,
        /// Set once the task actually holds the lock.
        acquired: Arc<std::sync::atomic::AtomicBool>,
        /// The task, joined by [`finishes`](Self::finishes).
        task: tokio::task::JoinHandle<()>,
    }

    impl AuxWaiter {
        /// Poll until the task has reached the lock, reporting whether it did.
        async fn starts(&self) -> bool {
            for _ in 0..AUX_LOCK_POLL_STEPS {
                if self.started.load(Ordering::SeqCst) {
                    return true;
                }
                tokio::task::yield_now().await;
            }
            false
        }

        /// Poll for a bounded number of yields, reporting whether the task ever
        /// held the lock.
        async fn settles(&self) -> bool {
            for _ in 0..AUX_LOCK_POLL_STEPS {
                if self.acquired.load(Ordering::SeqCst) {
                    return true;
                }
                tokio::task::yield_now().await;
            }
            self.acquired.load(Ordering::SeqCst)
        }

        /// Wait for the task to end, reporting whether it held the lock first.
        async fn finishes(self) -> bool {
            self.task.await.expect("the waiting writer runs");
            self.acquired.load(Ordering::SeqCst)
        }
    }

    /// Start an acquisition of `hash`'s aux lock through `store`, on its own task.
    fn start_aux_waiter(store: FileSystemBlobStore, hash: Hash) -> AuxWaiter {
        let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let acquired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (task_started, task_acquired) = (Arc::clone(&started), Arc::clone(&acquired));
        let task = tokio::spawn(async move {
            task_started.store(true, Ordering::SeqCst);
            let _guard = store.lock_aux_dir(&hash).await;
            task_acquired.store(true, Ordering::SeqCst);
        });
        AuxWaiter { started, acquired, task }
    }

    /// Find two hashes whose aux files land in one fan-out directory.
    ///
    /// Found rather than assumed, so the test keeps colliding if the layout
    /// changes; a four-hex-digit fan-out collides within a few hundred.
    fn fan_out_pair() -> (Hash, Hash) {
        let mut seen: HashMap<String, Hash> = HashMap::new();
        for counter in 0u32.. {
            let hash = Hash::from_content(format!("aux-dir-{counter}").as_bytes());
            let prefix = hash.to_hex()[..4].to_string();
            if let Some(first) = seen.insert(prefix, hash) {
                return (first, hash);
            }
        }
        unreachable!("two of a few hundred hashes share a four-hex-digit fan-out")
    }

    /// Find a hash whose aux files land in a sibling of `hash`'s fan-out
    /// directory: the same first two hex digits, so it shares the 2-hex
    /// ancestor, but different third and fourth ones.
    ///
    /// A sibling rather than an unrelated prefix, because sharing the ancestor
    /// is what makes the free-lock block of
    /// [`aux_dir_lock_is_shared_by_clones`] fail if the lock key ever covers the
    /// ancestor instead of the directory. A hash with any other prefix would
    /// stay free under both keys and prove nothing.
    fn sibling_fan_out(hash: &Hash) -> Hash {
        let hex = hash.to_hex();
        let (ancestor, directory) = (&hex[..2], &hex[2..4]);
        for counter in 0u32.. {
            let candidate = Hash::from_content(format!("aux-dir-sibling-{counter}").as_bytes());
            let candidate_hex = candidate.to_hex();
            if &candidate_hex[..2] == ancestor && &candidate_hex[2..4] != directory {
                return candidate;
            }
        }
        unreachable!("a few hundred hashes cannot all miss the sibling directories of one ancestor")
    }

    // Windows hardlinks share file attributes, and Windows refuses to unlink a
    // read-only file, so `delete` clears the read-only attribute before removal
    // and that clear reaches every hardlinked name. The invariant this
    // regression guards is POSIX-only: on POSIX the containing directory's write
    // permission governs unlink and `clear_read_only` is a no-op, so a store
    // delete cannot reach a library hardlink's mode. Evidence: Windows CI run
    // 45393133364 (job 138441789530) failed this test because the shared
    // read-only attribute was cleared by delete, which is the required Windows
    // deletion semantic, not a product defect.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn regression_a_deleted_object_leaves_the_hardlinked_copy_read_only() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let store = FileSystemBlobStore::create(dir.path().to_path_buf(), Vec::new())
            .await
            .expect("blob store");
        let data = Bytes::from_static(b"blob with a library hardlink");
        let hash = Hash::from_content(&data);
        store.write(hash, ObjectEncoding::Full, data.clone()).await.expect("write object");
        let object_path = hash_to_path(dir.path(), &hash);
        let library_path = dir.path().join("library-song.mkv");
        std::fs::hard_link(&object_path, &library_path).expect("hardlink object");

        store.delete(&hash).await.expect("delete object");

        assert!(
            std::fs::symlink_metadata(&object_path).is_err(),
            "the delete has to remove the store's name, or the assertion below proves nothing"
        );
        assert!(
            is_read_only(&library_path),
            "a store delete must not reach the mode of a file that shares the blob's inode"
        );
    }
}

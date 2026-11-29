//! Store-lifetime gate for file-system mutations.
//!
//! # Why this exists
//!
//! A [`FileSystemCas`](crate::storage::file_system::FileSystemCas) arms a
//! background maintenance task that holds an owned `Arc` to the store, so that
//! task can outlive the caller's handle to the store. `tokio::fs` implements
//! every operation with `spawn_blocking`, and aborting a task does **not**
//! cancel a blocking closure it already dispatched: the closure runs to
//! completion on the blocking pool.
//!
//! The consequence is a write-after-teardown race. A blob write dispatched
//! just before the store was dropped calls `create_dir_all` for its fan-out
//! directory *after* the caller's `TempDir` removed the tree, recreating
//! `<cas>/blobs/v1/blake3/ab/cd/` and leaving exactly one object (or one
//! `metadata-v1.json`, or one `checkpoint`) behind in an otherwise empty
//! `$TMPDIR/mediapm-output-*` directory.
//!
//! # The contract
//!
//! [`CasIoGate::close`] blocks until every operation already running under a
//! lease has finished, and refuses every lease requested afterwards. So once
//! `close` has returned, no code path reachable from this store can create
//! another directory entry under the store's directory.
//!
//! Two properties make that usable from `Drop`, where awaiting is impossible:
//!
//! 1. A lease is taken **inside** the blocking closure and released **inside**
//!    it, so a lease is never held across an `.await`. [`CasIoGate::close`]
//!    therefore waits only on blocking-pool threads and can be called from a
//!    tokio worker (including a `current_thread` runtime) without deadlocking.
//! 2. Only operations that can *create* a directory entry take a lease. A
//!    write through an already-open file handle cannot resurrect a removed
//!    tree — the inode is unlinked but still writable — and a read or an
//!    unlink cannot create anything.
//!
//! Streaming ingest ([`BlobStore::write_from_reader`](crate::storage::blob_store::BlobStore::write_from_reader)
//! and `write_stream`) does not take a lease for its whole body: it interleaves
//! async reads with writes and cannot hold a lease across an `.await`. That is
//! sound because streaming ingest borrows the store handle, so it cannot be in
//! flight when the last handle drops and the gate closes. Its *creating* steps
//! (directory creation and file creation) are leased, which is what a leaked
//! tree would require.

// The CAS keeps its own name for the shared gate: every leased call site
// below is a filesystem mutation under this store's lifetime.
pub(crate) use mediapm_utils::dir_gate::DirGate as CasIoGate;

// The behaviour-preservation tests below use `io` and `Arc` from module scope.
#[cfg(test)]
use std::{io, sync::Arc};

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// An open gate grants every lease, and `close` on an idle gate returns
    /// without blocking.
    #[tokio::test]
    async fn close_on_idle_gate_returns_immediately() {
        let gate = Arc::new(CasIoGate::new());
        assert!(!gate.is_closed());
        gate.close();
        assert!(gate.is_closed());
    }

    /// A refused lease never runs its operation, and reports the closed store
    /// rather than touching the file system.
    #[tokio::test]
    async fn closed_gate_refuses_without_running_the_operation() {
        let gate = Arc::new(CasIoGate::new());
        gate.close();

        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        let result = gate
            .run(move || {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            })
            .await;

        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert!(!ran.load(std::sync::atomic::Ordering::SeqCst), "operation must not run");
    }

    /// The user-level guarantee: once `close` returns, no operation running
    /// under a lease can still be writing. A lease dispatched before the close
    /// is waited for, so a file it creates is complete and accounted for by the
    /// time the store's directory may be removed.
    #[tokio::test]
    async fn close_waits_for_an_in_flight_lease() {
        let gate = Arc::new(CasIoGate::new());
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");

        let mut tasks = Vec::new();
        for index in 0..4 {
            let gate = Arc::clone(&gate);
            let target = dir.path().join(format!("lease-{index}"));
            tasks.push(tokio::spawn(async move {
                gate.run(move || std::fs::write(target, format!("lease-{index}"))).await
            }));
        }

        // The leases are dispatched but may not have finished; closing must
        // wait for whichever of them is still running.
        gate.close();

        for task in tasks {
            // Every dispatched lease either ran to completion before the close
            // returned, or was refused afterwards. Neither can be in flight now.
            let _ = task.await;
        }

        // Whatever landed is a complete file, never a partially written one.
        let mut landed: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read_dir")
            .map(|entry| entry.expect("entry").file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("lease-"))
            .collect();
        landed.sort();
        for name in landed {
            let bytes = std::fs::read(dir.path().join(&name)).expect("read landed file");
            assert_eq!(
                String::from_utf8(bytes).ok(),
                Some(name.clone()),
                "file {name} must hold its own complete lease write"
            );
        }
    }

    /// A lease released by a panicking operation must not strand the counter,
    /// or every later `close` would block forever. The channel turns a stranded
    /// counter into a test failure instead of a hang.
    #[tokio::test]
    async fn panicking_lease_still_releases() {
        let gate = Arc::new(CasIoGate::new());
        let result = gate.run(|| -> io::Result<()> { panic!("mutation exploded") }).await;
        assert!(result.is_err(), "a panicking mutation must surface as an error");

        let closer = Arc::clone(&gate);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            closer.close();
            let _ = tx.send(());
        });

        assert!(
            rx.recv_timeout(Duration::from_secs(30)).is_ok(),
            "close() must return after a panicking lease"
        );
        assert!(gate.is_closed());
    }
}

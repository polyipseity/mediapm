//! Store-lifetime gate for directory-entry mutations.
//!
//! # Why this exists
//!
//! A filesystem-backed store can arm a background maintenance task that
//! holds an owned `Arc` to the store, so that task can outlive the caller's
//! handle to the store. `tokio::fs` implements every operation with
//! `spawn_blocking`, and aborting a task does **not** cancel a blocking closure
//! it already dispatched: the closure runs to completion on the blocking pool.
//!
//! The consequence is a write-after-teardown race. A write dispatched just
//! before the store was dropped calls `create_dir_all` for its fan-out
//! directory *after* the caller removed the tree, recreating part of the
//! store's directory layout in an otherwise empty temporary directory.
//!
//! # The contract
//!
//! [`DirGate::close`] blocks until every operation already running under a
//! lease has finished, and refuses every lease requested afterwards. So once
//! `close` has returned, no code path reachable from the owning store can
//! create another directory entry under the store's directory.
//!
//! Two properties make that usable from `Drop`, where awaiting is impossible:
//!
//! 1. A lease is taken **inside** the blocking closure and released **inside**
//!    it, so a lease is never held across an `.await`. [`DirGate::close`]
//!    therefore waits only on blocking-pool threads and can be called from a
//!    tokio worker (including a `current_thread` runtime) without deadlocking.
//! 2. Only operations that can *create* a directory entry take a lease. A
//!    write through an already-open file handle cannot resurrect a removed
//!    tree — the inode is unlinked but still writable — and a read or an
//!    unlink cannot create anything.
//!
//! Streaming ingest cannot hold a lease across its whole body: it interleaves
//! async reads with writes. It borrows the store handle, so it cannot be in
//! flight when the last handle drops and the gate closes; its *creating* steps
//! (directory creation and file creation) are leased, which is what a leaked
//! tree would require.

use std::io;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use tokio::task::JoinError;

/// Error message returned to a mutation refused because the store is closed.
const CLOSED_MESSAGE: &str = "CAS store is closed: filesystem mutations are refused";

/// Number of leases that are currently running.
type InFlight = u32;

/// Gate state: whether the store is closed and how many leases are running.
#[derive(Default)]
struct GateState {
    /// `true` once [`DirGate::close`] has been called. No new lease is granted
    /// after this flips.
    closed: bool,
    /// Leases currently running. Each running lease blocks [`DirGate::close`]
    /// from returning.
    in_flight: InFlight,
}

/// Lease-counting gate that separates a store's file-system mutations from the
/// store's own destruction.
///
/// See the [module documentation](self) for the teardown race this prevents
/// and the two properties that make it safe to use from `Drop`.
pub struct DirGate {
    state: Mutex<GateState>,
    /// Signalled when `in_flight` reaches zero while `closed` is set.
    quiesced: Condvar,
}

impl DirGate {
    /// Create an open gate. Every lease is granted until [`Self::close`] is
    /// called.
    #[must_use]
    pub fn new() -> Self {
        Self { state: Mutex::new(GateState::default()), quiesced: Condvar::new() }
    }

    /// Return `true` once the gate has been closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// Run `op` on the blocking pool under a mutation lease.
    ///
    /// The lease is taken and released inside the blocking closure, never
    /// across an `.await`, so awaiting this future from `Drop`'s caller cannot
    /// deadlock and [`Self::close`] only ever waits on blocking-pool threads.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::BrokenPipe`] without running `op` when the
    /// gate is already closed, and propagates whatever `op` returns otherwise.
    /// A panicked blocking closure surfaces as [`io::ErrorKind::Other`].
    pub async fn run<T, F>(self: &Arc<Self>, op: F) -> io::Result<T>
    where
        F: FnOnce() -> io::Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let gate = Arc::clone(self);
        match tokio::task::spawn_blocking(move || {
            let Some(lease) = gate.acquire() else {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, CLOSED_MESSAGE));
            };
            let result = op();
            // Explicit release rather than relying on `lease` going out of
            // scope: on the panic path the `Drop` impl releases too, and
            // releasing twice is impossible because the lease is moved.
            drop(lease);
            result
        })
        .await
        {
            Ok(result) => result,
            Err(join_error) => Err(join_error_to_io(&join_error)),
        }
    }

    /// Close the gate and block until every running lease has finished.
    ///
    /// After this returns, no code path reachable from the owning store can
    /// create another directory entry under the store's directory: running
    /// operations have completed, and further ones are refused.
    ///
    /// This blocks the calling thread. It is called from `Drop` on a tokio
    /// worker, which is safe because the leases it waits for are released from
    /// blocking-pool threads rather than from runtime tasks.
    pub fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        while state.in_flight > 0 {
            state = self.quiesced.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Take a lease, or return `None` when the gate is closed.
    fn acquire(&self) -> Option<MutationLease<'_>> {
        let mut state = self.lock();
        if state.closed {
            return None;
        }
        state.in_flight += 1;
        Some(MutationLease { gate: self })
    }

    /// Give back a lease, waking [`Self::close`] when the last one returns.
    fn release(&self) {
        let mut state = self.lock();
        state.in_flight -= 1;
        if state.closed && state.in_flight == 0 {
            self.quiesced.notify_all();
        }
    }

    /// Lock the gate state, recovering from poisoning.
    ///
    /// A panic inside a leased operation unwinds through [`MutationLease`]'s
    /// `Drop`, which releases the lease, so the counter cannot be stranded at a
    /// non-zero value by a panic. The guarded state is a flag and a counter
    /// with no cross-field invariant to violate, so recovering the guard keeps
    /// a single panicked operation from turning every later operation into a
    /// panic.
    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Default for DirGate {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for DirGate {
    /// Report the gate's observable state: whether it is closed and how many
    /// leases are running.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.lock();
        f.debug_struct("DirGate")
            .field("closed", &state.closed)
            .field("in_flight", &state.in_flight)
            .finish()
    }
}

/// RAII lease held for the duration of one blocking mutation.
///
/// Dropping the lease returns it to the gate, including while unwinding from a
/// panic inside the mutation.
struct MutationLease<'a> {
    gate: &'a DirGate,
}

impl Drop for MutationLease<'_> {
    fn drop(&mut self) {
        self.gate.release();
    }
}

/// Map a blocking-task failure to an I/O error.
///
/// A [`JoinError`] here means the blocking closure panicked (or the runtime
/// shut down before running it); the operation's own error, if any, would have
/// been returned as `Ok`.
fn join_error_to_io(error: &JoinError) -> io::Error {
    if error.is_panic() {
        io::Error::other("file-system mutation task panicked")
    } else {
        io::Error::other("file-system mutation task was cancelled")
    }
}

#[cfg(test)]
mod tests {
    use super::DirGate;
    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    /// `is_closed` must distinguish an open gate from a closed one. A wrong
    /// constant flag would make both teardown and normal operation observable
    /// as the same state.
    #[tokio::test]
    async fn is_closed_reports_open_then_closed() {
        let gate = Arc::new(DirGate::new());
        assert!(!gate.is_closed());

        gate.close();
        assert!(gate.is_closed());
    }

    /// A lease requested after close must surface the closed-store error and
    /// must not run its closure: running it could recreate a removed tree.
    #[tokio::test]
    async fn closed_gate_refuses_without_running_the_operation() {
        let gate = Arc::new(DirGate::new());
        gate.close();

        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        let result = gate
            .run(move || {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            })
            .await;

        let error = result.expect_err("closed gate must refuse the lease");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(error.to_string(), "CAS store is closed: filesystem mutations are refused");
        assert!(!ran.load(Ordering::SeqCst), "the refused operation must not run");
    }

    /// `close` must block until a lease acquired before it finishes, so a
    /// directory removed after `close` cannot be recreated by that lease.
    #[tokio::test]
    async fn close_waits_for_a_lease_acquired_before_it() {
        let gate = Arc::new(DirGate::new());
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let finished = Arc::new(AtomicBool::new(false));
        let finished_by_op = Arc::clone(&finished);

        let op_gate = Arc::clone(&gate);
        let run = tokio::spawn(async move {
            op_gate
                .run(move || {
                    started_tx.send(()).expect("announce lease");
                    release_rx.recv().expect("release lease");
                    finished_by_op.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .await
        });

        tokio::task::spawn_blocking(move || started_rx.recv())
            .await
            .expect("started waiter")
            .expect("lease started");

        let closer = Arc::clone(&gate);
        let close = tokio::task::spawn_blocking(move || closer.close());
        tokio::time::timeout(Duration::from_secs(5), async {
            while !gate.is_closed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("close flips the closed flag promptly");

        assert!(!close.is_finished(), "close must wait for the in-flight lease");
        release_tx.send(()).expect("release lease");
        close.await.expect("close task");
        run.await.expect("run task").expect("leased operation");
        assert!(finished.load(Ordering::SeqCst));
    }

    /// A panic in a leased closure must release the lease, or `close` would
    /// wait forever and teardown could never finish.
    #[tokio::test]
    async fn panicking_operation_releases_its_lease() {
        let gate = Arc::new(DirGate::new());
        let result = gate.run(|| -> io::Result<()> { panic!("mutation exploded") }).await;
        assert!(result.is_err(), "the panic must surface as an error");

        let closer = Arc::clone(&gate);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            closer.close();
            let _ = tx.send(());
        });

        assert!(
            rx.recv_timeout(Duration::from_secs(30)).is_ok(),
            "close must return after a panicking lease"
        );
        assert!(gate.is_closed());
    }

    /// A lease held across the `.await` in `run` would strand a
    /// `current_thread` runtime: `close` would block the only thread that can
    /// resume the lease. Releasing from a separate OS thread turns that into a
    /// deterministic check that the lease lives inside the blocking closure.
    #[tokio::test(flavor = "current_thread")]
    async fn close_from_current_thread_runtime_does_not_wait_on_runtime_progress() {
        let gate = Arc::new(DirGate::new());
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let watchdog_gate = Arc::clone(&gate);
        let watchdog = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while !watchdog_gate.is_closed() && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            let _ = release_tx.send(());
        });

        let op_gate = Arc::clone(&gate);
        let run = tokio::spawn(async move {
            op_gate
                .run(move || {
                    started_tx.send(()).expect("announce lease");
                    release_rx.recv().expect("release lease");
                    Ok(())
                })
                .await
        });

        tokio::task::spawn_blocking(move || started_rx.recv())
            .await
            .expect("started waiter")
            .expect("lease started");

        gate.close();
        watchdog.join().expect("release watchdog");
        run.await.expect("run task").expect("leased operation");
    }
}

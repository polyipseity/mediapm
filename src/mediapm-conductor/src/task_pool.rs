//! Uniform task pool for conductor-side parallel work.
//!
//! One [`TaskPool`] handle carries both kinds of parallelism the conductor
//! needs, and nothing classifies work beyond that split:
//!
//! - [`TaskPool::spawn_io`] runs async futures. They all start by default; an
//!   optional cap (`MEDIAPM_TOOL_PROVISION_CONCURRENCY`,
//!   `MEDIAPM_SOURCE_FETCH_CONCURRENCY`) queues them instead.
//! - [`TaskPool::spawn_cpu`] runs synchronous closures on one process-wide
//!   blocking pool sized to [`std::thread::available_parallelism`], started on
//!   first use, so CPU-bound work never widens past the host's cores and two
//!   live pools share the same workers.
//!
//! [`TaskPool::cancel`] stops queued work and drops running IO futures at
//! their next await point. A running CPU closure cannot be dropped, so it runs
//! to completion at its own cancellation checkpoints
//! ([`TaskPool::is_cancelled`]) while [`TaskPool::join`] waits for it and for
//! every temp dir it owns through RAII.

use std::collections::VecDeque;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::thread;

use tokio::sync::mpsc;
use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore, oneshot, watch};

/// Environment override for how many tool-provisioning entries start at once.
pub const ENV_TOOL_PROVISION_CONCURRENCY: &str = "MEDIAPM_TOOL_PROVISION_CONCURRENCY";

/// Environment override for how many source fetches start at once.
pub const ENV_SOURCE_FETCH_CONCURRENCY: &str = "MEDIAPM_SOURCE_FETCH_CONCURRENCY";

/// Reads one optional concurrency cap from the environment.
///
/// Unset means no cap: every task starts. A positive integer caps starts. A
/// zero value also means no cap, as documented on the env constants. A
/// non-numeric or non-Unicode value is ignored with a warning, since silently
/// disabling the cap would hide a typo.
fn io_cap_from_env(name: &str) -> Option<usize> {
    let raw = std::env::var_os(name)?;
    let Some(value) = raw.to_str() else {
        tracing::warn!(env = name, "ignoring non-Unicode concurrency cap");
        return None;
    };
    match value.parse::<usize>() {
        Ok(cap) if cap > 0 => Some(cap),
        Ok(_) => None,
        Err(_) => {
            tracing::warn!(env = name, value, "ignoring non-numeric concurrency cap");
            None
        }
    }
}

/// Returns the optional cap on concurrently starting tool-provisioning work.
#[must_use]
pub fn tool_provisioning_io_cap() -> Option<usize> {
    io_cap_from_env(ENV_TOOL_PROVISION_CONCURRENCY)
}

/// Returns the optional cap on concurrently starting source fetches.
#[must_use]
pub fn source_fetch_io_cap() -> Option<usize> {
    io_cap_from_env(ENV_SOURCE_FETCH_CONCURRENCY)
}

/// The outcome of one pooled task.
#[derive(Debug, PartialEq, Eq)]
pub enum TaskOutcome<T> {
    /// The task ran to completion.
    Completed(T),
    /// The task never started, or an IO future stopped at a cancellation
    /// point.
    Cancelled,
    /// The task panicked.
    Panicked,
}

/// Handle to one task submitted to a [`TaskPool`].
pub struct TaskHandle<T> {
    /// How this task reports its outcome.
    inner: HandleInner<T>,
}

/// The two ways a pooled task reports back.
enum HandleInner<T> {
    /// An IO future running on the async runtime.
    Io(tokio::task::JoinHandle<Option<T>>),
    /// A CPU closure (or a spawn that was cancelled before it started)
    /// reporting through a oneshot channel.
    Signalled(oneshot::Receiver<TaskOutcome<T>>),
}

impl<T> TaskHandle<T> {
    /// A handle for a task that was never submitted.
    fn cancelled() -> Self {
        let (_sender, receiver) = oneshot::channel();
        Self { inner: HandleInner::Signalled(receiver) }
    }

    /// Waits for the task and returns its outcome.
    ///
    /// A task cancelled before or while running reports
    /// [`TaskOutcome::Cancelled`]; a panicking task reports
    /// [`TaskOutcome::Panicked`].
    pub async fn wait(self) -> TaskOutcome<T> {
        match self.inner {
            HandleInner::Io(handle) => match handle.await {
                Ok(Some(value)) => TaskOutcome::Completed(value),
                Ok(None) => TaskOutcome::Cancelled,
                Err(error) if error.is_cancelled() => TaskOutcome::Cancelled,
                Err(_) => TaskOutcome::Panicked,
            },
            HandleInner::Signalled(receiver) => receiver.await.unwrap_or(TaskOutcome::Cancelled),
        }
    }
}

/// One type-erased CPU job.
type CpuJob = Box<dyn FnOnce() + Send + 'static>;

/// A queued job plus the pool accounting it belongs to.
struct QueuedJob {
    /// The pool that submitted this job.
    pool: Arc<PoolJobs>,
    /// The closure, taken when it runs and dropped unrun on cancellation.
    work: Option<CpuJob>,
}

impl QueuedJob {
    /// Runs the closure unless its pool was cancelled first.
    fn run(mut self) {
        match self.work.take() {
            Some(work) if !self.pool.cancelled.load(Ordering::Acquire) => work(),
            _ => {}
        }
    }
}

impl Drop for QueuedJob {
    fn drop(&mut self) {
        // An unrun closure is dropped here; its handle then reports
        // `Cancelled`.
        self.work.take();
        if self.pool.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            // `notify_one` stores a permit when no joiner waits yet, so the
            // wakeup cannot fall between `wait_idle`'s check and its await.
            self.pool.idle.notify_one();
        }
    }
}

/// Per-pool CPU accounting inside the shared worker pool.
struct PoolJobs {
    /// Distinguishes this pool's queued jobs when draining.
    id: u64,
    /// Queued plus running jobs of this pool.
    pending: AtomicUsize,
    /// Wakes async joiners when [`Self::pending`] reaches zero.
    idle: Notify,
    /// Set by [`TaskPool::join`] under the queue lock; nothing is accepted
    /// afterwards.
    closed: AtomicBool,
    /// The pool's cancellation flag, checked before each job starts.
    cancelled: Arc<AtomicBool>,
}

/// State shared by every pool and the process-wide worker threads.
struct CpuShared {
    /// Queued jobs, oldest first.
    queue: Mutex<VecDeque<QueuedJob>>,
    /// Signals a worker that a job was queued.
    available: Condvar,
    /// How many workers have been started.
    workers: AtomicUsize,
    /// Source of [`PoolJobs::id`].
    next_pool_id: AtomicU64,
    /// How many CPU closures run at once.
    parallelism: usize,
}

impl CpuShared {
    /// Returns the process-wide worker state, creating it on first use.
    fn global() -> &'static Arc<Self> {
        static SHARED: OnceLock<Arc<CpuShared>> = OnceLock::new();
        SHARED.get_or_init(|| {
            let parallelism =
                thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
            Arc::new(Self {
                queue: Mutex::new(VecDeque::new()),
                available: Condvar::new(),
                workers: AtomicUsize::new(0),
                next_pool_id: AtomicU64::new(0),
                parallelism,
            })
        })
    }

    /// Starts the worker threads once, on the first CPU job.
    ///
    /// The queue lock is the gate, so concurrent first submissions start the
    /// workers exactly once. The threads live until the process exits and are
    /// shared by every pool.
    ///
    /// # Panics
    ///
    /// Panics when the host refuses to create a worker thread.
    fn ensure_workers(self: &Arc<Self>) {
        if self.workers.load(Ordering::Acquire) > 0 {
            return;
        }
        let _queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        if self.workers.load(Ordering::Acquire) > 0 {
            return;
        }
        for index in 0..self.parallelism {
            let worker_shared = Arc::clone(self);
            drop(
                thread::Builder::new()
                    .name(format!("mediapm-task-pool-{index}"))
                    .spawn(move || worker(&worker_shared))
                    .unwrap_or_else(|error| {
                        panic!("failed to spawn task-pool worker {index}: {error}")
                    }),
            );
            self.workers.fetch_add(1, Ordering::AcqRel);
        }
    }
}

/// This pool's handle to the shared CPU workers.
struct CpuPool {
    /// The process-wide worker state.
    shared: Arc<CpuShared>,
    /// This pool's accounting and cancellation flag.
    jobs: Arc<PoolJobs>,
}

impl CpuPool {
    /// Attaches to the shared workers without starting them.
    fn new(cancelled: Arc<AtomicBool>) -> Self {
        let shared = Arc::clone(CpuShared::global());
        let id = shared.next_pool_id.fetch_add(1, Ordering::Relaxed);
        Self {
            shared,
            jobs: Arc::new(PoolJobs {
                id,
                pending: AtomicUsize::new(0),
                idle: Notify::new(),
                closed: AtomicBool::new(false),
                cancelled,
            }),
        }
    }

    /// Returns how many CPU closures run at once.
    fn parallelism(&self) -> usize {
        self.shared.parallelism
    }

    /// Queues `job`, unless this pool is closing or cancelled.
    ///
    /// A dropped job drops its oneshot sender, so the waiting handle reports
    /// [`TaskOutcome::Cancelled`].
    fn submit(&self, work: CpuJob) {
        self.shared.ensure_workers();
        let mut queue = self.shared.queue.lock().unwrap_or_else(PoisonError::into_inner);
        if self.jobs.closed.load(Ordering::Acquire) || self.jobs.cancelled.load(Ordering::Acquire) {
            return;
        }
        self.jobs.pending.fetch_add(1, Ordering::AcqRel);
        queue.push_back(QueuedJob { pool: Arc::clone(&self.jobs), work: Some(work) });
        drop(queue);
        self.shared.available.notify_one();
    }

    /// Drops this pool's queued jobs, for cancellation.
    fn drain_queued(&self) {
        // Drop the jobs after releasing the shared queue lock: a closure's
        // destructor can be arbitrary work (a temp dir removal, say) and must
        // not stall every other pool's workers.
        let drained: Vec<QueuedJob> = {
            let mut queue = self.shared.queue.lock().unwrap_or_else(PoisonError::into_inner);
            let mut kept = VecDeque::with_capacity(queue.len());
            let mut drained = Vec::new();
            while let Some(job) = queue.pop_front() {
                if job.pool.id == self.jobs.id {
                    drained.push(job);
                } else {
                    kept.push_back(job);
                }
            }
            *queue = kept;
            drained
        };
        drop(drained);
    }

    /// Resolves once no job of this pool is queued or running.
    async fn wait_idle(&self) {
        loop {
            if self.jobs.pending.load(Ordering::Acquire) == 0 {
                return;
            }
            let idle = self.jobs.idle.notified();
            if self.jobs.pending.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }

    /// Stops accepting jobs; the caller holds the queue lock.
    fn close(&self) {
        self.jobs.closed.store(true, Ordering::Release);
    }
}

/// Runs queued jobs until the process exits.
fn worker(shared: &Arc<CpuShared>) {
    loop {
        let job = {
            let mut queue = shared.queue.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(job) = queue.pop_front() {
                    break job;
                }
                queue = shared.available.wait(queue).unwrap_or_else(PoisonError::into_inner);
            }
        };
        job.run();
    }
}

/// A uniform pool for async IO futures and synchronous CPU closures.
pub struct TaskPool {
    /// The optional cap on concurrently running IO futures.
    io_cap: Option<usize>,
    /// Permits enforcing [`Self::io_cap`]; `None` means every future starts.
    io_semaphore: Option<Arc<Semaphore>>,
    /// Set once by [`Self::cancel`].
    cancelled: Arc<AtomicBool>,
    /// Broadcasts cancellation to IO futures.
    cancel_tx: watch::Sender<bool>,
    /// Per-task receiver of [`Self::cancel_tx`], cloned into each IO future.
    cancel_rx: watch::Receiver<bool>,
    /// Kept by the pool until [`Self::join`]; each live IO task holds a clone,
    /// so the paired receiver closes exactly when the last task finishes.
    io_keepalive: Mutex<Option<mpsc::Sender<()>>>,
    /// Receives the closure of [`Self::io_keepalive`] during [`Self::join`].
    io_done: Mutex<Option<mpsc::Receiver<()>>>,
    /// Set by [`Self::join`]; no task is accepted afterwards.
    closed: AtomicBool,
    /// Serializes concurrent [`Self::join`] calls.
    join_lock: AsyncMutex<()>,
    /// This pool's handle to the process-wide CPU workers.
    cpu: CpuPool,
}

/// Puts the IO completion receiver back when [`TaskPool::join`] is dropped
/// before it finishes draining, so a retried `join` still waits for the tasks.
struct IoDoneGuard<'a> {
    /// The field the receiver is restored into.
    slot: &'a Mutex<Option<mpsc::Receiver<()>>>,
    /// The receiver while it is out of the slot; `None` once drained.
    receiver: Option<mpsc::Receiver<()>>,
}

impl Drop for IoDoneGuard<'_> {
    fn drop(&mut self) {
        if let Some(receiver) = self.receiver.take() {
            *self.slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(receiver);
        }
    }
}

impl TaskPool {
    /// Creates a pool with no IO cap and a CPU pool sized to the host.
    ///
    /// The CPU workers are shared process-wide and start on the first
    /// [`Self::spawn_cpu`], so construction costs nothing.
    #[must_use]
    pub fn new() -> Self {
        Self::with_io_cap(None)
    }

    /// Creates a pool capped to `io_cap` concurrently running IO futures.
    ///
    /// `None` or `Some(0)` means no cap: every future starts. The CPU workers
    /// are shared process-wide and start on the first [`Self::spawn_cpu`].
    #[must_use]
    pub fn with_io_cap(io_cap: Option<usize>) -> Self {
        let io_cap = io_cap.filter(|&cap| cap > 0);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (io_keepalive, io_done) = mpsc::channel(1);
        let cancelled = Arc::new(AtomicBool::new(false));
        Self {
            io_cap,
            io_semaphore: io_cap.map(|cap| Arc::new(Semaphore::new(cap))),
            cpu: CpuPool::new(Arc::clone(&cancelled)),
            cancelled,
            cancel_tx,
            cancel_rx,
            io_keepalive: Mutex::new(Some(io_keepalive)),
            io_done: Mutex::new(Some(io_done)),
            closed: AtomicBool::new(false),
            join_lock: AsyncMutex::new(()),
        }
    }

    /// Creates the pool tool provisioning uses, honouring
    /// [`ENV_TOOL_PROVISION_CONCURRENCY`].
    #[must_use]
    pub fn for_tool_provisioning() -> Self {
        Self::with_io_cap(tool_provisioning_io_cap())
    }

    /// Creates the pool source fetching uses, honouring
    /// [`ENV_SOURCE_FETCH_CONCURRENCY`].
    #[must_use]
    pub fn for_source_fetch() -> Self {
        Self::with_io_cap(source_fetch_io_cap())
    }

    /// Returns the IO cap this pool enforces, if any.
    #[must_use]
    pub fn io_cap(&self) -> Option<usize> {
        self.io_cap
    }

    /// Returns how many CPU closures can run at once.
    #[must_use]
    pub fn cpu_parallelism(&self) -> usize {
        self.cpu.parallelism()
    }

    /// Returns whether [`Self::cancel`] has been called.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Returns a handle to this pool's cancellation flag.
    ///
    /// The flag outlives any borrow of the pool, so work moved onto the CPU
    /// pool itself (whose closures must be `'static`) can still stop at its
    /// own checkpoints when the pool is cancelled.
    #[must_use]
    pub fn cancellation_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancelled)
    }

    /// Resolves once the pool is cancelled.
    ///
    /// Long-running IO futures select on this to stop at a checkpoint; a CPU
    /// closure polls [`Self::is_cancelled`] between members or chunks.
    pub async fn cancelled(&self) {
        wait_cancelled(&mut self.cancel_rx.clone()).await;
    }

    /// Submits an async future.
    ///
    /// It starts immediately unless the pool has an IO cap, in which case it
    /// waits for a permit. A cancelled pool returns an already-cancelled
    /// handle and drops `future` without polling it.
    ///
    /// # Panics
    ///
    /// Panics when called from a [`Self::spawn_cpu`] closure: CPU workers are
    /// plain threads with no Tokio runtime to spawn on.
    ///
    /// # Deadlocks
    ///
    /// Under an IO cap, an IO future that waits for another [`Self::spawn_io`]
    /// task can deadlock: the parent holds a permit while the child waits for
    /// one.
    pub fn spawn_io<F, T>(&self, future: F) -> TaskHandle<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        if self.closed.load(Ordering::Acquire) || self.is_cancelled() {
            return TaskHandle::cancelled();
        }
        let keepalive = self.io_keepalive.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let Some(keepalive) = keepalive else {
            return TaskHandle::cancelled();
        };
        let semaphore = self.io_semaphore.clone();
        let mut cancel_rx = self.cancel_rx.clone();
        let handle = tokio::spawn(async move {
            let _keepalive = keepalive;
            let permit = match semaphore {
                None => None,
                Some(semaphore) => {
                    let acquire = Arc::clone(&semaphore).acquire_owned();
                    tokio::select! {
                        biased;
                        () = wait_cancelled(&mut cancel_rx) => return None,
                        acquired = acquire => match acquired {
                            Ok(permit) => Some(permit),
                            // A closed semaphore means the pool is shutting down.
                            Err(_) => return None,
                        },
                    }
                }
            };
            let _permit = permit;
            tokio::select! {
                biased;
                () = wait_cancelled(&mut cancel_rx) => None,
                value = future => Some(value),
            }
        });
        TaskHandle { inner: HandleInner::Io(handle) }
    }

    /// Submits a synchronous closure to the CPU pool.
    ///
    /// A queued closure is dropped on cancellation; a running one cannot be
    /// interrupted, so it must check [`Self::is_cancelled`] at its own
    /// checkpoints. The pool's [`Self::join`] waits for it either way.
    ///
    /// # Panics
    ///
    /// Panics when the host refuses to create a CPU worker thread on first
    /// use.
    pub fn spawn_cpu<F, T>(&self, work: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let (sender, receiver) = oneshot::channel();
        if self.closed.load(Ordering::Acquire) || self.is_cancelled() {
            return TaskHandle { inner: HandleInner::Signalled(receiver) };
        }
        let job: CpuJob = Box::new(move || {
            let outcome = match catch_unwind(AssertUnwindSafe(work)) {
                Ok(value) => TaskOutcome::Completed(value),
                Err(_) => TaskOutcome::Panicked,
            };
            let _ = sender.send(outcome);
        });
        self.cpu.submit(job);
        TaskHandle { inner: HandleInner::Signalled(receiver) }
    }

    /// Cancels the pool: queued work is dropped and IO futures stop at their
    /// next await point.
    ///
    /// Running CPU closures are not interrupted; they finish at their own
    /// checkpoints, and [`Self::join`] waits for them.
    pub fn cancel(&self) {
        if self.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        self.cancel_tx.send_replace(true);
        self.cpu.drain_queued();
    }

    /// Waits for every submitted task, then stops accepting new ones.
    ///
    /// CPU closures and the temp dirs they own through RAII are finished
    /// before this returns. Tasks submitted after `join` began are refused.
    ///
    /// `join` never cancels: an IO future that never finishes makes it wait
    /// forever. Call [`Self::cancel`] first to stop IO work. Concurrent calls
    /// are serialized, and a later call finds the earlier one's work drained.
    pub async fn join(&self) {
        let _join = self.join_lock.lock().await;
        // Close under the queue lock: a racing `spawn_cpu` either accounts its
        // job before `wait_idle` reads the count or is refused by `submit`.
        {
            let _queue = self.cpu.shared.queue.lock().unwrap_or_else(PoisonError::into_inner);
            self.closed.store(true, Ordering::Release);
            self.cpu.close();
        }
        let keepalive = self.io_keepalive.lock().unwrap_or_else(PoisonError::into_inner).take();
        drop(keepalive);
        let mut done = IoDoneGuard {
            slot: &self.io_done,
            receiver: self.io_done.lock().unwrap_or_else(PoisonError::into_inner).take(),
        };
        if let Some(receiver) = done.receiver.as_mut() {
            while receiver.recv().await.is_some() {}
        }
        done.receiver = None;
        self.cpu.wait_idle().await;
    }
}

impl Default for TaskPool {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TaskPool {
    /// Cancels the pool; it does not join it.
    ///
    /// Dropping is not a substitute for [`TaskPool::join`]: running CPU
    /// closures keep running on the shared workers, and the temp dirs they own
    /// through RAII are reaped only when `join` waits for them. A caller that
    /// submitted such work must `cancel` and then `join` before dropping the
    /// pool.
    fn drop(&mut self) {
        self.cancel();
        // The CPU workers are shared and process-wide, so they are not joined
        // here; running closures finish on their own and queued ones were
        // dropped by `cancel`.
    }
}

/// Resolves once `receiver` observes a `true` cancellation value.
///
/// A dropped sender (pool gone) also resolves: nothing can be uncancelled then.
async fn wait_cancelled(receiver: &mut watch::Receiver<bool>) {
    if *receiver.borrow_and_update() {
        return;
    }
    while receiver.changed().await.is_ok() {
        if *receiver.borrow_and_update() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    use super::*;

    /// Restores one environment variable on drop.
    struct EnvVarGuard {
        /// Variable this guard mutated.
        name: &'static str,
        /// Value it held before the mutation, if any.
        previous: Option<std::ffi::OsString>,
    }

    impl EnvVarGuard {
        /// Sets `name` for the guard's lifetime.
        ///
        /// The caller must hold the process env lock for the whole lifetime.
        fn set(name: &'static str, value: &str) -> Self {
            let previous = std::env::var_os(name);
            // SAFETY: the caller holds the process-wide env lock.
            unsafe { std::env::set_var(name, value) };
            Self { name, previous }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            // SAFETY: the caller holds the process-wide env lock until this
            // guard is dropped.
            unsafe {
                match &self.previous {
                    Some(value) => std::env::set_var(self.name, value),
                    None => std::env::remove_var(self.name),
                }
            }
        }
    }

    /// Sets a flag when dropped, witnessing that a future was dropped.
    struct DropWitness(Arc<AtomicBool>);

    impl Drop for DropWitness {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    /// Serializes tests that occupy the shared CPU workers.
    async fn cpu_test_lock() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: AsyncMutex<()> = AsyncMutex::const_new(());
        LOCK.lock().await
    }

    /// A barrier whose wait gives up after a timeout, so a broken pool fails
    /// the test instead of hanging it.
    struct TimeoutBarrier {
        /// How many callers must arrive.
        target: usize,
        /// Callers that arrived so far.
        arrived: Mutex<usize>,
        /// Released once [`Self::target`] callers arrived.
        released: Condvar,
    }

    impl TimeoutBarrier {
        /// Creates a barrier for `target` callers.
        fn new(target: usize) -> Self {
            Self { target, arrived: Mutex::new(0), released: Condvar::new() }
        }

        /// Waits until every caller arrives; returns false on timeout.
        fn wait(&self, timeout: Duration) -> bool {
            let mut arrived = self.arrived.lock().unwrap_or_else(PoisonError::into_inner);
            *arrived += 1;
            if *arrived >= self.target {
                self.released.notify_all();
                return true;
            }
            let (arrived, _timeout) = self
                .released
                .wait_timeout_while(arrived, timeout, |arrived| *arrived < self.target)
                .unwrap_or_else(PoisonError::into_inner);
            *arrived >= self.target
        }
    }

    #[tokio::test]
    async fn unbounded_io_starts_every_task() {
        const TASKS: usize = 8;
        let pool = TaskPool::new();
        let barrier = Arc::new(tokio::sync::Barrier::new(TASKS));
        let started = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..TASKS {
            let barrier = Arc::clone(&barrier);
            let started = Arc::clone(&started);
            handles.push(pool.spawn_io(async move {
                started.fetch_add(1, Ordering::AcqRel);
                tokio::time::timeout(Duration::from_secs(2), barrier.wait())
                    .await
                    .expect("every task starts without a cap");
            }));
        }
        for handle in handles {
            assert_eq!(handle.wait().await, TaskOutcome::Completed(()));
        }
        assert_eq!(started.load(Ordering::Acquire), TASKS);
        pool.join().await;
    }

    #[tokio::test]
    async fn io_cap_limits_concurrent_tasks() {
        const CAP: usize = 2;
        let pool = TaskPool::with_io_cap(Some(CAP));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(CAP));
        let mut handles = Vec::new();
        for _ in 0..CAP * 2 {
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            let barrier = Arc::clone(&barrier);
            handles.push(pool.spawn_io(async move {
                let running = active.fetch_add(1, Ordering::AcqRel) + 1;
                peak.fetch_max(running, Ordering::AcqRel);
                tokio::time::timeout(Duration::from_secs(2), barrier.wait())
                    .await
                    .expect("both capped tasks start");
                tokio::time::sleep(Duration::from_millis(5)).await;
                active.fetch_sub(1, Ordering::AcqRel);
            }));
        }
        for handle in handles {
            assert_eq!(handle.wait().await, TaskOutcome::Completed(()));
        }
        assert_eq!(peak.load(Ordering::Acquire), CAP, "the cap bounds concurrency");
        pool.join().await;
    }

    #[tokio::test]
    async fn cpu_pool_runs_at_most_available_parallelism() {
        let _serial = cpu_test_lock().await;
        let pool = TaskPool::new();
        let parallelism = pool.cpu_parallelism();
        assert_eq!(
            parallelism,
            thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get),
            "one worker per core"
        );
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(TimeoutBarrier::new(parallelism));
        let mut handles = Vec::new();
        for _ in 0..parallelism * 2 {
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            let gate = Arc::clone(&gate);
            handles.push(pool.spawn_cpu(move || {
                let running = active.fetch_add(1, Ordering::AcqRel) + 1;
                peak.fetch_max(running, Ordering::AcqRel);
                assert!(
                    gate.wait(Duration::from_secs(5)),
                    "every worker arrives within the timeout"
                );
                active.fetch_sub(1, Ordering::AcqRel);
            }));
        }
        for handle in handles {
            assert_eq!(handle.wait().await, TaskOutcome::Completed(()));
        }
        assert_eq!(peak.load(Ordering::Acquire), parallelism);
        pool.join().await;
    }

    #[tokio::test]
    async fn cancellation_drops_queued_cpu_work() {
        let _serial = cpu_test_lock().await;
        let pool = TaskPool::new();
        let parallelism = pool.cpu_parallelism();
        let running = Arc::new(AtomicUsize::new(0));
        let ran = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(TimeoutBarrier::new(parallelism + 1));
        let mut blockers = Vec::new();
        for _ in 0..parallelism {
            let running = Arc::clone(&running);
            let gate = Arc::clone(&gate);
            blockers.push(pool.spawn_cpu(move || {
                running.fetch_add(1, Ordering::AcqRel);
                assert!(
                    gate.wait(Duration::from_secs(5)),
                    "every worker arrives within the timeout"
                );
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while running.load(Ordering::Acquire) < parallelism {
            assert!(Instant::now() < deadline, "every worker starts");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let mut queued = Vec::new();
        for _ in 0..4 {
            let ran = Arc::clone(&ran);
            queued.push(pool.spawn_cpu(move || {
                ran.fetch_add(1, Ordering::AcqRel);
            }));
        }
        pool.cancel();
        assert!(gate.wait(Duration::from_secs(5)), "the blocked workers are released");
        for handle in blockers {
            assert_eq!(handle.wait().await, TaskOutcome::Completed(()));
        }
        for handle in queued {
            assert_eq!(handle.wait().await, TaskOutcome::Cancelled);
        }
        assert_eq!(ran.load(Ordering::Acquire), 0, "queued closures never ran");
        pool.join().await;
    }

    #[tokio::test]
    async fn join_is_cancel_safe() {
        let pool = TaskPool::new();
        let _handle = pool.spawn_io(std::future::pending::<()>());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), pool.join()).await.is_err(),
            "join waits for the pending IO task"
        );
        assert!(
            pool.io_done.lock().unwrap_or_else(PoisonError::into_inner).is_some(),
            "a dropped join restores the IO receiver"
        );
        pool.cancel();
        tokio::time::timeout(Duration::from_secs(5), pool.join())
            .await
            .expect("a retried join completes");
    }

    #[tokio::test]
    async fn cancellation_drops_running_io_future() {
        let pool = TaskPool::new();
        let started = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let task_started = Arc::clone(&started);
        let witness = DropWitness(Arc::clone(&dropped));
        let handle = pool.spawn_io(async move {
            let _witness = witness;
            task_started.store(true, Ordering::Release);
            std::future::pending::<()>().await;
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !started.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline, "the IO future starts");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        pool.cancel();
        assert_eq!(handle.wait().await, TaskOutcome::Cancelled);
        assert!(dropped.load(Ordering::Acquire), "the future is dropped at its await point");
        pool.join().await;
    }

    #[tokio::test]
    async fn capped_io_queued_task_never_starts() {
        let pool = TaskPool::with_io_cap(Some(1));
        let blocker_started = Arc::new(AtomicBool::new(false));
        let queued_started = Arc::new(AtomicBool::new(false));
        let task_blocker_started = Arc::clone(&blocker_started);
        let blocker = pool.spawn_io(async move {
            task_blocker_started.store(true, Ordering::Release);
            std::future::pending::<()>().await;
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !blocker_started.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline, "the blocker holds the only permit");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let queued_started_flag = Arc::clone(&queued_started);
        let queued = pool.spawn_io(async move {
            queued_started_flag.store(true, Ordering::Release);
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!queued_started.load(Ordering::Acquire), "the queued task waits for a permit");
        pool.cancel();
        assert_eq!(blocker.wait().await, TaskOutcome::Cancelled);
        assert_eq!(queued.wait().await, TaskOutcome::Cancelled);
        assert!(!queued_started.load(Ordering::Acquire), "the queued task never ran");
        pool.join().await;
    }

    #[tokio::test]
    async fn panicking_cpu_closure_leaves_the_worker_alive() {
        let _serial = cpu_test_lock().await;
        let pool = TaskPool::new();
        let panicking = pool.spawn_cpu(|| panic!("cpu boom"));
        assert_eq!(panicking.wait().await, TaskOutcome::Panicked);
        let normal = pool.spawn_cpu(|| 42);
        assert_eq!(normal.wait().await, TaskOutcome::Completed(42));
        pool.join().await;
    }

    #[tokio::test]
    async fn panicking_io_future_leaves_the_pool_alive() {
        let pool = TaskPool::new();
        let panicking = pool.spawn_io(async { panic!("io boom") });
        assert_eq!(panicking.wait().await, TaskOutcome::Panicked);
        let normal = pool.spawn_io(async { 7 });
        assert_eq!(normal.wait().await, TaskOutcome::Completed(7));
        pool.join().await;
    }

    #[tokio::test]
    async fn join_waits_for_running_cpu_closure_and_its_temp_dir() {
        let _serial = cpu_test_lock().await;
        let pool = TaskPool::new();
        let finished = Arc::new(AtomicBool::new(false));
        let recorded: Arc<Mutex<Option<PathBuf>>> = Arc::new(Mutex::new(None));
        let task_finished = Arc::clone(&finished);
        let task_recorded = Arc::clone(&recorded);
        let _handle = pool.spawn_cpu(move || {
            thread::sleep(Duration::from_millis(50));
            let dir = mediapm_utils::temp::output_dir().expect("temp output root");
            *task_recorded.lock().unwrap() = Some(dir.path().to_path_buf());
            task_finished.store(true, Ordering::Release);
        });
        pool.join().await;
        assert!(finished.load(Ordering::Acquire), "join waits for the closure");
        let path = recorded.lock().unwrap().clone().expect("path recorded");
        assert!(!path.exists(), "the closure's temp dir is reaped before join returns");
    }

    #[test]
    fn env_caps_are_optional() {
        let _lock = mediapm_test_support::lock_process_env();
        let tool = EnvVarGuard::set(ENV_TOOL_PROVISION_CONCURRENCY, "2");
        let fetch = EnvVarGuard::set(ENV_SOURCE_FETCH_CONCURRENCY, "3");
        assert_eq!(tool_provisioning_io_cap(), Some(2));
        assert_eq!(source_fetch_io_cap(), Some(3));
        assert_eq!(TaskPool::for_tool_provisioning().io_cap(), Some(2));
        assert_eq!(TaskPool::for_source_fetch().io_cap(), Some(3));
        drop(tool);
        drop(fetch);
        assert_eq!(tool_provisioning_io_cap(), None, "unset means all start");
        assert_eq!(source_fetch_io_cap(), None);
        let zero = EnvVarGuard::set(ENV_TOOL_PROVISION_CONCURRENCY, "0");
        assert_eq!(tool_provisioning_io_cap(), None, "zero means all start");
        drop(zero);
    }
}

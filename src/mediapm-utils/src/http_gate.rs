//! Process-wide per-host HTTP concurrency gate.
//!
//! Every HTTP client in the workspace shares one [`global_host_gate`], keyed by
//! `host:port`, so a host never serves more than a fixed number of concurrent
//! requests no matter which client (async `reqwest` or the blocking import
//! client) issues them. The limit is
//! [`MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST`](MAX_CONCURRENT_PER_HOST_ENV),
//! defaulting to [`DEFAULT_MAX_CONCURRENT_PER_HOST`] when unset, zero, or
//! unparseable.
//!
//! One counter set serves both acquisition styles: [`HostGate::acquire`] is
//! waker-based and yields in an async context, [`HostGate::acquire_blocking`]
//! parks on a condition variable for the synchronous import builtin. A permit
//! is held for as long as it lives, so a caller streaming a response body keeps
//! its slot until the stream is dropped. A blocking caller cannot be cancelled
//! while it waits or runs, so a cancelled import step can keep its host slot
//! until its request times out.

use std::collections::HashMap;
use std::future::poll_fn;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{Context, Poll, Waker};

/// Environment variable overriding the per-host concurrency limit.
pub const MAX_CONCURRENT_PER_HOST_ENV: &str = "MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST";

/// Per-host concurrency limit used when the environment names no valid value.
pub const DEFAULT_MAX_CONCURRENT_PER_HOST: usize = 4;

/// One parked async task waiting for a slot on a key.
#[derive(Debug)]
struct Waiter {
    /// The `host:port` key the task waits on.
    key: String,
    /// The task's waker, woken when a slot on `key` is released.
    waker: Waker,
}

/// Shared counters guarded by one mutex.
#[derive(Debug, Default)]
struct GateState {
    /// In-flight permits per key; a key at zero is removed.
    in_flight: HashMap<String, usize>,
    /// Async tasks parked for a slot.
    waiters: Vec<Waiter>,
}

/// State shared by every clone of one gate and by its permits.
#[derive(Debug)]
struct GateInner {
    /// Maximum concurrent permits per key.
    limit: usize,
    /// In-flight counters and async waiters.
    state: Mutex<GateState>,
    /// Blocking waiters park here; released slots notify all.
    released: Condvar,
}

/// A per-host concurrency gate.
///
/// Clones share one counter set. The process-wide instance is
/// [`global_host_gate`]; tests construct their own with [`HostGate::new`].
#[derive(Clone, Debug)]
pub struct HostGate {
    /// Shared counters.
    inner: Arc<GateInner>,
}

impl HostGate {
    /// Creates a gate allowing `limit` concurrent permits per key.
    ///
    /// A zero limit is treated as one: a gate that admits nothing would
    /// deadlock every caller, and the environment parser already maps zero to
    /// the default.
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self {
            inner: Arc::new(GateInner {
                limit: limit.max(1),
                state: Mutex::new(GateState::default()),
                released: Condvar::new(),
            }),
        }
    }

    /// The per-key concurrency limit.
    #[must_use]
    pub fn limit(&self) -> usize {
        self.inner.limit
    }

    /// The gate key for one endpoint: `host:port`.
    ///
    /// The sole spelling of the key, so every client charges a host to the
    /// same counter.
    #[must_use]
    pub fn key(host: &str, port: u16) -> String {
        format!("{host}:{port}")
    }

    /// The number of permits currently held for `key`.
    #[must_use]
    pub fn in_flight(&self, key: &str) -> usize {
        lock(&self.inner.state).in_flight.get(key).copied().unwrap_or(0)
    }

    /// Acquires one permit for `key`, yielding until a slot is free.
    pub async fn acquire(&self, key: impl Into<String>) -> HostPermit {
        let key = key.into();
        poll_fn(|cx| self.poll_acquire(&key, cx)).await;
        HostPermit { inner: Arc::clone(&self.inner), key }
    }

    /// Acquires one permit for `key`, parking the current thread until a slot
    /// is free.
    #[must_use]
    pub fn acquire_blocking(&self, key: impl Into<String>) -> HostPermit {
        let key = key.into();
        let mut state = lock(&self.inner.state);
        loop {
            let held = state.in_flight.get(&key).copied().unwrap_or(0);
            if held < self.inner.limit {
                state.in_flight.insert(key.clone(), held + 1);
                drop(state);
                return HostPermit { inner: Arc::clone(&self.inner), key };
            }
            state = self.inner.released.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Polls once for a permit, registering `cx`'s waker when no slot is free.
    fn poll_acquire(&self, key: &str, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = lock(&self.inner.state);
        let held = state.in_flight.get(key).copied().unwrap_or(0);
        if held < self.inner.limit {
            state.in_flight.insert(key.to_owned(), held + 1);
            return Poll::Ready(());
        }
        if state
            .waiters
            .iter()
            .any(|waiter| waiter.key == key && waiter.waker.will_wake(cx.waker()))
        {
            return Poll::Pending;
        }
        state.waiters.push(Waiter { key: key.to_owned(), waker: cx.waker().clone() });
        Poll::Pending
    }
}

/// One held slot on a [`HostGate`]; dropping it releases the slot.
#[derive(Debug)]
pub struct HostPermit {
    /// The gate the slot belongs to.
    inner: Arc<GateInner>,
    /// The key the slot is counted against.
    key: String,
}

impl HostPermit {
    /// The `host:port` key this permit is counted against.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }
}

impl Drop for HostPermit {
    fn drop(&mut self) {
        let mut state = lock(&self.inner.state);
        let remaining = state.in_flight.get_mut(&self.key).map(|held| {
            *held -= 1;
            *held
        });
        if remaining == Some(0) {
            state.in_flight.remove(&self.key);
        }
        let mut woken = Vec::new();
        let mut retained = Vec::with_capacity(state.waiters.len());
        for waiter in state.waiters.drain(..) {
            if waiter.key == self.key {
                woken.push(waiter.waker);
            } else {
                retained.push(waiter);
            }
        }
        state.waiters = retained;
        drop(state);
        for waker in woken {
            waker.wake();
        }
        self.inner.released.notify_all();
    }
}

/// Locks `mutex`, recovering the guard from a poisoned lock.
///
/// A panic while holding the gate's short critical section cannot corrupt the
/// counters (every mutation is a single insert or decrement), so recovering is
/// safer than propagating the poison into every HTTP call.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Process-wide gate shared by every HTTP client.
static GLOBAL_HOST_GATE: OnceLock<HostGate> = OnceLock::new();

/// Returns the process-wide per-host gate.
///
/// The limit is read from [`MAX_CONCURRENT_PER_HOST_ENV`] on first use and
/// fixed for the process lifetime.
#[must_use]
pub fn global_host_gate() -> &'static HostGate {
    GLOBAL_HOST_GATE.get_or_init(|| HostGate::new(max_concurrent_per_host_from_env()))
}

/// Reads the per-host limit from the environment.
#[must_use]
pub fn max_concurrent_per_host_from_env() -> usize {
    parse_max_concurrent_per_host(std::env::var(MAX_CONCURRENT_PER_HOST_ENV).ok().as_deref())
}

/// Parses a raw environment value, falling back to the default for anything
/// that is not a positive integer.
fn parse_max_concurrent_per_host(raw: Option<&str>) -> usize {
    raw.and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|limit| *limit > 0)
        .unwrap_or(DEFAULT_MAX_CONCURRENT_PER_HOST)
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};
    use std::thread;
    use std::time::Duration;

    use super::*;

    /// Unset, zero, negative, and non-numeric values all fall back to 4; a
    /// positive integer overrides it.
    #[test]
    fn the_limit_parser_falls_back_to_the_default() {
        assert_eq!(super::parse_max_concurrent_per_host(None), 4);
        assert_eq!(super::parse_max_concurrent_per_host(Some("")), 4);
        assert_eq!(super::parse_max_concurrent_per_host(Some("0")), 4);
        assert_eq!(super::parse_max_concurrent_per_host(Some("-2")), 4);
        assert_eq!(super::parse_max_concurrent_per_host(Some("many")), 4);
        assert_eq!(super::parse_max_concurrent_per_host(Some(" 7 ")), 7);
    }

    /// Blocking acquirers never exceed the limit, and a released slot admits
    /// the next waiter.
    #[test]
    fn blocking_acquisition_respects_the_limit() {
        let gate = HostGate::new(2);
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let barrier = Barrier::new(6);
        thread::scope(|scope| {
            for _ in 0..6 {
                scope.spawn(|| {
                    barrier.wait();
                    let _permit = gate.acquire_blocking("example.test:443");
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(20));
                    active.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        assert_eq!(peak.load(Ordering::SeqCst), 2, "six threads, two slots: the peak is the limit");
        assert_eq!(gate.in_flight("example.test:443"), 0);
    }

    /// The async and blocking paths share one counter set, so an async
    /// acquisition is pending while a blocking permit on the same key is held.
    #[test]
    fn async_acquisition_shares_counters_with_blocking() {
        let gate = HostGate::new(1);
        let held = gate.acquire_blocking("shared.test:80");
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut future = pin!(gate.acquire("shared.test:80"));
        assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));
        drop(held);
        assert!(matches!(future.as_mut().poll(&mut cx), Poll::Ready(_)));
    }

    /// Different keys never share a limit.
    #[test]
    fn keys_are_independent() {
        let gate = HostGate::new(1);
        let first = gate.acquire_blocking("a.test:80");
        let second = gate.acquire_blocking("b.test:80");
        assert_eq!(gate.in_flight("a.test:80"), 1);
        assert_eq!(gate.in_flight("b.test:80"), 1);
        drop((first, second));
        assert_eq!(gate.in_flight("a.test:80"), 0);
    }
}

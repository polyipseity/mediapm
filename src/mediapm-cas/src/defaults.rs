//! Centralized default values for CAS configurable parameters.
//!
//! Internal code never supplies defaults inline — boundary callers (CLI,
//! library entry points) apply these before passing concrete values
//! downward. This file is the single source of truth for all defaults.

use std::time::Duration;

use crate::config::{CasIntegrityConfig, CasLocatorParseOptions};

/// Default integrity config: no verification.
pub const INTEGRITY_CONFIG: CasIntegrityConfig = CasIntegrityConfig { verify_on_read: Vec::new() };

/// Default locator parse options: accept plain filesystem paths.
pub const LOCATOR_PARSE_OPTIONS: CasLocatorParseOptions =
    CasLocatorParseOptions { allow_plain_filesystem_path: true };

/// Default reconstructed-bytes cache TTL (1 minute).
pub const CACHE_TTL: Duration = Duration::from_mins(1);

/// Default maximum WAL segment size (64 MiB).
pub const WAL_MAX_SEGMENT_SIZE: u64 = 64 * 1024 * 1024;

/// Default threshold for inlining data in WAL entries (1 MiB).
/// Objects larger than this use external payload storage.
/// All tool binaries (~8-50 MiB) exceed this threshold, so they are stored as
/// `PutLarge` with zero inline data in the pending map, preventing memory
/// accumulation during WAL replay and consumer operations.
pub const WAL_INLINE_LIMIT: u64 = 1024 * 1024;

/// Default buffer size for streaming I/O (256 KiB).
pub const OBJECT_STREAM_BUFFER_SIZE: u32 = 262_144;

/// Default peak in-memory budget for one delta-compression trial (48 MiB).
///
/// A trial holds the base bytes, the target bytes, and a target-sized patch
/// buffer. Pairs whose estimate exceeds this budget stay in their streamed
/// full encoding and are counted in the convergence or maintenance report.
pub const DELTA_COMPRESSION_BUDGET: u64 = 48 * 1024 * 1024;

/// Default largest base admitted to a delta trial (16 MiB).
///
/// The VCDIFF encoder writes the whole base as one source window; oxidelta
/// caps a decoded target window at 16 MiB (`HARD_MAX_WINSIZE` in
/// `vcdiff/header.rs`). Bases are held to the same bound.
/// A larger base leaves the target in its streamed full encoding and is
/// counted in the convergence or maintenance report.
pub const DELTA_BASE_WINDOW_LIMIT: u64 = 16 * 1024 * 1024;

/// Default largest target admitted to a VCDIFF delta trial (16 MiB).
///
/// oxidelta's VCDIFF decoder rejects a decoded target window above
/// `HARD_MAX_WINSIZE` (`1 << 24` in `vcdiff/header.rs`). `encode_all` uses an
/// 8 MiB `CompressOptions::default().window_size` and splits a larger target
/// into several windows, but the active writer is VCDIFF until Task 12, so
/// admission holds every target to the decoder's documented hard limit.
pub const DELTA_TARGET_WINDOW_LIMIT: u64 = 16 * 1024 * 1024;

/// Default maximum cache size as a fraction of total store size (10%).
pub const CACHE_MAX_FRACTION_OF_TOTAL_SIZE: f64 = 0.10;

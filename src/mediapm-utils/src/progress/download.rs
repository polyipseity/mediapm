//! Provider/download progress snapshot types (always available).

use std::sync::Arc;

/// Snapshot of download progress at one point in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownloadProgressSnapshot {
    /// Bytes downloaded so far.
    pub downloaded_bytes: u64,
    /// Total expected bytes, if known.
    pub total_bytes: Option<u64>,
}

/// Callback invoked with progress snapshots during a transfer.
pub type ProgressCallback = Arc<dyn Fn(DownloadProgressSnapshot) + Send + Sync>;

/// Which provider phase is currently active.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderPhase {
    /// Phase 1: resolving metadata and sources.
    Resolve,
    /// Phase 2: fetching or generating bytes.
    Fetch,
    /// Phase 3: processing (extract, repack).
    Process,
    /// Phase 4: importing the processed payload into the content-addressed
    /// store. Counted as the store consumes the bytes, so a large import shows
    /// its own streaming progress instead of extending the process tail.
    Cas,
}

/// Whether a provider phase can still produce measured progress.
///
/// The state is one-way: `Active` may become `Finalizing`, never the reverse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProviderProgressState {
    /// Measured work (download, extraction, packing, hashing) is still running,
    /// so item and byte counts may still grow.
    #[default]
    Active,
    /// The measured work is over: the download streams have ended and their
    /// byte and item counts are final, so no further measured progress will
    /// be emitted before the provider call returns. Only finalization remains
    /// (cache store, payload README, result collection).
    ///
    /// Checksum verification of a completed buffer is not finalization: a
    /// buffer that fails its checksum is retried on the next candidate, so the
    /// phase stays `Active` until a candidate passes. See
    /// `finish_fetch_measured_work` in
    /// `src/mediapm-conductor/src/tools/provider/mod.rs` for where that boundary
    /// is drawn.
    Finalizing,
}

/// Snapshot of provider progress at one point in time across all four phases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderProgressSnapshot {
    /// Current phase.
    pub phase: ProviderPhase,
    /// Whether the phase is still producing measured progress.
    pub state: ProviderProgressState,
    /// Items completed vs total `(completed, total)`.
    /// Phase 1: sources resolved; Phase 2: files fetched; Phase 3: entries processed;
    /// Phase 4: one item per source whose CAS import landed.
    pub items: (u64, u64),
    /// Bytes completed vs total `(completed, total)`.
    /// Phase 1: `(0, 0)`; Phase 2: downloaded bytes; Phase 3: packed bytes;
    /// Phase 4: bytes the CAS import consumed.
    pub bytes: (u64, u64),
}

/// Callback invoked with provider progress snapshots during tool provisioning.
pub type ProviderProgressCallback = Arc<dyn Fn(ProviderProgressSnapshot) + Send + Sync>;

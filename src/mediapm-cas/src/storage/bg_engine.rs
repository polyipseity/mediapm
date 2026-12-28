//! Convergence engine — WAL replay plus pending-object convergence.
//!
//! A tick replays the journal into [`BlobStore`] and [`MetadataStore`], then
//! converges only the hashes the journal touched: delta evaluation, blob-form
//! collapse, and constraint pruning toward effective constraints (stored bases
//! ∩ live hashes). GC never deletes objects — only explicit `delete()` does —
//! it just prunes orphaned constraint bases individually.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Notify;

use crate::api::{ConvergenceStatus, ObjectEncoding};
use crate::defaults;
use crate::delta::codec::DeltaCodecId;
use crate::delta::object::StoredObject;
use crate::delta::patch::DeltaPatch;
use crate::error::CasError;
use crate::hash::Hash;

use super::blob_store::BlobStore;
use super::maintenance::{MaintenanceControl, MaintenancePhase, MaintenanceProgress};
use super::metadata_store::{MetadataEntry, MetadataStore};
use super::read_view::ReadView;
use super::reconstructed_cache::{
    ReconstructedBytesCache, budget_from_store_bytes, compute_store_bytes,
};
use super::wal::{Wal, WalEntry, WalPosition};

/// Re-export so the cache statistics type is nameable by external callers
/// of [`BackgroundEngine::reconstructed_cache_stats`].
pub use super::reconstructed_cache::ReconstructedCacheStats;

/// Returns whether one delta trial fits both codec windows and the memory budget.
///
/// The patch workspace is estimated as one target-sized buffer: base and
/// target bytes are already held by the optimizer, and the encoded patch is
/// built in memory before it is written. Saturating arithmetic keeps huge
/// lengths from wrapping into an apparent fit.
fn delta_trial_fits_bounds(base_len: u64, target_len: u64) -> bool {
    base_len <= defaults::DELTA_BASE_WINDOW_LIMIT
        && target_len <= defaults::DELTA_TARGET_WINDOW_LIMIT
        && base_len.saturating_add(target_len).saturating_add(target_len)
            <= defaults::DELTA_COMPRESSION_BUDGET
}

/// Hard cap on candidate payloads one pass reads to rank bases for a target.
const DELTA_CANDIDATE_INSPECTION_LIMIT: usize = 8;

/// Number of bytes compared at each end of a candidate/target pair.
const DELTA_SAMPLE_LEN: usize = 64;

/// Cheap similarity hint from the ends of two payloads already in memory.
///
/// Matching bytes are aligned from the front and from the back, so a shared
/// prefix and suffix count while middle edits do not. This only orders
/// candidates; the encoded patch length still decides whether a delta is
/// stored.
fn delta_base_similarity(target: &[u8], base: &[u8]) -> usize {
    let target_prefix = &target[..target.len().min(DELTA_SAMPLE_LEN)];
    let base_prefix = &base[..base.len().min(DELTA_SAMPLE_LEN)];
    let target_suffix = &target[target.len().saturating_sub(DELTA_SAMPLE_LEN)..];
    let base_suffix = &base[base.len().saturating_sub(DELTA_SAMPLE_LEN)..];
    let prefix_matches =
        target_prefix.iter().zip(base_prefix).filter(|(left, right)| left == right).count();
    let suffix_matches = target_suffix
        .iter()
        .rev()
        .zip(base_suffix.iter().rev())
        .filter(|(left, right)| left == right)
        .count();
    prefix_matches + suffix_matches
}

/// The facts one maintenance pass reports to its caller.
///
/// `corrupted_objects` is the count after the pass, not the number the pass
/// newly recorded, so a caller that asks "is anything still corrupt?" reads one
/// field instead of diffing two snapshots.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct MaintenanceOutcome {
    /// Whether the pass changed stored state.
    pub(crate) did_work: bool,
    /// Full targets whose delta trial was declined by a bound in this pass.
    ///
    /// One count per declined trial, not a unique-object total over a drain;
    /// an object already stored as a Delta is not counted.
    pub(crate) streamed_objects: usize,
    /// Hashes currently recorded as having no sound physical form.
    pub(crate) corrupted_objects: usize,
}

/// What one cooperative full maintenance pass reports.
///
/// Distinct from [`MaintenanceOutcome`] because a pass can stop before the
/// end: `completed` tells the loop whether to clear the cursor or keep it for
/// the next pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct MaintenancePassOutcome {
    /// WAL entries replayed by this pass (always drained first, even on resume).
    pub(crate) wal_entries: u64,
    /// Optimizer targets this pass visited (after the resume marker).
    pub(crate) optimizer_units: usize,
    /// Collapse targets this pass visited (after the resume marker).
    pub(crate) collapse_units: usize,
    /// Constraint targets this pass pruned (after the resume marker).
    pub(crate) prune_units: usize,
    /// Whether the pass changed stored state.
    pub(crate) did_work: bool,
    /// Full targets whose delta trial was declined by a bound in this pass.
    pub(crate) streamed_objects: usize,
    /// Hashes currently recorded as having no sound physical form.
    pub(crate) corrupted_objects: usize,
    /// Whether every phase ran to the end. `false` means the pass yielded and
    /// the cursor holds the resume point.
    pub(crate) completed: bool,
}

/// Bookkeeping for one convergence pass, shared by the loop and drains.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ConvergenceTick {
    /// Journal entries replayed by this tick.
    pub(crate) wal_entries: u64,
    /// Hashes taken from the pending set by this tick.
    pub(crate) hashes: usize,
    /// Whether the pass changed stored state.
    pub(crate) did_work: bool,
    /// Full targets whose delta trial was declined by a bound in this tick.
    ///
    /// One count per declined trial, not a unique-object total over a drain;
    /// an object already stored as a Delta is not counted.
    pub(crate) streamed_objects: usize,
    /// Hashes still recorded as unsound after this tick.
    pub(crate) corrupted_objects: usize,
    /// Dirty epoch snapshot published by this tick.
    pub(crate) epoch: u64,
}

/// Mutable wake-driven state behind [`ConvergenceWork`].
#[derive(Debug, Default)]
struct WorkState {
    /// Hashes whose Convergent obligations have not been settled yet.
    dirty: BTreeSet<Hash>,
    /// Incremented when a hash enters `dirty`, including reopened journal work.
    dirty_epoch: u64,
    /// Last epoch a completed tick published.
    converged_epoch: u64,
}

/// Wake-driven queue and serialization for convergence ticks.
///
/// The epoch is the loop's progress marker: a tick publishes the snapshot it
/// took before doing work, so work recorded while that tick ran stays pending.
#[derive(Debug, Default)]
struct ConvergenceWork {
    state: Mutex<WorkState>,
    wake: Notify,
    tick: tokio::sync::Mutex<()>,
}

/// Background engine driving WAL replay and pending-object convergence.
pub struct BackgroundEngine<J: Wal, M: MetadataStore, B: BlobStore> {
    wal: J,
    metadata: M,
    blob: B,
    read_view: Arc<dyn ReadView>,
    checkpoint: AtomicU64,
    /// Serializes WAL replay across every consumer sharing this store.
    ///
    /// The background consumer spawned by [`FileSystemCas`](super::file_system::FileSystemCas)
    /// and a foreground [`CasStore::flush`](super::store::CasStore::flush)
    /// or `run_maintenance_cycle` can be scheduled at the same instant, and
    /// both would otherwise replay the *same* entry range: the checkpoint is
    /// only advanced at the end of a batch, so neither sees the other's
    /// progress. Two concurrent replays are not merely redundant — they
    /// collide, because [`BlobStore::write`] and the metadata snapshot share
    /// a deterministic `<path>.tmp` staging name, so one replay's rename
    /// consumes the staging file the other is about to rename and the loser
    /// fails with `NotFound`. See [`run_wal_consumer`](Self::run_wal_consumer).
    ///
    /// Shared through [`Arc`] so [`Clone`] copies participate in the same
    /// critical section rather than each running an independent replay.
    consume_lock: Arc<tokio::sync::Mutex<()>>,
    /// Serializes whole maintenance passes across every consumer sharing this
    /// store. A foreground `run_maintenance_cycle` and the background
    /// scheduled/triggered loop must not run a pass at the same time, or they
    /// duplicate work and race pass-level side effects. Callers hold this lock
    /// for the full pass; `run_wal_consumer()` still takes `consume_lock` for
    /// WAL replay, which remains safe because a pass holds both in the same
    /// order (pass lock, then consume lock inside the pass).
    ///
    /// Shared through [`Arc`] so [`Clone`] copies participate in the same
    /// critical section rather than each running an independent pass.
    maintenance_pass_lock: Arc<tokio::sync::Mutex<()>>,
    cancelled: Arc<AtomicBool>,
    /// Shared reconstructed-bytes cache (see `reconstructed_cache` module;
    /// spec `src/mediapm-cas/AGENTS.md` §5.6). `None` when caching is
    /// disabled (zero TTL). Shared with the read view via `Arc`.
    reconstructed_cache: Option<Arc<ReconstructedBytesCache>>,
    /// Pending work, wake signal, and tick serialization.
    work: Arc<ConvergenceWork>,
}

impl<J: Wal, M: MetadataStore, B: BlobStore> BackgroundEngine<J, M, B> {
    /// Create a new engine, checkpointing at `start_pos`.
    ///
    /// `reconstructed_cache` is the store-wide reconstructed-bytes cache;
    /// pass `None` to disable caching.
    pub(crate) fn new(
        wal: J,
        metadata: M,
        blob: B,
        start_pos: WalPosition,
        read_view: Arc<dyn ReadView>,
        reconstructed_cache: Option<Arc<ReconstructedBytesCache>>,
    ) -> Self {
        Self {
            wal,
            metadata,
            blob,
            read_view,
            checkpoint: AtomicU64::new(start_pos.as_u64()),
            consume_lock: Arc::new(tokio::sync::Mutex::new(())),
            maintenance_pass_lock: Arc::new(tokio::sync::Mutex::new(())),
            cancelled: Arc::new(AtomicBool::new(false)),
            reconstructed_cache,
            work: Arc::new(ConvergenceWork::default()),
        }
    }

    /// Lock that serializes whole maintenance passes across callers sharing
    /// this engine. Callers hold the guard for the full pass so a foreground
    /// cycle and the background loop cannot overlap.
    pub(crate) fn maintenance_pass_lock(&self) -> &Arc<tokio::sync::Mutex<()>> {
        &self.maintenance_pass_lock
    }

    /// Queue one hash for convergence and wake an idle loop.
    ///
    /// Only a newly dirty hash advances the epoch, so replaying the same hash
    /// that `put()` already queued does not make a drain chase its own wake.
    pub(crate) fn mark_dirty(&self, hash: Hash) {
        let mut state = self.work.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !state.dirty.insert(hash) {
            return;
        }
        state.dirty_epoch = state.dirty_epoch.saturating_add(1);
        drop(state);
        self.work.wake.notify_one();
    }

    /// Journal and hash work still outstanding.
    pub(crate) async fn pending_counts(&self) -> (u64, usize) {
        let wal_pending = self.wal.pending_count().await;
        let hashes = self.work.state.lock().unwrap_or_else(PoisonError::into_inner).dirty.len();
        (wal_pending, hashes)
    }

    /// Whether a tick has work to do right now.
    pub(crate) async fn has_pending_work(&self) -> bool {
        let (wal_pending, hashes) = self.pending_counts().await;
        wal_pending > 0 || hashes > 0
    }

    /// Sleep until work is queued, without polling.
    ///
    /// The notification is enabled before the state check, so a wake between
    /// the check and the await is kept as a permit rather than lost.
    pub(crate) async fn wait_for_work(&self) {
        let notified = self.work.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.has_pending_work().await {
            return;
        }
        notified.await;
    }

    /// Observable convergence state.
    pub(crate) async fn convergence_status(&self) -> ConvergenceStatus {
        let (pending_wal_entries, pending_hashes) = self.pending_counts().await;
        let state = self.work.state.lock().unwrap_or_else(PoisonError::into_inner);
        ConvergenceStatus {
            pending_wal_entries,
            pending_hashes,
            last_converged_epoch: state.converged_epoch,
            idle: pending_wal_entries == 0
                && pending_hashes == 0
                && state.converged_epoch >= state.dirty_epoch,
        }
    }

    /// Drain the WAL consumer once: drain WAL entries into Blob +
    /// Metadata, advancing checkpoint after each entry.
    ///
    /// Replay is exclusive per store: the call holds `consume_lock`
    /// for its whole body, so a background consumer and a foreground
    /// `flush` / `run_maintenance_cycle` drain the same range one after the
    /// other instead of interleaving. The second caller observes the
    /// advanced checkpoint and returns `0` — replaying an already-consumed
    /// range is unnecessary work, and while entries are individually
    /// idempotent the *batch* is not: a `Put` replayed after maintenance
    /// has advanced the same hash to a delta encoding would otherwise
    /// regress that newer state.
    ///
    /// The lock is a leaf guard: it must not be held across any call that
    /// re-enters this method, because [`tokio::sync::Mutex`] is not
    /// reentrant. `run_maintenance` and
    /// [`drain_all`](Self::drain_all) call this method and therefore must
    /// acquire the lock through it only, never directly.
    ///
    /// # Errors
    ///
    /// Delegates to the WAL and metadata store operations.
    ///
    /// Returns the number of entries consumed.
    pub async fn run_wal_consumer(&self) -> Result<u64, CasError> {
        self.run_wal_consumer_pausable(None).await
    }

    /// [`run_wal_consumer`](Self::run_wal_consumer) that also yields between
    /// entries when `pause` is set.
    ///
    /// The maintenance pass passes its cooperation flag here so a long replay
    /// can be interrupted at a per-entry boundary. A segment that was only
    /// partly replayed is **not** trimmed: its checkpoint has advanced past the
    /// processed entries in memory, and trimming to the segment end would
    /// discard the entries after it. The untrimmed segment is replayed from
    /// the checkpoint on the next call, which is why a stale checkpoint after
    /// a restart only repeats idempotent work.
    async fn run_wal_consumer_pausable(&self, pause: Option<&AtomicBool>) -> Result<u64, CasError> {
        let _replay_guard = self.consume_lock.lock().await;
        let committed = self.wal.committed_position().await;
        let ckpt = WalPosition::from_u64(self.checkpoint.load(Ordering::SeqCst));

        // Checkpoint stores the next position to consume. Skip when
        // committed hasn't reached the next unconsumed position yet,
        // which correctly handles the first entry at position 0.
        if committed.next() <= ckpt {
            return Ok(0);
        }

        // Every replayed entry names a hash whose Convergent state may need
        // work. Queueing them here also covers a restart, where the pending
        // set was rebuilt from disk rather than by a live `put()`.
        let mut affected = BTreeSet::new();

        // Replay from checkpoint (inclusive) one segment at a time.
        // Processing entries per-segment bounds memory usage: at most one
        // sealed segment (~75 MB) is loaded at a time, avoiding the
        // accumulation of all WAL entries in a single Vec.
        let boundaries = self.wal.segment_boundaries(ckpt).await;
        let mut total_consumed = 0u64;
        'segments: for (seg_start, seg_end) in &boundaries {
            if self.is_cancelled() || pause.is_some_and(|pause| pause.load(Ordering::SeqCst)) {
                break;
            }
            // Use max(seg_start, ckpt) as the effective start to avoid
            // re-processing entries that were already consumed in a
            // previous invocation.
            let effective_start = std::cmp::max(*seg_start, ckpt);
            let entries = self.wal.replay_range(effective_start, *seg_end).await;
            if entries.is_empty() {
                continue;
            }
            let mut segment_complete = true;
            for (pos, entry) in &entries {
                if self.is_cancelled() || pause.is_some_and(|pause| pause.load(Ordering::SeqCst)) {
                    segment_complete = false;
                    break;
                }
                match entry {
                    WalEntry::Put { hash, data } => {
                        affected.insert(*hash);
                        // Write payload to Blob as Full. Idempotent: a
                        // full-encoding object is immutable once present, so
                        // the blob store skips an existing one.
                        self.blob.write(*hash, ObjectEncoding::Full, data.clone()).await?;
                        // A `Put` entry is materialized at most once. The
                        // WAL carries a per-entry position but no per-object
                        // generation, so "the entry is absent" is the only
                        // monotonicity signal available: content addressing
                        // makes `len` identical for an entry that is already
                        // materialized, and the only field a later event can
                        // have advanced is `encoding` (maintenance rewriting
                        // the object as a delta against one of its bases).
                        // Writing `Full` unconditionally would regress that
                        // newer state, so an existing entry is left alone —
                        // which also keeps a replay from resurrecting
                        // constraint bases that `prune_targets` dropped.
                        if self.metadata.get(hash).await?.is_none() {
                            // Preserve existing constraint bases, if any.
                            let existing_bases = self.metadata.get_constraint(hash).await?;
                            self.metadata
                                .put(
                                    *hash,
                                    MetadataEntry {
                                        len: data.len() as u64,
                                        encoding: ObjectEncoding::Full,
                                    },
                                )
                                .await?;
                            // Re-apply constraint bases (constraint is stored separately
                            // from metadata, so we must explicitly set it after put).
                            if !existing_bases.is_empty() {
                                self.metadata.set_constraint(*hash, existing_bases).await?;
                            }
                        }
                    }
                    WalEntry::PutLarge { hash, content_len: _ } => {
                        affected.insert(*hash);
                        // Large objects are immediately materialized during
                        // put(), so the WAL consumer just advances checkpoint
                        // and trims. The payload is already in Blob + Metadata.
                        // Preserve existing constraint bases, if any.
                        let existing_bases = self.metadata.get_constraint(hash).await?;
                        if !existing_bases.is_empty() {
                            self.metadata.set_constraint(*hash, existing_bases).await?;
                        }
                    }
                    WalEntry::Delete { hash } => {
                        affected.insert(*hash);
                        // Empty-content sentinel is indelible; skip deletion.
                        if *hash == Hash::empty() {
                            continue;
                        }
                        // Drop any cached reconstruction immediately — the
                        // cache must never serve bytes for a deleted object.
                        if let Some(cache) = &self.reconstructed_cache {
                            cache.invalidate(hash);
                        }
                        // Before physical deletion, re-materialize any deltas
                        // that depend on this hash as their base. This prevents
                        // dangling-delta reconstruction failure.
                        self.rematerialize_deltas_for(hash).await?;
                        self.blob.delete(hash).await?;
                        self.metadata.delete(hash).await?;
                    }
                    WalEntry::Constraint { target, bases } => {
                        affected.insert(*target);
                        self.metadata.set_constraint(*target, bases.clone()).await?;
                    }
                }
                // Advance checkpoint to the next position after this entry.
                self.checkpoint.store(pos.next().as_u64(), Ordering::SeqCst);
                total_consumed += 1;
            }
            // Trim only a fully replayed segment. A partial replay leaves the
            // segment in place so its unprocessed entries stay readable from
            // the checkpoint.
            if segment_complete && let Some((last_pos, _)) = entries.last() {
                self.wal.trim(*last_pos).await?;
            } else {
                break 'segments;
            }
        }

        for hash in affected {
            self.mark_dirty(hash);
        }

        Ok(total_consumed)
    }

    /// Re-materialize all delta-encoded objects that depend on `hash` as
    /// their base. After this call, each dependent is stored as
    /// [`ObjectEncoding::Full`] so it remains reachable after `hash` is
    /// physically removed from the Blob and Metadata.
    ///
    /// This is called by the WAL consumer **before** physically deleting
    /// `hash`.
    async fn rematerialize_deltas_for(&self, hash: &Hash) -> Result<(), CasError> {
        let dependents = self.metadata.list_dependents(hash).await?;

        for dep_hash in dependents {
            if self.is_cancelled() {
                break;
            }

            // Read delta envelope from blob store.
            let delta_data = self.blob.read_delta(&dep_hash).await?;
            // Base bytes are still in Blob (not yet deleted).
            // Use read_full_bytes so delta-encoded bases are reconstructed.
            let base_bytes = self.read_full_bytes(hash).await?.ok_or(CasError::NotFound(*hash))?;

            let stored_obj =
                StoredObject::decode_delta(&delta_data).map_err(|e| CasError::CorruptObject {
                    hash: Some(dep_hash),
                    details: format!("failed to decode delta envelope for re-materialization: {e}"),
                })?;
            let patch = crate::delta::patch::DeltaPatch::decode(
                stored_obj.payload(),
                stored_obj.state().codec,
            );
            let result = patch.apply(&base_bytes, dep_hash, dep_hash, *hash).map_err(|e| {
                CasError::CorruptObject {
                    hash: Some(dep_hash),
                    details: format!("delta apply failed during re-materialization: {e}"),
                }
            })?;

            // Store as Full, replacing the delta-encoded entry.
            let result_bytes = Bytes::from(result);
            self.blob.write(dep_hash, ObjectEncoding::Full, result_bytes.clone()).await?;
            // Clean up the stale .diff blob since it's now promoted to Full.
            self.blob.delete_encoding(dep_hash, ObjectEncoding::Delta { base_hash: *hash }).await?;
            // Preserve constraint bases.
            let existing_bases = self.metadata.get_constraint(&dep_hash).await?;
            self.metadata
                .put(
                    dep_hash,
                    MetadataEntry {
                        len: result_bytes.len() as u64,
                        encoding: ObjectEncoding::Full,
                    },
                )
                .await?;
            if !existing_bases.is_empty() {
                self.metadata.set_constraint(dep_hash, existing_bases).await?;
            }
        }

        Ok(())
    }

    /// Remove a target's full payload once its delta payload reconstructs it.
    ///
    /// The delta was written immediately before this call, so the full payload
    /// is a second copy of bytes the delta already holds. The reconstruction
    /// here is the tripwire that keeps that claim honest: when the stored delta
    /// does not reconstruct the target within the verified length, nothing is
    /// deleted and the caller's own read-back guard falls back to full.
    async fn reclaim_full_after_delta_verified(
        &self,
        target: Hash,
        _base: Hash,
        verified_len: u64,
    ) -> Result<(), CasError> {
        let reconstructs = self.read_full_bytes(&target).await?.is_some_and(|bytes| {
            bytes.len() as u64 == verified_len
                && blake3::hash(&bytes).as_bytes() == target.as_bytes()
        });
        if !reconstructs {
            return Ok(());
        }
        self.blob.delete_encoding(target, ObjectEncoding::Full).await
    }

    /// Converge every live target that holds both physical forms.
    ///
    /// Two forms are legitimate only while a transition is in flight, and the
    /// recorded intent says which form survives:
    ///
    /// - intent `Full` with a `.diff` present: the delta is the leftover, so it
    ///   is deleted. A full payload that no longer validates is rewritten from
    ///   the delta first, because deleting the delta first would discard the
    ///   only sound copy.
    /// - intent `Delta` with a full payload present: the full payload is the
    ///   leftover, and it is deleted only when the delta reconstructs the
    ///   target, because deleting it is what would otherwise lose the object.
    ///
    /// This runs under the caller's `consume_lock`, which is the same exclusion
    /// the optimizer's own writes take, so a both-forms state observed here is
    /// abandoned rather than mid-transition. The synchronous promotion in
    /// `set_constraint` finishes its own transition under the same lock before
    /// returning, so it cannot be caught half-written.
    ///
    /// Both branches read through `verified_form_bytes`, which builds a
    /// throwaway entry with `len: 0`: `resolve_full_bytes` dispatches on
    /// `encoding` and never consults `len`, and the hash comparison is what
    /// decides soundness, so a recorded length would be a second claim to keep
    /// in sync for nothing.
    ///
    /// A form that reads but does not hash to the target, or whose own
    /// integrity check fails, is reported as absent rather than as corrupt,
    /// because this is the pass that decides which copy to keep: the other copy
    /// may still be sound, so a hard error would abort a collapse that can
    /// succeed.
    async fn verified_form_bytes(
        &self,
        target: &Hash,
        encoding: ObjectEncoding,
    ) -> Result<Option<Bytes>, CasError> {
        let entry = MetadataEntry { len: 0, encoding };
        match super::read_view::resolve_full_bytes(
            target,
            &entry,
            &self.metadata,
            &self.blob,
            self.reconstructed_cache.as_deref(),
            "delta self-reference detected while collapsing blob forms",
            "delta chain: base",
        )
        .await
        {
            Ok(bytes) if blake3::hash(&bytes).as_bytes() == target.as_bytes() => Ok(Some(bytes)),
            // A form that is missing, reads but hashes wrong, or fails its own
            // integrity check is unsound, and the other form may still be
            // sound, so neither is an error here. Anything else (I/O, an
            // over-long chain) is not a statement about this one copy and
            // propagates.
            Ok(_) | Err(CasError::NotFound(_) | CasError::CorruptObject { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn collapse_blob_forms(&self, targets: &[Hash]) -> Result<bool, CasError> {
        let mut did_work = false;
        for target in targets {
            if self.is_cancelled() {
                break;
            }
            let Some(entry) = self.metadata.get(target).await? else {
                continue;
            };
            let present = self.blob.present_encodings(target).await?;
            if !(present.full && present.delta) {
                continue;
            }
            match entry.encoding {
                ObjectEncoding::Full => {
                    // Intent is full, so the delta is the leftover. The full
                    // payload is rewritten from it first when it no longer
                    // verifies, because deleting the delta would then discard
                    // the only sound copy.
                    let base_hash = match self.blob.read_delta(target).await {
                        Ok(envelope) => StoredObject::decode_delta(&envelope)
                            .map(|stored| stored.state().base_hash)?,
                        Err(CasError::NotFound(_)) => continue,
                        Err(error) => return Err(error),
                    };
                    if self.verified_form_bytes(target, ObjectEncoding::Full).await?.is_none() {
                        let Some(repaired) = self
                            .verified_form_bytes(target, ObjectEncoding::Delta { base_hash })
                            .await?
                        else {
                            tracing::warn!(
                                hash = %target,
                                "both physical forms fail to verify; recording the hash as corrupt and leaving both in place for manual repair"
                            );
                            self.metadata.mark_corrupted(*target).await?;
                            did_work = true;
                            continue;
                        };
                        let repaired_len = repaired.len() as u64;
                        self.blob.write(*target, ObjectEncoding::Full, repaired).await?;
                        self.metadata
                            .put(
                                *target,
                                MetadataEntry { len: repaired_len, encoding: ObjectEncoding::Full },
                            )
                            .await?;
                        self.metadata.clear_corrupted(target).await?;
                    }
                    self.metadata.clear_corrupted(target).await?;
                    self.blob.delete_encoding(*target, ObjectEncoding::Delta { base_hash }).await?;
                    did_work = true;
                }
                ObjectEncoding::Delta { base_hash } => {
                    if self
                        .verified_form_bytes(target, ObjectEncoding::Delta { base_hash })
                        .await?
                        .is_some()
                    {
                        // Intent is delta, so the full payload is the leftover.
                        self.blob.delete_encoding(*target, ObjectEncoding::Full).await?;
                        self.metadata.clear_corrupted(target).await?;
                    } else if self
                        .verified_form_bytes(target, ObjectEncoding::Full)
                        .await?
                        .is_some()
                    {
                        // The delta is the unsound copy: drop it and record the
                        // full payload the tree still holds, which is the repair
                        // the owner of a corrupt delta wants.
                        self.blob
                            .delete_encoding(*target, ObjectEncoding::Delta { base_hash })
                            .await?;
                        self.metadata
                            .put(
                                *target,
                                MetadataEntry { len: entry.len, encoding: ObjectEncoding::Full },
                            )
                            .await?;
                        self.metadata.clear_corrupted(target).await?;
                    } else {
                        tracing::warn!(
                            hash = %target,
                            "both physical forms fail to verify; recording the hash as corrupt and leaving both in place for manual repair"
                        );
                        self.metadata.mark_corrupted(*target).await?;
                        did_work = true;
                        continue;
                    }
                    did_work = true;
                }
            }
        }
        Ok(did_work)
    }

    /// Report whether storing `target` as a delta against `base` would create a
    /// delta chain cycle or an excessively deep chain.
    ///
    /// A cycle would corrupt reads, and a deep chain would hit the read-path
    /// resolution limit, so the optimizer skips any candidate that would form
    /// either.
    async fn would_form_cycle(&self, target: &Hash, base: Hash) -> Result<bool, CasError> {
        let mut current = base;
        let mut depth = 0usize;
        let mut seen = HashSet::new();
        loop {
            if current == *target {
                return Ok(true);
            }
            if !seen.insert(current) {
                return Ok(true);
            }
            let Some(entry) = self.metadata.get(&current).await? else {
                return Ok(false);
            };
            match entry.encoding {
                ObjectEncoding::Delta { base_hash } => {
                    depth += 1;
                    // Keep the resulting target chain within the read-path
                    // depth limit (MAX_DELTA_CHAIN_DEPTH). A base chain with
                    // `depth` delta edges means the target would become
                    // `depth + 1` edges deep.
                    if depth >= super::read_view::MAX_DELTA_CHAIN_DEPTH {
                        return Ok(true);
                    }
                    current = base_hash;
                }
                ObjectEncoding::Full => return Ok(false),
            }
        }
    }

    /// Clear a corruption record whose sound form a read already served.
    ///
    /// The bytes are verified and in hand, so a bookkeeping write that fails must
    /// not turn a successful read into a failure. The record that survives is the
    /// collapse pass's work, and that pass still propagates its own failures.
    async fn clear_corruption_record_best_effort(&self, hash: &Hash) {
        if let Err(error) = self.metadata.clear_corrupted(hash).await {
            tracing::warn!(
                %hash,
                %error,
                "served a sound form but could not clear the corruption record; \
                 the next collapse pass will retry it"
            );
        }
    }

    /// Reconstruct the full (reconstructed) bytes for a hash by walking
    /// any delta chain present in the Metadata + Blob.
    ///
    /// Consults and populates the shared reconstructed-bytes cache via
    /// [`resolve_full_bytes`](super::read_view::resolve_full_bytes), so
    /// repeated delta-chain walks during maintenance and rematerialization
    /// are served from the cache (spec: `src/mediapm-cas/AGENTS.md` §5.6).
    ///
    /// Returns `None` if the hash does not exist in the store. Clearing a
    /// corruption record on this path is best-effort because the bytes were
    /// already served; the collapse pass remains the authority that must not
    /// swallow a bookkeeping failure.
    async fn read_full_bytes(&self, hash: &Hash) -> Result<Option<Bytes>, CasError> {
        let Some(entry) = self.metadata.get(hash).await? else {
            return Ok(None);
        };

        let result = match super::read_view::resolve_full_bytes(
            hash,
            &entry,
            &self.metadata,
            &self.blob,
            self.reconstructed_cache.as_deref(),
            "delta self-reference detected during optimizer reconstruction",
            "delta chain: base",
        )
        .await
        {
            Ok(bytes) => Some(bytes),
            Err(CasError::NotFound(_)) => None,
            Err(_) => {
                // Fallback: if a full blob still exists, prefer it over a
                // corrupt delta chain and repair the metadata so later reads
                // do not hit the same corruption.
                if let Ok(full_bytes) = self.blob.read(hash).await {
                    let _ = self.blob.delete_encoding(*hash, entry.encoding).await;
                    let _ = self
                        .metadata
                        .put(
                            *hash,
                            MetadataEntry {
                                len: full_bytes.len() as u64,
                                encoding: ObjectEncoding::Full,
                            },
                        )
                        .await;
                    self.clear_corruption_record_best_effort(hash).await;
                    Some(full_bytes)
                } else {
                    None
                }
            }
        };

        Ok(result)
    }

    /// Run maintenance: optimizer + blob-form collapse + constraint pruning.
    ///
    /// 1. **Optimizer**: for each live object, select candidate bases from its
    ///    constraint (an absent or empty base set means any live object except
    ///    the empty object; a non-empty set restricts to its named live
    ///    members). The empty object named as a base means "store full". For a
    ///    non-empty real base, compute a VCDIFF delta and keep it only when it
    ///    is smaller than the full payload, skipping candidates that would form
    ///    a cycle or an excessively deep delta chain.
    /// 2. **Blob-form collapse**: converge every live target that holds both
    ///    physical forms toward its recorded intent, so a transition that
    ///    produced two copies cannot persist across intervals.
    /// 3. **Constraint pruning**: per-base prune so each entry converges
    ///    toward its effective constraint set (intersection of stored bases
    ///    with live hashes), pinning a live target whose bases all became dead
    ///    to full instead of widening it. Only prunes metadata, never objects.
    ///
    /// # Errors
    ///
    /// Delegates to WAL consumer, metadata store, and blob store operations.
    ///
    /// Returns a [`MaintenanceOutcome`] describing the work done and the number
    /// of hashes currently recorded as corrupt.
    pub(crate) async fn run_maintenance(&self) -> Result<MaintenanceOutcome, CasError> {
        let control = MaintenanceControl::transient(Arc::clone(&self.cancelled));
        let outcome = self.run_maintenance_pass(&control).await?;
        Ok(MaintenanceOutcome {
            did_work: outcome.did_work,
            streamed_objects: outcome.streamed_objects,
            corrupted_objects: outcome.corrupted_objects,
        })
    }

    /// Run one full maintenance pass, cooperating through `control`.
    ///
    /// The pass is the same sequence [`run_maintenance`](Self::run_maintenance)
    /// runs, split into resumable units: one WAL entry, one optimizer target,
    /// one collapse target, one prune target. After each unit `control` records
    /// the unit in the cursor and answers whether to yield. A yielded pass
    /// returns [`MaintenancePassOutcome::completed`] `false` with no error; the
    /// next pass resumes from the cursor.
    ///
    /// Resuming at a later phase still drains the WAL first, because the later
    /// phases read the metadata the replay settles. The cursor is not touched
    /// by that pre-drain, so the recorded resume point survives it.
    ///
    /// Foreground writes need no lock released here: the pass holds
    /// `consume_lock` only inside each WAL replay call, and the optimizer,
    /// collapse, and prune take no pass-wide lock at all, so a yield between
    /// units is enough for them to proceed.
    ///
    /// # Errors
    ///
    /// Delegates to WAL consumer, metadata store, and blob store operations.
    pub(crate) async fn run_maintenance_pass(
        &self,
        control: &MaintenanceControl,
    ) -> Result<MaintenancePassOutcome, CasError> {
        let mut progress = control.resume();
        let mut outcome = MaintenancePassOutcome::default();

        if progress.phase == MaintenancePhase::Wal {
            control.begin(MaintenancePhase::Wal).await;
        }
        outcome.wal_entries = self.run_wal_consumer_pausable(Some(control.pause_flag())).await?;
        if control.should_stop() {
            return self.paused_outcome(outcome).await;
        }
        if progress.phase == MaintenancePhase::Wal {
            progress = MaintenanceProgress { phase: MaintenancePhase::Optimizer, after: None };
            control.begin(progress.phase).await;
        }
        self.refresh_cache_budget().await;

        let live: HashSet<Hash> = self.metadata.list_hashes().await?.into_iter().collect();
        let mut targets: Vec<Hash> = live.iter().copied().collect();
        targets.sort_unstable();

        if progress.phase <= MaintenancePhase::Optimizer {
            if progress.phase < MaintenancePhase::Optimizer {
                progress = MaintenanceProgress { phase: MaintenancePhase::Optimizer, after: None };
                control.begin(progress.phase).await;
            }
            for target in &targets {
                if progress.after.is_some_and(|after| *target <= after) {
                    continue;
                }
                // One target at a time: the optimizer keeps no state across
                // targets, so a per-target call is the same work with a
                // resumable boundary between each.
                self.run_optimizer(
                    &live,
                    &[*target],
                    &mut outcome.did_work,
                    &mut outcome.streamed_objects,
                )
                .await?;
                outcome.optimizer_units += 1;
                if control.unit_completed(MaintenancePhase::Optimizer, *target).await {
                    return self.paused_outcome(outcome).await;
                }
            }
            progress = MaintenanceProgress { phase: MaintenancePhase::Collapse, after: None };
            control.begin(progress.phase).await;
        }

        if progress.phase <= MaintenancePhase::Collapse {
            if progress.phase < MaintenancePhase::Collapse {
                progress = MaintenanceProgress { phase: MaintenancePhase::Collapse, after: None };
                control.begin(progress.phase).await;
            }
            for target in &targets {
                if progress.after.is_some_and(|after| *target <= after) {
                    continue;
                }
                if self.collapse_blob_forms(&[*target]).await? {
                    outcome.did_work = true;
                }
                outcome.collapse_units += 1;
                if control.unit_completed(MaintenancePhase::Collapse, *target).await {
                    return self.paused_outcome(outcome).await;
                }
            }
            progress = MaintenanceProgress { phase: MaintenancePhase::Prune, after: None };
            control.begin(progress.phase).await;
        }

        if progress.phase <= MaintenancePhase::Prune {
            if progress.phase < MaintenancePhase::Prune {
                progress = MaintenanceProgress { phase: MaintenancePhase::Prune, after: None };
                control.begin(progress.phase).await;
            }
            let mut constraint_targets = self.metadata.list_targets().await?;
            constraint_targets.sort_unstable();
            for target in constraint_targets {
                if progress.after.is_some_and(|after| target <= after) {
                    continue;
                }
                let pruned = self.metadata.prune_target(target, &live).await?;
                if pruned.targets > 0 || pruned.bases > 0 {
                    outcome.did_work = true;
                }
                outcome.prune_units += 1;
                if control.unit_completed(MaintenancePhase::Prune, target).await {
                    return self.paused_outcome(outcome).await;
                }
            }
        }

        outcome.corrupted_objects = self.metadata.list_corrupted().await?.len();
        outcome.completed = true;
        Ok(outcome)
    }

    /// Outcome of a pass that yielded at a unit boundary.
    async fn paused_outcome(
        &self,
        mut outcome: MaintenancePassOutcome,
    ) -> Result<MaintenancePassOutcome, CasError> {
        outcome.corrupted_objects = self.metadata.list_corrupted().await?.len();
        outcome.completed = false;
        Ok(outcome)
    }

    /// Refresh the reconstructed-bytes budget from current store bytes.
    ///
    /// A metadata failure keeps the previous budget: the cache is an
    /// optimization, never a correctness requirement for maintenance.
    async fn refresh_cache_budget(&self) {
        if let Some(cache) = &self.reconstructed_cache
            && let Ok(total) = compute_store_bytes(&self.metadata).await
        {
            cache.set_max_bytes(budget_from_store_bytes(total));
        }
    }

    /// Run the optimizer over `targets` using `live` as the candidate universe.
    ///
    /// The caller owns the live set: a full pass supplies every stored hash,
    /// while a convergence tick supplies only the pending hashes and their
    /// surviving constraint bases. Targets rejected by the memory or window
    /// bounds leave Full targets in their streamed encoding and count one
    /// declined trial in `streamed_objects`; existing Deltas are untouched and
    /// not counted.
    #[expect(
        clippy::too_many_lines,
        reason = "optimizer phases share live-set state and cancellation checks; splitting would widen borrow plumbing without clarifying either phase"
    )]
    async fn run_optimizer(
        &self,
        live: &HashSet<Hash>,
        targets: &[Hash],
        did_work: &mut bool,
        streamed_objects: &mut usize,
    ) -> Result<(), CasError> {
        for target in targets {
            if self.is_cancelled() {
                break;
            }

            // Concern 1: which bases may this target be measured against? An
            // absent or empty base set leaves the choice open; a non-empty one
            // restricts it to the named live objects.
            let stored = self.metadata.get_constraint(target).await?;
            let mut candidates: Vec<Hash> = if stored.is_empty() {
                live.iter().copied().filter(|h| *h != *target && *h != Hash::empty()).collect()
            } else {
                stored
                    .iter()
                    .filter(|b| **b == Hash::empty() || live.contains(*b))
                    .copied()
                    .collect()
            };
            if candidates.is_empty() {
                continue;
            }
            // An unconstrained target arrives in HashSet order; sort it so
            // ranking breaks score ties by keeping the earlier hash.
            if stored.is_empty() {
                candidates.sort_unstable();
            }

            // Concern 2: the chosen base alone decides the mode. The empty
            // object named as a base means "store this full", so it is answered
            // without measurement; that is also why an unconstrained target
            // never reaches this branch, since the empty object is filtered out
            // of the open set above. A target that is already delta-encoded
            // must be rematerialized to full when the empty object is chosen.
            if candidates.iter().any(|candidate| *candidate == Hash::empty()) {
                let entry = self.metadata.get(target).await?;
                if let Some(entry) = entry
                    && let ObjectEncoding::Delta { base_hash } = entry.encoding
                {
                    let Some(target_bytes) = self.read_full_bytes(target).await? else {
                        continue;
                    };
                    self.blob.write(*target, ObjectEncoding::Full, target_bytes.clone()).await?;
                    self.blob.delete_encoding(*target, ObjectEncoding::Delta { base_hash }).await?;
                    let existing_bases = self.metadata.get_constraint(target).await?;
                    self.metadata
                        .put(
                            *target,
                            MetadataEntry {
                                len: target_bytes.len() as u64,
                                encoding: ObjectEncoding::Full,
                            },
                        )
                        .await?;
                    if !existing_bases.is_empty() {
                        self.metadata.set_constraint(*target, existing_bases).await?;
                    }
                    *did_work = true;
                }
                continue;
            }

            let Some(target_entry) = self.metadata.get(target).await? else {
                continue;
            };

            // Rank eligible bases instead of taking the first acyclic hash.
            // Cycle and bounds checks need metadata only; the content signal
            // reads at most `DELTA_CANDIDATE_INSPECTION_LIMIT` payloads, and
            // the winner's bytes are reused for the single patch test below.
            let mut best: Option<(Hash, Bytes, usize)> = None;
            let mut target_bytes: Option<Bytes> = None;
            let mut inspected = 0;
            let mut declined_by_bounds = false;
            for candidate in &candidates {
                if self.would_form_cycle(target, *candidate).await? {
                    continue;
                }
                let Some(base_entry) = self.metadata.get(candidate).await? else {
                    continue;
                };
                // Check the bounds from metadata before materializing either
                // payload, exactly as the first-fit selection did.
                if !delta_trial_fits_bounds(base_entry.len, target_entry.len) {
                    declined_by_bounds = true;
                    continue;
                }
                if inspected >= DELTA_CANDIDATE_INSPECTION_LIMIT {
                    break;
                }
                let Some(base_bytes) = self.read_full_bytes(candidate).await? else {
                    continue;
                };
                inspected += 1;
                if target_bytes.is_none() {
                    target_bytes = self.read_full_bytes(target).await?;
                }
                let Some(target_sample) = target_bytes.as_ref() else {
                    break;
                };
                let score = delta_base_similarity(target_sample, &base_bytes);
                if best.as_ref().is_none_or(|(_, _, best_score)| score > *best_score) {
                    best = Some((*candidate, base_bytes, score));
                }
            }

            let Some((best_base, base_bytes, _)) = best else {
                // A pair outside the bounds keeps its stored encoding. Only a
                // Full target was a candidate for a streamed full encoding,
                // so that is the only decline `streamed_objects` counts.
                if declined_by_bounds && matches!(target_entry.encoding, ObjectEncoding::Full) {
                    *streamed_objects += 1;
                }
                continue;
            };
            let target_bytes = target_bytes.expect("a ranked candidate implies target bytes");

            // Already optimal: the target is delta-encoded against the base this
            // pass would choose, and the stored payload still reconstructs it.
            // Rewriting it would produce the same bytes and a second both-forms
            // window, so the pass must report no work instead of churning on
            // every interval. The bounds check above keeps a legacy oversized
            // pair from being reconstructed merely to confirm this.
            if let ObjectEncoding::Delta { base_hash } = target_entry.encoding
                && base_hash == best_base
                && blake3::hash(&target_bytes).as_bytes() == target.as_bytes()
            {
                continue;
            }

            // Compute VCDIFF delta from base to target.
            let patch = DeltaPatch::diff(&base_bytes, &target_bytes)?;
            let delta_payload = patch.encode();

            // Only store delta if it is meaningfully smaller than the full
            // payload. Otherwise keep the full encoding.
            if (delta_payload.len() as u64) < target_bytes.len() as u64 {
                let stored_delta = StoredObject::delta(
                    best_base,
                    target_bytes.len() as u64,
                    delta_payload.to_vec(),
                    patch.codec(),
                );
                let envelope = Bytes::from(stored_delta.encode());
                // Verify the encoded envelope decodes and roundtrips as the
                // read path will. Skip the delta if the decoder disagrees.
                let verify_obj = crate::delta::object::StoredObject::decode_delta(&envelope)
                    .map_err(|e| crate::CasError::CorruptObject {
                        hash: Some(*target),
                        details: format!("delta envelope self-check: {e}"),
                    })?;
                let verify_patch =
                    DeltaPatch::decode(verify_obj.payload(), verify_obj.state().codec);
                let verified = verify_patch
                    .apply(&base_bytes, *target, *target, best_base)
                    .is_ok_and(|b| blake3::hash(&b).as_bytes() == target.as_bytes());
                if !verified {
                    continue;
                }
                self.blob
                    .write(*target, ObjectEncoding::Delta { base_hash: best_base }, envelope)
                    .await?;
                // Reclaim the full payload now that a verified delta holds the
                // same bytes. The read-back inside the reclaim is what makes
                // deleting it safe: if the stored delta cannot reconstruct the
                // target, nothing is deleted.
                self.reclaim_full_after_delta_verified(
                    *target,
                    best_base,
                    target_bytes.len() as u64,
                )
                .await?;
                // Preserve constraint bases.
                let existing_bases = self.metadata.get_constraint(target).await?;
                self.metadata
                    .put(
                        *target,
                        MetadataEntry {
                            len: target_bytes.len() as u64,
                            encoding: ObjectEncoding::Delta { base_hash: best_base },
                        },
                    )
                    .await?;
                if !existing_bases.is_empty() {
                    self.metadata.set_constraint(*target, existing_bases.clone()).await?;
                }
                // Read-back guard: some delta/base combinations decode
                // incorrectly later in the same maintenance cycle. If the stored
                // delta cannot be reconstructed to the target hash, revert to
                // full.
                let roundtrip_ok = self
                    .read_full_bytes(target)
                    .await?
                    .is_some_and(|bytes| blake3::hash(&bytes).as_bytes() == target.as_bytes());
                if !roundtrip_ok {
                    self.blob.write(*target, ObjectEncoding::Full, target_bytes.clone()).await?;
                    self.blob
                        .delete_encoding(*target, ObjectEncoding::Delta { base_hash: best_base })
                        .await?;
                    self.metadata
                        .put(
                            *target,
                            MetadataEntry {
                                len: target_bytes.len() as u64,
                                encoding: ObjectEncoding::Full,
                            },
                        )
                        .await?;
                    if !existing_bases.is_empty() {
                        self.metadata.set_constraint(*target, existing_bases.clone()).await?;
                    }
                    continue;
                }
                *did_work = true;
            }
        }

        Ok(())
    }

    /// Rewrites considered delta envelopes that are old or carry the wrong codec.
    ///
    /// Only queued objects and their surviving constraint bases reach this
    /// method. The logical bytes are reconstructed first, so a corrupt or
    /// unavailable chain is left alone instead of being relabelled. An envelope
    /// that cannot be read or parsed is skipped with a warning, and a rewrite
    /// that is not smaller than the full object is declined.
    async fn converge_delta_envelopes(
        &self,
        hashes: &[Hash],
        did_work: &mut bool,
    ) -> Result<(), CasError> {
        for hash in hashes {
            if self.is_cancelled() {
                break;
            }
            let Some(entry) = self.metadata.get(hash).await? else {
                continue;
            };
            if !matches!(entry.encoding, ObjectEncoding::Delta { .. }) {
                continue;
            }

            let raw = match self.blob.read_delta(hash).await {
                Ok(raw) => raw,
                Err(error) => {
                    tracing::warn!(
                        hash = %hash,
                        %error,
                        "skipping envelope rewrite because the delta envelope could not be read"
                    );
                    continue;
                }
            };
            let (version, state) = match crate::delta::versions::decode_delta_state_versioned(&raw)
            {
                Ok(decoded) => decoded,
                Err(error) => {
                    tracing::warn!(
                        hash = %hash,
                        %error,
                        "skipping envelope rewrite for a malformed delta envelope"
                    );
                    continue;
                }
            };
            if version == crate::delta::versions::LATEST_DELTA_VERSION
                && state.codec == DeltaCodecId::ReferencePrefixZstd
            {
                continue;
            }

            let Some(target_bytes) = self.read_full_bytes(hash).await? else {
                continue;
            };
            if blake3::hash(&target_bytes).as_bytes() != hash.as_bytes() {
                tracing::warn!(hash = %hash, "skipping envelope rewrite for unsound target bytes");
                continue;
            }
            let Some(base_bytes) = self.read_full_bytes(&state.base_hash).await? else {
                continue;
            };

            let patch = DeltaPatch::diff(&base_bytes, &target_bytes)?;
            let verified = DeltaPatch::decode(patch.encode(), patch.codec())
                .apply(&base_bytes, *hash, *hash, state.base_hash)
                .is_ok_and(|bytes| blake3::hash(&bytes).as_bytes() == hash.as_bytes());
            if !verified {
                continue;
            }

            let rewritten = StoredObject::delta(
                state.base_hash,
                target_bytes.len() as u64,
                patch.encode().to_vec(),
                patch.codec(),
            )
            .encode();
            // A derived form that is not smaller than the full object offers
            // no benefit and would persist a larger blob under the same hash.
            if (rewritten.len() as u64) >= target_bytes.len() as u64 {
                continue;
            }
            self.blob
                .write(
                    *hash,
                    ObjectEncoding::Delta { base_hash: state.base_hash },
                    Bytes::from(rewritten),
                )
                .await?;
            *did_work = true;
        }
        Ok(())
    }

    /// Converge only the hashes a tick took from the pending set.
    ///
    /// The candidate universe is those hashes plus their surviving constraint
    /// bases. A full store walk belongs to the explicit maintenance path; a
    /// convergence tick stays proportional to what it was woken for.
    async fn run_convergence_pass(&self, targets: &[Hash]) -> Result<MaintenanceOutcome, CasError> {
        let mut live = HashSet::new();
        for target in targets {
            if self.is_cancelled() {
                break;
            }
            if self.metadata.get(target).await?.is_some() {
                live.insert(*target);
            }
            for base in self.metadata.get_constraint(target).await? {
                if self.metadata.get(&base).await?.is_some() {
                    live.insert(base);
                }
            }
        }

        // Unconstrained and full-pinned objects are the explicit maintenance
        // path's speculative work. A wake-driven tick settles only objects
        // that named a real base, so a put cannot turn into a store-wide pass.
        let mut constrained = Vec::new();
        for target in targets {
            if self.is_cancelled() {
                break;
            }
            let stored = self.metadata.get_constraint(target).await?;
            if !stored.is_empty() && !stored.contains(&Hash::empty()) {
                constrained.push(*target);
            }
        }

        let mut did_work = false;
        let mut streamed_objects = 0;
        let mut considered = live.iter().copied().collect::<Vec<_>>();
        considered.sort_unstable();
        self.converge_delta_envelopes(&considered, &mut did_work).await?;
        self.run_optimizer(&live, &constrained, &mut did_work, &mut streamed_objects).await?;
        if self.collapse_blob_forms(&constrained).await? {
            did_work = true;
        }

        // Prune the dirty targets' constraints against that same bounded live
        // set. Replay drops a deleted target's constraint already, so this only
        // descends into constraints for hashes still in the store.
        for target in targets {
            if self.is_cancelled() {
                break;
            }
            if self.metadata.get(target).await?.is_none() {
                continue;
            }
            let stored = self.metadata.get_constraint(target).await?;
            if stored.is_empty() {
                continue;
            }
            let retained: BTreeSet<Hash> = stored
                .iter()
                .copied()
                .filter(|base| *base == Hash::empty() || live.contains(base))
                .collect();
            if retained != stored {
                let effective =
                    if retained.is_empty() { BTreeSet::from([Hash::empty()]) } else { retained };
                self.metadata.set_constraint(*target, effective).await?;
                did_work = true;
            }
        }

        Ok(MaintenanceOutcome {
            did_work,
            streamed_objects,
            corrupted_objects: self.metadata.list_corrupted().await?.len(),
        })
    }

    /// Publish the epoch a tick took before doing its work.
    ///
    /// The maximum keeps a late tick from moving the marker backwards; a newer
    /// dirty epoch stays ahead and therefore still reports as pending.
    fn publish_converged(&self, epoch: u64) {
        let mut state = self.work.state.lock().unwrap_or_else(PoisonError::into_inner);
        if epoch > state.converged_epoch {
            state.converged_epoch = epoch;
        }
    }

    /// Run one convergence tick: replay, converge the queued hashes, publish.
    pub(crate) async fn converge_once(&self) -> Result<ConvergenceTick, CasError> {
        let _tick_guard = self.work.tick.lock().await;
        let wal_entries = self.run_wal_consumer().await?;

        let (targets, epoch) = {
            let mut state = self.work.state.lock().unwrap_or_else(PoisonError::into_inner);
            let targets = std::mem::take(&mut state.dirty).into_iter().collect::<Vec<_>>();
            (targets, state.dirty_epoch)
        };

        let outcome = if targets.is_empty() || self.is_cancelled() {
            MaintenanceOutcome {
                did_work: false,
                streamed_objects: 0,
                corrupted_objects: self.metadata.list_corrupted().await?.len(),
            }
        } else {
            self.run_convergence_pass(&targets).await?
        };
        self.publish_converged(epoch);

        Ok(ConvergenceTick {
            wal_entries,
            hashes: targets.len(),
            did_work: outcome.did_work,
            streamed_objects: outcome.streamed_objects,
            corrupted_objects: outcome.corrupted_objects,
            epoch,
        })
    }

    /// Run both WAL consumer and maintenance until nothing remains to do.
    ///
    /// # Errors
    ///
    /// Delegates to [`run_wal_consumer`](Self::run_wal_consumer) and
    /// `run_maintenance`.
    pub async fn drain_all(&self) -> Result<(), CasError> {
        self.run_wal_consumer().await?;
        self.run_maintenance().await?;
        Ok(())
    }

    /// Request cancellation of background work.
    pub fn request_cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    /// Check if cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    /// The serialization guard every maintenance pass holds.
    ///
    /// Exposed to the store so a state transition that must not interleave with
    /// a maintenance pass takes the same exclusion the pass does, instead of
    /// introducing a second lock that would have to be ordered against it.
    pub(crate) async fn consume_lock(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.consume_lock).lock_owned().await
    }

    /// Return the current checkpoint position.
    pub fn checkpoint_position(&self) -> WalPosition {
        WalPosition::from_u64(self.checkpoint.load(Ordering::SeqCst))
    }

    /// Statistics for the reconstructed-bytes cache, or `None` when the
    /// cache is disabled (zero TTL). Primarily for tests and observability.
    pub fn reconstructed_cache_stats(&self) -> Option<ReconstructedCacheStats> {
        self.reconstructed_cache.as_ref().map(|cache| cache.stats())
    }

    /// TTL of the reconstructed-bytes cache, or `None` when the cache is
    /// disabled (zero TTL).
    pub fn reconstructed_cache_ttl(&self) -> Option<Duration> {
        self.reconstructed_cache.as_ref().map(|cache| cache.ttl())
    }

    /// Access to the shared reconstructed-bytes cache, used by
    /// [`CasStore::delete`](super::store::CasStore) to invalidate entries
    /// synchronously on deletion.
    pub(crate) fn reconstructed_cache(&self) -> Option<&Arc<ReconstructedBytesCache>> {
        self.reconstructed_cache.as_ref()
    }
}

impl<J: Wal, M: MetadataStore, B: BlobStore> Clone for BackgroundEngine<J, M, B>
where
    J: Clone,
    M: Clone,
    B: Clone,
{
    fn clone(&self) -> Self {
        Self {
            wal: self.wal.clone(),
            metadata: self.metadata.clone(),
            blob: self.blob.clone(),
            read_view: self.read_view.clone(),
            checkpoint: AtomicU64::new(self.checkpoint.load(Ordering::SeqCst)),
            consume_lock: self.consume_lock.clone(),
            maintenance_pass_lock: self.maintenance_pass_lock.clone(),
            cancelled: self.cancelled.clone(),
            reconstructed_cache: self.reconstructed_cache.clone(),
            work: Arc::clone(&self.work),
        }
    }
}

#[cfg(test)]
mod tests {
    //! Regression tests for WAL replay invariants.
    //!
    //! These pin the two properties `run_wal_consumer` must hold when a
    //! replay is driven by a source other than the engine's own checkpoint
    //! (a restart from an un-checkpointed position, a cloned engine, or a
    //! background consumer that overlaps a foreground `flush`).

    use std::collections::{BTreeSet, HashSet};
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use bytes::Bytes;

    use super::*;
    use crate::api::{
        CasApi, CasConvergenceApi, CasMaintenanceApi, ConstraintApi, ObjectEncoding,
        VerifyTriggerStrategy,
    };
    use crate::delta::codec::{DeltaCodec, DeltaCodecId};
    use crate::storage::blob_store::{BlobStore, FileSystemBlobStore, InMemoryBlobStore};
    use crate::storage::in_memory::InMemoryCas;
    use crate::storage::metadata_store::{
        InMemoryMetadataStore, MetadataEntry, MetadataStore, PrunedConstraints,
    };
    use crate::storage::store::CasStore;
    use crate::storage::wal::InMemoryWal;

    /// Store type assembled from fresh in-memory backends, exposed so tests
    /// can rebuild a second [`CasStore`] over the *same* shared components.
    type MemStore = CasStore<InMemoryWal, InMemoryMetadataStore, InMemoryBlobStore>;

    /// Builds a store plus clones of the three shared backends. Every
    /// in-memory backend is `Arc`-backed, so the clones observe the same WAL
    /// and the same metadata — that sharing is what makes a second engine
    /// over them a faithful stand-in for a restart.
    fn shared_mem_store() -> (MemStore, InMemoryWal, InMemoryMetadataStore, InMemoryBlobStore) {
        let wal = InMemoryWal::new();
        let metadata = InMemoryMetadataStore::new();
        let blob = InMemoryBlobStore::new();
        let store = CasStore::new(
            wal.clone(),
            metadata.clone(),
            blob.clone(),
            WalPosition::ZERO,
            Duration::ZERO,
        );
        (store, wal, metadata, blob)
    }

    /// Two contents where the target is a small edit of the base, so the
    /// optimizer's VCDIFF is meaningfully smaller and the target is
    /// genuinely rewritten as a delta.
    fn similar_content_pair(fill: u8, marker: &[u8]) -> (Bytes, Bytes) {
        let base = Bytes::from(vec![fill; 4096]);
        let mut target = vec![fill; 2048];
        target.extend_from_slice(marker);
        target.extend_from_slice(&vec![fill; 2048 - marker.len()]);
        (base, Bytes::from(target))
    }

    /// A drain owns both replay and delta convergence: no maintenance command
    /// may be needed to turn a pending constraint into a delta payload.
    #[tokio::test]
    async fn drain_converges_pending_delta_work_without_a_maintenance_command() {
        let (store, _wal, metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let (base_content, target_content) = similar_content_pair(b'D', b"DRAIN");

        let base = cas.put(base_content).await.unwrap();
        let target = cas.put(target_content.clone()).await.unwrap();
        cas.set_constraint(base, [Hash::empty()].into()).await.unwrap();
        cas.set_constraint(target, [base].into()).await.unwrap();

        let before = cas.convergence_status().await;
        assert!(!before.idle, "pending writes must make the status non-idle");
        assert!(before.pending_wal_entries > 0, "pending WAL entries must be counted");

        let report = cas.drain_convergence().await.expect("drain");
        assert!(report.wal_entries_consumed > 0, "the drain must replay the WAL");
        assert!(report.hashes_converged > 0, "the drain must converge queued hashes");
        assert!(report.maintenance_done, "the drain must report the delta rewrite");
        assert_eq!(cas.get(target).await.unwrap(), target_content);
        let entry = metadata.get(&target).await.unwrap().expect("target must be materialized");
        assert!(
            matches!(entry.encoding, ObjectEncoding::Delta { .. }),
            "the drain must leave the target delta-encoded, got {:?}",
            entry.encoding
        );

        let after = cas.convergence_status().await;
        assert!(after.idle, "a completed drain must report idle");
        assert_eq!(after.pending_wal_entries, 0, "a completed drain must clear WAL pending");
        assert_eq!(after.pending_hashes, 0, "a completed drain must clear hash pending");
        assert!(
            after.last_converged_epoch > before.last_converged_epoch,
            "a completed drain must publish a newer converged epoch"
        );
    }

    /// The optimizer is the production writer: a drained delta must carry the
    /// current envelope version and the zstd identity that produced it.
    #[tokio::test]
    async fn optimizer_writes_v4_reference_prefix_zstd_delta() {
        let (store, _wal, metadata, blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let (base_content, target_content) = similar_content_pair(b'Z', b"V4ZSTD");

        let base = cas.put(base_content.clone()).await.unwrap();
        let target = cas.put(target_content.clone()).await.unwrap();
        cas.set_constraint(base, [Hash::empty()].into()).await.unwrap();
        cas.set_constraint(target, [base].into()).await.unwrap();
        cas.drain_convergence().await.expect("drain must converge the pair");

        let entry = metadata.get(&target).await.unwrap().expect("target must be materialized");
        assert!(
            matches!(entry.encoding, ObjectEncoding::Delta { .. }),
            "optimizer must store a delta, got {:?}",
            entry.encoding
        );
        let envelope = blob.read_delta(&target).await.expect("delta envelope must be stored");
        let (version, state) = crate::delta::versions::decode_delta_state_versioned(&envelope)
            .expect("stored envelope must decode");
        assert_eq!(version, 4, "new writes must use the new envelope version");
        assert_eq!(state.codec, DeltaCodecId::ReferencePrefixZstd);

        let restored = DeltaPatch::decode(&state.payload, state.codec)
            .apply(&base_content, target, target, base)
            .expect("stored patch must reconstruct with its own codec");
        assert_eq!(restored, target_content);
        assert_eq!(cas.get(target).await.unwrap(), target_content);
    }

    /// A legacy V3 VCDIFF envelope stays readable until convergence considers
    /// the object, then becomes V4 zstd without changing logical bytes.
    #[tokio::test]
    async fn convergence_rewrites_legacy_v3_envelope_to_v4() {
        let (store, _wal, metadata, blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let base_content = Bytes::from(vec![b'C'; 4096]);
        let mut target_vec = vec![b'C'; 4096];
        target_vec[100..104].copy_from_slice(b"LAZY");
        let target_content = Bytes::from(target_vec);
        let base_hash = Hash::from_content(&base_content);
        let target_hash = Hash::from_content(&target_content);

        cas.put(base_content.clone()).await.unwrap();
        let legacy_payload = crate::delta::codec::VcdiffCodec
            .diff(&base_content, &target_content)
            .expect("legacy patch must encode");
        let legacy =
            crate::delta::versions::legacy_v3_wire_for_tests(&crate::delta::object::DeltaState {
                base_hash,
                content_len: target_content.len() as u64,
                payload: legacy_payload,
                codec: DeltaCodecId::Vcdiff,
            });
        blob.write(target_hash, ObjectEncoding::Delta { base_hash }, Bytes::from(legacy.clone()))
            .await
            .unwrap();
        metadata
            .put(
                target_hash,
                MetadataEntry {
                    len: target_content.len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash },
                },
            )
            .await
            .unwrap();
        cas.set_constraint(target_hash, [base_hash].into()).await.unwrap();

        let before = blob.read_delta(&target_hash).await.unwrap();
        assert_eq!(before, legacy, "ordinary reads must keep legacy bytes");

        cas.drain_convergence().await.expect("drain must consider the legacy delta");

        let rewritten = blob.read_delta(&target_hash).await.unwrap();
        let (version, state) = crate::delta::versions::decode_delta_state_versioned(&rewritten)
            .expect("rewritten envelope must decode");
        assert_eq!(version, 4, "convergence must land on the current envelope");
        assert_eq!(state.codec, DeltaCodecId::ReferencePrefixZstd);
        assert_ne!(rewritten, legacy);
        assert_eq!(cas.get(target_hash).await.unwrap(), target_content);
    }

    /// One malformed envelope must not stop the considered pass from
    /// converting its neighbours.
    #[tokio::test]
    async fn convergence_skips_a_malformed_envelope_and_rewrites_its_neighbor() {
        let (store, _wal, metadata, blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let base_content = Bytes::from(vec![b'S'; 4096]);
        let mut target_vec = base_content.to_vec();
        target_vec[100..104].copy_from_slice(b"SKIP");
        let target_content = Bytes::from(target_vec);
        let base_hash = Hash::from_content(&base_content);
        let target_hash = Hash::from_content(&target_content);

        cas.put(base_content.clone()).await.unwrap();
        let legacy_payload = crate::delta::codec::VcdiffCodec
            .diff(&base_content, &target_content)
            .expect("legacy patch must encode");
        let legacy =
            crate::delta::versions::legacy_v3_wire_for_tests(&crate::delta::object::DeltaState {
                base_hash,
                content_len: target_content.len() as u64,
                payload: legacy_payload,
                codec: DeltaCodecId::Vcdiff,
            });
        blob.write(target_hash, ObjectEncoding::Delta { base_hash }, Bytes::from(legacy.clone()))
            .await
            .unwrap();
        metadata
            .put(
                target_hash,
                MetadataEntry {
                    len: target_content.len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash },
                },
            )
            .await
            .unwrap();
        cas.set_constraint(target_hash, [base_hash].into()).await.unwrap();

        // A second delta-encoded hash whose blob is not an envelope at all.
        let malformed = Bytes::from_static(b"not a delta envelope");
        let malformed_hash = Hash::from_content(b"malformed target");
        blob.write(malformed_hash, ObjectEncoding::Delta { base_hash }, malformed.clone())
            .await
            .unwrap();
        metadata
            .put(
                malformed_hash,
                MetadataEntry {
                    len: malformed.len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash },
                },
            )
            .await
            .unwrap();
        cas.set_constraint(malformed_hash, [base_hash].into()).await.unwrap();

        cas.drain_convergence()
            .await
            .expect("a malformed neighbor must not abort the considered pass");

        let rewritten = blob.read_delta(&target_hash).await.unwrap();
        let (version, state) = crate::delta::versions::decode_delta_state_versioned(&rewritten)
            .expect("the neighbor must still be rewritten");
        assert_eq!(version, 4, "one bad envelope must not abort the considered pass");
        assert_eq!(state.codec, DeltaCodecId::ReferencePrefixZstd);
        assert_eq!(
            blob.read_delta(&malformed_hash).await.unwrap(),
            malformed,
            "the malformed envelope must be left untouched"
        );
        assert_eq!(cas.get(target_hash).await.unwrap(), target_content);
    }

    /// The in-memory blob store does not decode a `.diff` on read, so the
    /// skip test above cannot see an envelope rejected by verification. This
    /// one uses a filesystem store that checks every read. The bad hash sorts
    /// before the good one, so a tick that aborts on the bad read never
    /// reaches the neighbour at all.
    #[tokio::test]
    async fn a_rejected_delta_on_a_verifying_filesystem_store_does_not_stop_its_neighbor_rewrite() {
        let dir = mediapm_utils::temp::output_dir().expect("output dir");
        let blob = FileSystemBlobStore::create(
            dir.path().join("blobs"),
            vec![VerifyTriggerStrategy::Modified, VerifyTriggerStrategy::Sample { denominator: 1 }],
        )
        .await
        .expect("verifying blob store");
        let metadata = InMemoryMetadataStore::new();
        let cas = CasStore::new(
            InMemoryWal::new(),
            metadata.clone(),
            blob.clone(),
            WalPosition::ZERO,
            Duration::ZERO,
        );

        let base_content = Bytes::from(vec![b'F'; 4096]);
        let mut target_vec = base_content.to_vec();
        target_vec[100..104].copy_from_slice(b"FILE");
        let target_content = Bytes::from(target_vec);
        let base_hash = Hash::from_content(&base_content);
        let target_hash = Hash::from_content(&target_content);

        cas.put(base_content.clone()).await.expect("base must be stored");
        let legacy_payload = crate::delta::codec::VcdiffCodec
            .diff(&base_content, &target_content)
            .expect("legacy patch must encode");
        let legacy =
            crate::delta::versions::legacy_v3_wire_for_tests(&crate::delta::object::DeltaState {
                base_hash,
                content_len: target_content.len() as u64,
                payload: legacy_payload,
                codec: DeltaCodecId::Vcdiff,
            });
        blob.write(target_hash, ObjectEncoding::Delta { base_hash }, Bytes::from(legacy.clone()))
            .await
            .expect("legacy envelope must be stored");
        metadata
            .put(
                target_hash,
                MetadataEntry {
                    len: target_content.len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash },
                },
            )
            .await
            .expect("legacy metadata must be stored");
        cas.set_constraint(target_hash, [base_hash].into()).await.expect("target constraint");

        // A short search keeps the ordering property independent of a
        // particular blake3 value. The bad object must come first in the
        // sorted considered set, not merely be present somewhere in it.
        let malformed = (0u32..1024)
            .map(|index| Bytes::from(format!("bad envelope {index}").into_bytes()))
            .find(|candidate| Hash::from_content(candidate) < target_hash)
            .expect("some short payload must sort before the target");
        let malformed_hash = Hash::from_content(&malformed);
        blob.write(malformed_hash, ObjectEncoding::Delta { base_hash }, malformed.clone())
            .await
            .expect("malformed envelope must be stored");
        metadata
            .put(
                malformed_hash,
                MetadataEntry {
                    len: malformed.len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash },
                },
            )
            .await
            .expect("malformed metadata must be stored");
        cas.set_constraint(malformed_hash, [base_hash].into()).await.expect("bad constraint");

        blob.read_delta(&malformed_hash)
            .await
            .expect_err("the verifying store must reject the malformed .diff on read");

        let report =
            cas.drain_convergence().await.expect("one rejected envelope must not abort the pass");
        assert!(report.maintenance_done, "the good neighbour must still be rewritten");

        let rewritten = blob.read_delta(&target_hash).await.expect("neighbour must survive");
        let (version, state) = crate::delta::versions::decode_delta_state_versioned(&rewritten)
            .expect("neighbour envelope must still be rewritten");
        assert_eq!(version, 4, "the legacy envelope must reach the current version");
        assert_eq!(state.codec, DeltaCodecId::ReferencePrefixZstd);
        assert_eq!(cas.get(target_hash).await.expect("target must read"), target_content);

        let on_disk = tokio::fs::read(crate::storage::blob_store::versions::hash_to_delta_path(
            blob.root(),
            &malformed_hash,
        ))
        .await
        .expect("the rejected .diff must still be on disk");
        assert_eq!(on_disk, malformed, "the rejected envelope must be left untouched");
    }

    /// A convergence rewrite must not persist a delta envelope larger than
    /// the full object it is meant to replace.
    #[tokio::test]
    async fn convergence_keeps_a_legacy_envelope_when_the_rewrite_is_larger_than_full() {
        let (store, _wal, metadata, blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let base_content = Bytes::from_static(b"tiny base");
        let target_content = Bytes::from_static(b"tiny");
        let base_hash = Hash::from_content(&base_content);
        let target_hash = Hash::from_content(&target_content);

        cas.put(base_content.clone()).await.unwrap();
        let legacy_payload = crate::delta::codec::VcdiffCodec
            .diff(&base_content, &target_content)
            .expect("legacy patch must encode");
        let legacy =
            crate::delta::versions::legacy_v3_wire_for_tests(&crate::delta::object::DeltaState {
                base_hash,
                content_len: target_content.len() as u64,
                payload: legacy_payload,
                codec: DeltaCodecId::Vcdiff,
            });
        blob.write(target_hash, ObjectEncoding::Delta { base_hash }, Bytes::from(legacy.clone()))
            .await
            .unwrap();
        metadata
            .put(
                target_hash,
                MetadataEntry {
                    len: target_content.len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash },
                },
            )
            .await
            .unwrap();
        cas.set_constraint(target_hash, [base_hash].into()).await.unwrap();

        cas.drain_convergence().await.expect("drain must survive a small target");

        assert_eq!(
            blob.read_delta(&target_hash).await.unwrap(),
            legacy,
            "an envelope larger than the full object must not be persisted"
        );
        assert_eq!(cas.get(target_hash).await.unwrap(), target_content);
    }

    /// Replaying a `Put` must not regress an encoding a later event advanced.
    ///
    /// A `Put` entry is materialized once, but nothing in the WAL makes its
    /// application exclusive: the same hash can be committed twice (identical
    /// content yields the same hash, so two `put()` calls append two `Put`
    /// entries), and a background consumer can replay an entry whose earlier
    /// application has since been overtaken by the optimizer. Writing the
    /// metadata entry unconditionally reset a delta-encoded object back to
    /// `Full`, discarding the optimizer's work and racing a concurrent
    /// `stat`. Replay is therefore required to be idempotent on the metadata
    /// side: content addressing makes `len` identical for an entry that is
    /// already present, and the only field a later event can have advanced is
    /// `encoding`, so "the entry is absent" is the correct condition for
    /// materializing.
    #[tokio::test]
    async fn put_replay_preserves_a_newer_delta_encoding() {
        let (store, wal, metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let (base_content, target_content) = similar_content_pair(b'B', b"WAL_REPLAY");

        let base = cas.put(base_content).await.unwrap();
        let target = cas.put(target_content.clone()).await.unwrap();
        cas.set_constraint(target, [base].into()).await.unwrap();
        cas.run_maintenance_cycle().await.unwrap();

        let entry = metadata.get(&target).await.unwrap().expect("target must be materialized");
        assert!(
            matches!(entry.encoding, ObjectEncoding::Delta { .. }),
            "precondition: optimizer must have rewritten the target as a delta, got {:?}",
            entry.encoding
        );

        // A second `Put` entry for the same hash, as a re-commit of identical
        // content appends. Nothing about the content changed, so the
        // delta encoding the optimizer already wrote must survive.
        wal.append(WalEntry::Put { hash: target, data: target_content }).await.unwrap();
        let consumed = cas.0.bg_engine().run_wal_consumer().await.unwrap();
        assert_eq!(consumed, 1, "the appended Put entry must be the one replayed");

        let after = metadata.get(&target).await.unwrap().expect("target still materialized");
        assert!(
            matches!(after.encoding, ObjectEncoding::Delta { .. }),
            "replaying an applied Put regressed the encoding to {:?}",
            after.encoding
        );
        assert_eq!(after.len, entry.len, "replay must not change the recorded length");
    }

    /// Two consumers sharing one store must not each consume the same range.
    ///
    /// Replay batches are not independent: overlapping consumers race on the
    /// shared `<path>.tmp` staging files (so one replay's rename deletes the
    /// file the other is about to rename, failing it with `NotFound`) and on
    /// the checkpoint (which only advances at the end of a batch, so neither
    /// sees the other's progress). The background consumer spawned by
    /// `FileSystemCas::open` and a foreground `run_maintenance_cycle` are
    /// scheduled on the *same* engine, which is what this joins.
    /// [`BackgroundEngine::consume_lock`] makes the range exclusive, so the
    /// reported entry counts of two concurrent runs sum to at most the number
    /// of entries in the WAL.
    #[tokio::test]
    async fn concurrent_consumers_never_double_consume_a_range() {
        let (store, _wal, _metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        for index in 0..8u8 {
            cas.put(Bytes::from(vec![index; 128])).await.unwrap();
        }

        let (first, second) = tokio::join!(
            cas.0.bg_engine().run_wal_consumer(),
            cas.0.bg_engine().run_wal_consumer()
        );
        let consumed = first.expect("first consumer") + second.expect("second consumer");
        assert!(consumed > 0, "at least one consumer must drain the WAL");
        assert!(
            consumed <= 8,
            "entry counts {consumed} exceed the 8 WAL entries: the same range was consumed twice"
        );
    }

    /// A corruption record is part of the maintenance outcome, so a pass that
    /// clears it reports the new count instead of a stale one.
    #[tokio::test]
    async fn maintenance_reports_corrupted_count_and_clear_transition() {
        let (store, _wal, metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let hash = cas.put(Bytes::from_static(b"corrupt-me")).await.unwrap();
        cas.0.bg_engine().run_wal_consumer().await.unwrap();

        metadata.mark_corrupted(hash).await.unwrap();
        let marked = cas.0.bg_engine().run_maintenance().await.unwrap();
        assert_eq!(marked.corrupted_objects, 1);

        metadata.clear_corrupted(&hash).await.unwrap();
        let cleared = cas.0.bg_engine().run_maintenance().await.unwrap();
        assert_eq!(cleared.corrupted_objects, 0);
    }

    /// Metadata wrapper that fails corruption-record clearing, so tests can
    /// exercise best-effort clear paths.
    #[derive(Clone)]
    struct FailClearMetadata<M> {
        inner: M,
    }

    #[async_trait::async_trait]
    impl<M: MetadataStore> MetadataStore for FailClearMetadata<M> {
        async fn put(&self, hash: Hash, entry: MetadataEntry) -> Result<(), CasError> {
            self.inner.put(hash, entry).await
        }

        async fn get(&self, hash: &Hash) -> Result<Option<MetadataEntry>, CasError> {
            self.inner.get(hash).await
        }

        async fn delete(&self, hash: &Hash) -> Result<(), CasError> {
            self.inner.delete(hash).await
        }

        async fn list_hashes(&self) -> Result<Vec<Hash>, CasError> {
            self.inner.list_hashes().await
        }

        async fn len(&self) -> usize {
            self.inner.len().await
        }

        async fn set_constraint(
            &self,
            target: Hash,
            bases: BTreeSet<Hash>,
        ) -> Result<(), CasError> {
            self.inner.set_constraint(target, bases).await
        }

        async fn get_constraint(&self, target: &Hash) -> Result<BTreeSet<Hash>, CasError> {
            self.inner.get_constraint(target).await
        }

        async fn list_targets(&self) -> Result<Vec<Hash>, CasError> {
            self.inner.list_targets().await
        }

        async fn prune_targets(&self, live: &HashSet<Hash>) -> Result<PrunedConstraints, CasError> {
            self.inner.prune_targets(live).await
        }

        async fn prune_target(
            &self,
            target: Hash,
            live: &HashSet<Hash>,
        ) -> Result<PrunedConstraints, CasError> {
            self.inner.prune_target(target, live).await
        }

        async fn clear_corrupted(&self, _hash: &Hash) -> Result<(), CasError> {
            Err(CasError::internal("simulated clear_corrupted failure"))
        }

        async fn mark_corrupted(&self, hash: Hash) -> Result<(), CasError> {
            self.inner.mark_corrupted(hash).await
        }

        async fn list_corrupted(&self) -> Result<Vec<Hash>, CasError> {
            self.inner.list_corrupted().await
        }

        async fn sync_hash(&self, hash: &Hash) -> Result<(), CasError> {
            self.inner.sync_hash(hash).await
        }

        async fn set_constraint_syncing(
            &self,
            target: Hash,
            bases: BTreeSet<Hash>,
        ) -> Result<(), CasError> {
            self.inner.set_constraint_syncing(target, bases).await
        }

        async fn rebuild_from_wal(
            &self,
            wal: &dyn crate::storage::wal::Wal,
        ) -> Result<(), CasError> {
            self.inner.rebuild_from_wal(wal).await
        }
    }

    /// A `read_full_bytes` recovery that serves bytes from the full-blob fallback
    /// must not fail if clearing the corruption record fails. The bytes are
    /// already in hand; the clear is best-effort and the collapse pass remains
    /// authoritative.
    #[tokio::test]
    async fn read_full_bytes_recovery_clear_failure_is_best_effort() {
        #[derive(Clone)]
        struct SplitBlobStore {
            full: InMemoryBlobStore,
            delta: InMemoryBlobStore,
        }

        impl SplitBlobStore {
            fn new() -> Self {
                Self { full: InMemoryBlobStore::new(), delta: InMemoryBlobStore::new() }
            }
        }

        #[async_trait::async_trait]
        impl BlobStore for SplitBlobStore {
            async fn write(
                &self,
                hash: Hash,
                encoding: ObjectEncoding,
                data: Bytes,
            ) -> Result<(), CasError> {
                match encoding {
                    ObjectEncoding::Full => self.full.write(hash, encoding, data).await,
                    ObjectEncoding::Delta { .. } => self.delta.write(hash, encoding, data).await,
                }
            }

            async fn read(&self, hash: &Hash) -> Result<Bytes, CasError> {
                self.full.read(hash).await
            }

            async fn read_delta(&self, hash: &Hash) -> Result<Bytes, CasError> {
                self.delta.read_delta(hash).await
            }

            async fn delete(&self, hash: &Hash) -> Result<(), CasError> {
                self.full.delete(hash).await?;
                self.delta.delete(hash).await
            }
        }

        let wal = InMemoryWal::new();
        let inner_meta = InMemoryMetadataStore::new();
        let blob = SplitBlobStore::new();
        let metadata = FailClearMetadata { inner: inner_meta.clone() };
        let store =
            CasStore::new(wal.clone(), metadata, blob.clone(), WalPosition::ZERO, Duration::ZERO);

        let (base_bytes, target_bytes) = similar_content_pair(b'R', b"CLEAR");
        let base = store.put(base_bytes).await.unwrap();
        let target = store.put(target_bytes.clone()).await.unwrap();
        store.set_constraint(base, BTreeSet::from([Hash::empty()])).await.unwrap();
        store.set_constraint(target, BTreeSet::from([base])).await.unwrap();
        store.run_maintenance_cycle().await.unwrap();

        let entry = inner_meta.get(&target).await.unwrap().expect("target metadata");
        let ObjectEncoding::Delta { base_hash } = entry.encoding else {
            panic!("the setup requires the target to be delta-encoded");
        };

        // Corrupt the delta payload but keep the correct full blob present so
        // read_full_bytes takes the full-blob fallback path.
        blob.write(target, ObjectEncoding::Full, target_bytes.clone()).await.unwrap();
        blob.write(target, ObjectEncoding::Delta { base_hash }, Bytes::from_static(b"garbage"))
            .await
            .unwrap();

        inner_meta.mark_corrupted(target).await.unwrap();

        let recovered = store
            .bg_engine()
            .read_full_bytes(&target)
            .await
            .expect("best-effort clear failure must not fail the recovery")
            .expect("the full fallback blob must be returned");

        assert_eq!(
            recovered, target_bytes,
            "the recovery must return the verified full bytes despite the clear failure"
        );
        assert_eq!(
            inner_meta.list_corrupted().await.unwrap(),
            vec![target],
            "a best-effort clear failure must leave the corruption record for the collapse pass"
        );
    }

    /// A target inside the compression budget is still rewritten as a delta,
    /// and the convergence report does not count it as streamed.
    #[tokio::test]
    async fn memory_bounded_under_budget_delta_compresses() {
        let (store, _wal, metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let (base_content, target_content) = similar_content_pair(b'A', b"BOUND");
        let base = cas.put(base_content).await.unwrap();
        let target = cas.put(target_content.clone()).await.unwrap();
        cas.set_constraint(base, [Hash::empty()].into()).await.unwrap();
        cas.set_constraint(target, [base].into()).await.unwrap();

        let report = cas.drain_convergence().await.expect("drain");
        println!("under_budget_report: {report:?}");
        assert!(report.maintenance_done, "under-budget target must be rewritten");
        assert_eq!(report.streamed_objects, 0, "under-budget target must not be streamed");
        let entry = metadata.get(&target).await.unwrap().expect("target must be materialized");
        println!("under_budget_encoding: {:?}", entry.encoding);
        assert!(
            matches!(entry.encoding, ObjectEncoding::Delta { .. }),
            "under-budget target must be delta-encoded, got {:?}",
            entry.encoding
        );
        assert_eq!(cas.get(target).await.unwrap(), target_content);
    }

    /// A target above the memory budget keeps its streamed full encoding and
    /// appears once in the maintenance report instead of being skipped silently.
    #[tokio::test]
    async fn memory_bounded_over_budget_is_streamed_and_reported() {
        let (store, _wal, metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let target_bytes = vec![0x7Cu8; 24 * 1024 * 1024];
        let base = cas.put(Bytes::from(vec![0x7Cu8; 1024 * 1024])).await.unwrap();
        let target = cas.put_stream(&target_bytes[..]).await.unwrap();
        cas.set_constraint(base, [Hash::empty()].into()).await.unwrap();
        cas.set_constraint(target, [base].into()).await.unwrap();

        let report = cas.run_maintenance_cycle().await.expect("maintenance");
        println!("over_budget_report: {report:?}");
        assert_eq!(report.streamed_objects, 1, "target beyond the budget must be counted");
        let entry = metadata.get(&target).await.unwrap().expect("target must be materialized");
        println!("over_budget_encoding: {:?}", entry.encoding);
        assert!(
            matches!(entry.encoding, ObjectEncoding::Full),
            "over-budget target must stay full, got {:?}",
            entry.encoding
        );
        assert_eq!(entry.len, 24 * 1024 * 1024);
        let mut restored = Vec::new();
        cas.get_to_writer(target, &mut restored).await.unwrap();
        assert_eq!(restored, target_bytes);
    }

    /// A base larger than the codec window leaves the target full and reports
    /// that decision, even when the pair would fit the byte budget.
    #[tokio::test]
    async fn memory_bounded_base_over_window_is_streamed_and_reported() {
        let (store, _wal, metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let base_bytes = vec![0x9Eu8; 17 * 1024 * 1024];
        let target_content = Bytes::from(vec![0x9Eu8; 1024 * 1024 + 64]);
        let base = cas.put(Bytes::from(base_bytes)).await.unwrap();
        let target = cas.put(target_content.clone()).await.unwrap();
        cas.set_constraint(base, [Hash::empty()].into()).await.unwrap();
        cas.set_constraint(target, [base].into()).await.unwrap();

        let report = cas.drain_convergence().await.expect("drain");
        println!("over_window_report: {report:?}");
        assert_eq!(report.streamed_objects, 1, "base beyond the window must be counted");
        let entry = metadata.get(&target).await.unwrap().expect("target must be materialized");
        println!("over_window_encoding: {:?}", entry.encoding);
        assert!(
            matches!(entry.encoding, ObjectEncoding::Full),
            "target with an oversized base must stay full, got {:?}",
            entry.encoding
        );
        assert_eq!(cas.get(target).await.unwrap(), target_content);
    }

    /// A target at the VCDIFF hard window is admitted and the streaming read
    /// path reconstructs it across multiple 8 MiB encode windows.
    #[tokio::test]
    async fn memory_bounded_target_at_vcdiff_window_roundtrips_through_writer() {
        let (store, _wal, metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let base_bytes = Bytes::from(vec![0xA7u8; 64 * 1024]);
        let target_bytes = Bytes::from(vec![0xA7u8; 16 * 1024 * 1024]);
        let base = cas.put(base_bytes).await.unwrap();
        let target = cas.put(target_bytes.clone()).await.unwrap();
        cas.set_constraint(base, [Hash::empty()].into()).await.unwrap();
        cas.set_constraint(target, [base].into()).await.unwrap();

        let report = cas.drain_convergence().await.expect("drain");
        assert_eq!(report.streamed_objects, 0, "a target at the codec window must not be declined");
        let entry = metadata.get(&target).await.unwrap().expect("target must be materialized");
        assert!(
            matches!(entry.encoding, ObjectEncoding::Delta { .. }),
            "large in-budget target must be delta-encoded, got {:?}",
            entry.encoding
        );
        let mut restored = Vec::new();
        cas.get_to_writer(target, &mut restored).await.unwrap();
        assert_eq!(restored, target_bytes, "multi-window VCDIFF must round-trip");
    }

    /// A target already delta-encoded against a different base keeps that
    /// encoding when a new trial is declined, so it is not a streamed object.
    #[tokio::test]
    async fn memory_bounded_existing_delta_is_not_counted_as_streamed() {
        let (store, _wal, metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        let (base_content, target_content) = similar_content_pair(b'X', b"KEEPDELTA");
        let base = cas.put(base_content).await.unwrap();
        let oversized_base = cas.put(Bytes::from(vec![0xC2u8; 17 * 1024 * 1024])).await.unwrap();
        let target = cas.put(target_content).await.unwrap();
        cas.set_constraint(base, [Hash::empty()].into()).await.unwrap();
        cas.set_constraint(oversized_base, [Hash::empty()].into()).await.unwrap();
        cas.set_constraint(target, [base].into()).await.unwrap();
        cas.run_maintenance_cycle().await.expect("first maintenance");

        let before = metadata.get(&target).await.unwrap().expect("target metadata");
        let ObjectEncoding::Delta { base_hash } = before.encoding else {
            panic!("precondition: target must first be a delta against the small base");
        };
        assert_eq!(base_hash, base);

        cas.set_constraint(target, [oversized_base].into()).await.unwrap();
        let report = cas.run_maintenance_cycle().await.expect("second maintenance");
        assert_eq!(
            report.streamed_objects, 0,
            "a decline that leaves a Delta object in place is not a streamed object"
        );
        let after = metadata.get(&target).await.unwrap().expect("target metadata");
        assert_eq!(after.encoding, before.encoding, "declined trial must preserve the delta");
    }

    /// An already-optimal delta with an oversized base must be declined from
    /// metadata without reconstructing the target first.
    #[tokio::test]
    async fn memory_bounded_oversized_existing_delta_is_not_materialized() {
        use std::sync::atomic::AtomicUsize;

        #[derive(Clone)]
        struct CountingDeltaReads {
            inner: InMemoryBlobStore,
            target: Hash,
            target_delta_reads: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl BlobStore for CountingDeltaReads {
            async fn write(
                &self,
                hash: Hash,
                encoding: ObjectEncoding,
                data: Bytes,
            ) -> Result<(), CasError> {
                self.inner.write(hash, encoding, data).await
            }

            async fn read(&self, hash: &Hash) -> Result<Bytes, CasError> {
                self.inner.read(hash).await
            }

            async fn read_delta(&self, hash: &Hash) -> Result<Bytes, CasError> {
                if *hash == self.target {
                    self.target_delta_reads.fetch_add(1, Ordering::SeqCst);
                }
                self.inner.read_delta(hash).await
            }

            async fn delete(&self, hash: &Hash) -> Result<(), CasError> {
                self.inner.delete(hash).await
            }

            async fn delete_encoding(
                &self,
                hash: Hash,
                encoding: ObjectEncoding,
            ) -> Result<(), CasError> {
                self.inner.delete_encoding(hash, encoding).await
            }
        }

        let wal = InMemoryWal::new();
        let metadata = InMemoryMetadataStore::new();
        let reads = Arc::new(AtomicUsize::new(0));
        let base_bytes = Bytes::from(vec![0xD3u8; 17 * 1024 * 1024]);
        let target_bytes = Bytes::from(vec![0xD3u8; 4096]);
        let base = Hash::from_content(&base_bytes);
        let target = Hash::from_content(&target_bytes);

        // A legacy delta naming the oversized base, whose patch cannot
        // reconstruct the target. The old already-optimal check reconstructed
        // it before the bounds check; the new order must not read it at all.
        let wrong_patch = DeltaPatch::diff_with_codec(
            b"not the stored base",
            &target_bytes,
            DeltaCodecId::Vcdiff,
        )
        .unwrap();
        let envelope = Bytes::from(
            StoredObject::delta(
                base,
                target_bytes.len() as u64,
                wrong_patch.encode().to_vec(),
                DeltaCodecId::Vcdiff,
            )
            .encode(),
        );
        let blob = CountingDeltaReads {
            inner: InMemoryBlobStore::new(),
            target,
            target_delta_reads: reads.clone(),
        };
        blob.write(base, ObjectEncoding::Full, base_bytes).await.unwrap();
        blob.write(target, ObjectEncoding::Delta { base_hash: base }, envelope).await.unwrap();
        metadata
            .put(base, MetadataEntry { len: 17 * 1024 * 1024, encoding: ObjectEncoding::Full })
            .await
            .unwrap();
        metadata
            .put(
                target,
                MetadataEntry {
                    len: target_bytes.len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash: base },
                },
            )
            .await
            .unwrap();
        metadata.set_constraint(target, [base].into()).await.unwrap();

        let store = CasStore::new(wal, metadata.clone(), blob, WalPosition::ZERO, Duration::ZERO);
        let report = store.run_maintenance_cycle().await.expect("maintenance");

        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "bounds must be checked before the already-optimal delta read"
        );
        assert_eq!(
            report.streamed_objects, 0,
            "an existing Delta declined by bounds is not a streamed object"
        );
        let entry = metadata.get(&target).await.unwrap().expect("target metadata");
        assert_eq!(
            entry.encoding,
            ObjectEncoding::Delta { base_hash: base },
            "the existing delta must be left alone"
        );
    }

    /// The byte budget and both 16 MiB codec-window edges are inclusive.
    #[test]
    fn delta_trial_bounds_accept_48_mib_estimate_and_reject_16_mib_edges() {
        assert_eq!(
            defaults::DELTA_COMPRESSION_BUDGET,
            defaults::DELTA_BASE_WINDOW_LIMIT + 2 * defaults::DELTA_TARGET_WINDOW_LIMIT,
            "the 48 MiB budget must match two target-sized buffers plus a maximal base"
        );
        assert!(
            delta_trial_fits_bounds(
                defaults::DELTA_BASE_WINDOW_LIMIT,
                defaults::DELTA_TARGET_WINDOW_LIMIT
            ),
            "16 MiB base plus two 16 MiB buffers is exactly the 48 MiB budget"
        );
        assert!(
            !delta_trial_fits_bounds(defaults::DELTA_BASE_WINDOW_LIMIT + 1, 0),
            "a base one byte over 16 MiB must be declined"
        );
        assert!(
            !delta_trial_fits_bounds(0, defaults::DELTA_TARGET_WINDOW_LIMIT + 1),
            "a target one byte over 16 MiB must be declined"
        );
        assert!(!delta_trial_fits_bounds(
            defaults::DELTA_BASE_WINDOW_LIMIT,
            defaults::DELTA_TARGET_WINDOW_LIMIT + 1
        ));
    }

    /// Independent deterministic byte streams, so a fixture can pick bases by
    /// hash without depending on runtime randomness.
    fn pseudo_random_content(seed: u64, len: usize) -> Bytes {
        let mut state = seed;
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            out.push(u8::try_from(z & 0xFF).expect("masked to one byte"));
        }
        Bytes::from(out)
    }

    /// One small edit in the middle, leaving both sampled ends of the target
    /// byte-for-byte equal to the close base.
    fn edited_content(base: &[u8], marker: &[u8]) -> Bytes {
        let mut target = base.to_vec();
        let start = base.len() / 2;
        target[start..start + marker.len()].copy_from_slice(marker);
        Bytes::from(target)
    }

    /// A base that still shares most of its bytes with the target, but has
    /// edits in both sampled ends, so its patch is accepted yet larger.
    fn moderately_edited(base: &[u8], mask: u8) -> Bytes {
        let mut out = base.to_vec();
        for (index, byte) in out.iter_mut().enumerate() {
            if index % 64 == 0 {
                *byte ^= mask;
            }
            if (index < 64 || index >= base.len() - 64) && index % 16 == 0 {
                *byte ^= mask.wrapping_add(0x5A);
            }
        }
        Bytes::from(out)
    }

    /// Stores the given bases and target, runs one maintenance pass, and reads
    /// the realized payload length out of the stored delta envelope.
    async fn measure_stored_payload(
        bases: &[(Hash, Bytes)],
        target: Hash,
        target_content: Bytes,
    ) -> (Hash, usize) {
        let (store, _wal, metadata, blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        for (hash, content) in bases {
            assert_eq!(cas.put(content.clone()).await.unwrap(), *hash);
            cas.set_constraint(*hash, [Hash::empty()].into()).await.unwrap();
        }
        assert_eq!(cas.put(target_content).await.unwrap(), target);
        cas.set_constraint(target, bases.iter().map(|(hash, _)| *hash).collect::<BTreeSet<_>>())
            .await
            .unwrap();
        cas.run_maintenance_cycle().await.unwrap();

        let entry = metadata.get(&target).await.unwrap().expect("target metadata");
        let ObjectEncoding::Delta { base_hash } = entry.encoding else {
            panic!("target must be delta-encoded, got {:?}", entry.encoding);
        };
        let envelope = blob.read_delta(&target).await.expect("stored delta envelope");
        let stored = StoredObject::decode_delta(&envelope).expect("decodable envelope");
        assert_eq!(stored.state().base_hash, base_hash, "envelope must name the chosen base");
        (base_hash, stored.payload().len())
    }

    /// The realized stored patch from content-aware ranking must be smaller
    /// than sorted first-fit's on the same on-store pairs.
    #[tokio::test]
    async fn ranked_selection_beats_sorted_first_fit_in_stored_payload() {
        let len = 8192;
        let close = pseudo_random_content(0x51_50_4C_49_54, len);
        let close_hash = Hash::from_content(&close);
        let target_content = edited_content(&close, b"RANKING-MARKER");
        let target = Hash::from_content(&target_content);
        let medium = (1u8..=255)
            .map(|mask| moderately_edited(&close, mask))
            .find(|content| Hash::from_content(content) < close_hash)
            .expect("a lower-hash partial-match base must exist");
        let medium_hash = Hash::from_content(&medium);
        assert_ne!(medium_hash, target);

        let (first_base, first_len) = measure_stored_payload(
            &[(medium_hash, medium.clone())],
            target,
            target_content.clone(),
        )
        .await;
        assert_eq!(first_base, medium_hash, "sorted first-fit must choose the lower hash");

        let (ranked_base, ranked_len) = measure_stored_payload(
            &[(medium_hash, medium), (close_hash, close)],
            target,
            target_content,
        )
        .await;
        println!(
            "first_fit_payload={first_len} ranked_payload={ranked_len} \
             first_fit_base={first_base} ranked_base={ranked_base}"
        );
        assert_eq!(ranked_base, close_hash, "ranking must choose the similar base");
        assert!(
            ranked_len < first_len,
            "ranked stored payload {ranked_len} must beat first-fit {first_len}"
        );
    }

    /// Counts full-blob reads for one fixed set of candidate hashes.
    #[derive(Clone)]
    struct CountingCandidateReads {
        inner: InMemoryBlobStore,
        candidates: Arc<HashSet<Hash>>,
        reads: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl BlobStore for CountingCandidateReads {
        async fn write(
            &self,
            hash: Hash,
            encoding: ObjectEncoding,
            data: Bytes,
        ) -> Result<(), CasError> {
            self.inner.write(hash, encoding, data).await
        }

        async fn read(&self, hash: &Hash) -> Result<Bytes, CasError> {
            if self.candidates.contains(hash) {
                self.reads.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.read(hash).await
        }

        async fn read_delta(&self, hash: &Hash) -> Result<Bytes, CasError> {
            self.inner.read_delta(hash).await
        }

        async fn delete(&self, hash: &Hash) -> Result<(), CasError> {
            self.inner.delete(hash).await
        }
    }

    /// Ranking must read a bounded number of candidate payloads even when the
    /// constraint set is much larger than the inspection budget.
    #[tokio::test]
    async fn ranking_caps_candidate_payload_reads() {
        let len = 4096;
        let close = pseudo_random_content(0xC0_FF_EE, len);
        let close_hash = Hash::from_content(&close);
        let mut far = Vec::new();
        for seed in 1..256u64 {
            let content = pseudo_random_content(seed, len);
            let hash = Hash::from_content(&content);
            if hash < close_hash {
                far.push((hash, content));
            }
            if far.len() == 10 {
                break;
            }
        }
        assert_eq!(far.len(), 10, "the fixture needs ten lower-hash bases");
        let target_content = edited_content(&close, b"CAP");
        let target = Hash::from_content(&target_content);
        let candidates = far
            .iter()
            .map(|(hash, _)| *hash)
            .chain(std::iter::once(close_hash))
            .collect::<HashSet<_>>();
        let reads = Arc::new(AtomicUsize::new(0));
        let blob = CountingCandidateReads {
            inner: InMemoryBlobStore::new(),
            candidates: Arc::new(candidates),
            reads: Arc::clone(&reads),
        };
        let store = CasStore::new(
            InMemoryWal::new(),
            InMemoryMetadataStore::new(),
            blob,
            WalPosition::ZERO,
            Duration::ZERO,
        );
        let cas = store;
        for (hash, content) in &far {
            assert_eq!(cas.put(content.clone()).await.unwrap(), *hash);
            cas.set_constraint(*hash, [Hash::empty()].into()).await.unwrap();
        }
        assert_eq!(cas.put(close).await.unwrap(), close_hash);
        cas.set_constraint(close_hash, [Hash::empty()].into()).await.unwrap();
        assert_eq!(cas.put(target_content.clone()).await.unwrap(), target);
        let mut constraint = far.iter().map(|(hash, _)| *hash).collect::<BTreeSet<_>>();
        constraint.insert(close_hash);
        cas.set_constraint(target, constraint).await.unwrap();

        let mut live = far.iter().map(|(hash, _)| *hash).collect::<HashSet<_>>();
        live.insert(close_hash);
        live.insert(target);
        reads.store(0, Ordering::SeqCst);
        let mut did_work = false;
        let mut streamed = 0;
        cas.bg_engine()
            .run_optimizer(&live, &[target], &mut did_work, &mut streamed)
            .await
            .unwrap();
        let count = reads.load(Ordering::SeqCst);
        println!("candidate_payload_reads={count}");
        assert!(count > 1, "ranking must inspect more than one candidate, got {count}");
        assert!(count <= 8, "ranking must inspect at most eight payloads, got {count}");
        assert_eq!(cas.get(target).await.unwrap(), target_content);
    }

    /// The sample must look at both ends and ignore edits in the middle.
    #[test]
    fn delta_base_similarity_counts_matching_prefix_and_suffix_bytes() {
        let target = [1u8; 256];
        let mut ends_match = target.to_vec();
        ends_match[128] = 2;
        let mut two_mismatches = target.to_vec();
        two_mismatches[0] = 2;
        two_mismatches[255] = 2;

        assert_eq!(delta_base_similarity(&target, &ends_match), 128);
        assert_eq!(delta_base_similarity(&target, &two_mismatches), 126);
        assert_eq!(delta_base_similarity(&target, &[2u8; 256]), 0);
    }

    /// Control that resumes from a pre-seeded cursor, as a reopened process
    /// would after an interrupted pass.
    async fn resumed_control(
        dir: &std::path::Path,
        phase: MaintenancePhase,
        after: Option<Hash>,
    ) -> MaintenanceControl {
        let cursor = crate::storage::maintenance::MaintenanceCursor::with_schema_file(dir, None);
        let progress = MaintenanceProgress { phase, after };
        cursor.save(progress).await.unwrap();
        MaintenanceControl::new(
            cursor,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            progress,
        )
    }

    /// A store with `count` objects, returning it with their sorted hashes.
    async fn store_with_objects(count: usize) -> (InMemoryCas, Vec<Hash>) {
        let (store, _wal, _metadata, _blob) = shared_mem_store();
        let cas = InMemoryCas(store);
        for index in 0..count {
            cas.put(Bytes::from(format!("resume-{index}"))).await.unwrap();
        }
        let mut hashes = cas.list_hashes().await.unwrap();
        hashes.sort_unstable();
        (cas, hashes)
    }

    #[tokio::test]
    async fn full_pass_visits_every_phase_unit() {
        let (cas, hashes) = store_with_objects(5).await;
        for hash in hashes.iter().take(3) {
            cas.set_constraint(*hash, [Hash::empty()].into()).await.unwrap();
        }
        let control = MaintenanceControl::transient(Arc::new(AtomicBool::new(false)));
        let outcome = cas.0.bg_engine().run_maintenance_pass(&control).await.unwrap();
        assert!(outcome.completed);
        assert_eq!(outcome.optimizer_units, hashes.len());
        assert_eq!(outcome.collapse_units, hashes.len());
        assert_eq!(outcome.prune_units, 3, "one prune unit per constraint target");
    }

    #[tokio::test]
    async fn resumed_pass_skips_optimizer_units_up_to_the_marker() {
        let (cas, hashes) = store_with_objects(6).await;
        let marker = hashes[2];
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let control = resumed_control(dir.path(), MaintenancePhase::Optimizer, Some(marker)).await;
        let outcome = cas.0.bg_engine().run_maintenance_pass(&control).await.unwrap();
        assert!(outcome.completed);
        assert_eq!(outcome.optimizer_units, hashes.iter().filter(|hash| **hash > marker).count());
        // The marker belongs to the optimizer phase only: later phases start
        // over and visit every target.
        assert_eq!(outcome.collapse_units, hashes.len());
    }

    #[tokio::test]
    async fn resumed_pass_skips_completed_phases_and_collapse_units() {
        let (cas, hashes) = store_with_objects(6).await;
        let marker = hashes[1];
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let control = resumed_control(dir.path(), MaintenancePhase::Collapse, Some(marker)).await;
        let outcome = cas.0.bg_engine().run_maintenance_pass(&control).await.unwrap();
        assert!(outcome.completed);
        assert_eq!(outcome.optimizer_units, 0, "a collapse cursor skips the optimizer");
        assert_eq!(outcome.collapse_units, hashes.iter().filter(|hash| **hash > marker).count());
    }

    #[tokio::test]
    async fn resumed_pass_skips_prune_units_up_to_the_marker() {
        let (cas, hashes) = store_with_objects(6).await;
        let mut targets = Vec::new();
        for hash in hashes.iter().take(4) {
            cas.set_constraint(*hash, [Hash::empty()].into()).await.unwrap();
            targets.push(*hash);
        }
        targets.sort_unstable();
        let marker = targets[1];
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let control = resumed_control(dir.path(), MaintenancePhase::Prune, Some(marker)).await;
        let outcome = cas.0.bg_engine().run_maintenance_pass(&control).await.unwrap();
        assert!(outcome.completed);
        assert_eq!(outcome.optimizer_units, 0, "a prune cursor skips the optimizer");
        assert_eq!(outcome.collapse_units, 0, "a prune cursor skips the collapse");
        assert_eq!(outcome.prune_units, targets.iter().filter(|hash| **hash > marker).count());
    }
}

//! Composed CAS store — the primary handle tying together WAL, read
//! view, Metadata, Blob, and background engine.

use async_trait::async_trait;
use bytes::Bytes;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use crate::api::{
    CasApi, CasConvergenceApi, CasDurability, CasMaintenanceApi, ConstraintApi, ConstraintPatch,
    ConvergenceReport, ConvergenceStatus, ObjectEncoding, ObjectMeta, OptimizeReport, PruneReport,
};
use crate::defaults::WAL_INLINE_LIMIT;
use crate::error::CasError;
use crate::hash::Hash;

use super::bg_engine::BackgroundEngine;
use super::blob_store::BlobStore;
use super::metadata_store::{MetadataEntry, MetadataStore};
use super::read_view::{ComposedReadView, ReadView};
use super::reconstructed_cache::{ReconstructedBytesCache, ReconstructedCacheStats};
use super::wal::{Wal, WalEntry, WalPosition};

/// Composed CAS store — primary handle for all CAS operations.
pub struct CasStore<J: Wal, M: MetadataStore, B: BlobStore> {
    wal: J,
    metadata: M,
    blob: B,
    read_view: Arc<dyn ReadView>,
    bg_engine: BackgroundEngine<J, M, B>,
}

impl<J: Wal + Clone, M: MetadataStore + Clone, B: BlobStore + Clone> Clone for CasStore<J, M, B> {
    fn clone(&self) -> Self {
        Self {
            wal: self.wal.clone(),
            metadata: self.metadata.clone(),
            blob: self.blob.clone(),
            read_view: self.read_view.clone(),
            bg_engine: self.bg_engine.clone(),
        }
    }
}

impl<J: Wal + Clone, M: MetadataStore + Clone, B: BlobStore + Clone> CasStore<J, M, B> {
    /// Create a new composed store. `start_pos` tells the background engine
    /// which WAL position to begin consuming from (e.g. the last checkpoint
    /// on restart). `cache_ttl` controls the reconstructed-bytes cache
    /// lifetime; boundary callers should pass [`crate::defaults::CACHE_TTL`]
    /// unless they need a custom value.
    ///
    /// The WAL consumer must **never** run synchronously during construction
    /// or open — that would block the caller on replaying potentially
    /// gigabytes of WAL, making the store unreadable until drained. Use a
    /// deferred background task or an explicit `flush()` by the caller.
    pub fn new(wal: J, metadata: M, blob: B, start_pos: WalPosition, cache_ttl: Duration) -> Self
    where
        J: 'static,
        M: 'static,
        B: 'static,
    {
        // Single store-wide reconstructed-bytes cache shared by the read
        // view and the background engine (spec: `src/mediapm-cas/AGENTS.md`
        // §5.6). `Duration::ZERO` disables caching entirely.
        let reconstructed_cache: Option<Arc<ReconstructedBytesCache>> =
            (cache_ttl > Duration::ZERO).then(|| Arc::new(ReconstructedBytesCache::new(cache_ttl)));
        let read_view: Arc<dyn ReadView> = Arc::new(ComposedReadView::new(
            metadata.clone(),
            wal.clone(),
            blob.clone(),
            reconstructed_cache.clone(),
        ));
        let bg_engine = BackgroundEngine::new(
            wal.clone(),
            metadata.clone(),
            blob.clone(),
            start_pos,
            read_view.clone(),
            reconstructed_cache,
        );
        Self { wal, metadata, blob, read_view, bg_engine }
    }

    /// Rebuild metadata from WAL (for recovery after restart).
    ///
    /// # Errors
    ///
    /// Delegates to the inner metadata store's [`rebuild_from_wal`](MetadataStore::rebuild_from_wal).
    pub async fn rebuild_index_from_wal(&self) -> Result<(), CasError> {
        self.metadata.rebuild_from_wal(&self.wal).await
    }

    /// Return a reference to the blob store.
    pub(crate) fn blob(&self) -> &B {
        &self.blob
    }

    /// Return a reference to the metadata store.
    pub(crate) fn metadata_store(&self) -> &M {
        &self.metadata
    }

    /// Return a reference to the background engine.
    pub fn bg_engine(&self) -> &BackgroundEngine<J, M, B> {
        &self.bg_engine
    }

    /// Materialize all committed WAL entries into blob + metadata.
    ///
    /// # Errors
    ///
    /// Delegates to the WAL consumer.
    pub async fn flush(&self) -> Result<u64, CasError> {
        self.bg_engine.run_wal_consumer().await
    }
}

#[async_trait]
impl<J: Wal, M: MetadataStore, B: BlobStore> CasApi for CasStore<J, M, B> {
    async fn put(&self, data: Bytes) -> Result<Hash, CasError> {
        let hash = Hash::from_content(&data);
        if data.len() as u64 > WAL_INLINE_LIMIT {
            // Large blob: write to blob store immediately, log PutLarge in WAL.
            self.blob.write(hash, ObjectEncoding::Full, data.clone()).await?;
            self.metadata
                .put(hash, MetadataEntry { len: data.len() as u64, encoding: ObjectEncoding::Full })
                .await?;
            self.wal.append(WalEntry::PutLarge { hash, content_len: data.len() as u64 }).await?;
        } else {
            // Small blob: WAL-only commitment, materialize lazily.
            self.wal.append(WalEntry::Put { hash, data: data.clone() }).await?;
            if B::SYNC_MATERIALIZE && M::SYNC_MATERIALIZE {
                self.blob.write(hash, ObjectEncoding::Full, data.clone()).await?;
                self.metadata
                    .put(
                        hash,
                        MetadataEntry { len: data.len() as u64, encoding: ObjectEncoding::Full },
                    )
                    .await?;
            }
        }
        self.bg_engine.mark_dirty(hash);
        // The ReadView L3 WAL fallback handles visibility for write-back
        // entries until the consumer materializes them.
        Ok(hash)
    }

    async fn get(&self, hash: Hash) -> Result<Bytes, CasError> {
        // Empty-content sentinel is always immediately available.
        if hash == Hash::empty() {
            return Ok(Bytes::new());
        }
        self.read_view.get(&hash).await
    }

    async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
        &self,
        hash: Hash,
        writer: W,
    ) -> Result<(), CasError> {
        if hash == Hash::empty() {
            return Ok(());
        }
        let mut writer = writer;
        self.read_view.get_to_writer(&hash, &mut writer).await
    }

    async fn put_stream<R: tokio::io::AsyncRead + Send + Unpin>(
        &self,
        mut reader: R,
    ) -> Result<Hash, CasError> {
        // Stream directly to blob store, computing hash incrementally.
        let (hash, content_len) = self.blob.write_stream(ObjectEncoding::Full, &mut reader).await?;
        self.metadata
            .put(hash, MetadataEntry { len: content_len, encoding: ObjectEncoding::Full })
            .await?;
        self.wal.append(WalEntry::PutLarge { hash, content_len }).await?;
        self.bg_engine.mark_dirty(hash);
        Ok(hash)
    }

    async fn stat(&self, hash: Hash) -> Result<ObjectMeta, CasError> {
        // Empty-content sentinel is always immediately available.
        if hash == Hash::empty() {
            return Ok(ObjectMeta { len: 0, encoding: ObjectEncoding::Full });
        }
        self.read_view.stat(&hash).await
    }

    async fn delete(&self, hash: Hash) -> Result<(), CasError> {
        // Empty-content sentinel is indelible.
        if hash == Hash::empty() {
            return Ok(());
        }
        // Invalidate any cached reconstruction synchronously — the cache
        // must never serve bytes for a deleted object.
        if let Some(cache) = self.bg_engine.reconstructed_cache() {
            cache.invalidate(&hash);
        }
        self.wal.append(WalEntry::Delete { hash }).await?;
        self.bg_engine.mark_dirty(hash);
        Ok(())
    }

    async fn flush(&self) -> Result<u64, CasError> {
        self.bg_engine.run_wal_consumer().await
    }
}

impl<J: Wal, M: MetadataStore, B: BlobStore> CasStore<J, M, B> {
    /// Statistics for the reconstructed-bytes cache, or `None` when the
    /// cache is disabled (zero TTL).
    pub fn reconstructed_cache_stats(&self) -> Option<ReconstructedCacheStats> {
        self.bg_engine.reconstructed_cache_stats()
    }

    /// TTL of the reconstructed-bytes cache, or `None` when the cache is
    /// disabled (zero TTL).
    pub fn reconstructed_cache_ttl(&self) -> Option<Duration> {
        self.bg_engine.reconstructed_cache_ttl()
    }

    /// Refuses a constraint whose target this store does not hold.
    ///
    /// A constraint says how to rebuild one object from other objects, so a
    /// target with no bytes is a fact with no subject: the prune drops it, and
    /// until the next pass runs a caller reads a recipe for bytes that are not
    /// there. A store that accepts the fact and then drops it has told the
    /// caller two different things, which is why the refusal happens where the
    /// fact is written.
    ///
    /// The question asked is the read path's own, so a target still pending in
    /// the write-back journal counts as held: `put` returns before the consumer
    /// materializes the metadata entry, and refusing that target would make the
    /// ordinary sequence of storing an object and then recording how it was
    /// encoded fail until a maintenance pass ran.
    ///
    /// # Errors
    ///
    /// [`CasError::InvalidArgument`] when the store answers that the target is
    /// not present, naming the hash and the rule. Any other read error is
    /// returned unchanged, because a store that could not answer has not said
    /// the target is absent.
    async fn ensure_constraint_target_is_held(&self, target: Hash) -> Result<(), CasError> {
        match self.stat(target).await {
            Ok(_) => Ok(()),
            Err(CasError::NotFound(_)) => Err(CasError::InvalidArgument(format!(
                "constraint target {} is not held by this store; store the object before recording a \
                 constraint",
                target.to_hex()
            ))),
            Err(other) => Err(other),
        }
    }

    /// Materialize a delta-encoded target as a full payload, then drop the
    /// delta payload.
    ///
    /// Returns whether anything changed. The write order is the one the
    /// optimizer uses: the full payload first, the entry second, the delta
    /// payload last, so a failure at any step leaves the object readable in at
    /// least one form. With `sync`, the new full payload is fsynced before the
    /// promotion returns, so a caller that asked for a durable full file gets
    /// one.
    async fn promote_to_full(&self, target: Hash, sync: bool) -> Result<bool, CasError> {
        // `stat` is the read path, so a target whose entry is still only in the
        // write-back journal is answered from the journal instead of looking
        // absent. A journaled target is always full, so it returns early below.
        let ObjectEncoding::Delta { base_hash } = self.stat(target).await?.encoding else {
            return Ok(false);
        };
        let Some(bytes) = self.read_view.try_read(&target).await? else {
            return Ok(false);
        };
        let len = bytes.len() as u64;
        if sync {
            self.blob.write_syncing(target, ObjectEncoding::Full, bytes).await?;
        } else {
            self.blob.write(target, ObjectEncoding::Full, bytes).await?;
        }
        self.metadata.put(target, MetadataEntry { len, encoding: ObjectEncoding::Full }).await?;
        self.blob.delete_encoding(target, ObjectEncoding::Delta { base_hash }).await?;
        Ok(true)
    }
}

#[async_trait]
impl<J: Wal, M: MetadataStore, B: BlobStore> ConstraintApi for CasStore<J, M, B> {
    async fn set_constraint_with(
        &self,
        target: Hash,
        bases: BTreeSet<Hash>,
        durability: CasDurability,
    ) -> Result<(), CasError> {
        // Sentinel always has empty constraints.
        if target == Hash::empty() {
            return Ok(());
        }
        // Validate: bases must be distinct and not include target.
        if bases.contains(&target) {
            return Err(CasError::InvalidArgument(
                "constraint target cannot be its own base".into(),
            ));
        }
        self.ensure_constraint_target_is_held(target).await?;

        // Write the constraint to WAL first (crash-safe commitment).
        self.wal.append(WalEntry::Constraint { target, bases: bases.clone() }).await?;
        self.bg_engine.mark_dirty(target);

        // Naming the empty object as a base is the only way to say "store this
        // full", and a guarantee that only holds at the next maintenance pass is
        // not one. The transition runs under the WAL consumer lock so a
        // concurrent maintenance pass cannot interleave a delta write with it.
        // The guarantee holds when the call returns; a crash between the journal
        // append and the promotion is converged by the next maintenance pass,
        // whose optimizer already answers a `Hash::empty()` base by
        // rematerializing the target to full. The constraint itself is still
        // recorded by the branch below and by the journal replay, so this writes
        // the object and nothing else.
        if bases.contains(&Hash::empty()) {
            let _consume = self.bg_engine.consume_lock().await;
            self.promote_to_full(target, durability.contains(CasDurability::STORE)).await?;
        }

        // Materialize Index immediately when SYNC_MATERIALIZE is true.
        // Otherwise, the WAL consumer (BackgroundEngine) will apply it. A
        // caller asking for metadata durability is asking for the index entry
        // now, not for the deferred path, so that case materializes and syncs
        // regardless of SYNC_MATERIALIZE. The syncing path installs the
        // snapshot once; a plain SYNC_MATERIALIZE store only needs the entry
        // materialized.
        if M::SYNC_MATERIALIZE || durability.contains(CasDurability::METADATA) {
            if durability.contains(CasDurability::METADATA) {
                self.metadata.set_constraint_syncing(target, bases).await?;
            } else {
                self.metadata.set_constraint(target, bases).await?;
            }
        }
        Ok(())
    }

    async fn get_constraint(&self, target: Hash) -> Result<BTreeSet<Hash>, CasError> {
        // Sentinel always has empty constraints.
        if target == Hash::empty() {
            return Ok(BTreeSet::new());
        }
        // Check the Index first (committed state).
        let result = self.metadata.get_constraint(&target).await?;
        if !result.is_empty() {
            return Ok(result);
        }
        // WAL fallback: check for a pending Constraint entry that hasn't
        // been consumed yet (write-back mode).
        match self.wal.check_pending_constraint(&target).await {
            Some(bases) => Ok(bases),
            None => Ok(result), // whatever the index returned (possibly empty)
        }
    }

    async fn patch_constraint(&self, target: Hash, patch: ConstraintPatch) -> Result<(), CasError> {
        // Sentinel always has empty constraints.
        if target == Hash::empty() {
            return Ok(());
        }
        // A patch records a constraint by another name, so it owes the same
        // refusal before it writes anything.
        self.ensure_constraint_target_is_held(target).await?;
        // Read current state (considers WAL fallback).
        let mut bases = self.get_constraint(target).await?;

        if patch.clear {
            bases.clear();
        }
        for add in &patch.add_bases {
            if *add == target {
                return Err(CasError::InvalidArgument(
                    "constraint target cannot be its own base".into(),
                ));
            }
            bases.insert(*add);
        }
        for remove in &patch.remove_bases {
            bases.remove(remove);
        }

        // Write the full updated constraint to WAL first.
        self.wal.append(WalEntry::Constraint { target, bases: bases.clone() }).await?;
        self.bg_engine.mark_dirty(target);

        // Materialize Index immediately when SYNC_MATERIALIZE is true.
        if M::SYNC_MATERIALIZE {
            self.metadata.set_constraint(target, bases).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl<J: Wal, M: MetadataStore, B: BlobStore> CasConvergenceApi for CasStore<J, M, B> {
    async fn convergence_status(&self) -> ConvergenceStatus {
        self.bg_engine.convergence_status().await
    }

    async fn drain_convergence(&self) -> Result<ConvergenceReport, CasError> {
        let mut report = ConvergenceReport::default();
        while !self.bg_engine.is_cancelled() && self.bg_engine.has_pending_work().await {
            let tick = self.bg_engine.converge_once().await?;
            report.wal_entries_consumed += tick.wal_entries;
            report.hashes_converged += tick.hashes;
            report.ticks += 1;
            report.maintenance_done |= tick.did_work;
            report.streamed_objects += tick.streamed_objects;
            report.corrupted_objects = tick.corrupted_objects;
        }
        report.converged_epoch = self.bg_engine.convergence_status().await.last_converged_epoch;
        Ok(report)
    }
}

#[async_trait]
impl<J: Wal, M: MetadataStore, B: BlobStore> CasMaintenanceApi for CasStore<J, M, B> {
    async fn run_maintenance_cycle(&self) -> Result<OptimizeReport, CasError> {
        // Serialize whole foreground passes with the background loop: both use
        // the same pass lock so they cannot overlap or duplicate a pass.
        // `run_wal_consumer()` still takes the WAL consume lock internally,
        // which is safe because the pass lock is held for the full call and the
        // consume lock is only ever taken inside it.
        let _pass_guard = self.bg_engine.maintenance_pass_lock().lock().await;
        // The old cycle is retained for callers that expect a full pass. The
        // convergence drain is the new unit of work; this wrapper keeps the
        // report shape and the full-pass semantics together.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "a drained-entry count is bounded by entries the log held, which cannot exceed \
                      the address space that holds them"
        )]
        let count = self.bg_engine.run_wal_consumer().await? as usize;
        let outcome = self.bg_engine.run_maintenance().await?;
        Ok(OptimizeReport {
            wal_entries_consumed: count,
            maintenance_done: outcome.did_work,
            streamed_objects: outcome.streamed_objects,
            corrupted_objects: outcome.corrupted_objects,
        })
    }

    async fn prune_constraints(&self) -> Result<PruneReport, CasError> {
        let all_hashes: HashSet<Hash> = self.metadata.list_hashes().await?.into_iter().collect();
        let pruned = self.metadata.prune_targets(&all_hashes).await?;
        Ok(PruneReport { targets_removed: pruned.targets, bases_removed: pruned.bases })
    }

    async fn list_hashes(&self) -> Result<Vec<Hash>, CasError> {
        self.metadata.list_hashes().await
    }

    async fn list_corrupted_objects(&self) -> Result<Vec<Hash>, CasError> {
        self.metadata.list_corrupted().await
    }
}

// InMemoryCas and FileSystemCas wrap CasStore<...> with Deref and
// automatically implement all CAS traits through these blanket impls.
#[async_trait]
impl<T, J: Wal, M: MetadataStore, B: BlobStore> CasApi for T
where
    T: Deref<Target = CasStore<J, M, B>> + Send + Sync,
{
    async fn put(&self, data: Bytes) -> Result<Hash, CasError> {
        self.deref().put(data).await
    }

    async fn get(&self, hash: Hash) -> Result<Bytes, CasError> {
        self.deref().get(hash).await
    }

    async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
        &self,
        hash: Hash,
        writer: W,
    ) -> Result<(), CasError> {
        self.deref().get_to_writer(hash, writer).await
    }

    async fn put_stream<R: tokio::io::AsyncRead + Send + Unpin>(
        &self,
        reader: R,
    ) -> Result<Hash, CasError> {
        self.deref().put_stream(reader).await
    }

    async fn stat(&self, hash: Hash) -> Result<ObjectMeta, CasError> {
        self.deref().stat(hash).await
    }

    async fn delete(&self, hash: Hash) -> Result<(), CasError> {
        self.deref().delete(hash).await
    }

    async fn flush(&self) -> Result<u64, CasError> {
        self.deref().flush().await
    }
}

#[async_trait]
impl<T, J: Wal, M: MetadataStore, B: BlobStore> ConstraintApi for T
where
    T: Deref<Target = CasStore<J, M, B>> + Send + Sync,
{
    async fn set_constraint_with(
        &self,
        target: Hash,
        bases: BTreeSet<Hash>,
        durability: CasDurability,
    ) -> Result<(), CasError> {
        self.deref().set_constraint_with(target, bases, durability).await
    }

    async fn get_constraint(&self, target: Hash) -> Result<BTreeSet<Hash>, CasError> {
        self.deref().get_constraint(target).await
    }

    async fn patch_constraint(&self, target: Hash, patch: ConstraintPatch) -> Result<(), CasError> {
        self.deref().patch_constraint(target, patch).await
    }
}

#[async_trait]
impl<T, J: Wal, M: MetadataStore, B: BlobStore> CasConvergenceApi for T
where
    T: Deref<Target = CasStore<J, M, B>> + Send + Sync,
{
    async fn convergence_status(&self) -> ConvergenceStatus {
        self.deref().convergence_status().await
    }

    async fn drain_convergence(&self) -> Result<ConvergenceReport, CasError> {
        self.deref().drain_convergence().await
    }
}

#[async_trait]
impl<T, J: Wal, M: MetadataStore, B: BlobStore> CasMaintenanceApi for T
where
    T: Deref<Target = CasStore<J, M, B>> + Send + Sync,
{
    async fn run_maintenance_cycle(&self) -> Result<OptimizeReport, CasError> {
        self.deref().run_maintenance_cycle().await
    }

    async fn prune_constraints(&self) -> Result<PruneReport, CasError> {
        self.deref().prune_constraints().await
    }

    async fn list_hashes(&self) -> Result<Vec<Hash>, CasError> {
        self.deref().list_hashes().await
    }

    async fn list_corrupted_objects(&self) -> Result<Vec<Hash>, CasError> {
        self.deref().list_corrupted_objects().await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;

    use crate::api::{CasApi, CasDurability, CasMaintenanceApi, ConstraintApi, ObjectEncoding};
    use crate::error::CasError;
    use crate::hash::Hash;
    use crate::storage::blob_store::{BlobStore, InMemoryBlobStore};
    use crate::storage::metadata_store::{
        InMemoryMetadataStore, MetadataEntry, MetadataStore, PrunedConstraints,
    };
    use crate::storage::wal::{InMemoryWal, Wal, WalPosition};

    use super::CasStore;

    /// A metadata store that counts syncing constraint installs and delegates
    /// everything else to an in-memory store. `SYNC_MATERIALIZE` is false so a
    /// durability flag, not the store default, decides whether metadata is
    /// installed immediately.
    #[derive(Clone)]
    struct CountingMetadataStore {
        inner: InMemoryMetadataStore,
        syncing_installs: Arc<AtomicUsize>,
    }

    impl CountingMetadataStore {
        fn new(syncing_installs: Arc<AtomicUsize>) -> Self {
            Self { inner: InMemoryMetadataStore::new(), syncing_installs }
        }
    }

    #[async_trait]
    impl MetadataStore for CountingMetadataStore {
        const SYNC_MATERIALIZE: bool = false;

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

        async fn mark_corrupted(&self, hash: Hash) -> Result<(), CasError> {
            self.inner.mark_corrupted(hash).await
        }

        async fn clear_corrupted(&self, hash: &Hash) -> Result<(), CasError> {
            self.inner.clear_corrupted(hash).await
        }

        async fn list_corrupted(&self) -> Result<Vec<Hash>, CasError> {
            self.inner.list_corrupted().await
        }

        async fn restore_corrupted(&self, hashes: BTreeSet<Hash>) -> Result<(), CasError> {
            self.inner.restore_corrupted(hashes).await
        }

        async fn sync_hash(&self, hash: &Hash) -> Result<(), CasError> {
            self.inner.sync_hash(hash).await
        }

        async fn set_constraint_syncing(
            &self,
            target: Hash,
            bases: BTreeSet<Hash>,
        ) -> Result<(), CasError> {
            self.syncing_installs.fetch_add(1, Ordering::SeqCst);
            self.inner.set_constraint_syncing(target, bases).await
        }

        async fn list_dependents(&self, hash: &Hash) -> Result<Vec<Hash>, CasError> {
            self.inner.list_dependents(hash).await
        }

        async fn rebuild_from_wal(&self, wal: &dyn Wal) -> Result<(), CasError> {
            self.inner.rebuild_from_wal(wal).await
        }
    }

    /// A blob store that counts payload writes and delegates to an in-memory
    /// store.
    #[derive(Clone)]
    struct CountingBlobStore {
        inner: InMemoryBlobStore,
        writes: Arc<AtomicUsize>,
    }

    impl CountingBlobStore {
        fn new(writes: Arc<AtomicUsize>) -> Self {
            Self { inner: InMemoryBlobStore::new(), writes }
        }
    }

    #[async_trait]
    impl BlobStore for CountingBlobStore {
        async fn write(
            &self,
            hash: Hash,
            encoding: ObjectEncoding,
            data: Bytes,
        ) -> Result<(), CasError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner.write(hash, encoding, data).await
        }

        async fn write_syncing(
            &self,
            hash: Hash,
            encoding: ObjectEncoding,
            data: Bytes,
        ) -> Result<(), CasError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner.write_syncing(hash, encoding, data).await
        }

        async fn read(&self, hash: &Hash) -> Result<Bytes, CasError> {
            self.inner.read(hash).await
        }

        async fn read_delta(&self, hash: &Hash) -> Result<Bytes, CasError> {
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

        async fn present_encodings(
            &self,
            hash: &Hash,
        ) -> Result<crate::storage::blob_store::PresentEncodings, CasError> {
            self.inner.present_encodings(hash).await
        }

        fn materialized_path(&self, hash: &Hash) -> Option<std::path::PathBuf> {
            self.inner.materialized_path(hash)
        }

        fn materialized_delta_path(&self, hash: &Hash) -> Option<std::path::PathBuf> {
            self.inner.materialized_delta_path(hash)
        }

        async fn materialized_mtime(
            &self,
            hash: &Hash,
            form: crate::storage::blob_store::BlobForm,
        ) -> Option<std::time::SystemTime> {
            self.inner.materialized_mtime(hash, form).await
        }

        fn should_verify_on_read(&self, hash: &Hash, mtime: Option<std::time::SystemTime>) -> bool {
            self.inner.should_verify_on_read(hash, mtime)
        }

        async fn read_to_writer(
            &self,
            hash: &Hash,
            writer: &mut (dyn tokio::io::AsyncWrite + Send + Unpin),
        ) -> Result<(), CasError> {
            self.inner.read_to_writer(hash, writer).await
        }

        async fn write_from_reader(
            &self,
            hash: Hash,
            encoding: ObjectEncoding,
            reader: &mut (dyn tokio::io::AsyncRead + Send + Unpin),
            content_len: u64,
        ) -> Result<(), CasError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner.write_from_reader(hash, encoding, reader, content_len).await
        }

        async fn write_stream(
            &self,
            encoding: ObjectEncoding,
            reader: &mut (dyn tokio::io::AsyncRead + Send + Unpin),
        ) -> Result<(Hash, u64), CasError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner.write_stream(encoding, reader).await
        }

        async fn write_aux(&self, hash: &Hash, name: &str, data: Bytes) -> Result<(), CasError> {
            self.inner.write_aux(hash, name, data).await
        }

        async fn read_aux(&self, hash: &Hash, name: &str) -> Result<Bytes, CasError> {
            self.inner.read_aux(hash, name).await
        }

        async fn delete_aux(&self, hash: &Hash, name: &str) -> Result<(), CasError> {
            self.inner.delete_aux(hash, name).await
        }

        async fn all_aux(&self, name: &str) -> Result<Vec<Bytes>, CasError> {
            self.inner.all_aux(name).await
        }
    }

    fn new_counting_store() -> (
        CasStore<InMemoryWal, CountingMetadataStore, CountingBlobStore>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
    ) {
        let syncing_installs = Arc::new(AtomicUsize::new(0));
        let writes = Arc::new(AtomicUsize::new(0));
        let store = CasStore::new(
            InMemoryWal::new(),
            CountingMetadataStore::new(syncing_installs.clone()),
            CountingBlobStore::new(writes.clone()),
            WalPosition::ZERO,
            Duration::from_secs(60),
        );
        (store, syncing_installs, writes)
    }

    #[tokio::test]
    async fn store_durability_does_not_install_metadata_syncing() {
        let (store, syncing_installs, _writes) = new_counting_store();

        let base = store.put(Bytes::from_static(b"base payload")).await.unwrap();
        let target = store.put(Bytes::from_static(b"target payload")).await.unwrap();
        store.run_maintenance_cycle().await.unwrap();
        syncing_installs.store(0, Ordering::SeqCst);

        store
            .set_constraint_with(target, BTreeSet::from([base]), CasDurability::STORE)
            .await
            .unwrap();

        assert_eq!(
            syncing_installs.load(Ordering::SeqCst),
            0,
            "STORE durability must not install a metadata snapshot synchronously"
        );
    }

    #[tokio::test]
    async fn metadata_durability_makes_the_constraint_readable_without_rewriting_bytes() {
        let (store, syncing_installs, writes) = new_counting_store();

        let base = store.put(Bytes::from_static(b"base payload")).await.unwrap();
        let target = store.put(Bytes::from_static(b"target payload")).await.unwrap();
        store.run_maintenance_cycle().await.unwrap();
        writes.store(0, Ordering::SeqCst);

        store
            .set_constraint_with(target, BTreeSet::from([base]), CasDurability::METADATA)
            .await
            .unwrap();

        let bases = store.get_constraint(target).await.unwrap();
        assert_eq!(bases, BTreeSet::from([base]), "the constraint must be readable immediately");
        assert_eq!(
            writes.load(Ordering::SeqCst),
            0,
            "METADATA durability must not rewrite the target's payload bytes"
        );
        assert_eq!(
            syncing_installs.load(Ordering::SeqCst),
            1,
            "METADATA durability must install the metadata snapshot once"
        );
    }
}

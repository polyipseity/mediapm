//! Read-through view — provides coherent reads over `MetadataStore` + `BlobStore` +
//! WAL fallback.
//!
//! The [`ComposedReadView`] implements a three-layer lookup used by
//! [`CasStore`](super::store::CasStore):
//!
//! 1. [`MetadataStore`] — metadata (encoding, size, bases).
//! 2. [`BlobStore`] — payload bytes (full or delta).
//! 3. WAL fallback — entries not yet materialized into BlobStore/MetadataStore.
//!
//! In-flight read dedup prevents redundant blob reads when multiple
//! concurrent `get()` calls miss Metadata simultaneously.

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::AsyncWriteExt;

use crate::api::ObjectEncoding;
use crate::delta::object::StoredObject;
use crate::error::CasError;
use crate::hash::Hash;

use super::blob_store::{BlobForm, BlobStore};
use super::metadata_store::{MetadataEntry, MetadataStore};
use super::pending_ops::PendingOps;
use super::reconstructed_cache::{
    ReconstructedBytesCache, budget_from_store_bytes, compute_store_bytes,
};
use super::wal::{PendingState, Wal};

/// Maximum number of delta chain hops before failing with
/// [`CasError::TooLarge`]. Prevents unbounded recursive resolution.
pub(crate) const MAX_DELTA_CHAIN_DEPTH: usize = 16;

/// Fast read path backed by materialized storage + mandatory WAL fallback.
#[async_trait]
pub(crate) trait ReadView: Send + Sync {
    /// Get bytes. Falls back to WAL if not materialized.
    /// Returns [`CasError::NotFound`] if the hash was never stored or was
    /// deleted.
    async fn get(&self, hash: &Hash) -> Result<Bytes, CasError>;

    /// Read bytes, answering `Ok(None)` when the object is absent.
    ///
    /// The distinction between absence and failure matters to callers that promote
    /// or repair: an absent object is nothing to do, a failed read is something to
    /// report.
    async fn try_read(&self, hash: &Hash) -> Result<Option<Bytes>, CasError>;

    /// Write object contents into `writer` directly (streaming).
    /// Returns [`CasError::NotFound`] if the object does not exist.
    async fn get_to_writer(
        &self,
        hash: &Hash,
        writer: &mut (dyn tokio::io::AsyncWrite + Send + Unpin),
    ) -> Result<(), CasError> {
        let data = self.get(hash).await?;
        writer.write_all(&data).await?;
        Ok(())
    }

    /// Get metadata without loading payload bytes.
    async fn stat(&self, hash: &Hash) -> Result<ObjectMeta, CasError>;
}

/// Metadata about a stored object, re-exported for convenience.
#[doc(inline)]
pub use crate::api::ObjectMeta;

/// A read-through view backed by Metadata + Blob + WAL fallback.
///
/// Implements a three-layer lookup (`MetadataStore` for metadata, `BlobStore` for
/// payload bytes, Wal for not-yet-materialized entries). In-flight reads are
/// deduplicated: concurrent `get` calls on the same hash share one lookup
/// (see [`PendingOps`]).
pub(crate) struct ComposedReadView<M: MetadataStore, J: Wal, B: BlobStore> {
    pending: PendingOps,
    metadata: M,
    wal: J,
    blob: B,
    /// Shared reconstructed-bytes cache for delta-chain resolutions; `None`
    /// when caching is disabled (zero TTL).
    reconstructed_cache: Option<Arc<ReconstructedBytesCache>>,
}

impl<M: MetadataStore, J: Wal, B: BlobStore> ComposedReadView<M, J, B> {
    /// Create a new view.
    pub fn new(
        metadata: M,
        wal: J,
        blob: B,
        reconstructed_cache: Option<Arc<ReconstructedBytesCache>>,
    ) -> Self {
        Self { pending: PendingOps::new(), metadata, wal, blob, reconstructed_cache }
    }

    /// Try to recover a blob whose metadata was lost but whose file still
    /// exists in the blob store.
    ///
    /// Returns `Ok(Some(data))` when a full blob is found and its metadata
    /// entry is inserted. Returns `Ok(None)` when a delta blob is found
    /// (metadata inserted, caller should retry resolution) or when no blob
    /// exists at all.
    async fn try_orphan_recovery(&self, hash: &Hash) -> Result<Option<Bytes>, CasError> {
        // Try full blob first (most common case).
        match self.blob.read(hash).await {
            Ok(data) => {
                self.metadata
                    .put(
                        *hash,
                        MetadataEntry { len: data.len() as u64, encoding: ObjectEncoding::Full },
                    )
                    .await?;
                return Ok(Some(data));
            }
            Err(CasError::NotFound(_)) => {} // fall through to delta
            Err(e) => return Err(e),
        }

        // Try delta blob.
        match self.blob.read_delta(hash).await {
            Ok(delta_bytes) => {
                let stored = StoredObject::decode_delta(&delta_bytes)?;
                self.metadata
                    .put(
                        *hash,
                        MetadataEntry {
                            len: stored.state().content_len,
                            encoding: ObjectEncoding::Delta { base_hash: stored.state().base_hash },
                        },
                    )
                    .await?;
                // Precover ancestor chain so resolve_delta_chain succeeds.
                self.precover_delta_chain(*hash, stored.state().base_hash).await?;
                Ok(None)
            }
            Err(CasError::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Walk the delta chain forward from `hash`→`base_hash`, recovering
    /// missing metadata for each ancestor. This ensures that
    /// `resolve_delta_chain` won't fail on missing base metadata during
    /// the subsequent call by the read path.
    async fn precover_delta_chain(&self, hash: Hash, mut base_hash: Hash) -> Result<(), CasError> {
        for _ in 0..MAX_DELTA_CHAIN_DEPTH {
            if self.metadata.get(&base_hash).await?.is_some() {
                return Ok(());
            }
            // Full blob?
            if let Ok(data) = self.blob.read(&base_hash).await {
                self.metadata
                    .put(
                        base_hash,
                        MetadataEntry { len: data.len() as u64, encoding: ObjectEncoding::Full },
                    )
                    .await?;
                return Ok(());
            }
            // Delta blob?
            if let Ok(delta_bytes) = self.blob.read_delta(&base_hash).await {
                let stored = StoredObject::decode_delta(&delta_bytes)?;
                self.metadata
                    .put(
                        base_hash,
                        MetadataEntry {
                            len: stored.state().content_len,
                            encoding: ObjectEncoding::Delta { base_hash: stored.state().base_hash },
                        },
                    )
                    .await?;
                base_hash = stored.state().base_hash;
                continue;
            }
            // Neither exists — resolution will produce its own error.
            return Ok(());
        }
        Err(CasError::TooLarge {
            hash,
            size: MAX_DELTA_CHAIN_DEPTH as u64,
            limit: MAX_DELTA_CHAIN_DEPTH as u64,
        })
    }

    /// The read the index already describes, with no fallback.
    async fn try_indexed(&self, hash: &Hash) -> Result<Option<Bytes>, CasError> {
        // Check Metadata for metadata.
        let Some(entry) = self.metadata.get(hash).await? else {
            // WAL fallback: data may only exist as pending Put.
            return match self.wal.check_pending(hash).await {
                PendingState::Present(data) => Ok(Some(data)),
                PendingState::PresentExternal { .. } => {
                    // Large object: immediately materialized to blob +
                    // metadata during put(), so this path shouldn't
                    // normally be hit. Fall through to blob read.
                    Ok(None)
                }
                PendingState::Tombstone => Ok(None),
                PendingState::NotPresent => {
                    // Orphan recovery before giving up.
                    if let Some(data) = self.try_orphan_recovery(hash).await? {
                        return Ok(Some(data));
                    }
                    // Possibly delta metadata was inserted — retry resolution.
                    if let Some(entry) = self.metadata.get(hash).await? {
                        return resolve_full_bytes(
                            hash,
                            &entry,
                            &self.metadata,
                            &self.blob,
                            self.reconstructed_cache.as_deref(),
                            "delta self-reference detected",
                            "delta chain: base",
                        )
                        .await
                        .map(Some);
                    }
                    Ok(None)
                }
            };
        };

        // Before reading payload, check the WAL for a pending entry.
        // A pending `Present` means the data was committed to the WAL but
        // hasn't been materialized into Blob+Metadata yet (small blob
        // WAL-only path). Return it directly to avoid a blob-store miss.
        // A pending `Tombstone` means the data was deleted.
        match self.wal.check_pending(hash).await {
            PendingState::Tombstone => return Ok(None),
            PendingState::Present(data) => return Ok(Some(data)),
            PendingState::PresentExternal { .. } | PendingState::NotPresent => {}
        }

        resolve_full_bytes(
            hash,
            &entry,
            &self.metadata,
            &self.blob,
            self.reconstructed_cache.as_deref(),
            "delta self-reference detected",
            "delta chain: base",
        )
        .await
        .map(Some)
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

    /// Read one object, falling back to the other physical form when the
    /// indexed form fails.
    ///
    /// Either form means the data exists, so a read that finds the indexed form
    /// unsound must serve the other rather than fail: that is what makes a
    /// half-finished promotion recoverable instead of fatal. Repair is the
    /// collapse pass's job (`BackgroundEngine::collapse_blob_forms`), so this
    /// path only falls back. Clearing the corruption record is best-effort on
    /// this path because the read already holds verified bytes; the collapse
    /// pass remains the authority that must not swallow a bookkeeping failure.
    ///
    /// A fallback is reported at `warn`, because it means the tree holds a form
    /// the index does not name and the next collapse pass has work to do.
    async fn read_with_fallback(&self, hash: &Hash) -> Result<Option<Bytes>, CasError> {
        let indexed = self.try_indexed(hash).await;
        match indexed {
            Ok(Some(bytes)) => Ok(Some(bytes)),
            Ok(None) | Err(CasError::NotFound(_)) => {
                let is_not_found = matches!(indexed, Err(CasError::NotFound(_)));
                if matches!(self.wal.check_pending(hash).await, PendingState::Tombstone) {
                    return Ok(None);
                }
                let recovered = self.try_other_form(hash).await?;
                if let Some(bytes) = recovered {
                    let other = self.current_encoding(hash).await;
                    tracing::warn!(
                        %hash,
                        ?other,
                        "missing indexed blob read fell back to the other physical form"
                    );
                    self.clear_corruption_record_best_effort(hash).await;
                    return Ok(Some(bytes));
                }
                if is_not_found { Err(CasError::NotFound(*hash)) } else { Ok(None) }
            }
            Err(CasError::CorruptObject { details, .. }) => {
                let recovered = self.try_other_form(hash).await?;
                if let Some(bytes) = recovered {
                    let other = self.current_encoding(hash).await;
                    tracing::warn!(
                        %hash,
                        ?other,
                        "corrupt blob read fell back to the other physical form"
                    );
                    self.clear_corruption_record_best_effort(hash).await;
                    return Ok(Some(bytes));
                }
                self.metadata.mark_corrupted(*hash).await?;
                Err(CasError::corrupt_object_with_hash(
                    *hash,
                    format!("neither physical form is readable for {hash} ({details})"),
                ))
            }
            Err(error) => Err(error),
        }
    }

    /// The encoding the metadata currently records for `hash`, if any.
    async fn current_encoding(&self, hash: &Hash) -> Option<ObjectEncoding> {
        self.metadata.get(hash).await.ok().flatten().map(|entry| entry.encoding)
    }

    /// Read whichever physical form the tree holds.
    ///
    /// The delta goes first because that is the form an interrupted promotion
    /// leaves newest, and a form that reads but cannot reconstruct `hash` is
    /// treated as absent: serving bytes for the wrong content address is worse
    /// than reporting the object missing. `blake3::hash` is the same check the
    /// store performs on a full payload read, reused here because the read view
    /// has no verify-on-read configuration of its own.
    async fn try_other_form(&self, hash: &Hash) -> Result<Option<Bytes>, CasError> {
        let present = self.blob.present_encodings(hash).await?;
        if present.delta
            && let Ok(envelope) = self.blob.read_delta(hash).await
            && let Ok(stored) = StoredObject::decode_delta(&envelope)
        {
            let entry = MetadataEntry {
                len: stored.state().content_len,
                encoding: ObjectEncoding::Delta { base_hash: stored.state().base_hash },
            };
            if let Ok(bytes) = resolve_full_bytes(
                hash,
                &entry,
                &self.metadata,
                &self.blob,
                self.reconstructed_cache.as_deref(),
                "delta self-reference detected",
                "delta chain: base",
            )
            .await
                && blake3::hash(&bytes).as_bytes() == hash.as_bytes()
            {
                return Ok(Some(bytes));
            }
        }
        if present.full
            && let Ok(bytes) = self.blob.read(hash).await
            && blake3::hash(&bytes).as_bytes() == hash.as_bytes()
        {
            return Ok(Some(bytes));
        }
        Ok(None)
    }
}

#[async_trait]
impl<M: MetadataStore + Send + Sync, J: Wal + Send + Sync, B: BlobStore + Send + Sync> ReadView
    for ComposedReadView<M, J, B>
{
    async fn get(&self, hash: &Hash) -> Result<Bytes, CasError> {
        self.pending
            .execute(*hash, || self.read_with_fallback(hash))
            .await?
            .ok_or(CasError::NotFound(*hash))
    }

    async fn try_read(&self, hash: &Hash) -> Result<Option<Bytes>, CasError> {
        self.read_with_fallback(hash).await
    }

    async fn get_to_writer(
        &self,
        hash: &Hash,
        writer: &mut (dyn tokio::io::AsyncWrite + Send + Unpin),
    ) -> Result<(), CasError> {
        // Streaming path: skip PendingOps dedup (only useful for small
        // objects). Stream directly from Blob when the object is a full
        // encoding; fall back to buffered resolution for deltas.
        let Some(entry) = self.metadata.get(hash).await? else {
            return match self.wal.check_pending(hash).await {
                PendingState::Present(data) => {
                    use tokio::io::AsyncWriteExt;
                    writer.write_all(&data).await?;
                    Ok(())
                }
                PendingState::PresentExternal { .. } => {
                    let mtime = self.blob.materialized_mtime(hash, BlobForm::Full).await;
                    if self.blob.should_verify_on_read(hash, mtime) {
                        use tokio::io::AsyncWriteExt;
                        let bytes = self
                            .read_with_fallback(hash)
                            .await?
                            .ok_or(CasError::NotFound(*hash))?;
                        writer.write_all(&bytes).await?;
                    } else {
                        self.blob.read_to_writer(hash, writer).await?;
                    }
                    Ok(())
                }
                PendingState::Tombstone => Err(CasError::NotFound(*hash)),
                PendingState::NotPresent => {
                    // Orphan recovery before giving up.
                    if let Some(data) = self.try_orphan_recovery(hash).await? {
                        writer.write_all(&data).await?;
                        return Ok(());
                    }
                    // Possibly delta metadata was inserted — retry resolution.
                    if let Some(entry) = self.metadata.get(hash).await? {
                        match entry.encoding {
                            ObjectEncoding::Full => {
                                let mtime =
                                    self.blob.materialized_mtime(hash, BlobForm::Full).await;
                                if self.blob.should_verify_on_read(hash, mtime) {
                                    use tokio::io::AsyncWriteExt;
                                    let bytes = self
                                        .read_with_fallback(hash)
                                        .await?
                                        .ok_or(CasError::NotFound(*hash))?;
                                    writer.write_all(&bytes).await?;
                                } else {
                                    self.blob.read_to_writer(hash, writer).await?;
                                }
                                return Ok(());
                            }
                            ObjectEncoding::Delta { .. } => {
                                let bytes = resolve_full_bytes(
                                    hash,
                                    &entry,
                                    &self.metadata,
                                    &self.blob,
                                    self.reconstructed_cache.as_deref(),
                                    "delta self-reference detected",
                                    "delta chain: base",
                                )
                                .await?;
                                writer.write_all(&bytes).await?;
                                return Ok(());
                            }
                        }
                    }
                    Err(CasError::NotFound(*hash))
                }
            };
        };

        // Before streaming, check WAL for a pending entry.
        // A pending `Present` means the data was committed to the WAL but
        // hasn't been materialized yet — write it directly to the stream.
        // A pending `Tombstone` means the data was deleted.
        match self.wal.check_pending(hash).await {
            PendingState::Tombstone => return Err(CasError::NotFound(*hash)),
            PendingState::Present(data) => {
                use tokio::io::AsyncWriteExt;
                writer.write_all(&data).await?;
                return Ok(());
            }
            PendingState::PresentExternal { .. } | PendingState::NotPresent => {}
        }

        // A verifying store would find a corrupt payload only after streaming
        // bad bytes into a writer that cannot rewind. Buffering through the
        // fallback is the only way to answer with the sound form, and it costs
        // one copy on the path that was already going to hash every byte.
        // The mtime must come from the physical form being read: a Modified
        // strategy compares it against the last verified mtime for this hash,
        // so a delta-only object or a tampered delta beside an unchanged full
        // file would be misclassified if we stat the wrong form.
        let mtime = self.blob.materialized_mtime(hash, BlobForm::from(entry.encoding)).await;
        if self.blob.should_verify_on_read(hash, mtime) {
            let bytes = self.read_with_fallback(hash).await?.ok_or(CasError::NotFound(*hash))?;
            writer.write_all(&bytes).await?;
            return Ok(());
        }

        match entry.encoding {
            ObjectEncoding::Full => self.blob.read_to_writer(hash, writer).await,
            ObjectEncoding::Delta { .. } => {
                // Delta resolution requires full bytes in memory; the
                // reconstructed-bytes cache serves repeated resolutions.
                let bytes = resolve_full_bytes(
                    hash,
                    &entry,
                    &self.metadata,
                    &self.blob,
                    self.reconstructed_cache.as_deref(),
                    "delta self-reference detected during get_to_writer",
                    "delta chain: base",
                )
                .await?;
                writer.write_all(&bytes).await?;
                Ok(())
            }
        }
    }

    async fn stat(&self, hash: &Hash) -> Result<ObjectMeta, CasError> {
        // Check Metadata first.
        if let Some(entry) = self.metadata.get(hash).await? {
            // Before returning metadata, check the WAL for a pending Delete
            // (tombstone) that hasn't been consumed yet.
            match self.wal.check_pending(hash).await {
                PendingState::Tombstone => {}
                _ => return Ok(entry.as_meta()),
            }
        }

        // WAL fallback: data may only exist as pending Put.
        match self.wal.check_pending(hash).await {
            PendingState::Present(data) => {
                return Ok(ObjectMeta { len: data.len() as u64, encoding: ObjectEncoding::Full });
            }
            PendingState::PresentExternal { content_len } => {
                return Ok(ObjectMeta { len: content_len, encoding: ObjectEncoding::Full });
            }
            PendingState::Tombstone => {}
            PendingState::NotPresent => {
                // Orphan recovery before giving up.
                if let Some(data) = self.try_orphan_recovery(hash).await? {
                    return Ok(ObjectMeta {
                        len: data.len() as u64,
                        encoding: ObjectEncoding::Full,
                    });
                }
                // Delta metadata may have been inserted.
                if let Some(entry) = self.metadata.get(hash).await? {
                    return Ok(entry.as_meta());
                }
            }
        }

        Err(CasError::NotFound(*hash))
    }
}

/// Given a metadata entry, read full bytes — either directly (Full) or by
/// resolving the delta chain (Delta).
///
/// Delta resolutions consult and populate the shared reconstructed-bytes
/// cache when one is provided, so repeated reads of the same hash skip the
/// chain walk (spec: `src/mediapm-cas/AGENTS.md` §5.6).
pub(super) async fn resolve_full_bytes<M: MetadataStore, B: BlobStore>(
    hash: &Hash,
    entry: &MetadataEntry,
    metadata: &M,
    blob: &B,
    reconstructed_cache: Option<&ReconstructedBytesCache>,
    self_ref_msg: &str,
    base_not_found_msg: &str,
) -> Result<Bytes, CasError> {
    match entry.encoding {
        ObjectEncoding::Full => blob.read(hash).await,
        ObjectEncoding::Delta { base_hash } => {
            if let Some(cache) = reconstructed_cache
                && let Some(cached) = cache.get(hash)
            {
                return Ok(cached);
            }
            let result = resolve_delta_chain(
                hash,
                base_hash,
                metadata,
                blob,
                self_ref_msg,
                base_not_found_msg,
            )
            .await;
            if let Some(cache) = reconstructed_cache
                && let Ok(bytes) = &result
            {
                ensure_cache_budget(cache, metadata).await;
                cache.insert(*hash, bytes.clone());
            }
            result
        }
    }
}

/// Establish the reconstructed-bytes cache budget from the metadata store
/// when it is not yet set. Best-effort: on metadata failure the budget is
/// left unset (the cache skips inserts) so the read itself still succeeds.
async fn ensure_cache_budget<M: MetadataStore>(cache: &ReconstructedBytesCache, metadata: &M) {
    if cache.max_bytes() != 0 {
        return;
    }
    if let Ok(total) = compute_store_bytes(metadata).await {
        cache.set_max_bytes(budget_from_store_bytes(total));
    }
}

/// Reconstruct full bytes for `hash` by walking its delta chain.
///
/// Callers provide the starting `base_hash` from the object's encoding and
/// context strings for error messages. Returns `Ok(full_bytes)` on success.
pub(super) async fn resolve_delta_chain<M: MetadataStore, B: BlobStore>(
    hash: &Hash,
    base_hash: Hash,
    metadata: &M,
    blob: &B,
    self_ref_msg: &str,
    base_not_found_msg: &str,
) -> Result<Bytes, CasError> {
    let mut chain: Vec<(Hash, Bytes)> = Vec::new();
    let mut current = *hash;
    let mut base = base_hash;
    let mut visited: HashSet<Hash> = HashSet::new();
    visited.insert(*hash);

    loop {
        if chain.len() >= MAX_DELTA_CHAIN_DEPTH {
            return Err(CasError::TooLarge {
                hash: *hash,
                size: chain.len() as u64,
                limit: MAX_DELTA_CHAIN_DEPTH as u64,
            });
        }
        if current == base {
            return Err(CasError::CorruptObject {
                hash: Some(current),
                details: self_ref_msg.into(),
            });
        }
        // Multi-step cycle detection: A → B → A
        if !visited.insert(base) {
            return Err(CasError::CorruptObject {
                hash: Some(current),
                details: format!("delta chain cycle detected: base {base} already visited"),
            });
        }
        let delta_data = blob.read_delta(&current).await?;
        chain.push((current, delta_data));
        current = base;

        match metadata.get(&current).await? {
            Some(base_entry) => match base_entry.encoding {
                ObjectEncoding::Full => {
                    let base_data = blob.read(&current).await?;
                    return crate::delta::patch::apply_delta_chain(base_data, &mut chain, current);
                }
                ObjectEncoding::Delta { base_hash: next_base } => {
                    base = next_base;
                }
            },
            None => {
                return Err(CasError::CorruptObject {
                    hash: Some(current),
                    details: format!("{base_not_found_msg}: base {current} not found"),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::ObjectEncoding,
        delta::codec::DeltaCodecId,
        delta::object::StoredObject,
        error::CasError,
        hash::Hash,
        storage::{
            blob_store::{BlobStore, InMemoryBlobStore},
            metadata_store::{InMemoryMetadataStore, MetadataEntry},
            wal::InMemoryWal,
        },
    };
    use bytes::Bytes;

    /// Blob store wrapper that separates full and delta blob paths into
    /// independent [`InMemoryBlobStore`]s, mimicking the filesystem layout
    /// where `<hash>` serves full reads and `<hash>.diff` serves delta reads.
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

    #[async_trait]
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

    type TestView = ComposedReadView<InMemoryMetadataStore, InMemoryWal, SplitBlobStore>;

    fn make_view() -> TestView {
        ComposedReadView::new(
            InMemoryMetadataStore::new(),
            InMemoryWal::new(),
            SplitBlobStore::new(),
            None,
        )
    }

    async fn put_full(view: &TestView, data: &[u8]) -> Hash {
        let hash = Hash::from_content(data);
        view.metadata
            .put(hash, MetadataEntry { len: data.len() as u64, encoding: ObjectEncoding::Full })
            .await
            .unwrap();
        view.blob.write(hash, ObjectEncoding::Full, Bytes::copy_from_slice(data)).await.unwrap();
        hash
    }

    async fn put_delta(view: &TestView, base_data: &[u8], delta_data: &[u8]) -> (Hash, Hash) {
        let base_hash = Hash::from_content(base_data);
        let data_hash = Hash::from_content(delta_data);

        // Insert base as full blob.
        view.metadata
            .put(
                base_hash,
                MetadataEntry { len: base_data.len() as u64, encoding: ObjectEncoding::Full },
            )
            .await
            .unwrap();
        view.blob
            .write(base_hash, ObjectEncoding::Full, Bytes::copy_from_slice(base_data))
            .await
            .unwrap();

        // Create a delta blob.
        let diff = crate::delta::patch::DeltaPatch::diff_with_codec(
            base_data,
            delta_data,
            DeltaCodecId::Vcdiff,
        )
        .unwrap();
        let stored = StoredObject::delta(
            base_hash,
            delta_data.len() as u64,
            diff.encode().to_vec(),
            DeltaCodecId::Vcdiff,
        );
        let encoded = stored.encode();
        view.blob
            .write(data_hash, ObjectEncoding::Delta { base_hash }, Bytes::from(encoded))
            .await
            .unwrap();

        (base_hash, data_hash)
    }

    /// Writes one delta edge from `base` content to `target` content, returning
    /// the target hash. Unlike [`put_delta`], the base keeps whatever encoding
    /// the caller gave it.
    async fn put_delta_edge(view: &TestView, base: &[u8], target: &[u8]) -> Hash {
        let base_hash = Hash::from_content(base);
        let target_hash = Hash::from_content(target);
        let diff =
            crate::delta::patch::DeltaPatch::diff_with_codec(base, target, DeltaCodecId::Vcdiff)
                .unwrap();
        let stored = StoredObject::delta(
            base_hash,
            target.len() as u64,
            diff.encode().to_vec(),
            DeltaCodecId::Vcdiff,
        );
        view.blob
            .write(target_hash, ObjectEncoding::Delta { base_hash }, Bytes::from(stored.encode()))
            .await
            .unwrap();
        view.metadata
            .put(
                target_hash,
                MetadataEntry {
                    len: target.len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash },
                },
            )
            .await
            .unwrap();
        target_hash
    }

    /// Seeds `steps` delta edges over a full root, returning the hash and
    /// logical content of every node from root to tip.
    async fn seed_delta_chain(
        view: &TestView,
        prefix: &str,
        steps: usize,
    ) -> (Vec<Hash>, Vec<Vec<u8>>) {
        let mut contents = vec![format!("{prefix}-root").into_bytes()];
        let mut hashes = vec![put_full(view, &contents[0]).await];
        for step in 0..steps {
            let next = format!("{prefix}-step-{step:02}").into_bytes();
            hashes.push(put_delta_edge(view, &contents[step], &next).await);
            contents.push(next);
        }
        (hashes, contents)
    }

    fn assert_corrupt_containing<T: std::fmt::Debug>(result: Result<T, CasError>, expected: &str) {
        match result {
            Err(CasError::CorruptObject { details, .. }) => {
                assert!(details.contains(expected), "expected '{expected}' in '{details}'");
            }
            other => panic!("expected CorruptObject containing '{expected}', got {other:?}"),
        }
    }

    fn assert_not_found<T: std::fmt::Debug>(result: Result<T, CasError>) {
        match result {
            Err(CasError::NotFound(_)) => {}
            other => panic!("expected NotFound, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn get_recovers_orphan_full_blob() {
        let view = make_view();
        let hash = put_full(&view, b"unit-orphan-full").await;
        view.metadata.delete(&hash).await.unwrap();

        let retrieved = view.get(&hash).await.unwrap();
        assert_eq!(&retrieved[..], b"unit-orphan-full");
    }

    #[tokio::test]
    async fn stat_recovers_orphan_full_blob() {
        let view = make_view();
        let hash = put_full(&view, b"unit-orphan-stat").await;
        view.metadata.delete(&hash).await.unwrap();

        let meta = view.stat(&hash).await.unwrap();
        assert_eq!(meta.len, 16);
    }

    #[tokio::test]
    async fn get_to_writer_recovers_orphan_full_blob() {
        let view = make_view();
        let hash = put_full(&view, b"unit-orphan-stream").await;
        view.metadata.delete(&hash).await.unwrap();

        let mut buf = Vec::new();
        view.get_to_writer(&hash, &mut buf).await.unwrap();
        assert_eq!(&Bytes::from(buf)[..], b"unit-orphan-stream");
    }

    #[tokio::test]
    async fn get_recovers_orphan_delta_blob() {
        let view = make_view();
        let (_base_hash, data_hash) = put_delta(&view, b"base-data", b"delta-data").await;

        // Remove metadata from both the delta and base so recovery kicks in.
        view.metadata.delete(&data_hash).await.unwrap();

        let retrieved = view.get(&data_hash).await.unwrap();
        assert_eq!(&retrieved[..], b"delta-data");
    }

    #[tokio::test]
    async fn stat_recovers_orphan_delta_blob() {
        let view = make_view();
        let (_base_hash, data_hash) = put_delta(&view, b"base-stat", b"delta-stat").await;

        view.metadata.delete(&data_hash).await.unwrap();

        let meta = view.stat(&data_hash).await.unwrap();
        assert_eq!(meta.len, 10); // "delta-stat".len()
    }

    #[tokio::test]
    async fn get_to_writer_recovers_orphan_delta_blob() {
        let view = make_view();
        let (_base_hash, data_hash) = put_delta(&view, b"base-stream", b"delta-stream").await;

        view.metadata.delete(&data_hash).await.unwrap();

        let mut buf = Vec::new();
        view.get_to_writer(&data_hash, &mut buf).await.unwrap();
        assert_eq!(&Bytes::from(buf)[..], b"delta-stream");
    }

    #[tokio::test]
    async fn missing_hash_not_recovered() {
        let view = make_view();
        let hash = Hash::from_content(b"never-put-unit");
        let result = view.get(&hash).await;
        assert_not_found(result);
    }

    #[tokio::test]
    async fn missing_stat_not_recovered() {
        let view = make_view();
        let hash = Hash::from_content(b"never-put-stat-unit");
        let result = view.stat(&hash).await;
        assert_not_found(result);
    }

    #[tokio::test]
    async fn missing_get_to_writer_not_recovered() {
        let view = make_view();
        let hash = Hash::from_content(b"never-put-stream-unit");
        let mut buf = Vec::new();
        let result = view.get_to_writer(&hash, &mut buf).await;
        assert_not_found(result);
    }

    #[tokio::test]
    async fn orphan_recovery_does_not_affect_normal_paths() {
        let view = make_view();
        let hash = put_full(&view, b"normal-unit-path").await;
        let retrieved = view.get(&hash).await.unwrap();
        assert_eq!(&retrieved[..], b"normal-unit-path");
    }

    #[tokio::test]
    async fn get_reconstructs_chain_of_sixteen_delta_edges() {
        let view = make_view();
        let (hashes, contents) = seed_delta_chain(&view, "depth16", 16).await;
        let tip = *hashes.last().expect("chain has a tip");
        let expected = contents.last().expect("chain has tip content");

        let reconstructed = view.get(&tip).await.expect("depth-16 chain should reconstruct");

        assert_eq!(&reconstructed[..], expected.as_slice());
    }

    #[tokio::test]
    async fn get_refuses_chain_of_seventeen_delta_edges() {
        let view = make_view();
        let (hashes, _) = seed_delta_chain(&view, "depth17", 17).await;
        let tip = *hashes.last().expect("chain has a tip");

        match view.get(&tip).await {
            Err(CasError::TooLarge { hash, size, limit }) => {
                assert_eq!(hash, tip);
                assert_eq!(size, 16);
                assert_eq!(limit, 16);
            }
            other => panic!("expected TooLarge with a 16-edge budget, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn get_rejects_six_node_delta_cycle() {
        let view = make_view();
        let (hashes, contents) = seed_delta_chain(&view, "cycle", 6).await;
        let tip = *hashes.last().expect("chain has a tip");
        view.metadata
            .put(
                hashes[1],
                MetadataEntry {
                    len: contents[1].len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash: tip },
                },
            )
            .await
            .unwrap();

        let result = view.get(&tip).await;

        assert_corrupt_containing(result, "delta chain cycle detected");
    }

    #[tokio::test]
    async fn get_rejects_self_reference_after_six_delta_edges() {
        let view = make_view();
        let (hashes, contents) = seed_delta_chain(&view, "selfref", 11).await;
        let tip = *hashes.last().expect("chain has a tip");
        let self_ref = hashes[5];
        view.metadata
            .put(
                self_ref,
                MetadataEntry {
                    len: contents[5].len() as u64,
                    encoding: ObjectEncoding::Delta { base_hash: self_ref },
                },
            )
            .await
            .unwrap();

        let result = view.get(&tip).await;

        assert_corrupt_containing(result, "delta self-reference detected");
    }
}

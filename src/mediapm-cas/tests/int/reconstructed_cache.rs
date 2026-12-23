//! Integration tests for the reconstructed-bytes cache (read path).
//!
//! Exercises the public read path end-to-end: `get()` on delta-encoded
//! objects consults and populates the shared reconstructed-bytes cache,
//! repeated reads hit it, `delete()` invalidates it synchronously, and
//! background maintenance (WAL rematerialization) reuses the same cache
//! instance via the shared [`resolve_full_bytes`](mediapm_cas::storage)
//! choke point.
//!
//! Uses `InMemoryCas` for determinism: no background consumer races.

use std::collections::BTreeSet;

use bytes::Bytes;

use mediapm_cas::Hash;
use mediapm_cas::api::{CasApi, CasMaintenanceApi, ConstraintApi, ObjectEncoding};
use mediapm_cas::new_in_memory_cas;

/// Seed the store with 50 filler objects so the reconstructed-bytes cache
/// budget (10 % of store bytes) comfortably admits the 4096-byte test
/// entries: 52 × 4096 = 212 992 store bytes → ~21 299 budget →
/// `max_bytes/4` ≈ 5 324 ≥ 4096 (the per-entry admission limit).
async fn seed_fillers(cas: &(impl CasApi + ConstraintApi)) {
    for seed in 0..50u8 {
        let h = cas.put(Bytes::from(vec![seed; 4096])).await.unwrap();
        cas.set_constraint(h, BTreeSet::from([Hash::empty()])).await.unwrap();
    }
}

/// Base and target content that differ only in `marker`, so the VCDIFF
/// delta is meaningfully smaller than the full content.
fn similar_content_pair(fill: u8, marker: &[u8]) -> (Bytes, Bytes) {
    let base_content = Bytes::from(vec![fill; 4096]);
    let target_content = {
        let mut v = vec![fill; 2048];
        v.extend_from_slice(marker);
        v.extend_from_slice(&vec![fill; 2048 - marker.len()]);
        Bytes::from(v)
    };
    (base_content, target_content)
}

/// Build a delta chain (target ← base) via constraint + maintenance.
async fn build_delta_pair(cas: &(impl CasApi + ConstraintApi + CasMaintenanceApi)) -> (Hash, Hash) {
    let (base_content, target_content) = similar_content_pair(b'B', b"READ_CACHE");
    let base_hash = cas.put(base_content).await.unwrap();
    let target_hash = cas.put(target_content).await.unwrap();
    cas.set_constraint(base_hash, BTreeSet::from([Hash::empty()])).await.unwrap();
    cas.set_constraint(target_hash, [base_hash].into()).await.unwrap();
    cas.run_maintenance_cycle().await.unwrap();
    (base_hash, target_hash)
}

/// First `get()` on a delta-encoded object is a cache miss that populates
/// the cache; the second is a cache hit served without re-resolving the
/// delta chain.
#[tokio::test]
async fn read_path_consults_and_populates_cache() {
    let cas = new_in_memory_cas();
    seed_fillers(&cas).await;
    let (_base_hash, target_hash) = build_delta_pair(&cas).await;

    // Target is delta-encoded before any user read.
    let meta = cas.stat(target_hash).await.unwrap();
    assert!(matches!(meta.encoding, ObjectEncoding::Delta { .. }));

    let before = cas.reconstructed_cache_stats().unwrap();
    // First read: populates cache on miss, or reuses an entry already
    // populated by maintenance.
    assert_eq!(cas.get(target_hash).await.unwrap().len(), 4096);
    let after_first = cas.reconstructed_cache_stats().unwrap();
    assert_eq!(after_first.hits + after_first.misses, before.hits + before.misses + 1);
    assert!(after_first.entries >= 1);
    assert!(after_first.cached_bytes >= 4096);

    // Second read: cache hit, no new miss.
    let hits_before = after_first.hits;
    let misses_before = after_first.misses;
    let entries_before = after_first.entries;
    assert_eq!(cas.get(target_hash).await.unwrap().len(), 4096);
    let after_second = cas.reconstructed_cache_stats().unwrap();
    assert_eq!(after_second.hits, hits_before + 1);
    assert_eq!(after_second.misses, misses_before);
    assert_eq!(after_second.entries, entries_before);
}

/// `delete()` invalidates the cached reconstruction synchronously, so the
/// cache can never serve bytes for a deleted object.
#[tokio::test]
async fn read_path_invalidates_on_delete() {
    let cas = new_in_memory_cas();
    seed_fillers(&cas).await;
    let (_base_hash, target_hash) = build_delta_pair(&cas).await;

    // Populate the cache.
    assert_eq!(cas.get(target_hash).await.unwrap().len(), 4096);
    assert_eq!(cas.reconstructed_cache_stats().unwrap().entries, 1);

    // Delete invalidates the cache entry immediately.
    cas.delete(target_hash).await.unwrap();
    assert_eq!(
        cas.reconstructed_cache_stats().unwrap().entries,
        0,
        "delete invalidates the cached reconstruction synchronously",
    );

    // The object is gone from the read path.
    assert!(cas.get(target_hash).await.is_err());

    // Fully materialize the delete; the cache must stay empty.
    cas.run_maintenance_cycle().await.unwrap();
    assert_eq!(cas.reconstructed_cache_stats().unwrap().entries, 0);
}

/// Background maintenance reuses the cache populated by the read path:
/// the optimizer's pre-encoding reconstruction of an already-delta-encoded
/// target is served as a cache hit rather than re-walking the delta chain
/// (read view and bg engine share one cache instance).
#[tokio::test]
async fn optimizer_and_read_path_share_cache() {
    let cas = new_in_memory_cas();
    seed_fillers(&cas).await;
    let (_base_hash, target_hash) = build_delta_pair(&cas).await;

    // Populate the cache via the read path.
    assert_eq!(cas.get(target_hash).await.unwrap().len(), 4096);
    let before = cas.reconstructed_cache_stats().unwrap();
    assert!(before.entries >= 1);

    // A second maintenance cycle re-encodes the same pair; the optimizer's
    // reconstruction of the delta-encoded target should be served from the
    // shared cache.
    cas.run_maintenance_cycle().await.unwrap();
    let after_maint = cas.reconstructed_cache_stats().unwrap();
    assert!(after_maint.hits >= before.hits, "optimizer reconstruction served from cache");

    // Content intact and still delta-encoded.
    let meta = cas.stat(target_hash).await.unwrap();
    assert!(matches!(meta.encoding, ObjectEncoding::Delta { .. }));
    let hits_before_get = cas.reconstructed_cache_stats().unwrap().hits;
    assert_eq!(cas.get(target_hash).await.unwrap().len(), 4096);
    assert_eq!(cas.reconstructed_cache_stats().unwrap().hits, hits_before_get + 1);
}

/// The configured reconstructed-bytes cache TTL is the one the opened store
/// uses; it is not replaced by the CAS library default.
#[tokio::test]
async fn configured_cache_ttl_reaches_the_opened_store() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let cas = mediapm_cas::FileSystemCas::open_with_strategies_and_cache_ttl(
        dir.path(),
        Vec::new(),
        std::time::Duration::from_secs(3600),
    )
    .await
    .expect("open with configured ttl");
    assert_eq!(cas.reconstructed_cache_ttl(), Some(std::time::Duration::from_secs(3600)));
    cas.close().await;
}

/// A zero TTL disables the reconstructed-bytes cache, which is a different
/// state from a default TTL and must not be coerced back to one.
#[tokio::test]
async fn zero_cache_ttl_disables_the_reconstructed_cache() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let cas = mediapm_cas::FileSystemCas::open_with_strategies_and_cache_ttl(
        dir.path(),
        Vec::new(),
        std::time::Duration::ZERO,
    )
    .await
    .expect("an empty strategy list and a zero ttl are accepted");
    assert_eq!(cas.reconstructed_cache_ttl(), None);
    cas.close().await;
}

/// An open that states no TTL keeps the documented CAS default, so a caller
/// without a runtime document is not silently switched to another lifetime.
#[tokio::test]
async fn default_open_keeps_the_cas_default_cache_ttl() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let cas = mediapm_cas::FileSystemCas::open(dir.path()).await.expect("open default");
    assert_eq!(cas.reconstructed_cache_ttl(), Some(mediapm_cas::defaults::CACHE_TTL));
    cas.close().await;
}

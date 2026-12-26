//! Regression: the tool-sync download cache opens without a background prune loop.

use super::*;

#[tokio::test]
async fn tool_sync_download_cache_opens_without_background_prune_guard() {
    let dir = mediapm_utils::temp::cache_dir().expect("temp cache dir");
    let cache_ttls = mediapm_conductor::cache_user_level::CacheTtls::default();
    let domains = [cache_ttls.content_domain(), cache_ttls.metadata_domain()];

    let cache = open_tool_sync_download_cache(
        dir.path(),
        &domains,
        mediapm_conductor::defaults::default_verify_strategies(),
        mediapm_cas::defaults::CACHE_TTL,
    )
    .await
    .expect("open tool-sync download cache");

    assert!(
        !cache.has_background_prune_guard(),
        "tool-sync download cache must not start a background prune loop"
    );

    cache.shutdown().await;
}

//! Stale metadata cache policy for the GitHub resolvers.
//!
//! A fresh entry is served without a request; a stale entry is never
//! preferred over the network; when every request attempt fails the stale
//! value is served and one warning names the tool, the staleness, and the
//! failure that made the network unusable. Stale bytes that no longer parse
//! are a miss, never garbage served.
//!
//! Every test here drives the real `Cache` (opened without the background
//! prune loop, so a zero TTL cannot race a prune pass) and a local `wiremock`
//! server through the `MEDIAPM_GITHUB_API_BASE` seam, so no test touches the
//! real network.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use mediapm_conductor::cache::{Cache, CacheDomainConfig, ENTRY_TTL_SECONDS};
use mediapm_conductor::tools::provider::VersionSpec;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use super::*;
use crate::example_isolation::lock_process_env;

/// Metadata domain name the sync uses in production.
const METADATA_DOMAIN: &str = "tool_metadata";
/// Payload domain name the fetch phase uses in production.
const PAYLOAD_DOMAIN: &str = "tools";

/// Opens a loop-free cache with the metadata TTL under test and a long-lived
/// payload domain.
async fn open_cache(root: &std::path::Path, metadata_ttl_seconds: u64) -> Cache {
    Cache::open_without_background(
        root,
        &[
            CacheDomainConfig {
                domain: METADATA_DOMAIN.to_string(),
                index_file_name: "tool_metadata.json".to_string(),
                entry_ttl_seconds: metadata_ttl_seconds,
                index_schema_ref: None,
            },
            CacheDomainConfig {
                domain: PAYLOAD_DOMAIN.to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            },
        ],
    )
    .await
    .expect("test cache opens")
}

/// Mounts one GET route answering `answer`, returning the request counter.
///
/// The counter proves whether the network was consulted at all, which a
/// response alone cannot: a fresh hit and a stale-then-failed request both end
/// with the cached tag.
async fn mount_counting_get(
    server: &MockServer,
    route: &str,
    answer: ResponseTemplate,
) -> Arc<AtomicU32> {
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);
    Mock::given(method("GET"))
        .and(path(route.to_string()))
        .respond_with(move |_request: &Request| {
            counter.fetch_add(1, Ordering::SeqCst);
            answer.clone()
        })
        .mount(server)
        .await;
    calls
}

/// The yt-dlp `releases/latest` API URL under the current seam.
fn yt_dlp_latest_url() -> String {
    format!("{}/repos/yt-dlp/yt-dlp/releases/latest", github_api_base())
}

/// A fresh entry is served with zero requests: the network counter stays at
/// zero even though the server would answer with a different tag.
#[tokio::test]
async fn fresh_metadata_entry_is_served_without_a_request() {
    let server = MockServer::start().await;
    let calls = mount_counting_get(
        &server,
        "/repos/yt-dlp/yt-dlp/releases/latest",
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "tag_name": "network-tag",
        })),
    )
    .await;

    let env_lock = lock_process_env();
    // SAFETY: the env lock the guard holds scopes this process-global seam
    // to this test, per the documented MEDIAPM_* mutation-scope rule.
    unsafe {
        std::env::set_var(GITHUB_API_BASE_ENV, server.uri());
    }

    let root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let cache = open_cache(root.path(), 3_600).await;
    cache.store_bytes(METADATA_DOMAIN, &yt_dlp_latest_url(), b"cached-tag\ncached-hash").await;
    let tracker = MetadataCacheTracker::new(&cache, METADATA_DOMAIN);

    let resolved = resolve_latest_github_tag("yt-dlp", "yt-dlp", Some(&tracker), None).await;

    unsafe {
        std::env::remove_var(GITHUB_API_BASE_ENV);
    }
    drop(env_lock);

    let (tag, hash, cached) = resolved.expect("a fresh entry resolves");
    assert_eq!((tag.as_str(), hash.as_str(), cached), ("cached-tag", "cached-hash", true));
    assert_eq!(calls.load(Ordering::SeqCst), 0, "a fresh entry must not reach the network");
    cache.shutdown().await;
}

/// A stale entry loses to a working network: the request runs and its tag is
/// what gets served, not the cached one.
#[tokio::test]
async fn stale_metadata_entry_loses_to_a_working_network() {
    let server = MockServer::start().await;
    mount_counting_get(
        &server,
        "/repos/yt-dlp/yt-dlp/releases/latest",
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "tag_name": "network-tag",
        })),
    )
    .await;
    mount_counting_get(
        &server,
        "/repos/yt-dlp/yt-dlp/git/refs/tags/network-tag",
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "object": { "type": "commit", "sha": "network-sha" },
        })),
    )
    .await;

    let env_lock = lock_process_env();
    // SAFETY: see `fresh_metadata_entry_is_served_without_a_request`.
    unsafe {
        std::env::set_var(GITHUB_API_BASE_ENV, server.uri());
    }

    let root = mediapm_utils::temp::cache_dir().expect("cache dir");
    // A zero TTL makes every entry stale as soon as it is written, and the
    // loop-free cache never prunes it away.
    let cache = open_cache(root.path(), 0).await;
    cache.store_bytes(METADATA_DOMAIN, &yt_dlp_latest_url(), b"cached-tag\ncached-hash").await;
    let tracker = MetadataCacheTracker::new(&cache, METADATA_DOMAIN);

    let resolved = resolve_latest_github_tag("yt-dlp", "yt-dlp", Some(&tracker), None).await;

    unsafe {
        std::env::remove_var(GITHUB_API_BASE_ENV);
    }
    drop(env_lock);

    let (tag, hash, cached) = resolved.expect("the working network resolves");
    assert_eq!(
        (tag.as_str(), hash.as_str(), cached),
        ("network-tag", "network-sha", false),
        "the network's answer must win over a stale entry"
    );
    assert!(
        tracker.warnings().is_empty(),
        "nothing stale was served, so nothing is warned: {:?}",
        tracker.warnings()
    );
    cache.shutdown().await;
}

/// When every attempt fails, the stale entry is served and exactly one
/// warning names the tool and the staleness.
#[tokio::test]
async fn failed_request_serves_the_stale_entry_with_one_warning() {
    let server = MockServer::start().await;
    // 404 is not retryable, so "every attempt failed" is reached at once.
    let calls = mount_counting_get(
        &server,
        "/repos/yt-dlp/yt-dlp/releases/latest",
        ResponseTemplate::new(404),
    )
    .await;

    let env_lock = lock_process_env();
    // SAFETY: see `fresh_metadata_entry_is_served_without_a_request`.
    unsafe {
        std::env::set_var(GITHUB_API_BASE_ENV, server.uri());
    }

    let root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let cache = open_cache(root.path(), 0).await;
    cache.store_bytes(METADATA_DOMAIN, &yt_dlp_latest_url(), b"cached-tag\ncached-hash").await;

    let resolved =
        resolve_tool_fetch("yt-dlp", &VersionSpec::Latest, Some((&cache, METADATA_DOMAIN)), None)
            .await;

    unsafe {
        std::env::remove_var(GITHUB_API_BASE_ENV);
    }
    drop(env_lock);

    let (_fetch, metadata) = resolved.expect("the stale entry covers the failed request");
    assert_eq!(
        (metadata.resolved_tag.as_deref(), metadata.resolved_vcs_hash.as_deref()),
        (Some("cached-tag"), Some("cached-hash")),
        "the served values are the stale entry's"
    );
    assert!(metadata.metadata_cached, "the stale entry was served from the metadata cache");
    assert_eq!(calls.load(Ordering::SeqCst), 1, "one failed attempt was made");
    assert_eq!(metadata.warnings.len(), 1, "exactly one warning: {:?}", metadata.warnings);
    let warning = &metadata.warnings[0];
    assert!(warning.contains("yt-dlp"), "the warning names the tool: {warning}");
    assert!(warning.contains("stale"), "the warning names the staleness: {warning}");
    assert!(
        warning.contains("HTTP 404"),
        "the warning names the cause, so a 401 reads differently from a 5xx: {warning}"
    );
    cache.shutdown().await;
}

/// Stale bytes that no longer parse are a miss: the failed request's error is
/// reported instead of serving garbage.
#[tokio::test]
async fn unparsable_stale_entry_is_a_miss() {
    let server = MockServer::start().await;
    mount_counting_get(&server, "/repos/yt-dlp/yt-dlp/releases/latest", ResponseTemplate::new(404))
        .await;

    let env_lock = lock_process_env();
    // SAFETY: see `fresh_metadata_entry_is_served_without_a_request`.
    unsafe {
        std::env::set_var(GITHUB_API_BASE_ENV, server.uri());
    }

    let root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let cache = open_cache(root.path(), 0).await;
    // No newline: the tag/hash payload the resolver stores cannot be read.
    cache.store_bytes(METADATA_DOMAIN, &yt_dlp_latest_url(), b"garbage").await;
    let tracker = MetadataCacheTracker::new(&cache, METADATA_DOMAIN);

    let resolved = resolve_latest_github_tag("yt-dlp", "yt-dlp", Some(&tracker), None).await;

    unsafe {
        std::env::remove_var(GITHUB_API_BASE_ENV);
    }
    drop(env_lock);

    let error = resolved.expect_err("a failed request with unparsable stale bytes must fail");
    assert!(error.to_string().contains("GitHub API request failed"), "{error}");
    assert!(tracker.warnings().is_empty(), "nothing was served, so nothing is warned");
    cache.shutdown().await;
}

/// The TTL boundary is `age >= ttl` stale. A zero TTL makes that boundary
/// exact with no sleep: a just-written entry has age `0 == ttl 0`, and the
/// tracker must call it `Stale`, the same comparison the prune uses.
#[tokio::test]
async fn metadata_entry_at_its_ttl_is_stale() {
    let root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let cache = open_cache(root.path(), 0).await;
    cache.store_bytes(METADATA_DOMAIN, "key", b"payload").await;
    let tracker = MetadataCacheTracker::new(&cache, METADATA_DOMAIN);

    assert_eq!(
        tracker.lookup_metadata("key").await,
        MetadataLookup::Stale { bytes: b"payload".to_vec(), age_seconds: 0 },
        "age 0 is not less than ttl 0, so the entry is stale at the boundary"
    );
    cache.shutdown().await;
}

/// One second of TTL is enough for a just-written entry: age `0 < 1` is fresh.
/// Read beside the zero-TTL case, this pins the boundary to `>=`, not `>`.
#[tokio::test]
async fn metadata_entry_below_its_ttl_is_fresh() {
    let root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let cache = open_cache(root.path(), 1).await;
    cache.store_bytes(METADATA_DOMAIN, "key", b"payload").await;
    let tracker = MetadataCacheTracker::new(&cache, METADATA_DOMAIN);

    assert_eq!(tracker.lookup_metadata("key").await, MetadataLookup::Fresh(b"payload".to_vec()));
    cache.shutdown().await;
}

//! MusicBrainz payload fetching and FFmetadata mapping helpers.
//!
//! Recording and release payloads are fetched over
//! `mediapm_conductor::http::client::shared_http_client()` (shared User-Agent,
//! timeout, and connect policy) by building ws/2 URLs with `url::Url` and
//! deserializing responses into `musicbrainz_rs` entity serde types. Each
//! entity fetch is paced (one request slot per paced attempt), retried by a
//! mediapm-owned policy (production: 6 attempts, 16s max delay, clamped
//! `Retry-After` seconds or exponential backoff `250ms * 2^(attempt-1)` capped
//! with up to 20% subtractive deterministic jitter), and bounded by a 30s
//! per-request timeout floor (`MEDIAPM_HTTP_TIMEOUT_SECONDS`) and a 90s outer
//! recording+release deadline. Retryable outcomes are 408/425/429/5xx and
//! transport errors; other 4xx, URI, and JSON parse failures fail fast. The
//! endpoint scheme is honored end to end while the payload cache key remains
//! host:port-based. Fresh cache hits short-circuit fetches; fetch failures are
//! not masked by stale cache rows.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use anyhow::Context;
use mediapm_conductor::http::client::{GatedResponse, send_gated, shared_http_client};
use musicbrainz_rs::entity::recording::Recording;
use musicbrainz_rs::entity::release::Release;
use parking_lot::Mutex;
use reqwest::Client;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use url::Url;

use super::cover_art::MediaTaggerNetworkCache;
use super::tags::{TagKey, WriteTags};
use super::util::{
    artist_credit_text, flatten_entity_json, join_unique, resolve_recording_medium_positions,
    resolve_track_position, sanitize_metadata_key, truncate_metadata_value, unique_values,
};

/// User-specific MusicBrainz data extracted from entity responses.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
#[expect(
    clippy::struct_field_names,
    reason = "user_ prefix distinguishes MusicBrainz user-data fields from generic payload fields"
)]
pub(super) struct MusicBrainzUserData {
    /// User-provided genres as `(name, count)` pairs.
    pub(super) user_genres: Vec<(String, u32)>,
    /// User-provided tags as `(name, count)` pairs.
    pub(super) user_tags: Vec<(String, u32)>,
    /// User rating value, when present.
    pub(super) user_rating: Option<u32>,
    /// User collection IDs the entity belongs to.
    pub(super) user_collections: Vec<String>,
}

/// Recording + optional release payload fetched from MusicBrainz.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct MusicBrainzPayload {
    /// Recording entity resolved from MusicBrainz API.
    pub(super) recording: Recording,
    /// Optional release entity resolved from MusicBrainz API.
    pub(super) release: Option<Release>,
    /// User-specific data extracted from the recording response.
    #[serde(default)]
    pub(super) recording_user_data: MusicBrainzUserData,
    /// User-specific data extracted from the release response.
    #[serde(default)]
    pub(super) release_user_data: MusicBrainzUserData,
}

/// Env var naming the per-request timeout in whole seconds, the same name
/// the conductor's shared HTTP client reads (see `src/mediapm-conductor/src/http/client.rs`).
const REQUEST_TIMEOUT_ENV: &str = "MEDIAPM_HTTP_TIMEOUT_SECONDS";

/// How many attempts one recording or release fetch makes before failing.
pub const MUSICBRAINZ_FETCH_ATTEMPTS: u32 = 6;

/// The minimum interval between two `MusicBrainz` requests.
///
/// The web service rate limits by interval rather than by burst, and its
/// limiter answers `503` when callers ignore that. The spacing is enforced on
/// this side because each paced slot corresponds to one API request issued by
/// this transport. Spacing requests is cheaper than retrying them.
const MUSICBRAINZ_MIN_REQUEST_INTERVAL: Duration = Duration::from_secs(1);

/// Base delay for exponential retry backoff when no server `Retry-After` is
/// provided.
const MUSICBRAINZ_RETRY_BASE_DELAY: Duration = Duration::from_millis(250);

/// The next free request slot and the wait until it.
///
/// Pure, so the spacing rule is testable without a clock: `last` is the slot
/// the previous request reserved, `now` the current instant, and the returned
/// instant is the slot this request takes. A caller that arrives after its slot
/// has already passed takes the current instant rather than a slot in the past,
/// which is what keeps the interval from compressing once a queue drains.
fn next_pacing_slot(
    last: Option<Instant>,
    now: Instant,
    interval: Duration,
) -> (Instant, Duration) {
    match last {
        Some(last) => {
            let slot = last + interval;
            (slot.max(now), slot.saturating_duration_since(now))
        }
        None => (now, Duration::ZERO),
    }
}

/// Waits until this process may send another `MusicBrainz` request.
///
/// Design invariant: this is a process-wide singleton. One shared slot
/// serializes all `MusicBrainz` requests in the process, matching the service's
/// one-request-per-second policy. It is not injected state because the limit is
/// a process-global service contract, not caller configuration. The slot is
/// reserved before the wait, so concurrent callers queue instead of racing. The
/// wait runs inside the fetch deadline.
async fn pace_musicbrainz_request() {
    static LAST_SLOT: OnceLock<Mutex<Option<Instant>>> = OnceLock::new();
    let wait = {
        let mut last = LAST_SLOT.get_or_init(|| Mutex::new(None)).lock();
        let (slot, wait) =
            next_pacing_slot(*last, Instant::now(), MUSICBRAINZ_MIN_REQUEST_INTERVAL);
        *last = Some(slot);
        wait
    };
    if !wait.is_zero() {
        tokio::time::sleep(wait).await;
    }
}

/// Parse the request timeout from the documented env var: whole seconds,
/// floored at the conductor client's documented 30-second floor, defaulting
/// to 30 rather than the conductor's 1800 — a tagging step that stalls on
/// MusicBrainz gives its budget back to the run instead of holding it.
fn parse_musicbrainz_timeout(raw: Option<&str>) -> Duration {
    let trimmed = raw.map(str::trim).filter(|value| !value.is_empty());
    match trimmed.map(str::parse::<u64>) {
        Some(Ok(seconds)) => Duration::from_secs(seconds.max(30)),
        Some(Err(_)) => {
            tracing::warn!(
                "{REQUEST_TIMEOUT_ENV} is not a whole number of seconds; using the 30s default"
            );
            Duration::from_secs(30)
        }
        None => Duration::from_secs(30),
    }
}

/// The env-derived per-request timeout for this path.
fn musicbrainz_timeout() -> Duration {
    parse_musicbrainz_timeout(std::env::var(REQUEST_TIMEOUT_ENV).ok().as_deref())
}

/// The outer wall-clock budget for one recording+release fetch pair.
///
/// The per-request timeout bounds a single HTTP call, but server-controlled
/// `Retry-After` waits and retry backoff can span multiple calls. Wrapping the
/// whole fetch in this deadline bounds pacing, per-entity retry/backoff
/// (including clamped `Retry-After`), and requests for the whole
/// recording+release pair.
pub(super) const MUSICBRAINZ_FETCH_DEADLINE: Duration = Duration::from_secs(90);

/// Retry policy for one MusicBrainz entity fetch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MusicBrainzRetryPolicy {
    /// Maximum number of attempts for one entity fetch.
    pub(super) attempts: u32,
    /// Upper bound for any retry delay, including a server `Retry-After`.
    pub(super) max_delay: Duration,
}

impl MusicBrainzRetryPolicy {
    /// Production policy: 6 attempts, 16s max delay.
    pub(super) fn production() -> Self {
        Self { attempts: MUSICBRAINZ_FETCH_ATTEMPTS, max_delay: Duration::from_secs(16) }
    }
}

/// Retry delay for one failed attempt (1-indexed attempt number that just failed).
///
/// `retry_after_secs` is the server's `Retry-After` value in whole seconds when
/// present and parseable. When `retry_after_secs` is `Some`, delay is
/// `min(retry_after, max_delay)`. Otherwise exponential backoff
/// `250ms * 2^(attempt-1)` capped at `max_delay`, with up to 20% subtracted as
/// jitter derived from `jitter_seed` (deterministic for a given seed).
pub(super) fn retry_delay(
    attempt: u32,
    policy: MusicBrainzRetryPolicy,
    retry_after_secs: Option<u64>,
    jitter_seed: u64,
) -> Duration {
    if let Some(secs) = retry_after_secs {
        return Duration::from_secs(secs).min(policy.max_delay);
    }
    let base =
        MUSICBRAINZ_RETRY_BASE_DELAY.saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)));
    let capped = base.min(policy.max_delay);
    let jitter_pct = (jitter_seed % 21) as u32;
    capped.saturating_sub(capped * jitter_pct / 100)
}

/// The host\[:port\] one configured endpoint URL resolves to.
///
/// The scheme is ignored by the cache-key builder, and both the URL builder and
/// the cache-key builder call this, so the row a fetch writes is the row the
/// next fetch with the same shape reads.
///
/// An endpoint that does not parse, or that names no host, fails here — a
/// tagging step pointed at a broken endpoint must surface that broken
/// configuration instead of quietly fetching from somewhere else.
fn musicbrainz_host_for_endpoint(endpoint: &str) -> anyhow::Result<String> {
    let url = Url::parse(endpoint)
        .with_context(|| format!("parsing MusicBrainz endpoint '{endpoint}'"))?;
    let host =
        url.host_str().with_context(|| format!("MusicBrainz endpoint '{endpoint}' has no host"))?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

/// Every input that changes what one MusicBrainz fetch asks for, bundled so
/// the fetch and its cache row cannot drift apart.
///
/// `include_extended_tags`, `release_ars`, and `track_ars` add annotation/relation
/// includes to the requests, and `endpoint` selects the server. The fetch and
/// the cache key are built from this one value, so adding a field forces the
/// construction site that fills the shape into view instead of leaving a
/// stale-cache hole.
#[derive(Debug, Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "fetch shape mirrors independent MusicBrainz request dimensions"
)]
pub(super) struct MusicBrainzFetchShape {
    /// Whether any selected extended tag requires annotation/extra fetch includes.
    pub(super) include_extended_tags: bool,
    /// Whether release-level relations were requested.
    pub(super) release_ars: bool,
    /// Whether track-level relations were requested.
    pub(super) track_ars: bool,
    /// MusicBrainz endpoint URL.
    pub(super) endpoint: String,
    /// Whether user-genre data should be requested.
    pub(super) include_user_genres: bool,
    /// Whether user-rating data should be requested.
    pub(super) include_user_ratings: bool,
    /// Whether user-collection data should be requested.
    pub(super) include_user_collections: bool,
    /// Whether user-tag data should be requested.
    pub(super) include_user_tags: bool,
    /// Whether genre tags are enabled.
    pub(super) use_genres: bool,
    /// Whether to only use the authenticated user's own genres/tags.
    pub(super) only_my_genres: bool,
    /// Whether cover art is selected for this fetch shape.
    ///
    /// Conditional on image writing being selected so the fetch/cache shape is
    /// not widened unconditionally. This is not a MusicBrainz release `inc=`
    /// token: MusicBrainz rejects `cover-art-archive` as a release inc parameter
    /// (400 Bad Request).
    pub(super) include_cover_art_archive: bool,
    /// Whether work-detail tags are selected (`work-rels`/work-level data).
    ///
    /// Conditional on work-related tag selection so work fetches are not widened
    /// unconditionally.
    pub(super) include_work_details: bool,
}

impl MusicBrainzFetchShape {
    /// The cache key for one recording/release pair under this fetch shape.
    ///
    /// The scheme is deliberately absent: `http://x` and `https://x`
    /// produce equivalent cached rows. The deadline and API credentials are
    /// absent too — one is latency policy, the other must never land in the
    /// on-disk index. User-data flags are included because they change the
    /// requested `inc` set and response shape.
    pub(super) fn cache_key(
        &self,
        recording_mbid: &str,
        release_mbid: Option<&str>,
    ) -> anyhow::Result<String> {
        let release_mbid =
            release_mbid.map(str::trim).filter(|value| !value.is_empty()).unwrap_or("");
        let domain = musicbrainz_host_for_endpoint(&self.endpoint)?;
        Ok(format!(
            "recording={recording_mbid}|release={release_mbid}|ext_tags={}|release_ars={}|track_ars={}|endpoint={domain}|user_genres={}|user_ratings={}|user_collections={}|user_tags={}|use_genres={}|only_my_genres={}|cover_art_archive={}|work_details={}",
            u8::from(self.include_extended_tags),
            u8::from(self.release_ars),
            u8::from(self.track_ars),
            u8::from(self.include_user_genres),
            u8::from(self.include_user_ratings),
            u8::from(self.include_user_collections),
            u8::from(self.include_user_tags),
            u8::from(self.use_genres),
            u8::from(self.only_my_genres),
            u8::from(self.include_cover_art_archive),
            u8::from(self.include_work_details),
        ))
    }
}

/// Returns the normalized base URL for one configured endpoint.
///
/// A trailing slash is ensured so joining `recording/{id}` or `release/{id}`
/// produces `{endpoint}/recording/{id}` regardless of whether the configured
/// endpoint ended with a slash.
fn normalized_endpoint_base(endpoint: &str) -> anyhow::Result<Url> {
    let mut base = Url::parse(endpoint)
        .with_context(|| format!("parsing MusicBrainz endpoint '{endpoint}'"))?;
    if base.host_str().is_none() {
        anyhow::bail!("MusicBrainz endpoint '{endpoint}' has no host");
    }
    if !base.path().ends_with('/') {
        base.path_segments_mut()
            .map_err(|()| {
                anyhow::anyhow!("MusicBrainz endpoint '{endpoint}' cannot be a base URL")
            })?
            .push("");
    }
    Ok(base)
}

/// Builds the entity fetch URL with `fmt=json` and the requested `inc` tokens.
fn entity_url(base: &Url, entity: &str, mbid: &str, includes: &[&str]) -> anyhow::Result<Url> {
    let mut url = base
        .join(&format!("{entity}/{mbid}"))
        .with_context(|| format!("building MusicBrainz {entity} URL for '{mbid}'"))?;
    {
        let mut pairs = url.query_pairs_mut();
        pairs.append_pair("fmt", "json");
        pairs.append_pair("inc", &includes.join(" "));
    }
    Ok(url)
}

/// Recording `inc` tokens for the requested fetch shape.
fn recording_includes(shape: &MusicBrainzFetchShape) -> Vec<&'static str> {
    let mut includes = vec!["artists", "releases", "isrcs"];
    if shape.use_genres && !shape.only_my_genres {
        includes.extend(["genres", "tags"]);
    }
    if shape.include_extended_tags {
        includes.extend(["annotation", "work-level-rels"]);
    }
    if shape.track_ars {
        includes.extend([
            "artist-rels",
            "recording-rels",
            "label-rels",
            "series-rels",
            "url-rels",
            "work-level-rels",
            "work-rels",
        ]);
    }
    // Work-detail tags (musicbrainz_workid/work/language/iswc/~workcomment) need
    // the recording->work relation and work object fields. Conditional on the
    // corresponding tag set being selected (do not widen unconditionally).
    if shape.include_work_details {
        includes.extend(["work-rels", "work-level-rels"]);
    }
    if shape.include_user_genres || (shape.use_genres && shape.only_my_genres) {
        includes.push("user-genres");
    }
    if shape.include_user_ratings {
        includes.push("user-ratings");
    }
    if shape.include_user_tags || (shape.use_genres && shape.only_my_genres) {
        includes.push("user-tags");
    }
    let mut seen = BTreeSet::new();
    includes.retain(|inc| seen.insert(*inc));
    includes
}

/// Release `inc` tokens for the requested fetch shape.
fn release_includes(shape: &MusicBrainzFetchShape) -> Vec<&'static str> {
    let mut includes = vec!["artists", "recordings", "release-groups", "media", "labels", "isrcs"];
    if shape.use_genres && !shape.only_my_genres {
        includes.extend(["genres", "tags"]);
    }
    if shape.include_extended_tags {
        includes.push("annotation");
    }
    if shape.include_extended_tags || shape.release_ars || shape.track_ars {
        includes.push("release-group-level-rels");
    }
    if shape.release_ars || shape.track_ars {
        includes.extend([
            "artist-rels",
            "recording-rels",
            "label-rels",
            "release-rels",
            "series-rels",
            "url-rels",
            "work-rels",
        ]);
    }
    if shape.track_ars {
        // Track relations are recording-level: Picard adds
        // `recording-level-rels` inside its `track_ars` block only
        // (scripts/picard-parity/vendor/picard/album.py:969-975).
        includes.extend(["recording-level-rels", "work-level-rels"]);
    }
    // `cover-art-archive` is intentionally not requested as a MusicBrainz release
    // inc: MusicBrainz ws/2 rejects it as an invalid inc parameter for the
    // release resource (400 Bad Request). Cover-art selection is tracked on
    // `MusicBrainzFetchShape` for cache-key shape only.
    // Work-detail tags need work relation data; conditional on selected tag set.
    // (work-rels, recording-level-rels, work-level-rels requested only when the
    // corresponding tag set is selected; do not widen unconditionally.)
    if shape.include_work_details {
        includes.extend(["work-rels", "recording-level-rels", "work-level-rels"]);
    }
    if shape.include_user_genres || (shape.use_genres && shape.only_my_genres) {
        includes.push("user-genres");
    }
    if shape.include_user_ratings {
        includes.push("user-ratings");
    }
    if shape.include_user_collections {
        includes.push("user-collections");
    }
    if shape.include_user_tags || (shape.use_genres && shape.only_my_genres) {
        includes.push("user-tags");
    }
    let mut seen = BTreeSet::new();
    includes.retain(|inc| seen.insert(*inc));
    includes
}

/// Returns `Some(seconds)` when the response carries a whole-second `Retry-After`.
fn retry_after_secs(response: &GatedResponse) -> Option<u64> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
}

/// Whether an HTTP status warrants a retry.
fn is_retryable_status(status: reqwest::StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 425 | 429) || status.is_server_error()
}

/// Fetches and deserializes one MusicBrainz entity with per-attempt pacing and
/// the configured retry policy.
async fn fetch_entity<T: DeserializeOwned>(
    client: &Client,
    url: &Url,
    entity_label: &str,
    policy: MusicBrainzRetryPolicy,
    request_timeout: Duration,
    bearer_token: Option<&str>,
) -> anyhow::Result<(T, serde_json::Value)> {
    let mut last_error: Option<anyhow::Error> = None;
    for attempt in 1..=policy.attempts {
        pace_musicbrainz_request().await;
        let mut request = client.get(url.clone()).timeout(request_timeout);
        if let Some(token) = bearer_token {
            request = request.bearer_auth(token);
        }
        let send_result = send_gated(client, request).await;
        match send_result {
            Ok(response) => {
                let status = response.status();
                if status.is_success() {
                    let bytes = response.bytes().await.with_context(|| {
                        format!("reading MusicBrainz {entity_label} response body from '{url}'")
                    })?;
                    let value: serde_json::Value =
                        serde_json::from_slice(&bytes).with_context(|| {
                            format!(
                                "deserializing MusicBrainz {entity_label} response from '{url}'"
                            )
                        })?;
                    let typed = serde_json::from_value::<T>(value.clone()).with_context(|| {
                        format!("deserializing MusicBrainz {entity_label} response from '{url}'")
                    })?;
                    return Ok((typed, value));
                }
                if is_retryable_status(status) {
                    let retry_after = retry_after_secs(&response);
                    let error = anyhow::anyhow!(
                        "MusicBrainz {entity_label} request to '{url}' returned retryable status {status}"
                    );
                    if attempt >= policy.attempts {
                        return Err(error);
                    }
                    last_error = Some(error);
                    let delay = retry_delay(attempt, policy, retry_after, u64::from(attempt));
                    // Release the host slot before waiting: the backoff can be
                    // seconds long, and holding the slot would starve every
                    // other request to this host.
                    drop(response);
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(anyhow::anyhow!(
                    "MusicBrainz {entity_label} request to '{url}' returned status {status}"
                ));
            }
            Err(error) => {
                let wrapped = anyhow::Error::new(error)
                    .context(format!("requesting MusicBrainz {entity_label} from '{url}'"));
                if attempt >= policy.attempts {
                    return Err(wrapped);
                }
                last_error = Some(wrapped);
                let delay = retry_delay(attempt, policy, None, u64::from(attempt));
                tokio::time::sleep(delay).await;
            }
        }
    }
    Err(last_error.unwrap_or_else(|| {
        anyhow::anyhow!("MusicBrainz {entity_label} request to '{url}' failed without attempts")
    }))
}

/// Extracts user-data fields from a raw MusicBrainz entity JSON value.
fn extract_user_data(value: &serde_json::Value) -> MusicBrainzUserData {
    let user_genres = value
        .get("user-genres")
        .and_then(serde_json::Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let name = item.get("name").and_then(serde_json::Value::as_str)?.to_owned();
                    let count = item
                        .get("count")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(1)
                        .try_into()
                        .unwrap_or(u32::MAX);
                    Some((name, count))
                })
                .collect()
        })
        .unwrap_or_default();
    let user_tags = value
        .get("user-tags")
        .and_then(serde_json::Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let name = item.get("name").and_then(serde_json::Value::as_str)?.to_owned();
                    let count = item
                        .get("count")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(1)
                        .try_into()
                        .unwrap_or(u32::MAX);
                    Some((name, count))
                })
                .collect()
        })
        .unwrap_or_default();
    let user_rating = value.get("user-rating").and_then(|v| {
        v.get("value")
            .and_then(serde_json::Value::as_f64)
            .and_then(|n| {
                let rounded = n.round();
                if rounded.is_finite() && (0.0..=f64::from(u32::MAX)).contains(&rounded) {
                    #[expect(
                        clippy::cast_possible_truncation,
                        clippy::cast_sign_loss,
                        reason = "rounded rating is finite and clamped to the u32 range"
                    )]
                    Some(rounded as u32)
                } else {
                    None
                }
            })
            .or_else(|| v.as_u64().and_then(|n| u32::try_from(n).ok()))
    });
    let user_collections = value
        .get("user-collections")
        .and_then(serde_json::Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    item.get("id").and_then(serde_json::Value::as_str).map(ToOwned::to_owned)
                })
                .collect()
        })
        .unwrap_or_default();
    MusicBrainzUserData { user_genres, user_tags, user_rating, user_collections }
}

/// Fetches one recording and, when resolvable, its release.
///
/// Each entity fetch is paced and retried independently according to `policy`.
async fn fetch_pair_with_policy(
    client: &Client,
    shape: &MusicBrainzFetchShape,
    recording_mbid: &str,
    release_mbid: Option<&str>,
    policy: MusicBrainzRetryPolicy,
    bearer_token: Option<&str>,
) -> anyhow::Result<MusicBrainzPayload> {
    let base = normalized_endpoint_base(&shape.endpoint)?;
    let request_timeout = musicbrainz_timeout();

    let recording_url = entity_url(&base, "recording", recording_mbid, &recording_includes(shape))?;
    let (recording, recording_value): (Recording, serde_json::Value) = fetch_entity(
        client,
        &recording_url,
        &format!("recording '{recording_mbid}'"),
        policy,
        request_timeout,
        bearer_token,
    )
    .await
    .with_context(|| format!("fetching MusicBrainz recording '{recording_mbid}'"))?;

    let explicit_release =
        release_mbid.map(str::trim).filter(|value| !value.is_empty()).map(ToOwned::to_owned);
    let release_id = explicit_release.or_else(|| {
        recording
            .releases
            .as_ref()
            .and_then(|releases| releases.first())
            .map(|release| release.id.clone())
    });

    let (release, release_value) = if let Some(release_id) = release_id {
        let release_url = entity_url(&base, "release", &release_id, &release_includes(shape))?;
        let (release, release_value): (Release, serde_json::Value) = fetch_entity(
            client,
            &release_url,
            &format!("release '{release_id}'"),
            policy,
            request_timeout,
            bearer_token,
        )
        .await
        .with_context(|| format!("fetching MusicBrainz release '{release_id}'"))?;
        (Some(release), Some(release_value))
    } else {
        (None, None)
    };

    Ok(MusicBrainzPayload {
        recording_user_data: extract_user_data(&recording_value),
        release_user_data: release_value.as_ref().map(extract_user_data).unwrap_or_default(),
        recording,
        release,
    })
}

/// Fetches a single MusicBrainz recording entity.
///
/// Used by the resolution ladder to hydrate recording identity with release
/// candidates for D12 selection.
pub(super) async fn fetch_recording_entity(
    shape: &MusicBrainzFetchShape,
    recording_mbid: &str,
    bearer_token: Option<&str>,
) -> anyhow::Result<Recording> {
    let client = shared_http_client()
        .map_err(|error| anyhow::anyhow!("{error}"))
        .context("acquiring shared HTTP client for MusicBrainz recording fetch")?;
    let base = normalized_endpoint_base(&shape.endpoint)?;
    let request_timeout = musicbrainz_timeout();
    let url = entity_url(&base, "recording", recording_mbid, &recording_includes(shape))?;
    let (recording, _): (Recording, serde_json::Value) = fetch_entity(
        client,
        &url,
        &format!("recording '{recording_mbid}'"),
        MusicBrainzRetryPolicy::production(),
        request_timeout,
        bearer_token,
    )
    .await?;
    Ok(recording)
}

/// Looks up a MusicBrainz discid and returns the releases it maps to.
///
/// The discid endpoint returns a `Discid` payload containing `releases`.
/// Each release is fetched as a full entity so downstream resolution can
/// inspect track counts and durations (D14).
pub(super) async fn lookup_discid_releases(
    shape: &MusicBrainzFetchShape,
    discid: &str,
    bearer_token: Option<&str>,
) -> anyhow::Result<Vec<Release>> {
    let client = shared_http_client()
        .map_err(|error| anyhow::anyhow!("{error}"))
        .context("acquiring shared HTTP client for MusicBrainz discid lookup")?;
    let base = normalized_endpoint_base(&shape.endpoint)?;
    let request_timeout = musicbrainz_timeout();

    #[expect(clippy::items_after_statements, reason = "local response DTO")]
    #[derive(Debug, Deserialize)]
    struct DiscidResponse {
        #[serde(default)]
        releases: Vec<ReleaseStub>,
    }
    #[derive(Debug, Deserialize)]
    struct ReleaseStub {
        id: String,
    }

    let url = entity_url(
        &base,
        "discid",
        discid,
        &["recordings", "release-groups", "media", "artists", "labels"],
    )?;
    let (payload, _): (DiscidResponse, serde_json::Value) = fetch_entity(
        client,
        &url,
        &format!("discid '{discid}'"),
        MusicBrainzRetryPolicy::production(),
        request_timeout,
        bearer_token,
    )
    .await
    .with_context(|| format!("looking up MusicBrainz discid '{discid}'"))?;

    let mut releases = Vec::with_capacity(payload.releases.len());
    for stub in payload.releases {
        let release = fetch_release_entity(shape, &stub.id, bearer_token)
            .await
            .with_context(|| format!("fetching release '{}' for discid '{discid}'", stub.id))?;
        releases.push(release);
    }
    Ok(releases)
}

/// Looks up recordings by ISRC.
///
/// Returns recordings as provided by the ISRC endpoint. Callers should treat
/// them as sparse and hydrate as needed (D12 release inference requires full
/// recordings).
pub(super) async fn lookup_isrc_recordings(
    shape: &MusicBrainzFetchShape,
    isrc: &str,
    bearer_token: Option<&str>,
) -> anyhow::Result<Vec<Recording>> {
    let client = shared_http_client()
        .map_err(|error| anyhow::anyhow!("{error}"))
        .context("acquiring shared HTTP client for MusicBrainz ISRC lookup")?;
    let base = normalized_endpoint_base(&shape.endpoint)?;
    let request_timeout = musicbrainz_timeout();

    #[expect(clippy::items_after_statements, reason = "local response DTO")]
    #[derive(Debug, Deserialize)]
    struct IsrcResponse {
        #[serde(default)]
        recordings: Vec<Recording>,
    }

    let url = entity_url(&base, "isrc", isrc, &["releases", "artists"])?;
    let (payload, _): (IsrcResponse, serde_json::Value) = fetch_entity(
        client,
        &url,
        &format!("isrc '{isrc}'"),
        MusicBrainzRetryPolicy::production(),
        request_timeout,
        bearer_token,
    )
    .await
    .with_context(|| format!("looking up MusicBrainz ISRC '{isrc}'"))?;
    Ok(payload.recordings)
}

/// Looks up recordings by ISWC.
///
/// The ISWC endpoint resolves to a work; we then browse recordings for that
/// work. Recordings are returned with releases included so D14 can prefer a
/// recording on the chosen release when one is known.
pub(super) async fn lookup_iswc_recordings(
    shape: &MusicBrainzFetchShape,
    iswc: &str,
    bearer_token: Option<&str>,
) -> anyhow::Result<Vec<Recording>> {
    let client = shared_http_client()
        .map_err(|error| anyhow::anyhow!("{error}"))
        .context("acquiring shared HTTP client for MusicBrainz ISWC lookup")?;
    let base = normalized_endpoint_base(&shape.endpoint)?;
    let request_timeout = musicbrainz_timeout();

    #[expect(clippy::items_after_statements, reason = "local response DTO")]
    #[derive(Debug, Deserialize)]
    struct IswcResponse {
        #[serde(rename = "work-id")]
        work_id: Option<String>,
        #[serde(default)]
        work: Option<WorkStub>,
    }
    #[derive(Debug, Deserialize)]
    struct WorkStub {
        id: String,
    }

    let url = entity_url(&base, "iswc", iswc, &[])?;
    let (payload, _): (IswcResponse, serde_json::Value) = fetch_entity(
        client,
        &url,
        &format!("iswc '{iswc}'"),
        MusicBrainzRetryPolicy::production(),
        request_timeout,
        bearer_token,
    )
    .await
    .with_context(|| format!("looking up MusicBrainz ISWC '{iswc}'"))?;

    let work_id = payload
        .work_id
        .or_else(|| payload.work.map(|w| w.id))
        .with_context(|| format!("ISWC '{iswc}' response did not include a work id"))?;

    browse_recordings_by_work(&base, client, &work_id, request_timeout, bearer_token)
        .await
        .with_context(|| format!("browsing recordings for work '{work_id}' (iswc '{iswc}')"))
}

async fn browse_recordings_by_work(
    base: &Url,
    client: &Client,
    work_id: &str,
    request_timeout: Duration,
    bearer_token: Option<&str>,
) -> anyhow::Result<Vec<Recording>> {
    #[derive(Debug, Deserialize)]
    struct BrowseResponse {
        #[serde(default)]
        recordings: Vec<Recording>,
        #[serde(rename = "recording-count")]
        recording_count: Option<u32>,
        #[serde(rename = "recording-offset")]
        recording_offset: Option<u32>,
    }

    const PAGE_LIMIT: u32 = 100;
    let mut all_recordings = Vec::new();
    let mut offset: u32 = 0;

    loop {
        let mut url =
            base.join("recording").context("building MusicBrainz recording browse URL")?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("work", work_id);
            pairs.append_pair("fmt", "json");
            pairs.append_pair("inc", "releases artist-credits isrcs");
            pairs.append_pair("limit", &PAGE_LIMIT.to_string());
            pairs.append_pair("offset", &offset.to_string());
        }

        let (payload, _): (BrowseResponse, serde_json::Value) = fetch_entity(
            client,
            &url,
            &format!("recordings for work '{work_id}' (offset {offset})"),
            MusicBrainzRetryPolicy::production(),
            request_timeout,
            bearer_token,
        )
        .await?;

        let fetched = u32::try_from(payload.recordings.len()).unwrap_or(u32::MAX);
        let page_offset = payload.recording_offset.unwrap_or(offset);
        all_recordings.extend(payload.recordings);

        if fetched == 0 {
            break;
        }

        let next_offset = page_offset.saturating_add(fetched);
        if let Some(total) = payload.recording_count {
            if next_offset >= total {
                break;
            }
        } else if fetched < PAGE_LIMIT {
            break;
        }

        // Guard against malformed responses that do not advance.
        if next_offset <= offset {
            break;
        }
        offset = next_offset;
    }

    Ok(all_recordings)
}

/// Fetches a single MusicBrainz release entity.
pub(super) async fn fetch_release_entity(
    shape: &MusicBrainzFetchShape,
    release_mbid: &str,
    bearer_token: Option<&str>,
) -> anyhow::Result<Release> {
    let client = shared_http_client()
        .map_err(|error| anyhow::anyhow!("{error}"))
        .context("acquiring shared HTTP client for MusicBrainz release fetch")?;
    let base = normalized_endpoint_base(&shape.endpoint)?;
    let request_timeout = musicbrainz_timeout();
    let url = entity_url(&base, "release", release_mbid, &release_includes(shape))?;
    let (release, _): (Release, serde_json::Value) = fetch_entity(
        client,
        &url,
        &format!("release '{release_mbid}'"),
        MusicBrainzRetryPolicy::production(),
        request_timeout,
        bearer_token,
    )
    .await?;
    Ok(release)
}

/// Fetches a single MusicBrainz release-group entity.
pub(super) async fn fetch_release_group_entity(
    shape: &MusicBrainzFetchShape,
    release_group_mbid: &str,
    bearer_token: Option<&str>,
) -> anyhow::Result<musicbrainz_rs::entity::release_group::ReleaseGroup> {
    let client = shared_http_client()
        .map_err(|error| anyhow::anyhow!("{error}"))
        .context("acquiring shared HTTP client for MusicBrainz release-group fetch")?;
    let base = normalized_endpoint_base(&shape.endpoint)?;
    let request_timeout = musicbrainz_timeout();
    let mut includes = vec!["artists", "releases"];
    if shape.use_genres && !shape.only_my_genres {
        includes.extend(["genres", "tags"]);
    }
    let url = entity_url(&base, "release-group", release_group_mbid, &includes)?;
    let (release_group, _): (
        musicbrainz_rs::entity::release_group::ReleaseGroup,
        serde_json::Value,
    ) = fetch_entity(
        client,
        &url,
        &format!("release-group '{release_group_mbid}'"),
        MusicBrainzRetryPolicy::production(),
        request_timeout,
        bearer_token,
    )
    .await?;
    Ok(release_group)
}

/// Fetches recording/release payloads through the shared HTTP client.
///
/// The whole recording+release fetch is bounded by `deadline`, which caps
/// pacing, per-entity retry/backoff (including clamped `Retry-After`), and
/// requests for the pair. A fetch failure propagates once the attempts are
/// spent: the caller decides what a failure means for the tagging step, and no
/// stale cache row is served in its place.
pub(super) async fn fetch_musicbrainz_payloads(
    shape: &MusicBrainzFetchShape,
    recording_mbid: &str,
    release_mbid: Option<&str>,
    deadline: Duration,
    cache: &MediaTaggerNetworkCache,
    bearer_token: Option<&str>,
) -> anyhow::Result<MusicBrainzPayload> {
    let client = shared_http_client()
        .map_err(|error| anyhow::anyhow!("{error}"))
        .context("acquiring shared HTTP client for MusicBrainz fetch")?;
    fetch_musicbrainz_payloads_on(
        client,
        shape,
        recording_mbid,
        release_mbid,
        deadline,
        cache,
        bearer_token,
    )
    .await
}

/// The fetch itself, against an explicit client and the production retry policy.
pub(super) async fn fetch_musicbrainz_payloads_on(
    client: &Client,
    shape: &MusicBrainzFetchShape,
    recording_mbid: &str,
    release_mbid: Option<&str>,
    deadline: Duration,
    cache: &MediaTaggerNetworkCache,
    bearer_token: Option<&str>,
) -> anyhow::Result<MusicBrainzPayload> {
    fetch_musicbrainz_payloads_on_with_policy(
        client,
        shape,
        recording_mbid,
        release_mbid,
        deadline,
        cache,
        MusicBrainzRetryPolicy::production(),
        bearer_token,
    )
    .await
}

/// The fetch itself, against an explicit client and retry policy.
///
/// Tests point it at a local server and a tiny policy without touching
/// production construction. The shape carries both the fetch inputs and the
/// cache key, so a payload is only ever read from or written to the row of the
/// exact shape that produced it.
#[expect(
    clippy::too_many_arguments,
    reason = "bearer token and retry policy are independent fetch dimensions; callers pass one request shape"
)]
pub(super) async fn fetch_musicbrainz_payloads_on_with_policy(
    client: &Client,
    shape: &MusicBrainzFetchShape,
    recording_mbid: &str,
    release_mbid: Option<&str>,
    deadline: Duration,
    cache: &MediaTaggerNetworkCache,
    policy: MusicBrainzRetryPolicy,
    bearer_token: Option<&str>,
) -> anyhow::Result<MusicBrainzPayload> {
    let cache_key = shape.cache_key(recording_mbid, release_mbid)?;
    let cache_user_data = bearer_token.is_some()
        || shape.include_user_genres
        || shape.include_user_ratings
        || shape.include_user_collections
        || shape.include_user_tags;
    if !cache_user_data {
        let cached_payload = cache.read_musicbrainz_payload(&cache_key).await;
        if let Some(cached) = cached_payload.as_ref()
            && cached.is_fresh
        {
            return Ok(cached.payload.clone());
        }
    }

    let fetched_payload = tokio::time::timeout(deadline, async {
        fetch_pair_with_policy(client, shape, recording_mbid, release_mbid, policy, bearer_token)
            .await
    })
    .await
    .with_context(|| {
        format!(
            "fetching MusicBrainz entities from '{}' for recording \
             '{recording_mbid}' within {deadline:?}",
            shape.endpoint
        )
    })??;

    if !cache_user_data {
        let _ = cache.write_musicbrainz_payload(&cache_key, &fetched_payload).await;
    }
    Ok(fetched_payload)
}

/// Genre processing configuration for [`build_ffmetadata_map`].
#[expect(clippy::struct_excessive_bools, reason = "genre toggles mirror Picard options")]
#[derive(Debug, Clone)]
pub(super) struct GenreConfig {
    /// Whether genre output is enabled.
    pub(super) use_genres: bool,
    /// Whether to only use the user's own genres/tags.
    pub(super) only_my_genres: bool,
    /// Maximum number of genres to emit.
    pub(super) max_genres: usize,
    /// Minimum genre usage percentage relative to the top genre.
    pub(super) min_genre_usage: u8,
    /// Newline-delimited genre filter patterns.
    pub(super) genres_filter: String,
    /// Separator for joining genres; empty means multi-value.
    pub(super) join_genres: String,
    /// Whether artist genres are used as fallback when track/album/release-group
    /// sources are empty (Picard `artists_genres`).
    pub(super) artists_genres: bool,
    /// Whether a recording with no release keeps the track-artist genre
    /// fallback. Picard has none (`track.py` guards the album branch with
    /// `elif self.album:`), so `false` matches Picard exactly; `true` stores
    /// more by keeping standalone-recording artist genres.
    pub(super) standalone_artist_genres: bool,
    /// Whether folksonomy tags are used as the merged genre source (Picard
    /// `folksonomy_tags`).
    pub(super) folksonomy_tags: bool,
}

/// Compiles newline-delimited `+include` / `-exclude` genre patterns.
///
/// Patterns are anchored, case-insensitive globs: every character except `*`
/// and `?` is escaped, so regex metacharacters in user configuration stay
/// literal.
fn parse_genre_filter(filter_text: &str) -> (Vec<regex::Regex>, Vec<regex::Regex>) {
    let mut include = Vec::new();
    let mut exclude = Vec::new();
    for line in filter_text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Some(prefix) = line.chars().next() else { continue };
        if prefix != '+' && prefix != '-' {
            continue;
        }
        let remain = line[prefix.len_utf8()..].trim();
        if remain.is_empty() {
            continue;
        }
        let mut pattern = String::from("^(?:");
        for character in remain.chars() {
            match character {
                '*' => pattern.push_str(".*"),
                '?' => pattern.push('.'),
                _ => pattern.push_str(&regex::escape(&character.to_string())),
            }
        }
        pattern.push_str(")$");
        let Ok(re) = regex::RegexBuilder::new(&pattern).case_insensitive(true).build() else {
            continue;
        };
        if prefix == '+' {
            include.push(re);
        } else {
            exclude.push(re);
        }
    }
    (include, exclude)
}

fn genre_name_matches(name: &str, include: &[regex::Regex], exclude: &[regex::Regex]) -> bool {
    if include.is_empty() && exclude.is_empty() {
        return true;
    }
    for re in include {
        if re.is_match(name) {
            return true;
        }
    }
    if !include.is_empty() {
        return false;
    }
    for re in exclude {
        if re.is_match(name) {
            return false;
        }
    }
    true
}

fn iswbound(c: char) -> bool {
    static WORD_BOUNDARY: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = WORD_BOUNDARY.get_or_init(|| {
        regex::Regex::new(r"[\p{Zs}\p{Sk}\p{P}]").expect("valid word-boundary regex")
    });
    let mut buf = [0_u8; 4];
    re.is_match(c.encode_utf8(&mut buf))
}

/// Picard-compatible genre title casing.
///
/// Capitalizes the first character of each word on Unicode word boundaries,
/// preserves inner capitalization, and treats apostrophes after letters as
/// non-boundaries.
fn titlecase_genre(name: &str) -> String {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return String::new();
    };
    let mut capitalized = String::with_capacity(name.len());
    for uc in first.to_uppercase() {
        capitalized.push(uc);
    }
    let mut capital = false;
    let mut prev: char = first;
    for t in chars {
        let current = t;
        if (t == '\u{2019}' || t == '\'') && prev.is_alphabetic() {
            capital = false;
        } else if iswbound(t) {
            capital = true;
        } else if capital && t.is_alphabetic() {
            capital = false;
            for uc in t.to_uppercase() {
                capitalized.push(uc);
            }
            prev = t;
            continue;
        } else {
            capital = false;
        }
        capitalized.push(current);
        prev = t;
    }
    capitalized
}

fn add_genre_count(counts: &mut BTreeMap<String, (String, u32)>, name: &str, count: u32) {
    let name = name.trim();
    if name.is_empty() || count == 0 {
        return;
    }
    let key = name.to_lowercase();
    let entry = counts.entry(key).or_insert_with(|| (name.to_string(), 0));
    entry.1 += count;
}

fn add_mb_genres(
    counts: &mut BTreeMap<String, (String, u32)>,
    genres: &[musicbrainz_rs::entity::genre::Genre],
) {
    for genre in genres {
        add_genre_count(counts, &genre.name, genre.count.unwrap_or(0));
    }
}

fn add_mb_tags(
    counts: &mut BTreeMap<String, (String, u32)>,
    tags: &[musicbrainz_rs::entity::tag::Tag],
) {
    for tag in tags {
        let count = u32::try_from(tag.count.unwrap_or(0)).unwrap_or(0);
        add_genre_count(counts, &tag.name, count);
    }
}

/// MusicBrainz "Various Artists" special artist.
/// Source: Picard `picard/const/__init__.py` defines
/// `VARIOUS_ARTISTS_ID = '89ad4ac3-39f7-470e-963a-56509c546377'`.
const VARIOUS_ARTISTS_ID: &str = "89ad4ac3-39f7-470e-963a-56509c546377";

fn release_artist_is_various_artists(
    artist_credit: Option<&[musicbrainz_rs::entity::artist_credit::ArtistCredit]>,
) -> bool {
    matches!(
        artist_credit,
        Some([credit]) if credit.artist.id == VARIOUS_ARTISTS_ID
    )
}

fn add_artist_credit_genres(
    counts: &mut BTreeMap<String, (String, u32)>,
    artist_credit: Option<&[musicbrainz_rs::entity::artist_credit::ArtistCredit]>,
    folksonomy: bool,
) {
    let Some(credits) = artist_credit else { return };
    for credit in credits {
        if folksonomy {
            if let Some(tags) = credit.artist.tags.as_ref() {
                add_mb_tags(counts, tags);
            }
        } else if let Some(genres) = credit.artist.genres.as_ref() {
            add_mb_genres(counts, genres);
        }
    }
}

/// Computes title-cased genre values for one payload.
///
/// A zero `max_genres` emits nothing, matching Picard's early return. Names are
/// folded to lowercase as they are counted, so `rock` and `Rock` share one
/// count and one limit slot.
#[expect(
    clippy::too_many_lines,
    reason = "genre merge pipeline is linear and easier to audit in one place"
)]
fn compute_genre_values(payload: &MusicBrainzPayload, genre_config: &GenreConfig) -> Vec<String> {
    if !genre_config.use_genres || genre_config.max_genres == 0 {
        return Vec::new();
    }
    let mut counts: BTreeMap<String, (String, u32)> = BTreeMap::new();

    if genre_config.only_my_genres {
        let use_folksonomy = genre_config.folksonomy_tags;
        if use_folksonomy {
            for (name, _count) in &payload.recording_user_data.user_tags {
                add_genre_count(&mut counts, name, 1);
            }
            for (name, _count) in &payload.release_user_data.user_tags {
                add_genre_count(&mut counts, name, 1);
            }
        } else {
            for (name, _count) in &payload.recording_user_data.user_genres {
                add_genre_count(&mut counts, name, 1);
            }
            for (name, _count) in &payload.release_user_data.user_genres {
                add_genre_count(&mut counts, name, 1);
            }
        }
    } else {
        let folksonomy = genre_config.folksonomy_tags;
        let add_entity_source =
            |counts: &mut BTreeMap<String, (String, u32)>,
             genres: Option<&Vec<musicbrainz_rs::entity::genre::Genre>>,
             tags: Option<&Vec<musicbrainz_rs::entity::tag::Tag>>| {
                if folksonomy {
                    if let Some(tags) = tags {
                        add_mb_tags(counts, tags);
                    }
                } else if let Some(genres) = genres {
                    add_mb_genres(counts, genres);
                }
            };

        add_entity_source(
            &mut counts,
            payload.recording.genres.as_ref(),
            payload.recording.tags.as_ref(),
        );
        if let Some(release) = payload.release.as_ref() {
            add_entity_source(&mut counts, release.genres.as_ref(), release.tags.as_ref());
            if let Some(release_group) = release.release_group.as_ref() {
                add_entity_source(
                    &mut counts,
                    release_group.genres.as_ref(),
                    release_group.tags.as_ref(),
                );
            }
        }

        // The fallback gate counts only entity sources, matching Picard
        // (`track.py` `_merge_folksonomy_tags` merges track/album/release-group
        // genres before testing emptiness). User genres merge afterwards and
        // must not suppress the fallback.
        let has_entity_source = !counts.is_empty();

        // User data maps to the corresponding source kind (Picard mbjson mapping).
        if folksonomy {
            for (name, _count) in &payload.recording_user_data.user_tags {
                add_genre_count(&mut counts, name, 1);
            }
            for (name, _count) in &payload.release_user_data.user_tags {
                add_genre_count(&mut counts, name, 1);
            }
        } else {
            for (name, _count) in &payload.recording_user_data.user_genres {
                add_genre_count(&mut counts, name, 1);
            }
            for (name, _count) in &payload.release_user_data.user_genres {
                add_genre_count(&mut counts, name, 1);
            }
        }

        if !has_entity_source && genre_config.artists_genres {
            // I22: Picard artist-genres fallback chain (track.py _merge_folksonomy_tags):
            // VA album artist -> track artists; non-VA album -> album artists.
            let release_artist_credit =
                payload.release.as_ref().and_then(|r| r.artist_credit.as_deref());
            if release_artist_is_various_artists(release_artist_credit) {
                add_artist_credit_genres(
                    &mut counts,
                    payload.recording.artist_credit.as_deref(),
                    folksonomy,
                );
            } else if let Some(release) = payload.release.as_ref() {
                add_artist_credit_genres(&mut counts, release.artist_credit.as_deref(), folksonomy);
            } else if genre_config.standalone_artist_genres {
                // Intentional divergence: Picard has no standalone fallback
                // (`elif self.album:`), while mediapm keeps the track-artist
                // genres for release-less recordings by default (store more).
                add_artist_credit_genres(
                    &mut counts,
                    payload.recording.artist_credit.as_deref(),
                    folksonomy,
                );
            }
        }
    }

    let (include, exclude) = parse_genre_filter(&genre_config.genres_filter);
    let mut filtered: Vec<(String, u32)> = Vec::new();
    for (name, count) in counts.values() {
        if genre_name_matches(name, &include, &exclude) {
            filtered.push((name.clone(), *count));
        }
    }
    if filtered.is_empty() {
        return Vec::new();
    }
    let top_count = filtered.iter().map(|(_, count)| *count).max().unwrap_or(0);
    if top_count == 0 {
        return Vec::new();
    }
    let mut by_threshold: Vec<(String, u32)> = filtered
        .into_iter()
        .filter(|(_, count)| {
            let percent =
                u32::try_from(u64::from(*count) * 100 / u64::from(top_count)).unwrap_or(u32::MAX);
            percent >= u32::from(genre_config.min_genre_usage)
        })
        .collect();
    by_threshold.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    by_threshold.truncate(genre_config.max_genres);
    let mut names: Vec<String> =
        by_threshold.into_iter().map(|(n, _)| titlecase_genre(&n)).collect();
    names.sort();
    names
}

/// Returns the combined length of all tracks on the medium containing `recording_mbid`, in milliseconds.
///
/// Returns `None` when the recording is not found on any medium or when any track
/// on that medium is missing a length. Track length comes from `track.length`
/// (milliseconds), the same field used by duration matching in
/// `resolve.rs` (`track.length` / `abs_diff(duration_ms)`). Picard 3.0.4
/// vendor mbjson.py sets per-track `m.length` / `~length` (mbjson.py:824,869)
/// and does not define a `combinedlength` key; the plan (R24/Task 12) names this
/// key `combinedlength`.
fn combined_medium_length_ms(release: &Release, recording_mbid: &str) -> Option<u32> {
    let medias = release.media.as_ref()?;
    for media in medias {
        let tracks = media.tracks.as_ref()?;
        let contains = tracks.iter().any(|track| {
            track.recording.as_ref().is_some_and(|recording| recording.id == recording_mbid)
        });
        if !contains {
            continue;
        }
        let mut total: u32 = 0;
        for track in tracks {
            total = total.checked_add(track.length?)?;
        }
        return Some(total);
    }
    None
}

/// Converts MusicBrainz payload into FFmetadata key/value map.
#[expect(
    clippy::too_many_lines,
    reason = "maps the full MusicBrainz payload into ffmetadata tags; user-data output is part of the same mapping"
)]
pub(super) fn build_ffmetadata_map(
    payload: &MusicBrainzPayload,
    write_tags: &WriteTags,
    enable_ratings: bool,
    genre_config: &GenreConfig,
) -> anyhow::Result<Vec<(String, String)>> {
    let mut tags = BTreeMap::new();

    insert_selected_tag(&mut tags, write_tags, TagKey::Title, payload.recording.title.clone());
    insert_selected_tag(
        &mut tags,
        write_tags,
        TagKey::MusicBrainzRecordingId,
        payload.recording.id.clone(),
    );

    if let Some(artist) = artist_credit_text(payload.recording.artist_credit.as_deref()) {
        insert_selected_tag(&mut tags, write_tags, TagKey::Artist, artist);
    }
    // Picard emits per-artist `artists` (multi-value) from the track artist credit
    // (scripts/picard-parity/vendor/picard/mbjson.py artist_credit_to_metadata:
    // m['artists'].append(artist['name'])).
    let artists_values: Vec<String> = payload
        .recording
        .artist_credit
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|credit| credit.name.trim().to_owned())
        .filter(|name| !name.is_empty())
        .collect();

    // Picard primary source for originaldate is release-group first-release-date
    // (scripts/picard-parity/vendor/picard/mbjson.py:983-984: originaldate =
    // ~releasegroup_firstreleasedate, originalyear = originaldate[:4]); recording
    // first-release-date is the factual fallback when no release-group date exists.
    let original_date_value = payload
        .release
        .as_ref()
        .and_then(|release| release.release_group.as_ref())
        .and_then(|release_group| release_group.first_release_date.as_ref())
        .or(payload.recording.first_release_date.as_ref())
        .map(|date| date.0.clone());
    if let Some(original_date) = original_date_value.as_ref() {
        insert_selected_tag(&mut tags, write_tags, TagKey::OriginalDate, original_date.clone());
        let original_year: String = original_date.chars().take(4).collect();
        if original_year.len() == 4 && original_year.chars().all(|c| c.is_ascii_digit()) {
            insert_selected_tag(&mut tags, write_tags, TagKey::OriginalYear, original_year);
        }
    }

    // MusicBrainz models ISRCs as a per-recording list (`Recording.isrcs: Option<Vec<String>>`,
    // musicbrainz_rs 0.13.0). A recording can carry more than one ISRC, so emit each as its own
    // `isrc` value instead of joining them into one string.
    let isrc_values = payload
        .recording
        .isrcs
        .as_ref()
        .map(|isrcs| unique_values(isrcs.iter().map(String::as_str)))
        .unwrap_or_default();

    if let Some(release) = payload.release.as_ref() {
        insert_selected_tag(&mut tags, write_tags, TagKey::Album, release.title.clone());
        insert_selected_tag(&mut tags, write_tags, TagKey::MusicBrainzAlbumId, release.id.clone());

        if let Some(date) = release.date.as_ref() {
            insert_selected_tag(&mut tags, write_tags, TagKey::Date, date.0.clone());
        }
        if let Some(barcode) = release.barcode.as_ref()
            && !barcode.trim().is_empty()
        {
            insert_selected_tag(&mut tags, write_tags, TagKey::Barcode, barcode.clone());
        }
        if let Some(country) = release.country.as_ref()
            && !country.trim().is_empty()
        {
            insert_selected_tag(&mut tags, write_tags, TagKey::ReleaseCountry, country.clone());
        }
        // Picard: release status -> releasestatus (mbjson.py release_to_metadata).
        if let Some(status) = release.status.as_ref()
            && let Ok(serde_json::Value::String(status_name)) = serde_json::to_value(status)
        {
            let status_name = status_name.trim().to_owned();
            if !status_name.is_empty() {
                insert_selected_tag(&mut tags, write_tags, TagKey::ReleaseStatus, status_name);
            }
        }
        // Picard: release disambiguation -> ~releasecomment (mbjson.py _RELEASE_TO_METADATA).
        let release_comment = release.disambiguation.as_deref().unwrap_or("").trim();
        if !release_comment.is_empty() {
            insert_selected_tag(
                &mut tags,
                write_tags,
                TagKey::ReleaseComment,
                release_comment.to_owned(),
            );
        }
        // Picard: text-representation language/script (mbjson.py release_to_metadata).
        if let Some(text_repr) = release.text_representation.as_ref() {
            if let Some(language) = text_repr.language.as_ref()
                && let Ok(serde_json::Value::String(language)) = serde_json::to_value(language)
            {
                let language = language.trim();
                if !language.is_empty() {
                    insert_selected_tag(
                        &mut tags,
                        write_tags,
                        TagKey::ReleaseLanguage,
                        language.to_owned(),
                    );
                }
            }
            if let Some(script) = text_repr.script.as_ref()
                && let Ok(serde_json::Value::String(script)) = serde_json::to_value(script)
            {
                let script = script.trim();
                if !script.is_empty() {
                    insert_selected_tag(&mut tags, write_tags, TagKey::Script, script.to_owned());
                }
            }
        }
        if let Some(label_info) = release.label_info.as_ref() {
            let labels = label_info
                .iter()
                .filter_map(|info| info.label.as_ref().map(|label| label.name.as_str()))
                .collect::<Vec<_>>();
            if !labels.is_empty() {
                insert_selected_tag(&mut tags, write_tags, TagKey::Label, join_unique(labels));
            }

            let catalog_numbers = label_info
                .iter()
                .filter_map(|info| info.catalog_number.as_deref())
                .collect::<Vec<_>>();
            if !catalog_numbers.is_empty() {
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::CatalogNumber,
                    join_unique(catalog_numbers),
                );
            }
        }

        if let Some(release_group) = release.release_group.as_ref() {
            insert_selected_tag(
                &mut tags,
                write_tags,
                TagKey::MusicBrainzReleaseGroupId,
                release_group.id.clone(),
            );
            insert_selected_tag(
                &mut tags,
                write_tags,
                TagKey::ReleaseGroup,
                release_group.title.clone(),
            );
            // Picard: release-group disambiguation -> ~releasegroupcomment
            // (mbjson.py _RELEASE_GROUP_TO_METADATA).
            let release_group_comment = release_group.disambiguation.trim();
            if !release_group_comment.is_empty() {
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::ReleaseGroupComment,
                    release_group_comment.to_owned(),
                );
            }
            // Picard: primary-type/secondary-types -> releasetype
            // (mbjson.py release_group_to_metadata: primary + secondary; 976/985/990).
            let primary_type = release_group.primary_type.as_ref().and_then(|value| {
                serde_json::to_value(value)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .filter(|s| !s.trim().is_empty())
            });
            let secondary_types: Vec<String> = release_group
                .secondary_types
                .iter()
                .filter_map(|value| {
                    serde_json::to_value(value).ok().and_then(|v| v.as_str().map(str::to_owned))
                })
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect();
            if let Some(primary) = primary_type.as_ref() {
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::PrimaryReleaseType,
                    primary.clone(),
                );
            }
            if !secondary_types.is_empty() {
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::SecondaryReleaseType,
                    secondary_types.join("; "),
                );
            }
            let mut release_type_values: Vec<String> = Vec::new();
            if let Some(primary) = primary_type {
                release_type_values.push(primary);
            }
            release_type_values.extend(secondary_types);
            if !release_type_values.is_empty() {
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::ReleaseType,
                    release_type_values.join("; "),
                );
            }
        }

        if let Some(release_artist) = artist_credit_text(release.artist_credit.as_deref()) {
            insert_selected_tag(&mut tags, write_tags, TagKey::AlbumArtist, release_artist);
        }

        if let Some(track_info) = resolve_track_position(&payload.recording.id, release) {
            insert_selected_tag(
                &mut tags,
                write_tags,
                TagKey::MusicBrainzTrackId,
                track_info.track_id.clone(),
            );
            // Picard 3.0.4 names the release-track MBID `musicbrainz_trackid`
            // (mbjson.py:814: `m.add_unique('musicbrainz_trackid', node['id'])`).
            // Plan R24/Task 10 also names this key as `musicbrainz_releasetrackid`;
            // emit the same track.id value under that name when selected.
            insert_selected_tag(
                &mut tags,
                write_tags,
                TagKey::MusicBrainzReleaseTrackId,
                track_info.track_id,
            );
            insert_selected_tag(
                &mut tags,
                write_tags,
                TagKey::TrackNumber,
                track_info.track_number,
            );
            insert_selected_tag(
                &mut tags,
                write_tags,
                TagKey::DiscNumber,
                track_info.disc_number.to_string(),
            );
            if let Some(disc_subtitle) = track_info.disc_subtitle.as_ref() {
                // Picard: medium title -> discsubtitle (mbjson.py _MEDIUM_TO_METADATA).
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::DiscSubtitle,
                    disc_subtitle.clone(),
                );
            }
            if let Some(total_tracks) = track_info.total_tracks {
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::TrackTotal,
                    total_tracks.to_string(),
                );
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::TotalTracks,
                    total_tracks.to_string(),
                );
            }
            if let Some(total_discs) = track_info.total_discs {
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::DiscTotal,
                    total_discs.to_string(),
                );
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::TotalDiscs,
                    total_discs.to_string(),
                );
            }
            if let Some(combined_length_ms) =
                combined_medium_length_ms(release, &payload.recording.id)
            {
                insert_selected_tag(
                    &mut tags,
                    write_tags,
                    TagKey::CombinedLength,
                    combined_length_ms.to_string(),
                );
            }
        }
    }

    if enable_ratings
        && let Some(rating) =
            payload.recording_user_data.user_rating.or(payload.release_user_data.user_rating)
    {
        insert_selected_tag(&mut tags, write_tags, TagKey::Rating, rating.to_string());
    }
    if !payload.release_user_data.user_collections.is_empty() {
        insert_selected_tag(
            &mut tags,
            write_tags,
            TagKey::MusicBrainzCollectionId,
            join_unique(payload.release_user_data.user_collections.iter().map(String::as_str)),
        );
    }
    if !payload.recording_user_data.user_tags.is_empty()
        || !payload.release_user_data.user_tags.is_empty()
    {
        let mut all_user_tags: Vec<String> = payload
            .recording_user_data
            .user_tags
            .iter()
            .chain(payload.release_user_data.user_tags.iter())
            .map(|(name, _)| name.as_str().to_owned())
            .collect();
        all_user_tags.sort();
        all_user_tags.dedup();
        if !all_user_tags.is_empty() {
            insert_selected_tag(
                &mut tags,
                write_tags,
                TagKey::UserTags,
                join_unique(all_user_tags.iter().map(String::as_str)),
            );
        }
    }
    let genre_values = compute_genre_values(payload, genre_config);

    // Compute extended tags (filtered later by write_tags)
    let mut recording_flattened = BTreeMap::new();
    flatten_entity_json(
        "musicbrainz_recording",
        &serde_json::to_value(&payload.recording)?,
        &mut recording_flattened,
    );
    let mut release_flattened = BTreeMap::new();
    if let Some(release) = payload.release.as_ref() {
        flatten_entity_json(
            "musicbrainz_release",
            &serde_json::to_value(release)?,
            &mut release_flattened,
        );
    }
    insert_extended_picard_tags(&mut tags, write_tags, &recording_flattened, &release_flattened);

    let mut entries: Vec<(String, String)> = tags.into_iter().collect();
    if !isrc_values.is_empty() && write_tags.writes(TagKey::Isrc) {
        let insert_at = entries.partition_point(|(key, _)| key.as_str() < "isrc");
        entries.splice(
            insert_at..insert_at,
            isrc_values.into_iter().map(|value| (TagKey::Isrc.as_str().to_string(), value)),
        );
    }
    if !artists_values.is_empty() && write_tags.writes(TagKey::Artists) {
        let insert_at = entries.partition_point(|(key, _)| key.as_str() < TagKey::Artists.as_str());
        entries.splice(
            insert_at..insert_at,
            artists_values.into_iter().map(|value| (TagKey::Artists.as_str().to_string(), value)),
        );
    }
    insert_relation_tags(&mut entries, payload, write_tags);
    // Work-detail tags (musicbrainz_workid/work/language/~iswc/~workcomment) and
    // work-level artist relations (e.g. writer) come from recording->work relations.
    insert_work_tags(&mut entries, payload, write_tags);
    if !genre_values.is_empty() && write_tags.writes(TagKey::Genre) {
        if genre_config.join_genres.is_empty() {
            for value in genre_values {
                if entries.len() >= super::MAX_FLATTENED_METADATA_ENTRIES {
                    break;
                }
                entries.push((TagKey::Genre.as_str().to_string(), value));
            }
        } else if entries.len() < super::MAX_FLATTENED_METADATA_ENTRIES {
            entries.push((
                TagKey::Genre.as_str().to_string(),
                genre_values.join(&genre_config.join_genres),
            ));
        }
    }
    // Safety net: keep only known keys selected by write_tags; drop unknown/unmapped keys.
    entries.retain(|(key, _)| match TagKey::from_token(key) {
        Some(tk) => write_tags.writes(tk),
        None => false,
    });
    entries.truncate(super::MAX_FLATTENED_METADATA_ENTRIES);

    Ok(entries)
}

/// Picard prefix attributes moved in front of a performer noun
/// (scripts/picard-parity/vendor/picard/mbjson.py `_PREFIX_ATTRS`).
const PERFORMER_PREFIX_ATTRIBUTES: [&str; 4] = ["guest", "additional", "minor", "solo"];

/// Picard's `_parse_attributes` for `vocal`/`instrument`/`performer` relations
/// (scripts/picard-parity/vendor/picard/mbjson.py:188-210).
///
/// Prefix attributes lead the name, remaining attributes are nouns joined as
/// `a, b and c`, and a blank noun falls back to `vocals`/`instruments` for the
/// vocal/instrument relation types.
///
/// Picard additionally rewrites an attribute through the relation's
/// `attribute-credits` map when the user has not asked for standardized
/// instrument/vocal names (mbjson.py:240-245). That map is not modeled here:
/// `musicbrainz_rs::entity::relations::Relation` exposes `attribute-values`
/// and `attribute-ids` but no `attribute-credits`, so the JSON field is
/// dropped at the deserialization boundary and the raw attribute is all this
/// function can see. The suffix is therefore the uncredited attribute name.
fn performer_attribute_suffix(attributes: &[String], relation_type: &str) -> String {
    let mut prefixes: Vec<&str> = Vec::new();
    let mut nouns: Vec<&str> = Vec::new();
    for attribute in attributes {
        let attribute = attribute.as_str();
        if PERFORMER_PREFIX_ATTRIBUTES.contains(&attribute) {
            prefixes.push(attribute);
        } else {
            nouns.push(attribute);
        }
    }
    let nouns = match nouns.as_slice() {
        [] => match relation_type {
            "instrument" => "instruments".to_owned(),
            "vocal" => "vocals".to_owned(),
            _ => String::new(),
        },
        [only] => (*only).to_owned(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    };
    format!("{} {nouns}", prefixes.join(" ")).trim().to_owned()
}

/// Pushes `(key, value)` when the value has non-whitespace content.
fn push_non_empty(pairs: &mut Vec<(String, String)>, key: TagKey, value: &str) {
    let value = value.trim();
    if !value.is_empty() {
        pairs.push((key.as_str().to_owned(), value.to_owned()));
    }
}

/// Picard tag key/value pairs for one artist relation
/// (scripts/picard-parity/vendor/picard/mbjson.py:224-271).
///
/// Performer-family relations render the dynamic `performer:<attributes>` key.
/// Composer, lyricist, and writer relations also emit their sort-name
/// companion tag (and, for composer, the MusicBrainz artist id).
///
/// `medium_positions` is every medium where the recording appears; Picard
/// scopes `mix-DJ` relations with a `medium N` attribute to medium N's tracks
/// only (mbjson.py:246-254, album.py:763-765).
///
/// `instrumental` is Picard's `context.instrumental`: it comes from the
/// `instrumental` attribute of the performance relation that led to these
/// relations, and suppresses a `lyricist` tag (mbjson.py:260-261).
fn artist_relation_tags(
    relation: &musicbrainz_rs::entity::relations::Relation,
    medium_positions: &BTreeSet<u32>,
    instrumental: bool,
) -> Vec<(String, String)> {
    let musicbrainz_rs::entity::relations::RelationContent::Artist(artist) = &relation.content
    else {
        return Vec::new();
    };
    let attributes = relation.attributes.as_deref().unwrap_or_default();
    let relation_type = relation.relation_type.as_str();
    let mut pairs = Vec::new();
    if matches!(relation_type, "vocal" | "instrument" | "performer") {
        let suffix = performer_attribute_suffix(attributes, relation_type);
        pairs.push((TagKey::performer_key(&suffix), artist.name.clone()));
        return pairs;
    }
    if relation_type == "mix-DJ" && !attributes.is_empty() {
        // Picard keeps a medium-scoped mix-DJ only on the file's own medium
        // (mbjson.py:246-254, :352, :940-943; album.py:763-765). Deliberate
        // divergences: every media of the recording contributes its DJ (D-1),
        // and medium-scoped relations on the recording are kept (D-2, Picard
        // drops that context at mbjson.py:849) -- conditional on D-1, since the
        // named medium must be in the resolved set.
        for attribute in attributes {
            let Some(medium) = attribute.strip_prefix("medium ") else {
                continue;
            };
            let Ok(medium_no) = medium.trim().parse::<u32>() else {
                tracing::warn!(
                    attribute = %attribute,
                    "invalid medium number in mix-DJ attribute"
                );
                continue;
            };
            if medium_positions.contains(&medium_no) {
                pairs.push((TagKey::DjMixer.as_str().to_owned(), artist.name.clone()));
            }
        }
        return pairs;
    }
    let tag_key = match relation_type {
        "composer" => TagKey::Composer,
        "lyricist" | "librettist" => TagKey::Lyricist,
        "writer" => TagKey::Writer,
        "chorus master" => {
            pairs.push((TagKey::performer_key("chorus master"), artist.name.clone()));
            return pairs;
        }
        "concertmaster" => {
            pairs.push((TagKey::performer_key("concertmaster"), artist.name.clone()));
            return pairs;
        }
        "performing orchestra" => {
            pairs.push((TagKey::performer_key("orchestra"), artist.name.clone()));
            return pairs;
        }
        "arranger" | "instrument arranger" | "orchestrator" | "vocal arranger" => TagKey::Arranger,
        "producer" => TagKey::Producer,
        "remixer" => TagKey::Remixer,
        "conductor" => TagKey::Conductor,
        "mix" => TagKey::Mixer,
        "engineer" | "audio" | "sound" | "live sound" => TagKey::Engineer,
        "mix-DJ" => TagKey::DjMixer,
        "audio director" | "video director" => TagKey::Director,
        _ => return pairs,
    };
    // An instrumental performance carries no lyricist: Picard drops the tag
    // after the relation-type mapping (mbjson.py:260-261).
    if instrumental && tag_key == TagKey::Lyricist {
        return pairs;
    }
    pairs.push((tag_key.as_str().to_owned(), artist.name.clone()));
    match tag_key {
        TagKey::Composer => {
            push_non_empty(&mut pairs, TagKey::ComposerSort, &artist.sort_name);
            push_non_empty(&mut pairs, TagKey::MusicBrainzComposerId, &artist.id);
        }
        TagKey::Lyricist => push_non_empty(&mut pairs, TagKey::LyricistSort, &artist.sort_name),
        TagKey::Writer => push_non_empty(&mut pairs, TagKey::WriterSort, &artist.sort_name),
        _ => {}
    }
    pairs
}

/// Pushes one tag pair when absent and within the ffmetadata entry cap.
fn push_unique_tag(entries: &mut Vec<(String, String)>, key: &str, value: &str) {
    if entries.len() >= super::MAX_FLATTENED_METADATA_ENTRIES {
        return;
    }
    if value.trim().is_empty() {
        return;
    }
    if entries
        .iter()
        .any(|(existing_key, existing_value)| existing_key == key && existing_value == value)
    {
        return;
    }
    entries.push((key.to_owned(), value.to_owned()));
}

/// Applies one artist relation's Picard tags, filtered by `write_tags`.
fn apply_artist_relation(
    entries: &mut Vec<(String, String)>,
    write_tags: &WriteTags,
    relation: &musicbrainz_rs::entity::relations::Relation,
    medium_positions: &BTreeSet<u32>,
    instrumental: bool,
) {
    for (key, value) in artist_relation_tags(relation, medium_positions, instrumental) {
        let Some(tag_key) = TagKey::from_token(&key) else {
            continue;
        };
        if write_tags.writes(tag_key) {
            push_unique_tag(entries, &key, &value);
        }
    }
}

/// I23: observable path for track/release relation tags. Maps simple
/// artist-recording and artist-release relations present in the payload to
/// Picard-compatible tag names. The mapping is intentionally minimal (common
/// relation types) but real: relations fetched via track_ars/release_ars become
/// visible tags instead of being silently dropped.
fn insert_relation_tags(
    entries: &mut Vec<(String, String)>,
    payload: &MusicBrainzPayload,
    write_tags: &WriteTags,
) {
    let medium_positions = payload
        .release
        .as_ref()
        .map(|release| resolve_recording_medium_positions(&payload.recording.id, release))
        .unwrap_or_default();
    if let Some(relations) = payload.recording.relations.as_ref() {
        for relation in relations {
            apply_artist_relation(entries, write_tags, relation, &medium_positions, false);
        }
    }
    if let Some(release) = payload.release.as_ref()
        && let Some(relations) = release.relations.as_ref()
    {
        for relation in relations {
            apply_artist_relation(entries, write_tags, relation, &medium_positions, false);
        }
    }
}

/// Inserts work-detail tags from recording->work relations.
///
/// Maps Picard `mbjson.work_to_metadata` (scripts/picard-parity/vendor/picard/mbjson.py:872-889):
/// - `musicbrainz_workid` from work id
/// - `work` from work title
/// - `language` from work languages/language
/// - `~iswc` from work ISWCs
/// - `~workcomment` from work disambiguation
///
/// Picard reaches a work only through a `performance` relation
/// (`_relations_to_metadata_target_type_work`, mbjson.py:274-280), so a
/// medley or any other work relation emits no work-detail tags. The
/// performance's `instrumental` attribute is passed on: an instrumental
/// performance suppresses work-level `lyricist` tags (mbjson.py:260-261).
fn insert_work_tags(
    entries: &mut Vec<(String, String)>,
    payload: &MusicBrainzPayload,
    write_tags: &WriteTags,
) {
    let Some(relations) = payload.recording.relations.as_ref() else {
        return;
    };

    for relation in relations {
        let musicbrainz_rs::entity::relations::RelationContent::Work(work) = &relation.content
        else {
            continue;
        };
        // Picard `_relations_to_metadata_target_type_work` handles the work
        // only inside `if relation['type'] == 'performance'`
        // (scripts/picard-parity/vendor/picard/mbjson.py:274-280).
        if relation.relation_type != "performance" {
            continue;
        }

        if write_tags.writes(TagKey::MusicBrainzWorkId) {
            push_unique_tag(entries, TagKey::MusicBrainzWorkId.as_str(), &work.id);
        }
        if write_tags.writes(TagKey::Work) {
            push_unique_tag(entries, TagKey::Work.as_str(), &work.title);
        }
        if write_tags.writes(TagKey::Language) {
            if let Some(languages) = work.languages.as_ref() {
                for language in languages {
                    let trimmed = language.trim();
                    if !trimmed.is_empty() {
                        push_unique_tag(entries, TagKey::Language.as_str(), trimmed);
                    }
                }
            } else if let Some(language) = work.language.as_ref() {
                let trimmed = language.trim();
                if !trimmed.is_empty() {
                    push_unique_tag(entries, TagKey::Language.as_str(), trimmed);
                }
            }
        }
        if write_tags.writes(TagKey::Iswc)
            && let Some(iswcs) = work.iswcs.as_ref()
        {
            for iswc in iswcs {
                let trimmed = iswc.trim();
                if !trimmed.is_empty() {
                    push_unique_tag(entries, TagKey::Iswc.as_str(), trimmed);
                }
            }
        }
        if write_tags.writes(TagKey::WorkComment)
            && let Some(comment) = work.disambiguation.as_ref()
        {
            let trimmed = comment.trim();
            if !trimmed.is_empty() {
                push_unique_tag(entries, TagKey::WorkComment.as_str(), trimmed);
            }
        }

        // Picard descends into a work's relations only for a performance
        // relation (scripts/picard-parity/vendor/picard/mbjson.py:274-280).
        let instrumental = relation
            .attributes
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|attribute| attribute == "instrumental");
        if let Some(work_relations) = work.relations.as_ref() {
            for work_relation in work_relations {
                // Work relations carry no medium scope.
                apply_artist_relation(
                    entries,
                    write_tags,
                    work_relation,
                    &BTreeSet::new(),
                    instrumental,
                );
            }
        }
    }
}

/// Inserts optional Picard-compatible tags from flattened MusicBrainz payloads.
///
/// This helper intentionally emits only known Picard tag keys and rejects the
/// previous broad flatten/alias expansion to avoid non-Picard metadata keys.
pub(super) fn insert_extended_picard_tags(
    tags: &mut BTreeMap<String, String>,
    write_tags: &WriteTags,
    recording_flattened: &BTreeMap<String, String>,
    release_flattened: &BTreeMap<String, String>,
) {
    for (alias, source_key) in [
        (TagKey::AlbumArtistSort, "musicbrainz_release_artist_credit_0_artist_sort_name"),
        (TagKey::ArtistSort, "musicbrainz_recording_artist_credit_0_artist_sort_name"),
        (TagKey::ArtistCredit, "artist"),
        (TagKey::AlbumArtistCredit, "albumartist"),
        (TagKey::ReleaseGroup, "musicbrainz_release_release_group_title"),
        (TagKey::MusicBrainzReleaseGroupId, "musicbrainz_release_release_group_id"),
        (TagKey::MusicBrainzArtistId, "musicbrainz_recording_artist_credit_0_artist_id"),
        (TagKey::MusicBrainzAlbumArtistId, "musicbrainz_release_artist_credit_0_artist_id"),
        (TagKey::RecordingTitle, "musicbrainz_recording_title"),
        (TagKey::RecordingComment, "musicbrainz_recording_disambiguation"),
        (TagKey::ReleaseAnnotation, "musicbrainz_release_annotation"),
        (TagKey::RecordingAnnotation, "musicbrainz_recording_annotation"),
        (TagKey::ReleaseDate, "date"),
        (TagKey::ReleaseCountry, "musicbrainz_release_country"),
        (TagKey::Media, "musicbrainz_release_media_0_format"),
        (TagKey::Asin, "musicbrainz_release_asin"),
    ] {
        if !write_tags.writes(alias) {
            continue;
        }
        if let Some(value) = tags.get(source_key).cloned().or_else(|| {
            recording_flattened
                .get(source_key)
                .cloned()
                .or_else(|| release_flattened.get(source_key).cloned())
        }) {
            insert_tag_if_absent(tags, alias.as_str(), &value);
        }
    }
}

/// Inserts a global tag when selected by `write_tags`.
fn insert_selected_tag(
    tags: &mut BTreeMap<String, String>,
    write_tags: &WriteTags,
    key: TagKey,
    value: impl Into<String>,
) {
    if write_tags.writes(key) {
        tags.insert(key.as_str().to_string(), value.into());
    }
}

/// Inserts one normalized tag key/value when key is absent and value is non-empty.
pub(super) fn insert_tag_if_absent(tags: &mut BTreeMap<String, String>, key: &str, value: &str) {
    if value.trim().is_empty() {
        return;
    }
    tags.entry(sanitize_metadata_key(key)).or_insert_with(|| truncate_metadata_value(value));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtins::media_tagger::cover_art::{CacheExpiryPolicy, MediaTaggerNetworkCache};
    use std::time::{Duration, Instant};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    async fn temp_cache() -> (mediapm_utils::temp::ManagedTempDir, MediaTaggerNetworkCache) {
        let dir = mediapm_utils::temp::cache_dir().expect("temp cache dir");
        let cache = MediaTaggerNetworkCache::new(
            Some(dir.path().to_path_buf()),
            CacheExpiryPolicy::from_seconds(60),
            true,
        )
        .await
        .expect("cache");
        (dir, cache)
    }

    fn recording_mbid() -> &'static str {
        "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae"
    }

    fn test_shape(endpoint: &str) -> MusicBrainzFetchShape {
        MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: false,
            endpoint: endpoint.to_string(),
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        }
    }

    #[test]
    fn fetch_attempts_constant_is_six() {
        assert_eq!(MUSICBRAINZ_FETCH_ATTEMPTS, 6);
        assert_eq!(MusicBrainzRetryPolicy::production().attempts, 6);
    }

    #[test]
    fn retry_delay_honors_retry_after_clamped_to_policy_max() {
        let production = MusicBrainzRetryPolicy::production();
        assert_eq!(retry_delay(1, production, Some(30), 0), Duration::from_secs(16));
        assert_eq!(retry_delay(1, production, Some(16), 0), Duration::from_secs(16));
        assert_eq!(retry_delay(1, production, Some(1), 0), Duration::from_secs(1));
        assert_eq!(retry_delay(1, production, Some(0), 0), Duration::from_secs(0));

        let tiny = MusicBrainzRetryPolicy { attempts: 6, max_delay: Duration::from_secs(1) };
        assert_eq!(retry_delay(1, tiny, Some(30), 0), Duration::from_secs(1));
    }

    #[test]
    fn retry_delay_is_exponential_capped_and_deterministically_jittered() {
        let policy = MusicBrainzRetryPolicy::production();
        assert_eq!(retry_delay(1, policy, None, 0), Duration::from_millis(250));
        assert_eq!(retry_delay(2, policy, None, 0), Duration::from_millis(500));
        assert_eq!(retry_delay(3, policy, None, 0), Duration::from_millis(1000));
        assert_eq!(retry_delay(4, policy, None, 0), Duration::from_millis(2000));
        assert_eq!(retry_delay(5, policy, None, 0), Duration::from_millis(4000));
        assert_eq!(retry_delay(6, policy, None, 0), Duration::from_millis(8000));
        assert_eq!(retry_delay(20, policy, None, 0), Duration::from_secs(16));

        for attempt in [1u32, 2, 3, 6, 20] {
            let base = if attempt >= 20 {
                Duration::from_secs(16)
            } else {
                MUSICBRAINZ_RETRY_BASE_DELAY
                    .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)))
                    .min(policy.max_delay)
            };
            for seed in 0u64..64 {
                let delay = retry_delay(attempt, policy, None, seed);
                let min_delay = base.saturating_sub(base * 20 / 100);
                assert!(
                    delay <= base,
                    "attempt={attempt} seed={seed} delay={delay:?} > base={base:?}"
                );
                assert!(
                    delay >= min_delay,
                    "attempt={attempt} seed={seed} delay={delay:?} < min={min_delay:?}"
                );
                assert_eq!(delay, retry_delay(attempt, policy, None, seed));
            }
            assert_eq!(retry_delay(attempt, policy, None, 21), base);
            assert_eq!(retry_delay(attempt, policy, None, 20), base.saturating_sub(base / 5));
        }
    }

    #[tokio::test]
    async fn storm_503_fails_after_six_paced_attempts_with_bounded_retry_waits() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/recording/{}", recording_mbid())))
            .respond_with(ResponseTemplate::new(503).insert_header("Retry-After", "1"))
            .expect(6)
            .mount(&server)
            .await;

        let (_dir, cache) = temp_cache().await;
        let client = reqwest::Client::builder().build().expect("client");
        let shape = test_shape(&server.uri());
        let policy = MusicBrainzRetryPolicy { attempts: 6, max_delay: Duration::from_secs(1) };

        let started = Instant::now();
        let result = fetch_musicbrainz_payloads_on_with_policy(
            &client,
            &shape,
            recording_mbid(),
            None,
            Duration::from_secs(90),
            &cache,
            policy,
            None,
        )
        .await;
        let elapsed = started.elapsed();

        assert!(result.is_err(), "storm must fail after exhausting attempts: {result:?}");
        let requests = server.received_requests().await.expect("recorded requests");
        assert_eq!(requests.len(), 6, "expected 6 paced attempts, got {}", requests.len());
        assert!(
            elapsed < Duration::from_secs(30),
            "total retry wait must stay bounded by policy, elapsed={elapsed:?}"
        );
    }

    #[tokio::test]
    async fn status_401_and_404_fail_immediately_without_retry() {
        for status in [401u16, 404] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(format!("/recording/{}", recording_mbid())))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;

            let (_dir, cache) = temp_cache().await;
            let client = reqwest::Client::builder().build().expect("client");
            let shape = test_shape(&server.uri());
            let started = Instant::now();
            let result = fetch_musicbrainz_payloads_on_with_policy(
                &client,
                &shape,
                recording_mbid(),
                None,
                Duration::from_secs(30),
                &cache,
                MusicBrainzRetryPolicy::production(),
                None,
            )
            .await;
            let elapsed = started.elapsed();

            assert!(result.is_err(), "status {status} must fail: {result:?}");
            let requests = server.received_requests().await.expect("recorded requests");
            assert_eq!(requests.len(), 1, "status {status} must not retry");
            assert!(
                elapsed < Duration::from_secs(5),
                "status {status} must fail immediately without retry sleeps, elapsed={elapsed:?}"
            );
        }
    }

    #[tokio::test]
    async fn retryable_429_and_5xx_retry_until_attempts_exhausted() {
        for status in [429u16, 503] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(format!("/recording/{}", recording_mbid())))
                .respond_with(ResponseTemplate::new(status))
                .expect(3)
                .mount(&server)
                .await;

            let (_dir, cache) = temp_cache().await;
            let client = reqwest::Client::builder().build().expect("client");
            let shape = test_shape(&server.uri());
            let policy =
                MusicBrainzRetryPolicy { attempts: 3, max_delay: Duration::from_millis(1) };
            let result = fetch_musicbrainz_payloads_on_with_policy(
                &client,
                &shape,
                recording_mbid(),
                None,
                Duration::from_secs(30),
                &cache,
                policy,
                None,
            )
            .await;

            assert!(
                result.is_err(),
                "retryable status {status} must fail after retries: {result:?}"
            );
            let requests = server.received_requests().await.expect("recorded requests");
            assert_eq!(requests.len(), 3, "status {status} must retry");
        }
    }

    #[tokio::test]
    async fn transport_failures_retry() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");
        let accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accepts_server = std::sync::Arc::clone(&accepts);
        let server = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                accepts_server.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ =
                    tokio::time::timeout(Duration::from_millis(200), socket.read(&mut buf)).await;
                drop(socket);
            }
        });

        let endpoint = format!("http://127.0.0.1:{}", addr.port());
        let url = entity_url(
            &normalized_endpoint_base(&endpoint).expect("base"),
            "recording",
            recording_mbid(),
            &["artists"],
        )
        .expect("entity url");
        let client = reqwest::Client::builder().build().expect("client");
        let policy = MusicBrainzRetryPolicy { attempts: 2, max_delay: Duration::from_millis(1) };

        let result = fetch_entity::<serde_json::Value>(
            &client,
            &url,
            "recording 'transport-test'",
            policy,
            Duration::from_secs(2),
            None,
        )
        .await;

        server.abort();
        let _ = server.await;

        assert!(result.is_err(), "transport failure must fail after retries: {result:?}");
        let message = format!("{:#}", result.unwrap_err());
        assert!(
            message.contains("requesting MusicBrainz recording 'transport-test'"),
            "error should describe the failed request, got: {message}"
        );
        assert_eq!(
            accepts.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "transport failure must be retried (2 attempts observed)"
        );
    }

    #[test]
    fn request_url_honors_scheme_and_carries_expected_shape() {
        let mbid = recording_mbid();
        let shape = MusicBrainzFetchShape {
            include_extended_tags: true,
            release_ars: false,
            track_ars: false,
            endpoint: "https://musicbrainz.example.test".to_string(),

            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let base = normalized_endpoint_base(&shape.endpoint).expect("base");
        let url = entity_url(&base, "recording", mbid, &recording_includes(&shape)).expect("url");

        assert_eq!(url.scheme(), "https");
        assert_eq!(url.host_str(), Some("musicbrainz.example.test"));
        assert_eq!(url.path(), &format!("/recording/{mbid}"));
        let pairs: Vec<(String, String)> =
            url.query_pairs().map(|(k, v)| (k.into_owned(), v.into_owned())).collect();
        assert!(pairs.contains(&("fmt".to_string(), "json".to_string())));
        let inc = pairs
            .iter()
            .find(|(k, _)| k == "inc")
            .map(|(_, v)| v.as_str())
            .expect("inc query param");
        assert_eq!(inc, "artists releases isrcs annotation work-level-rels");

        let http_shape = MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: false,
            endpoint: "http://musicbrainz.example.test".to_string(),

            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let http_base = normalized_endpoint_base(&http_shape.endpoint).expect("http base");
        let http_url = entity_url(&http_base, "recording", mbid, &recording_includes(&http_shape))
            .expect("http url");
        assert_eq!(http_url.scheme(), "http");
    }

    #[test]
    fn cache_key_remains_host_port_and_ignores_scheme() {
        let secure_shape = MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: false,
            endpoint: "https://musicbrainz.example.test:8443/base".to_string(),

            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let plain_shape = MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: false,
            endpoint: "http://musicbrainz.example.test:8443/base".to_string(),

            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let secure_key = secure_shape.cache_key(recording_mbid(), None).expect("https key");
        let plain_key = plain_shape.cache_key(recording_mbid(), None).expect("http key");
        assert_eq!(secure_key, plain_key, "scheme must not affect cache key");
        assert!(
            secure_key.contains("endpoint=musicbrainz.example.test:8443"),
            "cache key must keep host:port: {secure_key}"
        );
        assert!(
            !secure_key.contains("https://") && !secure_key.contains("http://"),
            "cache key must not embed scheme: {secure_key}"
        );

        assert_eq!(
            musicbrainz_host_for_endpoint("https://mb.test:1234/path").expect("host"),
            "mb.test:1234"
        );
        assert_eq!(musicbrainz_host_for_endpoint("http://mb.test/path").expect("host"), "mb.test");
    }

    #[test]
    fn pacing_proof_reflects_one_second_interval_across_fetches() {
        let interval = MUSICBRAINZ_MIN_REQUEST_INTERVAL;
        assert_eq!(interval, Duration::from_secs(1));
        let t0 = Instant::now();

        let (slot1, wait1) = next_pacing_slot(None, t0, interval);
        assert_eq!(slot1, t0);
        assert_eq!(wait1, Duration::ZERO);

        let (slot2, wait2) = next_pacing_slot(Some(slot1), t0, interval);
        assert_eq!(slot2, t0 + interval);
        assert_eq!(wait2, interval);

        let (slot3, wait3) = next_pacing_slot(Some(slot2), t0 + interval, interval);
        assert_eq!(slot3, t0 + interval + interval);
        assert_eq!(wait3, interval);

        let late_arrival = t0 + Duration::from_secs(5);
        let (slot4, wait4) = next_pacing_slot(Some(slot3), late_arrival, interval);
        assert_eq!(slot4, late_arrival);
        assert_eq!(wait4, Duration::ZERO);
    }

    #[tokio::test]
    async fn per_request_timeout_is_applied() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind stalling server");
        let addr = listener.local_addr().expect("addr");
        let accept_task = tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                tokio::time::sleep(Duration::from_secs(5)).await;
                let _ = socket.shutdown().await;
                let _ = buf;
            }
        });

        let endpoint = format!("http://127.0.0.1:{}", addr.port());
        let url = entity_url(
            &normalized_endpoint_base(&endpoint).expect("base"),
            "recording",
            recording_mbid(),
            &["artists"],
        )
        .expect("entity url");
        let client = reqwest::Client::builder().build().expect("client");
        let policy = MusicBrainzRetryPolicy { attempts: 1, max_delay: Duration::from_millis(1) };

        let started = Instant::now();
        let result = fetch_entity::<serde_json::Value>(
            &client,
            &url,
            "recording 'timeout-test'",
            policy,
            Duration::from_millis(100),
            None,
        )
        .await;
        let elapsed = started.elapsed();

        accept_task.abort();
        assert!(result.is_err(), "stalling server must hit request timeout: {result:?}");
        assert!(
            elapsed < Duration::from_secs(2),
            "request timeout must be applied (short), elapsed={elapsed:?}"
        );
    }

    #[test]
    fn parse_musicbrainz_timeout_clamps_and_defaults() {
        assert_eq!(parse_musicbrainz_timeout(None), Duration::from_secs(30));
        assert_eq!(parse_musicbrainz_timeout(Some("")), Duration::from_secs(30));
        assert_eq!(parse_musicbrainz_timeout(Some("  ")), Duration::from_secs(30));
        assert_eq!(parse_musicbrainz_timeout(Some("not-a-number")), Duration::from_secs(30));
        assert_eq!(parse_musicbrainz_timeout(Some("5")), Duration::from_secs(30));
        assert_eq!(parse_musicbrainz_timeout(Some("30")), Duration::from_secs(30));
        assert_eq!(parse_musicbrainz_timeout(Some("60")), Duration::from_secs(60));
    }

    #[test]
    fn recording_includes_user_data_incs_when_requested() {
        let shape = MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: false,
            endpoint: "https://musicbrainz.org/ws/2".to_string(),
            include_user_genres: true,
            include_user_ratings: true,
            include_user_collections: true,
            include_user_tags: true,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let incs = recording_includes(&shape);
        assert!(incs.contains(&"user-genres"));
        assert!(incs.contains(&"user-ratings"));
        assert!(incs.contains(&"user-tags"));
        let release_incs = release_includes(&shape);
        assert!(release_incs.contains(&"user-collections"));
        assert!(release_incs.contains(&"user-genres"));
        assert!(release_incs.contains(&"user-ratings"));
        assert!(release_incs.contains(&"user-tags"));
    }

    #[test]
    fn extract_user_data_reads_user_fields() {
        let value = serde_json::json!({
            "user-rating": {"value": 5},
            "user-genres": [{"name": "rock", "count": 2}],
            "user-tags": [{"name": "favorite", "count": 1}],
            "user-collections": [{"id": "coll-1"}],
            "collections": [{"id": "public-coll"}]
        });
        let data = extract_user_data(&value);
        assert_eq!(data.user_rating, Some(5));
        assert_eq!(data.user_genres, vec![("rock".to_string(), 2)]);
        assert_eq!(data.user_tags, vec![("favorite".to_string(), 1)]);
        assert_eq!(data.user_collections, vec!["coll-1".to_string()]);
    }

    #[test]
    fn build_ffmetadata_map_includes_user_data_output() {
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song"
            }))
            .expect("recording"),
            release: None,
            recording_user_data: MusicBrainzUserData {
                user_genres: vec![("rock".to_string(), 1)],
                user_tags: vec![("favorite".to_string(), 1)],
                user_rating: Some(4),
                user_collections: vec![],
            },
            release_user_data: MusicBrainzUserData {
                user_genres: vec![],
                user_tags: vec![],
                user_rating: None,
                user_collections: vec!["coll-1".to_string()],
            },
        };
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 5,
                min_genre_usage: 90,
                genres_filter: "-seen live\n-favorites\n-fixme\n-owned".to_string(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        let value = |key: &str| {
            tags.iter().find(|(existing, _)| existing == key).map(|(_, value)| value.as_str())
        };
        let values = |key: &str| {
            tags.iter()
                .filter(|(existing, _)| existing == key)
                .map(|(_, value)| value.as_str())
                .collect::<Vec<_>>()
        };
        assert_eq!(value("~rating"), Some("4"));
        assert_eq!(value("musicbrainz_collectionid"), Some("coll-1"));
        assert_eq!(values("genre"), vec!["Rock"]);
        assert!(value("~usertags").is_some_and(|t| t.contains("favorite")));
    }

    fn genre_payload(
        recording_genres: &serde_json::Value,
        recording_user_genres: Vec<(String, u32)>,
        recording_user_tags: Vec<(String, u32)>,
        release_user_genres: Vec<(String, u32)>,
        release_user_tags: Vec<(String, u32)>,
    ) -> MusicBrainzPayload {
        MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "genres": recording_genres.clone()
            }))
            .expect("recording"),
            release: None,
            recording_user_data: MusicBrainzUserData {
                user_genres: recording_user_genres,
                user_tags: recording_user_tags,
                user_rating: None,
                user_collections: vec![],
            },
            release_user_data: MusicBrainzUserData {
                user_genres: release_user_genres,
                user_tags: release_user_tags,
                user_rating: None,
                user_collections: vec![],
            },
        }
    }

    fn genre_values(tags: &[(String, String)]) -> Vec<&str> {
        tags.iter().filter(|(key, _)| key == "genre").map(|(_, value)| value.as_str()).collect()
    }

    #[test]
    fn build_ffmetadata_map_omits_genre_when_use_genres_is_false() {
        let payload = genre_payload(
            &serde_json::json!([{ "name": "rock", "count": 10 }]),
            vec![("electronic".to_string(), 2)],
            vec![],
            vec![],
            vec![],
        );
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: false,
                only_my_genres: false,
                max_genres: 5,
                min_genre_usage: 90,
                genres_filter: "-seen live\n-favorites\n-fixme\n-owned".to_string(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert_eq!(genre_values(&tags), Vec::<&str>::new());
    }

    #[test]
    fn build_ffmetadata_map_emits_joined_genres_when_join_separator_is_set() {
        let payload = genre_payload(
            &serde_json::json!([
                { "name": "rock", "count": 10 },
                { "name": "electronic", "count": 10 }
            ]),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 5,
                min_genre_usage: 90,
                genres_filter: String::new(),
                join_genres: "; ".to_string(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Electronic; Rock"]);
    }

    #[test]
    fn build_ffmetadata_map_emits_multi_value_genres_when_join_is_empty() {
        let payload = genre_payload(
            &serde_json::json!([
                { "name": "rock", "count": 10 },
                { "name": "electronic", "count": 10 }
            ]),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 5,
                min_genre_usage: 90,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Electronic", "Rock"]);
    }

    #[test]
    fn build_ffmetadata_map_emits_isrcs_as_list_values() {
        // MusicBrainz can attach multiple ISRCs to one recording
        // (musicbrainz_rs 0.13.0: Recording.isrcs is Option<Vec<String>>).
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "isrcs": ["USRB10603629", "GB5KW2202504", "USRB10603629"]
            }))
            .expect("recording"),
            release: None,
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: false,
                only_my_genres: false,
                max_genres: 5,
                min_genre_usage: 90,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        let isrcs: Vec<&str> =
            tags.iter().filter(|(key, _)| key == "isrc").map(|(_, value)| value.as_str()).collect();
        assert_eq!(
            isrcs,
            vec!["USRB10603629", "GB5KW2202504"],
            "ISRCs must be emitted as separate list values, deduped but not joined"
        );
    }

    /// Guard: every global tag key emitted from a maximal fixture payload is a known `TagKey`
    /// and is selected by `WriteTags::parse("all")`.
    #[test]
    fn maximal_fixture_payload_emits_only_known_tag_keys_selected_by_all() {
        use std::fs;
        use std::path::Path;

        let fixtures =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/picard-parity/fixtures");
        let node: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(fixtures.join("mb_node.json")).expect("read MB fixture"),
        )
        .expect("parse MB fixture");
        let recording: Recording =
            serde_json::from_value(node["recording"].clone()).expect("recording entity");
        let release: Release =
            serde_json::from_value(node["release"].clone()).expect("release entity");
        let payload = MusicBrainzPayload {
            recording,
            release: Some(release),
            recording_user_data: extract_user_data(&node["recording"]),
            release_user_data: extract_user_data(&node["release"]),
        };
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").expect("all"),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 100,
                min_genre_usage: 0,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: true,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        let write_all = WriteTags::parse("all").expect("all");
        assert!(!tags.is_empty(), "maximal payload should emit tags");
        for (key, _value) in &tags {
            let tag_key = TagKey::from_token(key)
                .unwrap_or_else(|| panic!("emitted tag key '{key}' is missing a TagKey variant"));
            assert!(
                write_all.writes(tag_key),
                "WriteTags::parse(\"all\") must select emitted key '{key}'"
            );
        }
    }

    /// Task 10: emit already-fetched Picard keys.
    #[test]
    fn build_ffmetadata_map_emits_picard_album_level_keys() {
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "artist-credit": [
                    {
                        "name": "Track Artist",
                        "artist": {
                            "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                            "name": "Track Artist",
                            "sort-name": "Artist, Track"
                        },
                        "joinphrase": " & "
                    },
                    {
                        "name": "Guest",
                        "artist": {
                            "id": "cccccccc-cccc-cccc-cccc-cccccccccccc",
                            "name": "Guest",
                            "sort-name": "Guest"
                        },
                        "joinphrase": ""
                    }
                ],
                "first-release-date": "2000-01-01"
            }))
            .expect("recording"),
            release: Some(
                serde_json::from_value(serde_json::json!({
                    "id": "22222222-2222-2222-2222-222222222222",
                    "title": "Album",
                    "status": "Official",
                    "status-id": "4e304316-386d-3409-af2e-78857eec5cfe",
                    "disambiguation": "special edition",
                    "text-representation": { "language": "eng", "script": "Latn" },
                    "release-group": {
                        "id": "33333333-3333-3333-3333-333333333333",
                        "title": "Album RG",
                        "primary-type": "Album",
                        "primary-type-id": "f529b476-6e62-324f-b0aa-1f3e33d313fc",
                        "secondary-types": ["Compilation"],
                        "secondary-type-ids": ["dd2a21e1-0c00-3729-a7a0-de60b84eb5d1"],
                        "disambiguation": "rg comment",
                        "first-release-date": "1987-07-27"
                    }
                }))
                .expect("release"),
            ),
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").expect("all"),
            true,
            &GenreConfig {
                use_genres: false,
                only_my_genres: false,
                max_genres: 5,
                min_genre_usage: 90,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        let value = |key: &str| {
            tags.iter().find(|(existing, _)| existing == key).map(|(_, value)| value.as_str())
        };
        let values = |key: &str| {
            tags.iter()
                .filter(|(existing, _)| existing == key)
                .map(|(_, value)| value.as_str())
                .collect::<Vec<_>>()
        };

        // Picard: originaldate from release-group first-release-date (mbjson.py:983),
        // recording first-release-date is fallback.
        assert_eq!(value("originaldate"), Some("1987-07-27"));
        // Picard: originalyear = originaldate[:4] (mbjson.py:984).
        assert_eq!(value("originalyear"), Some("1987"));

        // Picard: artists multi-value from track artist credit names (mbjson.py:729).
        assert_eq!(values("artists"), vec!["Track Artist", "Guest"]);

        // Total disc/track counts are emitted when present (see discsubtitle test below).

        // Emitted unconditionally when present.
        assert_eq!(value("releasestatus"), Some("Official"));
        assert_eq!(value("releasetype"), Some("Album; Compilation"));
        assert_eq!(value("script"), Some("Latn"));
        assert_eq!(value("releaselanguage"), Some("eng"));
        assert_eq!(value("releasecomment"), Some("special edition"));
        assert_eq!(value("releasegroupcomment"), Some("rg comment"));
    }

    #[test]
    fn build_ffmetadata_map_emits_discsubtitle_and_disc_totals() {
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song"
            }))
            .expect("recording"),
            release: Some(
                serde_json::from_value(serde_json::json!({
                    "id": "22222222-2222-2222-2222-222222222222",
                    "title": "Album",
                    "release-group": {
                        "id": "33333333-3333-3333-3333-333333333333",
                        "title": "Album RG",
                        "primary-type-id": "f529b476-6e62-324f-b0aa-1f3e33d313fc",
                        "secondary-type-ids": [],
                        "first-release-date": "1987-07-27"
                    },
                    "media": [
                        {
                            "id": "55555555-5555-5555-5555-555555555555",
                            "position": 1,
                            "track-count": 10,
                            "disc-count": 2,
                            "format": "CD",
                            "title": "Disc One",
                            "tracks": [
                                {
                                    "id": "44444444-4444-4444-4444-444444444444",
                                    "number": "3",
                                    "position": 3,
                                    "length": 210_000,
                                    "title": "Song",
                                    "recording": {
                                        "id": "11111111-1111-1111-1111-111111111111",
                                        "title": "Song"
                                    }
                                },
                                {
                                    "id": "66666666-6666-6666-6666-666666666666",
                                    "number": "4",
                                    "position": 4,
                                    "length": 180_000,
                                    "title": "Other",
                                    "recording": {
                                        "id": "77777777-7777-7777-7777-777777777777",
                                        "title": "Other"
                                    }
                                }
                            ]
                        }
                    ]
                }))
                .expect("release"),
            ),
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").expect("all"),
            true,
            &GenreConfig {
                use_genres: false,
                only_my_genres: false,
                max_genres: 5,
                min_genre_usage: 90,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        let value = |key: &str| {
            tags.iter().find(|(existing, _)| existing == key).map(|(_, value)| value.as_str())
        };
        // Picard: medium title -> discsubtitle (mbjson.py:109).
        assert_eq!(value("discsubtitle"), Some("Disc One"));
        // Total disc/track counts are emitted when present.
        assert_eq!(value("totaldiscs"), Some("2"));
        assert_eq!(value("disctotal"), Some("2"));
        assert_eq!(value("totaltracks"), Some("10"));
        assert_eq!(value("tracktotal"), Some("10"));

        // Picard 3.0.4 emits the release-track MBID as `musicbrainz_trackid`
        // (mbjson.py:814: `m.add_unique('musicbrainz_trackid', node['id'])`).
        // Plan R24/Task 10 also names this key as `musicbrainz_releasetrackid`;
        // both carry the same track.id value.
        assert_eq!(value("musicbrainz_trackid"), Some("44444444-4444-4444-4444-444444444444"));
        assert_eq!(
            value("musicbrainz_releasetrackid"),
            Some("44444444-4444-4444-4444-444444444444")
        );

        // Plan R24/Task 12 names `combinedlength`. Picard 3.0.4 vendor
        // mbjson.py defines per-track `m.length`/`~length` (mbjson.py:824,869)
        // but no `combinedlength` key. This code emits the sum of track lengths
        // on the matched medium (milliseconds), using the same `track.length`
        // field used by resolve.rs duration matching.
        assert_eq!(value("combinedlength"), Some("390000"));
    }

    /// Task 11: extended alias path must not drop keys that the payload carries.
    #[test]
    fn maximal_payload_yields_extended_alias_tags_when_selected() {
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "disambiguation": "live take"
            }))
            .expect("recording"),
            release: Some(
                serde_json::from_value(serde_json::json!({
                    "id": "22222222-2222-2222-2222-222222222222",
                    "title": "Album",
                    "status": "Official",
                    "status-id": "4e304316-386d-3409-af2e-78857eec5cfe",
                    "disambiguation": "special edition",
                    "country": "US",
                    "asin": "B000TEST",
                    "date": "1987-07-27",
                    "text-representation": { "language": "eng", "script": "Latn" },
                    "release-group": {
                        "id": "33333333-3333-3333-3333-333333333333",
                        "title": "Album RG",
                        "primary-type": "Album",
                        "primary-type-id": "f529b476-6e62-324f-b0aa-1f3e33d313fc",
                        "secondary-types": ["Compilation"],
                        "secondary-type-ids": ["dd2a21e1-0c00-3729-a7a0-de60b84eb5d1"],
                        "disambiguation": "rg comment",
                        "first-release-date": "1987-01-01"
                    }
                }))
                .expect("release"),
            ),
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").expect("all"),
            true,
            &GenreConfig {
                use_genres: false,
                only_my_genres: false,
                max_genres: 5,
                min_genre_usage: 90,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        let value = |key: &str| {
            tags.iter().find(|(existing, _)| existing == key).map(|(_, value)| value.as_str())
        };
        assert_eq!(value("script"), Some("Latn"), "script must survive alias/flatten path");
        assert_eq!(
            value("releaselanguage"),
            Some("eng"),
            "releaselanguage must survive alias/flatten path"
        );
        assert_eq!(
            value("releasestatus"),
            Some("Official"),
            "releasestatus must survive alias/flatten path"
        );
        // Picard combines primary+secondary types (mbjson.py:985: releasetype = primary + secondary).
        assert_eq!(
            value("releasetype"),
            Some("Album; Compilation"),
            "releasetype must survive alias/flatten path"
        );
    }

    #[test]
    fn build_ffmetadata_map_applies_genre_filter_min_usage_and_max() {
        let payload = genre_payload(
            &serde_json::json!([
                { "name": "rock", "count": 100 },
                { "name": "pop", "count": 95 },
                { "name": "jazz", "count": 80 },
                { "name": "seen live", "count": 100 }
            ]),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 1,
                min_genre_usage: 90,
                genres_filter: "-seen live".to_string(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Rock"]);
    }

    #[test]
    fn genre_filter_escapes_literal_metacharacters_and_keeps_glob_wildcards() {
        let (literal, _) = parse_genre_filter("+a(b)[c]\\d{2}^$\n+rock+roll\n+pop.lit");
        let literal_match = |name: &str| genre_name_matches(name, &literal, &[]);
        assert!(literal_match("a(b)[c]\\d{2}^$"));
        assert!(!literal_match("abc11"));
        assert!(literal_match("Rock+Roll"), "a literal '+' must stay literal");
        assert!(!literal_match("rockXroll"));
        assert!(literal_match("pop.lit"), "a literal '.' must stay literal");
        assert!(!literal_match("popXlit"));

        let (wildcards, _) = parse_genre_filter("+b?ues\n+rock*");
        let wildcard_match = |name: &str| genre_name_matches(name, &wildcards, &[]);
        assert!(wildcard_match("blues"), "'?' must match one character");
        assert!(!wildcard_match("bues"));
        assert!(wildcard_match("rockabilly"), "'*' must match any suffix");
    }

    #[test]
    fn build_ffmetadata_map_omits_genres_when_max_genres_is_zero() {
        let payload = genre_payload(
            &serde_json::json!([{ "name": "rock", "count": 10 }]),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 0,
                min_genre_usage: 90,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert_eq!(genre_values(&tags), Vec::<&str>::new());
    }

    #[test]
    fn build_ffmetadata_map_deduplicates_genre_case_before_limit() {
        let payload = genre_payload(
            &serde_json::json!([
                { "name": "rock", "count": 100 },
                { "name": "Rock", "count": 90 },
                { "name": "jazz", "count": 60 }
            ]),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 2,
                min_genre_usage: 30,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert_eq!(
            genre_values(&tags),
            vec!["Jazz", "Rock"],
            "case variants must share one slot before the limit is applied",
        );
    }

    #[test]
    fn build_ffmetadata_map_only_my_genres_uses_selected_user_source() {
        let payload = genre_payload(
            &serde_json::json!([{ "name": "public", "count": 100 }]),
            vec![("my-genre".to_string(), 7)],
            vec![("my-tag".to_string(), 3)],
            vec![("release-genre".to_string(), 4)],
            vec![("release-tag".to_string(), 2)],
        );
        let genre_cfg = |folksonomy_tags: bool| GenreConfig {
            use_genres: true,
            only_my_genres: true,
            max_genres: 5,
            min_genre_usage: 90,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: false,
            standalone_artist_genres: true,
            folksonomy_tags,
        };

        let genre_tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &genre_cfg(false),
        )
        .expect("genre source tags");
        assert_eq!(
            genre_values(&genre_tags),
            vec!["My-Genre", "Release-Genre"],
            "only_my_genres with folksonomy_tags=false should use user genres",
        );

        let folksonomy_tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &genre_cfg(true),
        )
        .expect("folksonomy source tags");
        assert_eq!(
            genre_values(&folksonomy_tags),
            vec!["My-Tag", "Release-Tag"],
            "only_my_genres with folksonomy_tags=true should use user tags as folksonomy",
        );
    }

    #[test]
    fn release_group_genres_contribute_to_genre_merge() {
        let mut recording: serde_json::Value = serde_json::from_str(
            r#"{"id":"11111111-1111-1111-1111-111111111111","title":"Song","genres":[]}"#,
        )
        .expect("recording json");
        recording["genres"] = serde_json::json!([]);
        let release: serde_json::Value = serde_json::from_str(
            r#"{
                "id":"22222222-2222-2222-2222-222222222222",
                "title":"Album",
                "status":"Official",
                "genres":[],
                "release-group":{
                    "id":"33333333-3333-3333-3333-333333333333",
                    "primary-type":"Album",
                    "genres":[{"name":"ambient","count":5},{"name":"drone","count":4}]
                }
            }"#,
        )
        .expect("release json");
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(recording).expect("recording"),
            release: Some(serde_json::from_value(release).expect("release")),
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 5,
                min_genre_usage: 0,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Ambient", "Drone"]);
    }

    #[test]
    fn titlecase_genre_matches_picard_examples() {
        assert_eq!(super::titlecase_genre("EBM"), "EBM");
        assert_eq!(super::titlecase_genre("Rock'n'roll"), "Rock'n'roll");
        assert_eq!(super::titlecase_genre("children's music"), "Children's Music");
        // I26: multi-char uppercase tokens are preserved by Picard's titlecase
        // (picard/util/__init__.py titlecase: inner-word chars pass through
        // unchanged unless at a word boundary).
        assert_eq!(super::titlecase_genre("DJ mix"), "DJ Mix");
        assert_eq!(super::titlecase_genre("MC hammer"), "MC Hammer");
    }

    #[test]
    fn post_titlecase_dedup_removed_yields_cap_when_counts_distinct() {
        // Pre-titlecase counting keys by lowercase name, so case-only variants
        // never become separate post-titlecase outputs. This guard asserts that
        // distinct keyed genres survive titlecasing/sort without post-titlecase
        // dedup collapsing them below the cap, and pins exact output.
        let payload = genre_payload(
            &serde_json::json!([
                { "name": "US hip hop", "count": 10 },
                { "name": "US hip-hop", "count": 9 },
                { "name": "drum and bass", "count": 8 }
            ]),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 3,
                min_genre_usage: 0,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Drum And Bass", "US Hip Hop", "US Hip-Hop"],);
    }

    #[test]
    fn min_genre_usage_zero_keeps_every_nonzero_genre() {
        let payload = genre_payload(
            &serde_json::json!([
                { "name": "rock", "count": 100 },
                { "name": "ambient", "count": 1 }
            ]),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 100,
                min_genre_usage: 0,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Ambient", "Rock"]);
    }

    #[test]
    fn max_genres_caps_output_at_100() {
        let genres: Vec<serde_json::Value> = (0..120)
            .map(|i| serde_json::json!({"name": format!("genre {i:03}"), "count": 120 - i}))
            .collect();
        let payload =
            genre_payload(&serde_json::Value::Array(genres), vec![], vec![], vec![], vec![]);
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: 100,
                min_genre_usage: 0,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        let values = genre_values(&tags);
        assert_eq!(values.len(), 100, "cap must apply to value count");
        let expected: Vec<String> = (0..100).map(|i| format!("Genre {i:03}")).collect();
        assert_eq!(
            values, expected,
            "cap must keep the top 100 genre values, not just truncate by length"
        );
    }

    #[test]
    fn total_ffmetadata_entries_are_bounded_by_ceiling() {
        let genres: Vec<serde_json::Value> = (0..2_000)
            .map(|i| serde_json::json!({"name": format!("genre {i:04}"), "count": 2_000 - i}))
            .collect();
        let payload =
            genre_payload(&serde_json::Value::Array(genres), vec![], vec![], vec![], vec![]);
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: true,
                only_my_genres: false,
                max_genres: usize::MAX,
                min_genre_usage: 0,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert!(
            tags.len() <= crate::builtins::media_tagger::MAX_FLATTENED_METADATA_ENTRIES,
            "total ffmetadata entries must be bounded, got {}",
            tags.len()
        );
        assert!(
            genre_values(&tags).len() > 100,
            "unlimited should emit more than 100 genres when room exists"
        );
    }

    #[test]
    fn musicbrainz_trackid_uses_track_mbid_distinct_from_recording() {
        let recording: serde_json::Value =
            serde_json::from_str(r#"{"id":"11111111-1111-1111-1111-111111111111","title":"Song"}"#)
                .expect("recording json");
        let release: serde_json::Value = serde_json::from_str(
            r#"{
                "id":"22222222-2222-2222-2222-222222222222",
                "title":"Album",
                "status":"Official",
                "media":[{
                    "id":"44444444-4444-4444-4444-444444444444",
                    "position":1,
                    "track-count":1,
                    "tracks":[{
                        "id":"33333333-3333-3333-3333-333333333333",
                        "number":"1",
                        "position":1,
                        "title":"Song",
                        "recording":{"id":"11111111-1111-1111-1111-111111111111","title":"Song"}
                    }]
                }]
            }"#,
        )
        .expect("release json");
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(recording).expect("recording"),
            release: Some(serde_json::from_value(release).expect("release")),
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &GenreConfig {
                use_genres: false,
                only_my_genres: false,
                max_genres: 100,
                min_genre_usage: 0,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        let recording_id =
            tags.iter().find(|(k, _)| k == "musicbrainz_recordingid").map(|(_, v)| v.as_str());
        let track_id =
            tags.iter().find(|(k, _)| k == "musicbrainz_trackid").map(|(_, v)| v.as_str());
        assert_eq!(recording_id, Some("11111111-1111-1111-1111-111111111111"));
        assert_eq!(track_id, Some("33333333-3333-3333-3333-333333333333"));
        assert_ne!(recording_id, track_id);
    }

    #[test]
    fn enable_ratings_false_suppresses_rating_tag() {
        let payload = genre_payload(&serde_json::json!([]), vec![], vec![], vec![], vec![]);
        let mut payload = payload;
        payload.recording_user_data.user_rating = Some(4);
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            false,
            &GenreConfig {
                use_genres: false,
                only_my_genres: false,
                max_genres: 100,
                min_genre_usage: 0,
                genres_filter: String::new(),
                join_genres: String::new(),
                artists_genres: false,
                folksonomy_tags: false,
                standalone_artist_genres: true,
            },
        )
        .expect("tags");
        assert!(tags.iter().all(|(k, _)| k != "~rating"), "rating must be suppressed: {tags:?}");
    }

    #[test]
    fn artists_genres_fills_only_when_track_album_release_group_are_empty() {
        let base = serde_json::json!({
            "id": "11111111-1111-1111-1111-111111111111",
            "title": "Song",
            "artist-credit": [{
                "name": "Artist",
                "artist": {
                    "id": "22222222-2222-2222-2222-222222222222",
                    "name": "Artist",
                    "sort-name": "Artist",
                    "genres": [{"name": "electronic", "count": 5}]
                }
            }]
        });
        let make_payload = |recording_genres: serde_json::Value| {
            let mut rec = base.clone();
            rec["genres"] = recording_genres;
            MusicBrainzPayload {
                recording: serde_json::from_value(rec).expect("recording"),
                release: None,
                recording_user_data: MusicBrainzUserData::default(),
                release_user_data: MusicBrainzUserData::default(),
            }
        };

        let empty_payload = make_payload(serde_json::json!([]));
        let cfg = GenreConfig {
            use_genres: true,
            only_my_genres: false,
            max_genres: 5,
            min_genre_usage: 0,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: true,
            folksonomy_tags: false,
            standalone_artist_genres: true,
        };
        let tags =
            build_ffmetadata_map(&empty_payload, &WriteTags::parse("all").unwrap(), true, &cfg)
                .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Electronic"]);

        let disabled = GenreConfig { artists_genres: false, ..cfg.clone() };
        let tags = build_ffmetadata_map(
            &empty_payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &disabled,
        )
        .expect("tags");
        assert_eq!(genre_values(&tags), [] as [&str; 0]);

        let non_empty_payload = make_payload(serde_json::json!([{"name":"rock","count":10}]));
        let tags =
            build_ffmetadata_map(&non_empty_payload, &WriteTags::parse("all").unwrap(), true, &cfg)
                .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Rock"]);
    }

    /// A user genre is not an entity source. Picard's gate counts only track,
    /// album, and release-group genres (`track.py` `_merge_folksonomy_tags`),
    /// so a user genre must not suppress the artist-genre fallback.
    #[test]
    fn user_genres_do_not_suppress_artist_genre_fallback() {
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "genres": [],
                "artist-credit": [{
                    "name": "Artist",
                    "artist": {
                        "id": "22222222-2222-2222-2222-222222222222",
                        "name": "Artist",
                        "sort-name": "Artist",
                        "genres": [{"name": "electronic", "count": 5}]
                    }
                }]
            }))
            .expect("recording"),
            release: None,
            recording_user_data: MusicBrainzUserData {
                user_genres: vec![("user genre".to_string(), 1)],
                user_tags: vec![],
                user_rating: None,
                user_collections: vec![],
            },
            release_user_data: MusicBrainzUserData::default(),
        };
        let cfg = GenreConfig {
            use_genres: true,
            only_my_genres: false,
            max_genres: 5,
            min_genre_usage: 0,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: true,
            standalone_artist_genres: true,
            folksonomy_tags: false,
        };
        let tags = build_ffmetadata_map(&payload, &WriteTags::parse("all").unwrap(), true, &cfg)
            .expect("tags");
        assert_eq!(
            genre_values(&tags),
            vec!["Electronic", "User Genre"],
            "the user genre must merge with, not suppress, the artist fallback"
        );
    }

    /// The standalone-recording fallback is a documented mediapm divergence:
    /// it defaults on (store more) and can be disabled for Picard-exact output.
    #[test]
    fn standalone_artist_genres_option_controls_release_less_fallback() {
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "genres": [],
                "artist-credit": [{
                    "name": "Artist",
                    "artist": {
                        "id": "22222222-2222-2222-2222-222222222222",
                        "name": "Artist",
                        "sort-name": "Artist",
                        "genres": [{"name": "electronic", "count": 5}]
                    }
                }]
            }))
            .expect("recording"),
            release: None,
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let keep = GenreConfig {
            use_genres: true,
            only_my_genres: false,
            max_genres: 5,
            min_genre_usage: 0,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: true,
            standalone_artist_genres: true,
            folksonomy_tags: false,
        };
        let tags = build_ffmetadata_map(&payload, &WriteTags::parse("all").unwrap(), true, &keep)
            .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Electronic"], "default keeps the fallback");

        let suppress = GenreConfig { standalone_artist_genres: false, ..keep };
        let tags =
            build_ffmetadata_map(&payload, &WriteTags::parse("all").unwrap(), true, &suppress)
                .expect("tags");
        assert_eq!(
            genre_values(&tags),
            [] as [&str; 0],
            "disabling the option matches Picard: no release means no artist fallback"
        );
    }

    /// I22: artists_genres fallback chain must be Picard-exact:
    /// VA album artist -> track artists; non-VA album -> album artists.
    /// Source: Picard `track.py` `_merge_folksonomy_tags` uses
    /// `VARIOUS_ARTISTS_ID = '89ad4ac3-39f7-470e-963a-56509c546377'`
    /// (`picard/const/__init__.py`).
    #[test]
    fn artists_genres_fallback_chain_va_uses_track_artists_album_artist_case_uses_album_artists() {
        let va_id = "89ad4ac3-39f7-470e-963a-56509c546377";
        let cfg = GenreConfig {
            use_genres: true,
            only_my_genres: false,
            max_genres: 5,
            min_genre_usage: 0,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: true,
            folksonomy_tags: false,
            standalone_artist_genres: true,
        };

        // VA case: album artist is Various Artists; fallback must use track artists only.
        let va_payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Track",
                "artist-credit": [{
                    "name": "Track Artist",
                    "artist": {
                        "id": "22222222-2222-2222-2222-222222222222",
                        "name": "Track Artist",
                        "sort-name": "Track Artist",
                        "genres": [{"name": "electronic", "count": 5}]
                    }
                }]
            }))
            .expect("recording"),
            release: Some(
                serde_json::from_value(serde_json::json!({
                    "id": "33333333-3333-3333-3333-333333333333",
                    "title": "Compilation",
                    "artist-credit": [{
                        "name": "Various Artists",
                        "artist": {
                            "id": va_id,
                            "name": "Various Artists",
                            "sort-name": "Various Artists",
                            "genres": [{"name": "classical", "count": 10}]
                        }
                    }]
                }))
                .expect("release"),
            ),
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let tags = build_ffmetadata_map(&va_payload, &WriteTags::parse("all").unwrap(), true, &cfg)
            .expect("tags");
        assert_eq!(
            genre_values(&tags),
            vec!["Electronic"],
            "VA album-artist case must fall back to track artists only"
        );

        // Album-artist case (non-VA): fallback must use album artists only.
        let album_artist_payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Track",
                "artist-credit": [{
                    "name": "Track Artist",
                    "artist": {
                        "id": "22222222-2222-2222-2222-222222222222",
                        "name": "Track Artist",
                        "sort-name": "Track Artist",
                        "genres": [{"name": "electronic", "count": 5}]
                    }
                }]
            }))
            .expect("recording"),
            release: Some(
                serde_json::from_value(serde_json::json!({
                    "id": "33333333-3333-3333-3333-333333333333",
                    "title": "Album",
                    "artist-credit": [{
                        "name": "Album Artist",
                        "artist": {
                            "id": "44444444-4444-4444-4444-444444444444",
                            "name": "Album Artist",
                            "sort-name": "Album Artist",
                            "genres": [{"name": "classical", "count": 10}]
                        }
                    }]
                }))
                .expect("release"),
            ),
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let tags = build_ffmetadata_map(
            &album_artist_payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &cfg,
        )
        .expect("tags");
        assert_eq!(
            genre_values(&tags),
            vec!["Classical"],
            "non-VA album-artist case must fall back to album artists only"
        );
    }

    #[test]
    fn folksonomy_tags_switches_genre_source() {
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "genres": [{"name": "rock", "count": 10}],
                "tags": [{"name": "indie", "count": 10}]
            }))
            .expect("recording"),
            release: None,
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };

        let folksonomy = GenreConfig {
            use_genres: true,
            only_my_genres: false,
            max_genres: 5,
            min_genre_usage: 0,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: false,
            folksonomy_tags: true,
            standalone_artist_genres: true,
        };
        let tags =
            build_ffmetadata_map(&payload, &WriteTags::parse("all").unwrap(), true, &folksonomy)
                .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Indie"]);

        let genres = GenreConfig { folksonomy_tags: false, ..folksonomy };
        let tags = build_ffmetadata_map(&payload, &WriteTags::parse("all").unwrap(), true, &genres)
            .expect("tags");
        assert_eq!(genre_values(&tags), vec!["Rock"]);
    }

    #[test]
    fn track_ars_adds_track_relations_to_includes() {
        let shape = MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: true,
            endpoint: "https://musicbrainz.org/ws/2".to_string(),
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let recording_inc = recording_includes(&shape);
        assert!(recording_inc.contains(&"artist-rels"), "recording inc: {recording_inc:?}");
        assert!(recording_inc.contains(&"recording-rels"), "recording inc: {recording_inc:?}");
        assert!(recording_inc.contains(&"work-rels"), "recording inc: {recording_inc:?}");

        let release_inc = release_includes(&shape);
        assert!(release_inc.contains(&"recording-level-rels"), "release inc: {release_inc:?}");
        assert!(release_inc.contains(&"work-level-rels"), "release inc: {release_inc:?}");

        let no_track = MusicBrainzFetchShape { track_ars: false, ..shape };
        let recording_inc = recording_includes(&no_track);
        assert!(!recording_inc.contains(&"artist-rels"));
        assert!(!recording_inc.contains(&"recording-rels"));
        assert!(!recording_inc.contains(&"work-rels"));
    }

    /// I24: `work-level-rels` must not be fetched twice when both
    /// `include_extended_tags` and `track_ars` are enabled.
    #[test]
    fn recording_includes_dedupes_work_level_rels() {
        let shape = MusicBrainzFetchShape {
            include_extended_tags: true,
            release_ars: false,
            track_ars: true,
            endpoint: "https://musicbrainz.org/ws/2".to_string(),
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let recording_inc = recording_includes(&shape);
        let count = recording_inc.iter().filter(|inc| **inc == "work-level-rels").count();
        assert_eq!(count, 1, "work-level-rels must appear once; got {recording_inc:?}");
    }

    /// I25: `recording-level-rels` is only needed for track/release relation
    /// mapping, not for extended-tag flattening alone.
    #[test]
    fn release_includes_omits_recording_level_rels_for_extended_tags_only() {
        let shape = MusicBrainzFetchShape {
            include_extended_tags: true,
            release_ars: false,
            track_ars: false,
            endpoint: "https://musicbrainz.org/ws/2".to_string(),
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let release_inc = release_includes(&shape);
        assert!(
            !release_inc.contains(&"recording-level-rels"),
            "include_extended_tags alone must not over-fetch recording-level-rels; got {release_inc:?}"
        );
    }

    /// `recording-level-rels` is a recording-level include: Picard adds it only
    /// inside its `track_ars` block, never for release relations alone
    /// (scripts/picard-parity/vendor/picard/album.py:969-975).
    #[test]
    fn release_includes_requests_recording_level_rels_only_for_track_ars() {
        let base = MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: false,
            endpoint: "https://musicbrainz.org/ws/2".to_string(),
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let release_only =
            release_includes(&MusicBrainzFetchShape { release_ars: true, ..base.clone() });
        assert!(
            !release_only.contains(&"recording-level-rels"),
            "release_ars alone must not fetch recording-level-rels; got {release_only:?}"
        );

        let track = release_includes(&MusicBrainzFetchShape { track_ars: true, ..base });
        let count = track.iter().filter(|inc| **inc == "recording-level-rels").count();
        assert_eq!(
            count, 1,
            "track_ars must request recording-level-rels exactly once; got {track:?}"
        );
    }

    /// MusicBrainz ws/2 rejects `cover-art-archive` as a release inc parameter
    /// (400 Bad Request), so it must never be requested as a release inc even
    /// when cover art is selected.
    #[test]
    fn release_includes_never_requests_cover_art_archive_inc() {
        let base = MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: false,
            endpoint: "https://musicbrainz.org/ws/2".to_string(),
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let without = release_includes(&base);
        assert!(
            !without.contains(&"cover-art-archive"),
            "cover-art-archive must not be requested as a release inc; got {without:?}"
        );

        let with =
            release_includes(&MusicBrainzFetchShape { include_cover_art_archive: true, ..base });
        assert!(
            !with.contains(&"cover-art-archive"),
            "cover-art-archive is not a valid MusicBrainz release inc (MB returns 400); got {with:?}"
        );
    }

    /// Task 12 (R24): work-rels/recording-level-rels/work-level-rels must be
    /// conditional on the corresponding tag set being selected.
    #[test]
    fn work_detail_includes_are_conditional_on_selected_tag_set() {
        let base = MusicBrainzFetchShape {
            include_extended_tags: false,
            release_ars: false,
            track_ars: false,
            endpoint: "https://musicbrainz.org/ws/2".to_string(),
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
            use_genres: false,
            only_my_genres: false,
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let recording = recording_includes(&base);
        assert!(
            !recording.contains(&"work-rels"),
            "work-rels must not be requested unconditionally; got {recording:?}"
        );
        assert!(
            !recording.contains(&"work-level-rels"),
            "work-level-rels must not be requested unconditionally; got {recording:?}"
        );
        let release = release_includes(&base);
        assert!(
            !release.contains(&"work-rels"),
            "release work-rels must not be requested unconditionally; got {release:?}"
        );
        assert!(
            !release.contains(&"work-level-rels"),
            "release work-level-rels must not be requested unconditionally; got {release:?}"
        );
        assert!(
            !release.contains(&"recording-level-rels"),
            "recording-level-rels must not be requested unconditionally; got {release:?}"
        );

        let selected = MusicBrainzFetchShape { include_work_details: true, ..base };
        let recording = recording_includes(&selected);
        assert!(
            recording.contains(&"work-rels"),
            "work-rels missing when work tags selected; got {recording:?}"
        );
        assert!(
            recording.contains(&"work-level-rels"),
            "work-level-rels missing when work tags selected; got {recording:?}"
        );
        let release = release_includes(&selected);
        assert!(
            release.contains(&"work-rels"),
            "release work-rels missing when work tags selected; got {release:?}"
        );
        assert!(
            release.contains(&"work-level-rels"),
            "release work-level-rels missing when work tags selected; got {release:?}"
        );
        assert!(
            release.contains(&"recording-level-rels"),
            "release recording-level-rels missing when work tags selected; got {release:?}"
        );
    }

    /// Task 12 (R24): work detail tags map when data is present and selected.
    #[test]
    fn build_ffmetadata_map_emits_work_detail_tags_when_selected() {
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "relations": [{
                    "type": "performance",
                    "type-id": "a3005666-a872-32c3-ad06-98af558e99b0",
                    "direction": "forward",
                    "work": {
                        "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                        "title": "Work Title",
                        "languages": ["eng", "fra"],
                        "iswcs": ["T-123.456.789-0"],
                        "disambiguation": "live version",
                        "relations": [{
                            "type": "writer",
                            "type-id": "a255bca1-b157-4518-9108-7b147dc3fc68",
                            "direction": "backward",
                            "artist": {
                                "id": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
                                "name": "Writer Person",
                                "sort-name": "Person, Writer"
                            }
                        }]
                    }
                }]
            }))
            .expect("recording with work relation"),
            release: None,
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let cfg = GenreConfig {
            use_genres: false,
            only_my_genres: false,
            max_genres: 5,
            min_genre_usage: 0,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: false,
            folksonomy_tags: false,
            standalone_artist_genres: true,
        };

        let tags = build_ffmetadata_map(&payload, &WriteTags::parse("all").unwrap(), true, &cfg)
            .expect("tags");
        let values = |name: &str| {
            tags.iter()
                .filter(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(values("musicbrainz_workid"), vec!["aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"]);
        assert_eq!(values("work"), vec!["Work Title"]);
        assert_eq!(values("language"), vec!["eng", "fra"]);
        assert_eq!(values("~iswc"), vec!["T-123.456.789-0"]);
        assert_eq!(values("~workcomment"), vec!["live version"]);
        assert!(
            tags.iter().any(|(k, v)| k == "writer" && v == "Writer Person"),
            "writer from work-level relation must be emitted; got {tags:?}"
        );

        // Selection off: work keys must not be emitted.
        let no_work = build_ffmetadata_map(
            &payload,
            &WriteTags::parse(
                "all,-musicbrainz_workid,-work,-language,-~iswc,-~workcomment,-writer",
            )
            .unwrap(),
            true,
            &cfg,
        )
        .expect("tags");
        assert!(
            no_work.iter().all(|(k, _)| {
                !matches!(
                    k.as_str(),
                    "musicbrainz_workid"
                        | "work"
                        | "language"
                        | "~iswc"
                        | "~workcomment"
                        | "writer"
                )
            }),
            "deselected work keys must not be emitted; got {no_work:?}"
        );
    }

    #[test]
    fn picard_option_defaults_are_true() {
        const _: () = {
            assert!(super::super::DEFAULT_TRACK_ARS);
            assert!(super::super::DEFAULT_ARTISTS_GENRES);
            assert!(super::super::DEFAULT_FOLKSONOMY_TAGS);
        };
    }

    /// Guards the touched tag keys and both `inc` sets against vendor Picard.
    ///
    /// The Python driver executes Picard's own source for the same fixture and
    /// configuration; this test builds mediapm's mapping from the same input
    /// and compares canonical key/value lists, with the joined `; ` fields
    /// split into their values on this side.
    #[expect(
        clippy::too_many_lines,
        reason = "one parity test builds the fixture, mapping, and inc shape before comparing them"
    )]
    #[test]
    fn picard_parity_matches_touched_tags_and_inc_sets() {
        use std::collections::BTreeSet;
        use std::fs;
        use std::path::Path;

        use mediapm_test_support::run_picard_parity_gate;

        let contract = run_picard_parity_gate().expect("vendor Picard parity driver");
        let fixtures =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/picard-parity/fixtures");
        let config: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(fixtures.join("config.json")).expect("read config fixture"),
        )
        .expect("parse config fixture");
        let node: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(fixtures.join("mb_node.json")).expect("read MB fixture"),
        )
        .expect("parse MB fixture");

        let bool_flag = |name: &str| {
            config
                .get(name)
                .and_then(serde_json::Value::as_bool)
                .unwrap_or_else(|| panic!("config fixture needs boolean {name}"))
        };
        let str_flag = |name: &str| {
            config
                .get(name)
                .and_then(serde_json::Value::as_str)
                .unwrap_or_else(|| panic!("config fixture needs string {name}"))
        };
        let number_flag = |name: &str| {
            config
                .get(name)
                .and_then(serde_json::Value::as_u64)
                .unwrap_or_else(|| panic!("config fixture needs number {name}"))
        };

        let recording: Recording =
            serde_json::from_value(node["recording"].clone()).expect("recording entity");
        let release: Release =
            serde_json::from_value(node["release"].clone()).expect("release entity");
        let payload = MusicBrainzPayload {
            recording,
            release: Some(release),
            recording_user_data: extract_user_data(&node["recording"]),
            release_user_data: extract_user_data(&node["release"]),
        };
        let genre_config = GenreConfig {
            use_genres: bool_flag("use_genres"),
            only_my_genres: bool_flag("only_my_genres"),
            max_genres: usize::try_from(number_flag("max_genres")).expect("max genres"),
            min_genre_usage: u8::try_from(number_flag("min_genre_usage")).expect("min usage"),
            genres_filter: str_flag("genres_filter").to_owned(),
            join_genres: str_flag("join_genres").to_owned(),
            artists_genres: config
                .get("artists_genres")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            // The parity fixture is Picard's own option set, which has no
            // standalone-recording fallback; keep mediapm's extra fallback off
            // so the comparison stays Picard-exact.
            standalone_artist_genres: false,
            folksonomy_tags: config
                .get("folksonomy_tags")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
        };
        let write_tags = WriteTags::parse("all").expect("all tags");
        let tags =
            build_ffmetadata_map(&payload, &write_tags, bool_flag("enable_ratings"), &genre_config)
                .expect("tags");

        let mut actual_tags: Vec<Vec<String>> = Vec::new();
        for key in ["genre", "~usertags", "~rating", "musicbrainz_collectionid"] {
            let values: Vec<String> = tags
                .iter()
                .filter(|(tag_key, _)| tag_key == key)
                .flat_map(|(_, value)| {
                    if key == "~usertags" || key == "musicbrainz_collectionid" {
                        value.split("; ").map(str::to_owned).collect::<Vec<_>>()
                    } else {
                        vec![value.clone()]
                    }
                })
                .collect();
            if !values.is_empty() {
                actual_tags.push(std::iter::once(key.to_owned()).chain(values).collect());
            }
        }
        actual_tags.sort();
        let expected_tags: Vec<Vec<String>> = contract
            .tags
            .iter()
            .map(|tag| std::iter::once(tag.key.clone()).chain(tag.values.iter().cloned()).collect())
            .collect();
        assert_eq!(actual_tags, expected_tags, "touched tag keys and values differ");

        let shape = MusicBrainzFetchShape {
            // Parity fixture requests no extended annotation/alias tags; write_tags is "all" above.
            include_extended_tags: false,
            release_ars: bool_flag("release_ars"),
            track_ars: config
                .get("track_ars")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            endpoint: "https://musicbrainz.org/ws/2/".to_owned(),
            include_user_genres: bool_flag("enable_user_genres")
                || (genre_config.use_genres && genre_config.only_my_genres),
            include_user_ratings: bool_flag("enable_ratings"),
            include_user_collections: bool_flag("enable_user_collections"),
            include_user_tags: bool_flag("enable_user_tags")
                || (genre_config.use_genres && genre_config.only_my_genres),
            use_genres: genre_config.use_genres,
            only_my_genres: genre_config.only_my_genres,
            // Keep parity oracle scoped to its existing inc contract tokens.
            include_cover_art_archive: false,
            include_work_details: false,
        };
        let allowed: BTreeSet<String> = config["inc_contract_tokens"]
            .as_array()
            .expect("inc token list")
            .iter()
            .map(|token| token.as_str().expect("inc token").to_owned())
            .collect();
        assert_eq!(contract.inc.len(), 2, "both entity inc sets must be present");
        for entry in &contract.inc {
            let tokens = match entry.entity.as_str() {
                "recording" => recording_includes(&shape),
                "release" => release_includes(&shape),
                other => panic!("unknown inc entity {other}"),
            };
            let mut actual: Vec<String> = tokens
                .into_iter()
                .filter(|token| allowed.contains(*token))
                .map(str::to_owned)
                .collect();
            actual.sort();
            actual.dedup();
            assert_eq!(actual, entry.values, "{} inc set differs", entry.entity);
        }
    }

    /// I23: when track_ars (recording-level relations) are present in the
    /// payload, relation tags must be observable in ffmetadata output.
    #[test]
    fn track_ars_relation_tags_are_emitted_as_observable_ffmetadata_entries() {
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "relations": [{
                    "type": "composer",
                    "type-id": "d59d99ea-23d4-4a80-b066-edca32ee158f",
                    "direction": "backward",
                    "artist": {
                        "id": "22222222-2222-2222-2222-222222222222",
                        "name": "Composer Person",
                        "sort-name": "Person, Composer"
                    }
                }]
            }))
            .expect("recording with composer relation"),
            release: None,
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let cfg = GenreConfig {
            use_genres: false,
            only_my_genres: false,
            max_genres: 5,
            min_genre_usage: 0,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: false,
            folksonomy_tags: false,
            standalone_artist_genres: true,
        };
        let tags = build_ffmetadata_map(&payload, &WriteTags::parse("all").unwrap(), true, &cfg)
            .expect("tags");
        assert!(
            tags.iter().any(|(k, v)| k == "composer" && v == "Composer Person"),
            "track_ars relation composer tag must be observable; got {tags:?}"
        );
    }

    /// The same composer arriving as a recording relation and as a work
    /// relation keeps the recording-level entry first: `insert_relation_tags`
    /// must run before `insert_work_tags`.
    ///
    /// The two relations carry different artist names on purpose. An identical
    /// pair would be collapsed by `push_unique_tag` whatever the order, making
    /// the assertion unable to fail; distinct names make emission order
    /// observable.
    #[test]
    fn relation_tags_are_inserted_before_work_tags() {
        let composer = serde_json::json!({
            "type": "composer",
            "type-id": "d59d99ea-23d4-4a80-b066-edca32ee158f",
            "direction": "backward",
            "artist": {
                "id": "22222222-2222-2222-2222-222222222222",
                "name": "Composer Person",
                "sort-name": "Person, Composer"
            }
        });
        // A different name from the work relation, so the count and the value
        // tell the two orders apart: with the recording relation first the
        // surviving value is `Composer Person`, and a reversed order would keep
        // `Work Composer`.
        let work_composer = serde_json::json!({
            "type": "composer",
            "type-id": "d59d99ea-23d4-4a80-b066-edca32ee158f",
            "direction": "backward",
            "artist": {
                "id": "33333333-3333-3333-3333-333333333333",
                "name": "Work Composer",
                "sort-name": "Composer, Work"
            }
        });
        let payload = MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "relations": [
                    composer,
                    {
                        "type": "performance",
                        "type-id": "a3005666-a872-32c3-ad06-98af558e99b0",
                        "direction": "forward",
                        "work": {
                            "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                            "title": "Work Title",
                            "relations": [work_composer]
                        }
                    }
                ]
            }))
            .expect("recording with recording and work composer relations"),
            release: None,
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        };
        let cfg = GenreConfig {
            use_genres: false,
            only_my_genres: false,
            max_genres: 5,
            min_genre_usage: 0,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: false,
            folksonomy_tags: false,
            standalone_artist_genres: true,
        };
        let tags = build_ffmetadata_map(&payload, &WriteTags::parse("all").unwrap(), true, &cfg)
            .expect("tags");
        let position = |key: &str, value: &str| {
            tags.iter()
                .position(|(tag_key, tag_value)| tag_key == key && tag_value == value)
                .unwrap_or_else(|| panic!("missing {key}={value}; got {tags:?}"))
        };
        let composer_values: Vec<&str> = tags
            .iter()
            .filter(|(key, _)| key == "composer")
            .map(|(_, value)| value.as_str())
            .collect();
        assert_eq!(
            composer_values,
            ["Composer Person", "Work Composer"],
            "the recording relation must be emitted before the work relation: {tags:?}"
        );
        assert!(
            position("composer", "Composer Person")
                < position("musicbrainz_workid", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"),
            "insert_relation_tags must run before insert_work_tags; got {tags:?}"
        );
    }

    /// Adds the required relation `type-id` to every relation node so test JSON
    /// stays focused on the fields under test.
    fn with_relation_type_ids(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(with_relation_type_ids).collect())
            }
            serde_json::Value::Object(mut map) => {
                if map.contains_key("type") && !map.contains_key("type-id") {
                    map.insert(
                        "type-id".to_owned(),
                        serde_json::json!("00000000-0000-0000-0000-000000000000"),
                    );
                }
                serde_json::Value::Object(
                    map.into_iter()
                        .map(|(key, item)| (key, with_relation_type_ids(item)))
                        .collect(),
                )
            }
            other => other,
        }
    }

    /// Builds a minimal payload whose recording carries `relations`.
    fn payload_with_recording_relations(relations: serde_json::Value) -> MusicBrainzPayload {
        MusicBrainzPayload {
            recording: serde_json::from_value(serde_json::json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "title": "Song",
                "relations": with_relation_type_ids(relations),
            }))
            .expect("recording with relations"),
            release: None,
            recording_user_data: MusicBrainzUserData::default(),
            release_user_data: MusicBrainzUserData::default(),
        }
    }

    fn plain_genre_config() -> GenreConfig {
        GenreConfig {
            use_genres: false,
            only_my_genres: false,
            max_genres: 5,
            min_genre_usage: 0,
            genres_filter: String::new(),
            join_genres: String::new(),
            artists_genres: false,
            folksonomy_tags: false,
            standalone_artist_genres: true,
        }
    }

    fn tag_values(tags: &[(String, String)], name: &str) -> Vec<String> {
        tags.iter().filter(|(key, _)| key == name).map(|(_, value)| value.clone()).collect()
    }

    fn artist_node(id: &str, name: &str, sort_name: &str) -> serde_json::Value {
        serde_json::json!({ "id": id, "name": name, "sort-name": sort_name })
    }

    /// Picard `_parse_attributes` (mbjson.py:188-210): prefix attributes lead,
    /// nouns are joined, and vocal/instrument default their blank noun.
    #[test]
    fn performer_relations_emit_picard_attribute_suffixed_keys() {
        let payload = payload_with_recording_relations(serde_json::json!([
            {
                "type": "performer",
                "direction": "backward",
                "attributes": ["guitar"],
                "artist": artist_node("a1", "Guitar Person", "Person, Guitar")
            },
            {
                "type": "performer",
                "direction": "backward",
                "attributes": ["guest", "piano"],
                "artist": artist_node("a2", "Piano Person", "Person, Piano")
            },
            {
                "type": "instrument",
                "direction": "backward",
                "artist": artist_node("a3", "Instrument Person", "Person, Instrument")
            },
            {
                "type": "vocal",
                "direction": "backward",
                "attributes": ["solo", "tenor"],
                "artist": artist_node("a4", "Vocal Person", "Person, Vocal")
            }
        ]));
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &plain_genre_config(),
        )
        .expect("tags");
        assert_eq!(tag_values(&tags, "performer:guitar"), ["Guitar Person"]);
        assert_eq!(tag_values(&tags, "performer:guest piano"), ["Piano Person"]);
        assert_eq!(tag_values(&tags, "performer:instruments"), ["Instrument Person"]);
        assert_eq!(tag_values(&tags, "performer:solo tenor"), ["Vocal Person"]);
    }

    /// Picard `_relations_to_metadata_target_type_artist` (mbjson.py:246-254)
    /// routes `mix-DJ` attributes starting with `medium` into
    /// `per_medium_metadata[N]`, which `album.py:763-765` merges only into
    /// medium N's tracks; attributes without a medium emit nothing.
    #[test]
    fn mix_dj_relation_with_medium_attribute_is_scoped_to_that_medium() {
        let mut payload = payload_with_recording_relations(serde_json::json!([
            {
                "type": "mix-DJ",
                "direction": "backward",
                "attributes": ["medium 1"],
                "artist": artist_node("a1", "DJ One", "One, DJ")
            },
            {
                "type": "mix-DJ",
                "direction": "backward",
                "attributes": ["medium 2"],
                "artist": artist_node("a2", "DJ Two", "Two, DJ")
            },
            {
                "type": "mix-DJ",
                "direction": "backward",
                "attributes": ["guest"],
                "artist": artist_node("a3", "Guest DJ", "DJ, Guest")
            }
        ]));
        payload.release = Some(
            serde_json::from_value(serde_json::json!({
                "id": "22222222-2222-2222-2222-222222222222",
                "title": "Album",
                "media": [
                    {
                        "id": "88888888-8888-8888-8888-888888888888",
                        "position": 1,
                        "track-count": 1,
                        "tracks": [{
                            "id": "44444444-4444-4444-4444-444444444444",
                            "number": "1",
                            "position": 1,
                            "title": "Other",
                            "recording": {
                                "id": "77777777-7777-7777-7777-777777777777",
                                "title": "Other"
                            }
                        }]
                    },
                    {
                        "id": "99999999-9999-9999-9999-999999999999",
                        "position": 2,
                        "track-count": 1,
                        "tracks": [{
                            "id": "55555555-5555-5555-5555-555555555555",
                            "number": "1",
                            "position": 1,
                            "title": "Song",
                            "recording": {
                                "id": "11111111-1111-1111-1111-111111111111",
                                "title": "Song"
                            }
                        }]
                    }
                ]
            }))
            .expect("release"),
        );
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &plain_genre_config(),
        )
        .expect("tags");
        assert_eq!(tag_values(&tags, "djmixer"), ["DJ Two"]);
    }

    /// Picard `_ARTIST_REL_TYPES` (mbjson.py:87) maps an unscoped `mix-DJ`
    /// relation to the global `djmixer` tag.
    #[test]
    fn mix_dj_relation_without_attributes_emits_global_djmixer() {
        let payload = payload_with_recording_relations(serde_json::json!([{
            "type": "mix-DJ",
            "direction": "backward",
            "artist": artist_node("a1", "DJ Person", "Person, DJ")
        }]));
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &plain_genre_config(),
        )
        .expect("tags");
        assert_eq!(tag_values(&tags, "djmixer"), ["DJ Person"]);
    }

    const TEST_RECORDING_ID: &str = "11111111-1111-1111-1111-111111111111";
    const OTHER_RECORDING_ID: &str = "77777777-7777-7777-7777-777777777777";

    /// Builds a release whose media are the given `(position, recording)`
    /// pairs; `None` omits that medium's tracklist entirely.
    fn release_with_media(media: &[(u32, Option<&str>)]) -> Release {
        let media_nodes: Vec<serde_json::Value> = media
            .iter()
            .map(|(position, track_recording)| match track_recording {
                Some(track_recording) => serde_json::json!({
                    "id": format!("88888888-8888-8888-8888-8888888888{position:02}"),
                    "position": position,
                    "track-count": 1,
                    "tracks": [{
                        "id": format!("44444444-4444-4444-4444-4444444444{position:02}"),
                        "number": "1",
                        "position": 1,
                        "title": "Song",
                        "recording": { "id": track_recording, "title": "Song" }
                    }]
                }),
                None => serde_json::json!({
                    "id": format!("88888888-8888-8888-8888-8888888888{position:02}"),
                    "position": position,
                    "track-count": 0,
                }),
            })
            .collect();
        serde_json::from_value(serde_json::json!({
            "id": "22222222-2222-2222-2222-222222222222",
            "title": "Album",
            "media": media_nodes,
        }))
        .expect("release")
    }

    /// One medium-scoped `mix-DJ` relation (`None` leaves it unscoped).
    fn mix_dj_relation(attribute: Option<&str>, name: &str) -> serde_json::Value {
        let mut relation = serde_json::json!({
            "type": "mix-DJ",
            "direction": "backward",
            "artist": artist_node("a1", name, "Sort Name"),
        });
        if let Some(attribute) = attribute {
            relation["attributes"] = serde_json::json!([attribute]);
        }
        relation
    }

    fn djmixer_for(relations: serde_json::Value, media: &[(u32, Option<&str>)]) -> Vec<String> {
        let mut payload = payload_with_recording_relations(relations);
        payload.release = Some(release_with_media(media));
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &plain_genre_config(),
        )
        .expect("tags");
        tag_values(&tags, "djmixer")
    }

    /// D-1: every medium of the recording contributes its attributed mix-DJ,
    /// not just the first medium the recording appears on.
    #[test]
    fn mix_dj_attributes_from_every_media_of_the_recording_are_kept() {
        let relations = serde_json::json!([
            mix_dj_relation(Some("medium 1"), "DJ One"),
            mix_dj_relation(Some("medium 2"), "DJ Two"),
        ]);
        let media = [(1, Some(TEST_RECORDING_ID)), (2, Some(TEST_RECORDING_ID))];
        assert_eq!(djmixer_for(relations, &media), ["DJ One", "DJ Two"]);
    }

    #[test]
    fn mix_dj_attribute_for_the_only_medium_keeps_only_that_dj() {
        let relations = serde_json::json!([
            mix_dj_relation(Some("medium 1"), "DJ One"),
            mix_dj_relation(Some("medium 2"), "DJ Two"),
        ]);
        let media = [(1, Some(TEST_RECORDING_ID))];
        assert_eq!(djmixer_for(relations, &media), ["DJ One"]);
    }

    #[test]
    fn mix_dj_attribute_naming_a_medium_without_the_recording_is_excluded() {
        let relations = serde_json::json!([
            mix_dj_relation(Some("medium 1"), "DJ One"),
            mix_dj_relation(Some("medium 2"), "DJ Two"),
        ]);
        let media = [(1, Some(OTHER_RECORDING_ID)), (2, Some(TEST_RECORDING_ID))];
        assert_eq!(djmixer_for(relations, &media), ["DJ Two"]);
    }

    /// A medium without tracks is skipped, not treated as the end of the scan.
    #[test]
    fn a_medium_without_tracks_does_not_empty_the_medium_set() {
        let relations = serde_json::json!([mix_dj_relation(Some("medium 2"), "DJ Two")]);
        let media = [(1, None), (2, Some(TEST_RECORDING_ID))];
        assert_eq!(djmixer_for(relations, &media), ["DJ Two"]);
    }

    /// D-2: a medium-scoped mix-DJ hanging off the recording still counts.
    #[test]
    fn recording_level_mix_dj_with_a_medium_attribute_is_kept() {
        let relations = serde_json::json!([mix_dj_relation(Some("medium 1"), "DJ One")]);
        let media = [(1, Some(TEST_RECORDING_ID))];
        assert_eq!(djmixer_for(relations, &media), ["DJ One"]);
    }

    #[test]
    fn the_same_mix_dj_attributed_to_two_media_is_emitted_once() {
        let relations = serde_json::json!([
            mix_dj_relation(Some("medium 1"), "DJ Same"),
            mix_dj_relation(Some("medium 2"), "DJ Same"),
        ]);
        let media = [(1, Some(TEST_RECORDING_ID)), (2, Some(TEST_RECORDING_ID))];
        assert_eq!(djmixer_for(relations, &media), ["DJ Same"]);
    }

    #[test]
    fn composer_relation_emits_sort_name_and_composer_id() {
        let payload = payload_with_recording_relations(serde_json::json!([{
            "type": "composer",
            "direction": "backward",
            "artist": artist_node("c0ffee00-0000-0000-0000-000000000000", "Composer Person", "Person, Composer")
        }]));
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &plain_genre_config(),
        )
        .expect("tags");
        assert_eq!(tag_values(&tags, "composer"), ["Composer Person"]);
        assert_eq!(tag_values(&tags, "composersort"), ["Person, Composer"]);
        assert_eq!(
            tag_values(&tags, "musicbrainz_composerid"),
            ["c0ffee00-0000-0000-0000-000000000000"]
        );
    }

    #[test]
    fn lyricist_and_writer_relations_emit_sort_names() {
        let payload = payload_with_recording_relations(serde_json::json!([
            {
                "type": "lyricist",
                "direction": "backward",
                "artist": artist_node("a1", "Lyricist Person", "Person, Lyricist")
            },
            {
                "type": "writer",
                "direction": "backward",
                "artist": artist_node("a2", "Writer Person", "Person, Writer")
            }
        ]));
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &plain_genre_config(),
        )
        .expect("tags");
        assert_eq!(tag_values(&tags, "lyricist"), ["Lyricist Person"]);
        assert_eq!(tag_values(&tags, "~lyricistsort"), ["Person, Lyricist"]);
        assert_eq!(tag_values(&tags, "writer"), ["Writer Person"]);
        assert_eq!(tag_values(&tags, "~writersort"), ["Person, Writer"]);
    }

    /// Picard `_relations_to_metadata_target_type_work` (mbjson.py:274-280)
    /// handles a work only for the `performance` type: a non-performance
    /// relation emits neither work details nor work-relation tags.
    #[test]
    fn work_relation_descent_requires_performance_type() {
        let work_relation = |relation_type: &str| {
            serde_json::json!({
                "type": relation_type,
                "direction": "forward",
                "work": {
                    "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                    "title": "Work Title",
                    "relations": [{
                        "type": "writer",
                        "direction": "backward",
                        "artist": artist_node("a2", "Writer Person", "Person, Writer")
                    }]
                }
            })
        };
        let tags_for = |relation_type: &str| {
            let payload =
                payload_with_recording_relations(serde_json::json!([work_relation(relation_type)]));
            build_ffmetadata_map(
                &payload,
                &WriteTags::parse("all").unwrap(),
                true,
                &plain_genre_config(),
            )
            .expect("tags")
        };
        let medley = tags_for("medley");
        assert!(
            tag_values(&medley, "work").is_empty()
                && tag_values(&medley, "musicbrainz_workid").is_empty(),
            "a non-performance work relation must emit no work details; got {medley:?}"
        );
        assert!(
            tag_values(&medley, "writer").is_empty(),
            "non-performance work relations must not be descended into; got {medley:?}"
        );
        assert_eq!(tag_values(&tags_for("performance"), "writer"), ["Writer Person"]);
    }

    /// An `instrumental` performance suppresses the work-level lyricist tag,
    /// while a non-instrumental one keeps it (mbjson.py:260-261).
    #[test]
    fn instrumental_performance_suppresses_the_work_lyricist() {
        let work_relation = |attributes: serde_json::Value| {
            serde_json::json!({
                "type": "performance",
                "direction": "forward",
                "attributes": attributes,
                "work": {
                    "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                    "title": "Work Title",
                    "relations": [{
                        "type": "lyricist",
                        "direction": "backward",
                        "artist": artist_node("a3", "Lyricist Person", "Person, Lyricist")
                    }]
                }
            })
        };
        let tags_for = |attributes: serde_json::Value| {
            let payload =
                payload_with_recording_relations(serde_json::json!([work_relation(attributes)]));
            build_ffmetadata_map(
                &payload,
                &WriteTags::parse("all").unwrap(),
                true,
                &plain_genre_config(),
            )
            .expect("tags")
        };
        assert_eq!(tag_values(&tags_for(serde_json::json!([])), "lyricist"), ["Lyricist Person"]);
        assert!(
            tag_values(&tags_for(serde_json::json!(["instrumental"])), "lyricist").is_empty(),
            "an instrumental performance has no lyricist"
        );
    }

    /// Repeated performer keys are separate `(key, value)` entries and must
    /// survive ffmetadata escaping and parsing unchanged.
    #[test]
    fn multi_valued_performer_tags_survive_ffmetadata_round_trip() {
        let payload = payload_with_recording_relations(serde_json::json!([
            {
                "type": "performer",
                "direction": "backward",
                "attributes": ["guitar"],
                "artist": artist_node("a1", "Guitar Person", "Person, Guitar")
            },
            {
                "type": "performer",
                "direction": "backward",
                "attributes": ["piano"],
                "artist": artist_node("a2", "Piano Person", "Person, Piano")
            }
        ]));
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &plain_genre_config(),
        )
        .expect("tags");
        assert_eq!(tag_values(&tags, "performer:guitar"), ["Guitar Person"]);
        assert_eq!(tag_values(&tags, "performer:piano"), ["Piano Person"]);

        let rendered = crate::builtins::media_tag_edit::ffmetadata::render(&tags);
        let parsed = crate::builtins::media_tag_edit::ffmetadata::parse_global_only(&rendered)
            .expect("round-trip parse");
        assert_eq!(parsed, tags, "multi-valued performer tags must round-trip");
    }

    #[test]
    fn relation_tags_respect_the_entry_cap() {
        let relations: Vec<serde_json::Value> = (0..1_100)
            .map(|index| {
                serde_json::json!({
                    "type": "performer",
                    "direction": "backward",
                    "attributes": [format!("instrument {index}")],
                    "artist": artist_node(
                        &format!("{index:08x}-0000-0000-0000-000000000000"),
                        &format!("Artist {index}"),
                        "Sort Name"
                    )
                })
            })
            .collect();
        let payload = payload_with_recording_relations(serde_json::Value::Array(relations));
        let tags = build_ffmetadata_map(
            &payload,
            &WriteTags::parse("all").unwrap(),
            true,
            &plain_genre_config(),
        )
        .expect("tags");
        assert!(
            tags.len() <= crate::builtins::media_tagger::MAX_FLATTENED_METADATA_ENTRIES,
            "relation tags must stay within the {} entry cap, got {}",
            crate::builtins::media_tagger::MAX_FLATTENED_METADATA_ENTRIES,
            tags.len()
        );
    }
}

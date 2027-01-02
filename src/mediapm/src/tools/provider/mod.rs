//! Managed-tool provider source definitions.
//!
//! Each per-tool module defines a `sources()` function returning
//! [`ResolvedToolFetch`] describing where and how to fetch the tool
//! binary for each target platform.
//!
//! The dispatcher [`resolve_tool_fetch`] routes tool names to the
//! appropriate per-tool module.

pub(crate) mod deno;
pub(crate) mod fallback;
pub(crate) mod ffmpeg;
pub(crate) mod import;
#[cfg(feature = "media-tag-edit")]
pub(crate) mod media_tag_edit;
pub(crate) mod media_tagger;
pub(crate) mod rsgain;
pub(crate) mod sd;
pub(crate) mod yt_dlp;

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use mediapm_conductor::cache::Cache;
use mediapm_conductor::http::client::{GatedResponse, send_gated};
use mediapm_conductor::tools::provider::{
    DownloadedSource, ResolvedToolFetch, SourceProducer, VersionSpec,
};

pub use fallback::ToolPayloadGenerator;
use rand::Rng;

#[cfg(test)]
use crate::tools::downloader::ToolDownloadCache;
#[cfg(test)]
use mediapm_conductor::tools::provider::host_arch_label;

/// One metadata-cache read, classified against the domain TTL.
///
/// The TTL is the same boundary the prune pass uses, so `Stale` here means
/// "the prune would remove this entry", not merely "old".
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MetadataLookup {
    /// Within the TTL: usable without a request.
    Fresh(Vec<u8>),
    /// Past the TTL: usable only when every request attempt fails.
    Stale { bytes: Vec<u8>, age_seconds: u64 },
    /// Nothing usable is cached.
    Miss,
}

/// Wraps a [`Cache`] reference and domain, counting every metadata lookup.
///
/// This enables `resolve_tool_fetch` to auto-derive `metadata_fetch_count` from
/// the actual number of metadata cache lookups performed, rather than requiring
/// a manually maintained per-tool count that drifts when resolvers are added or
/// removed.
///
/// It is also the one place that decides whether a cached metadata entry is
/// fresh enough to serve: no resolver reads the metadata domain directly.
pub(crate) struct MetadataCacheTracker<'a> {
    inner: &'a Cache,
    domain: String,
    count: AtomicU32,
    /// Warnings from cache reads, drained after the resolve. A `Mutex` rather
    /// than a cell because the tracker is shared by reference across the
    /// resolver's awaits.
    warnings: std::sync::Mutex<Vec<String>>,
}

impl<'a> MetadataCacheTracker<'a> {
    /// Creates a new tracker wrapping the given cache and domain.
    #[must_use]
    pub(crate) fn new(inner: &'a Cache, domain: &str) -> Self {
        Self {
            inner,
            domain: domain.to_string(),
            count: AtomicU32::new(0),
            warnings: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Reads one metadata entry, classified against its domain TTL, and counts
    /// the lookup.
    pub(crate) async fn lookup_metadata(&self, key: &str) -> MetadataLookup {
        self.count.fetch_add(1, Ordering::Relaxed);
        let Some((bytes, age_seconds)) = self.inner.lookup_bytes_with_age(&self.domain, key).await
        else {
            return MetadataLookup::Miss;
        };
        let Some(ttl_seconds) = self.inner.domain_entry_ttl_seconds(&self.domain) else {
            // Unreachable: the bytes were just read from this domain's index,
            // and the domain map is immutable after open. A miss keeps the
            // caller on the network instead of serving bytes whose freshness
            // cannot be judged.
            tracing::warn!("metadata cache domain '{}' vanished during a lookup", self.domain);
            return MetadataLookup::Miss;
        };
        if age_seconds < ttl_seconds {
            MetadataLookup::Fresh(bytes)
        } else {
            MetadataLookup::Stale { bytes, age_seconds }
        }
    }

    /// Records that stale bytes were served because the request failed.
    ///
    /// The message carries the cache key, the age, and the failure that made
    /// the network unusable; [`resolve_tool_fetch`] prefixes the tool id
    /// when it drains these into the resolved metadata.
    fn record_stale_served(&self, key: &str, age_seconds: u64, cause: &str) {
        let warning = format!(
            "served stale metadata for {key} ({age_seconds}s old) because the request failed: \
             {cause}"
        );
        match self.warnings.lock() {
            Ok(mut warnings) => warnings.push(warning),
            Err(poisoned) => poisoned.into_inner().push(warning),
        }
    }

    /// Drains the warnings recorded by cache reads.
    pub(crate) fn warnings(&self) -> Vec<String> {
        match self.warnings.lock() {
            Ok(mut warnings) => std::mem::take(&mut warnings),
            Err(poisoned) => std::mem::take(&mut poisoned.into_inner()),
        }
    }

    /// Delegates to [`Cache::store_bytes`] for the tracked domain (not
    /// counted).
    pub(crate) async fn store_bytes(&self, key: &str, payload: &[u8]) {
        self.inner.store_bytes(&self.domain, key, payload).await;
    }

    /// Returns the number of metadata lookups made so far.
    #[must_use]
    pub(crate) fn lookup_count(&self) -> u32 {
        self.count.load(Ordering::Relaxed)
    }
}

/// Resolved tool metadata produced by [`resolve_tool_fetch`].
///
/// Carries the human-readable and canonical versions, metadata-cache
/// telemetry, and the three resolved provenance fields
/// (`resolved_tag` / `resolved_version` / `resolved_vcs_hash`) as
/// `Option<String>` — `None` (JSON `null`) when the provider has no value;
/// empty strings never occur. Any `None` field must carry a documented
/// why-empty reason in the provider dispatch arm, the provider module doc,
/// and `.agents/instructions/tool-provisioning.instructions.md`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedToolMetadata {
    /// Human-readable version string (informational only — no semantic use in
    /// state logic; skip-if-up-to-date uses `canonical_version`).
    pub(crate) human_readable_version: String,
    /// Canonical version identifier for skip-if-up-to-date logic. Always
    /// populated.
    pub(crate) canonical_version: String,
    /// `true` when all version/tag lookups were served from the metadata cache.
    pub(crate) metadata_cached: bool,
    /// Number of individual version/tag lookups performed, auto-derived from
    /// [`MetadataCacheTracker::lookup_metadata`] calls (e.g., ffmpeg = 6, all
    /// others = 1).
    pub(crate) metadata_fetch_count: u32,
    /// Resolved upstream git tag, or `None` when the provider has no tag.
    pub(crate) resolved_tag: Option<String>,
    /// Resolved upstream version string, or `None` when the provider has no
    /// version.
    pub(crate) resolved_version: Option<String>,
    /// Resolved upstream VCS commit hash, or `None` when the provider has no
    /// hash.
    pub(crate) resolved_vcs_hash: Option<String>,
    /// Non-fatal notices from the metadata cache, each already prefixed with
    /// the tool id: currently a stale entry served after the request failed.
    /// Empty when every lookup was fresh, upstream, or absent.
    pub(crate) warnings: Vec<String>,
}

/// Production GitHub REST API base URL.
const GITHUB_API_BASE_DEFAULT: &str = "https://api.github.com";

/// Production base URL for GitHub release-asset downloads.
///
/// A tag-pinned asset is served at
/// `{base}/{owner}/{repo}/releases/download/{tag}/{asset}`.
const GITHUB_DOWNLOAD_BASE_DEFAULT: &str = "https://github.com";

/// Environment variable overriding the GitHub REST API base URL.
///
/// A test points it at a local `wiremock` server to exercise tag-pinned
/// resolution without real network access.
pub(crate) const GITHUB_API_BASE_ENV: &str = "MEDIAPM_GITHUB_API_BASE";

/// Environment variable overriding the GitHub release-download base URL.
///
/// Same rule as [`GITHUB_API_BASE_ENV`].
pub(crate) const GITHUB_DOWNLOAD_BASE_ENV: &str = "MEDIAPM_GITHUB_DOWNLOAD_BASE";

/// Returns the GitHub REST API base URL.
///
/// In a debug build the value is the `MEDIAPM_GITHUB_API_BASE` override when
/// set, read per call (never cached in a `OnceLock`) so per-test `wiremock`
/// servers can each take a turn under the process env lock. A release build
/// ignores the variable (`cfg!(debug_assertions)` is false), so the
/// environment cannot redirect a shipped binary.
///
/// `pub(crate)` because a metadata seed outside this module keys the cache by
/// these URLs; a seed naming the production host would miss under a redirected
/// seam, so it has to read the same base the resolve does.
pub(crate) fn github_api_base() -> String {
    if cfg!(debug_assertions) {
        std::env::var(GITHUB_API_BASE_ENV).unwrap_or_else(|_| GITHUB_API_BASE_DEFAULT.to_string())
    } else {
        GITHUB_API_BASE_DEFAULT.to_string()
    }
}

/// Returns the base URL GitHub release assets are downloaded from.
///
/// Same profile rule as [`github_api_base`]: the
/// `MEDIAPM_GITHUB_DOWNLOAD_BASE` override is read per call in a debug build,
/// and a release build returns [`GITHUB_DOWNLOAD_BASE_DEFAULT`] regardless of
/// the variable.
///
/// Every GitHub payload URL is built from here rather than from a literal
/// host: [`github_release_asset_url`] for a tag-pinned asset, and the per-tool
/// provider modules for the `latest/download` templates a `Latest` spec
/// resolves — [`yt_dlp`], [`deno`], [`rsgain`], [`sd`], and the `FFmpeg-Builds` legs of
/// [`ffmpeg`]. A template that hardcoded its host would compile, resolve, and
/// fetch from the real GitHub even with the override set, so
/// `every_latest_payload_url_is_built_from_the_download_seam` walks every
/// managed tool's resolved sources and fails on any URL that still names
/// `github.com`.
pub(crate) fn github_download_base() -> String {
    if cfg!(debug_assertions) {
        std::env::var(GITHUB_DOWNLOAD_BASE_ENV)
            .unwrap_or_else(|_| GITHUB_DOWNLOAD_BASE_DEFAULT.to_string())
    } else {
        GITHUB_DOWNLOAD_BASE_DEFAULT.to_string()
    }
}

/// Attempts one GitHub API GET makes before [`github_api_get`] gives up.
const GITHUB_API_MAX_ATTEMPTS: u32 = 5;

/// First backoff delay in milliseconds; doubled per retry before the cap.
const GITHUB_API_BASE_DELAY_MS: u64 = 250;

/// Ceiling for one backoff sleep in milliseconds, so a long retry chain stays
/// bounded. The exponential ceiling reaches it on the last retry the attempt
/// budget allows.
const GITHUB_API_MAX_DELAY_MS: u64 = 2_000;

/// Whole-request budget shared by every attempt and every sleep.
const GITHUB_API_TOTAL_DEADLINE: Duration = Duration::from_secs(60);

/// Warning a sync reports when `GitHub` answered the stored token with 401.
///
/// The token was rejected outright, so the fix is to store a new one. The
/// message never carries the token itself.
pub(crate) const GITHUB_UNAUTHORIZED_WARNING: &str =
    "GitHub rejected the stored token (HTTP 401); run `mediapm auth login github` to replace it";

/// Warning a sync reports when `GitHub` answered the stored token with 403.
///
/// Distinct from the 401 text on purpose: a 403 says the token was understood
/// but is throttled or lacks access, which a fresh login does not necessarily
/// cure.
pub(crate) const GITHUB_FORBIDDEN_WARNING: &str =
    "GitHub refused the stored token (HTTP 403); it is throttled or lacks access to the repository";

/// A stored `GitHub` credential for one sync, plus what the requests made with
/// it learned about it.
///
/// One value is shared by every request of the sync, so a rejection is
/// recorded once per sync rather than once per request: the flags below are
/// set by whichever request saw the status first and read back after the pass.
/// The token is never logged or formatted.
pub(crate) struct GitHubAuth<'a> {
    /// Personal access token sent as a bearer credential.
    token: &'a str,
    /// Whether a request actually used the token.
    used: AtomicBool,
    /// Whether a request was answered with 401.
    unauthorized: AtomicBool,
    /// Whether a request was answered with 403.
    forbidden: AtomicBool,
}

impl<'a> GitHubAuth<'a> {
    /// Wraps one stored token for the duration of a sync.
    pub(crate) fn new(token: &'a str) -> Self {
        Self {
            token,
            used: AtomicBool::new(false),
            unauthorized: AtomicBool::new(false),
            forbidden: AtomicBool::new(false),
        }
    }

    /// The token to send as a bearer credential.
    fn token(&self) -> &str {
        self.token
    }

    /// Records that one request was sent with the token.
    pub(crate) fn note_request(&self) {
        self.used.store(true, Ordering::Relaxed);
    }

    /// Records that `status` rejected the token.
    pub(crate) fn note_rejection(&self, status: reqwest::StatusCode) {
        let flag = match status {
            reqwest::StatusCode::UNAUTHORIZED => &self.unauthorized,
            reqwest::StatusCode::FORBIDDEN => &self.forbidden,
            _ => return,
        };
        flag.store(true, Ordering::Relaxed);
    }

    /// Whether any request of the sync was sent with the token.
    ///
    /// Set before the request is sent, so a rejected credential still counts
    /// as used; [`Self::authenticated`] is the stricter question the report
    /// asks.
    pub(crate) fn was_used(&self) -> bool {
        self.used.load(Ordering::Relaxed)
    }

    /// Whether any request of the sync authenticated with the token.
    ///
    /// A token that was sent and then rejected falls back to anonymous, so
    /// naming its account would claim an authentication that did not happen.
    pub(crate) fn authenticated(&self) -> bool {
        self.was_used() && self.rejection_warning().is_none()
    }

    /// The one warning the sync reports for an unusable credential, if any.
    ///
    /// A 401 outranks a 403: a rejected token explains a forbidden answer too,
    /// and one sync reports one cause however many requests failed.
    pub(crate) fn rejection_warning(&self) -> Option<&'static str> {
        if self.unauthorized.load(Ordering::Relaxed) {
            Some(GITHUB_UNAUTHORIZED_WARNING)
        } else if self.forbidden.load(Ordering::Relaxed) {
            Some(GITHUB_FORBIDDEN_WARNING)
        } else {
            None
        }
    }
}

/// Whether a response status is worth retrying.
///
/// 408 and 429 are the two 4xx answers that mean "try later"; every 5xx is
/// treated as transient. Other 4xx statuses (a 404 for a moved release, a 401
/// or 403 for a rejected token) cannot improve on retry, so they fail
/// immediately.
fn is_retryable_github_status(status: reqwest::StatusCode) -> bool {
    status == reqwest::StatusCode::REQUEST_TIMEOUT
        || status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

/// Computes the jittered backoff before retry number `attempt` (1-based).
///
/// Exponential with full jitter: the ceiling doubles from
/// [`GITHUB_API_BASE_DELAY_MS`] up to [`GITHUB_API_MAX_DELAY_MS`], and the
/// actual sleep is uniform in `0..=ceiling`, which spreads retries from
/// concurrent resolves instead of synchronizing them.
fn github_api_backoff(attempt: u32) -> Duration {
    Duration::from_millis(rand::thread_rng().gen_range(0..=github_api_backoff_ceiling_ms(attempt)))
}

/// Exponential ceiling in milliseconds before retry number `attempt`.
///
/// Doubles from [`GITHUB_API_BASE_DELAY_MS`] and stops at
/// [`GITHUB_API_MAX_DELAY_MS`]. The exponent is capped so the multiplication
/// cannot overflow however large `attempt` grows.
fn github_api_backoff_ceiling_ms(attempt: u32) -> u64 {
    let exponent = attempt.saturating_sub(1).min(5);
    GITHUB_API_MAX_DELAY_MS.min(GITHUB_API_BASE_DELAY_MS * 2u64.pow(exponent))
}

/// Reads `Retry-After` as a delay, when the server sends the seconds form.
///
/// The HTTP-date form is ignored: the exponential backoff still bounds the
/// retry, and parsing a date would need a dependency this crate does not
/// carry for one header.
fn retry_after_delay(response: &GatedResponse) -> Option<Duration> {
    let value = response.headers().get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    value.trim().parse::<u64>().ok().map(Duration::from_secs)
}

/// Performs a GitHub API GET, retrying transient failures with backoff.
///
/// `auth` is the stored GitHub credential for this sync, when one exists. It
/// is attached as a bearer credential on every attempt; it is never logged or
/// placed in an error message. Without one the request is anonymous.
///
/// One attempt is one `send()` plus reading its body, bounded by what remains
/// of the budget. A transport error (a failed send or body read), a timeout, a
/// 408, a 429, or any 5xx is retried up to [`GITHUB_API_MAX_ATTEMPTS`] times,
/// sleeping [`github_api_backoff`] between attempts (or the server's
/// `Retry-After` when it names one), and never sleeping past
/// [`GITHUB_API_TOTAL_DEADLINE`]. A 401 or 403 against a stored credential is
/// recorded on `auth` and the request is retried anonymously, because
/// anonymous is the documented default and a rejected credential must not end
/// the sync. Any other non-success status fails on the first answer. The
/// returned bytes are the body of a successful response; parsing stays with
/// the caller, which knows which document it asked for.
///
/// # Errors
///
/// Returns [`mediapm_conductor::ConductorError::Workflow`] when the request
/// cannot be completed: the message names the URL and the last failure, and
/// when the stored credential was rejected it also carries that rejection and
/// the login command, because the success-path warning never reaches the user
/// on a failed request.
async fn github_api_get(
    client: &reqwest::Client,
    url: &str,
    auth: Option<&GitHubAuth<'_>>,
) -> Result<Vec<u8>, mediapm_conductor::ConductorError> {
    github_api_get_within(client, url, auth, GITHUB_API_TOTAL_DEADLINE).await
}

/// Performs a GitHub API GET under an explicit whole-request budget.
///
/// [`github_api_get`] passes [`GITHUB_API_TOTAL_DEADLINE`]; a test passes a
/// short budget so the deadline path runs without a real 60 s wait.
async fn github_api_get_within(
    client: &reqwest::Client,
    url: &str,
    auth: Option<&GitHubAuth<'_>>,
    budget: Duration,
) -> Result<Vec<u8>, mediapm_conductor::ConductorError> {
    // The budget bounds wall-clock waiting, so it is measured on the standard
    // clock: tokio's clock is the right one for the sleeps below, but under a
    // paused test clock it also jumps ahead to unrelated timers while a real
    // socket read is pending, which would spend the budget on no work.
    let deadline = std::time::Instant::now() + budget;
    let mut auth = auth;
    // The status that rejected the stored credential, if any. It is carried
    // into the final error because the success-path warning is never reported
    // when this request fails.
    let mut rejected: Option<reqwest::StatusCode> = None;
    let mut attempt = 1;
    loop {
        // The shared client's request timeout is 30 minutes, far past the
        // budget, so one attempt is bounded by the remaining budget instead.
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let (failure, retry_after) = match tokio::time::timeout(
            remaining,
            github_api_attempt(client, url, auth),
        )
        .await
        {
            Ok(GitHubApiAttempt::Body(body)) => return Ok(body),
            Ok(GitHubApiAttempt::Fatal(message)) => {
                return Err(github_api_failure(message, rejected));
            }
            Ok(GitHubApiAttempt::Rejected { status }) => {
                // The stored credential is unusable, but anonymous is the
                // documented default: record the rejection for the sync
                // warning and retry without it rather than failing here.
                let Some(rejected_auth) = auth else {
                    return Err(github_api_failure(
                        format!("GitHub API request failed: {url}: HTTP {status}"),
                        rejected,
                    ));
                };
                rejected_auth.note_rejection(status);
                rejected = Some(status);
                auth = None;
                if attempt >= GITHUB_API_MAX_ATTEMPTS {
                    return Err(github_api_failure(
                        format!(
                            "GitHub API request failed: {url}: HTTP {status} after {attempt} attempts"
                        ),
                        rejected,
                    ));
                }
                attempt += 1;
                continue;
            }
            Ok(GitHubApiAttempt::Retryable { failure, retry_after }) => (failure, retry_after),
            Err(_elapsed) => ("transport error: request timed out".to_string(), None),
        };
        if attempt >= GITHUB_API_MAX_ATTEMPTS {
            return Err(github_api_failure(
                format!("GitHub API request failed: {url}: {failure} after {attempt} attempts"),
                rejected,
            ));
        }
        let delay = retry_after.unwrap_or_else(|| github_api_backoff(attempt));
        // A hostile `Retry-After` can name more seconds than the clock can add;
        // an unrepresentable retry time is past any deadline by definition.
        let retry_at = std::time::Instant::now().checked_add(delay);
        if retry_at.is_none_or(|retry_at| retry_at >= deadline) {
            return Err(github_api_failure(
                format!(
                    "GitHub API request failed: {url}: {failure} after {attempt} attempts \
                     (retry deadline exceeded)"
                ),
                rejected,
            ));
        }
        tracing::debug!(
            attempt,
            status = %failure,
            delay_ms = delay.as_millis(),
            url,
            "retrying GitHub API request"
        );
        tokio::time::sleep(delay).await;
        attempt += 1;
    }
}

/// Builds a failed request's error, naming a rejected credential.
///
/// A 401 or 403 is normally reported as a sync warning, but that warning only
/// survives a successful reconcile. When the anonymous retry also fails, the
/// HTTP error would be all the user sees, so the rejection and its fix travel
/// with the error instead. The token itself is never part of the message.
fn github_api_failure(
    message: String,
    rejected: Option<reqwest::StatusCode>,
) -> mediapm_conductor::ConductorError {
    let message = match rejected {
        Some(status) => format!(
            "{message}; the stored GitHub credential was rejected with HTTP {status} \
             (run `mediapm auth login github` to replace it)"
        ),
        None => message,
    };
    mediapm_conductor::ConductorError::Workflow(message)
}

/// One [`github_api_get_within`] attempt, classified for the retry loop.
///
/// Split from the loop so the whole attempt (send plus body read) is wrapped in
/// a single deadline-bounded [`tokio::time::timeout`].
enum GitHubApiAttempt {
    /// The request succeeded and produced the response body.
    Body(Vec<u8>),
    /// The attempt failed in a way a retry may cure.
    Retryable {
        /// Short failure description for the retry and deadline messages.
        failure: String,
        /// Server-directed delay, when the response named one.
        retry_after: Option<Duration>,
    },
    /// The stored credential was rejected; retrying anonymously may still
    /// serve the request.
    Rejected {
        /// Status that rejected the credential.
        status: reqwest::StatusCode,
    },
    /// The attempt failed in a way a retry cannot cure; the message is final.
    Fatal(String),
}

/// Runs one GitHub API GET attempt.
async fn github_api_attempt(
    client: &reqwest::Client,
    url: &str,
    auth: Option<&GitHubAuth<'_>>,
) -> GitHubApiAttempt {
    let request = match auth {
        Some(auth) => {
            auth.note_request();
            client.get(url).bearer_auth(auth.token())
        }
        None => client.get(url),
    };
    match send_gated(client, request).await {
        Ok(response) if response.status().is_success() => match response.bytes().await {
            Ok(body) => GitHubApiAttempt::Body(body.to_vec()),
            Err(error) => GitHubApiAttempt::Retryable {
                failure: format!("reading the response body failed: {error}"),
                retry_after: None,
            },
        },
        Ok(response) => {
            let status = response.status();
            if is_retryable_github_status(status) {
                GitHubApiAttempt::Retryable {
                    failure: format!("HTTP {status}"),
                    retry_after: retry_after_delay(&response),
                }
            } else if auth.is_some()
                && matches!(
                    status,
                    reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
                )
            {
                GitHubApiAttempt::Rejected { status }
            } else {
                GitHubApiAttempt::Fatal(format!("GitHub API request failed: {url}: HTTP {status}"))
            }
        }
        Err(error) => GitHubApiAttempt::Retryable {
            failure: format!("transport error: {error}"),
            retry_after: None,
        },
    }
}

/// Resolves the commit SHA a tag points at, dereferencing annotated tags.
///
/// Shared by [`resolve_latest_github_tag`] (whose callers also pin by tag)
/// and [`resolve_github_tag_release`] so both paths dereference identically.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`](mediapm_conductor::http::client::shared_http_client).
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
///
/// # Errors
///
/// Returns [`mediapm_conductor::ConductorError`] when the HTTP request or
/// response parsing fails.
async fn resolve_github_tag_commit_hash(
    http_client: &reqwest::Client,
    owner: &str,
    repo: &str,
    tag: &str,
    token: Option<&GitHubAuth<'_>>,
) -> Result<String, mediapm_conductor::ConductorError> {
    // Resolve git commit hash from the tag ref.
    let ref_url = format!("{}/repos/{owner}/{repo}/git/refs/tags/{tag}", github_api_base());
    let ref_response = github_api_get(http_client, &ref_url, token).await?;

    let ref_value: serde_json::Value = serde_json::from_slice(&ref_response).map_err(|e| {
        mediapm_conductor::ConductorError::Workflow(format!(
            "GitHub API ref response parse failed: {e}"
        ))
    })?;

    let commit_sha = match ref_value["object"]["type"].as_str() {
        Some("commit") => ref_value["object"]["sha"].as_str().unwrap_or(tag).to_string(),
        Some("tag") => {
            // Annotated tag — dereference one more level.
            let tag_sha = ref_value["object"]["sha"].as_str().unwrap_or(tag);
            let tag_url = format!("{}/repos/{owner}/{repo}/git/tags/{tag_sha}", github_api_base());
            let tag_response = github_api_get(http_client, &tag_url, token).await?;
            let tag_value: serde_json::Value =
                serde_json::from_slice(&tag_response).map_err(|e| {
                    mediapm_conductor::ConductorError::Workflow(format!(
                        "GitHub API annotated tag response parse failed: {e}"
                    ))
                })?;
            tag_value["object"]["sha"].as_str().unwrap_or(tag_sha).to_string()
        }
        // A ref that is neither a commit nor an annotated tag carries no
        // dereferenceable SHA; the tag name itself is the best identity.
        _ => tag.to_string(),
    };

    Ok(commit_sha)
}

/// Resolves one metadata document under the stale-fallback policy.
///
/// A fresh cache entry is returned without a request. A stale entry is never
/// preferred over the network: `fetch` runs, and only when it fails is the
/// stale value served, with one warning naming the failure recorded on the
/// tracker. A stale entry that no longer parses is a miss, so stale bytes can
/// never reintroduce garbage. `fetch` is an already-built future: an async block is lazy, so no
/// request starts unless it is awaited here.
///
async fn cached_or_fetch<T, E, P, F>(
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
    key: &str,
    parse: P,
    fetch: F,
) -> Result<(T, bool), E>
where
    P: Fn(&[u8]) -> Option<T>,
    E: std::fmt::Display,
    F: std::future::Future<Output = Result<T, E>>,
{
    let lookup = match metadata_cache {
        Some(cache) => cache.lookup_metadata(key).await,
        None => MetadataLookup::Miss,
    };
    let stale = match &lookup {
        MetadataLookup::Fresh(bytes) => {
            if let Some(value) = parse(bytes) {
                return Ok((value, true));
            }
            None
        }
        MetadataLookup::Stale { bytes, age_seconds } => {
            parse(bytes).map(|value| (value, *age_seconds))
        }
        MetadataLookup::Miss => None,
    };
    match fetch.await {
        Ok(value) => Ok((value, false)),
        Err(error) => match stale {
            Some((value, age_seconds)) => {
                if let Some(cache) = metadata_cache {
                    cache.record_stale_served(key, age_seconds, &error.to_string());
                }
                Ok((value, true))
            }
            None => Err(error),
        },
    }
}

/// Parses the `releases/latest` cache payload: `"{tag}\n{commit_hash}"`.
fn parse_latest_release(bytes: &[u8]) -> Option<(String, String)> {
    let text = std::str::from_utf8(bytes).ok()?;
    let (tag, hash) = text.split_once('\n')?;
    (!tag.is_empty() && !hash.is_empty()).then(|| (tag.to_string(), hash.to_string()))
}

/// Resolves the latest GitHub release tag and its commit hash for `owner/repo`.
///
/// Returns `(tag, commit_hash, metadata_cached)` where `tag` is the version
/// string for URL substitution and `commit_hash` is the git commit SHA for
/// canonical version tracking. `metadata_cached` is `true` when the result
/// was served from the metadata cache (a stale entry served after a failed
/// request counts: it did come from the cache, and the warning says so).
///
/// Uses the metadata cache to avoid repeated GitHub API calls. The cache key
/// is the GitHub API endpoint URL itself, stored as `"{tag}\n{commit_hash}"`.
/// A fresh entry short-circuits the request; a stale entry is used only when
/// the request fails. The caller must NOT call `touch()` on the metadata cache
/// — the 1-day TTL is anchored to creation time, not last use.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`](mediapm_conductor::http::client::shared_http_client).
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
///
/// # Errors
///
/// Returns [`mediapm_conductor::ConductorError`] when the HTTP request or
/// cache I/O fails and no stale entry can cover it.
pub(crate) async fn resolve_latest_github_tag(
    owner: &str,
    repo: &str,
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
    token: Option<&GitHubAuth<'_>>,
) -> Result<(String, String, bool), mediapm_conductor::ConductorError> {
    let api_url = format!("{}/repos/{owner}/{repo}/releases/latest", github_api_base());

    let ((tag, commit_sha), metadata_cached) =
        cached_or_fetch(metadata_cache, &api_url, parse_latest_release, async {
            let http_client =
                mediapm_conductor::http::client::shared_http_client().map_err(|e| {
                    mediapm_conductor::ConductorError::Workflow(format!(
                        "HTTP client unavailable: {e}"
                    ))
                })?;

            let response = github_api_get(http_client, &api_url, token).await?;

            let release: serde_json::Value = serde_json::from_slice(&response).map_err(|e| {
                mediapm_conductor::ConductorError::Workflow(format!(
                    "GitHub API response parse failed: {e}"
                ))
            })?;

            let tag = release["tag_name"].as_str().ok_or_else(|| {
                mediapm_conductor::ConductorError::Workflow(
                    "GitHub API response missing tag_name".to_string(),
                )
            })?;
            let tag = tag.to_string();

            let commit_sha =
                resolve_github_tag_commit_hash(http_client, owner, repo, &tag, token).await?;

            // Store in metadata cache. Do NOT call touch() — TTL is
            // creation-time-based.
            if let Some(cache) = metadata_cache {
                cache.store_bytes(&api_url, format!("{tag}\n{commit_sha}").as_bytes()).await;
            }

            Ok::<_, mediapm_conductor::ConductorError>((tag, commit_sha))
        })
        .await?;

    Ok((tag, commit_sha, metadata_cached))
}

/// Resolves a tag-pinned GitHub release: its commit hash and asset names.
///
/// Returns `(commit_hash, asset_names, metadata_cached)`. The metadata cache
/// key is the release-by-tag API endpoint; the cached value is
/// `"{commit_hash}\n{asset_name}\n{asset_name}..."` — first line the commit
/// hash, remaining lines the release asset names. A non-UTF-8 or
/// hash-without-assets entry falls through to re-fetch. The caller must NOT
/// call `touch()` on the metadata cache — the 1-day TTL is anchored to
/// creation time, not last use.
///
/// The commit hash is resolved through the same tag-ref dereference as
/// [`resolve_latest_github_tag`], so a pinned tool's `canonical_version` has
/// the same semantic kind (resolved commit hash) as an unpinned one.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`](mediapm_conductor::http::client::shared_http_client).
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
///
/// # Errors
///
/// Returns [`mediapm_conductor::ConductorError`] when the HTTP request,
/// response parsing, or tag verification fails.
pub(crate) async fn resolve_github_tag_release(
    owner: &str,
    repo: &str,
    tag: &str,
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
    token: Option<&GitHubAuth<'_>>,
) -> Result<(String, Vec<String>, bool), mediapm_conductor::ConductorError> {
    let api_url = format!("{}/repos/{owner}/{repo}/releases/tags/{tag}", github_api_base());

    let ((commit_hash, asset_names), metadata_cached) =
        cached_or_fetch(metadata_cache, &api_url, |bytes| parse_tag_release(bytes, tag), async {
            let http_client =
                mediapm_conductor::http::client::shared_http_client().map_err(|e| {
                    mediapm_conductor::ConductorError::Workflow(format!(
                        "HTTP client unavailable: {e}"
                    ))
                })?;

            let response = github_api_get(http_client, &api_url, token).await?;

            let release: serde_json::Value = serde_json::from_slice(&response).map_err(|e| {
                mediapm_conductor::ConductorError::Workflow(format!(
                    "GitHub API release-by-tag response parse failed: {e}"
                ))
            })?;

            let returned_tag = release["tag_name"].as_str().ok_or_else(|| {
                mediapm_conductor::ConductorError::Workflow(
                    "GitHub API release-by-tag response missing tag_name".to_string(),
                )
            })?;
            if returned_tag != tag {
                return Err(mediapm_conductor::ConductorError::Workflow(format!(
                    "GitHub API release-by-tag returned tag {returned_tag} for requested {tag}"
                )));
            }
            let assets = release["assets"].as_array().ok_or_else(|| {
                mediapm_conductor::ConductorError::Workflow(
                    "GitHub API release-by-tag response missing assets array".to_string(),
                )
            })?;
            let asset_names: Vec<String> =
                assets.iter().filter_map(|a| a["name"].as_str()).map(str::to_string).collect();
            // A release with no named assets is not refused here: the per-tool
            // asset match reports which platform slot found nothing, with tool
            // context.

            let commit_hash =
                resolve_github_tag_commit_hash(http_client, owner, repo, tag, token).await?;

            // A pinned canonical version must be the tag's commit, not the tag
            // name echoed back: `resolve_github_tag_commit_hash` falls back to
            // the tag string when the ref carries no dereferenceable SHA, which
            // is tolerable for a `Latest` resolve (comparison re-resolves) but
            // silently wrong for a pin — the stored "commit" would never match
            // a real one, forcing a re-provision on every sync while never
            // proving what was deployed.
            if commit_hash == tag {
                return Err(mediapm_conductor::ConductorError::Workflow(format!(
                    "{owner}/{repo}: ref for tag {tag} did not dereference to a commit"
                )));
            }

            // Store in metadata cache. Do NOT call touch() — TTL is
            // creation-time-based.
            if let Some(cache) = metadata_cache {
                let mut payload = commit_hash.clone();
                for name in &asset_names {
                    payload.push('\n');
                    payload.push_str(name);
                }
                cache.store_bytes(&api_url, payload.as_bytes()).await;
            }

            Ok((commit_hash, asset_names))
        })
        .await?;

    Ok((commit_hash, asset_names, metadata_cached))
}

/// Parses the release-by-tag cache payload: `"{commit_hash}\n{asset}..."`.
///
/// An entry whose "hash" is the tag itself is the old non-dereferencing
/// fallback recorded as a commit; it is rejected so the caller re-resolves
/// (which now refuses such a ref loudly).
fn parse_tag_release(bytes: &[u8], tag: &str) -> Option<(String, Vec<String>)> {
    let text = std::str::from_utf8(bytes).ok()?;
    let (hash, rest) = text.split_once('\n')?;
    if hash.is_empty() || hash == tag {
        return None;
    }
    let assets: Vec<String> =
        rest.split('\n').filter(|name| !name.is_empty()).map(str::to_string).collect();
    (!assets.is_empty()).then(|| (hash.to_string(), assets))
}

/// Resolves the asset names one GitHub release tag publishes.
///
/// Cached in the metadata domain under the release-by-tag API URL, one asset
/// name per line. Only a tag consumer that needs names without a commit hash
/// uses this; [`resolve_github_tag_release`] stores the commit hash followed
/// by the names under the same URL, so the two must not serve one tag.
///
/// An empty asset list is not stored: nothing is remembered from it, and a
/// caller that needs the list again re-reads it. The caller decides whether an
/// empty list is usable, because a chain whose fallback covers the platform
/// still resolves without it.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`](mediapm_conductor::http::client::shared_http_client).
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
///
/// # Errors
///
/// Returns [`mediapm_conductor::ConductorError`] when the HTTP request fails,
/// the response does not parse, or the document names a different tag than the
/// one requested.
pub(crate) async fn resolve_release_asset_names(
    owner: &str,
    repo: &str,
    tag: &str,
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
    token: Option<&GitHubAuth<'_>>,
) -> Result<(Vec<String>, bool), mediapm_conductor::ConductorError> {
    let api_url = format!("{}/repos/{owner}/{repo}/releases/tags/{tag}", github_api_base());

    let (names, metadata_cached) =
        cached_or_fetch(metadata_cache, &api_url, parse_asset_names, async {
            let http_client =
                mediapm_conductor::http::client::shared_http_client().map_err(|e| {
                    mediapm_conductor::ConductorError::Workflow(format!(
                        "HTTP client unavailable: {e}"
                    ))
                })?;
            let response = github_api_get(http_client, &api_url, token).await?;
            let release: serde_json::Value = serde_json::from_slice(&response).map_err(|e| {
                mediapm_conductor::ConductorError::Workflow(format!(
                    "GitHub API release assets response parse failed: {e}"
                ))
            })?;

            // The tag check keeps a redirect or a moved route from answering
            // for a different release: the asset names are only meaningful for
            // the tag the caller asked about.
            let returned_tag = release["tag_name"].as_str().ok_or_else(|| {
                mediapm_conductor::ConductorError::Workflow(
                    "GitHub API release assets response missing tag_name".to_string(),
                )
            })?;
            if returned_tag != tag {
                return Err(mediapm_conductor::ConductorError::Workflow(format!(
                    "GitHub API release assets returned tag {returned_tag} for requested {tag}"
                )));
            }
            let assets = release["assets"].as_array().ok_or_else(|| {
                mediapm_conductor::ConductorError::Workflow(
                    "GitHub API release assets response missing assets array".to_string(),
                )
            })?;
            let names: Vec<String> = assets
                .iter()
                .filter_map(|asset| asset["name"].as_str())
                .map(str::to_string)
                .collect();

            // Do NOT call touch(): the metadata TTL is creation-time based.
            if !names.is_empty()
                && let Some(cache) = metadata_cache
            {
                cache.store_bytes(&api_url, names.join("\n").as_bytes()).await;
            }

            Ok(names)
        })
        .await?;

    Ok((names, metadata_cached))
}

/// Parses the asset-names cache payload, one name per line.
///
/// The guard rejects an empty or non-UTF-8 entry, nothing more: a payload the
/// commit-dereferencing resolver writes (`{hash}\n{names}`) would be read here
/// as names, which is why the two consumers must not serve one tag.
fn parse_asset_names(bytes: &[u8]) -> Option<Vec<String>> {
    let text = std::str::from_utf8(bytes).ok()?;
    let names: Vec<String> =
        text.split('\n').filter(|name| !name.is_empty()).map(str::to_string).collect();
    (!names.is_empty()).then_some(names)
}

/// Returns the tag the version target pins, if the target pins one.
///
/// [`VersionSpec::Exact`] carrying only `vcs_hash`/`version` returns `None`:
/// a bare hash or version string cannot address a release asset list, so
/// those flavors keep resolving latest and leave comparison to the caller's
/// validation gate.
fn pinned_tag(target: &VersionSpec) -> Option<&str> {
    match target {
        VersionSpec::Exact(fields) => fields.tag.as_deref(),
        VersionSpec::Latest => None,
    }
}

/// Builds the clear resolve-time refusal for a pinned release that carries
/// no asset matching a platform slot's pattern.
fn missing_release_asset_error(
    tool_id: &str,
    tag: &str,
    os: &str,
    pattern: &str,
) -> mediapm_conductor::ConductorError {
    mediapm_conductor::ConductorError::Workflow(format!(
        "tool {tool_id}: release tag {tag} has no asset matching '{pattern}' for os {os}"
    ))
}

/// Builds the download URL for one asset of a tag-pinned GitHub release.
///
/// GitHub serves tag-pinned assets at `releases/download/{tag}/{asset}`,
/// mirroring the `releases/latest/download/{asset}` template the `Latest`
/// path substitutes. The host comes from [`github_download_base`], so a test
/// can point the whole payload path at a local server.
#[must_use]
pub(crate) fn github_release_asset_url(
    owner: &str,
    repo: &str,
    tag: &str,
    asset_name: &str,
) -> String {
    format!("{}/{owner}/{repo}/releases/download/{tag}/{asset_name}", github_download_base())
}

/// Resolves a tag-pinned GitHub tool into its fetch and metadata.
///
/// `sources_for_release` maps the release's asset names onto per-OS sources,
/// refusing (with tool, tag, and pattern context) when a platform slot has
/// no matching asset. All four GitHub tools share this path so the pinned
/// metadata shape — canonical = the tag's commit hash, provenance fields
/// carrying the pinned tag — stays identical across tools.
async fn resolve_pinned_github_tool(
    owner: &str,
    repo: &str,
    tag: &str,
    tracker: Option<&MetadataCacheTracker<'_>>,
    sources_for_release: fn(
        &str,
        &[String],
    ) -> Result<ResolvedToolFetch, mediapm_conductor::ConductorError>,
    token: Option<&GitHubAuth<'_>>,
) -> Result<(ResolvedToolFetch, ResolvedToolMetadata), mediapm_conductor::ConductorError> {
    let (commit_hash, assets, metadata_cached) =
        resolve_github_tag_release(owner, repo, tag, tracker, token).await?;
    let fetch = sources_for_release(tag, &assets)?;
    Ok((
        fetch,
        ResolvedToolMetadata {
            human_readable_version: tag.to_string(),
            canonical_version: commit_hash.clone(),
            metadata_cached,
            metadata_fetch_count: 0,
            resolved_tag: Some(tag.to_string()),
            resolved_version: Some(tag.to_string()),
            resolved_vcs_hash: Some(commit_hash),
            warnings: Vec::new(),
        },
    ))
}

/// Resolves the latest `autobuild-*` tag for `owner/repo` by listing
/// recent releases.
///
/// Some GitHub repos (e.g. FFmpeg-Builds/FFmpeg-Builds) return `"tag_name":"latest"`
/// from the `/releases/latest` endpoint. This function uses the releases list
/// endpoint (`/releases?per_page=10`) and picks the first non-placeholder release
/// matching the `autobuild-*` pattern.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`](mediapm_conductor::http::client::shared_http_client).
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
///
/// # Errors
///
/// Returns [`mediapm_conductor::ConductorError`] when the HTTP request, cache
/// I/O, or tag extraction fails.
pub(crate) async fn resolve_latest_autobuild_tag(
    owner: &str,
    repo: &str,
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
    token: Option<&GitHubAuth<'_>>,
) -> Result<(String, bool), mediapm_conductor::ConductorError> {
    let api_url = format!("{}/repos/{owner}/{repo}/releases?per_page=10", github_api_base());

    let (tag, metadata_cached) =
        cached_or_fetch(metadata_cache, &api_url, parse_autobuild_tag, async {
            let http_client =
                mediapm_conductor::http::client::shared_http_client().map_err(|e| {
                    mediapm_conductor::ConductorError::Workflow(format!(
                        "HTTP client unavailable: {e}"
                    ))
                })?;
            let response = github_api_get(http_client, &api_url, token).await?;
            let releases: serde_json::Value = serde_json::from_slice(&response).map_err(|e| {
                mediapm_conductor::ConductorError::Workflow(format!(
                    "GitHub API releases list response parse failed: {e}"
                ))
            })?;
            let releases = releases.as_array().ok_or_else(|| {
                mediapm_conductor::ConductorError::Workflow(
                    "GitHub API releases list response is not an array".to_string(),
                )
            })?;

            // Find first non-placeholder autobuild tag.
            let tag = releases
                .iter()
                .filter_map(|r| r["tag_name"].as_str())
                .find(|t| t.starts_with("autobuild-"))
                .ok_or_else(|| {
                    mediapm_conductor::ConductorError::Workflow(format!(
                        "no autobuild-* tag found for {owner}/{repo}"
                    ))
                })?;
            let tag = tag.to_string();

            // Cache it.
            if let Some(cache) = metadata_cache {
                cache.store_bytes(&api_url, tag.as_bytes()).await;
            }

            Ok::<_, mediapm_conductor::ConductorError>(tag)
        })
        .await?;

    Ok((tag, metadata_cached))
}

/// Parses the releases-list cache payload: the chosen `autobuild-*` tag.
fn parse_autobuild_tag(bytes: &[u8]) -> Option<String> {
    let tag = std::str::from_utf8(bytes).ok()?;
    tag.starts_with("autobuild-").then(|| tag.to_string())
}

/// Corrects a tool's canonical version from the sources that actually
/// served its fetch (fetch feedback).
///
/// The resolve phase cannot know which chain member will answer: a
/// multi-candidate chain falls through on HTTP failures and `.sha256`
/// mismatches, and the ffmpeg macOS chain's resolve-time probe may not
/// reflect what the fetch phase downloads (a permalink cached yesterday can
/// redirect somewhere new). This function re-derives the canonical version
/// from each source's actual URL and must run after fetch, before the
/// canonical version is recorded.
///
/// Only ffmpeg uses it today: its canonical version is
/// `{autobuild_tag}+{macos_leg}`, where the leg is the martin-riedl build id or
/// jellyfin-ffmpeg version parsed from the URL that actually served the
/// macOS bytes. The rewrite replaces the segment after the first `+` of the
/// bare version and preserves any `;dep:ver` composite segments, so a
/// SameStep-dependency composite stays intact. Tools with no rule (or no
/// parsable actual URL) return their canonical version unchanged.
#[must_use]
pub(crate) fn canonical_version_after_fetch(
    tool_name: &str,
    canonical_version: &str,
    entries: &[DownloadedSource],
) -> String {
    if !tool_name.eq_ignore_ascii_case("ffmpeg") {
        return canonical_version.to_string();
    }
    // The macOS chain owns the canonical leg: whichever macOS entry carries
    // an actual URL first is the one whose bytes were imported.
    let Some(macos_entry) = entries.iter().find(|entry| entry.os == "macos") else {
        return canonical_version.to_string();
    };
    let Some(actual_url) = macos_entry.actual_url.as_deref() else {
        return canonical_version.to_string();
    };
    let Some(leg) = ffmpeg::macos_leg_from_url(actual_url) else {
        return canonical_version.to_string();
    };

    // Preserve SameStep dependency segments: `{bare}+{leg};dep:ver;…`.
    let (bare, deps) = match canonical_version.split_once(';') {
        Some((bare, rest)) => (bare, format!(";{rest}")),
        None => (canonical_version, String::new()),
    };
    let prefix = bare.split_once('+').map_or(bare, |(prefix, _old_leg)| prefix);
    format!("{prefix}+{leg}{deps}")
}

/// Resolves source descriptors and canonical version for the named managed tool.
///
/// `version_target` is the already-resolved [`VersionSpec`] for the tool.
/// [`VersionSpec::Exact`] with a `tag` makes the GitHub-release tools
/// (yt-dlp, deno, rsgain, sd) resolve that release through the
/// release-by-tag endpoint and build fetch URLs from its asset list
/// ([`resolve_github_tag_release`]); `Exact` with only `vcs_hash`/`version`
/// keeps resolving latest and leaves comparison to the caller's validation
/// gate. `Exact` of any flavor is refused for ffmpeg (`FFmpeg-Builds` retains no
/// historical builds). [`media-tagger`](crate::tools::provider::media_tagger)
/// and [`import`] are builtins with no upstream release and ignore the target.
///
/// Returns a tuple of `(ResolvedToolFetch, ResolvedToolMetadata)` where the
/// second element carries:
/// - `human_readable_version`: informational only, no semantic use — version
///   comparison, skip-if-up-to-date, and update decisions all use
///   `canonical_version`. Provider-defined format; no prefix stripping or
///   normalization is performed.
/// - `canonical_version`: canonical version identifier for skip-if-up-to-date
///   logic (always populated — `String`, not `Option<String>`).
/// - `metadata_cached`: `true` when all version/tag lookups were served from
///   the metadata cache.
/// - `metadata_fetch_count`: number of individual version/tag lookups
///   performed, auto-derived by counting [`MetadataCacheTracker::lookup_metadata`]
///   calls (e.g., ffmpeg = 6, all others = 1).
/// - `resolved_tag` / `resolved_version` / `resolved_vcs_hash`: resolved
///   provenance fields, each `Option<String>` — `None` when the provider has
///   no value (empty strings never occur). A `None` field must carry a
///   documented why-empty reason.
///
/// The semantic kind (VCS hash, version, or tag) is fixed at code-writing time
/// per tool.
///
/// When `metadata_cache` is provided, tools with dynamic version resolution
/// (e.g., yt-dlp "latest" tag) use it to cache version/tag lookup results.
/// The consumer must NOT call `touch()` on the metadata cache — its TTL is
/// creation-time-based.
///
/// `github_token` is the stored GitHub credential for the current sync, or
/// `None` for an anonymous request. It authenticates every GitHub API request
/// this resolve makes and is never logged.
///
/// Wraps resolved sources with a trailing runtime generator candidate when a
/// generator is installed.
///
/// `Fetch` becomes `Chain([Fetch, Generated])`. `Chain` gains a trailing
/// `Generated` candidate when not already present. `NoPayload` stays
/// `NoPayload`.
fn wrap_generated_fallback(fetch: &mut ResolvedToolFetch, tool_name: &str) {
    for source in &mut fetch.sources {
        let generated = mediapm_conductor::tools::provider::PayloadCandidate::External {
            stage: mediapm_conductor::tools::provider::ExternalPayloadStage::Generated {
                tool_id: tool_name.to_string(),
                os: source.os.clone(),
                arch: source.arch.clone(),
            },
        };
        match &mut source.producer {
            SourceProducer::NoPayload => {}
            SourceProducer::Fetch { urls } => {
                let urls = std::mem::take(urls);
                source.producer = SourceProducer::Chain {
                    candidates: vec![
                        mediapm_conductor::tools::provider::PayloadCandidate::Fetch { urls },
                        generated,
                    ],
                };
            }
            SourceProducer::Chain { candidates } => {
                let already_present = candidates.iter().any(|candidate| {
                    matches!(
                        candidate,
                        mediapm_conductor::tools::provider::PayloadCandidate::External {
                            stage:
                                mediapm_conductor::tools::provider::ExternalPayloadStage::Generated {
                                    tool_id,
                                    os,
                                    arch,
                                }
                        } if tool_id == tool_name && os == &source.os && arch == &source.arch
                    )
                });
                if !already_present {
                    candidates.push(generated);
                }
            }
        }
    }
}

/// # Errors
///
/// Returns an error when the tool name is not recognised.
pub(crate) async fn resolve_tool_fetch(
    tool_name: &str,
    version_target: &VersionSpec,
    metadata_cache: Option<(&Cache, &str)>,
    github_token: Option<&GitHubAuth<'_>>,
) -> Result<(ResolvedToolFetch, ResolvedToolMetadata), mediapm_conductor::ConductorError> {
    resolve_tool_fetch_with_generator(tool_name, version_target, metadata_cache, github_token, None)
        .await
}

/// Resolves source descriptors and canonical version for the named managed tool,
/// optionally wrapping fetch producers with a runtime generator fallback.
///
/// When `generator` is installed, `Fetch` producers become a chain of
/// `[Fetch, Generated]` and existing chains gain a trailing `Generated`
/// candidate when not already present. `NoPayload` stays `NoPayload`.
///
/// # Errors
///
/// Returns an error when the tool name is not recognised.
#[expect(
    clippy::too_many_lines,
    reason = "resolve dispatch covers six per-tool providers with distinct URL rewrite and metadata handling"
)]
pub(crate) async fn resolve_tool_fetch_with_generator(
    tool_name: &str,
    version_target: &VersionSpec,
    metadata_cache: Option<(&Cache, &str)>,
    github_token: Option<&GitHubAuth<'_>>,
    generator: Option<&ToolPayloadGenerator>,
) -> Result<(ResolvedToolFetch, ResolvedToolMetadata), mediapm_conductor::ConductorError> {
    let tracker = metadata_cache.map(|(cache, domain)| MetadataCacheTracker::new(cache, domain));
    let tracker_ref = tracker.as_ref();

    let (mut fetch, mut metadata) = match tool_name {
        n if n.eq_ignore_ascii_case("yt-dlp") => {
            if let Some(tag) = pinned_tag(version_target) {
                resolve_pinned_github_tool(
                    "yt-dlp",
                    "yt-dlp",
                    tag,
                    tracker_ref,
                    yt_dlp::sources_for_release,
                    github_token,
                )
                .await?
            } else {
                let (tag, commit_hash, mc) =
                    yt_dlp::resolve_latest_tag(tracker_ref, github_token).await?;
                let mut fetch = yt_dlp::sources();
                for source in &mut fetch.sources {
                    let SourceProducer::Fetch { urls } = &mut source.producer else {
                        continue;
                    };
                    for url in urls.iter_mut() {
                        *url = url.replace("/latest/download/", &format!("/download/{tag}/"));
                    }
                }
                (
                    fetch,
                    ResolvedToolMetadata {
                        human_readable_version: tag.clone(),
                        canonical_version: commit_hash.clone(),
                        metadata_cached: mc,
                        metadata_fetch_count: 0,
                        resolved_tag: Some(tag.clone()),
                        resolved_version: Some(tag),
                        resolved_vcs_hash: Some(commit_hash),
                        warnings: Vec::new(),
                    },
                )
            }
        }
        n if n.eq_ignore_ascii_case("ffmpeg") => {
            if matches!(version_target, VersionSpec::Exact(_)) {
                // FFmpeg-Builds replaces its rolling "latest" assets on every build
                // and retains no historical archives; a pin resolved against
                // latest would silently fetch the wrong bytes, so the pin is
                // refused with the reason instead.
                return Err(mediapm_conductor::ConductorError::Workflow(
                    "tool ffmpeg: FFmpeg-Builds does not retain historical builds, \
                     so a pin is refused"
                        .to_string(),
                ));
            }
            // The autobuild tag and the jellyfin fallback are independent at the
            // start: the tag feeds assets and the final sources, the fallback
            // feeds the macOS leg and the final sources. Join them so neither
            // waits on the other. The tag error is returned only after the
            // joined work settles, so no task is detached on failure.
            let (tag_result, (jellyfin, jellyfin_cached)) = tokio::join!(
                ffmpeg::resolve_autobuild_tag(tracker_ref, github_token),
                ffmpeg::resolve_jellyfin_macos_fallback(tracker_ref),
            );
            let (autobuild_tag, autobuild_cached) = tag_result?;

            // The tag's own assets are the source that serves; the
            // `latest/download` aliases trail them as the fallback, so a
            // release document that cannot be read shortens the chain. The
            // macOS leg probe depends on the jellyfin fallback version (already
            // joined above) but not on the tag or assets, so it overlaps with
            // the asset lookup.
            let ((autobuild_assets, assets_cached), (macos_leg, leg_cached)) = tokio::join!(
                ffmpeg::resolve_autobuild_assets(&autobuild_tag, tracker_ref, github_token),
                ffmpeg::resolve_macos_leg(
                    tracker_ref,
                    jellyfin.as_ref().map(|fallback| fallback.version.as_str()),
                ),
            );
            let canonical_version = format!("{autobuild_tag}+{macos_leg}");
            let fetch = ffmpeg::sources(
                version_target,
                jellyfin.as_ref(),
                &macos_leg,
                &autobuild_tag,
                &autobuild_assets,
            );
            (
                fetch,
                ResolvedToolMetadata {
                    human_readable_version: canonical_version.clone(),
                    canonical_version,
                    // Every lookup must be a cache hit: the resolve bar renders
                    // `N cached` from this flag, so a partially warm cache that
                    // reported `true` would claim six hits it did not get.
                    metadata_cached: autobuild_cached
                        && assets_cached
                        && leg_cached
                        && jellyfin_cached,
                    metadata_fetch_count: 0,
                    resolved_tag: Some(autobuild_tag),
                    // WHY: the artifact set mixes FFmpeg-Builds autobuilds,
                    // martin-riedl snapshots, and jellyfin-ffmpeg builds —
                    // no single version identifies it; the macOS leg
                    // identifies only that leg.
                    resolved_version: None,
                    // WHY: deref'ing an FFmpeg-Builds build tag yields the build-script
                    // repo commit (not the upstream ffmpeg source commit),
                    // and neither martin-riedl build ids nor jellyfin-ffmpeg
                    // versions identify the whole artifact set. Resolvable != meaningful.
                    resolved_vcs_hash: None,
                    warnings: Vec::new(),
                },
            )
        }
        n if n.eq_ignore_ascii_case("deno") => {
            if let Some(tag) = pinned_tag(version_target) {
                resolve_pinned_github_tool(
                    "denoland",
                    "deno",
                    tag,
                    tracker_ref,
                    deno::sources_for_release,
                    github_token,
                )
                .await?
            } else {
                let (tag, commit_hash, mc) = deno::resolve_tag(tracker_ref, github_token).await?;
                let mut fetch = deno::sources();
                for source in &mut fetch.sources {
                    let SourceProducer::Fetch { urls } = &mut source.producer else {
                        continue;
                    };
                    for url in urls.iter_mut() {
                        *url = url.replace("/latest/download/", &format!("/download/{tag}/"));
                    }
                }
                (
                    fetch,
                    ResolvedToolMetadata {
                        human_readable_version: tag.clone(),
                        canonical_version: commit_hash.clone(),
                        metadata_cached: mc,
                        metadata_fetch_count: 0,
                        resolved_tag: Some(tag.clone()),
                        resolved_version: Some(tag),
                        resolved_vcs_hash: Some(commit_hash),
                        warnings: Vec::new(),
                    },
                )
            }
        }
        n if n.eq_ignore_ascii_case("rsgain") => {
            if let Some(tag) = pinned_tag(version_target) {
                resolve_pinned_github_tool(
                    "complexlogic",
                    "rsgain",
                    tag,
                    tracker_ref,
                    rsgain::sources_for_release,
                    github_token,
                )
                .await?
            } else {
                let (tag, commit_hash, mc) = rsgain::resolve_tag(tracker_ref, github_token).await?;
                let version = tag.strip_prefix('v').unwrap_or(&tag).to_string();
                let mut fetch = rsgain::sources();
                for source in &mut fetch.sources {
                    let SourceProducer::Fetch { urls } = &mut source.producer else {
                        continue;
                    };
                    for url in urls.iter_mut() {
                        *url = url
                            .replace("/latest/download/", &format!("/download/{tag}/"))
                            .replace("rsgain-latest", &format!("rsgain-{version}"));
                    }
                }
                (
                    fetch,
                    ResolvedToolMetadata {
                        human_readable_version: tag.clone(),
                        canonical_version: commit_hash.clone(),
                        metadata_cached: mc,
                        metadata_fetch_count: 0,
                        resolved_tag: Some(tag.clone()),
                        resolved_version: Some(tag),
                        resolved_vcs_hash: Some(commit_hash),
                        warnings: Vec::new(),
                    },
                )
            }
        }
        n if n.eq_ignore_ascii_case("media-tagger") => {
            let canonical = crate::global::MEDIAPM_GIT_HASH.to_string();
            let hr = format!("{}+{}", env!("CARGO_PKG_VERSION"), canonical);
            let current_exe = std::env::current_exe().map_err(|e| {
                mediapm_conductor::ConductorError::Workflow(format!(
                    "tool {tool_name}: cannot determine current executable: {e}"
                ))
            })?;
            (
                fallback::mediapm_builtin_fetch(
                    "media-tagger",
                    &current_exe,
                    fallback::PayloadBuildProfile::current(),
                    generator.is_some(),
                ),
                ResolvedToolMetadata {
                    human_readable_version: hr,
                    canonical_version: canonical.clone(),
                    metadata_cached: false,
                    metadata_fetch_count: 0,
                    // WHY: media-tagger is a mediapm builtin payload tool (the mediapm
                    // binary is provisioned as its payload); there is no upstream
                    // tagged release to resolve.
                    resolved_tag: None,
                    resolved_version: Some(env!("CARGO_PKG_VERSION").to_string()),
                    resolved_vcs_hash: Some(canonical),
                    warnings: Vec::new(),
                },
            )
        }
        n if n.eq_ignore_ascii_case("import") => {
            let canonical = crate::global::MEDIAPM_GIT_HASH.to_string();
            let hr = format!("{}+{}", env!("CARGO_PKG_VERSION"), canonical);
            (
                import::sources(),
                ResolvedToolMetadata {
                    human_readable_version: hr,
                    canonical_version: canonical.clone(),
                    metadata_cached: false,
                    metadata_fetch_count: 0,
                    // WHY: import is a conductor builtin; no upstream release to resolve.
                    resolved_tag: None,
                    resolved_version: Some(env!("CARGO_PKG_VERSION").to_string()),
                    resolved_vcs_hash: Some(canonical),
                    warnings: Vec::new(),
                },
            )
        }
        #[cfg(feature = "media-tag-edit")]
        n if n.eq_ignore_ascii_case(
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ) =>
        {
            let canonical = crate::global::MEDIAPM_GIT_HASH.to_string();
            let hr = format!("{}+{}", env!("CARGO_PKG_VERSION"), canonical);
            let current_exe = std::env::current_exe().map_err(|e| {
                mediapm_conductor::ConductorError::Workflow(format!(
                    "tool {tool_name}: cannot determine current executable: {e}"
                ))
            })?;
            (
                fallback::mediapm_builtin_fetch(
                    crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
                    &current_exe,
                    fallback::PayloadBuildProfile::current(),
                    generator.is_some(),
                ),
                ResolvedToolMetadata {
                    human_readable_version: hr,
                    canonical_version: canonical.clone(),
                    metadata_cached: false,
                    metadata_fetch_count: 0,
                    // WHY: media-tag-edit is a mediapm builtin payload tool (the mediapm
                    // binary is provisioned as its payload); there is no upstream
                    // tagged release to resolve.
                    resolved_tag: None,
                    resolved_version: Some(env!("CARGO_PKG_VERSION").to_string()),
                    resolved_vcs_hash: Some(canonical),
                    warnings: Vec::new(),
                },
            )
        }
        n if n.eq_ignore_ascii_case("sd") => {
            if let Some(tag) = pinned_tag(version_target) {
                resolve_pinned_github_tool(
                    "chmln",
                    "sd",
                    tag,
                    tracker_ref,
                    sd::sources_for_release,
                    github_token,
                )
                .await?
            } else {
                let (tag, commit_hash, mc) = sd::resolve_tag(tracker_ref, github_token).await?;
                let mut fetch = sd::sources();
                for source in &mut fetch.sources {
                    let SourceProducer::Fetch { urls } = &mut source.producer else {
                        continue;
                    };
                    for url in urls.iter_mut() {
                        *url = url
                            .replace("/latest/download/", &format!("/download/{tag}/"))
                            .replace("sd-latest", &format!("sd-{tag}"));
                    }
                }
                (
                    fetch,
                    ResolvedToolMetadata {
                        human_readable_version: tag.clone(),
                        canonical_version: commit_hash.clone(),
                        metadata_cached: mc,
                        metadata_fetch_count: 0,
                        resolved_tag: Some(tag.clone()),
                        resolved_version: Some(tag),
                        resolved_vcs_hash: Some(commit_hash),
                        warnings: Vec::new(),
                    },
                )
            }
        }
        _ => {
            return Err(mediapm_conductor::ConductorError::Workflow(format!(
                "tool {tool_name}: no provider registered for resolution"
            )));
        }
    };
    if let Some(tracker) = tracker_ref {
        metadata.metadata_fetch_count = tracker.lookup_count();
        // A stale metadata entry served after a failed request is a
        // non-fatal notice: prefix the tool id so the sync warning is
        // actionable on its own.
        metadata.warnings = tracker
            .warnings()
            .into_iter()
            .map(|warning| format!("tool {tool_name}: {warning}"))
            .collect();
    }
    if generator.is_some() {
        wrap_generated_fallback(&mut fetch, tool_name);
    }
    Ok((fetch, metadata))
}

#[cfg(test)]
mod tests_github_api_retry;
#[cfg(test)]
mod tests_github_auth;
#[cfg(test)]
mod tests_stale_metadata;
#[cfg(test)]
mod tests_version_targeting;

/// Provider tests, including the ones that drive a `MEDIAPM_*` seam.
///
/// A test that sets a seam variable runs in a debug build — the build that
/// reads the variable — and takes the process env lock while it reads, so no
/// sibling can observe a half-installed seam. Every workspace gate builds in
/// debug, so those tests run wherever the suite runs.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::example_isolation::lock_process_env;

    /// The payload README's OS order restates the platform matrix because
    /// `mediapm-conductor` does not depend on `mediapm-platforms`.
    ///
    /// The restatement is only safe while it matches, and this crate depends
    /// on both, so the mirror is checked here rather than in either crate
    /// alone.
    #[test]
    fn payload_readme_os_order_matches_the_platform_matrix() {
        let matrix: Vec<&str> =
            mediapm_platforms::PLATFORMS.iter().map(|platform| platform.os).collect();
        assert_eq!(
            mediapm_conductor::tools::provider::PAYLOAD_README_OS_ORDER.to_vec(),
            matrix,
            "the payload README order must mirror mediapm_platforms::PLATFORMS"
        );
    }

    /// Whether a tool id resolves with no fetchable payload sources.
    ///
    /// Only conductor builtins with no payload resolve to an empty source list.
    fn has_no_fetch_sources(name: &str) -> bool {
        matches!(
            crate::tools::preset::payload_source_for_tool_id(name),
            crate::tools::preset::PayloadSource::NoPayload
        )
    }

    #[tokio::test]
    async fn resolve_tool_fetch_routes_all_tools() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        seed_all_tools_metadata(&cache, "default").await;

        let assert_hash_tool =
            |meta: &ResolvedToolMetadata, canonical: &str, tag: &str, hash: &str| {
                assert_eq!(meta.canonical_version, canonical);
                assert_eq!(meta.resolved_tag.as_deref(), Some(tag));
                assert_eq!(meta.resolved_version.as_deref(), Some(tag));
                assert_eq!(meta.resolved_vcs_hash.as_deref(), Some(hash));
            };
        let assert_builtin = |name: &str, meta: &ResolvedToolMetadata| {
            assert!(
                !meta.canonical_version.is_empty(),
                "{name} canonical_version should not be empty"
            );
            assert_eq!(meta.resolved_tag, None);
            assert_eq!(meta.resolved_version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
            assert_eq!(meta.resolved_vcs_hash.as_deref(), Some(crate::global::MEDIAPM_GIT_HASH));
        };

        for name in &[
            "ffmpeg",
            "yt-dlp",
            "deno",
            "rsgain",
            "media-tagger",
            "import",
            "sd",
            #[cfg(feature = "media-tag-edit")]
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ] {
            let result =
                resolve_tool_fetch(name, &VersionSpec::Latest, Some((&*cache, "default")), None)
                    .await;
            assert!(result.is_ok(), "tool {name}: resolve should succeed");
            let (fetch, metadata) = result.unwrap();
            assert_eq!(fetch.tool_id, *name, "tool_id should match input name");
            match *name {
                "yt-dlp" => assert_hash_tool(
                    &metadata,
                    "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
                    "2025.07.15",
                    "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
                ),
                "ffmpeg" => {
                    assert_eq!(
                        metadata.canonical_version,
                        "autobuild-2025-07-15-12-00+1759500000_N-127260-g7bc3576910"
                    );
                    assert_eq!(
                        metadata.resolved_tag.as_deref(),
                        Some("autobuild-2025-07-15-12-00")
                    );
                    // WHY: no single version identifies the mixed
                    // FFmpeg-Builds+martin-riedl+jellyfin artifact set, and the FFmpeg-Builds
                    // build-repo hash is not the upstream ffmpeg source hash.
                    assert_eq!(metadata.resolved_version, None);
                    assert_eq!(metadata.resolved_vcs_hash, None);
                }
                "deno" => assert_hash_tool(
                    &metadata,
                    "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
                    "v2.2.12",
                    "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
                ),
                "rsgain" => assert_hash_tool(
                    &metadata,
                    "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2",
                    "v3.7",
                    "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2",
                ),
                "sd" => assert_hash_tool(
                    &metadata,
                    "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3",
                    "v1.1.0",
                    "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3",
                ),
                "media-tagger" | "import" => assert_builtin(name, &metadata),
                #[cfg(feature = "media-tag-edit")]
                name if name == crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID => {
                    assert_builtin(name, &metadata);
                }
                _ => unreachable!(),
            }
            if has_no_fetch_sources(name) {
                // No downloadable payload to fetch: conductor builtins have no payload.
                assert!(
                    fetch.sources.is_empty(),
                    "tool {name}: expected no fetch sources, got {:?}",
                    fetch.sources
                );
            } else {
                assert!(!fetch.sources.is_empty(), "tool {name}: should have at least one source");
            }
        }
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_tool_fetch_rejects_unknown() {
        let _env = lock_process_env();
        let result = resolve_tool_fetch("no-such-tool", &VersionSpec::Latest, None, None).await;
        assert!(result.is_err(), "unknown tool should return error");
    }

    /// Seeds the jellyfin macOS repository lookups, so a test that resolves
    /// ffmpeg never reaches the live repository: the directory index, which
    /// names the newest build line, and both architectures' pointer files,
    /// which name the archives.
    ///
    /// Every key is built from [`ffmpeg::jellyfin_base`] rather than from the
    /// production host: the resolve reads that base, so a seed naming the real
    /// host would miss under a redirected seam and send the test to the
    /// network.
    async fn seed_jellyfin_metadata(cache: &ToolDownloadCache, domain: &str) {
        let base = ffmpeg::jellyfin_base();
        cache
            .store_bytes(
                domain,
                &format!("{base}/files/ffmpeg/macos/"),
                b"<a href=\"latest-7.x/\">latest-7.x/</a><a href=\"latest-8.x/\">latest-8.x/</a>",
            )
            .await;
        cache
            .store_bytes(
                domain,
                &format!("{base}/files/ffmpeg/macos/latest-8.x/arm64/macarm64-gpl.txt"),
                b"jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz\n",
            )
            .await;
        cache
            .store_bytes(
                domain,
                &format!("{base}/files/ffmpeg/macos/latest-8.x/x86_64/mac64-gpl.txt"),
                b"jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz\n",
            )
            .await;
    }

    /// The asset names the seeded FFmpeg-Builds autobuild tag publishes.
    ///
    /// Shared and non-shared for Windows and Linux, in the order upstream lists
    /// them. These are the four basenames the `latest/download` aliases also
    /// carry, so a tag asset and its alias differ only in the path.
    const FFMPEG_AUTOBUILD_ASSETS: &str = concat!(
        "ffmpeg-master-latest-win64-gpl-shared.zip\n",
        "ffmpeg-master-latest-win64-gpl.zip\n",
        "ffmpeg-master-latest-linux64-gpl-shared.tar.xz\n",
        "ffmpeg-master-latest-linux64-gpl.tar.xz",
    );

    /// Seeds the asset list the seeded FFmpeg-Builds autobuild tag publishes.
    ///
    /// The resolve reads this list through `resolve_release_asset_names`, whose
    /// cache key is the release-by-tag API URL. A missing seed is not a resolve
    /// failure, because the `latest/download` aliases still form a chain, but it
    /// does reach the network, which is what the provider tests must never do.
    async fn seed_ffmpeg_tag_assets(cache: &ToolDownloadCache, domain: &str, api: &str) {
        let key = format!(
            "{api}/repos/FFmpeg-Builds/FFmpeg-Builds/releases/tags/autobuild-2025-07-15-12-00"
        );
        cache.store_bytes(domain, &key, FFMPEG_AUTOBUILD_ASSETS.as_bytes()).await;
    }

    /// Seeds the metadata cache every network-backed managed tool resolves
    /// through, so a test can walk all of them without reaching the network:
    /// the four GitHub release lookups the tag-resolving tools read, the
    /// `FFmpeg-Builds` autobuild listing, its tag asset list, and the
    /// martin-riedl leg the ffmpeg chain probes, and the jellyfin repository
    /// lookups behind [`seed_jellyfin_metadata`].
    ///
    /// `{tag}\n{hash}` is the shape `resolve_latest_github_tag` stores, so one
    /// entry carries both the tag and the commit hash it dereferences to; the
    /// autobuild and martin-riedl lookups store a bare tag, and the tag asset
    /// list stores one name per line.
    ///
    /// Every key is built from the seam base the resolve reads —
    /// [`github_api_base`] and [`ffmpeg::martin_riedl_base`] — so a test that
    /// redirects the seams seeds the URLs the resolve will actually look up.
    async fn seed_all_tools_metadata(cache: &ToolDownloadCache, domain: &str) {
        let api = github_api_base();
        for (repo, tag, hash) in [
            ("yt-dlp/yt-dlp", "2025.07.15", "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0"),
            ("denoland/deno", "v2.2.12", "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1"),
            ("complexlogic/rsgain", "v3.7", "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2"),
            ("chmln/sd", "v1.1.0", "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3"),
        ] {
            let api_url = format!("{api}/repos/{repo}/releases/latest");
            cache.store_bytes(domain, &api_url, format!("{tag}\n{hash}").as_bytes()).await;
        }
        cache
            .store_bytes(
                domain,
                &format!("{api}/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10"),
                b"autobuild-2025-07-15-12-00",
            )
            .await;
        seed_ffmpeg_tag_assets(cache, domain, &api).await;
        cache
            .store_bytes(
                domain,
                &format!(
                    "{}/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
                    ffmpeg::martin_riedl_base()
                ),
                b"1759500000_N-127260-g7bc3576910",
            )
            .await;
        seed_jellyfin_metadata(cache, domain).await;
    }

    /// Seeded metadata cache for a single tool's resolved fields, avoiding real
    /// API calls.
    ///
    /// The ffmpeg keys come from the same seam bases the resolve reads
    /// ([`github_api_base`], [`ffmpeg::martin_riedl_base`],
    /// [`ffmpeg::jellyfin_base`]), so a test that redirects a seam still finds
    /// its own seeds.
    async fn seed_metadata_cache(
        tool_name: &str,
    ) -> (ToolDownloadCache, mediapm_utils::temp::ManagedTempDir) {
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        let (urls, values): (Vec<String>, Vec<&[u8]>) = match tool_name {
            "ffmpeg" => {
                let api = github_api_base();
                let martin_riedl = ffmpeg::martin_riedl_base();
                let jellyfin = ffmpeg::jellyfin_base();
                (
                    vec![
                        format!("{api}/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10"),
                        format!("{martin_riedl}/redirect/latest/macos/arm64/snapshot/ffmpeg.zip"),
                        format!("{jellyfin}/files/ffmpeg/macos/"),
                        format!("{jellyfin}/files/ffmpeg/macos/latest-8.x/arm64/macarm64-gpl.txt"),
                        format!("{jellyfin}/files/ffmpeg/macos/latest-8.x/x86_64/mac64-gpl.txt"),
                    ],
                    vec![
                        b"autobuild-2025-07-15-12-00",
                        b"1759500000_N-127260-g7bc3576910",
                        b"<a href=\"latest-8.x/\">latest-8.x/</a>",
                        b"jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz\n",
                        b"jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz\n",
                    ],
                )
            }
            _ => (vec![], vec![]),
        };
        for (url, value) in urls.into_iter().zip(values) {
            cache.store_bytes("default", &url, value).await;
        }
        if tool_name == "ffmpeg" {
            seed_ffmpeg_tag_assets(&cache, "default", &github_api_base()).await;
        }
        (cache, temp_dir)
    }

    #[tokio::test]
    async fn resolve_tool_fetch_ffmpeg_leaves_version_and_vcs_hash_none() {
        let _env = lock_process_env();
        // Regression: ffmpeg's resolved_version and resolved_vcs_hash must stay
        // None by design (mixed FFmpeg-Builds + martin-riedl + jellyfin sources; no single
        // version or upstream VCS hash identifies the artifact set). See the
        // why-empty rationale in the ffmpeg provider module doc.
        let (cache, _tmp) = seed_metadata_cache("ffmpeg").await;
        let (_, metadata) =
            resolve_tool_fetch("ffmpeg", &VersionSpec::Latest, Some((&*cache, "default")), None)
                .await
                .expect("ffmpeg resolve should succeed");
        assert_eq!(metadata.resolved_tag.as_deref(), Some("autobuild-2025-07-15-12-00"));
        assert!(
            metadata.metadata_cached,
            "the seeded cache must serve every ffmpeg lookup; a false here means a test \
             reached the network"
        );
        // The resolve bar's item total, and the number the progress-output and
        // tool-provisioning instructions both name: the FFmpeg-Builds tag, the
        // tag asset list, the martin-riedl build probe, the jellyfin index, and one
        // pointer file per macOS arch. A new lookup must fail here, not silently
        // make those docs wrong.
        assert_eq!(
            metadata.metadata_fetch_count, 6,
            "ffmpeg resolves 6 metadata lookups (FFmpeg-Builds tag + tag asset list + martin-riedl \
             probe + jellyfin index + one pointer file per macOS arch)"
        );
        // WHY: no single version identifies the mixed FFmpeg-Builds,
        // martin-riedl, and jellyfin artifact set.
        assert_eq!(metadata.resolved_version, None);
        // WHY: the FFmpeg-Builds build-repo hash is not the upstream ffmpeg source hash.
        assert_eq!(metadata.resolved_vcs_hash, None);
        cache.shutdown().await;
    }

    /// The resolved macOS leg is threaded from the resolve into the sources:
    /// both macOS permalink sources carry it as their content-cache identity,
    /// so a permalink whose build rotated is a cache miss rather than the
    /// older build's payload served under the new build's name. Seeded
    /// metadata only — the leg comes from the seeded permalink entry, not the
    /// network.
    #[tokio::test]
    async fn resolve_tool_fetch_ffmpeg_threads_the_leg_into_the_permalink_identities() {
        let _env = lock_process_env();
        let (cache, _tmp) = seed_metadata_cache("ffmpeg").await;
        let (fetch, metadata) =
            resolve_tool_fetch("ffmpeg", &VersionSpec::Latest, Some((&*cache, "default")), None)
                .await
                .expect("ffmpeg resolve should succeed");

        let leg = "1759500000_N-127260-g7bc3576910";
        assert!(
            metadata.canonical_version.ends_with(&format!("+{leg}")),
            "the seeded permalink entry is the leg this test keys against: {}",
            metadata.canonical_version
        );
        for source in fetch.sources.iter().filter(|source| source.os == "macos") {
            assert_eq!(
                source.identity.as_deref(),
                Some(leg),
                "each macOS permalink source records the resolved leg as its cache identity"
            );
        }
        cache.shutdown().await;
    }

    /// The resolved `FFmpeg-Builds` autobuild tag is threaded from the resolve into the
    /// Windows and Linux sources: both fetch a `releases/latest/download`
    /// alias whose asset is replaced when upstream rotates, so each carries the
    /// tag as its content-cache identity, and a rotated tag is a cache miss
    /// rather than the previous build's bytes served under the new tag's name.
    /// Seeded metadata only — the tag comes from the seeded `FFmpeg-Builds` entry, not
    /// the network.
    #[tokio::test]
    async fn resolve_tool_fetch_ffmpeg_threads_the_autobuild_tag_into_the_alias_identities() {
        let _env = lock_process_env();
        let (cache, _tmp) = seed_metadata_cache("ffmpeg").await;
        let (fetch, metadata) =
            resolve_tool_fetch("ffmpeg", &VersionSpec::Latest, Some((&*cache, "default")), None)
                .await
                .expect("ffmpeg resolve should succeed");

        let tag =
            metadata.resolved_tag.as_deref().expect("the seeded FFmpeg-Builds tag is resolved");
        assert_eq!(tag, "autobuild-2025-07-15-12-00", "the seeded tag is what the aliases key");
        for source in fetch.sources.iter().filter(|source| source.os != "macos") {
            assert_eq!(
                source.identity.as_deref(),
                Some(tag),
                "each FFmpeg-Builds alias source records the resolved autobuild tag \
                 as its cache identity"
            );
        }
        cache.shutdown().await;
    }

    async fn read_http_request_path(socket: &mut tokio::net::TcpStream) -> String {
        use tokio::io::AsyncReadExt;
        let mut buf = vec![0u8; 8192];
        let mut read = 0usize;
        loop {
            let n = socket.read(&mut buf[read..]).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            read += n;
            if buf[..read].windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
            if read == buf.len() {
                buf.resize(buf.len() * 2, 0);
            }
        }
        let request = String::from_utf8_lossy(&buf[..read]);
        request.lines().next().unwrap_or("").split_whitespace().nth(1).unwrap_or("").to_owned()
    }

    async fn spawn_ffmpeg_overlap_github_server(
        tag_jellyfin_gate: std::sync::Arc<tokio::sync::Barrier>,
        assets_leg_gate: std::sync::Arc<tokio::sync::Barrier>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let tag_gate = std::sync::Arc::clone(&tag_jellyfin_gate);
                let assets_gate = std::sync::Arc::clone(&assets_leg_gate);
                tokio::spawn(async move {
                    let path = read_http_request_path(&mut socket).await;
                    let (status, body) = if path
                        .starts_with("/repos/FFmpeg-Builds/FFmpeg-Builds/releases?")
                    {
                        tag_gate.wait().await;
                        ("200 OK", r#"[{"tag_name":"autobuild-2025-07-15-12-00"}]"#.to_string())
                    } else if path.starts_with("/repos/FFmpeg-Builds/FFmpeg-Builds/releases/tags/")
                    {
                        assets_gate.wait().await;
                        (
                            "200 OK",
                            r#"{"tag_name":"autobuild-2025-07-15-12-00","assets":[{"name":"ffmpeg-master-latest-win64-gpl.zip"},{"name":"ffmpeg-master-latest-linux64-gpl.tar.xz"}]}"#.to_string(),
                        )
                    } else {
                        ("404 Not Found", String::new())
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (addr, server)
    }

    async fn spawn_ffmpeg_overlap_jellyfin_server(
        index_gate: std::sync::Arc<tokio::sync::Barrier>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let index_gate = std::sync::Arc::clone(&index_gate);
                tokio::spawn(async move {
                    let path = read_http_request_path(&mut socket).await;
                    let (status, body) = if path == "/files/ffmpeg/macos/" {
                        index_gate.wait().await;
                        ("200 OK", "<a href=\"latest-8.x/\">latest-8.x/</a>".to_string())
                    } else if path.ends_with("macarm64-gpl.txt") {
                        (
                            "200 OK",
                            "jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz\n".to_string(),
                        )
                    } else if path.ends_with("mac64-gpl.txt") {
                        (
                            "200 OK",
                            "jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz\n".to_string(),
                        )
                    } else {
                        ("404 Not Found", String::new())
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (addr, server)
    }

    async fn spawn_ffmpeg_overlap_martin_server(
        leg_gate: std::sync::Arc<tokio::sync::Barrier>,
        build_id: &'static str,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let martin_base = format!("http://{addr}");
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let leg_gate = std::sync::Arc::clone(&leg_gate);
                let martin_base = martin_base.clone();
                tokio::spawn(async move {
                    let path = read_http_request_path(&mut socket).await;
                    let response = if path == "/redirect/latest/macos/arm64/snapshot/ffmpeg.zip" {
                        leg_gate.wait().await;
                        let location =
                            format!("{martin_base}/download/macos/arm64/{build_id}/ffmpeg.zip");
                        format!(
                            "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        )
                    } else if path == format!("/download/macos/arm64/{build_id}/ffmpeg.zip") {
                        let body = "ffmpeg";
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    } else {
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    };
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (addr, server)
    }

    /// The ffmpeg resolve overlaps independent work in two phases:
    /// autobuild tag lookup runs with the jellyfin fallback resolve, then the
    /// autobuild asset lookup runs with the macOS leg probe. Each pair gates on
    /// a shared barrier so a serial implementation would block the first request
    /// while never issuing the second, tripping the bounded timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resolve_tool_fetch_ffmpeg_overlaps_independent_lookups() {
        let tag_jellyfin_gate = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let assets_leg_gate = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let (github_addr, github_server) = spawn_ffmpeg_overlap_github_server(
            std::sync::Arc::clone(&tag_jellyfin_gate),
            std::sync::Arc::clone(&assets_leg_gate),
        )
        .await;

        // Jellyfin: index gates with tag lookup; pointers answer normally.
        let (jellyfin_addr, jellyfin_server) =
            spawn_ffmpeg_overlap_jellyfin_server(std::sync::Arc::clone(&tag_jellyfin_gate)).await;

        // martin-riedl: the leg probe gates with assets, then redirects to a
        // versioned download URL whose path carries the build id.
        let build_id = "1759500000_N-127260-g7bc3576910";
        let (martin_addr, martin_server) =
            spawn_ffmpeg_overlap_martin_server(std::sync::Arc::clone(&assets_leg_gate), build_id)
                .await;

        let _env = lock_process_env();
        // SAFETY: the env lock the guard holds scopes these process-global
        // seams to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(GITHUB_API_BASE_ENV, format!("http://{github_addr}"));
            std::env::set_var("MEDIAPM_JELLYFIN_BASE", format!("http://{jellyfin_addr}"));
            std::env::set_var("MEDIAPM_MARTIN_RIEDL_BASE", format!("http://{martin_addr}"));
        }

        let resolved = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            resolve_tool_fetch("ffmpeg", &VersionSpec::Latest, None, None),
        )
        .await
        .expect("independent ffmpeg lookups must overlap; a serial resolve deadlocks on the gates")
        .expect("ffmpeg resolve should succeed");

        let (fetch, metadata) = resolved;
        assert_eq!(metadata.resolved_tag.as_deref(), Some("autobuild-2025-07-15-12-00"));
        assert_eq!(metadata.resolved_version, None);
        assert_eq!(metadata.resolved_vcs_hash, None);
        assert!(
            !metadata.metadata_cached,
            "no metadata cache was provided, so lookups were not cache hits"
        );
        assert_eq!(
            metadata.metadata_fetch_count, 0,
            "no metadata tracker was provided, so no lookup count was recorded"
        );
        assert!(
            metadata.canonical_version.ends_with(&format!("+{build_id}")),
            "the leg probe result must flow into the canonical version: {}",
            metadata.canonical_version
        );
        let macos: Vec<&mediapm_conductor::tools::provider::ResolvedSource> =
            fetch.sources.iter().filter(|s| s.os == "macos").collect();
        assert_eq!(macos.len(), 2, "both macOS arches remain present");
        assert_eq!(macos[0].arch, "aarch64");
        assert_eq!(macos[1].arch, "x86_64");
        for source in &macos {
            assert_eq!(source.identity.as_deref(), Some(build_id));
        }
        let win = fetch.sources.iter().find(|s| s.os == "windows").expect("windows source");
        assert_eq!(win.identity.as_deref(), Some("autobuild-2025-07-15-12-00"));

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(GITHUB_API_BASE_ENV);
            std::env::remove_var("MEDIAPM_JELLYFIN_BASE");
            std::env::remove_var("MEDIAPM_MARTIN_RIEDL_BASE");
        }
        github_server.abort();
        jellyfin_server.abort();
        martin_server.abort();
    }

    #[tokio::test]
    async fn resolve_tool_fetch_media_tagger_leaves_tag_none() {
        let _env = lock_process_env();
        // Regression: media-tagger's resolved_tag must stay None by design
        // (builtin shipped inside mediapm; no upstream tag exists).
        // resolved_version and resolved_vcs_hash identify the mediapm build.
        let (cache, _tmp) = seed_metadata_cache("media-tagger").await;
        let (_, metadata) = resolve_tool_fetch(
            "media-tagger",
            &VersionSpec::Latest,
            Some((&*cache, "default")),
            None,
        )
        .await
        .expect("media-tagger resolve should succeed");
        // WHY: media-tagger is a builtin; there is no upstream tag.
        assert_eq!(metadata.resolved_tag, None);
        assert_eq!(metadata.resolved_version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
        assert_eq!(metadata.resolved_vcs_hash.as_deref(), Some(crate::global::MEDIAPM_GIT_HASH));
        cache.shutdown().await;
    }

    /// A release document that cannot be read shortens the Windows and Linux
    /// legs to their aliases instead of failing the resolve.
    ///
    /// The autobuild tag resolves from the cache and the macOS legs from their
    /// usual seeds, while the tag asset list is left unseeded and the API base
    /// points at a server with no routes: the release-by-tag request answers
    /// 404, which is the unreadable-document case. The aliases are the whole
    /// fallback contract, so a resolve that failed here would take ffmpeg down
    /// for a document the chain can do without.
    #[tokio::test]
    async fn resolve_tool_fetch_ffmpeg_falls_back_to_the_aliases_without_an_asset_list() {
        let _env = lock_process_env();
        let server = wiremock::MockServer::start().await;
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(GITHUB_API_BASE_ENV, server.uri());
        }

        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        let api = server.uri();
        cache
            .store_bytes(
                "default",
                &format!("{api}/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10"),
                b"autobuild-2025-07-15-12-00",
            )
            .await;
        cache
            .store_bytes(
                "default",
                &format!(
                    "{}/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
                    ffmpeg::martin_riedl_base()
                ),
                b"1759500000_N-127260-g7bc3576910",
            )
            .await;
        seed_jellyfin_metadata(&cache, "default").await;

        let resolved =
            resolve_tool_fetch("ffmpeg", &VersionSpec::Latest, Some((&*cache, "default")), None)
                .await;

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(GITHUB_API_BASE_ENV);
        }

        let (fetch, metadata) =
            resolved.expect("an unreadable asset list must not fail the resolve");
        assert_eq!(
            metadata.resolved_tag.as_deref(),
            Some("autobuild-2025-07-15-12-00"),
            "the tag still resolves, so the aliases have a version to key"
        );
        for source in fetch.sources.iter().filter(|source| source.os != "macos") {
            let SourceProducer::Fetch { urls } = &source.producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(
                urls.len(),
                2,
                "{}: the two aliases are the whole chain, got {urls:?}",
                source.os
            );
            for url in urls {
                assert!(
                    url.contains("/releases/latest/download/ffmpeg-master-latest-"),
                    "{}: a degraded leg holds aliases only: {url}",
                    source.os
                );
            }
            assert!(
                !urls[0].contains("-shared") && urls[1].contains("-shared"),
                "{}: the non-shared alias still leads the shared one: {urls:?}",
                source.os
            );
        }
        cache.shutdown().await;
    }

    /// A single lookup that misses the metadata cache makes the whole resolve
    /// report `false`.
    ///
    /// `metadata_cached` is the AND of the four per-lookup flags, because the
    /// resolve bar renders its `N cached` list from it: a partially warm cache
    /// that reported `true` would claim every one of the six lookups was a hit.
    /// The tag asset list is the one lookup left unseeded here, and the API base
    /// answers every route with 404, so that read fails and degrades to the
    /// aliases. The rest of the cache is warm and the resolve still succeeds,
    /// which is what makes this a partial cache rather than a failed resolve.
    #[tokio::test]
    async fn resolve_tool_fetch_ffmpeg_reports_uncached_when_one_lookup_misses() {
        let _env = lock_process_env();
        let server = wiremock::MockServer::start().await;
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(GITHUB_API_BASE_ENV, server.uri());
        }

        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        let api = server.uri();
        cache
            .store_bytes(
                "default",
                &format!("{api}/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10"),
                b"autobuild-2025-07-15-12-00",
            )
            .await;
        cache
            .store_bytes(
                "default",
                &format!(
                    "{}/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
                    ffmpeg::martin_riedl_base()
                ),
                b"1759500000_N-127260-g7bc3576910",
            )
            .await;
        seed_jellyfin_metadata(&cache, "default").await;

        let resolved =
            resolve_tool_fetch("ffmpeg", &VersionSpec::Latest, Some((&*cache, "default")), None)
                .await;

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(GITHUB_API_BASE_ENV);
        }

        let (fetch, metadata) = resolved.expect("a missing asset list must not fail the resolve");
        assert!(
            !metadata.metadata_cached,
            "five of six lookups were cache hits, so the resolve is not fully cached"
        );
        assert_eq!(
            metadata.metadata_fetch_count, 6,
            "the missed asset list is still one of the six lookups"
        );
        for source in fetch.sources.iter().filter(|source| source.os != "macos") {
            let SourceProducer::Fetch { urls } = &source.producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(urls.len(), 2, "{}: the degraded leg holds the two aliases", source.os);
        }
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_tool_fetch_each_fetched_tool_covers_three_oses() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();

        // Pre-seed metadata cache to avoid real API calls.
        // Cache format is "{tag}\n{hash}" for resolve_latest_github_tag and plain "{tag}" for autobuild/ martin-riedl build id.
        for (api_url, tag, hash) in &[
            (
                "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest",
                "2025.07.15",
                "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
            ),
            (
                "https://api.github.com/repos/denoland/deno/releases/latest",
                "v2.2.12",
                "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
            ),
            (
                "https://api.github.com/repos/complexlogic/rsgain/releases/latest",
                "v3.7",
                "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2",
            ),
            (
                "https://api.github.com/repos/chmln/sd/releases/latest",
                "v1.1.0",
                "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3",
            ),
        ] {
            cache.store_bytes("default", api_url, format!("{tag}\n{hash}").as_bytes()).await;
        }
        // ffmpeg: autobuild tag + martin-riedl macOS-leg build id
        cache
            .store_bytes(
                "default",
                "https://api.github.com/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10",
                b"autobuild-2025-07-15-12-00",
            )
            .await;
        seed_ffmpeg_tag_assets(&cache, "default", "https://api.github.com").await;
        cache
            .store_bytes(
                "default",
                "https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
                b"1759500000_N-127260-g7bc3576910",
            )
            .await;

        seed_jellyfin_metadata(&cache, "default").await;

        // No-fetch-source media tools (conductor builtins / mediapm builtins)
        // have no external OS payload sources to assert here.
        let expected_oses = ["windows", "linux", "macos"];
        let mut expected_canonicals: std::collections::BTreeMap<&str, &str> = [
            ("ffmpeg", "autobuild-2025-07-15-12-00+1759500000_N-127260-g7bc3576910"),
            ("yt-dlp", "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0"),
            ("deno", "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1"),
            ("rsgain", "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2"),
            ("sd", "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3"),
        ]
        .into_iter()
        .collect();
        #[cfg(feature = "media-tag-edit")]
        expected_canonicals.insert(
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
            crate::global::MEDIAPM_GIT_HASH,
        );
        #[cfg(feature = "media-tagger")]
        expected_canonicals.insert("media-tagger", crate::global::MEDIAPM_GIT_HASH);
        let mut checked = 0usize;
        for name in crate::tools::preset::media_tool_ids() {
            if !matches!(
                crate::tools::preset::payload_source_for_tool_id(name),
                crate::tools::preset::PayloadSource::Fetch
            ) {
                continue;
            }
            let expected_canonical = expected_canonicals.get(name).unwrap_or_else(|| {
                panic!(
                    "fetch-source media tool {name} missing canonical/OS expectation in this test"
                )
            });
            let (fetch, metadata) =
                resolve_tool_fetch(name, &VersionSpec::Latest, Some((&*cache, "default")), None)
                    .await
                    .unwrap();
            assert_eq!(
                metadata.canonical_version, *expected_canonical,
                "tool {name}: canonical version mismatch"
            );
            let oses: Vec<&str> = fetch.sources.iter().map(|s| s.os.as_str()).collect();
            for expected_os in &expected_oses {
                assert!(
                    oses.contains(expected_os),
                    "tool {name}: missing source for OS {expected_os}; found OSes: {oses:?}"
                );
            }
            checked += 1;
        }
        assert_eq!(
            checked,
            expected_canonicals.len(),
            "expected to check every seeded fetch-source media tool canonical"
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "integration-style test seeds metadata caches and asserts concrete URLs for all tools"
    )]
    async fn resolve_tool_fetch_with_metadata_cache_produces_concrete_urls() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();

        // Pre-seed metadata cache with tag values for each tool.
        // Cache format is "{tag}\n{hash}" for resolve_latest_github_tag and plain "{tag}" for autobuild/ martin-riedl build id.
        let test_data: Vec<(&str, &str, &str, &str)> = vec![
            (
                "yt-dlp",
                "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest",
                "2025.07.15",
                "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
            ),
            (
                "deno",
                "https://api.github.com/repos/denoland/deno/releases/latest",
                "v2.2.12",
                "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
            ),
            (
                "rsgain",
                "https://api.github.com/repos/complexlogic/rsgain/releases/latest",
                "v3.7",
                "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2",
            ),
            (
                "sd",
                "https://api.github.com/repos/chmln/sd/releases/latest",
                "v1.1.0",
                "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3",
            ),
        ];

        for (_, api_url, tag, hash) in &test_data {
            cache.store_bytes("default", api_url, format!("{tag}\n{hash}").as_bytes()).await;
        }
        // ffmpeg: autobuild tag + martin-riedl macOS-leg build id
        cache
            .store_bytes(
                "default",
                "https://api.github.com/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10",
                b"autobuild-2025-07-15-12-00",
            )
            .await;
        seed_ffmpeg_tag_assets(&cache, "default", "https://api.github.com").await;
        cache
            .store_bytes(
                "default",
                "https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
                b"1759500000_N-127260-g7bc3576910",
            )
            .await;

        seed_jellyfin_metadata(&cache, "default").await;

        for (tool_name, _, tag, _hash) in &test_data {
            let (fetch, metadata) = resolve_tool_fetch(
                tool_name,
                &VersionSpec::Latest,
                Some((&*cache, "default")),
                None,
            )
            .await
            .unwrap();
            let canonical = metadata.canonical_version;
            assert_eq!(fetch.tool_id, *tool_name, "tool_id should match input name");
            // Canonical version is the git hash for GitHub-sourced tools.
            assert_ne!(
                canonical, *tag,
                "tool {tool_name}: canonical version should NOT be the tag",
            );
            assert!(!fetch.sources.is_empty(), "tool {tool_name}: should have at least one source");
            for source in &fetch.sources {
                let SourceProducer::Fetch { urls } = &source.producer else {
                    panic!("expected Fetch producer")
                };
                for url in urls {
                    // No URL should still contain the /latest/download/ placeholder,
                    // except ffmpeg's FFmpeg-Builds aliases, which trail the tag
                    // assets as the fallback.
                    assert!(
                        !url.contains("/latest/download/")
                            || (*tool_name == "ffmpeg" && url.contains("FFmpeg-Builds")),
                        "tool {tool_name}: URL {url} still contains placeholder /latest/download/",
                    );
                    // For all tools other than ffmpeg, the URL should contain the resolved tag.
                    if *tool_name != "ffmpeg" {
                        assert!(
                            url.contains(tag),
                            "tool {tool_name}: URL {url} does not contain resolved tag '{tag}'",
                        );
                    }
                }
                // ffmpeg's FFmpeg-Builds legs lead with the tag asset, so the
                // aliases behind it are the fallback rather than the source.
                if *tool_name == "ffmpeg"
                    && urls.first().is_some_and(|url| url.contains("FFmpeg-Builds"))
                {
                    assert!(
                        urls[0].contains("/releases/download/")
                            && !urls[0].contains("/latest/download/"),
                        "ffmpeg's FFmpeg-Builds leg must lead with a tag asset: {}",
                        urls[0]
                    );
                }
            }
        }

        // Also verify ffmpeg separately (different cache structure, composite canonical).
        {
            let (fetch, metadata) = resolve_tool_fetch(
                "ffmpeg",
                &VersionSpec::Latest,
                Some((&*cache, "default")),
                None,
            )
            .await
            .unwrap();
            let canonical = metadata.canonical_version;
            assert_eq!(fetch.tool_id, "ffmpeg");
            assert_eq!(
                canonical, "autobuild-2025-07-15-12-00+1759500000_N-127260-g7bc3576910",
                "ffmpeg canonical version mismatch"
            );
            assert!(!fetch.sources.is_empty(), "ffmpeg should have sources");
            // Each FFmpeg-Builds leg names the tag's non-shared asset first, then
            // its shared asset, then the two `latest/download` aliases; the
            // martin-riedl permalink and jellyfin fallback carry neither shape.
            for source in &fetch.sources {
                let SourceProducer::Fetch { urls } = &source.producer else {
                    panic!("expected Fetch producer")
                };
                if !urls.iter().any(|url| url.contains("FFmpeg-Builds")) {
                    continue;
                }
                assert_eq!(
                    urls.len(),
                    4,
                    "{}: two tag assets plus the two aliases, got {urls:?}",
                    source.os
                );
                for url in &urls[..2] {
                    assert!(
                        url.contains("/releases/download/autobuild-2025-07-15-12-00/"),
                        "{}: a tag asset is addressed by the resolved tag: {url}",
                        source.os
                    );
                }
                assert!(
                    !urls[0].contains("-shared") && urls[1].contains("-shared"),
                    "{}: the non-shared build is preferred within each pair: {urls:?}",
                    source.os
                );
                for url in &urls[2..] {
                    assert!(
                        url.contains("/releases/latest/download/ffmpeg-master-latest-"),
                        "{}: the aliases trail the tag assets: {url}",
                        source.os
                    );
                }
                assert!(
                    !urls[2].contains("-shared") && urls[3].contains("-shared"),
                    "{}: the non-shared alias comes before the shared one: {urls:?}",
                    source.os
                );
            }
        }
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_latest_github_tag_round_trip() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        let tracker = MetadataCacheTracker::new(&cache, "default");

        let owner = "testowner";
        let repo = "testrepo";
        let expected_tag = "v1.0.0";
        let expected_hash = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0";
        let api_url = format!("https://api.github.com/repos/{owner}/{repo}/releases/latest");

        // Pre-seed metadata cache with "{tag}\n{hash}" format.
        cache
            .store_bytes("default", &api_url, format!("{expected_tag}\n{expected_hash}").as_bytes())
            .await;

        let (tag, commit_hash, _metadata_cached) =
            resolve_latest_github_tag(owner, repo, Some(&tracker), None)
                .await
                .expect("resolve_latest_github_tag should succeed with cached data");

        assert_eq!(tag, expected_tag, "cached tag should be returned without HTTP call");
        assert_eq!(commit_hash, expected_hash, "cached hash should be returned without HTTP call");
        cache.shutdown().await;
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "integration-style test resolves and asserts exact URLs for all managed tools"
    )]
    async fn resolve_tool_fetch_exact_urls_after_resolution() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();

        seed_all_tools_metadata(&cache, "default").await;

        // — yt-dlp (tag "2025.07.15", no v-prefix, no filename rewrite) —
        {
            let (fetch, metadata) = resolve_tool_fetch(
                "yt-dlp",
                &VersionSpec::Latest,
                Some((&*cache, "default")),
                None,
            )
            .await
            .unwrap();
            let canonical = metadata.canonical_version;
            assert_eq!(
                canonical, "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
                "yt-dlp canonical version"
            );
            assert_eq!(fetch.sources.len(), 3, "yt-dlp: expected 3 OS sources");
            // Assert exact URLs per OS source.
            let SourceProducer::Fetch { urls } = &fetch.sources[0].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[0].os, "windows");
            assert_eq!(
                urls,
                &["https://github.com/yt-dlp/yt-dlp/releases/download/2025.07.15/yt-dlp.exe"]
            );

            let SourceProducer::Fetch { urls } = &fetch.sources[1].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[1].os, "macos");
            assert_eq!(
                urls,
                &["https://github.com/yt-dlp/yt-dlp/releases/download/2025.07.15/yt-dlp_macos"]
            );

            let SourceProducer::Fetch { urls } = &fetch.sources[2].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[2].os, "linux");
            assert_eq!(
                urls,
                &["https://github.com/yt-dlp/yt-dlp/releases/download/2025.07.15/yt-dlp_linux"]
            );
        }

        // — ffmpeg (composite canonical; each FFmpeg-Builds leg names the tag's
        //    non-shared and shared assets first, then keeps the two
        //    `latest/download` aliases as the fallback; macOS is a martin-riedl
        //    permalink + jellyfin fallback chain per arch) —
        {
            let (fetch, metadata) = resolve_tool_fetch(
                "ffmpeg",
                &VersionSpec::Latest,
                Some((&*cache, "default")),
                None,
            )
            .await
            .unwrap();
            let canonical = metadata.canonical_version;
            assert_eq!(
                canonical, "autobuild-2025-07-15-12-00+1759500000_N-127260-g7bc3576910",
                "ffmpeg canonical version"
            );
            assert_eq!(fetch.sources.len(), 4, "ffmpeg: windows + 2 macOS arches + linux");
            // windows: the tag's two assets, then the two aliases
            let SourceProducer::Fetch { urls } = &fetch.sources[0].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[0].os, "windows");
            assert_eq!(urls.len(), 4);
            assert!(
                urls[0].contains("/releases/download/autobuild-2025-07-15-12-00/")
                    && urls[0].contains("ffmpeg-master-latest-win64-gpl.zip"),
                "ffmpeg windows primary URL is the tag's non-shared asset: {}",
                urls[0]
            );
            assert!(
                urls[1].contains("ffmpeg-master-latest-win64-gpl-shared.zip"),
                "ffmpeg windows second URL is the tag's shared asset: {}",
                urls[1]
            );
            assert!(
                urls[2].contains("/releases/latest/download/")
                    && urls[2].contains("ffmpeg-master-latest-win64-gpl.zip"),
                "ffmpeg windows third URL is the non-shared alias: {}",
                urls[2]
            );

            // macos: one source per arch — snapshot permalink, release
            // permalink, then the jellyfin fallback
            for source in &fetch.sources[1..3] {
                assert_eq!(source.os, "macos");
                let SourceProducer::Fetch { urls } = &source.producer else {
                    panic!("expected Fetch producer")
                };
                assert_eq!(
                    urls.len(),
                    3,
                    "macOS chain holds snapshot + release permalinks + jellyfin fallback"
                );
                assert!(
                    urls[0].contains("/redirect/latest/macos/") && urls[0].contains("/snapshot/"),
                    "macOS primary is the martin-riedl snapshot permalink: {}",
                    urls[0]
                );
                assert!(
                    urls[1].contains("/redirect/latest/macos/") && urls[1].contains("/release/"),
                    "macOS second candidate is the martin-riedl release permalink: {}",
                    urls[1]
                );
                assert!(
                    urls[2].contains("jellyfin-ffmpeg_"),
                    "macOS fallback is a jellyfin archive: {}",
                    urls[2]
                );
            }
            assert_eq!(fetch.sources[1].arch, "aarch64");
            assert_eq!(fetch.sources[2].arch, "x86_64");
            // linux: the tag's two assets, then the two aliases
            let SourceProducer::Fetch { urls } = &fetch.sources[3].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[3].os, "linux");
            assert_eq!(urls.len(), 4);
            assert!(
                urls[0].contains("/releases/download/autobuild-2025-07-15-12-00/")
                    && urls[0].contains("ffmpeg-master-latest-linux64-gpl.tar.xz"),
                "ffmpeg linux primary URL is the tag's non-shared asset: {}",
                urls[0]
            );
            assert!(
                urls[3].contains("/releases/latest/download/")
                    && urls[3].contains("ffmpeg-master-latest-linux64-gpl-shared.tar.xz"),
                "ffmpeg linux last URL is the shared alias: {}",
                urls[3]
            );
        }

        // — deno (tag "v2.2.12", v-prefixed, no filename rewrite) —
        {
            let (fetch, metadata) =
                resolve_tool_fetch("deno", &VersionSpec::Latest, Some((&*cache, "default")), None)
                    .await
                    .unwrap();
            let canonical = metadata.canonical_version;
            assert_eq!(
                canonical, "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
                "deno canonical version"
            );
            assert_eq!(fetch.sources.len(), 3, "deno: expected 3 OS sources");
            let SourceProducer::Fetch { urls } = &fetch.sources[0].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[0].os, "windows");
            assert!(urls[0].contains("v2.2.12"), "deno windows URL should contain tag");
            assert!(
                urls[0].ends_with("deno-x86_64-pc-windows-msvc.zip"),
                "deno windows URL filename mismatch",
            );

            let SourceProducer::Fetch { urls } = &fetch.sources[1].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[1].os, "macos");
            assert!(urls[0].contains("v2.2.12"), "deno macos URL should contain tag");
            assert!(
                urls[0].ends_with(&format!("deno-{}-apple-darwin.zip", host_arch_label())),
                "deno macos URL should name the host-arch asset, got {}",
                urls[0],
            );
            assert_eq!(
                urls.len(),
                1,
                "deno macos should have exactly one host-arch URL, not a cross-arch list"
            );

            let SourceProducer::Fetch { urls } = &fetch.sources[2].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[2].os, "linux");
            assert!(urls[0].contains("v2.2.12"), "deno linux URL should contain tag");
            assert_eq!(
                urls.len(),
                1,
                "deno linux should have exactly one host-arch URL, not a cross-arch list"
            );
        }

        // — rsgain (tag "v3.7", path + filename rewrite: rsgain-latest → rsgain-3.7) —
        {
            let (fetch, metadata) = resolve_tool_fetch(
                "rsgain",
                &VersionSpec::Latest,
                Some((&*cache, "default")),
                None,
            )
            .await
            .unwrap();
            let canonical = metadata.canonical_version;
            assert_eq!(
                canonical, "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2",
                "rsgain canonical version"
            );
            assert_eq!(fetch.sources.len(), 3, "rsgain: expected 3 OS sources");
            let SourceProducer::Fetch { urls } = &fetch.sources[0].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[0].os, "windows");
            assert_eq!(
                urls,
                &[
                    "https://github.com/complexlogic/rsgain/releases/download/v3.7/rsgain-3.7-win64.zip"
                ]
            );

            let SourceProducer::Fetch { urls } = &fetch.sources[1].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[1].os, "macos");
            assert_eq!(
                urls,
                &[
                    "https://github.com/complexlogic/rsgain/releases/download/v3.7/rsgain-3.7-macOS-x86_64.zip"
                ]
            );

            let SourceProducer::Fetch { urls } = &fetch.sources[2].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[2].os, "linux");
            assert_eq!(
                urls,
                &[
                    "https://github.com/complexlogic/rsgain/releases/download/v3.7/rsgain-3.7-Linux.tar.xz"
                ]
            );
        }

        // — sd (tag "v1.1.0", path + filename rewrite: sd-latest → sd-v1.1.0) —
        {
            let (fetch, metadata) =
                resolve_tool_fetch("sd", &VersionSpec::Latest, Some((&*cache, "default")), None)
                    .await
                    .unwrap();
            let canonical = metadata.canonical_version;
            assert_eq!(
                canonical, "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3",
                "sd canonical version"
            );
            assert_eq!(fetch.sources.len(), 3, "sd: expected 3 OS sources");
            let SourceProducer::Fetch { urls } = &fetch.sources[0].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[0].os, "windows");
            assert_eq!(
                urls,
                &[
                    "https://github.com/chmln/sd/releases/download/v1.1.0/sd-v1.1.0-x86_64-pc-windows-msvc.zip"
                ]
            );

            let SourceProducer::Fetch { urls } = &fetch.sources[1].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[1].os, "macos");
            let expected = format!(
                "https://github.com/chmln/sd/releases/download/v1.1.0/sd-v1.1.0-{}-apple-darwin.tar.gz",
                host_arch_label()
            );
            assert_eq!(
                urls,
                &[expected],
                "sd macos should have exactly one host-arch URL, not a cross-arch list"
            );

            let SourceProducer::Fetch { urls } = &fetch.sources[2].producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(fetch.sources[2].os, "linux");
            assert_eq!(
                urls,
                &[
                    "https://github.com/chmln/sd/releases/download/v1.1.0/sd-v1.1.0-x86_64-unknown-linux-gnu.tar.gz"
                ]
            );
        }
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_tool_fetch_media_tagger_canonical_is_git_hash() {
        let _env = lock_process_env();
        let (_, metadata) =
            resolve_tool_fetch("media-tagger", &VersionSpec::Latest, None, None).await.unwrap();
        let canonical = metadata.canonical_version;
        // MEDIAPM_GIT_HASH is the compile-time constant — it may be empty in some
        // test environments without .git, but it must not panic.
        if !canonical.is_empty() {
            assert!(canonical.len() >= 7, "git hash should be at least 7 chars");
        }
        // WHY: media-tagger is a builtin — no upstream tag; identity is
        // the mediapm build itself.
        assert_eq!(metadata.resolved_tag, None);
        assert_eq!(metadata.resolved_version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
        assert_eq!(metadata.resolved_vcs_hash.as_deref(), Some(crate::global::MEDIAPM_GIT_HASH));
    }

    #[tokio::test]
    async fn resolve_canonical_version_is_deterministic() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache = ToolDownloadCache::open(temp_dir.path(), "metadata.json", 3600).await.unwrap();

        // Pre-seed metadata cache with known tags and hashes.
        // Cache format is "{tag}\n{hash}" for resolve_latest_github_tag and plain "{tag}" for autobuild/ martin-riedl build id.
        let seeds: &[(&str, &str)] = &[
            (
                "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest",
                "2025.07.15\na1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
            ),
            (
                "https://api.github.com/repos/denoland/deno/releases/latest",
                "v2.2.12\nb2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
            ),
            (
                "https://api.github.com/repos/complexlogic/rsgain/releases/latest",
                "v3.7\nc3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2",
            ),
            (
                "https://api.github.com/repos/chmln/sd/releases/latest",
                "v1.1.0\nd4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3",
            ),
        ];
        for (url, tag_hash) in seeds {
            cache.store_bytes("default", url, tag_hash.as_bytes()).await;
        }
        // ffmpeg: autobuild tag + martin-riedl macOS-leg build id
        cache
            .store_bytes(
                "default",
                "https://api.github.com/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10",
                b"autobuild-2025-07-15-12-00",
            )
            .await;
        seed_ffmpeg_tag_assets(&cache, "default", "https://api.github.com").await;
        cache
            .store_bytes(
                "default",
                "https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
                b"1759500000_N-127260-g7bc3576910",
            )
            .await;

        seed_jellyfin_metadata(&cache, "default").await;

        for tool in &[
            "ffmpeg",
            "yt-dlp",
            "deno",
            "rsgain",
            "sd",
            "media-tagger",
            #[cfg(feature = "media-tag-edit")]
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ] {
            let (_, metadata1) =
                resolve_tool_fetch(tool, &VersionSpec::Latest, Some((&*cache, "default")), None)
                    .await
                    .unwrap();
            let (_, metadata2) =
                resolve_tool_fetch(tool, &VersionSpec::Latest, Some((&*cache, "default")), None)
                    .await
                    .unwrap();
            assert_eq!(
                metadata1.canonical_version, metadata2.canonical_version,
                "canonical_version for {tool} must be deterministic"
            );
        }
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn all_fetch_providers_have_size_hint_bytes() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();

        // Pre-seed metadata cache to avoid real API calls.
        // Cache format is "{tag}\n{hash}" for resolve_latest_github_tag and plain "{tag}" for autobuild/ martin-riedl build id.
        for (api_url, tag, hash) in &[
            (
                "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest",
                "2025.07.15",
                "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
            ),
            (
                "https://api.github.com/repos/denoland/deno/releases/latest",
                "v2.2.12",
                "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
            ),
            (
                "https://api.github.com/repos/complexlogic/rsgain/releases/latest",
                "v3.7",
                "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2",
            ),
        ] {
            cache.store_bytes("default", api_url, format!("{tag}\n{hash}").as_bytes()).await;
        }
        // ffmpeg: autobuild tag + martin-riedl macOS-leg build id
        cache
            .store_bytes(
                "default",
                "https://api.github.com/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10",
                b"autobuild-2025-07-15-12-00",
            )
            .await;
        seed_ffmpeg_tag_assets(&cache, "default", "https://api.github.com").await;
        cache
            .store_bytes(
                "default",
                "https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
                b"1759500000_N-127260-g7bc3576910",
            )
            .await;

        seed_jellyfin_metadata(&cache, "default").await;

        // All managed tools whose provider type is Fetch must have size_hint_bytes.
        for name in &["ffmpeg", "yt-dlp", "deno", "rsgain"] {
            let (fetch, _metadata) =
                resolve_tool_fetch(name, &VersionSpec::Latest, Some((&*cache, "default")), None)
                    .await
                    .unwrap_or_else(|e| panic!("resolve {name}: {e}"));
            for source in &fetch.sources {
                assert!(
                    source.size_hint_bytes.is_some(),
                    "{name} source for {}: size_hint_bytes should be Some",
                    source.os
                );
            }
        }

        // Builtins with no downloadable payload have no sources to fetch, so
        // the provider answers with no source at all.
        {
            let (fetch, _metadata) = resolve_tool_fetch(
                "import",
                &VersionSpec::Latest,
                Some((&*cache, "default")),
                None,
            )
            .await
            .unwrap();
            assert!(
                fetch.sources.is_empty(),
                "a builtin with no fetch sources declares no source, got {:?}",
                fetch.sources
            );
        }
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_latest_github_tag_fallthrough_on_stale_latest() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        let tracker = MetadataCacheTracker::new(&cache, "default");

        // Pre-seed cache with non-UTF-8 bytes — String::from_utf8 conversion
        // fails, triggering fallthrough to the HTTP fetch. Without a real GitHub
        // API endpoint, the HTTP call fails with a transport error.
        let owner = "testowner";
        let repo = "testrepo";
        let api_url = format!("https://api.github.com/repos/{owner}/{repo}/releases/latest");
        cache.store_bytes("default", &api_url, b"\xff\xfe\x00latest").await;

        let err = resolve_latest_github_tag(owner, repo, Some(&tracker), None).await.unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("GitHub API request failed")
                || msg.contains("HTTP client unavailable")
                || msg.contains("GitHub API response"),
            "stale-cache fallthrough should produce an HTTP/transport error, not 'placeholder', got: {msg}"
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_latest_autobuild_tag_returns_cached() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        let tracker = MetadataCacheTracker::new(&cache, "default");
        let api_url =
            "https://api.github.com/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10";
        cache.store_bytes("default", api_url, b"autobuild-2025-07-15-12-00").await;

        let (tag, _metadata_cached) =
            resolve_latest_autobuild_tag("FFmpeg-Builds", "FFmpeg-Builds", Some(&tracker), None)
                .await
                .expect("should return cached autobuild tag");
        assert_eq!(tag, "autobuild-2025-07-15-12-00");
        cache.shutdown().await;
    }

    /// The releases-list lookup routes through the `MEDIAPM_GITHUB_API_BASE`
    /// seam (the folded review fix): a wiremock server standing in for the
    /// GitHub API answers the list endpoint and the first `autobuild-*` tag
    /// is picked from it, proving the URL is built from `github_api_base()`
    /// and not a hardcoded host.
    #[tokio::test]
    async fn resolve_latest_autobuild_tag_routes_through_the_github_api_base_seam() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/repos/FFmpeg-Builds/FFmpeg-Builds/releases"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                { "tag_name": "latest" },
                { "tag_name": "autobuild-2025-07-15-12-00" },
            ])))
            .mount(&server)
            .await;

        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        let tracker = MetadataCacheTracker::new(&cache, "default");

        let _env = lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(GITHUB_API_BASE_ENV, server.uri());
        }

        let (tag, metadata_cached) =
            resolve_latest_autobuild_tag("FFmpeg-Builds", "FFmpeg-Builds", Some(&tracker), None)
                .await
                .expect("seam-routed releases list should resolve");
        assert_eq!(tag, "autobuild-2025-07-15-12-00", "first autobuild-* tag wins");
        assert!(!metadata_cached, "the list was fetched, not cached");

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(GITHUB_API_BASE_ENV);
        }
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_latest_github_tag_returns_tag_and_hash() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        let tracker = MetadataCacheTracker::new(&cache, "default");
        let api_url = "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest";
        // Cache seeded with "{tag}\n{hash}" format.
        cache
            .store_bytes(
                "default",
                api_url,
                b"2025.07.15\na1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
            )
            .await;

        let (tag, commit_hash, _metadata_cached) =
            resolve_latest_github_tag("yt-dlp", "yt-dlp", Some(&tracker), None)
                .await
                .expect("should return cached (tag, hash)");
        assert_eq!(tag, "2025.07.15");
        assert_eq!(commit_hash, "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0");
        cache.shutdown().await;
    }

    // ── canonical_version_after_fetch (fetch feedback) ───────────────

    /// Builds one downloaded macOS entry carrying an `actual_url`, for the
    /// fetch-feedback tests.
    fn macos_entry_with_actual_url(url: &str) -> DownloadedSource {
        DownloadedSource {
            os: "macos".to_string(),
            arch: "aarch64".to_string(),
            producer: SourceProducer::Fetch { urls: vec![url.to_string()] },
            bytes: Vec::new().into(),
            expected_size: None,
            actual_url: Some(url.to_string()),
            layout: mediapm_conductor::tools::provider::ArchiveLayout::none(),
        }
    }

    /// When the martin-riedl primary served, the composite's leg becomes the
    /// build id from the actual versioned download URL — whatever the
    /// resolve-time probe predicted.
    #[test]
    fn canonical_after_fetch_rewrites_the_leg_from_a_martin_riedl_url() {
        let entries = [macos_entry_with_actual_url(
            "https://ffmpeg.martin-riedl.de/download/macos/aarch64/1759600000_N-127999-gdeadbeef12/ffmpeg.zip",
        )];
        assert_eq!(
            canonical_version_after_fetch(
                "ffmpeg",
                "autobuild-2025-07-15-12-00+1759500000_N-127260-g7bc3576910",
                &entries,
            ),
            "autobuild-2025-07-15-12-00+1759600000_N-127999-gdeadbeef12",
            "the leg is replaced by the build id the fetch actually served"
        );
    }

    /// A fallback (jellyfin) fetch rewrites the leg to the archive's
    /// version, and `SameStep` dependency segments (`;dep:ver`) survive the
    /// rewrite untouched.
    #[test]
    fn canonical_after_fetch_rewrites_the_leg_from_a_jellyfin_url_and_keeps_dep_segments() {
        let entries = [macos_entry_with_actual_url(
            "https://repo.jellyfin.org/files/ffmpeg/macos/latest-8.x/arm64/jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz",
        )];
        assert_eq!(
            canonical_version_after_fetch(
                "ffmpeg",
                "autobuild-2025-07-15-12-00+1759500000_N-127260-g7bc3576910;deno:abc123",
                &entries,
            ),
            "autobuild-2025-07-15-12-00+8.1.3-1;deno:abc123",
            "the fallback leg replaces the composite segment; dep segments stay"
        );
    }

    /// No macOS entry, no actual URL, an unparsable URL, or a different tool
    /// all leave the canonical version untouched — feedback corrects only
    /// what it can actually read.
    #[test]
    fn canonical_after_fetch_leaves_uncorrectable_cases_unchanged() {
        let windows_only = [DownloadedSource {
            os: "windows".to_string(),
            arch: "x86_64".to_string(),
            producer: SourceProducer::Fetch { urls: vec!["https://example.com/x.zip".to_string()] },
            bytes: Vec::new().into(),
            expected_size: None,
            actual_url: Some("https://example.com/x.zip".to_string()),
            layout: mediapm_conductor::tools::provider::ArchiveLayout::none(),
        }];
        assert_eq!(
            canonical_version_after_fetch("ffmpeg", "autobuild-x+leg", &windows_only),
            "autobuild-x+leg",
            "no macOS entry means no leg to re-derive"
        );

        let no_actual_url = [DownloadedSource {
            actual_url: None,
            layout: mediapm_conductor::tools::provider::ArchiveLayout::none(),
            ..macos_entry_with_actual_url("https://example.com/y.zip")
        }];
        assert_eq!(
            canonical_version_after_fetch("ffmpeg", "autobuild-x+leg", &no_actual_url),
            "autobuild-x+leg",
            "an entry with no served URL carries no URL feedback"
        );

        let unparsable = [macos_entry_with_actual_url("https://example.com/not-a-chain-url.zip")];
        assert_eq!(
            canonical_version_after_fetch("ffmpeg", "autobuild-x+leg", &unparsable),
            "autobuild-x+leg",
            "an unparsable actual URL is no basis for a rewrite"
        );

        let yt_dlp_entry = [DownloadedSource {
            os: "linux".to_string(),
            layout: mediapm_conductor::tools::provider::ArchiveLayout::none(),
            ..macos_entry_with_actual_url(
                "https://github.com/yt-dlp/yt-dlp/releases/download/2025.07.15/yt-dlp_linux",
            )
        }];
        assert_eq!(
            canonical_version_after_fetch("yt-dlp", "a1b2c3d4", &yt_dlp_entry),
            "a1b2c3d4",
            "only ffmpeg's canonical carries a macOS leg to correct"
        );
    }

    /// The API seam answers the `MEDIAPM_GITHUB_API_BASE` override in a debug
    /// build, which is what lets a test point the provider at a
    /// local server instead of the real GitHub API.
    #[test]
    fn github_api_base_returns_the_override_when_the_seam_is_set() {
        let _env = lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(GITHUB_API_BASE_ENV, "http://127.0.0.1:9/github-api");
        }
        assert_eq!(github_api_base(), "http://127.0.0.1:9/github-api");
        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(GITHUB_API_BASE_ENV);
        }
    }

    /// The download seam answers the `MEDIAPM_GITHUB_DOWNLOAD_BASE` override
    /// in a debug build, which is what lets a test serve every managed
    /// tool's payload URLs from a local server.
    #[test]
    fn github_download_base_returns_the_override_when_the_seam_is_set() {
        let _env = lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(GITHUB_DOWNLOAD_BASE_ENV, "http://127.0.0.1:9/assets");
        }
        assert_eq!(github_download_base(), "http://127.0.0.1:9/assets");
        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(GITHUB_DOWNLOAD_BASE_ENV);
        }
    }

    /// The release-asset URL is composed from the download seam rather than
    /// from a literal host, so a test can redirect the whole payload path and
    /// a future edit cannot quietly reintroduce `github.com`.
    #[test]
    fn github_release_asset_url_is_composed_from_the_download_seam() {
        let _env = lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(GITHUB_DOWNLOAD_BASE_ENV, "http://127.0.0.1:9/assets");
        }
        assert_eq!(
            github_release_asset_url("yt-dlp", "yt-dlp", "2025.07.15", "yt-dlp_linux"),
            "http://127.0.0.1:9/assets/yt-dlp/yt-dlp/releases/download/2025.07.15/yt-dlp_linux",
            "only the host comes from the seam; the path shape is unchanged"
        );
        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(GITHUB_DOWNLOAD_BASE_ENV);
        }
    }

    /// Every payload URL a `Latest` spec resolves is built from
    /// [`github_download_base`], so pointing that seam at a local server moves
    /// the default spec — the one `mediapm.ncl` and the all-platform test use
    /// — off the real GitHub.
    ///
    /// The walk is the point. The `latest/download` templates live in five
    /// provider modules, and a template that hardcoded its host would compile,
    /// resolve, and fetch from `github.com` while every per-tool assertion
    /// still passed: the resolve phase only rewrites the path segment, never
    /// the host. So this resolves every managed tool and fails on the first
    /// URL that still names `github.com`, naming the tool and the URL.
    #[tokio::test]
    async fn every_latest_payload_url_is_built_from_the_download_seam() {
        let _env = lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        seed_all_tools_metadata(&cache, "default").await;

        let seam = "http://127.0.0.1:9/assets";
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(GITHUB_DOWNLOAD_BASE_ENV, seam);
        }

        for name in crate::tools::preset::media_tool_ids() {
            let (fetch, _) =
                resolve_tool_fetch(name, &VersionSpec::Latest, Some((&*cache, "default")), None)
                    .await
                    .unwrap_or_else(|error| {
                        panic!("tool {name}: resolve should succeed, got {error:?}")
                    });

            let mut payload_urls = 0_usize;
            for source in &fetch.sources {
                let urls: Vec<&str> = match &source.producer {
                    SourceProducer::Fetch { urls } => urls.iter().map(String::as_str).collect(),
                    SourceProducer::Chain { candidates } => candidates
                        .iter()
                        .filter_map(|c| match c {
                            mediapm_conductor::tools::provider::PayloadCandidate::Fetch { urls } => {
                                Some(urls.iter().map(String::as_str))
                            }
                            _ => None,
                        })
                        .flatten()
                        .collect(),
                    SourceProducer::NoPayload => Vec::new(),
                };
                for url in urls {
                    payload_urls += 1;
                    assert!(
                        !url.contains("github.com"),
                        "tool {name} (os {}): the Latest payload URL {url} still names github.com, \
                         so MEDIAPM_GITHUB_DOWNLOAD_BASE cannot move it",
                        source.os
                    );
                }
            }
            if has_no_fetch_sources(name) {
                assert_eq!(
                    payload_urls, 0,
                    "tool {name}: no-fetch-source tool should fetch no payload"
                );
            } else {
                assert!(
                    payload_urls > 0,
                    "tool {name}: no payload URL to check, so this walk would pass vacuously"
                );
            }
        }

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(GITHUB_DOWNLOAD_BASE_ENV);
        }
        cache.shutdown().await;
    }

    /// Every managed tool's declared layout places its executable at the
    /// expected payload-relative path, and the content-map key agrees with
    /// the on-disk relative path.
    #[tokio::test]
    async fn declared_layouts_place_each_executable() {
        use std::io::Write;

        use mediapm_cas::{CasApi as _, InMemoryCas};
        use mediapm_conductor::tools::provider::{
            ArchiveLayout, DownloadedSources, process_tool_sources,
        };

        fn zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
            let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
            let options = zip::write::SimpleFileOptions::default();
            for (name, content) in entries {
                writer.start_file(*name, options).expect("zip entry");
                writer.write_all(content).expect("zip content");
            }
            writer.finish().expect("zip finish").into_inner()
        }

        // (tool id, layout, download name, bytes, expected exec, expected map key)
        type Case<'a> = (&'a str, ArchiveLayout, &'a str, &'a [u8], &'a str, &'a str);

        let ffmpeg_zip = zip(&[("ffmpeg-master-latest-linux64-gpl/bin/ffmpeg", b"ffmpeg")]);
        let deno_zip = zip(&[("deno/pkg/deno", b"deno")]);
        let sd_zip = zip(&[("sd-v1.1.0-x86_64-unknown-linux-gnu/sd", b"sd")]);
        let rsgain_zip = zip(&[("rsgain-3.8-Linux/rsgain", b"rsgain")]);
        let cases: [Case; 5] = [
            (
                "ffmpeg",
                ffmpeg::FFMPEG_BUILDS_LAYOUT,
                "ffmpeg.zip",
                &ffmpeg_zip,
                "bin/ffmpeg",
                "linux/",
            ),
            ("yt-dlp", yt_dlp::LAYOUT, "yt-dlp_linux", b"yt-dlp", "yt-dlp", "linux/yt-dlp"),
            ("deno", deno::LAYOUT, "deno.zip", &deno_zip, "deno/pkg/deno", "linux/"),
            ("sd", sd::LAYOUT, "sd.zip", &sd_zip, "sd", "linux/"),
            ("rsgain", rsgain::LAYOUT, "rsgain.zip", &rsgain_zip, "rsgain", "linux/"),
        ];
        for (tool, layout, download_name, bytes, expected_exec, expected_key) in cases {
            let cas = InMemoryCas::default();
            let downloaded = DownloadedSources {
                tool_id: tool.to_string(),
                entries: vec![DownloadedSource {
                    os: "linux".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec![format!("https://example.com/{download_name}")],
                    },
                    bytes: bytes.to_vec().into(),
                    expected_size: Some(bytes.len() as u64),
                    actual_url: None,
                    layout,
                }],
                cached_count: 0,
                warnings: Vec::new(),
            };
            let result =
                process_tool_sources(&downloaded, &cas, None, &mediapm_conductor::TaskPool::new())
                    .await
                    .unwrap_or_else(|error| panic!("tool {tool}: {error}"));
            assert_eq!(
                result.os_exec_paths.get("linux").map(String::as_str),
                Some(expected_exec),
                "tool {tool}: executable path"
            );
            assert!(
                result.content_map.contains_key(expected_key),
                "tool {tool}: content map key {expected_key}, got {:?}",
                result.content_map.keys().collect::<Vec<_>>()
            );
            let hash = result
                .content_map
                .get(expected_key)
                .expect("key present")
                .parse()
                .expect("valid hash");
            assert!(
                cas.get(hash).await.is_ok(),
                "tool {tool}: the map hash resolves to stored bytes"
            );
        }
    }

    /// Packs a ZIP payload from `(name, bytes)` entries for the wrapper policy.
    fn wrapper_policy_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        use std::io::Write;

        let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default();
        for (name, content) in entries {
            writer.start_file(*name, options).expect("zip entry");
            writer.write_all(content).expect("zip content");
        }
        writer.finish().expect("zip finish").into_inner()
    }

    /// One representative upstream payload per fetch tool, in the shape its
    /// release publishes: `(download name, bytes, declared layout)`.
    ///
    /// The ffmpeg archive carries a sibling next to `bin/` because a real
    /// FFmpeg-Builds archive does: its payload root legitimately holds more
    /// than the executable's directory after the strip.
    fn wrapper_policy_representative(
        tool: &str,
    ) -> (&'static str, Vec<u8>, mediapm_conductor::tools::provider::ArchiveLayout) {
        match tool {
            "deno" => ("deno.zip", wrapper_policy_zip(&[("deno", b"deno")]), deno::LAYOUT),
            "ffmpeg" => (
                "ffmpeg.zip",
                wrapper_policy_zip(&[
                    ("ffmpeg-master-latest-linux64-gpl/bin/ffmpeg", b"ffmpeg"),
                    ("ffmpeg-master-latest-linux64-gpl/LICENSE.txt", b"license"),
                ]),
                ffmpeg::FFMPEG_BUILDS_LAYOUT,
            ),
            "rsgain" => (
                "rsgain.zip",
                wrapper_policy_zip(&[("rsgain-3.8-Linux/rsgain", b"rsgain")]),
                rsgain::LAYOUT,
            ),
            "sd" => (
                "sd.zip",
                wrapper_policy_zip(&[("sd-v1.1.0-x86_64-unknown-linux-gnu/sd", b"sd")]),
                sd::LAYOUT,
            ),
            "yt-dlp" => ("yt-dlp_linux", b"yt-dlp".to_vec(), yt_dlp::LAYOUT),
            other => panic!(
                "tool {other}: add a representative payload, or this policy walk skips it \
                 silently"
            ),
        }
    }

    /// Whether a single-entry payload root is a redundant release wrapper.
    ///
    /// A release wrapper is named after the tool and its release
    /// (`{tool}-<version or triple>`), so it carries no meaning beyond the
    /// release it came from. A structural directory such as `bin/` is the
    /// payload's own layout: a payload rooted at `bin/` alone is legitimate.
    fn is_redundant_wrapper_root(tool: &str, root: &str, exec_path: &str) -> bool {
        exec_path.strip_prefix(root).is_some_and(|rest| rest.starts_with('/'))
            && root.starts_with(&format!("{tool}-"))
    }

    /// Fails when one processed payload keeps a release wrapper directory
    /// around its executable.
    ///
    /// The payload root is judged from the imported bytes: the packed
    /// extraction directory for an archive, the single file for a binary. A
    /// root holding exactly one entry that is a release wrapper containing the
    /// executable path is that wrapper; a structural root is not.
    async fn assert_payload_root_has_no_wrapper(
        tool: &str,
        result: &mediapm_conductor::tools::provider::ProvisionResult,
        cas: &mediapm_cas::InMemoryCas,
    ) {
        use mediapm_cas::CasApi as _;

        let exec_path = result
            .os_exec_paths
            .get("linux")
            .unwrap_or_else(|| panic!("tool {tool}: no linux executable path"));
        let (key, hash) = result
            .content_map
            .iter()
            .find(|(key, _)| key.starts_with("linux/"))
            .unwrap_or_else(|| panic!("tool {tool}: no linux payload entry"));
        let hash = hash.parse().expect("valid hash");
        let payload = cas.get(hash).await.expect("payload bytes are stored");

        let root_entries: std::collections::BTreeSet<String> = if key.ends_with('/') {
            let mut archive =
                zip::ZipArchive::new(std::io::Cursor::new(payload)).expect("packed payload zip");
            let mut entries = std::collections::BTreeSet::new();
            for index in 0..archive.len() {
                let member = archive.by_index(index).expect("zip member");
                if let Some(first) = member
                    .name()
                    .expect("zip member name")
                    .split('/')
                    .next()
                    .filter(|first| !first.is_empty())
                {
                    entries.insert(first.to_string());
                }
            }
            entries
        } else {
            std::collections::BTreeSet::from([key
                .rsplit('/')
                .next()
                .expect("binary file name")
                .to_string()])
        };

        if root_entries.len() == 1 {
            let only = root_entries.iter().next().expect("one entry");
            assert!(
                !is_redundant_wrapper_root(tool, only, exec_path),
                "policy: only a release wrapper directory at the payload root must be \
                 stripped, but tool {tool}'s payload root holds only '{only}' and its \
                 executable '{exec_path}' is inside it; declare strip_components = 1 in its \
                 ArchiveLayout (StripPlanner applies the declared strip, nothing collapses \
                 the root)"
            );
        }
    }

    /// Repository policy: no tool payload keeps a redundant wrapper directory.
    ///
    /// Every upstream archive is single-rooted (`sd-v1.1.0-<triple>/sd`,
    /// `rsgain-3.8-<label>/rsgain`, `ffmpeg-master-latest-<platform>-gpl/…`),
    /// and a provider's `ArchiveLayout` is the one place that declares how
    /// many leading components to drop. A payload root holding exactly one
    /// directory that contains the declared executable means the layout
    /// under-declared `strip_components`, so the tool unpacks one level too
    /// deep. The conductor's `StripPlanner` applies that declaration and
    /// nothing else collapses a payload root, so this walk is the guard that
    /// the declarations stay honest for every preset tool.
    #[tokio::test]
    async fn no_payload_keeps_a_redundant_wrapper_directory() {
        use mediapm_conductor::tools::provider::{
            DownloadedSource, DownloadedSources, SourceProducer, process_tool_sources,
        };

        use crate::tools::preset::PayloadSource;

        for tool in crate::tools::preset::media_tool_ids() {
            match crate::tools::preset::payload_source_for_tool_id(tool) {
                PayloadSource::Fetch => {
                    // Mediapm builtins are provisioned as raw binaries
                    // through a fallback chain; there is no upstream archive wrapper.
                    if tool == "media-tagger" || tool == "media-tag-edit" {
                        continue;
                    }
                }
                PayloadSource::NoPayload => {
                    match tool {
                        // `import` configures the conductor's `import@v1`
                        // builtin: it has no payload, hence no archive layout
                        // and no wrapper directory to judge.
                        "import" => {
                            let fetch = import::sources();
                            assert!(
                                fetch.sources.is_empty(),
                                "tool {tool}: a conductor builtin must resolve no payload sources"
                            );
                        }
                        other => panic!(
                            "tool {other}: add a no-payload representative, or this policy walk \
                             skips it silently"
                        ),
                    }
                    continue;
                }
            }

            let (download_name, bytes, layout) = wrapper_policy_representative(tool);
            let cas = mediapm_cas::InMemoryCas::default();
            let downloaded = DownloadedSources {
                tool_id: tool.to_string(),
                entries: vec![DownloadedSource {
                    os: "linux".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec![format!("https://example.com/{download_name}")],
                    },
                    bytes: bytes.into(),
                    expected_size: None,
                    actual_url: None,
                    layout,
                }],
                cached_count: 0,
                warnings: Vec::new(),
            };
            let result =
                process_tool_sources(&downloaded, &cas, None, &mediapm_conductor::TaskPool::new())
                    .await
                    .unwrap_or_else(|error| panic!("tool {tool}: {error}"));
            assert_payload_root_has_no_wrapper(tool, &result, &cas).await;
        }
    }

    /// Processes `entries` as one linux archive for `tool`, keeping the CAS
    /// that holds the packed payload alive for the caller's assertions.
    async fn provision_wrapper_payload(
        tool: &str,
        entries: &[(&str, &[u8])],
    ) -> (mediapm_conductor::tools::provider::ProvisionResult, mediapm_cas::InMemoryCas) {
        use mediapm_conductor::tools::provider::{
            ArchiveLayout, DownloadedSource, DownloadedSources, SourceProducer,
            process_tool_sources,
        };

        let cas = mediapm_cas::InMemoryCas::default();
        let downloaded = DownloadedSources {
            tool_id: tool.to_string(),
            entries: vec![DownloadedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec![format!("https://example.com/{tool}.zip")],
                },
                bytes: wrapper_policy_zip(entries).into(),
                expected_size: None,
                actual_url: None,
                layout: ArchiveLayout::none(),
            }],
            cached_count: 0,
            warnings: Vec::new(),
        };
        let result =
            process_tool_sources(&downloaded, &cas, None, &mediapm_conductor::TaskPool::new())
                .await
                .unwrap_or_else(|error| panic!("tool {tool}: {error}"));
        (result, cas)
    }

    /// A structural root is the payload's own layout, not a redundant wrapper:
    /// a payload rooted at `bin/` alone is accepted.
    #[tokio::test]
    async fn a_structural_payload_root_is_accepted() {
        let (result, cas) = provision_wrapper_payload("ffmpeg", &[("bin/ffmpeg", b"ffmpeg")]).await;
        assert_payload_root_has_no_wrapper("ffmpeg", &result, &cas).await;
    }

    /// A release-named root around the executable is a redundant wrapper and
    /// must be rejected.
    #[tokio::test]
    #[should_panic(expected = "release wrapper")]
    async fn a_release_wrapper_payload_root_is_rejected() {
        let (result, cas) =
            provision_wrapper_payload("sd", &[("sd-v1.1.0-x86_64-unknown-linux-gnu/sd", b"sd")])
                .await;
        assert_payload_root_has_no_wrapper("sd", &result, &cas).await;
    }

    /// The payload README is inside the content map, so it keys the tool like
    /// every other payload entry: two processes over the same sources produce
    /// the same content-map hash and therefore the same managed tool key (the
    /// tool identity the conductor instance key is derived from), and the sync
    /// skip path can reuse the recorded deployment instead of re-executing.
    #[tokio::test]
    async fn payload_readme_keeps_the_managed_tool_key_stable() {
        use std::io::Write;

        use mediapm_cas::InMemoryCas;
        use mediapm_conductor::tools::provider::{
            ArchiveLayout, DownloadedSource, DownloadedSources, SourceProducer,
            process_tool_sources,
        };

        use crate::conductor_bridge::sync::{content_map_hash, managed_tool_key};

        fn zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
            let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
            let options = zip::write::SimpleFileOptions::default();
            for (name, content) in entries {
                writer.start_file(*name, options).expect("zip entry");
                writer.write_all(content).expect("zip content");
            }
            writer.finish().expect("zip finish").into_inner()
        }

        let url = "https://example.com/sd.zip";
        let downloaded = DownloadedSources {
            tool_id: "sd".to_string(),
            entries: vec![DownloadedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Fetch { urls: vec![url.to_string()] },
                bytes: zip(&[("sd", b"sd")]).into(),
                expected_size: None,
                actual_url: Some(url.to_string()),
                layout: ArchiveLayout::none(),
            }],
            cached_count: 0,
            warnings: Vec::new(),
        };

        let cas = InMemoryCas::default();
        let first =
            process_tool_sources(&downloaded, &cas, None, &mediapm_conductor::TaskPool::new())
                .await
                .expect("first process succeeds");
        let second =
            process_tool_sources(&downloaded, &cas, None, &mediapm_conductor::TaskPool::new())
                .await
                .expect("second process succeeds");

        assert!(
            first.content_map.contains_key("README.md"),
            "the README is a content-map entry: {:?}",
            first.content_map.keys().collect::<Vec<_>>()
        );
        let first_hash = content_map_hash(&first.content_map);
        let second_hash = content_map_hash(&second.content_map);
        assert_eq!(first_hash, second_hash, "the payload identity is stable across syncs");
        assert_eq!(
            managed_tool_key("sd", &first_hash),
            managed_tool_key("sd", &second_hash),
            "the managed tool key, and the instance key derived from it, do not churn"
        );
    }
}

#[cfg(test)]
mod tests_task5 {
    use mediapm_conductor::tools::provider::{
        ExternalPayloadStage, PayloadCandidate, SourceProducer, VersionSpec,
    };

    use super::ToolPayloadGenerator;
    use crate::tools::downloader::ToolDownloadCache;

    fn assert_builtin_chain(tool_id: &str, generator_installed: bool) {
        let fetch = super::fallback::mediapm_builtin_sources(tool_id, generator_installed);
        assert_eq!(fetch.tool_id, tool_id);
        assert_eq!(fetch.sources.len(), mediapm_platforms::PLATFORMS.len());
        for (source, platform) in fetch.sources.iter().zip(mediapm_platforms::PLATFORMS.iter()) {
            assert_eq!(source.os, platform.os);
            assert_eq!(source.arch, platform.arch);
            let SourceProducer::Chain { candidates } = &source.producer else {
                panic!("expected chain producer for {tool_id} {}", platform.os);
            };
            assert!(
                candidates
                    .iter()
                    .any(|c| matches!(c, PayloadCandidate::LocalFile { path } if path.ends_with(platform.release_name()))),
                "missing local sibling candidate for {tool_id} {}: {candidates:?}",
                platform.os
            );
            let expected_url = format!(
                "{}/polyipseity/mediapm/releases/download/v{}/{}",
                super::github_download_base(),
                env!("CARGO_PKG_VERSION"),
                platform.release_name()
            );
            assert!(
                candidates.iter().any(|c| matches!(
                    c,
                    PayloadCandidate::Fetch { urls } if urls == &vec![expected_url.clone()]
                )),
                "missing exact-version fetch candidate for {tool_id} {}: {candidates:?}",
                platform.os
            );
            let has_artifact = candidates.iter().any(|c| {
                matches!(
                    c,
                    PayloadCandidate::External {
                        stage: ExternalPayloadStage::GithubActionsArtifact {
                            owner,
                            repo,
                            workflow,
                            artifact,
                            member,
                        }
                    } if owner == "polyipseity"
                        && repo == "mediapm"
                        && workflow == "release-rolling.yml"
                        && artifact == "mediapm-platforms"
                        && member == &platform.release_name()
                )
            });
            if cfg!(debug_assertions) {
                assert!(
                    has_artifact,
                    "debug build should include artifact stage for {tool_id} {}",
                    platform.os
                );
            } else {
                assert!(
                    !has_artifact,
                    "release build must not include artifact stage for {tool_id} {}",
                    platform.os
                );
            }
            let has_generated = candidates.iter().any(|c| {
                matches!(
                    c,
                    PayloadCandidate::External { stage: ExternalPayloadStage::Generated { tool_id: tid, os, arch } }
                        if tid == tool_id && os == platform.os && arch == platform.arch
                )
            });
            assert_eq!(
                has_generated, generator_installed,
                "generated candidate presence mismatch for {tool_id} {}",
                platform.os
            );
        }
    }

    #[test]
    fn mediapm_builtin_sources_are_fallback_chain() {
        assert_builtin_chain("media-tagger", false);
        assert_builtin_chain("media-tag-edit", false);
        assert_builtin_chain("media-tagger", true);
    }

    #[tokio::test]
    async fn mediapm_builtin_canonical_version_is_unchanged_by_stage() {
        let (_fetch, meta) =
            super::resolve_tool_fetch("media-tagger", &VersionSpec::Latest, None, None)
                .await
                .expect("resolve");
        assert_eq!(meta.canonical_version, crate::global::MEDIAPM_GIT_HASH);
        let (_fetch2, meta2) = super::resolve_tool_fetch_with_generator(
            "media-tagger",
            &VersionSpec::Latest,
            None,
            None,
            Some(&ToolPayloadGenerator::new(|_, _, _| Err("unused".to_string()))),
        )
        .await
        .expect("resolve with generator");
        assert_eq!(meta2.canonical_version, crate::global::MEDIAPM_GIT_HASH);
    }

    async fn seeded_yt_dlp_cache() -> (ToolDownloadCache, mediapm_utils::temp::ManagedTempDir) {
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        let api = super::github_api_base();
        let api_url = format!("{api}/repos/yt-dlp/yt-dlp/releases/latest");
        cache
            .store_bytes(
                "default",
                &api_url,
                b"2025.07.15\na1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
            )
            .await;
        (cache, temp_dir)
    }

    #[tokio::test]
    async fn resolve_tool_fetch_preserves_fetch_without_generator() {
        let _env = crate::example_isolation::lock_process_env();
        let (cache, _tmp) = seeded_yt_dlp_cache().await;
        let (fetch, _meta) = super::resolve_tool_fetch_with_generator(
            "yt-dlp",
            &VersionSpec::Latest,
            Some((&*cache, "default")),
            None,
            None,
        )
        .await
        .expect("resolve yt-dlp");
        assert!(!fetch.sources.is_empty());
        for source in &fetch.sources {
            assert!(matches!(source.producer, SourceProducer::Fetch { .. }));
        }
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_tool_fetch_appends_generation_when_enabled() {
        let _env = crate::example_isolation::lock_process_env();
        let (cache, _tmp) = seeded_yt_dlp_cache().await;
        let generator = ToolPayloadGenerator::new(|_, _, _| Err("unused".to_string()));
        let (fetch, _meta) = super::resolve_tool_fetch_with_generator(
            "yt-dlp",
            &VersionSpec::Latest,
            Some((&*cache, "default")),
            None,
            Some(&generator),
        )
        .await
        .expect("resolve yt-dlp with generator");
        assert!(!fetch.sources.is_empty());
        for source in &fetch.sources {
            match &source.producer {
                SourceProducer::Chain { candidates } => {
                    assert!(matches!(candidates.first(), Some(PayloadCandidate::Fetch { .. })));
                    assert!(matches!(
                        candidates.last(),
                        Some(PayloadCandidate::External {
                            stage: ExternalPayloadStage::Generated { .. }
                        })
                    ));
                }
                other => panic!("expected chain, got {other:?}"),
            }
        }
        cache.shutdown().await;
    }

    async fn seed_five_tools_metadata(cache: &ToolDownloadCache, domain: &str) {
        let api = super::github_api_base();
        for (repo, tag, hash) in [
            ("yt-dlp/yt-dlp", "2025.07.15", "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0"),
            ("denoland/deno", "v2.2.12", "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1"),
            ("complexlogic/rsgain", "v3.7", "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2"),
            ("chmln/sd", "v1.1.0", "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3"),
        ] {
            let api_url = format!("{api}/repos/{repo}/releases/latest");
            cache.store_bytes(domain, &api_url, format!("{tag}\n{hash}").as_bytes()).await;
        }
        cache
            .store_bytes(
                domain,
                &format!("{api}/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10"),
                b"autobuild-2025-07-15-12-00",
            )
            .await;
        let key = format!(
            "{api}/repos/FFmpeg-Builds/FFmpeg-Builds/releases/tags/autobuild-2025-07-15-12-00"
        );
        cache
            .store_bytes(
                domain,
                &key,
                b"ffmpeg-master-latest-win64-gpl-shared.zip\nffmpeg-master-latest-win64-gpl.zip\nffmpeg-master-latest-linux64-gpl-shared.tar.xz\nffmpeg-master-latest-linux64-gpl.tar.xz",
            )
            .await;
        cache
            .store_bytes(
                domain,
                &format!(
                    "{}/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
                    super::ffmpeg::martin_riedl_base()
                ),
                b"1759500000_N-127260-g7bc3576910",
            )
            .await;
        let base = super::ffmpeg::jellyfin_base();
        cache
            .store_bytes(
                domain,
                &format!("{base}/files/ffmpeg/macos/"),
                b"<a href=\"latest-7.x/\">latest-7.x/</a><a href=\"latest-8.x/\">latest-8.x/</a>",
            )
            .await;
        cache
            .store_bytes(
                domain,
                &format!("{base}/files/ffmpeg/macos/latest-8.x/arm64/macarm64-gpl.txt"),
                b"jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz\n",
            )
            .await;
        cache
            .store_bytes(
                domain,
                &format!("{base}/files/ffmpeg/macos/latest-8.x/x86_64/mac64-gpl.txt"),
                b"jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz\n",
            )
            .await;
    }

    #[test]
    fn mediapm_builtin_release_tag_is_exact_v_version() {
        let fetch = super::fallback::mediapm_builtin_fetch(
            "media-tagger",
            std::path::Path::new("/tmp/mediapm"),
            super::fallback::PayloadBuildProfile::Release,
            false,
        );
        let v = env!("CARGO_PKG_VERSION");
        for source in &fetch.sources {
            let SourceProducer::Chain { candidates } = &source.producer else {
                panic!("expected chain");
            };
            let fetch_urls: Vec<&String> = candidates
                .iter()
                .filter_map(|c| match c {
                    PayloadCandidate::Fetch { urls } => urls.first(),
                    _ => None,
                })
                .collect();
            assert_eq!(fetch_urls.len(), 1, "expected exactly one fetch candidate");
            let url = fetch_urls[0];
            assert!(
                url.contains(&format!("/releases/download/v{v}/")),
                "url should contain exact version tag: {url}"
            );
            assert!(!url.contains("/releases/latest"), "url must not use releases/latest: {url}");
            assert!(
                !url.contains(crate::global::MEDIAPM_GIT_HASH),
                "url must not use git hash: {url}"
            );
        }
    }

    #[test]
    fn release_profile_omits_actions_artifact_stage() {
        let debug = super::fallback::mediapm_builtin_fetch(
            "media-tagger",
            std::path::Path::new("/tmp/mediapm"),
            super::fallback::PayloadBuildProfile::Debug,
            false,
        );
        let release = super::fallback::mediapm_builtin_fetch(
            "media-tagger",
            std::path::Path::new("/tmp/mediapm"),
            super::fallback::PayloadBuildProfile::Release,
            false,
        );
        for source in &debug.sources {
            let SourceProducer::Chain { candidates } = &source.producer else {
                panic!("expected chain");
            };
            assert!(
                candidates.iter().any(|c| matches!(
                    c,
                    PayloadCandidate::External {
                        stage: ExternalPayloadStage::GithubActionsArtifact { .. }
                    }
                )),
                "debug should include artifact stage"
            );
        }
        for source in &release.sources {
            let SourceProducer::Chain { candidates } = &source.producer else {
                panic!("expected chain");
            };
            assert!(
                !candidates.iter().any(|c| matches!(
                    c,
                    PayloadCandidate::External {
                        stage: ExternalPayloadStage::GithubActionsArtifact { .. }
                    }
                )),
                "release must not include artifact stage"
            );
        }
    }

    #[test]
    fn disabled_generator_omits_generation_candidate() {
        let fetch = super::fallback::mediapm_builtin_fetch(
            "media-tagger",
            std::path::Path::new("/tmp/mediapm"),
            super::fallback::PayloadBuildProfile::Release,
            false,
        );
        for source in &fetch.sources {
            let SourceProducer::Chain { candidates } = &source.producer else {
                panic!("expected chain");
            };
            assert!(
                !candidates.iter().any(|c| matches!(
                    c,
                    PayloadCandidate::External { stage: ExternalPayloadStage::Generated { .. } }
                )),
                "generation candidate should be omitted when stubs are disabled"
            );
        }
    }

    #[tokio::test]
    async fn enabled_generator_appends_generation_candidate_for_non_builtin_tool() {
        let _env = crate::example_isolation::lock_process_env();
        let (cache, _tmp) = seeded_yt_dlp_cache().await;
        let generator = ToolPayloadGenerator::new(|_, _, _| Err("unused".to_string()));
        let (fetch, _meta) = super::resolve_tool_fetch_with_generator(
            "yt-dlp",
            &VersionSpec::Latest,
            Some((&*cache, "default")),
            None,
            Some(&generator),
        )
        .await
        .expect("resolve yt-dlp with generator");
        for source in &fetch.sources {
            match &source.producer {
                SourceProducer::Chain { candidates } => {
                    assert!(matches!(
                        candidates.last(),
                        Some(PayloadCandidate::External {
                            stage: ExternalPayloadStage::Generated { .. }
                        })
                    ));
                }
                other => panic!("expected chain with generated fallback, got {other:?}"),
            }
        }
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_tool_fetch_without_generator_preserves_provider_shapes() {
        let _env = crate::example_isolation::lock_process_env();
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            ToolDownloadCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        seed_five_tools_metadata(&cache, "default").await;

        for tool in ["yt-dlp", "ffmpeg", "deno", "rsgain", "sd"] {
            let (fetch, _meta) =
                super::resolve_tool_fetch(tool, &VersionSpec::Latest, Some((&*cache, "default")), None)
                    .await
                    .unwrap_or_else(|e| panic!("resolve {tool} failed: {e}"));
            assert!(!fetch.sources.is_empty(), "{tool} should have sources");
            for source in &fetch.sources {
                assert!(
                    matches!(
                        source.producer,
                        SourceProducer::Fetch { .. } | SourceProducer::NoPayload
                    ),
                    "{tool} source for {}/{} should remain Fetch/NoPayload, got {:?}",
                    source.os,
                    source.arch,
                    source.producer
                );
            }
        }
        cache.shutdown().await;
    }
}

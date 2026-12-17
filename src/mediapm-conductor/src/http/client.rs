//! Shared async HTTP client for conductor tool-fetch operations.
//!
//! # Decoupling contract
//!
//! This module is **fully self-contained**: it depends on external crates
//! (`reqwest`, `futures-util`, `bytes`, `std`) plus the leaf
//! [`mediapm_utils::http_gate`] module, and intentionally imports **nothing
//! from `crate::`**. It defines its own error type [`HttpClientError`] rather
//! than using `ConductorError`.
//!
//! This design makes the module independently extractable into a standalone
//! crate. If you ever need to share this client outside `mediapm-conductor`,
//! copy the directory together with `http_gate` and adjust the `Cargo.toml`
//! dependencies — no code changes to the module body are required.
//!
//! # Per-host concurrency
//!
//! [`send_gated`] is the only sanctioned way to send a request built from the
//! shared clients: it acquires a slot on the process-wide
//! [`mediapm_utils::http_gate::HostGate`] for the `host:port` serving the
//! request, and a redirect hop re-acquires for its own target.
//! The returned [`GatedResponse`] keeps its slot until the body is consumed or
//! the response (or its byte stream) is dropped.
//!
//! # Error boundary
//!
//! The unit of encapsulation is [`HttpClientError`]. Every function returns
//! this type. The caller in `crate::tools::provider` maps it to
//! `ConductorError` at the call site, never inside this module.

use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use mediapm_utils::http_gate::{HostGate, HostPermit, global_host_gate};
use reqwest::header::{
    AUTHORIZATION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, HeaderMap, HeaderValue,
    LOCATION, PROXY_AUTHORIZATION, REFERER, TRANSFER_ENCODING, WWW_AUTHENTICATE,
};
use reqwest::{Client, Method, Request, RequestBuilder, Response, StatusCode, Url};

/// User-Agent string for all outbound HTTP requests from the conductor.
const MEDIAPM_USER_AGENT: &str =
    concat!("mediapm/", env!("CARGO_PKG_VERSION"), " (+", env!("CARGO_PKG_REPOSITORY"), ")");

/// Default TCP connect timeout used for outbound HTTP requests.
const DEFAULT_CONNECT_TIMEOUT_SECONDS: u64 = 30;

/// Default request timeout used for payload downloads.
const DEFAULT_REQUEST_TIMEOUT_SECONDS: u64 = 60 * 30;

/// Environment variable used to override request timeout seconds.
const REQUEST_TIMEOUT_ENV: &str = "MEDIAPM_HTTP_TIMEOUT_SECONDS";

/// Errors produced by the HTTP client module.
///
/// This is a self-contained error type that does **not** reference
/// `ConductorError`. Callers map this to their own error domain at
/// the call site.
#[derive(Debug)]
pub enum HttpClientError {
    /// Building the `reqwest::Client` failed.
    ClientBuildFailed(String),
}

impl std::fmt::Display for HttpClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HttpClientError::ClientBuildFailed(msg) => {
                write!(f, "HTTP client build failed: {msg}")
            }
        }
    }
}

impl std::error::Error for HttpClientError {}

/// Process-wide shared `reqwest::Client` initialization state (follows redirects).
static SHARED_HTTP_CLIENT: OnceLock<Result<Client, HttpClientError>> = OnceLock::new();

/// Returns the process-wide shared async HTTP client.
///
/// The client itself follows no redirect: [`send_gated`] follows them hop by
/// hop so each hop is charged to the host serving it.
///
/// # Errors
///
/// Returns an error if the process-wide `reqwest::Client` fails to build.
pub fn shared_http_client() -> Result<&'static Client, &'static HttpClientError> {
    match SHARED_HTTP_CLIENT.get_or_init(build_shared_http_client) {
        Ok(client) => Ok(client),
        Err(err) => Err(err),
    }
}

/// Builds an HTTP client that follows no redirect.
///
/// Redirect following lives in [`send_gated`], which can re-acquire the gate
/// for every hop; a client that followed them internally would hide the
/// intermediate hosts.
fn build_shared_http_client() -> Result<Client, HttpClientError> {
    let timeout_seconds = std::env::var(REQUEST_TIMEOUT_ENV)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|value| *value >= 30)
        .unwrap_or(DEFAULT_REQUEST_TIMEOUT_SECONDS);

    Client::builder()
        .connect_timeout(Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECONDS))
        .timeout(Duration::from_secs(timeout_seconds))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(MEDIAPM_USER_AGENT)
        .build()
        .map_err(|source| {
            HttpClientError::ClientBuildFailed(format!(
                "building shared HTTP client for conductor failed: {source}"
            ))
        })
}

/// Maximum redirect hops [`send_gated`] follows, matching `reqwest`'s default.
pub const MAX_REDIRECTS: usize = 10;

/// Extracts the `host:port` gate key from an HTTP URL.
///
/// The port is the explicit one or the scheme's default, so `https://a/x` and
/// `https://a:443/y` share a key. Answers `None` for a URL with no host or no
/// known default port; this client only ever sends `http`/`https` requests, for
/// which both are always present.
fn host_port_key(url: &Url) -> Option<String> {
    Some(HostGate::key(url.host_str()?, url.port_or_known_default()?))
}

/// Acquires one gate permit for `url`'s host, if it has a gateable key.
async fn acquire_for(gate: &HostGate, url: &Url) -> Option<HostPermit> {
    match host_port_key(url) {
        Some(key) => Some(gate.acquire(key).await),
        None => None,
    }
}

/// A response holding its per-host slot until its body is consumed or dropped.
///
/// Consuming methods (`text`, `bytes`) keep the slot for the duration of the
/// read; [`bytes_stream`](Self::bytes_stream) moves it into the returned
/// stream, so an abandoned stream releases the slot only when dropped.
#[derive(Debug)]
pub struct GatedResponse {
    /// The underlying response.
    response: Response,
    /// The host slot, held for this response's whole body lifetime.
    permit: Option<HostPermit>,
}

impl GatedResponse {
    /// Wraps `response`, keeping `permit` alive until the wrapper is dropped.
    fn new(response: Response, permit: Option<HostPermit>) -> Self {
        Self { response, permit }
    }

    /// The response status.
    #[must_use]
    pub fn status(&self) -> StatusCode {
        self.response.status()
    }

    /// The response headers.
    #[must_use]
    pub fn headers(&self) -> &HeaderMap {
        self.response.headers()
    }

    /// The final URL that served the response.
    #[must_use]
    pub fn url(&self) -> &Url {
        self.response.url()
    }

    /// The `Content-Length` of the body, when declared.
    #[must_use]
    pub fn content_length(&self) -> Option<u64> {
        self.response.content_length()
    }

    /// The HTTP version of the response.
    #[must_use]
    pub fn version(&self) -> reqwest::Version {
        self.response.version()
    }

    /// Whether the status is a success, returning this response when it is.
    ///
    /// # Errors
    ///
    /// Returns the `reqwest::Error` for a non-success status.
    pub fn error_for_status_ref(&self) -> Result<&Self, reqwest::Error> {
        self.response.error_for_status_ref()?;
        Ok(self)
    }

    /// Whether the status is a success, returning this response when it is.
    ///
    /// # Errors
    ///
    /// Returns the `reqwest::Error` for a non-success status.
    pub fn error_for_status(self) -> Result<Self, reqwest::Error> {
        let Self { response, permit } = self;
        response.error_for_status().map(|response| Self { response, permit })
    }

    /// Reads the whole body as text, holding the host slot until it is read.
    ///
    /// # Errors
    ///
    /// Returns the `reqwest::Error` when the body cannot be read.
    pub async fn text(self) -> Result<String, reqwest::Error> {
        self.response.text().await
    }

    /// Reads the whole body as bytes, holding the host slot until it is read.
    ///
    /// # Errors
    ///
    /// Returns the `reqwest::Error` when the body cannot be read.
    pub async fn bytes(self) -> Result<Bytes, reqwest::Error> {
        self.response.bytes().await
    }

    /// Streams the body, holding the host slot until the stream ends or is dropped.
    #[must_use]
    pub fn bytes_stream(self) -> GatedByteStream {
        GatedByteStream { stream: Box::pin(self.response.bytes_stream()), permit: self.permit }
    }
}

/// A byte stream that keeps its host slot until the body ends or it is dropped.
///
/// The slot is held by a field rather than by the stream's producer, so abandoning the stream halfway through a body still releases it exactly once, and an exhausted body releases it before the stream value is dropped.
pub struct GatedByteStream {
    /// The underlying response body stream.
    stream: Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>,
    /// The host slot, held for the stream's lifetime (or until the body ends).
    permit: Option<HostPermit>,
}

impl std::fmt::Debug for GatedByteStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatedByteStream").finish_non_exhaustive()
    }
}

impl Stream for GatedByteStream {
    type Item = Result<Bytes, reqwest::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let next = this.stream.as_mut().poll_next(cx);
        if matches!(next, Poll::Ready(None)) {
            // The body ended: release the slot now rather than at drop, so a
            // caller that keeps the stream value around cannot starve the gate.
            this.permit.take();
        }
        next
    }
}

/// Sends `request` through `client`, acquiring the process-wide gate for every
/// hop and following redirects itself.
///
/// Redirect following mirrors `reqwest`'s default policy: at most
/// [`MAX_REDIRECTS`] hops, `301`/`302` turn `POST` into `GET`, `303` turns
/// anything but `HEAD` into `GET`, `307`/`308` preserve method and body, and
/// `Authorization`/`Cookie` headers are dropped when a hop crosses hosts.
/// Unlike `reqwest`, exceeding the limit returns the last redirect response
/// instead of an error, because a `reqwest::Error` cannot be constructed here.
///
/// # Errors
///
/// Returns the `reqwest::Error` from building or sending a hop.
pub async fn send_gated(
    client: &Client,
    request: RequestBuilder,
) -> Result<GatedResponse, reqwest::Error> {
    send_gated_with_gate(global_host_gate(), client, request).await
}

/// Sends `request` through `client`, acquiring `gate` for every hop.
///
/// Same redirect behaviour as [`send_gated`]; the gate is explicit so a test
/// can use a small limit instead of the process-wide one.
///
/// # Errors
///
/// Returns the `reqwest::Error` from building or sending a hop.
pub async fn send_gated_with_gate(
    gate: &HostGate,
    client: &Client,
    request: RequestBuilder,
) -> Result<GatedResponse, reqwest::Error> {
    let mut request = request.build()?;
    let mut hops = 0usize;
    loop {
        let previous = request.url().clone();
        let permit = acquire_for(gate, &previous).await;
        let cloned = request.try_clone();
        let response = client.execute(request).await?;
        let status = response.status();
        let location = redirect_location(&response, &previous);
        let Some(mut next) = cloned else {
            return Ok(GatedResponse::new(response, permit));
        };
        let Some(location) = location else {
            return Ok(GatedResponse::new(response, permit));
        };
        if hops >= MAX_REDIRECTS {
            return Ok(GatedResponse::new(response, permit));
        }
        hops += 1;
        drop(response);
        drop(permit);
        apply_redirect(&mut next, status, &location, &previous);
        request = next;
    }
}

/// The target of a redirect response, resolved against the serving URL.
fn redirect_location(response: &Response, previous: &Url) -> Option<Url> {
    if !matches!(
        response.status(),
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    ) {
        return None;
    }
    let location = response.headers().get(LOCATION)?.to_str().ok()?;
    previous.join(location).ok()
}

/// Rewrites `request` into the next hop, mirroring `reqwest`'s redirect layer.
fn apply_redirect(request: &mut Request, status: StatusCode, location: &Url, previous: &Url) {
    match status {
        StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND => {
            if *request.method() == Method::POST {
                *request.method_mut() = Method::GET;
                *request.body_mut() = None;
                drop_payload_headers(request.headers_mut());
            }
        }
        StatusCode::SEE_OTHER => {
            if *request.method() != Method::HEAD {
                *request.method_mut() = Method::GET;
            }
            *request.body_mut() = None;
            drop_payload_headers(request.headers_mut());
        }
        // 307/308 preserve method and body, and no other status reaches here.
        _ => {}
    }
    *request.url_mut() = location.clone();
    if is_cross_host(location, previous) {
        let headers = request.headers_mut();
        for name in [AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION, WWW_AUTHENTICATE] {
            headers.remove(name);
        }
        headers.remove("cookie2");
    }
    if let Some(referer) = make_referer(location, previous) {
        request.headers_mut().insert(REFERER, referer);
    }
}

/// Drops the headers describing the body a redirect discarded.
fn drop_payload_headers(headers: &mut HeaderMap) {
    for name in [CONTENT_TYPE, CONTENT_LENGTH, CONTENT_ENCODING, TRANSFER_ENCODING] {
        headers.remove(name);
    }
}

/// Whether `next` names a different host or port than `previous`.
fn is_cross_host(next: &Url, previous: &Url) -> bool {
    next.host_str() != previous.host_str()
        || next.port_or_known_default() != previous.port_or_known_default()
}

/// The `Referer` a redirect from `previous` to `next` carries, matching
/// `reqwest`'s default referer behaviour.
fn make_referer(next: &Url, previous: &Url) -> Option<HeaderValue> {
    if next.scheme() == "http" && previous.scheme() == "https" {
        return None;
    }
    let mut referer = previous.clone();
    let _ = referer.set_username("");
    let _ = referer.set_password(None);
    referer.set_fragment(None);
    referer.as_str().parse().ok()
}

#[cfg(test)]
mod tests {
    /// The shared conductor User-Agent embeds the repository URL from Cargo metadata.
    #[test]
    fn shared_user_agent_embeds_repository_url() {
        assert_eq!(
            super::MEDIAPM_USER_AGENT,
            concat!(
                "mediapm/",
                env!("CARGO_PKG_VERSION"),
                " (+",
                env!("CARGO_PKG_REPOSITORY"),
                ")"
            )
        );
        assert!(super::MEDIAPM_USER_AGENT.contains(env!("CARGO_PKG_REPOSITORY")));
        assert!(super::MEDIAPM_USER_AGENT.contains("https://github.com/polyipseity/mediapm"));
    }

    /// An exhausted body releases its host slot before the stream is dropped.
    #[test]
    fn an_exhausted_stream_releases_its_host_permit() {
        use std::task::{Context, Poll, Waker};

        use bytes::Bytes;
        use futures_util::Stream;
        use mediapm_utils::http_gate::HostGate;

        use super::GatedByteStream;

        let gate = HostGate::new(1);
        let permit = gate.acquire_blocking("gate.test:80");
        let body =
            futures_util::stream::iter(vec![Ok::<_, reqwest::Error>(Bytes::from_static(b"body"))]);
        let mut gated = Box::pin(GatedByteStream { stream: Box::pin(body), permit: Some(permit) });
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(gated.as_mut().poll_next(&mut cx).is_ready(), "the body yields its chunk");
        assert_eq!(gate.in_flight("gate.test:80"), 1, "a live body keeps its slot");
        assert!(matches!(gated.as_mut().poll_next(&mut cx), Poll::Ready(None)));
        assert_eq!(
            gate.in_flight("gate.test:80"),
            0,
            "an exhausted body releases its slot before the stream is dropped"
        );
    }
}

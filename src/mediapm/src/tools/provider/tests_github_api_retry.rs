//! Retry behaviour of [`github_api_get`], the shared GitHub API request path.
//!
//! Every provider call site goes through this helper, so its retry policy is
//! tested here once rather than per tool: a transient failure is retried with
//! backoff, a server-directed `Retry-After` is honoured, the attempt budget is
//! finite, and a transport failure surfaces as the same typed error.
//!
//! The tests run on tokio's paused clock (`start_paused = true`), so the
//! backoff sleeps cost no wall time; the virtual elapsed time is asserted where
//! the policy (not the jitter) decides the delay.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use super::*;

/// Mounts one GET route whose answer is chosen by call number.
///
/// Entry `n` answers the `n`-th request and the last entry answers every
/// request after it, so a test writes only the sequence it cares about.
/// Returns the call counter, which proves how many attempts were made.
async fn mount_sequenced_get(
    server: &wiremock::MockServer,
    answers: Vec<wiremock::ResponseTemplate>,
) -> Arc<AtomicU32> {
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);
    let responder = move |_request: &wiremock::Request| {
        let index = counter.fetch_add(1, Ordering::SeqCst) as usize;
        answers
            .get(index)
            .or_else(|| answers.last())
            .cloned()
            .unwrap_or_else(|| wiremock::ResponseTemplate::new(500))
    };
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .respond_with(responder)
        .mount(server)
        .await;
    calls
}

/// Builds the client the retry tests drive the helper with.
///
/// Deliberately not the shared provider client: that one carries a 30 s
/// connect and 30 min request timeout, and tokio's paused clock auto-advances
/// past them while the test waits on real socket I/O, failing the request
/// before the mock can answer. A timeout-free client leaves the paused clock
/// governing only the helper's own backoff sleeps.
fn retry_test_client() -> reqwest::Client {
    reqwest::Client::new()
}

/// Two transient 502s are retried and the third answer is returned, so an
/// upstream hiccup costs a delay instead of the whole resolve. Every provider
/// call site shares this helper, so the retry is proven here once.
#[tokio::test(start_paused = true)]
async fn github_api_get_retries_two_502s_then_succeeds() {
    let server = wiremock::MockServer::start().await;
    let calls = mount_sequenced_get(
        &server,
        vec![
            wiremock::ResponseTemplate::new(502),
            wiremock::ResponseTemplate::new(502),
            wiremock::ResponseTemplate::new(200).set_body_string("release"),
        ],
    )
    .await;

    let url = format!("{}/repos/x/y/releases/latest", server.uri());
    let body = github_api_get(&retry_test_client(), &url, None)
        .await
        .expect("two 502s then a 200 must succeed");

    assert_eq!(body, b"release");
    assert_eq!(calls.load(Ordering::SeqCst), 3, "two retries, then the success");
}

/// A 429 carrying `Retry-After: 1` waits the second the server asked for
/// rather than the shorter jittered backoff: the virtual clock moves by at
/// least that second before the retry. Without honouring the header the
/// elapsed time could not exceed the 250 ms first-attempt ceiling.
#[tokio::test(start_paused = true)]
async fn retry_after_is_honoured_on_429() {
    let server = wiremock::MockServer::start().await;
    mount_sequenced_get(
        &server,
        vec![
            wiremock::ResponseTemplate::new(429).insert_header("Retry-After", "1"),
            wiremock::ResponseTemplate::new(200).set_body_string("ok"),
        ],
    )
    .await;

    let url = format!("{}/repos/x/y/releases/latest", server.uri());
    let started = tokio::time::Instant::now();
    let body =
        github_api_get(&retry_test_client(), &url, None).await.expect("429 then 200 must succeed");
    let elapsed = started.elapsed();

    assert_eq!(body, b"ok");
    assert!(
        elapsed >= std::time::Duration::from_secs(1),
        "Retry-After: 1 must be waited out, got {elapsed:?}"
    );
}

/// The attempt budget is finite: a permanently failing endpoint is tried
/// exactly [`GITHUB_API_MAX_ATTEMPTS`] times and then reported as the typed
/// error naming the URL, so a dead upstream fails instead of hanging.
#[tokio::test(start_paused = true)]
async fn permanent_502_exhausts_the_attempt_budget() {
    let server = wiremock::MockServer::start().await;
    let calls = mount_sequenced_get(&server, vec![wiremock::ResponseTemplate::new(502)]).await;

    let url = format!("{}/repos/x/y/releases/latest", server.uri());
    let error = github_api_get(&retry_test_client(), &url, None)
        .await
        .expect_err("a permanent 502 must fail");

    let message = error.to_string();
    assert!(message.contains("GitHub API request failed"), "{message}");
    assert!(message.contains(&url), "the error names the URL: {message}");
    assert!(message.contains("502"), "the error names the status: {message}");
    assert_eq!(calls.load(Ordering::SeqCst), GITHUB_API_MAX_ATTEMPTS, "five attempts");
}

/// A transport failure (nothing listening on the port) is retried like a
/// transient status and surfaces as the same typed error, not a panic or a
/// bare `reqwest` error.
#[tokio::test(start_paused = true)]
async fn transport_failure_reports_the_typed_error() {
    // Port 1 is never a listening mediapm service, so the connection is
    // refused immediately and the retry loop is what the test measures.
    let url = "http://127.0.0.1:1/repos/x/y/releases/latest";
    let error = github_api_get(&retry_test_client(), url, None)
        .await
        .expect_err("a refused connection must fail");

    let message = error.to_string();
    assert!(message.contains("GitHub API request failed"), "{message}");
    assert!(message.contains(url), "the error names the URL: {message}");
    assert!(message.contains("transport error"), "the failure kind is stated: {message}");
}

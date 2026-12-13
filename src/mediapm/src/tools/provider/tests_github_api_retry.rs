//! Retry behaviour of [`github_api_get`], the shared GitHub API request path.
//!
//! Every provider call site goes through this helper, so its retry policy is
//! tested here once rather than per tool: a transient failure is retried with
//! backoff, a server-directed `Retry-After` is honoured, the attempt budget is
//! finite, the whole-request deadline also bounds one attempt, a hostile
//! `Retry-After` cannot overflow the retry clock, and a transport failure
//! surfaces as the same typed error.
//!
//! The tests run on the real clock: tokio's paused clock auto-advances to the
//! next timer while a real socket answer is still pending, which would turn
//! the per-attempt deadline into an instant timeout. The backoff sleeps are
//! capped at 2 s, so the suite stays fast, and `Retry-After` is proven by real
//! elapsed time.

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
#[tokio::test]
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
/// rather than the shorter jittered backoff: at least that second elapses
/// before the retry. Without honouring the header the elapsed time could not
/// exceed the 250 ms first-attempt ceiling.
#[tokio::test]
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
#[tokio::test]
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
#[tokio::test]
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

/// A `Retry-After` larger than the clock can represent is a clean deadline
/// error, not a panic: the header parses as any `u64` seconds, so the retry
/// time is computed with `checked_add`.
#[tokio::test]
async fn overflowing_retry_after_is_a_deadline_error() {
    let server = wiremock::MockServer::start().await;
    mount_sequenced_get(
        &server,
        vec![
            wiremock::ResponseTemplate::new(429)
                .insert_header("Retry-After", "18446744073709551615"),
            wiremock::ResponseTemplate::new(200).set_body_string("unreachable"),
        ],
    )
    .await;

    let url = format!("{}/repos/x/y/releases/latest", server.uri());
    let error = github_api_get(&retry_test_client(), &url, None)
        .await
        .expect_err("an unrepresentable retry time must fail");
    let message = error.to_string();
    assert!(message.contains("retry deadline exceeded"), "{message}");
}

/// The deadline bounds one attempt, not only the sleeps between them: a
/// response that arrives after the remaining budget fails with the typed
/// error instead of waiting for the shared client's 30-minute timeout.
#[tokio::test]
async fn response_past_the_deadline_is_cut_off() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .respond_with(
            wiremock::ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(30)),
        )
        .mount(&server)
        .await;

    let url = format!("{}/repos/x/y/releases/latest", server.uri());
    let error = github_api_get_within(
        &retry_test_client(),
        &url,
        None,
        std::time::Duration::from_millis(100),
    )
    .await
    .expect_err("a response past the deadline must fail");

    let message = error.to_string();
    assert!(message.contains("GitHub API request failed"), "{message}");
    assert!(message.contains("timed out"), "the deadline is named: {message}");
}

/// The exponential ceiling reaches the cap on the last retry the attempt
/// budget allows, so the cap is live policy rather than a constant nothing can
/// reach, and the worst-case sleep stays far inside the whole-request
/// deadline.
#[test]
fn backoff_cap_binds_and_worst_case_fits_the_deadline() {
    let last_retry = GITHUB_API_MAX_ATTEMPTS - 1;
    assert_eq!(
        github_api_backoff_ceiling_ms(last_retry),
        GITHUB_API_MAX_DELAY_MS,
        "the cap must bind on the last retry"
    );
    let worst_case_ms: u64 = (1..GITHUB_API_MAX_ATTEMPTS).map(github_api_backoff_ceiling_ms).sum();
    assert!(
        u128::from(worst_case_ms) < GITHUB_API_TOTAL_DEADLINE.as_millis(),
        "worst-case backoff {worst_case_ms} ms must stay inside the deadline"
    );
}

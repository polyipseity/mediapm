//! Per-host HTTP gate: one limit per `host:port`, shared by every client.
//!
//! The gate is exercised through `send_gated_with_gate` with a small local
//! `HostGate`, so the process-wide default never leaks into the timing.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use mediapm_conductor::http::client::{send_gated_with_gate, shared_http_client};
use mediapm_utils::http_gate::HostGate;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// Answers after a delay, recording when each request arrived.
///
/// The delay is server-side (`ResponseTemplate::set_delay`), so no worker is
/// blocked and the recorded arrivals measure real overlap: requests whose
/// arrivals fall inside one response window were served concurrently.
#[derive(Clone)]
struct ConcurrencyProbe {
    /// Arrival time of each served request.
    arrivals: Arc<Mutex<Vec<Instant>>>,
    /// How long each response occupies the connection.
    delay: Duration,
}

impl ConcurrencyProbe {
    /// A probe holding each response for `delay`.
    fn new(delay: Duration) -> Self {
        Self { arrivals: Arc::new(Mutex::new(Vec::new())), delay }
    }

    /// The highest number of requests whose response windows
    /// `[arrival, arrival + delay)` overlapped, evaluated at each arrival.
    ///
    /// A request occupies the server from its arrival until its delayed
    /// response is sent, so the overlap at `t` counts exactly those windows
    /// containing `t`; the maximum over all `t` is attained at an arrival.
    fn peak_overlap(&self) -> usize {
        let arrivals = self.arrivals.lock().expect("arrivals");
        arrivals
            .iter()
            .map(|start| {
                arrivals
                    .iter()
                    .filter(|other| **other <= *start && *start < **other + self.delay)
                    .count()
            })
            .max()
            .unwrap_or(0)
    }
}

impl Respond for ConcurrencyProbe {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        self.arrivals.lock().expect("arrivals").push(Instant::now());
        ResponseTemplate::new(200).set_body_string("ok").set_delay(self.delay)
    }
}

/// The gate key of a mock server: its loopback host and port.
fn gate_key(server: &MockServer) -> String {
    let address = server.address();
    format!("{}:{}", address.ip(), address.port())
}

/// Mounts a probe answering every `GET /probe`.
async fn mount_probe(server: &MockServer, probe: &ConcurrencyProbe) {
    Mock::given(method("GET")).and(path("/probe")).respond_with(probe.clone()).mount(server).await;
}

/// One host never serves more than its limit at once, however many tasks ask.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_host_never_exceeds_its_limit() {
    let server = MockServer::start().await;
    let probe = ConcurrencyProbe::new(Duration::from_millis(40));
    mount_probe(&server, &probe).await;
    let gate = HostGate::new(2);
    let client = shared_http_client().expect("shared client");
    let url = format!("{}/probe", server.uri());

    let mut tasks = Vec::new();
    for _ in 0..6 {
        tasks.push(tokio::spawn({
            let gate = gate.clone();
            let url = url.clone();
            async move {
                let response =
                    send_gated_with_gate(&gate, client, client.get(url)).await.expect("request");
                response.text().await.expect("body")
            }
        }));
    }
    for task in tasks {
        assert_eq!(task.await.expect("join"), "ok");
    }

    let peak = probe.peak_overlap();
    assert!(peak <= 2, "two slots admit at most two concurrent requests, saw {peak}");
    assert!(peak >= 2, "the requests really overlapped, saw {peak}");
    assert_eq!(gate.in_flight(&gate_key(&server)), 0, "every slot is released");
}

/// Two hosts have independent limits: a held slot on one does not block the
/// other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn different_hosts_do_not_share_a_gate() {
    let first = MockServer::start().await;
    let second = MockServer::start().await;
    mount_probe(&first, &ConcurrencyProbe::new(Duration::ZERO)).await;
    mount_probe(&second, &ConcurrencyProbe::new(Duration::ZERO)).await;
    let gate = HostGate::new(1);
    let client = shared_http_client().expect("shared client");

    let held = gate.acquire_blocking(gate_key(&first));
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        send_gated_with_gate(&gate, client, client.get(format!("{}/probe", second.uri()))),
    )
    .await
    .expect("the second host has its own slot")
    .expect("request");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    drop(held);
}

/// A redirect hop is charged to the host serving it: with the target host's
/// only slot held, the redirect cannot complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redirect_hop_is_charged_to_the_target_host() {
    let origin = MockServer::start().await;
    let target = MockServer::start().await;
    mount_probe(&target, &ConcurrencyProbe::new(Duration::ZERO)).await;
    Mock::given(method("GET"))
        .and(path("/redirect"))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("Location", format!("{}/probe", target.uri()).as_str()),
        )
        .mount(&origin)
        .await;
    let gate = HostGate::new(1);
    let client = shared_http_client().expect("shared client");

    let held = gate.acquire_blocking(gate_key(&target));
    let url = format!("{}/redirect", origin.uri());
    let mut task = tokio::spawn(async move {
        send_gated_with_gate(&gate, client, client.get(url)).await.expect("request")
    });

    // Wait until the origin served the redirect, so the pending state below is
    // the target's gate and not a slow first hop.
    for _ in 0..100 {
        if origin.received_requests().await.is_some_and(|requests| !requests.is_empty()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut task).await.is_err(),
        "the redirect target's held slot must block the hop"
    );

    drop(held);
    let response = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("released slot admits the hop")
        .expect("join");
    assert_eq!(response.url().host_str(), Some("127.0.0.1"));
    assert_eq!(response.url().port(), Some(target.address().port()));
}

/// A streamed body keeps its slot until the stream is dropped, even when the
/// bytes are never consumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_body_keeps_its_slot_until_dropped() {
    let server = MockServer::start().await;
    mount_probe(&server, &ConcurrencyProbe::new(Duration::ZERO)).await;
    let gate = HostGate::new(1);
    let client = shared_http_client().expect("shared client");
    let url = format!("{}/probe", server.uri());

    let first = send_gated_with_gate(&gate, client, client.get(url.clone())).await.expect("first");
    let stream = first.bytes_stream();
    let mut second =
        tokio::spawn(async move { send_gated_with_gate(&gate, client, client.get(url)).await });

    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut second).await.is_err(),
        "an unconsumed stream still holds the only slot"
    );

    drop(stream);
    let second = tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .expect("dropping the stream releases the slot")
        .expect("join");
    second.expect("request");
}

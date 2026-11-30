//! `AcoustID` API key auth service.
//!
//! Login probes the key with the strict lookup operation unless the caller
//! explicitly chooses the offline path. The key lives only in the unified
//! auth file.

use std::path::Path;

use mediapm_conductor::http::client::shared_http_client;
use serde::{Deserialize, Serialize};

use super::error::AuthError;
use super::prompt::SecretPrompt;
use super::service::{AuthEndpoints, AuthOutcome, AuthServiceId};
use super::store::{AcoustIdCredential, load_auth_file, remove_service, save_auth_file};

/// Canonical `AcoustID` lookup endpoint.
///
/// This lives in the always-compiled auth module so the auth service compiles
/// without the `media-tagger` feature.
pub const DEFAULT_ACOUSTID_ENDPOINT: &str = "https://api.acoustid.org/v2/lookup";

/// Debug-only seam redirecting the lookup probe to a test server.
const ENDPOINT_ENV: &str = "MEDIAPM_ACOUSTID_BASE";

/// Fixed fingerprint used only to validate a key.
///
/// Well formed on purpose: a value the server cannot decode would fail with
/// code 3 before the key were examined on a hypothetical reordering, and a
/// mocked probe would never notice. `probe_fingerprint_decodes` pins the shape.
const PROBE_FINGERPRINT: &str = "AQAAA0mUaEkSRZEGAA";

/// Duration of the three seconds of silence behind [`PROBE_FINGERPRINT`].
const PROBE_DURATION_SECONDS: u32 = 3;

/// Returns the effective `AcoustID` lookup endpoint.
///
/// In a debug build the value is the `MEDIAPM_ACOUSTID_BASE` override when
/// set, read per call (never cached in a `OnceLock`). A release build ignores
/// the variable (`cfg!(debug_assertions)` is false), so the environment cannot
/// redirect the validation probe in a shipped binary.
fn endpoint() -> String {
    if cfg!(debug_assertions) {
        std::env::var(ENDPOINT_ENV).unwrap_or_else(|_| DEFAULT_ACOUSTID_ENDPOINT.to_owned())
    } else {
        DEFAULT_ACOUSTID_ENDPOINT.to_owned()
    }
}

/// Wire-format query parameters for the key-validation probe.
///
/// `Debug` is deliberately not derived: `client` carries the secret and must
/// never enter a log or diagnostic dump.
#[derive(Serialize)]
struct ProbeQuery<'a> {
    /// API key issued by `AcoustID`.
    client: &'a str,
    /// Fixed fingerprint used for the probe.
    fingerprint: &'a str,
    /// Fixed duration paired with the fingerprint.
    duration: u32,
    /// Requested lookup metadata projections.
    meta: &'a str,
    /// Output response format.
    format: &'a str,
}

/// Error payload `AcoustID` returns alongside a non-`ok` status.
#[derive(Debug, Deserialize)]
struct ProbeError {
    /// Numeric code from `acoustid.api.errors`.
    code: u32,
    /// Human-readable message, forwarded verbatim to the user.
    message: String,
}

/// Lookup response shape: either `{"status":"ok",...}` or an error object.
#[derive(Debug, Deserialize)]
struct ProbeResponse {
    /// API status string (`ok` on success).
    status: String,
    /// Error detail, present when `status` is not `ok`.
    #[serde(default)]
    error: Option<ProbeError>,
}

/// `AcoustID` error code for a fingerprint the server refused.
const ERROR_INVALID_FINGERPRINT: u32 = 3;
/// `AcoustID` error code for an application key the server refused.
const ERROR_INVALID_APPLICATION_KEY: u32 = 4;
/// `AcoustID` error code for a user key the server refused.
const ERROR_INVALID_USER_KEY: u32 = 6;
/// `AcoustID` error code for a lookup that carried no user key where one is required.
const ERROR_USER_KEY_REQUIRED: u32 = 21;

/// Validates one `AcoustID` API key through the strict lookup probe.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`].
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
///
/// # Errors
///
/// Returns [`AuthError::Service`] on HTTP client, transport, body-read, JSON
/// decode, or rejected-key failures. The key is never included in the error
/// text: `reqwest::Error::Display` appends the request URL, so the transport
/// path strips it with [`reqwest::Error::without_url`].
pub async fn validate_api_key(endpoint: &str, api_key: &str) -> Result<(), AuthError> {
    let http_client = shared_http_client().map_err(|error| {
        AuthError::Service(format!("AcoustID HTTP client unavailable: {error}"))
    })?;
    let response = http_client
        .get(endpoint)
        .query(&ProbeQuery {
            client: api_key,
            fingerprint: PROBE_FINGERPRINT,
            duration: PROBE_DURATION_SECONDS,
            meta: "recordings releases",
            format: "json",
        })
        .send()
        .await
        .map_err(|error| {
            let error = error.without_url();
            AuthError::Service(format!("AcoustID request failed: {error}"))
        })?;
    // AcoustID explains a rejection in JSON with a 4xx status. Reading the
    // body first keeps that explanation alive; `error_for_status` would
    // throw it away.
    let status = response.status();
    let payload = response
        .text()
        .await
        .map_err(|error| AuthError::Service(format!("AcoustID response body failed: {error}")))?;
    let decoded = serde_json::from_str::<ProbeResponse>(&payload).map_err(|error| {
        AuthError::Service(format!(
            "AcoustID returned HTTP {status} with an unreadable body: {error}"
        ))
    })?;
    if decoded.status.eq_ignore_ascii_case("ok") {
        return Ok(());
    }
    let Some(error) = decoded.error else {
        return Err(AuthError::Service(format!(
            "AcoustID rejected the API key with status '{}' and HTTP {status}",
            decoded.status
        )));
    };
    match error.code {
        // The client key is validated before the fingerprint is decoded, so
        // a fingerprint complaint proves the key itself was accepted.
        ERROR_INVALID_FINGERPRINT => Ok(()),
        ERROR_INVALID_APPLICATION_KEY => Err(AuthError::Service(format!(
            "AcoustID rejected the application API key (code 4: {}); check the key \
             registered at https://acoustid.org/api-key. The short user key is not \
             accepted here",
            error.message
        ))),
        ERROR_INVALID_USER_KEY => Err(AuthError::Service(format!(
            "AcoustID rejected the user API key (code 6: {}); run \
             'mediapm auth acoustid login'",
            error.message
        ))),
        ERROR_USER_KEY_REQUIRED => Err(AuthError::Service(format!(
            "AcoustID requires a user API key for lookups (code 21: {}); run \
             'mediapm auth acoustid login'",
            error.message
        ))),
        other => Err(AuthError::Service(format!(
            "AcoustID rejected the request (code {other}: {})",
            error.message
        ))),
    }
}

/// Prompts for an `AcoustID` API key, optionally probes it, and stores it.
///
/// # Errors
///
/// Returns [`AuthError`] when the prompt, probe, load, or save fails.
pub async fn login(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
) -> Result<AuthOutcome, AuthError> {
    login_with_endpoint(auth_file, prompt, offline, &endpoint()).await
}

/// Same as [`login`] against a local lookup endpoint.
///
/// # Errors
///
/// Returns [`AuthError`] when the prompt, probe, load, or save fails.
pub async fn login_with_endpoints(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
    endpoints: &AuthEndpoints,
) -> Result<AuthOutcome, AuthError> {
    login_with_endpoint(auth_file, prompt, offline, endpoints.acoustid_base.as_str()).await
}

/// Same as [`login`] with an explicit probe endpoint for hermetic callers.
///
/// # Errors
///
/// Returns [`AuthError`] when the prompt, probe, load, or save fails.
async fn login_with_endpoint(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
    endpoint: &str,
) -> Result<AuthOutcome, AuthError> {
    let api_key = prompt.read_secret("AcoustID API key: ")?;
    if !offline {
        validate_api_key(endpoint, &api_key).await?;
    }
    let mut auth = load_auth_file(auth_file)?.unwrap_or_default();
    auth.services.acoustid = Some(AcoustIdCredential { api_key });
    save_auth_file(auth_file, &auth)?;
    let message = if offline {
        "AcoustID API key stored without validation".to_owned()
    } else {
        "AcoustID API key validated and stored".to_owned()
    };
    Ok(AuthOutcome { message })
}

/// Reports whether the auth file holds an `AcoustID` key, without printing it.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read or decoded.
pub fn status(auth_file: &Path) -> Result<AuthOutcome, AuthError> {
    let logged_in = load_auth_file(auth_file)?.is_some_and(|auth| auth.services.acoustid.is_some());
    let message = if logged_in { "AcoustID: logged in" } else { "AcoustID: not logged in" };
    Ok(AuthOutcome { message: message.to_owned() })
}

/// Removes the stored `AcoustID` key. There is no remote revocation step; the
/// outcome points the user to the page where the key itself is managed.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read, decoded, or saved.
pub fn logout(auth_file: &Path) -> Result<AuthOutcome, AuthError> {
    remove_service(auth_file, AuthServiceId::Acoustid.as_str())?;
    Ok(AuthOutcome {
        message: "AcoustID: logged out locally; manage API keys at https://acoustid.org/api-key"
            .to_owned(),
    })
}

/// Returns the stored `AcoustID` key, or `None` when not logged in.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read or decoded.
pub fn api_key(auth_file: &Path) -> Result<Option<String>, AuthError> {
    Ok(load_auth_file(auth_file)?.and_then(|auth| auth.services.acoustid).map(|auth| auth.api_key))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::ffi::OsString;

    use crate::auth::store::{AuthFile, AuthServices};

    /// A wiremock responder that serves an `AcoustID` error body with a 400.
    async fn acoustid_error(code: u32, message: &str) -> wiremock::MockServer {
        use wiremock::matchers::any;
        use wiremock::{Mock, ResponseTemplate};

        let body =
            format!(r#"{{"error":{{"code":{code},"message":"{message}"}},"status":"error"}}"#);
        let server = wiremock::MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(400).set_body_raw(body, "application/json"))
            .mount(&server)
            .await;
        server
    }

    #[tokio::test]
    async fn code_4_names_the_application_key() {
        let server = acoustid_error(4, "invalid API key").await;
        let error = validate_api_key(&server.uri(), "bad-key").await.expect_err("code 4 must fail");
        let text = error.to_string();
        assert!(text.contains("application"), "message names the application key: {text}");
        assert!(text.contains("invalid API key"), "message carries the server text: {text}");
        assert!(!text.contains("bad-key"), "message never carries the key: {text}");
    }

    #[tokio::test]
    async fn code_3_counts_as_proof_that_the_application_key_was_accepted() {
        let server = acoustid_error(3, "invalid fingerprint").await;
        validate_api_key(&server.uri(), "good-key")
            .await
            .expect("AcoustID validates the client key before the fingerprint");
    }

    #[tokio::test]
    async fn an_unrecognized_code_surfaces_the_server_message() {
        let server = acoustid_error(99, "something new").await;
        let error =
            validate_api_key(&server.uri(), "key").await.expect_err("unknown code must fail");
        let text = error.to_string();
        assert!(text.contains("something new"), "server text survives: {text}");
        assert!(text.contains("99"), "code survives: {text}");
    }

    #[tokio::test]
    async fn code_6_names_the_user_key() {
        let server = acoustid_error(6, "invalid user API key").await;
        let error = validate_api_key(&server.uri(), "app-key").await.expect_err("code 6 must fail");
        let text = error.to_string();
        assert!(text.contains("user API key"), "message names the user key: {text}");
        assert!(text.contains("invalid user API key"), "server text survives: {text}");
        assert!(!text.contains("app-key"), "message never carries the key: {text}");
    }

    #[tokio::test]
    async fn code_21_names_the_user_key_requirement() {
        let server = acoustid_error(21, "user key required").await;
        let error =
            validate_api_key(&server.uri(), "app-key").await.expect_err("code 21 must fail");
        let text = error.to_string();
        assert!(text.contains("requires a user API key"), "message names the rule: {text}");
        assert!(text.contains("user key required"), "server text survives: {text}");
        assert!(!text.contains("app-key"), "message never carries the key: {text}");
    }

    /// Chromaprint is optional, so this guard runs only with `media-tagger`.
    #[cfg(all(test, feature = "media-tagger"))]
    #[test]
    fn probe_fingerprint_decodes() {
        let (values, _algorithm) = chromaprint::decode_fingerprint(PROBE_FINGERPRINT)
            .expect("the probe fingerprint must be a well-formed Chromaprint encoding");
        assert!(!values.is_empty(), "the probe fingerprint must carry values");
    }

    /// Guards the always-compiled auth module against importing a gated builtin.
    #[test]
    fn endpoint_constant_does_not_depend_on_the_media_tagger_feature() {
        let source = include_str!("acoustid.rs");
        // Built from parts so the guard's own source does not match the needle.
        let forbidden_import = concat!("crate::builtins::", "media_tagger");
        assert!(
            !source.contains(forbidden_import),
            "auth must not import a feature-gated builtin module"
        );
        assert_eq!(DEFAULT_ACOUSTID_ENDPOINT, "https://api.acoustid.org/v2/lookup");
    }

    #[tokio::test]
    async fn strict_probe_accepts_an_ok_response() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::query_param("client", "valid-key"))
            .and(wiremock::matchers::query_param("fingerprint", PROBE_FINGERPRINT))
            .and(wiremock::matchers::query_param("duration", PROBE_DURATION_SECONDS.to_string()))
            .and(wiremock::matchers::query_param("meta", "recordings releases"))
            .and(wiremock::matchers::query_param("format", "json"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok", "results": []
            })))
            .mount(&server)
            .await;
        validate_api_key(&server.uri(), "valid-key").await.expect("valid key");
    }

    #[tokio::test]
    async fn strict_probe_rejects_an_error_response() {
        const PROBE_KEY: &str = "probe-key-that-must-not-leak";
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::query_param("client", PROBE_KEY))
            .respond_with(wiremock::ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "status": "error", "error": { "code": 4, "message": "invalid API key" }
            })))
            .mount(&server)
            .await;
        let error = validate_api_key(&server.uri(), PROBE_KEY).await.expect_err("probe must fail");
        let message = error.to_string();
        assert!(message.contains("rejected the application API key"), "{message}");
        assert!(message.contains("code 4: invalid API key"), "{message}");
        assert!(message.contains("https://acoustid.org/api-key"), "{message}");
        assert!(!message.contains(PROBE_KEY), "probe key leaked into error: {message}");
    }

    /// Pins the non-OK body branch: an HTTP 200 alone does not accept a key.
    #[tokio::test]
    async fn strict_probe_rejects_a_200_response_without_ok_status() {
        const KEY: &str = "non-ok-key-that-must-not-leak";
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::query_param("client", KEY))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "error", "results": []
            })))
            .mount(&server)
            .await;

        let error =
            validate_api_key(&server.uri(), KEY).await.expect_err("non-ok status must fail");
        let message = error.to_string();
        assert!(message.contains("status 'error' and HTTP 200 OK"), "{message}");
        assert!(!message.contains(KEY), "probe key leaked into error: {message}");
    }

    /// Pins redaction of the probe query key when the endpoint is unreachable.
    ///
    /// The socket is bound and immediately closed so the request fails before
    /// any HTTP response exists; a stopped mock server can still answer.
    #[tokio::test]
    async fn strict_probe_redacts_the_key_on_transport_failure() {
        const KEY: &str = "transport-key-that-must-not-leak";
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bound socket");
        let uri = format!("http://{}", listener.local_addr().expect("bound address"));
        drop(listener);

        let error = validate_api_key(&uri, KEY).await.expect_err("transport failure must surface");
        let message = error.to_string();
        assert!(message.contains("AcoustID request failed"), "{message}");
        assert!(!message.contains(KEY), "probe key leaked into transport error: {message}");
    }

    /// Pins JSON-decode failure behavior and key redaction for a malformed body.
    #[tokio::test]
    async fn strict_probe_rejects_malformed_json_without_leaking_the_key() {
        const KEY: &str = "json-key-that-must-not-leak";
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::query_param("client", KEY))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_string("not json"))
            .mount(&server)
            .await;

        let error =
            validate_api_key(&server.uri(), KEY).await.expect_err("malformed JSON must fail");
        let message = error.to_string();
        assert!(message.contains("unreadable body"), "{message}");
        assert!(!message.contains(KEY), "probe key leaked into JSON error: {message}");
    }

    #[tokio::test]
    async fn offline_login_stores_a_key_without_a_probe() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec!["offline-key".to_owned()]);
        let outcome = login(&path, &prompt, true).await.expect("offline login");
        assert!(outcome.message.contains("stored without validation"));
        let auth = load_auth_file(&path).expect("load").expect("present");
        assert_eq!(auth.services.acoustid.expect("key").api_key, "offline-key");
    }

    #[tokio::test]
    async fn online_login_validates_and_stores_a_key() {
        const KEY: &str = "online-key";
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::query_param("client", KEY))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok", "results": []
            })))
            .mount(&server)
            .await;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec![KEY.to_owned()]);
        let outcome =
            login_with_endpoint(&path, &prompt, false, &server.uri()).await.expect("online login");
        assert_eq!(outcome.message, "AcoustID API key validated and stored");
        assert_eq!(api_key(&path).expect("api key").as_deref(), Some(KEY));
    }

    #[tokio::test]
    async fn failed_probe_leaves_no_auth_file() {
        const KEY: &str = "rejected-key";
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::query_param("client", KEY))
            .respond_with(wiremock::ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "status": "error", "error": { "code": 4, "message": "invalid API key" }
            })))
            .mount(&server)
            .await;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec![KEY.to_owned()]);
        let error = login_with_endpoint(&path, &prompt, false, &server.uri())
            .await
            .expect_err("probe must reject the key");
        let message = error.to_string();
        assert!(message.contains("AcoustID"), "{message}");
        assert!(!message.contains(KEY), "probe key leaked into error: {message}");
        assert!(!path.exists(), "a failed probe must not create an auth file");
    }

    #[test]
    fn status_api_key_and_logout_use_only_the_auth_file() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        assert_eq!(status(&path).expect("status").message, "AcoustID: not logged in");
        assert!(api_key(&path).expect("api key").is_none());

        let auth = AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential { api_key: "top-secret".to_owned() }),
                ..AuthServices::default()
            },
        };
        save_auth_file(&path, &auth).expect("seed");
        let outcome = status(&path).expect("status");
        assert_eq!(outcome.message, "AcoustID: logged in");
        assert!(!format!("{outcome:?}").contains("top-secret"));
        assert_eq!(api_key(&path).expect("api key").as_deref(), Some("top-secret"));

        let outcome = logout(&path).expect("logout");
        assert!(outcome.message.contains("logged out"));
        assert!(api_key(&path).expect("api key").is_none());
    }

    /// Restores `ENDPOINT_ENV` to `previous` under the process env lock.
    ///
    /// Test scaffolding for seeding a pre-existing value before an
    /// [`EndpointOverride`] is installed; it takes no lock until drop, so the
    /// two guards never nest a non-reentrant mutex acquisition.
    #[cfg(debug_assertions)]
    struct RestoreEndpoint(Option<OsString>);

    #[cfg(debug_assertions)]
    impl Drop for RestoreEndpoint {
        fn drop(&mut self) {
            let _lock = crate::example_isolation::lock_process_env();
            // SAFETY: the process env lock is held for this restore, and no
            // other guard can be alive when this drop runs.
            unsafe {
                match &self.0 {
                    Some(value) => std::env::set_var(ENDPOINT_ENV, value),
                    None => std::env::remove_var(ENDPOINT_ENV),
                }
            }
        }
    }

    /// Installs an endpoint override under the process-wide env lock.
    ///
    /// The guard owns the lock for its whole lifetime; its drop restores the
    /// value read before the first mutation, including during unwinding.
    #[cfg(debug_assertions)]
    struct EndpointOverride {
        previous: Option<OsString>,
        _env_lock: parking_lot::MutexGuard<'static, ()>,
    }

    #[cfg(debug_assertions)]
    impl EndpointOverride {
        fn install(value: &str) -> Self {
            let env_lock = crate::example_isolation::lock_process_env();
            let previous = std::env::var_os(ENDPOINT_ENV);
            // SAFETY: the process env lock is held for this write, and every
            // reader/writer of this seam shares that lock.
            unsafe { std::env::set_var(ENDPOINT_ENV, value) };
            Self { previous, _env_lock: env_lock }
        }
    }

    #[cfg(debug_assertions)]
    impl Drop for EndpointOverride {
        fn drop(&mut self) {
            // SAFETY: the guard still owns the process env lock; its fields
            // are dropped only after this method returns.
            unsafe {
                match &self.previous {
                    Some(value) => std::env::set_var(ENDPOINT_ENV, value),
                    None => std::env::remove_var(ENDPOINT_ENV),
                }
            }
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn endpoint_override_is_read_per_call_in_debug_builds() {
        let override_env = EndpointOverride::install("http://first.invalid");
        let previous = override_env.previous.clone();
        assert_eq!(endpoint(), "http://first.invalid");
        // SAFETY: `override_env` owns the process env lock for this write.
        unsafe { std::env::set_var(ENDPOINT_ENV, "http://second.invalid") };
        assert_eq!(endpoint(), "http://second.invalid");
        drop(override_env);

        // A pre-existing override is restored, not silently replaced by the
        // default; the default applies only when there was no prior value.
        let _lock = crate::example_isolation::lock_process_env();
        assert_eq!(std::env::var_os(ENDPOINT_ENV), previous);
        if previous.is_none() {
            assert_eq!(endpoint(), DEFAULT_ACOUSTID_ENDPOINT);
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn endpoint_override_restores_preexisting_value() {
        const PRIOR: &str = "http://caller.invalid";
        let ambient = {
            let _lock = crate::example_isolation::lock_process_env();
            let ambient = std::env::var_os(ENDPOINT_ENV);
            // SAFETY: the process env lock is held for this write.
            unsafe { std::env::set_var(ENDPOINT_ENV, PRIOR) };
            ambient
        };
        let _restore_ambient = RestoreEndpoint(ambient);

        let override_env = EndpointOverride::install("http://inside.invalid");
        assert_eq!(override_env.previous, Some(OsString::from(PRIOR)));
        assert_eq!(endpoint(), "http://inside.invalid");
        drop(override_env);

        let _lock = crate::example_isolation::lock_process_env();
        assert_eq!(std::env::var_os(ENDPOINT_ENV), Some(OsString::from(PRIOR)));
    }

    #[cfg(debug_assertions)]
    #[test]
    fn endpoint_override_restores_preexisting_value_on_panic() {
        let ambient = {
            let _lock = crate::example_isolation::lock_process_env();
            std::env::var_os(ENDPOINT_ENV)
        };
        let result = std::panic::catch_unwind(|| {
            let _override = EndpointOverride::install("http://panic.invalid");
            assert_eq!(endpoint(), "http://panic.invalid");
            panic!("intentional endpoint override test panic");
        });
        assert!(result.is_err(), "the intentionally panicking scope must unwind");

        let _lock = crate::example_isolation::lock_process_env();
        assert_eq!(std::env::var_os(ENDPOINT_ENV), ambient);
    }
}

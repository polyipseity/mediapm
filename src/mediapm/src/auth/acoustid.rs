//! `AcoustID` issues two different keys. The application API key is registered
//! at `https://acoustid.org/new-application` and is sent as `client`. The user
//! API key is copied from `https://acoustid.org/api-key` and sent as `user`. A
//! lookup needs both, so login prompts for both, and a rejected key names which
//! one failed.

use std::path::Path;

use mediapm_conductor::http::client::shared_http_client;
use serde::{Deserialize, Serialize};

use super::error::AuthError;
use super::notices::{ACOUSTID_LOGIN_HELP, ACOUSTID_LOGOUT_HELP};
use super::prompt::SecretPrompt;
use super::service::{AuthEndpoints, AuthOutcome, AuthReport, AuthReportEntry, AuthServiceId};
use super::store::{AcoustIdCredential, load_auth_file, remove_service, save_auth_file};

/// Canonical `AcoustID` lookup endpoint.
///
/// This lives in the always-compiled auth module so the auth service compiles
/// without the `media-tagger` feature.
pub const DEFAULT_ACOUSTID_ENDPOINT: &str = "https://api.acoustid.org/v2/lookup";

/// Page that issues the application key, sent as `client`.
pub const ACOUSTID_APPLICATION_KEY_URL: &str = "https://acoustid.org/new-application";

/// Page that shows the signed-in user's key, sent as `user`.
///
/// The same key works with any application. Invalidating it here invalidates it
/// everywhere it was pasted.
pub const ACOUSTID_USER_KEY_URL: &str = "https://acoustid.org/api-key";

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
    /// Application API key issued by `AcoustID`.
    client: &'a str,
    /// User API key issued by `AcoustID`.
    user: &'a str,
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

/// What the lookup probe established about the two presented keys.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProbeOutcome {
    /// A lookup answer accepted both the application key and the user key.
    BothKeysAccepted,
    /// The application key was accepted before the fixed fingerprint was rejected.
    ApplicationKeyAccepted,
}

/// Maps an `AcoustID` error code to the message naming the failing key.
///
/// Only the failure codes reach this function. Code 3 is the "no match for
/// this fingerprint" answer and is classified as a success by the caller.
fn classify_probe_error(code: u32) -> AuthError {
    match code {
        ERROR_INVALID_APPLICATION_KEY => AuthError::Service(
            "AcoustID rejected the application API key. Run `mediapm auth login acoustid`."
                .to_owned(),
        ),
        ERROR_INVALID_USER_KEY => AuthError::Service(
            "AcoustID rejected the user API key. Run `mediapm auth login acoustid`.".to_owned(),
        ),
        ERROR_USER_KEY_REQUIRED => AuthError::Service(
            "AcoustID needs a user API key for lookups. Run `mediapm auth login acoustid`."
                .to_owned(),
        ),
        _ => AuthError::Service(
            "AcoustID rejected the request. Run `mediapm auth login acoustid`.".to_owned(),
        ),
    }
}

/// Validates both `AcoustID` API keys through the strict lookup probe.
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
/// decode, or rejected-key failures. Neither key is included in the error
/// text: `reqwest::Error::Display` appends the request URL, so the transport
/// path strips it with [`reqwest::Error::without_url`].
pub async fn validate_api_keys(
    endpoint: &str,
    application_key: &str,
    user_key: &str,
) -> Result<ProbeOutcome, AuthError> {
    let http_client = shared_http_client().map_err(|_error| {
        AuthError::Service(
            "Could not create the AcoustID HTTP client. Run `mediapm auth login acoustid`."
                .to_owned(),
        )
    })?;
    let response = http_client
        .get(endpoint)
        .query(&ProbeQuery {
            client: application_key,
            user: user_key,
            fingerprint: PROBE_FINGERPRINT,
            duration: PROBE_DURATION_SECONDS,
            meta: "recordings releases",
            format: "json",
        })
        .send()
        .await
        .map_err(|error| {
            let _error = error.without_url();
            AuthError::Service(
                "The AcoustID request failed. Run `mediapm auth login acoustid`.".to_owned(),
            )
        })?;
    // AcoustID explains a rejection in JSON with a 4xx status. Reading the
    // body first keeps that explanation alive; `error_for_status` would
    // throw it away.
    let payload = response.text().await.map_err(|_error| {
        AuthError::Service(
            "Could not read the AcoustID response. Run `mediapm auth login acoustid`.".to_owned(),
        )
    })?;
    let decoded = serde_json::from_str::<ProbeResponse>(&payload).map_err(|_error| {
        AuthError::Service(
            "AcoustID returned an unreadable response. Run `mediapm auth login acoustid`."
                .to_owned(),
        )
    })?;
    if decoded.status.eq_ignore_ascii_case("ok") {
        return Ok(ProbeOutcome::BothKeysAccepted);
    }
    let Some(error) = decoded.error else {
        return Err(AuthError::Service(
            "AcoustID rejected the key. Run `mediapm auth login acoustid`.".to_owned(),
        ));
    };
    if error.code == ERROR_INVALID_FINGERPRINT {
        return Ok(ProbeOutcome::ApplicationKeyAccepted);
    }
    Err(classify_probe_error(error.code))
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
    if let Some(stored) = load_auth_file(auth_file)?.and_then(|auth| auth.services.acoustid)
        && !stored.api_key.trim().is_empty()
        && !stored.user_api_key.trim().is_empty()
    {
        return Err(super::service::already_logged_in_error(
            "AcoustID",
            None,
            "mediapm auth logout acoustid",
        ));
    }
    prompt.write_notice(ACOUSTID_LOGIN_HELP)?;
    let api_key = prompt.read_secret("AcoustID application API key: ")?;
    let user_api_key = prompt.read_secret("AcoustID user API key: ")?;
    let probe_outcome = if offline {
        None
    } else {
        Some(validate_api_keys(endpoint, &api_key, &user_api_key).await?)
    };
    let mut auth = load_auth_file(auth_file)?.unwrap_or_default();
    auth.services.acoustid = Some(AcoustIdCredential { api_key, user_api_key });
    save_auth_file(auth_file, &auth)?;
    let message = match probe_outcome {
        None => "AcoustID application and user API keys stored without validation".to_owned(),
        Some(ProbeOutcome::BothKeysAccepted) => {
            "AcoustID application and user API keys validated and stored".to_owned()
        }
        Some(ProbeOutcome::ApplicationKeyAccepted) => {
            "AcoustID application API key accepted; the dummy fingerprint was rejected; \
             both keys stored"
                .to_owned()
        }
    };
    Ok(AuthOutcome::Message(message))
}

/// Reports whether the auth file holds an `AcoustID` key, without printing it.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read or decoded.
pub fn status(auth_file: &Path) -> Result<AuthOutcome, AuthError> {
    let logged_in = load_auth_file(auth_file)?.is_some_and(|auth| auth.services.acoustid.is_some());
    Ok(AuthOutcome::Report(AuthReport {
        entries: vec![AuthReportEntry {
            service: AuthServiceId::Acoustid,
            logged_in,
            details: Vec::new(),
        }],
    }))
}

/// Removes the stored `AcoustID` key. There is no remote revocation step; the
/// outcome points the user to the page where the key itself is managed.
///
/// # Errors
///
/// Returns [`AuthError`] when the prompt, auth file read, decode, or save fails.
pub fn logout(auth_file: &Path, prompt: &dyn SecretPrompt) -> Result<AuthOutcome, AuthError> {
    let stored = load_auth_file(auth_file)?.and_then(|auth| auth.services.acoustid);
    if stored.is_none() {
        return Err(super::service::already_logged_out_error(
            "AcoustID",
            "mediapm auth login acoustid",
        ));
    }
    prompt.write_notice(ACOUSTID_LOGOUT_HELP)?;
    remove_service(auth_file, AuthServiceId::Acoustid.as_str())?;
    Ok(AuthOutcome::Message(format!(
        "AcoustID: logged out locally; the keys stay valid until they are replaced at \
         {ACOUSTID_USER_KEY_URL}"
    )))
}

/// Returns the stored `AcoustID` credential, or `None` when not logged in.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read or decoded.
pub fn credentials(auth_file: &Path) -> Result<Option<AcoustIdCredential>, AuthError> {
    Ok(load_auth_file(auth_file)?.and_then(|auth| auth.services.acoustid))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::cell::RefCell;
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

    #[derive(Debug, Clone, Eq, PartialEq)]
    enum PromptEvent {
        Notice(&'static str),
        Secret(&'static str),
    }

    /// Keeps the notice and label passed to each prompt for an ordering check.
    struct RecordingPrompt {
        secrets: RefCell<Vec<String>>,
        events: RefCell<Vec<PromptEvent>>,
    }

    impl RecordingPrompt {
        fn new(secrets: Vec<String>) -> Self {
            Self { secrets: RefCell::new(secrets), events: RefCell::new(Vec::new()) }
        }
    }

    impl SecretPrompt for RecordingPrompt {
        fn write_notice(&self, text: &str) -> Result<(), AuthError> {
            let notice = match text {
                crate::auth::notices::ACOUSTID_LOGIN_HELP => {
                    crate::auth::notices::ACOUSTID_LOGIN_HELP
                }
                crate::auth::notices::ACOUSTID_LOGOUT_HELP => {
                    crate::auth::notices::ACOUSTID_LOGOUT_HELP
                }
                _ => panic!("unexpected notice: {text}"),
            };
            self.events.borrow_mut().push(PromptEvent::Notice(notice));
            Ok(())
        }

        fn read_secret(&self, label: &'static str) -> Result<String, AuthError> {
            self.events.borrow_mut().push(PromptEvent::Secret(label));
            let mut secrets = self.secrets.borrow_mut();
            let secret = secrets.remove(0);
            if secret.trim().is_empty() {
                return Err(AuthError::EmptySecret);
            }
            Ok(secret.trim().to_owned())
        }
    }

    #[tokio::test]
    async fn login_prompts_for_the_application_key_then_the_user_key() {
        use wiremock::matchers::query_param;

        let ok = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .and(query_param("client", "application-key"))
            .and(query_param("user", "user-key"))
            .respond_with(
                wiremock::ResponseTemplate::new(200)
                    .set_body_raw(r#"{"status":"ok","results":[]}"#, "application/json"),
            )
            .mount(&ok)
            .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec![
            "application-key".to_owned(),
            "user-key".to_owned(),
        ]);

        login_with_endpoint(&auth_file, &prompt, false, &ok.uri())
            .await
            .expect("login stores both keys");

        let stored = credentials(&auth_file).expect("read").expect("present");
        assert_eq!(stored.api_key, "application-key");
        assert_eq!(stored.user_api_key, "user-key");
    }

    #[tokio::test]
    async fn login_labels_both_hidden_prompts_by_key_kind() {
        let ok = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(
                wiremock::ResponseTemplate::new(200)
                    .set_body_raw(r#"{"status":"ok","results":[]}"#, "application/json"),
            )
            .mount(&ok)
            .await;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt =
            RecordingPrompt::new(vec!["application-key".to_owned(), "user-key".to_owned()]);

        login_with_endpoint(&auth_file, &prompt, false, &ok.uri())
            .await
            .expect("login reads both secrets");

        let events = prompt.events.into_inner();
        assert_eq!(events.len(), 3, "one notice and two secrets: {events:?}");
        assert!(
            matches!(events[1], PromptEvent::Secret(label) if label.contains("application")),
            "first label names the application key: {events:?}"
        );
        assert!(
            matches!(events[2], PromptEvent::Secret(label) if label.contains("user")),
            "second label names the user key: {events:?}"
        );
    }

    #[tokio::test]
    async fn login_prints_the_key_pages_before_asking_for_any_key() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let prompt = RecordingPrompt::new(vec!["app".to_owned(), "user".to_owned()]);
        login_with_endpoint(&dir.path().join("auth.json"), &prompt, true, "http://127.0.0.1:1")
            .await
            .expect("offline login");

        let events = prompt.events.into_inner();
        assert_eq!(
            events.first(),
            Some(&PromptEvent::Notice(crate::auth::notices::ACOUSTID_LOGIN_HELP)),
            "the help text must precede the first prompt"
        );
        assert!(
            matches!(events.get(1), Some(PromptEvent::Secret(label)) if label.contains("application")),
            "the application key is asked first: {events:?}"
        );
        assert!(
            matches!(events.get(2), Some(PromptEvent::Secret(label)) if label.contains("user")),
            "the user key is asked second: {events:?}"
        );
    }

    #[tokio::test]
    async fn code_3_login_message_states_application_key_accepted_and_fingerprint_rejected() {
        let server = acoustid_error(3, "invalid fingerprint").await;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec![
            "application-key".to_owned(),
            "user-key".to_owned(),
        ]);

        let outcome = login_with_endpoint(&auth_file, &prompt, false, &server.uri())
            .await
            .expect("code 3 accepts the application key");

        assert_eq!(
            outcome.render_plain(),
            "\u{2713} AcoustID application API key accepted; the dummy fingerprint was rejected; both keys stored"
        );
    }

    #[tokio::test]
    async fn code_4_names_the_application_key() {
        let server = acoustid_error(4, "invalid API key").await;
        let error = validate_api_keys(&server.uri(), "bad-key", "user-key")
            .await
            .expect_err("code 4 must fail");
        assert_eq!(
            error.to_string(),
            "AcoustID rejected the application API key. Run `mediapm auth login acoustid`."
        );
        assert!(!error.to_string().contains("bad-key"), "probe key leaked into error: {error}");
    }

    #[tokio::test]
    async fn code_3_counts_as_proof_that_the_application_key_was_accepted() {
        let server = acoustid_error(3, "invalid fingerprint").await;
        let outcome = validate_api_keys(&server.uri(), "good-key", "user-key")
            .await
            .expect("AcoustID validates the client key before the fingerprint");
        assert_eq!(outcome, ProbeOutcome::ApplicationKeyAccepted);
    }

    #[tokio::test]
    async fn an_unrecognized_code_returns_a_clear_error() {
        let server = acoustid_error(99, "something new").await;
        let error = validate_api_keys(&server.uri(), "key", "user-key")
            .await
            .expect_err("unknown code must fail");
        assert_eq!(
            error.to_string(),
            "AcoustID rejected the request. Run `mediapm auth login acoustid`."
        );
        assert!(!error.to_string().contains("key"), "probe key leaked into error: {error}");
    }

    #[tokio::test]
    async fn code_6_names_the_user_key() {
        let server = acoustid_error(6, "invalid user API key").await;
        let error = validate_api_keys(&server.uri(), "app-key", "user-key")
            .await
            .expect_err("code 6 must fail");
        assert_eq!(
            error.to_string(),
            "AcoustID rejected the user API key. Run `mediapm auth login acoustid`."
        );
        assert!(!error.to_string().contains("app-key"), "probe key leaked into error: {error}");
    }

    #[tokio::test]
    async fn code_21_names_the_user_key_requirement() {
        let server = acoustid_error(21, "user key required").await;
        let error = validate_api_keys(&server.uri(), "app-key", "user-key")
            .await
            .expect_err("code 21 must fail");
        assert_eq!(
            error.to_string(),
            "AcoustID needs a user API key for lookups. Run `mediapm auth login acoustid`."
        );
        assert!(!error.to_string().contains("app-key"), "probe key leaked into error: {error}");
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

    /// The application key and the user key are issued on different pages, and
    /// the login help names the page that issues each key.
    #[test]
    fn key_guidance_names_the_page_that_issues_each_key() {
        assert_eq!(ACOUSTID_APPLICATION_KEY_URL, "https://acoustid.org/new-application");
        assert_eq!(ACOUSTID_USER_KEY_URL, "https://acoustid.org/api-key");

        let help = crate::auth::notices::ACOUSTID_LOGIN_HELP;
        assert!(
            help.contains(ACOUSTID_APPLICATION_KEY_URL),
            "login help must name the application-key page: {help}"
        );
        assert!(
            help.contains(ACOUSTID_USER_KEY_URL),
            "login help must name the user-key page: {help}"
        );

        assert_eq!(
            classify_probe_error(4).to_string(),
            "AcoustID rejected the application API key. Run `mediapm auth login acoustid`."
        );
        assert_eq!(
            classify_probe_error(6).to_string(),
            "AcoustID rejected the user API key. Run `mediapm auth login acoustid`."
        );
    }

    #[tokio::test]
    async fn strict_probe_accepts_an_ok_response() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::query_param("client", "valid-key"))
            .and(wiremock::matchers::query_param("user", "valid-user-key"))
            .and(wiremock::matchers::query_param("fingerprint", PROBE_FINGERPRINT))
            .and(wiremock::matchers::query_param("duration", PROBE_DURATION_SECONDS.to_string()))
            .and(wiremock::matchers::query_param("meta", "recordings releases"))
            .and(wiremock::matchers::query_param("format", "json"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok", "results": []
            })))
            .mount(&server)
            .await;
        let outcome = validate_api_keys(&server.uri(), "valid-key", "valid-user-key")
            .await
            .expect("valid keys");
        assert_eq!(outcome, ProbeOutcome::BothKeysAccepted);
    }

    #[tokio::test]
    async fn strict_probe_rejects_an_error_response() {
        const PROBE_KEY: &str = "probe-key-that-must-not-leak";
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::query_param("client", PROBE_KEY))
            .and(wiremock::matchers::query_param("user", "probe-user-key"))
            .respond_with(wiremock::ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "status": "error", "error": { "code": 4, "message": "invalid API key" }
            })))
            .mount(&server)
            .await;
        let error = validate_api_keys(&server.uri(), PROBE_KEY, "probe-user-key")
            .await
            .expect_err("probe must fail");
        let message = error.to_string();
        assert_eq!(
            message,
            "AcoustID rejected the application API key. Run `mediapm auth login acoustid`."
        );
        assert!(!message.contains(PROBE_KEY), "probe key leaked into error: {message}");
        assert!(!message.contains("probe-user-key"), "user key leaked into error: {message}");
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

        let error = validate_api_keys(&server.uri(), KEY, "non-ok-user-key")
            .await
            .expect_err("non-ok status must fail");
        let message = error.to_string();
        assert_eq!(message, "AcoustID rejected the key. Run `mediapm auth login acoustid`.");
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

        let error = validate_api_keys(&uri, KEY, "transport-user-key")
            .await
            .expect_err("transport failure must surface");
        let message = error.to_string();
        assert!(message.contains("AcoustID request failed"), "{message}");
        assert!(!message.contains(KEY), "probe key leaked into transport error: {message}");
        assert!(
            !message.contains("transport-user-key"),
            "user key leaked into transport error: {message}"
        );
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

        let error = validate_api_keys(&server.uri(), KEY, "json-user-key")
            .await
            .expect_err("malformed JSON must fail");
        let message = error.to_string();
        assert_eq!(
            message,
            "AcoustID returned an unreadable response. Run `mediapm auth login acoustid`."
        );
        assert!(!message.contains(KEY), "probe key leaked into JSON error: {message}");
    }

    #[tokio::test]
    async fn offline_login_stores_a_key_without_a_probe() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec![
            "offline-key".to_owned(),
            "offline-user-key".to_owned(),
        ]);
        let outcome = login(&path, &prompt, true).await.expect("offline login");
        assert!(outcome.render_plain().contains("stored without validation"));
        let stored = credentials(&path).expect("load").expect("present");
        assert_eq!(stored.api_key, "offline-key");
        assert_eq!(stored.user_api_key, "offline-user-key");
    }

    #[tokio::test]
    async fn online_login_validates_and_stores_a_key() {
        const KEY: &str = "online-key";
        const USER_KEY: &str = "online-user-key";
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::query_param("client", KEY))
            .and(wiremock::matchers::query_param("user", USER_KEY))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok", "results": []
            })))
            .mount(&server)
            .await;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt =
            crate::auth::prompt::FixedPrompt::new(vec![KEY.to_owned(), USER_KEY.to_owned()]);
        let outcome =
            login_with_endpoint(&path, &prompt, false, &server.uri()).await.expect("online login");
        assert_eq!(
            outcome.render_plain(),
            "\u{2713} AcoustID application and user API keys validated and stored"
        );
        let stored = credentials(&path).expect("credentials").expect("present");
        assert_eq!(stored.api_key, KEY);
        assert_eq!(stored.user_api_key, USER_KEY);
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
        let prompt = crate::auth::prompt::FixedPrompt::new(vec![
            KEY.to_owned(),
            "rejected-user-key".to_owned(),
        ]);
        let error = login_with_endpoint(&path, &prompt, false, &server.uri())
            .await
            .expect_err("probe must reject the key");
        let message = error.to_string();
        assert!(message.contains("AcoustID"), "{message}");
        assert!(!message.contains(KEY), "probe key leaked into error: {message}");
        assert!(!message.contains("rejected-user-key"), "user key leaked into error: {message}");
        assert!(!path.exists(), "a failed probe must not create an auth file");
    }

    #[test]
    fn status_credentials_and_logout_use_only_the_auth_file() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        assert_eq!(
            status(&path).expect("status").render_plain(),
            "\u{2013} AcoustID: not logged in"
        );
        assert!(credentials(&path).expect("credentials").is_none());

        let auth = AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential {
                    api_key: "top-secret".to_owned(),
                    user_api_key: "top-secret-user".to_owned(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        save_auth_file(&path, &auth).expect("seed");
        let outcome = status(&path).expect("status");
        assert_eq!(outcome.render_plain(), "\u{2713} AcoustID: logged in");
        assert!(!format!("{outcome:?}").contains("top-secret"));
        assert_eq!(
            credentials(&path).expect("credentials").expect("present").api_key,
            "top-secret"
        );
        assert!(!format!("{auth:?}").contains("top-secret-user"));

        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());
        let outcome = logout(&path, &prompt).expect("logout");
        assert!(outcome.render_plain().contains("logged out"));
        assert!(credentials(&path).expect("credentials").is_none());
    }

    /// Both keys stored is a finished login, so a second one is refused.
    #[tokio::test]
    async fn login_refuses_when_both_keys_are_stored() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(
            &path,
            &AuthFile {
                services: AuthServices {
                    musicbrainz: None,
                    acoustid: Some(AcoustIdCredential {
                        api_key: "application".to_owned(),
                        user_api_key: "user".to_owned(),
                    }),
                },
                ..AuthFile::default()
            },
        )
        .expect("seed keys");

        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());
        let error =
            login(&path, &prompt, true).await.expect_err("stored keys must refuse a second login");

        let message = error.to_string();
        assert!(message.contains("already logged in"), "{message}");
        assert!(message.contains("mediapm auth logout acoustid"), "{message}");
    }

    /// Nothing stored is already logged out.
    #[tokio::test]
    async fn logout_refuses_when_nothing_is_stored() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());

        let error = logout(&path, &prompt).expect_err("nothing to log out of");

        let message = error.to_string();
        assert!(message.contains("already logged out"), "{message}");
        assert!(message.contains("mediapm auth login acoustid"), "{message}");
    }

    /// Restores `ENDPOINT_ENV` to `previous` on drop.
    ///
    /// Test scaffolding for seeding a pre-existing value before an
    /// [`EndpointOverride`] is installed. The guard holds the process env lock
    /// for its lifetime; the lock is reentrant so a nested `EndpointOverride`
    /// can be installed while this guard is alive.
    #[cfg(debug_assertions)]
    struct RestoreEndpoint {
        previous: Option<OsString>,
        _env_lock: parking_lot::ReentrantMutexGuard<'static, ()>,
    }

    #[cfg(debug_assertions)]
    impl RestoreEndpoint {
        /// Restores `previous` on drop.
        #[expect(dead_code, reason = "constructor required by task brief; no current call site")]
        fn restore(previous: Option<OsString>) -> Self {
            let env_lock = crate::example_isolation::lock_process_env();
            Self { previous, _env_lock: env_lock }
        }

        /// Captures the current value, installs `value`, and restores the
        /// captured value on drop.
        fn install_for_test(value: &str) -> Self {
            let env_lock = crate::example_isolation::lock_process_env();
            let previous = std::env::var_os(ENDPOINT_ENV);
            // SAFETY: the process env lock is held for this write.
            unsafe { std::env::set_var(ENDPOINT_ENV, value) };
            Self { previous, _env_lock: env_lock }
        }
    }

    #[cfg(debug_assertions)]
    impl Drop for RestoreEndpoint {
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

    /// Installs an endpoint override under the process-wide env lock.
    ///
    /// The guard owns the lock for its whole lifetime; its drop restores the
    /// value read before the first mutation, including during unwinding.
    #[cfg(debug_assertions)]
    struct EndpointOverride {
        previous: Option<OsString>,
        _env_lock: parking_lot::ReentrantMutexGuard<'static, ()>,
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
        let _restore_ambient = RestoreEndpoint::install_for_test(PRIOR);

        let override_env = EndpointOverride::install("http://inside.invalid");
        assert_eq!(override_env.previous, Some(OsString::from(PRIOR)));
        assert_eq!(endpoint(), "http://inside.invalid");
        drop(override_env);

        let _lock = crate::example_isolation::lock_process_env();
        assert_eq!(std::env::var_os(ENDPOINT_ENV), Some(OsString::from(PRIOR)));
    }

    #[cfg(debug_assertions)]
    #[test]
    fn endpoint_override_restores_the_value_the_guard_installed_after_a_panic() {
        // `RestoreEndpoint` installs the value under the process env lock and
        // restores the ambient one on drop, so the assertion never compares
        // against a value another test could have changed between two reads.
        let _ambient = RestoreEndpoint::install_for_test("http://caller.invalid");

        let result = std::panic::catch_unwind(|| {
            let _override = EndpointOverride::install("http://panic.invalid");
            assert_eq!(endpoint(), "http://panic.invalid");
            panic!("intentional endpoint override test panic");
        });
        assert!(result.is_err(), "the intentionally panicking scope must unwind");

        let _lock = crate::example_isolation::lock_process_env();
        assert_eq!(
            std::env::var_os(ENDPOINT_ENV),
            Some(OsString::from("http://caller.invalid")),
            "the panic path must restore the value that was installed"
        );
    }
}

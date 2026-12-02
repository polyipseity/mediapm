//! Stateful local stand-ins for the upstream auth endpoints.
//!
//! The production contracts this mirrors live in `src/mediapm/src/auth/musicbrainz.rs`
//! (scope string, `/oauth2/authorize`, `/oauth2/token`, `/oauth2/revoke`, and the
//! loopback redirect URI) and `src/mediapm/src/auth/acoustid.rs` (`/v2/lookup`).
//! This support crate cannot depend on `mediapm`, so the constants are repeated
//! here; the source files above are the contract to update if either changes.

use std::fmt;
use std::sync::Arc;

use crate::mock_musicbrainz::{RECORDING_MBID, RELEASE_MBID};
use parking_lot::Mutex;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

/// Scope string sent by `MUSICBRAINZ_OAUTH_SCOPES` in production.
pub const SCOPE_STRING: &str = "profile tag rating collection";

/// Default client id used by helper requests unless a test configures another.
pub const CLIENT_ID: &str = "mediapm-mock-client";

/// Default client secret used by helper requests. It is fixed test data, never a real credential.
pub const CLIENT_SECRET: &str = "mediapm-mock-client-secret";

/// Loopback redirect URI shape used by `perform_oauth_login` in production.
const REDIRECT_URI: &str = "http://127.0.0.1:45678/callback";

/// State value the helper sends through authorize and back to the callback.
const STATE: &str = "mock-oauth-state";

/// Static refresh-token pool, so `latest_refresh_token` can return a borrowed value.
const REFRESH_TOKENS: &[&str] = &[
    "mock-refresh-token-00",
    "mock-refresh-token-01",
    "mock-refresh-token-02",
    "mock-refresh-token-03",
    "mock-refresh-token-04",
    "mock-refresh-token-05",
    "mock-refresh-token-06",
    "mock-refresh-token-07",
];

/// Static access-token pool, paired by index with [`REFRESH_TOKENS`].
const ACCESS_TOKENS: &[&str] = &[
    "mock-access-token-00",
    "mock-access-token-01",
    "mock-access-token-02",
    "mock-access-token-03",
    "mock-access-token-04",
    "mock-access-token-05",
    "mock-access-token-06",
    "mock-access-token-07",
];

/// Token response returned by the helper methods.
///
/// `Debug` redacts both token fields so a failed assertion cannot print them.
#[derive(Clone, PartialEq, Eq, serde::Deserialize)]
pub struct TokenExchange {
    /// Access token issued by the mock.
    pub access_token: String,
    /// Refresh token issued by the mock, when the endpoint issued one.
    pub refresh_token: Option<String>,
    /// Scope string echoed by the token endpoint.
    pub scope: String,
    /// Token lifetime in seconds.
    pub expires_in: u64,
}

impl fmt::Debug for TokenExchange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenExchange")
            .field("access_token", &"[REDACTED]")
            .field("refresh_token", &self.refresh_token.as_ref().map(|_| "[REDACTED]"))
            .field("scope", &self.scope)
            .field("expires_in", &self.expires_in)
            .finish()
    }
}

/// Forced HTTP outcome for the token and revoke form endpoints.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MockEndpointOutcome {
    /// Let the endpoint apply its normal stateful behavior.
    #[default]
    Success,
    /// Answer with 400 and a fixed error body.
    BadRequest,
    /// Answer with 500 and a fixed error body.
    ServerError,
}

/// Response shape the `AcoustID` lookup probe returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AcoustIdProbeResponse {
    /// A valid lookup answer with a recording and release candidate.
    #[default]
    Ok,
    /// A non-2xx upstream answer.
    NonSuccess,
    /// A 2xx answer whose body is not JSON.
    MalformedJson,
    /// A JSON answer whose `status` is not `ok`.
    NonOkStatus,
}

/// Result of a revoke request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RevokeOutcome {
    /// Whether the mock recognized and revoked the token.
    pub revoked: bool,
}

/// One token the mock issued, with its current revocation state.
struct IssuedToken {
    refresh_token: &'static str,
    revoked: bool,
}

/// What the mock saw on one authorize request.
struct AuthorizationObservation {
    challenge: String,
    redirected: bool,
}

/// State shared by the mounted responders and the test-facing helpers.
struct AuthState {
    /// Client id accepted by authorize, token, and revoke requests.
    client_id: String,
    /// Client secret accepted by token and revoke forms.
    client_secret: String,
    issued: Vec<IssuedToken>,
    next_sequence: usize,
    last_refresh_token: Option<&'static str>,
    authorization_code: Option<String>,
    authorization_redirect_uri: Option<String>,
    authorizations: Vec<AuthorizationObservation>,
    acoustid_probe: AcoustIdProbeResponse,
    acoustid_probe_count: usize,
    exchange_outcome: MockEndpointOutcome,
    refresh_outcome: MockEndpointOutcome,
    revoke_outcome: MockEndpointOutcome,
    userinfo_username: String,
    userinfo_request_count: usize,
}

impl AuthState {
    /// Returns the credentials the mounted responders currently accept.
    fn credentials(&self) -> (String, String) {
        (self.client_id.clone(), self.client_secret.clone())
    }

    /// Sets the code the next authorize responder redirects with.
    fn set_authorization_code(&mut self, code: &str) {
        self.authorization_code = Some(code.to_owned());
    }

    /// Records a successful authorize request and its loopback redirect.
    fn record_authorization(&mut self, challenge: &str, redirect_uri: &str) {
        self.authorizations
            .push(AuthorizationObservation { challenge: challenge.to_owned(), redirected: true });
        self.authorization_redirect_uri = Some(redirect_uri.to_owned());
    }

    /// Issues a fresh token pair and records the refresh half for later checks.
    fn issue(&mut self) -> TokenExchange {
        let sequence = self.next_sequence;
        let refresh_token = REFRESH_TOKENS.get(sequence).expect("the token pool is not exhausted");
        let access_token = ACCESS_TOKENS[sequence];
        self.next_sequence += 1;
        self.issued.push(IssuedToken { refresh_token, revoked: false });
        self.last_refresh_token = Some(refresh_token);
        TokenExchange {
            access_token: access_token.to_owned(),
            refresh_token: Some((*refresh_token).to_owned()),
            scope: SCOPE_STRING.to_owned(),
            expires_in: 3600,
        }
    }

    /// Consumes the presented refresh token and issues its replacement.
    fn rotate(&mut self, token: &str) -> Option<TokenExchange> {
        let issued = self
            .issued
            .iter_mut()
            .find(|issued| issued.refresh_token == token && !issued.revoked)?;
        issued.revoked = true;
        Some(self.issue())
    }

    /// Marks a known token as revoked.
    fn revoke(&mut self, token: &str) -> bool {
        let Some(issued) =
            self.issued.iter_mut().find(|issued| issued.refresh_token == token && !issued.revoked)
        else {
            return false;
        };
        issued.revoked = true;
        true
    }
}

/// A local OAuth server that keeps token, refresh, and revoke state across requests.
pub struct MockAuthServer {
    server: MockServer,
    state: Arc<Mutex<AuthState>>,
}

impl MockAuthServer {
    /// Starts a server with the authorize, token, and revoke routes mounted.
    ///
    /// # Panics
    ///
    /// Panics only when the base URL the server reported cannot be parsed.
    pub async fn start() -> Self {
        let server = MockServer::start().await;
        let state = Arc::new(Mutex::new(AuthState {
            client_id: CLIENT_ID.to_owned(),
            client_secret: CLIENT_SECRET.to_owned(),
            issued: Vec::new(),
            next_sequence: 0,
            last_refresh_token: None,
            authorization_code: None,
            authorization_redirect_uri: None,
            authorizations: Vec::new(),
            acoustid_probe: AcoustIdProbeResponse::Ok,
            acoustid_probe_count: 0,
            exchange_outcome: MockEndpointOutcome::Success,
            refresh_outcome: MockEndpointOutcome::Success,
            revoke_outcome: MockEndpointOutcome::Success,
            userinfo_username: "mock-user".to_owned(),
            userinfo_request_count: 0,
        }));

        mount_authorize(&server, Arc::clone(&state)).await;
        mount_token(&server, Arc::clone(&state)).await;
        mount_acoustid(&server, Arc::clone(&state)).await;
        mount_revoke(&server, Arc::clone(&state)).await;
        mount_userinfo(&server, Arc::clone(&state)).await;

        Self { server, state }
    }

    /// Replaces the credentials accepted by this mock and sent by its helpers.
    ///
    /// A consumer that reads credentials from the auth file configures them here
    /// so the mock validates the same id and secret the library sends.
    #[must_use]
    pub fn with_client_credentials(self, client_id: &str, client_secret: &str) -> Self {
        {
            let mut state = self.state.lock();
            client_id.clone_into(&mut state.client_id);
            client_secret.clone_into(&mut state.client_secret);
        }
        self
    }

    /// Runs an authorize request and returns the callback Location header.
    async fn authorize(&self, challenge: &str) -> String {
        let (client_id, _) = self.state.lock().credentials();
        let url = reqwest::Url::parse(&format!("{}/oauth2/authorize", self.server.uri()))
            .expect("the mock server reports a valid base URL");
        let mut url = url;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &client_id)
            .append_pair("redirect_uri", REDIRECT_URI)
            .append_pair("scope", SCOPE_STRING)
            .append_pair("state", STATE)
            .append_pair("code_challenge", challenge)
            .append_pair("code_challenge_method", "S256");
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("a redirect-free local client");
        let Ok(response) = client.get(url).send().await else {
            panic!("the local authorize endpoint did not answer");
        };
        assert!(response.status().is_redirection(), "authorize must redirect");
        response
            .headers()
            .get(reqwest::header::LOCATION)
            .expect("authorize redirect has a location")
            .to_str()
            .expect("authorize redirect location is text")
            .to_owned()
    }

    /// Runs an authorize request and exchanges the resulting code for tokens.
    ///
    /// # Panics
    ///
    /// Panics when the local mock returns anything other than a token response.
    pub async fn exchange_authorization_code(
        &self,
        code: &str,
        code_verifier: &str,
        code_challenge: &str,
    ) -> TokenExchange {
        self.state.lock().set_authorization_code(code);
        self.authorize(code_challenge).await;
        let (client_id, client_secret) = self.state.lock().credentials();
        let form = [
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", REDIRECT_URI),
            ("client_id", client_id.as_str()),
            ("client_secret", client_secret.as_str()),
            ("code_verifier", code_verifier),
        ];
        self.post_token_form(&form).await
    }

    /// Refreshes a token through the local token endpoint.
    ///
    /// # Panics
    ///
    /// Panics when the local mock does not answer with a token response.
    pub async fn refresh(&self, refresh_token: &str) -> TokenExchange {
        let (client_id, client_secret) = self.state.lock().credentials();
        let form = [
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("client_id", client_id.as_str()),
            ("client_secret", client_secret.as_str()),
        ];
        self.post_token_form(&form).await
    }

    /// Revokes a token through the local revoke endpoint.
    ///
    /// # Panics
    ///
    /// Panics when the local mock does not answer the revoke request.
    pub async fn revoke(&self, token: &str) -> RevokeOutcome {
        let (client_id, client_secret) = self.state.lock().credentials();
        let form = [
            ("token", token),
            ("client_id", client_id.as_str()),
            ("client_secret", client_secret.as_str()),
        ];
        let response = reqwest::Client::new()
            .post(format!("{}/oauth2/revoke", self.server.uri()))
            .form(&form)
            .send()
            .await
            .expect("the local revoke endpoint answers");
        RevokeOutcome { revoked: response.status().is_success() }
    }

    /// The OAuth base URL a library caller passes to the mock.
    ///
    /// Production uses a scheme-and-host base and appends `/oauth2/...` itself.
    ///
    /// # Panics
    ///
    /// Panics only when the server reports an unparseable base URL.
    #[must_use]
    pub fn musicbrainz_base_url(&self) -> reqwest::Url {
        reqwest::Url::parse(&self.server.uri()).expect("the mock server reports a valid base URL")
    }

    /// The full `AcoustID` lookup endpoint, including the production `/v2/lookup` path.
    ///
    /// # Panics
    ///
    /// Panics only when the server reports an unparseable lookup URL.
    #[must_use]
    pub fn acoustid_base_url(&self) -> reqwest::Url {
        reqwest::Url::parse(&format!("{}/v2/lookup", self.server.uri()))
            .expect("the mock server reports a valid lookup URL")
    }

    /// Whether a valid authorize request carried a PKCE challenge.
    #[must_use]
    pub fn saw_pkce_challenge(&self) -> bool {
        self.state
            .lock()
            .authorizations
            .iter()
            .any(|authorization| authorization.redirected && !authorization.challenge.is_empty())
    }

    /// Whether an authorize request produced a loopback redirect.
    #[must_use]
    pub fn saw_loopback_redirect(&self) -> bool {
        self.state.lock().authorizations.iter().any(|authorization| authorization.redirected)
    }

    /// The redirect URI carried by the most recent successful authorize request.
    #[must_use]
    pub fn last_authorize_redirect_uri(&self) -> Option<String> {
        self.state.lock().authorization_redirect_uri.clone()
    }

    /// The most recently issued refresh token.
    ///
    /// # Panics
    ///
    /// Panics when no token has been issued yet.
    #[must_use]
    pub fn latest_refresh_token(&self) -> &'static str {
        self.state.lock().last_refresh_token.expect("the mock issued a refresh token")
    }

    /// How many token pairs the mock has issued across exchanges and refreshes.
    #[must_use]
    pub fn issued_token_count(&self) -> usize {
        self.state.lock().issued.len()
    }

    /// Chooses the answer the `AcoustID` lookup endpoint returns from now on.
    pub fn set_acoustid_probe(&self, response: AcoustIdProbeResponse) {
        self.state.lock().acoustid_probe = response;
    }

    /// How many well-shaped `AcoustID` probes the mock has answered.
    #[must_use]
    pub fn acoustid_probe_count(&self) -> usize {
        self.state.lock().acoustid_probe_count
    }

    /// Forces the response shape of the authorization-code exchange endpoint.
    pub fn set_exchange_outcome(&self, outcome: MockEndpointOutcome) {
        self.state.lock().exchange_outcome = outcome;
    }

    /// Forces the response shape of the refresh endpoint.
    pub fn set_refresh_outcome(&self, outcome: MockEndpointOutcome) {
        self.state.lock().refresh_outcome = outcome;
    }

    /// Forces the response shape of the revoke endpoint.
    pub fn set_revoke_outcome(&self, outcome: MockEndpointOutcome) {
        self.state.lock().revoke_outcome = outcome;
    }

    /// Sets the account name returned by the mounted `POST /oauth2/userinfo` route.
    pub fn mount_oauth_userinfo(&self, username: &str) {
        username.clone_into(&mut self.state.lock().userinfo_username);
    }

    /// How many `POST /oauth2/userinfo` requests the mock has answered.
    #[must_use]
    pub fn userinfo_request_count(&self) -> usize {
        self.state.lock().userinfo_request_count
    }

    /// Posts a token form and decodes its JSON answer.
    async fn post_token_form(&self, form: &[(&str, &str)]) -> TokenExchange {
        let response = reqwest::Client::new()
            .post(format!("{}/oauth2/token", self.server.uri()))
            .form(form)
            .send()
            .await
            .expect("the local token endpoint answers");
        assert!(response.status().is_success(), "token endpoint rejected the request shape");
        let bytes = response.bytes().await.expect("token response body");
        serde_json::from_slice(&bytes).expect("token response is JSON")
    }
}

/// Mounts the authorize endpoint; valid requests redirect to the loopback URI.
async fn mount_authorize(server: &MockServer, state: Arc<Mutex<AuthState>>) {
    Mock::given(method("GET"))
        .and(path("/oauth2/authorize"))
        .respond_with(move |request: &Request| {
            let query: Vec<(String, String)> = request
                .url
                .query_pairs()
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect();
            let (client_id, _) = state.lock().credentials();
            if !valid_authorize_query(&query, &client_id) {
                return ResponseTemplate::new(400).set_body_string("invalid authorization request");
            }
            let mut state = state.lock();
            let code = state
                .authorization_code
                .clone()
                .unwrap_or_else(|| "mock-authorization-code".to_owned());
            state.authorization_code = Some(code.clone());
            let challenge = form_value(&query, "code_challenge").unwrap_or_default();
            let redirect_uri = form_value(&query, "redirect_uri").unwrap_or_default();
            state.record_authorization(challenge, redirect_uri);
            let callback_state = form_value(&query, "state").unwrap_or_default();
            let Ok(mut location) = reqwest::Url::parse(redirect_uri) else {
                return bad_request();
            };
            location
                .query_pairs_mut()
                .append_pair("code", &code)
                .append_pair("state", callback_state);
            ResponseTemplate::new(302).insert_header("Location", location.as_str())
        })
        .mount(server)
        .await;
}

/// Mounts the token endpoint, applying exchange and refresh state in turn.
async fn mount_token(server: &MockServer, state: Arc<Mutex<AuthState>>) {
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .respond_with(move |request: &Request| {
            let (client_id, client_secret) = state.lock().credentials();
            let form = parse_form(&request.body);
            match form_value(&form, "grant_type") {
                Some("authorization_code") => {
                    let Some(code) = form_value(&form, "code") else {
                        return bad_request();
                    };
                    let (expected_code, expected_redirect) = {
                        let state = state.lock();
                        (state.authorization_code.clone(), state.authorization_redirect_uri.clone())
                    };
                    if expected_code.as_deref() != Some(code)
                        || !valid_client_form(&form, &client_id, &client_secret)
                    {
                        return bad_request();
                    }
                    if form_value(&form, "redirect_uri") != expected_redirect.as_deref()
                        || form_value(&form, "code_verifier").is_none()
                    {
                        return bad_request();
                    }
                    let outcome = state.lock().exchange_outcome;
                    match outcome {
                        MockEndpointOutcome::Success => {
                            let exchange = state.lock().issue();
                            token_json(&exchange)
                        }
                        MockEndpointOutcome::BadRequest => bad_request(),
                        MockEndpointOutcome::ServerError => server_error(),
                    }
                }
                Some("refresh_token") => {
                    let Some(token) = form_value(&form, "refresh_token") else {
                        return bad_request();
                    };
                    if !valid_client_form(&form, &client_id, &client_secret) {
                        return bad_request();
                    }
                    let outcome = state.lock().refresh_outcome;
                    match outcome {
                        MockEndpointOutcome::Success => {
                            let Some(exchange) = state.lock().rotate(token) else {
                                return bad_request();
                            };
                            token_json(&exchange)
                        }
                        MockEndpointOutcome::BadRequest => bad_request(),
                        MockEndpointOutcome::ServerError => server_error(),
                    }
                }
                _ => bad_request(),
            }
        })
        .mount(server)
        .await;
}

/// Mounts the `AcoustID` lookup endpoint with the selected response variant.
async fn mount_acoustid(server: &MockServer, state: Arc<Mutex<AuthState>>) {
    Mock::given(method("GET"))
        .and(path("/v2/lookup"))
        .respond_with(move |request: &Request| {
            let query: Vec<(String, String)> = request
                .url
                .query_pairs()
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect();
            for name in ["client", "user", "fingerprint"] {
                let missing = form_value(&query, name).is_none_or(str::is_empty);
                if missing {
                    return ResponseTemplate::new(400).set_body_string(format!("missing {name}"));
                }
            }
            if !valid_acoustid_query(&query) {
                return bad_request();
            }
            let mut state = state.lock();
            state.acoustid_probe_count += 1;
            match state.acoustid_probe {
                AcoustIdProbeResponse::Ok => {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "status": "ok",
                        "results": [{
                            "score": 1.0,
                            "recordings": [{
                                "id": RECORDING_MBID,
                                "releases": [{"id": RELEASE_MBID}],
                            }],
                        }],
                    }))
                }
                AcoustIdProbeResponse::NonSuccess => {
                    ResponseTemplate::new(500).set_body_string("upstream lookup unavailable")
                }
                AcoustIdProbeResponse::MalformedJson => {
                    ResponseTemplate::new(200).set_body_string("{not json")
                }
                AcoustIdProbeResponse::NonOkStatus => {
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"status": "error"}))
                }
            }
        })
        .mount(server)
        .await;
}

/// Mounts the revoke endpoint against the issued-token state.
async fn mount_revoke(server: &MockServer, state: Arc<Mutex<AuthState>>) {
    Mock::given(method("POST"))
        .and(path("/oauth2/revoke"))
        .respond_with(move |request: &Request| {
            let (client_id, client_secret) = state.lock().credentials();
            let form = parse_form(&request.body);
            let (Some(token), true) =
                (form_value(&form, "token"), valid_client_form(&form, &client_id, &client_secret))
            else {
                return bad_request();
            };
            let outcome = state.lock().revoke_outcome;
            match outcome {
                MockEndpointOutcome::Success => {
                    if state.lock().revoke(token) {
                        ResponseTemplate::new(200)
                    } else {
                        bad_request()
                    }
                }
                MockEndpointOutcome::BadRequest => bad_request(),
                MockEndpointOutcome::ServerError => server_error(),
            }
        })
        .mount(server)
        .await;
}

/// Mounts the `MusicBrainz` OAuth userinfo endpoint.
///
/// The real endpoint requires `POST`; the body shape matches the
/// `MockMusicBrainz` userinfo route so both mocks exercise the same contract.
async fn mount_userinfo(server: &MockServer, state: Arc<Mutex<AuthState>>) {
    Mock::given(method("POST"))
        .and(path("/oauth2/userinfo"))
        .respond_with(move |_request: &Request| {
            let mut state = state.lock();
            state.userinfo_request_count += 1;
            let username = state.userinfo_username.clone();
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "sub": username,
                "profile": format!("https://musicbrainz.org/user/{username}"),
                "metabrainz_user_id": 1,
            }))
        })
        .mount(server)
        .await;
}

/// Checks the authorize query against the fields production sends.
fn valid_authorize_query(query: &[(String, String)], client_id: &str) -> bool {
    form_value(query, "response_type") == Some("code")
        && form_value(query, "client_id") == Some(client_id)
        && form_value(query, "redirect_uri").is_some_and(is_loopback_redirect_uri)
        && form_value(query, "scope") == Some(SCOPE_STRING)
        && form_value(query, "state").is_some_and(|value| !value.is_empty())
        && form_value(query, "code_challenge").is_some_and(|value| !value.is_empty())
        && form_value(query, "code_challenge_method") == Some("S256")
}

/// Checks the loopback callback shape production builds in `perform_oauth_login`.
fn is_loopback_redirect_uri(value: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(value) else {
        return false;
    };
    url.scheme() == "http"
        && url.host_str() == Some("127.0.0.1")
        && url.port().is_some_and(|port| port > 0)
        && url.path() == "/callback"
        && url.query().is_none()
}

/// Checks the lookup query fields the strict auth probe and tagger send.
fn valid_acoustid_query(query: &[(String, String)]) -> bool {
    form_value(query, "client").is_some()
        && form_value(query, "fingerprint").is_some()
        && form_value(query, "duration").is_some()
        && form_value(query, "meta") == Some("recordings releases")
        && form_value(query, "format") == Some("json")
}

/// Checks the client fields present on both token and revoke forms.
fn valid_client_form(form: &[(String, String)], client_id: &str, client_secret: &str) -> bool {
    form_value(form, "client_id") == Some(client_id)
        && form_value(form, "client_secret") == Some(client_secret)
}

/// Builds the fixed-shape error body used for every rejected form.
fn bad_request() -> ResponseTemplate {
    ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": "invalid_request"}))
}

/// Builds the fixed-shape upstream failure body used by forced 500 responses.
fn server_error() -> ResponseTemplate {
    ResponseTemplate::new(500).set_body_json(serde_json::json!({"error": "server_error"}))
}

/// Builds a token response with the same fields production parses.
fn token_json(exchange: &TokenExchange) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "access_token": exchange.access_token,
        "refresh_token": exchange.refresh_token,
        "expires_in": exchange.expires_in,
        "scope": exchange.scope,
        "token_type": "Bearer",
    }))
}

/// Parses an `application/x-www-form-urlencoded` body into decoded pairs.
fn parse_form(body: &[u8]) -> Vec<(String, String)> {
    let text = String::from_utf8_lossy(body);
    text.split('&')
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            Some((percent_decode(key), percent_decode(value)))
        })
        .collect()
}

/// Decodes percent escapes and `+` separators in one form component.
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let hex = &value[index + 1..index + 3];
                if let Ok(byte) = u8::from_str_radix(hex, 16) {
                    decoded.push(byte);
                    index += 3;
                } else {
                    decoded.push(bytes[index]);
                    index += 1;
                }
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

/// Returns the first value for `key`, treating an empty value as absent.
fn form_value<'a>(pairs: &'a [(String, String)], key: &str) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
        .filter(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_musicbrainz::RECORDING_MBID;

    /// A code exchange rotates the refresh token, and the rotated token revokes.
    #[tokio::test]
    async fn mock_musicbrainz_rotates_refresh_token_and_revokes() {
        let mock = MockAuthServer::start().await;
        let exchange = mock.exchange_authorization_code("code", "verifier", "challenge").await;
        assert_eq!(exchange.scope, SCOPE_STRING);
        let first_refresh =
            exchange.refresh_token.as_deref().expect("exchange issued a refresh token");
        let refreshed = mock.refresh(first_refresh).await;
        assert!(
            refreshed.refresh_token != exchange.refresh_token,
            "a refresh must rotate the refresh token"
        );
        let rotated_refresh =
            refreshed.refresh_token.as_deref().expect("refresh issued a refresh token");
        assert!(mock.revoke(rotated_refresh).await.revoked);
    }

    /// Posts a form to a local endpoint and returns the status and body.
    async fn post_form(endpoint: &str, form: &[(&str, &str)]) -> (reqwest::StatusCode, String) {
        let response = reqwest::Client::new()
            .post(endpoint)
            .form(form)
            .send()
            .await
            .expect("the local endpoint answers");
        let status = response.status();
        let body = response.text().await.expect("the response has a body");
        (status, body)
    }

    /// Builds an authorize URL with one field overridden for a shape probe.
    fn authorize_url(base: &reqwest::Url, field: &str, value: &str) -> reqwest::Url {
        let mut url = base.join("oauth2/authorize").expect("a relative authorize path");
        let mut pairs = vec![
            ("response_type", "code"),
            ("client_id", CLIENT_ID),
            ("redirect_uri", REDIRECT_URI),
            ("scope", SCOPE_STRING),
            ("state", STATE),
            ("code_challenge", "challenge"),
            ("code_challenge_method", "S256"),
        ];
        for pair in &mut pairs {
            if pair.0 == field {
                pair.1 = value;
            }
        }
        url.query_pairs_mut().extend_pairs(pairs);
        url
    }

    /// An authorize request outside the production shape is refused without a redirect.
    #[tokio::test]
    async fn mock_rejects_authorize_requests_outside_the_production_shape() {
        let mock = MockAuthServer::start().await;
        let url = authorize_url(&mock.musicbrainz_base_url(), "scope", "profile");
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("a redirect-free local client");
        let response = client.get(url).send().await.expect("the local authorize endpoint answers");

        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        let body = response.text().await.expect("the response has a body");
        assert!(!body.contains(CLIENT_SECRET), "an error must not echo credentials");
        assert!(
            !mock.saw_loopback_redirect(),
            "an invalid request must not be recorded as a redirect"
        );
    }

    /// Token forms with the wrong client credentials are refused and issue nothing.
    #[tokio::test]
    async fn mock_rejects_token_forms_with_wrong_client_credentials() {
        let mock = MockAuthServer::start().await;
        let endpoint =
            format!("{}/oauth2/token", mock.musicbrainz_base_url().as_str().trim_end_matches('/'));
        let (status, body) = post_form(
            &endpoint,
            &[
                ("grant_type", "authorization_code"),
                ("code", "code"),
                ("redirect_uri", REDIRECT_URI),
                ("client_id", CLIENT_ID),
                ("client_secret", "wrong-client-secret"),
                ("code_verifier", "verifier"),
            ],
        )
        .await;

        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST);
        assert!(!body.contains("wrong-client-secret"), "an error must not echo credentials");
        assert_eq!(mock.issued_token_count(), 0);
    }

    /// A refresh token cannot be spent twice, and an unknown token is refused.
    #[tokio::test]
    async fn mock_refuses_replayed_and_unknown_refresh_tokens() {
        let mock = MockAuthServer::start().await;
        let exchange = mock.exchange_authorization_code("code", "verifier", "challenge").await;
        let first = exchange.refresh_token.as_deref().expect("exchange issued a refresh token");
        let endpoint =
            format!("{}/oauth2/token", mock.musicbrainz_base_url().as_str().trim_end_matches('/'));
        let form = [
            ("grant_type", "refresh_token"),
            ("refresh_token", first),
            ("client_id", CLIENT_ID),
            ("client_secret", CLIENT_SECRET),
        ];

        let (status, body) = post_form(&endpoint, &form).await;
        assert_eq!(status, reqwest::StatusCode::OK);
        assert!(
            !body.contains(first),
            "a token response must not echo the submitted refresh token"
        );
        let (replayed_status, replayed_body) = post_form(&endpoint, &form).await;
        assert_eq!(replayed_status, reqwest::StatusCode::BAD_REQUEST);
        assert!(!replayed_body.contains(first), "an error must not echo the submitted token");
        let (unknown_status, unknown_body) = post_form(
            &endpoint,
            &[
                ("grant_type", "refresh_token"),
                ("refresh_token", "not-an-issued-token"),
                ("client_id", CLIENT_ID),
                ("client_secret", CLIENT_SECRET),
            ],
        )
        .await;
        assert_eq!(unknown_status, reqwest::StatusCode::BAD_REQUEST);
        assert!(!unknown_body.contains("not-an-issued-token"), "an error must not echo the token");
    }

    /// The helper records PKCE and loopback evidence and exposes the latest token.
    #[tokio::test]
    async fn mock_records_pkce_and_loopback_evidence_for_a_completed_exchange() {
        let mock = MockAuthServer::start().await;
        let exchange = mock.exchange_authorization_code("code", "verifier", "challenge").await;

        assert!(mock.saw_pkce_challenge(), "the authorize request carried a challenge");
        assert!(mock.saw_loopback_redirect(), "the authorize request redirected to loopback");
        assert!(
            Some(mock.latest_refresh_token()) == exchange.refresh_token.as_deref(),
            "the latest recorded token must be the one the exchange returned"
        );
    }

    /// Both base URLs use the endpoint shape production appends paths to.
    #[tokio::test]
    async fn mock_base_urls_match_the_production_endpoint_shapes() {
        let mock = MockAuthServer::start().await;
        let musicbrainz = mock.musicbrainz_base_url();
        let acoustid = mock.acoustid_base_url();

        assert_eq!(musicbrainz.path(), "/");
        assert_eq!(musicbrainz.host_str(), Some("127.0.0.1"));
        assert_eq!(acoustid.path(), "/v2/lookup");
        assert!(acoustid.as_str().starts_with(musicbrainz.as_str().trim_end_matches('/')));
    }

    /// Sends an `AcoustID` probe with the fields production uses.
    async fn probe_acoustid(
        mock: &MockAuthServer,
        include_format: bool,
    ) -> (reqwest::StatusCode, String) {
        let mut url = mock.acoustid_base_url();
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("client", "probe-key")
                .append_pair("user", "probe-user")
                .append_pair("fingerprint", "1")
                .append_pair("duration", "1")
                .append_pair("meta", "recordings releases");
            if include_format {
                query.append_pair("format", "json");
            }
        }
        let response = reqwest::get(url).await.expect("the local lookup endpoint answers");
        let status = response.status();
        let body = response.text().await.expect("the response has a body");
        (status, body)
    }

    /// The four probe responses exercise success and each strict-validation failure path.
    #[tokio::test]
    async fn acoustid_probe_variants_cover_ok_http_json_and_status_failures() {
        let mock = MockAuthServer::start().await;

        let (status, body) = probe_acoustid(&mock, true).await;
        assert_eq!(status, reqwest::StatusCode::OK);
        let answer: serde_json::Value = serde_json::from_str(&body).expect("ok answer is JSON");
        assert_eq!(answer["status"], "ok");
        assert_eq!(answer["results"][0]["recordings"][0]["id"], RECORDING_MBID);

        mock.set_acoustid_probe(AcoustIdProbeResponse::NonSuccess);
        let (status, body) = probe_acoustid(&mock, true).await;
        assert_eq!(status, reqwest::StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!body.contains("probe-key"), "an error must not echo the API key");

        mock.set_acoustid_probe(AcoustIdProbeResponse::MalformedJson);
        let (status, body) = probe_acoustid(&mock, true).await;
        assert_eq!(status, reqwest::StatusCode::OK);
        assert!(serde_json::from_str::<serde_json::Value>(&body).is_err());

        mock.set_acoustid_probe(AcoustIdProbeResponse::NonOkStatus);
        let (status, body) = probe_acoustid(&mock, true).await;
        assert_eq!(status, reqwest::StatusCode::OK);
        let answer: serde_json::Value = serde_json::from_str(&body).expect("error answer is JSON");
        assert_eq!(answer["status"], "error");
        assert_eq!(mock.acoustid_probe_count(), 4);
    }

    /// A probe missing a production query field is refused without echoing the key.
    #[tokio::test]
    async fn acoustid_probe_requires_the_production_query_shape() {
        let mock = MockAuthServer::start().await;

        let (status, body) = probe_acoustid(&mock, false).await;
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST);
        assert!(!body.contains("probe-key"), "an error must not echo the API key");
        assert_eq!(mock.acoustid_probe_count(), 0, "an invalid probe must not be recorded");
    }

    /// A direct authorize request with its own loopback port can be exchanged.
    #[tokio::test]
    async fn mock_accepts_a_direct_authorize_with_an_ephemeral_loopback_port() {
        let mock = MockAuthServer::start().await;
        let redirect_uri = "http://127.0.0.1:51234/callback";
        let mut url = authorize_url(&mock.musicbrainz_base_url(), "redirect_uri", redirect_uri);
        url.query_pairs_mut().clear().extend_pairs([
            ("response_type", "code"),
            ("client_id", CLIENT_ID),
            ("redirect_uri", redirect_uri),
            ("scope", SCOPE_STRING),
            ("state", "library-state"),
            ("code_challenge", "challenge"),
            ("code_challenge_method", "S256"),
        ]);
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("a redirect-free local client");
        let authorize_response =
            client.get(url).send().await.expect("the local authorize endpoint answers");
        assert_eq!(authorize_response.status(), reqwest::StatusCode::FOUND);
        let location = authorize_response
            .headers()
            .get(reqwest::header::LOCATION)
            .expect("authorize redirect has a location")
            .to_str()
            .expect("authorize redirect location is text");
        let callback = reqwest::Url::parse(location).expect("the redirect is a URL");
        let callback_query: Vec<(String, String)> = callback
            .query_pairs()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
        let code = form_value(&callback_query, "code").expect("the redirect carries a code");
        assert_eq!(form_value(&callback_query, "state"), Some("library-state"));

        let token_endpoint =
            format!("{}/oauth2/token", mock.musicbrainz_base_url().as_str().trim_end_matches('/'));
        let (status, body) = post_form(
            &token_endpoint,
            &[
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", redirect_uri),
                ("client_id", CLIENT_ID),
                ("client_secret", CLIENT_SECRET),
                ("code_verifier", "verifier"),
            ],
        )
        .await;
        assert_eq!(status, reqwest::StatusCode::OK);
        let answer: serde_json::Value =
            serde_json::from_str(&body).expect("a token answer is JSON");
        assert!(answer.get("access_token").is_some());
        assert!(mock.saw_pkce_challenge());
        assert!(mock.saw_loopback_redirect());
    }

    /// Forced endpoint outcomes cover success, bad request, and server error on each form route.
    #[tokio::test]
    async fn forced_endpoint_outcomes_cover_2xx_400_and_500() {
        let mock = MockAuthServer::start().await;
        let token_endpoint =
            format!("{}/oauth2/token", mock.musicbrainz_base_url().as_str().trim_end_matches('/'));
        let revoke_endpoint =
            format!("{}/oauth2/revoke", mock.musicbrainz_base_url().as_str().trim_end_matches('/'));
        let exchange_form = [
            ("grant_type", "authorization_code"),
            ("code", "code"),
            ("redirect_uri", REDIRECT_URI),
            ("client_id", CLIENT_ID),
            ("client_secret", CLIENT_SECRET),
            ("code_verifier", "verifier"),
        ];

        let exchange = mock.exchange_authorization_code("code", "verifier", "challenge").await;
        let refresh_token = exchange.refresh_token.expect("exchange issued a refresh token");

        mock.set_exchange_outcome(MockEndpointOutcome::BadRequest);
        let (status, body) = post_form(&token_endpoint, &exchange_form).await;
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST);
        assert!(!body.contains(CLIENT_SECRET), "an error must not echo credentials");

        mock.set_exchange_outcome(MockEndpointOutcome::ServerError);
        let (status, body) = post_form(&token_endpoint, &exchange_form).await;
        assert_eq!(status, reqwest::StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!body.contains(CLIENT_SECRET), "an error must not echo credentials");

        let refresh_form = [
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token.as_str()),
            ("client_id", CLIENT_ID),
            ("client_secret", CLIENT_SECRET),
        ];

        mock.set_refresh_outcome(MockEndpointOutcome::BadRequest);
        let (status, body) = post_form(&token_endpoint, &refresh_form).await;
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST);
        assert!(!body.contains(&refresh_token), "an error must not echo the submitted token");

        mock.set_refresh_outcome(MockEndpointOutcome::ServerError);
        let (status, body) = post_form(&token_endpoint, &refresh_form).await;
        assert_eq!(status, reqwest::StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!body.contains(&refresh_token), "an error must not echo the submitted token");

        mock.set_revoke_outcome(MockEndpointOutcome::BadRequest);
        let revoke_form = [
            ("token", refresh_token.as_str()),
            ("client_id", CLIENT_ID),
            ("client_secret", CLIENT_SECRET),
        ];
        let (status, body) = post_form(&revoke_endpoint, &revoke_form).await;
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST);
        assert!(!body.contains(&refresh_token), "an error must not echo the submitted token");

        mock.set_revoke_outcome(MockEndpointOutcome::ServerError);
        let (status, body) = post_form(&revoke_endpoint, &revoke_form).await;
        assert_eq!(status, reqwest::StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!body.contains(&refresh_token), "an error must not echo the submitted token");

        mock.set_revoke_outcome(MockEndpointOutcome::Success);
        let (status, _) = post_form(&revoke_endpoint, &revoke_form).await;
        assert_eq!(status, reqwest::StatusCode::OK);
    }

    /// Configured credentials pass authorize, exchange, refresh, and revoke.
    #[tokio::test]
    async fn configured_client_credentials_pass_authorize_exchange_refresh_and_revoke() {
        let client_id = "configured-client-id";
        let client_secret = "configured-client-secret";
        let mock = MockAuthServer::start().await.with_client_credentials(client_id, client_secret);

        let exchange = mock.exchange_authorization_code("code", "verifier", "challenge").await;
        assert_eq!(exchange.scope, SCOPE_STRING);
        assert!(mock.saw_loopback_redirect());
        let first_refresh =
            exchange.refresh_token.as_deref().expect("exchange issued a refresh token");
        let refreshed = mock.refresh(first_refresh).await;
        let rotated_refresh =
            refreshed.refresh_token.as_deref().expect("refresh issued a refresh token");
        assert!(mock.revoke(rotated_refresh).await.revoked);
    }

    #[tokio::test]
    async fn lookup_rejects_a_request_without_a_user_key() {
        let mock = MockAuthServer::start().await;
        let mut url = mock.acoustid_base_url();
        url.query_pairs_mut().append_pair("client", "abc").append_pair("fingerprint", "AQAD");
        let response = reqwest::get(url).await.expect("request");
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        assert_eq!(response.text().await.expect("body"), "missing user");
    }

    #[tokio::test]
    async fn lookup_rejects_an_empty_fingerprint() {
        let mock = MockAuthServer::start().await;
        let mut url = mock.acoustid_base_url();
        url.query_pairs_mut()
            .append_pair("client", "abc")
            .append_pair("user", "xyz")
            .append_pair("fingerprint", "");
        let response = reqwest::get(url).await.expect("request");
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        assert_eq!(response.text().await.expect("body"), "missing fingerprint");
    }
}

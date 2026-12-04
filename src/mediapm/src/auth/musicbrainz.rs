//! `MusicBrainz` OAuth (PKCE + loopback) implementation.
//!
//! Client credentials and the user token live only in the unified auth file.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use thiserror::Error;

use super::error::AuthError;
use super::notices::{
    MUSICBRAINZ_LOGOUT_HELP, MUSICBRAINZ_OFFLINE_LOGIN_NOTICE, musicbrainz_login_help,
};
use super::prompt::SecretPrompt;
use super::service::{AuthEndpoints, AuthOutcome, AuthReport, AuthReportEntry, AuthServiceId};
use super::store::{
    AuthFile, CacheEntry, MusicBrainzCredential, MusicBrainzIdentity, MusicBrainzSession,
    MusicBrainzToken, load_auth_file, remove_service, save_auth_file,
};

/// Default `MusicBrainz` OAuth base URL.
pub const DEFAULT_MUSICBRAINZ_OAUTH_BASE_URL: &str = "https://musicbrainz.org";

/// Registration URL shown when no stored client credentials exist.
pub const MUSICBRAINZ_APP_REGISTRATION_URL: &str =
    "https://musicbrainz.org/account/applications/register";

/// Fixed loopback port used by production logins.
///
/// The callback URI includes this port, so the redirect stays stable and
/// greppable for the installed-application flow. `MusicBrainz` registration of
/// that callback URI is not required.
pub const MUSICBRAINZ_CALLBACK_PORT: u16 = 49311;

/// Environment variable that overrides [`MUSICBRAINZ_CALLBACK_PORT`].
pub const MUSICBRAINZ_CALLBACK_PORT_ENV: &str = "MEDIAPM_MUSICBRAINZ_CALLBACK_PORT";

/// OAuth scopes mediapm requests. Each scope grants both viewing and modifying
/// that kind of user data; mediapm only reads, but the server has no narrower
/// scope to request.
pub const MUSICBRAINZ_OAUTH_SCOPES: &str = "profile tag rating collection";

/// Errors produced by the `MusicBrainz` HTTP and loopback flows.
#[derive(Debug, Error)]
pub enum MusicBrainzAuthError {
    /// No user token is stored.
    #[error("You are not logged in to MusicBrainz. Run `mediapm auth login musicbrainz`.")]
    NotLoggedIn,
    /// Refresh token was rejected and the stored record must be cleared.
    #[error("Your MusicBrainz login expired. Run `mediapm auth login musicbrainz`.")]
    LoginExpired,
    /// HTTP client could not be obtained.
    #[error("Could not create the MusicBrainz HTTP client. Run `mediapm auth login musicbrainz`.")]
    HttpClient,
    /// HTTP request failed.
    #[error("The MusicBrainz request failed. Run `mediapm auth login musicbrainz`.")]
    HttpRequest,
    /// Token endpoint returned an unexpected response.
    #[error("MusicBrainz rejected the token request. Run `mediapm auth login musicbrainz`.")]
    TokenEndpoint,
    /// OAuth callback flow failed.
    #[error("The MusicBrainz login callback failed. Run `mediapm auth login musicbrainz`.")]
    Callback,
    /// The authorization server returned an error.
    #[error("MusicBrainz did not authorize the login. Run `mediapm auth login musicbrainz`.")]
    Authorization,
    /// The loopback server could not bind the named port.
    #[error(
        "Could not listen on 127.0.0.1:{port} for the MusicBrainz login. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
    )]
    BindLoopback {
        /// Loopback port that could not be bound.
        port: u16,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// Opening the browser failed.
    #[error(
        "Could not open a browser for MusicBrainz login. Run `mediapm auth login musicbrainz`."
    )]
    OpenBrowser,
}

impl std::fmt::Debug for MusicBrainzOAuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MusicBrainzOAuthConfig")
            .field("base_url", &self.base_url)
            .field("client_id", &self.client_id)
            .field("client_secret", &"[REDACTED]")
            .finish()
    }
}

/// OAuth parameters for one `MusicBrainz` request.
#[derive(Clone)]
pub struct MusicBrainzOAuthConfig {
    /// Base URL, e.g. `https://musicbrainz.org`.
    pub base_url: String,
    /// OAuth client id from the unified auth file.
    pub client_id: String,
    /// OAuth client secret from the unified auth file.
    pub client_secret: String,
}

/// Returns the stored client id and secret, or an error naming the login command.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read or the record has
/// no client credentials. There is no environment or dotenv fallback.
fn credentials(auth_file: &Path) -> Result<(String, String), AuthError> {
    let Some(credential) = load_auth_file(auth_file)?.and_then(|auth| auth.services.musicbrainz)
    else {
        return Err(missing_credentials_error());
    };
    if credential.client_id.trim().is_empty() || credential.client_secret.trim().is_empty() {
        return Err(missing_credentials_error());
    }
    Ok((credential.client_id, credential.client_secret))
}

fn missing_credentials_error() -> AuthError {
    AuthError::Service(
        "MusicBrainz client credentials are missing. Run `mediapm auth login musicbrainz`."
            .to_owned(),
    )
}

fn cannot_revoke_error() -> AuthError {
    AuthError::Service(
        "Cannot revoke MusicBrainz without stored client credentials. Run `mediapm auth logout musicbrainz --offline`."
            .to_owned(),
    )
}

fn not_logged_in_error() -> AuthError {
    AuthError::Service(
        "You are not logged in to MusicBrainz. Run `mediapm auth login musicbrainz`.".to_owned(),
    )
}

fn service_error(error: &MusicBrainzAuthError) -> AuthError {
    AuthError::Service(error.to_string())
}

/// PKCE verifier/challenge pair (S256).
#[derive(Clone)]
pub struct PkcePair {
    /// URL-safe verifier string.
    pub verifier: String,
    /// URL-safe S256 challenge string.
    pub challenge: String,
}

impl std::fmt::Debug for PkcePair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PkcePair")
            .field("verifier", &"[REDACTED]")
            .field("challenge", &self.challenge)
            .finish()
    }
}

/// Generates a PKCE S256 verifier/challenge pair.
#[must_use]
pub fn generate_pkce_pair() -> PkcePair {
    let mut bytes = [0_u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    let verifier = URL_SAFE_NO_PAD.encode(bytes);
    let digest = Sha256::digest(verifier.as_bytes());
    let challenge = URL_SAFE_NO_PAD.encode(digest);
    PkcePair { verifier, challenge }
}

fn current_unix_time() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn token_endpoint(base_url: &str) -> String {
    format!("{}/oauth2/token", base_url.trim_end_matches('/'))
}

fn authorize_endpoint(base_url: &str) -> String {
    format!("{}/oauth2/authorize", base_url.trim_end_matches('/'))
}

fn revoke_endpoint(base_url: &str) -> String {
    format!("{}/oauth2/revoke", base_url.trim_end_matches('/'))
}

/// Renders the exact loopback redirect URI for a callback port.
///
/// Used by the OAuth flow as the fixed loopback redirect URI.
pub(crate) fn callback_uri(port: u16) -> String {
    format!("http://127.0.0.1:{port}/callback")
}

fn build_authorize_url(
    config: &MusicBrainzOAuthConfig,
    redirect_uri: &str,
    state: &str,
    pkce: &PkcePair,
) -> String {
    let mut url = reqwest::Url::parse(&authorize_endpoint(&config.base_url))
        .expect("valid base URL for authorize endpoint");
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &config.client_id)
        .append_pair("redirect_uri", redirect_uri)
        .append_pair("scope", MUSICBRAINZ_OAUTH_SCOPES)
        .append_pair("state", state)
        .append_pair("code_challenge", &pkce.challenge)
        .append_pair("code_challenge_method", "S256");
    url.to_string()
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    expires_in: Option<u64>,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    token_type: Option<String>,
}

fn parse_scopes(scope: Option<&str>) -> Vec<String> {
    scope
        .unwrap_or(MUSICBRAINZ_OAUTH_SCOPES)
        .split_whitespace()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

fn token_response_to_token(resp: TokenResponse, now_unix: u64) -> MusicBrainzToken {
    let expires_in = resp.expires_in.unwrap_or(3600);
    MusicBrainzToken {
        access_token: resp.access_token,
        refresh_token: resp.refresh_token,
        expires_at_unix: now_unix.saturating_add(expires_in),
        scopes: parse_scopes(resp.scope.as_deref()),
        token_type: resp.token_type.unwrap_or_else(|| "Bearer".to_owned()),
    }
}

async fn post_token_form(
    endpoint: &str,
    form: &[(&str, &str)],
) -> Result<reqwest::Response, MusicBrainzAuthError> {
    let client = mediapm_conductor::http::client::shared_http_client().map_err(|err| {
        tracing::warn!(error = %err, "could not create the MusicBrainz HTTP client");
        MusicBrainzAuthError::HttpClient
    })?;
    client.post(endpoint).form(form).send().await.map_err(|err| {
        tracing::warn!(error = %err, "MusicBrainz token form request failed");
        MusicBrainzAuthError::HttpRequest
    })
}

/// Exchanges an authorization code for tokens.
///
/// # Errors
///
/// Returns [`MusicBrainzAuthError`] on HTTP or token endpoint failures.
pub async fn exchange_authorization_code(
    config: &MusicBrainzOAuthConfig,
    code: &str,
    redirect_uri: &str,
    code_verifier: &str,
) -> Result<MusicBrainzToken, MusicBrainzAuthError> {
    let endpoint = token_endpoint(&config.base_url);
    let form = [
        ("grant_type", "authorization_code"),
        ("code", code),
        ("redirect_uri", redirect_uri),
        ("client_id", config.client_id.as_str()),
        ("client_secret", config.client_secret.as_str()),
        ("code_verifier", code_verifier),
    ];
    let response = post_token_form(&endpoint, &form).await?;
    let status = response.status();
    let body = response.text().await.map_err(|err| {
        tracing::warn!(error = %err, "MusicBrainz token exchange response could not be read");
        MusicBrainzAuthError::HttpRequest
    })?;
    if !status.is_success() {
        tracing::warn!(%status, "MusicBrainz token endpoint rejected the exchange");
        return Err(MusicBrainzAuthError::TokenEndpoint);
    }
    let token: TokenResponse = serde_json::from_str(&body).map_err(|err| {
        tracing::warn!(error = %err, "MusicBrainz token endpoint returned an invalid response");
        MusicBrainzAuthError::TokenEndpoint
    })?;
    Ok(token_response_to_token(token, current_unix_time()))
}

/// How long a cached account identity is trusted for display is configured by
/// `auth.identity_cache_ttl_seconds` (default: one day).
///
/// This is a display cache. A stale name is cosmetic: the next refresh
/// replaces it, and a failed refresh keeps the stored name.

enum ResolvedIdentity {
    Cached(MusicBrainzIdentity),
    Fetched(MusicBrainzIdentity),
    Unavailable,
}

async fn resolve_identity(
    auth: &AuthFile,
    offline: bool,
    config: &MusicBrainzOAuthConfig,
    access_token: &str,
    now_unix: u64,
) -> ResolvedIdentity {
    let stored = auth.cache.musicbrainz_identity.clone();
    if let Some(entry) = &stored
        && !entry.is_expired(now_unix)
    {
        return ResolvedIdentity::Cached(entry.value.clone());
    }
    if offline {
        return stored
            .map_or(ResolvedIdentity::Unavailable, |entry| ResolvedIdentity::Cached(entry.value));
    }
    match fetch_account_username(config, access_token).await {
        Some(username) => ResolvedIdentity::Fetched(MusicBrainzIdentity { username }),
        None => {
            if let Some(entry) = stored {
                tracing::warn!(
                    username = %entry.value.username,
                    "MusicBrainz identity refresh failed; keeping the stored account name"
                );
                ResolvedIdentity::Cached(entry.value)
            } else {
                tracing::warn!(
                    "MusicBrainz identity lookup failed and no stored name is available"
                );
                ResolvedIdentity::Unavailable
            }
        }
    }
}

/// The verb is required: the gateway in front of `musicbrainz.org/oauth2/userinfo`
/// answers `GET` with an HTML challenge page, so only `POST` reaches the
/// `OAuth2.pm` handler. `POST` carries no body; the name comes from the bearer
/// token.
///
/// Answers `None` for every failure on purpose: the grant is already made, so a
/// missing display name must not cost the user a login. The caller reports the
/// absence instead of inventing a name.
async fn fetch_account_username(
    config: &MusicBrainzOAuthConfig,
    access_token: &str,
) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct UserInfo {
        sub: String,
    }

    let endpoint = format!("{}/oauth2/userinfo", config.base_url.trim_end_matches('/'));
    let client = match mediapm_conductor::http::client::shared_http_client() {
        Ok(client) => client,
        Err(error) => {
            tracing::warn!(%error, "could not build the client for the MusicBrainz userinfo lookup");
            return None;
        }
    };
    let response = match client.post(&endpoint).bearer_auth(access_token).send().await {
        Ok(response) => response,
        Err(error) => {
            tracing::warn!(%error, "MusicBrainz userinfo lookup failed");
            return None;
        }
    };
    let status = response.status();
    if !status.is_success() {
        tracing::warn!(%status, "MusicBrainz userinfo lookup was rejected");
        return None;
    }
    let body = match response.text().await {
        Ok(body) => body,
        Err(error) => {
            tracing::warn!(%error, "MusicBrainz userinfo response could not be read");
            return None;
        }
    };
    match serde_json::from_str::<UserInfo>(&body) {
        Ok(info) => Some(info.sub),
        Err(error) => {
            tracing::warn!(%error, "MusicBrainz userinfo response had an unexpected shape");
            None
        }
    }
}

/// Refreshes an access token using a refresh token.
///
/// On HTTP 400, the caller should treat the refresh token as invalid.
///
/// # Errors
///
/// Returns [`MusicBrainzAuthError`] on HTTP or token endpoint failures.
pub async fn refresh_access_token(
    config: &MusicBrainzOAuthConfig,
    refresh_token: &str,
) -> Result<(MusicBrainzToken, bool), MusicBrainzAuthError> {
    let endpoint = token_endpoint(&config.base_url);
    let form = [
        ("grant_type", "refresh_token"),
        ("refresh_token", refresh_token),
        ("client_id", config.client_id.as_str()),
        ("client_secret", config.client_secret.as_str()),
    ];
    let response = post_token_form(&endpoint, &form).await?;
    let status = response.status();
    let body = response.text().await.map_err(|err| {
        tracing::warn!(error = %err, "MusicBrainz refresh response could not be read");
        MusicBrainzAuthError::HttpRequest
    })?;
    if status == reqwest::StatusCode::BAD_REQUEST {
        return Err(MusicBrainzAuthError::LoginExpired);
    }
    if !status.is_success() {
        tracing::warn!(%status, "MusicBrainz token endpoint rejected the refresh");
        return Err(MusicBrainzAuthError::TokenEndpoint);
    }
    let token: TokenResponse = serde_json::from_str(&body).map_err(|err| {
        tracing::warn!(error = %err, "MusicBrainz refresh response was invalid");
        MusicBrainzAuthError::TokenEndpoint
    })?;
    let rotated = token.refresh_token.is_some();
    let mut auth = token_response_to_token(token, current_unix_time());
    if auth.refresh_token.is_none() {
        auth.refresh_token = Some(refresh_token.to_owned());
    }
    Ok((auth, rotated))
}

/// Revokes a token at the `MusicBrainz` revoke endpoint. Best-effort for callers.
///
/// # Errors
///
/// Returns [`MusicBrainzAuthError`] on HTTP client/request failures.
pub async fn revoke_token(
    config: &MusicBrainzOAuthConfig,
    token: &str,
) -> Result<(), MusicBrainzAuthError> {
    let endpoint = revoke_endpoint(&config.base_url);
    let form = [
        ("token", token),
        ("client_id", config.client_id.as_str()),
        ("client_secret", config.client_secret.as_str()),
    ];
    let response = post_token_form(&endpoint, &form).await?;
    if response.status().is_success() || response.status() == reqwest::StatusCode::BAD_REQUEST {
        return Ok(());
    }
    tracing::warn!(
        status = %response.status(),
        "MusicBrainz token revocation was rejected"
    );
    Err(MusicBrainzAuthError::TokenEndpoint)
}

/// Ensures a valid access token is available, reading and writing only the
/// unified auth file.
///
/// Refreshes an expired token by default.
///
/// # Errors
///
/// Returns [`AuthError`] when not logged in, stored credentials are missing,
/// refresh fails, or storage fails.
pub async fn ensure_access_token(auth_file: &Path) -> Result<String, AuthError> {
    ensure_access_token_with_base(auth_file, DEFAULT_MUSICBRAINZ_OAUTH_BASE_URL, true).await
}

/// Same as [`ensure_access_token`], with an explicit auto-refresh choice.
///
/// # Errors
///
/// Returns [`AuthError`] when not logged in, refresh is needed but disabled,
/// stored credentials are missing, refresh fails, or storage fails.
pub async fn ensure_access_token_with_auto_refresh(
    auth_file: &Path,
    auto_refresh: bool,
) -> Result<String, AuthError> {
    ensure_access_token_with_base(auth_file, DEFAULT_MUSICBRAINZ_OAUTH_BASE_URL, auto_refresh).await
}

/// Same as [`ensure_access_token`] against a local OAuth endpoint.
///
/// # Errors
///
/// Returns [`AuthError`] when no token is stored or the mock rejects the
/// refresh request.
pub async fn ensure_access_token_with_endpoints(
    auth_file: &Path,
    endpoints: &AuthEndpoints,
) -> Result<String, AuthError> {
    ensure_access_token_with_base(auth_file, endpoints.musicbrainz_base.as_str(), true).await
}

/// Same as [`ensure_access_token_with_endpoints`], with an explicit auto-refresh
/// choice.
///
/// # Errors
///
/// Returns [`AuthError`] when no token is stored, refresh is needed but
/// disabled, or the mock rejects the refresh request.
pub async fn ensure_access_token_with_endpoints_and_auto_refresh(
    auth_file: &Path,
    endpoints: &AuthEndpoints,
    auto_refresh: bool,
) -> Result<String, AuthError> {
    ensure_access_token_with_base(auth_file, endpoints.musicbrainz_base.as_str(), auto_refresh)
        .await
}

async fn ensure_access_token_with_base(
    auth_file: &Path,
    base_url: &str,
    auto_refresh: bool,
) -> Result<String, AuthError> {
    let Some(mut auth) = load_auth_file(auth_file)? else {
        return Err(not_logged_in_error());
    };
    let Some(mut credential) = auth.services.musicbrainz else {
        return Err(not_logged_in_error());
    };
    let Some(session) = credential.session.clone() else {
        return Err(not_logged_in_error());
    };
    let token = session.token;
    if !token.is_expired(current_unix_time()) {
        return Ok(token.access_token);
    }
    if !auto_refresh {
        return Err(AuthError::Service(
            "The MusicBrainz access token expired and automatic refresh is disabled. Run `mediapm auth login musicbrainz`."
                .to_owned(),
        ));
    }
    let (client_id, client_secret) = credentials(auth_file)?;
    let config = MusicBrainzOAuthConfig { base_url: base_url.to_owned(), client_id, client_secret };
    let Some(refresh_token) = token.refresh_token else {
        remove_service(auth_file, AuthServiceId::Musicbrainz.as_str())?;
        return Err(service_error(&MusicBrainzAuthError::LoginExpired));
    };
    match refresh_access_token(&config, &refresh_token).await {
        Ok((refreshed, _rotated)) => {
            let access_token = refreshed.access_token.clone();
            credential.session = Some(MusicBrainzSession { token: refreshed });
            auth.services.musicbrainz = Some(credential);
            save_auth_file(auth_file, &auth)?;
            Ok(access_token)
        }
        Err(MusicBrainzAuthError::LoginExpired) => {
            remove_service(auth_file, AuthServiceId::Musicbrainz.as_str())?;
            Err(service_error(&MusicBrainzAuthError::LoginExpired))
        }
        Err(err) => Err(service_error(&err)),
    }
}

/// Reports stored credential and token state without printing a secret.
///
/// When `offline` is false and `auto_refresh` is true, refreshes an expired
/// access token before reporting. A rejected or missing refresh token is
/// reported as an expired login and the stored service record is removed.
/// Under `--offline`, no network call is made and the stored state is reported
/// without claiming a live session.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read, decoded, or saved,
/// or when an online refresh fails for a reason other than an expired login.
pub async fn status(
    auth_file: &Path,
    offline: bool,
    auto_refresh: bool,
    identity_cache_ttl_seconds: u64,
) -> Result<AuthOutcome, AuthError> {
    status_with_base(
        auth_file,
        offline,
        auto_refresh,
        identity_cache_ttl_seconds,
        DEFAULT_MUSICBRAINZ_OAUTH_BASE_URL,
    )
    .await
}

/// Same as [`status`] against a local OAuth endpoint.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read, decoded, or saved,
/// or when an online refresh fails for a reason other than an expired login.
pub async fn status_with_endpoints(
    auth_file: &Path,
    offline: bool,
    auto_refresh: bool,
    identity_cache_ttl_seconds: u64,
    endpoints: &AuthEndpoints,
) -> Result<AuthOutcome, AuthError> {
    status_with_base(
        auth_file,
        offline,
        auto_refresh,
        identity_cache_ttl_seconds,
        endpoints.musicbrainz_base.as_str(),
    )
    .await
}

async fn status_with_base(
    auth_file: &Path,
    offline: bool,
    auto_refresh: bool,
    identity_cache_ttl_seconds: u64,
    base_url: &str,
) -> Result<AuthOutcome, AuthError> {
    let Some(auth) = load_auth_file(auth_file)? else {
        return Ok(musicbrainz_status_report(
            super::service::AuthSessionState::LoggedOut,
            Vec::new(),
        ));
    };
    let Some(credential) = auth.services.musicbrainz.as_ref() else {
        return Ok(musicbrainz_status_report(
            super::service::AuthSessionState::LoggedOut,
            Vec::new(),
        ));
    };
    let Some(session) = credential.session.as_ref() else {
        return Ok(musicbrainz_status_report(
            super::service::AuthSessionState::LoggedOut,
            Vec::new(),
        ));
    };

    let now_unix = current_unix_time();
    let token = session.token.clone();

    if offline {
        let mut details = Vec::new();
        if let Some(name) = cached_identity_name(&auth) {
            details.push(("account", name));
        }
        details.push(("scopes", scopes_detail(&token.scopes)));
        if token.refresh_token.is_none() {
            details.push(("session", "refresh token missing".to_owned()));
            return Ok(musicbrainz_status_report(
                super::service::AuthSessionState::LoginExpired,
                details,
            ));
        }
        if token.is_expired(now_unix) {
            details.push(("token", "expired".to_owned()));
        }
        return Ok(musicbrainz_status_report(
            super::service::AuthSessionState::SessionStored,
            details,
        ));
    }

    let access_token = if auto_refresh {
        let missing_refresh_token = token.is_expired(now_unix) && token.refresh_token.is_none();
        match ensure_access_token_with_base(auth_file, base_url, true).await {
            Ok(access_token) => access_token,
            Err(AuthError::Service(message))
                if message == MusicBrainzAuthError::LoginExpired.to_string() =>
            {
                let session_detail = if missing_refresh_token {
                    "refresh token missing".to_owned()
                } else {
                    "refresh token expired or was rejected".to_owned()
                };
                return Ok(musicbrainz_status_report(
                    super::service::AuthSessionState::LoginExpired,
                    vec![("session", session_detail)],
                ));
            }
            Err(err) => return Err(err),
        }
    } else {
        if token.refresh_token.is_none() {
            let mut details = Vec::new();
            if let Some(name) = cached_identity_name(&auth) {
                details.push(("account", name));
            }
            details.push(("scopes", scopes_detail(&token.scopes)));
            details.push(("session", "refresh token missing".to_owned()));
            return Ok(musicbrainz_status_report(
                super::service::AuthSessionState::LoginExpired,
                details,
            ));
        }
        if token.is_expired(now_unix) {
            let mut details = Vec::new();
            if let Some(name) = cached_identity_name(&auth) {
                details.push(("account", name));
            }
            details.push(("scopes", scopes_detail(&token.scopes)));
            details.push(("token", "expired".to_owned()));
            return Ok(musicbrainz_status_report(
                super::service::AuthSessionState::SessionStored,
                details,
            ));
        }
        token.access_token.clone()
    };

    let Some(mut auth) = load_auth_file(auth_file)? else {
        return Ok(musicbrainz_status_report(
            super::service::AuthSessionState::LoggedOut,
            Vec::new(),
        ));
    };
    let Some(credential) = auth.services.musicbrainz.as_ref() else {
        return Ok(musicbrainz_status_report(
            super::service::AuthSessionState::LoginExpired,
            vec![("session", "refresh token expired or was rejected".to_owned())],
        ));
    };
    let Some(session) = credential.session.as_ref() else {
        return Ok(musicbrainz_status_report(
            super::service::AuthSessionState::LoggedOut,
            Vec::new(),
        ));
    };
    let token = session.token.clone();

    let config = MusicBrainzOAuthConfig {
        base_url: base_url.to_owned(),
        client_id: credential.client_id.clone(),
        client_secret: credential.client_secret.clone(),
    };
    let now_unix = current_unix_time();
    let resolved = resolve_identity(&auth, false, &config, &access_token, now_unix).await;
    let mut changed = false;
    let account_name = match resolved {
        ResolvedIdentity::Fetched(identity) => {
            let username = identity.username.clone();
            auth.cache.musicbrainz_identity = Some(CacheEntry {
                value: identity,
                expires_at_unix: now_unix.saturating_add(identity_cache_ttl_seconds),
            });
            changed = true;
            Some(username)
        }
        ResolvedIdentity::Cached(identity) => Some(identity.username),
        ResolvedIdentity::Unavailable => None,
    };
    if changed {
        save_auth_file(auth_file, &auth)?;
    }

    let mut details = Vec::new();
    if let Some(name) = account_name {
        details.push(("account", name));
    }
    details.push(("scopes", scopes_detail(&token.scopes)));
    Ok(musicbrainz_status_report(super::service::AuthSessionState::LoggedIn, details))
}

fn scopes_detail(scopes: &[String]) -> String {
    if scopes.is_empty() { "(no scopes)".to_owned() } else { scopes.join(" ") }
}

fn cached_identity_name(auth: &AuthFile) -> Option<String> {
    auth.cache.musicbrainz_identity.as_ref().map(|entry| entry.value.username.clone())
}

fn musicbrainz_status_report(
    state: super::service::AuthSessionState,
    details: Vec<(&'static str, String)>,
) -> AuthOutcome {
    AuthOutcome::Report(AuthReport {
        entries: vec![AuthReportEntry { service: AuthServiceId::Musicbrainz, state, details }],
    })
}

fn resolve_musicbrainz_callback_port(flag: Option<u16>) -> Result<u16, AuthError> {
    resolve_musicbrainz_callback_port_from(flag, std::env::var(MUSICBRAINZ_CALLBACK_PORT_ENV))
}

fn resolve_musicbrainz_callback_port_from(
    flag: Option<u16>,
    env_value: Result<String, std::env::VarError>,
) -> Result<u16, AuthError> {
    if let Some(port) = flag {
        return Ok(port);
    }
    match env_value {
        Ok(raw) => {
            let value = raw.trim();
            value.parse::<u16>().map_err(|_| {
                AuthError::Service(format!(
                    "{MUSICBRAINZ_CALLBACK_PORT_ENV} must be a port number between 0 and 65535. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
                ))
            })
        }
        Err(std::env::VarError::NotPresent) => Ok(MUSICBRAINZ_CALLBACK_PORT),
        Err(std::env::VarError::NotUnicode(_)) => Err(AuthError::Service(format!(
            "{MUSICBRAINZ_CALLBACK_PORT_ENV} must be valid UTF-8. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
        ))),
    }
}

/// Logs in through the browser PKCE flow and stores the completed session in
/// one save on success.
///
/// `callback_port` is the CLI flag value; when it is `None`, the
/// `MEDIAPM_MUSICBRAINZ_CALLBACK_PORT` environment variable is read, then the
/// fixed default port is used.
///
/// # Errors
///
/// Returns [`AuthError`] when prompting, storage, or the OAuth flow fails.
pub async fn login(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
    identity_cache_ttl_seconds: u64,
    callback_port: Option<u16>,
) -> Result<AuthOutcome, AuthError> {
    let resolved_callback_port = resolve_musicbrainz_callback_port(callback_port)?;
    let listener =
        bind_loopback_listener_on(resolved_callback_port).map_err(|error| service_error(&error))?;
    login_with_base(
        auth_file,
        prompt,
        offline,
        identity_cache_ttl_seconds,
        DEFAULT_MUSICBRAINZ_OAUTH_BASE_URL,
        listener,
        open_browser,
    )
    .await
}

/// Same as [`login`] against a local OAuth endpoint and injected opener.
///
/// # Errors
///
/// Returns [`AuthError`] when prompting, storage, or the mocked flow fails.
pub async fn login_with_endpoints(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
    identity_cache_ttl_seconds: u64,
    endpoints: &AuthEndpoints,
    open_browser_fn: impl FnOnce(&str) -> Result<(), MusicBrainzAuthError>,
) -> Result<AuthOutcome, AuthError> {
    let resolved_callback_port = resolve_musicbrainz_callback_port(endpoints.callback_port)?;
    let listener =
        bind_loopback_listener_on(resolved_callback_port).map_err(|error| service_error(&error))?;
    login_with_base(
        auth_file,
        prompt,
        offline,
        identity_cache_ttl_seconds,
        endpoints.musicbrainz_base.as_str(),
        listener,
        open_browser_fn,
    )
    .await
}

async fn login_with_base(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
    identity_cache_ttl_seconds: u64,
    base_url: &str,
    listener: TcpListener,
    open_browser_fn: impl FnOnce(&str) -> Result<(), MusicBrainzAuthError>,
) -> Result<AuthOutcome, AuthError> {
    let mut auth = load_auth_file(auth_file)?.unwrap_or_default();
    if let Some(token) = auth
        .services
        .musicbrainz
        .as_ref()
        .and_then(|record| record.session.as_ref().map(|session| &session.token))
        && !token.is_expired(current_unix_time())
    {
        return Err(super::service::already_logged_in_error(
            "MusicBrainz",
            auth.cache.musicbrainz_identity.as_ref().map(|entry| entry.value.username.as_str()),
            "mediapm auth logout musicbrainz",
        ));
    }
    let bound_port = listener
        .local_addr()
        .map_err(|source| service_error(&MusicBrainzAuthError::BindLoopback { port: 0, source }))?
        .port();
    prompt.write_notice(&musicbrainz_login_help(&callback_uri(bound_port)))?;
    if offline {
        prompt.write_notice(MUSICBRAINZ_OFFLINE_LOGIN_NOTICE)?;
    }
    let mut credential = auth.services.musicbrainz.take().unwrap_or(MusicBrainzCredential {
        client_id: String::new(),
        client_secret: String::new(),
        session: None,
    });
    if credential.client_id.trim().is_empty() {
        credential.client_id = prompt.read_secret("MusicBrainz client ID: ")?;
    }
    if credential.client_secret.trim().is_empty() {
        credential.client_secret = prompt.read_secret("MusicBrainz client secret: ")?;
    }
    let config = MusicBrainzOAuthConfig {
        base_url: base_url.to_owned(),
        client_id: credential.client_id.clone(),
        client_secret: credential.client_secret.clone(),
    };

    let token = perform_oauth_login(&config, listener, open_browser_fn)
        .await
        .map_err(|error| service_error(&error))?;
    let now_unix = current_unix_time();
    // A freshly exchanged token belongs to the account that just granted it;
    // never reuse a display name cached for a previous account.
    auth.cache.musicbrainz_identity = None;
    let resolved = resolve_identity(&auth, false, &config, &token.access_token, now_unix).await;
    let scopes = if token.scopes.is_empty() { "(none)".to_owned() } else { token.scopes.join(" ") };
    let account = match &resolved {
        ResolvedIdentity::Fetched(identity) | ResolvedIdentity::Cached(identity) => {
            format!("account: {}", identity.username)
        }
        ResolvedIdentity::Unavailable => "account name unavailable".to_owned(),
    };
    let message = format!("MusicBrainz: logged in; {account}; scopes: {scopes}");
    match resolved {
        ResolvedIdentity::Fetched(identity) => {
            auth.cache.musicbrainz_identity = Some(CacheEntry {
                value: identity,
                expires_at_unix: now_unix.saturating_add(identity_cache_ttl_seconds),
            });
        }
        ResolvedIdentity::Cached(identity) => {
            auth.cache.musicbrainz_identity = Some(CacheEntry {
                value: identity,
                expires_at_unix: auth
                    .cache
                    .musicbrainz_identity
                    .as_ref()
                    .map_or(now_unix.saturating_add(identity_cache_ttl_seconds), |entry| {
                        entry.expires_at_unix
                    }),
            });
        }
        ResolvedIdentity::Unavailable => {}
    }
    credential.session = Some(MusicBrainzSession { token });
    auth.services.musicbrainz = Some(credential);
    save_auth_file(auth_file, &auth)?;
    Ok(AuthOutcome::Message(message))
}

/// Logs out: revokes the stored token unless `--offline`, then removes the
/// whole `MusicBrainz` record from the unified auth file. A failed revocation
/// keeps the record so the caller can retry or pass `--offline`.
///
/// # Errors
///
/// Returns [`AuthError`] when the prompt, revocation, or storage fails.
pub async fn logout(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
) -> Result<AuthOutcome, AuthError> {
    logout_with_base(auth_file, prompt, offline, DEFAULT_MUSICBRAINZ_OAUTH_BASE_URL).await
}

/// Same as [`logout`] against a local revocation endpoint.
///
/// # Errors
///
/// Returns [`AuthError`] when the prompt, revocation, or storage fails.
pub async fn logout_with_endpoints(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
    endpoints: &AuthEndpoints,
) -> Result<AuthOutcome, AuthError> {
    logout_with_base(auth_file, prompt, offline, endpoints.musicbrainz_base.as_str()).await
}

async fn logout_with_base(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
    base_url: &str,
) -> Result<AuthOutcome, AuthError> {
    let stored = load_auth_file(auth_file)?.and_then(|auth| auth.services.musicbrainz);
    let Some(credential) = stored else {
        return Err(super::service::already_logged_out_error(
            "MusicBrainz",
            "mediapm auth login musicbrainz",
        ));
    };
    prompt.write_notice(MUSICBRAINZ_LOGOUT_HELP)?;
    if credential.session.is_none() {
        remove_service(auth_file, AuthServiceId::Musicbrainz.as_str())?;
        return Ok(AuthOutcome::Message(
            "MusicBrainz: removed local record; no token to revoke".to_owned(),
        ));
    }
    if offline {
        remove_service(auth_file, AuthServiceId::Musicbrainz.as_str())?;
        return Ok(AuthOutcome::Message(
            "MusicBrainz: removed local record without revocation".to_owned(),
        ));
    }
    let session = credential.session.as_ref().expect("session presence checked above");
    let token = &session.token;
    if credential.client_id.trim().is_empty() || credential.client_secret.trim().is_empty() {
        return Err(cannot_revoke_error());
    }
    let config = MusicBrainzOAuthConfig {
        base_url: base_url.to_owned(),
        client_id: credential.client_id,
        client_secret: credential.client_secret,
    };
    let revoked = token.refresh_token.as_deref().unwrap_or(&token.access_token).to_owned();
    // The underlying error can carry request context, so report a fixed
    // message and keep the record for a retry or an explicit offline removal.
    revoke_token(&config, &revoked).await.map_err(|_| {
        AuthError::Service(
            "MusicBrainz revocation failed. Run `mediapm auth logout musicbrainz --offline` to remove the local record."
                .to_owned(),
        )
    })?;
    remove_service(auth_file, AuthServiceId::Musicbrainz.as_str())?;
    Ok(AuthOutcome::Message("MusicBrainz: revoked token and removed local record".to_owned()))
}

/// Parsed OAuth callback query.
#[derive(Clone, PartialEq, Eq)]
pub struct OAuthCallback {
    /// Authorization code.
    pub code: String,
    /// State parameter returned by the server.
    pub state: String,
}

impl std::fmt::Debug for OAuthCallback {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthCallback")
            .field("code", &"[REDACTED]")
            .field("state", &self.state)
            .finish()
    }
}

/// Parses an OAuth callback path/query (e.g. `/callback?code=...&state=...`).
///
/// # Errors
///
/// Returns [`MusicBrainzAuthError`] when the path is not `/callback`, required
/// parameters are missing, or an error is present.
pub fn parse_oauth_callback(request_target: &str) -> Result<OAuthCallback, MusicBrainzAuthError> {
    let parsed =
        reqwest::Url::parse(&format!("http://127.0.0.1{request_target}")).map_err(|err| {
            tracing::warn!(error = %err, "invalid MusicBrainz OAuth callback request");
            MusicBrainzAuthError::Callback
        })?;
    if parsed.path() != "/callback" {
        tracing::warn!(path = parsed.path(), "unexpected MusicBrainz OAuth callback path");
        return Err(MusicBrainzAuthError::Callback);
    }
    let mut code = None;
    let mut state = None;
    let mut error = None;
    let mut error_description = None;
    for (k, v) in parsed.query_pairs() {
        match k.as_ref() {
            "code" => code = Some(v.into_owned()),
            "state" => state = Some(v.into_owned()),
            "error" => error = Some(v.into_owned()),
            "error_description" => error_description = Some(v.into_owned()),
            _ => {}
        }
    }
    if let Some(err) = error {
        let detail = error_description.unwrap_or(err);
        tracing::warn!(detail = %detail, "MusicBrainz authorization returned an error");
        return Err(MusicBrainzAuthError::Authorization);
    }
    let code = code.ok_or_else(|| {
        tracing::warn!("MusicBrainz OAuth callback missing code");
        MusicBrainzAuthError::Callback
    })?;
    let state = state.ok_or_else(|| {
        tracing::warn!("MusicBrainz OAuth callback missing state");
        MusicBrainzAuthError::Callback
    })?;
    Ok(OAuthCallback { code, state })
}

/// Receives one OAuth callback on a loopback TCP listener.
///
/// # Errors
///
/// Returns [`MusicBrainzAuthError`] when the callback cannot be read, parsed, or times out.
pub fn receive_loopback_callback(
    listener: &TcpListener,
    expected_state: &str,
    timeout: std::time::Duration,
) -> Result<OAuthCallback, MusicBrainzAuthError> {
    listener.set_nonblocking(true).map_err(|source| {
        tracing::warn!(error = %source, "failed to configure MusicBrainz callback listener");
        MusicBrainzAuthError::Callback
    })?;
    let deadline = std::time::Instant::now() + timeout;
    let (mut stream, _) = loop {
        match listener.accept() {
            Ok(pair) => break pair,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                if std::time::Instant::now() >= deadline {
                    tracing::warn!("timed out waiting for MusicBrainz OAuth callback");
                    return Err(MusicBrainzAuthError::Callback);
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            Err(source) => {
                tracing::warn!(error = %source, "failed to accept MusicBrainz callback connection");
                return Err(MusicBrainzAuthError::Callback);
            }
        }
    };
    stream.set_nonblocking(false).map_err(|source| {
        tracing::warn!(error = %source, "failed to configure MusicBrainz callback stream");
        MusicBrainzAuthError::Callback
    })?;
    let _ = stream
        .set_read_timeout(Some(deadline.saturating_duration_since(std::time::Instant::now())));
    let mut reader = BufReader::new(&mut stream);
    let mut request_line = String::new();
    reader.read_line(&mut request_line).map_err(|source| {
        tracing::warn!(error = %source, "failed to read MusicBrainz callback request");
        MusicBrainzAuthError::Callback
    })?;
    let target = request_line.split_whitespace().nth(1).ok_or_else(|| {
        tracing::warn!("malformed MusicBrainz callback request");
        MusicBrainzAuthError::Callback
    })?;
    let result = parse_oauth_callback(target);
    let (status, body) = match &result {
        Ok(_) => ("200 OK", "MusicBrainz login complete. You can close this tab."),
        Err(_) => ("400 Bad Request", "MusicBrainz login failed. You can close this tab."),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
    let callback = result?;
    if callback.state != expected_state {
        tracing::warn!("MusicBrainz OAuth state mismatch");
        return Err(MusicBrainzAuthError::Callback);
    }
    Ok(callback)
}

/// Binds the production loopback listener on the fixed loopback port.
///
/// # Errors
///
/// Returns [`MusicBrainzAuthError`] when the listener cannot be bound.
pub fn bind_loopback_listener() -> Result<TcpListener, MusicBrainzAuthError> {
    bind_loopback_listener_on(MUSICBRAINZ_CALLBACK_PORT)
}

/// Binds a loopback listener on an explicit port; `0` selects an ephemeral port.
///
/// # Errors
///
/// Returns [`MusicBrainzAuthError`] naming the port when the bind fails.
fn bind_loopback_listener_on(port: u16) -> Result<TcpListener, MusicBrainzAuthError> {
    TcpListener::bind(("127.0.0.1", port))
        .map_err(|source| MusicBrainzAuthError::BindLoopback { port, source })
}

/// Opens a URL in the system browser. Best-effort; test callers can inject a no-op.
///
/// # Errors
///
/// Returns [`MusicBrainzAuthError`] when the browser command cannot be spawned.
pub fn open_browser(url: &str) -> Result<(), MusicBrainzAuthError> {
    #[cfg(target_os = "macos")]
    let mut cmd = {
        let mut c = std::process::Command::new("open");
        c.arg(url);
        c
    };
    #[cfg(target_os = "windows")]
    let mut cmd = {
        let mut c = std::process::Command::new("cmd");
        c.args(["/C", "start", "", url]);
        c
    };
    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    let mut cmd = {
        let mut c = std::process::Command::new("xdg-open");
        c.arg(url);
        c
    };
    // The launcher is a runtime child too: give it only the host platform's
    // inherited names (which include the desktop/display variables it needs),
    // never the ambient credentials of the `mediapm` process.
    let env_pairs = crate::child_env::default_host_inherited_env_pairs();
    crate::child_env::apply_std(&mut cmd, &env_pairs);
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|_| ())
        .map_err(|err| {
            tracing::warn!(error = %err, "could not open browser for MusicBrainz login");
            MusicBrainzAuthError::OpenBrowser
        })
}

/// Runs the PKCE loopback exchange and returns the token; storage belongs to
/// [`login`], which saves credentials after the browser flow completes.
///
/// The caller binds the loopback listener and reports the callback URI before
/// this exchange begins, so the notice names the port this invocation actually
/// listens on.
///
/// # Errors
///
/// Returns [`MusicBrainzAuthError`] on any OAuth flow failure.
async fn perform_oauth_login(
    config: &MusicBrainzOAuthConfig,
    listener: TcpListener,
    open_browser_fn: impl FnOnce(&str) -> Result<(), MusicBrainzAuthError>,
) -> Result<MusicBrainzToken, MusicBrainzAuthError> {
    let bound_port = listener
        .local_addr()
        .map_err(|err| {
            tracing::warn!(error = %err, "failed to read MusicBrainz loopback listener address");
            MusicBrainzAuthError::Callback
        })?
        .port();
    let redirect_uri = callback_uri(bound_port);
    let pkce = generate_pkce_pair();
    let mut state_bytes = [0_u8; 16];
    rand::thread_rng().fill_bytes(&mut state_bytes);
    let state = URL_SAFE_NO_PAD.encode(state_bytes);
    let authorize_url = build_authorize_url(config, &redirect_uri, &state, &pkce);

    open_browser_fn(&authorize_url)?;

    let expected_state = state.clone();
    let callback = tokio::task::spawn_blocking(move || {
        receive_loopback_callback(&listener, &expected_state, std::time::Duration::from_secs(300))
    })
    .await
    .map_err(|err| {
        tracing::warn!(error = %err, "MusicBrainz callback task failed");
        MusicBrainzAuthError::Callback
    })??;

    exchange_authorization_code(config, &callback.code, &redirect_uri, &pkce.verifier).await
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::ffi::OsString;
    use std::sync::{Arc, Mutex};
    use std::thread::JoinHandle;

    use super::*;
    use crate::auth::error::AuthError;
    use crate::auth::prompt::SecretPrompt;
    use crate::auth::service::{AuthAction, AuthOptions, AuthRuntime};
    use crate::auth::store::{
        AuthFile, CacheEntry, MusicBrainzCredential, MusicBrainzIdentity, MusicBrainzSession,
        MusicBrainzToken,
    };
    use mediapm_test_support::MockMusicBrainz;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, ResponseTemplate};

    fn sample_token(expires_at_unix: u64) -> MusicBrainzToken {
        MusicBrainzToken {
            access_token: "access-token".to_owned(),
            refresh_token: Some("refresh-token".to_owned()),
            expires_at_unix,
            scopes: vec![
                "profile".to_owned(),
                "tag".to_owned(),
                "rating".to_owned(),
                "collection".to_owned(),
            ],
            token_type: "Bearer".to_owned(),
        }
    }

    fn seeded_auth(token: Option<MusicBrainzToken>) -> AuthFile {
        let mut auth = AuthFile::default();
        auth.services.musicbrainz = Some(MusicBrainzCredential {
            client_id: "stored-id".to_owned(),
            client_secret: "stored-secret".to_owned(),
            session: token.map(|token| MusicBrainzSession { token }),
        });
        auth
    }

    /// A closed port the refusal must reach no network code to use.
    fn unused_base() -> &'static str {
        "http://127.0.0.1:1"
    }

    /// Holds the process env lock while conflicting credential env values are
    /// installed and restores the prior values on drop.
    ///
    /// The owning test is synchronous; the guard is never carried across an
    /// await boundary.
    struct CredentialEnvOverride {
        previous_id: Option<OsString>,
        previous_secret: Option<OsString>,
        _env_lock: parking_lot::ReentrantMutexGuard<'static, ()>,
    }

    impl Drop for CredentialEnvOverride {
        fn drop(&mut self) {
            // SAFETY: this guard still owns the process env lock; no reader
            // can observe a half-restored credential value.
            unsafe {
                match &self.previous_id {
                    Some(value) => std::env::set_var("MUSICBRAINZ_OAUTH_CLIENT_ID", value),
                    None => std::env::remove_var("MUSICBRAINZ_OAUTH_CLIENT_ID"),
                }
                match &self.previous_secret {
                    Some(value) => std::env::set_var("MUSICBRAINZ_OAUTH_CLIENT_SECRET", value),
                    None => std::env::remove_var("MUSICBRAINZ_OAUTH_CLIENT_SECRET"),
                }
            }
        }
    }

    #[derive(Debug, Clone, Eq, PartialEq)]
    enum PromptEvent {
        Notice(String),
        Secret(&'static str),
    }

    #[derive(Debug)]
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
            let known = [
                crate::auth::notices::MUSICBRAINZ_OFFLINE_LOGIN_NOTICE,
                crate::auth::notices::MUSICBRAINZ_LOGOUT_HELP,
            ];
            let is_musicbrainz_login_help = text.starts_with("To log in to MusicBrainz:\n")
                && text.contains("mediapm will listen on http://127.0.0.1:")
                && text.ends_with(" for this login.");
            assert!(
                known.contains(&text) || is_musicbrainz_login_help,
                "unexpected notice: {text}"
            );
            self.events.borrow_mut().push(PromptEvent::Notice(text.to_owned()));
            Ok(())
        }

        fn read_secret(&self, label: &'static str) -> Result<String, AuthError> {
            self.events.borrow_mut().push(PromptEvent::Secret(label));
            let mut secrets = self.secrets.borrow_mut();
            let secret = secrets.remove(0);
            if secret.trim().is_empty() {
                return Err(AuthError::EmptySecret);
            }
            Ok(secret)
        }
    }

    fn musicbrainz_login_help_for_notice(notice: &str) -> String {
        let prefix = "mediapm will listen on http://127.0.0.1:";
        let suffix = "/callback for this login.";
        let start = notice
            .find(prefix)
            .unwrap_or_else(|| panic!("login help missing callback URI: {notice}"))
            + prefix.len();
        let end = notice[start..]
            .find(suffix)
            .unwrap_or_else(|| panic!("login help missing callback URI suffix: {notice}"))
            + start;
        let port: u16 = notice[start..end].parse().expect("callback port");
        crate::auth::notices::musicbrainz_login_help(&format!("http://127.0.0.1:{port}/callback"))
    }

    #[test]
    fn pkce_s256_challenge_matches_verifier() {
        let pair = generate_pkce_pair();
        let digest = Sha256::digest(pair.verifier.as_bytes());
        let expected = URL_SAFE_NO_PAD.encode(digest);
        assert_eq!(pair.challenge, expected);
        assert_ne!(pair.verifier, "");
        assert_ne!(pair.challenge, "");
    }

    /// The OAuth host and scope string are part of the wire contract with
    /// musicbrainz.org; a wrong host gives `invalid_client`, and a wrong scope
    /// gives `invalid_scope` only in the browser.
    #[test]
    fn musicbrainz_oauth_targets_musicbrainz_org_with_the_exact_scope_string() {
        let base = reqwest::Url::parse(DEFAULT_MUSICBRAINZ_OAUTH_BASE_URL)
            .expect("default MusicBrainz OAuth base URL parses");
        assert_eq!(base.host_str(), Some("musicbrainz.org"));
        assert_eq!(MUSICBRAINZ_OAUTH_SCOPES, "profile tag rating collection");
        let registration = reqwest::Url::parse(MUSICBRAINZ_APP_REGISTRATION_URL)
            .expect("MusicBrainz application registration URL parses");
        assert_eq!(registration.host_str(), Some("musicbrainz.org"));
    }

    /// The flow binds one fixed loopback port, so the redirect is stable and
    /// greppable. Registration is not a requirement, so nothing asserts one.
    #[test]
    fn production_callback_uri_names_the_fixed_loopback_port() {
        let listener = bind_loopback_listener().expect("production loopback listener");
        let port = listener.local_addr().expect("bound address").port();
        assert_eq!(callback_uri(port), "http://127.0.0.1:49311/callback");
    }

    /// I15 (by-design pin): the login binds the selected loopback port and holds
    /// that listener through the callback; it does not probe-then-rebind. A port
    /// collision therefore fails immediately with `BindLoopback` and there is no
    /// retry-on-collision behavior to assert beyond that immediate failure. The
    /// held-listener contract is enforced structurally by `login_with_base`
    /// taking a `TcpListener`.
    #[test]
    fn callback_port_collision_fails_immediately_with_bind_loopback() {
        let held = bind_loopback_listener_on(0).expect("bind held listener");
        let port = held.local_addr().expect("held addr").port();
        let error = bind_loopback_listener_on(port).expect_err("collision must fail");
        match error {
            MusicBrainzAuthError::BindLoopback { port: error_port, source } => {
                assert_eq!(error_port, port);
                assert_eq!(
                    source.kind(),
                    std::io::ErrorKind::AddrInUse,
                    "a held loopback port must collide as AddrInUse, not be retried: {source:?}"
                );
            }
            other => panic!("expected BindLoopback, got {other:?}"),
        }
    }

    #[test]
    fn callback_port_resolution_prefers_flag_then_env_then_default() {
        assert_eq!(
            resolve_musicbrainz_callback_port_from(Some(49312), Ok("49313".to_owned()))
                .expect("flag wins"),
            49312
        );
        assert_eq!(
            resolve_musicbrainz_callback_port_from(None, Ok("49313".to_owned())).expect("env wins"),
            49313
        );
        assert_eq!(
            resolve_musicbrainz_callback_port_from(None, Err(std::env::VarError::NotPresent))
                .expect("default"),
            MUSICBRAINZ_CALLBACK_PORT
        );
    }

    #[test]
    fn callback_port_resolution_rejects_a_bad_env_value() {
        let error = resolve_musicbrainz_callback_port_from(None, Ok("not-a-port".to_owned()))
            .expect_err("bad env value must error");
        assert_eq!(
            error.to_string(),
            "MEDIAPM_MUSICBRAINZ_CALLBACK_PORT must be a port number between 0 and 65535. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
        );
    }

    /// The missing-credentials error is one plain sentence plus the login command.
    #[test]
    fn credentials_error_names_the_login_command() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let error = credentials(&dir.path().join("absent-auth.json"))
            .expect_err("a missing record has no credentials");
        assert_eq!(
            error.to_string(),
            "MusicBrainz client credentials are missing. Run `mediapm auth login musicbrainz`."
        );
    }

    #[test]
    fn credentials_read_only_the_unified_auth_file() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(None)).expect("seed");
        assert_eq!(
            credentials(&path).expect("stored credentials"),
            ("stored-id".to_owned(), "stored-secret".to_owned())
        );

        let missing = dir.path().join("missing-auth.json");
        let error = credentials(&missing).expect_err("no credential source besides the auth file");
        assert!(
            error.to_string().contains("mediapm auth login musicbrainz"),
            "the error must name the login command: {error}"
        );
    }

    #[test]
    fn credentials_ignore_conflicting_client_credential_env_values() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(None)).expect("seed");

        let env_lock = crate::example_isolation::lock_process_env();
        let previous_id = std::env::var_os("MUSICBRAINZ_OAUTH_CLIENT_ID");
        let previous_secret = std::env::var_os("MUSICBRAINZ_OAUTH_CLIENT_SECRET");
        // SAFETY: `env_lock` is held from here until `override_env` drops.
        unsafe {
            std::env::set_var("MUSICBRAINZ_OAUTH_CLIENT_ID", "env-conflicting-id");
            std::env::set_var("MUSICBRAINZ_OAUTH_CLIENT_SECRET", "env-conflicting-secret");
        }
        let override_env = CredentialEnvOverride {
            previous_id: previous_id.clone(),
            previous_secret: previous_secret.clone(),
            _env_lock: env_lock,
        };

        assert_eq!(
            credentials(&path).expect("the auth file is the only credential source"),
            ("stored-id".to_owned(), "stored-secret".to_owned())
        );
        let missing = dir.path().join("missing-auth.json");
        let error = credentials(&missing).expect_err("no credential source besides the auth file");
        let message = error.to_string();
        assert_eq!(
            message,
            "MusicBrainz client credentials are missing. Run `mediapm auth login musicbrainz`."
        );
        drop(override_env);

        let _lock = crate::example_isolation::lock_process_env();
        assert_eq!(std::env::var_os("MUSICBRAINZ_OAUTH_CLIENT_ID"), previous_id);
        assert_eq!(std::env::var_os("MUSICBRAINZ_OAUTH_CLIENT_SECRET"), previous_secret);
    }

    #[test]
    fn auth_file_round_trip_and_permissions() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut auth = AuthFile::default();
        auth.services.musicbrainz = Some(MusicBrainzCredential {
            client_id: "id".to_owned(),
            client_secret: "secret".to_owned(),
            session: Some(MusicBrainzSession { token: sample_token(1_790_000_000) }),
        });
        save_auth_file(&path, &auth).expect("save");
        assert_eq!(load_auth_file(&path).unwrap().unwrap(), auth);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).expect("metadata").permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "auth file must be 0600");
        }
    }

    #[tokio::test]
    async fn status_reports_stored_state_without_printing_secrets() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        assert_eq!(
            status(
                &path,
                true,
                true,
                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS
            )
            .await
            .expect("status")
            .render_plain(),
            "\u{2013} MusicBrainz: not logged in"
        );

        save_auth_file(&path, &seeded_auth(None)).expect("seed credentials");
        let status_without_token = status(
            &path,
            true,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect("status")
        .render_plain();
        assert_eq!(status_without_token, "\u{2013} MusicBrainz: not logged in");
        assert!(!status_without_token.contains("stored-secret"));

        let mut auth = seeded_auth(Some(sample_token(current_unix_time() + 3600)));
        auth.cache.musicbrainz_identity = Some(CacheEntry {
            value: MusicBrainzIdentity { username: "alice".to_owned() },
            expires_at_unix: u64::MAX,
        });
        save_auth_file(&path, &auth).expect("seed token");
        let status_with_token = status(
            &path,
            true,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect("status")
        .render_plain();
        assert_eq!(
            status_with_token,
            concat!(
                "\u{2013} MusicBrainz: session stored\n",
                "    account: alice  scopes: profile tag rating collection",
            )
        );
        assert!(!status_with_token.contains("stored-secret"));
        assert!(!status_with_token.contains("access-token"));

        save_auth_file(&path, &seeded_auth(Some(sample_token(current_unix_time() - 1))))
            .expect("seed expired token");
        let expired_status = status(
            &path,
            true,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect("status")
        .render_plain();
        assert_eq!(
            expired_status,
            concat!(
                "\u{2013} MusicBrainz: session stored\n",
                "    scopes: profile tag rating collection  token: expired",
            )
        );
    }

    #[tokio::test]
    async fn status_refreshes_an_expired_token_before_reporting() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_token("refreshed-access", Some("refresh-2"), 3600, "profile tag").await;
        mock.mount_oauth_userinfo("alice").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut expired = seeded_auth(Some(sample_token(current_unix_time().saturating_sub(10))));
        if let Some(token) =
            expired.services.musicbrainz.as_mut().and_then(|credential| {
                credential.session.as_mut().map(|session| &mut session.token)
            })
        {
            token.refresh_token = Some("refresh-1".to_owned());
        }
        save_auth_file(&path, &expired).expect("seed expired token");

        let endpoints = crate::auth::service::AuthEndpoints {
            musicbrainz_base: reqwest::Url::parse(&mock.server().uri()).expect("url"),
            acoustid_base: reqwest::Url::parse(&mock.server().uri()).expect("url"),
            callback_port: Some(0),
        };
        let outcome = status_with_endpoints(
            &path,
            false,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &endpoints,
        )
        .await
        .expect("status refreshes");
        let plain = outcome.render_plain();
        assert_eq!(
            plain,
            concat!("\u{2713} MusicBrainz: logged in\n", "    account: alice  scopes: profile tag",)
        );

        let stored = load_auth_file(&path).expect("load").expect("stored");
        let token = stored.services.musicbrainz.expect("record").session.expect("session").token;
        assert_eq!(token.access_token, "refreshed-access");
        assert_eq!(token.refresh_token.as_deref(), Some("refresh-2"));

        let requests = mock.server().received_requests().await.expect("requests");
        let token_posts =
            requests.iter().filter(|request| request.url.path() == "/oauth2/token").count();
        let userinfo_posts =
            requests.iter().filter(|request| request.url.path() == "/oauth2/userinfo").count();
        assert_eq!(token_posts, 1, "status must refresh the expired token once");
        assert_eq!(userinfo_posts, 1, "status must fetch identity with the refreshed session");
        let userinfo = requests
            .iter()
            .find(|request| request.url.path() == "/oauth2/userinfo")
            .expect("userinfo request");
        let auth_header = userinfo
            .headers
            .get("authorization")
            .expect("authorization header")
            .to_str()
            .expect("utf-8");
        assert_eq!(auth_header, "Bearer refreshed-access");
    }

    #[tokio::test]
    async fn status_reports_login_expired_when_refresh_is_rejected() {
        let mock = MockMusicBrainz::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/oauth2/token"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "invalid_grant"
            })))
            .mount(mock.server())
            .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut expired = seeded_auth(Some(sample_token(current_unix_time().saturating_sub(10))));
        if let Some(token) =
            expired.services.musicbrainz.as_mut().and_then(|credential| {
                credential.session.as_mut().map(|session| &mut session.token)
            })
        {
            token.refresh_token = Some("refresh-1".to_owned());
        }
        save_auth_file(&path, &expired).expect("seed expired token");

        let endpoints = crate::auth::service::AuthEndpoints {
            musicbrainz_base: reqwest::Url::parse(&mock.server().uri()).expect("url"),
            acoustid_base: reqwest::Url::parse(&mock.server().uri()).expect("url"),
            callback_port: Some(0),
        };
        let outcome = status_with_endpoints(
            &path,
            false,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &endpoints,
        )
        .await
        .expect("status reports rejected refresh");
        assert_eq!(
            outcome.render_plain(),
            concat!(
                "\u{0394} MusicBrainz: login expired\n",
                "    session: refresh token expired or was rejected",
            )
        );

        let loaded = load_auth_file(&path).expect("load").expect("file");
        assert!(
            loaded.services.musicbrainz.is_none(),
            "rejected refresh must remove the service record"
        );
    }

    #[tokio::test]
    async fn status_reports_login_expired_when_refresh_token_is_missing() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut expired = seeded_auth(Some(sample_token(current_unix_time().saturating_sub(10))));
        if let Some(token) =
            expired.services.musicbrainz.as_mut().and_then(|credential| {
                credential.session.as_mut().map(|session| &mut session.token)
            })
        {
            token.refresh_token = None;
        }
        save_auth_file(&path, &expired).expect("seed expired token without refresh");

        let endpoints = crate::auth::service::AuthEndpoints {
            musicbrainz_base: reqwest::Url::parse("http://127.0.0.1:1").expect("url"),
            acoustid_base: reqwest::Url::parse("http://127.0.0.1:1").expect("url"),
            callback_port: Some(0),
        };
        let outcome = status_with_endpoints(
            &path,
            true,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &endpoints,
        )
        .await
        .expect("status");
        let plain = outcome.render_plain();
        assert_eq!(
            plain,
            concat!(
                "\u{0394} MusicBrainz: login expired\n",
                "    scopes: profile tag rating collection  session: refresh token missing",
            )
        );
    }

    #[tokio::test]
    async fn login_prompts_then_saves_completed_session_atomically() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token(
            "access-1",
            Some("refresh-1"),
            3600,
            "profile tag rating collection",
        )
        .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt =
            RecordingPrompt::new(vec!["prompted-id".to_owned(), "prompted-secret".to_owned()]);
        let browser_path = path.clone();
        let outcome = login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                assert!(
                    !browser_path.exists(),
                    "login must not write the auth file before a completed session exists"
                );

                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        let events = prompt.events.borrow().clone();
        assert_eq!(events.len(), 4, "setup help, offline notice, then two prompts: {events:?}");
        let PromptEvent::Notice(help) = &events[0] else {
            panic!("expected login help notice: {events:?}");
        };
        assert_eq!(help, &musicbrainz_login_help_for_notice(help));
        assert_eq!(
            events[1],
            PromptEvent::Notice(crate::auth::notices::MUSICBRAINZ_OFFLINE_LOGIN_NOTICE.to_owned())
        );
        assert_eq!(events[2], PromptEvent::Secret("MusicBrainz client ID: "));
        assert_eq!(events[3], PromptEvent::Secret("MusicBrainz client secret: "));
        assert!(!outcome.render_plain().contains("prompted-secret"));
        let stored = load_auth_file(&path).expect("load").expect("stored");
        let credential = stored.services.musicbrainz.expect("record");
        assert_eq!(credential.client_id, "prompted-id");
        assert_eq!(credential.client_secret, "prompted-secret");
        let token = credential.session.expect("session").token;
        assert_eq!(token.access_token, "access-1");
        assert_eq!(token.refresh_token.as_deref(), Some("refresh-1"));
    }

    /// The real userinfo endpoint is POST; a GET answer must not be read as an identity.
    #[tokio::test]
    async fn login_reads_the_account_name_from_a_post_userinfo_response() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;
        mock.mount_oauth_userinfo("alice").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = RecordingPrompt::new(vec!["id".to_owned(), "secret".to_owned()]);

        let outcome = login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        assert_eq!(
            outcome.render_plain(),
            "\u{2713} MusicBrainz: logged in; account: alice; scopes: profile",
            "the login message must name the account"
        );
        let stored = load_auth_file(&path).expect("load").expect("stored");
        let entry = stored.cache.musicbrainz_identity.as_ref().expect("the account name is cached");
        assert_eq!(entry.value.username, "alice");
    }

    #[tokio::test]
    async fn login_does_not_read_an_identity_from_a_get_only_userinfo_endpoint() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;
        mock.mount_oauth_userinfo_get_only("alice").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = RecordingPrompt::new(vec!["id".to_owned(), "secret".to_owned()]);

        let outcome = login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        assert_eq!(
            outcome.render_plain(),
            "\u{2713} MusicBrainz: logged in; account name unavailable; scopes: profile",
            "a GET-only userinfo endpoint must not be read as an identity"
        );
        let stored = load_auth_file(&path).expect("load").expect("stored");
        let token = stored.services.musicbrainz.expect("record").session.expect("session").token;
        assert_eq!(token.access_token, "access-1", "the grant survives an unread identity");
        assert!(
            stored.cache.musicbrainz_identity.is_none(),
            "an identity read from GET must not be stored"
        );
    }

    /// A login stores the account name the userinfo endpoint reports.
    #[tokio::test]
    async fn login_stores_the_account_name_from_userinfo() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;
        mock.mount_oauth_userinfo("alice").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = RecordingPrompt::new(vec!["id".to_owned(), "secret".to_owned()]);

        let outcome = login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        let stored = load_auth_file(&path).expect("load").expect("stored");
        let entry = stored.cache.musicbrainz_identity.as_ref().expect("the account name is cached");
        assert_eq!(entry.value.username, "alice");
        assert!(
            outcome.render_plain().contains("alice"),
            "the login message must name the account: {}",
            outcome.render_plain()
        );
    }

    /// A userinfo failure keeps the login: the token is already granted, and
    /// losing it for a display name would be worse than the missing name.
    #[tokio::test]
    async fn login_keeps_the_token_when_userinfo_fails() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = RecordingPrompt::new(vec!["id".to_owned(), "secret".to_owned()]);

        let outcome = login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        let stored = load_auth_file(&path).expect("load").expect("stored");
        let token = stored.services.musicbrainz.expect("record").session.expect("session").token;
        assert_eq!(token.access_token, "access-1", "the grant survives a userinfo failure");
        assert!(
            stored.cache.musicbrainz_identity.is_none(),
            "an unread name is absent, not invented"
        );
        assert!(
            outcome.render_plain().contains("account name unavailable"),
            "the message must say the name was not read: {}",
            outcome.render_plain()
        );
    }

    #[tokio::test]
    async fn login_prints_the_setup_help_before_asking_for_any_credential() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = RecordingPrompt::new(vec!["id".to_owned(), "secret".to_owned()]);

        login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        let events = prompt.events.into_inner();
        let Some(PromptEvent::Notice(help)) = events.first() else {
            panic!("expected login help notice: {events:?}");
        };
        assert_eq!(
            help,
            &musicbrainz_login_help_for_notice(help),
            "the help text must precede the first prompt"
        );
    }

    /// The offline notice is user guidance and must reach the prompt, not the log.
    ///
    /// A `tracing` assertion here reads a thread-local subscriber across an
    /// `.await`, so whether the line is captured depends on which worker the task
    /// resumed on: it failed under the parallel `login_` filter and passed alone.
    #[tokio::test]
    async fn login_prints_the_offline_notice_before_asking_for_any_credential() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = RecordingPrompt::new(vec!["id".to_owned(), "secret".to_owned()]);

        login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        let events = prompt.events.borrow().clone();
        let Some(PromptEvent::Notice(help)) = events.first() else {
            panic!("expected login help notice: {events:?}");
        };
        assert_eq!(help, &musicbrainz_login_help_for_notice(help), "setup help comes first");
        assert!(
            events.contains(&PromptEvent::Notice(
                crate::auth::notices::MUSICBRAINZ_OFFLINE_LOGIN_NOTICE.to_owned()
            )),
            "the offline notice must reach the prompt: {events:?}"
        );
    }

    #[tokio::test]
    async fn login_asks_for_the_client_id_before_the_secret() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt =
            RecordingPrompt::new(vec!["prompted-id".to_owned(), "prompted-secret".to_owned()]);

        login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        let events = prompt.events.into_inner();
        assert_eq!(events.len(), 4, "setup help, offline notice, and two prompts: {events:?}");
        let PromptEvent::Notice(help) = &events[0] else {
            panic!("expected login help notice: {events:?}");
        };
        assert_eq!(help, &musicbrainz_login_help_for_notice(help));
        assert_eq!(
            events[1],
            PromptEvent::Notice(crate::auth::notices::MUSICBRAINZ_OFFLINE_LOGIN_NOTICE.to_owned())
        );
        assert!(
            matches!(&events[2], PromptEvent::Secret(label) if label.contains("client ID")),
            "the client ID comes first: {events:?}"
        );
        assert!(
            matches!(&events[3], PromptEvent::Secret(label) if label.contains("client secret")),
            "the secret comes second: {events:?}"
        );
    }

    #[tokio::test]
    async fn login_skips_a_prompt_for_credentials_already_stored() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(None)).expect("seed");
        let prompt = RecordingPrompt::new(vec![]);

        login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        let events = prompt.events.into_inner();
        assert_eq!(events.len(), 2, "setup help and offline notice: {events:?}");
        let PromptEvent::Notice(help) = &events[0] else {
            panic!("expected login help notice: {events:?}");
        };
        assert_eq!(help, &musicbrainz_login_help_for_notice(help));
        assert_eq!(
            events[1],
            PromptEvent::Notice(crate::auth::notices::MUSICBRAINZ_OFFLINE_LOGIN_NOTICE.to_owned())
        );
    }

    /// The login notice names the exact callback URI for this invocation so the
    /// user can register or allow it without guessing which port mediapm chose.
    #[tokio::test]
    async fn login_notice_contains_the_resolved_callback_port() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;

        let listener = bind_loopback_listener_on(0).expect("bind test listener");
        let port = listener.local_addr().expect("listener addr").port();

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(None)).expect("seed");
        let prompt = RecordingPrompt::new(vec![]);

        login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            listener,
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        let events = prompt.events.into_inner();
        let expected = crate::auth::notices::musicbrainz_login_help(&format!(
            "http://127.0.0.1:{port}/callback"
        ));
        assert_eq!(events[0], PromptEvent::Notice(expected));
    }

    /// `AuthEndpointOverrides::run` must apply `options.callback_port` for
    /// `MusicBrainz` login; the CLI flag wins over the endpoint override.
    #[tokio::test]
    async fn endpoint_overrides_run_applies_option_callback_port_for_musicbrainz_login() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;

        // Hold a real listener on a fixed port so that if the endpoint default
        // wins over the CLI option, login fails with a bind error instead of
        // silently using the wrong port. The option is port 0 (ephemeral), so
        // a successful login proves the option won. No probe-drop-rebind TOCTOU.
        let blocked_listener = bind_loopback_listener_on(0).expect("bind blocker listener");
        let blocked_port = blocked_listener.local_addr().expect("blocker addr").port();

        let mut endpoints = test_endpoints(&mock);
        endpoints.callback_port = Some(blocked_port);
        let endpoint_runtime = AuthRuntime::with_endpoints(endpoints);

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(None)).expect("seed");
        let prompt = RecordingPrompt::new(vec![]);
        let handles = Arc::new(Mutex::new(None));
        let runtime = AuthRuntime { auth_file: &path, prompt: &prompt };

        endpoint_runtime
            .run(
                AuthServiceId::Musicbrainz,
                AuthAction::Login,
                AuthOptions {
                    offline: true,
                    auto_refresh: true,
                    identity_cache_ttl_seconds:
                        crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                    callback_port: Some(0),
                },
                &runtime,
                fake_browser(Arc::clone(&handles), |redirect, state| {
                    callback_url(redirect, state, Some("test-code"), None)
                }),
            )
            .await
            .expect("login through endpoint override run");

        handles
            .lock()
            .expect("browser handle slot")
            .take()
            .expect("opener ran")
            .join()
            .expect("fake browser thread");

        let events = prompt.events.into_inner();
        let PromptEvent::Notice(help) = &events[0] else {
            panic!("expected login help notice: {events:?}");
        };
        let expected = musicbrainz_login_help_for_notice(help);
        assert_eq!(help, &expected, "login help must name the actual bound callback port");
        let actual_port = help
            .split("http://127.0.0.1:")
            .nth(1)
            .and_then(|rest| rest.split("/callback").next())
            .expect("callback port in notice")
            .parse::<u16>()
            .expect("numeric callback port");
        assert_ne!(
            actual_port, blocked_port,
            "the CLI option (ephemeral port 0) must win over the endpoint default"
        );
        drop(blocked_listener);
    }

    /// Pins that a rejected token exchange names the service without echoing
    /// the credentials supplied to the prompt.
    #[tokio::test]
    async fn login_failure_leaves_auth_file_byte_identical() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_token("unused-access", Some("unused-refresh"), 3600, "profile").await;
        let runtime = AuthRuntime::with_endpoints(test_endpoints(&mock));

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(None)).expect("seed credentials");
        let before = std::fs::read(&path).expect("read seeded auth file");

        let prompt =
            RecordingPrompt::new(vec!["prompted-id".to_owned(), "prompted-secret".to_owned()]);
        let handles = Arc::new(Mutex::new(None));
        let _error = runtime
            .login_musicbrainz_with_fake_browser(
                &path,
                &prompt,
                true,
                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                fake_browser(Arc::clone(&handles), |redirect, state| {
                    callback_url(redirect, state, None, Some("access_denied"))
                }),
            )
            .await
            .expect_err("denied authorization must fail login");
        handles
            .lock()
            .expect("browser handle slot")
            .take()
            .expect("opener ran")
            .join()
            .expect("fake browser thread");

        let after = std::fs::read(&path).expect("read auth file after failed login");
        assert_eq!(after, before, "a failed login must leave the auth file byte-identical");
    }

    #[tokio::test]
    async fn login_failure_error_contains_no_credentials_or_tokens() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/oauth2/token"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "invalid_grant"
            })))
            .mount(mock.server())
            .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt =
            RecordingPrompt::new(vec!["prompted-id".to_owned(), "prompted-secret".to_owned()]);
        let error = login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect_err("a failed token exchange must fail login");
        let message = error.to_string();
        assert_eq!(
            message,
            "MusicBrainz rejected the token request. Run `mediapm auth login musicbrainz`."
        );
        assert!(!message.contains("prompted-id"), "client id leaked: {message}");
        assert!(!message.contains("prompted-secret"), "client secret leaked: {message}");
    }

    #[tokio::test]
    async fn refreshes_when_near_expiry_and_persists_rotation() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_token(
            "access-2",
            Some("refresh-2"),
            3600,
            "profile tag rating collection",
        )
        .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut expired = seeded_auth(Some(sample_token(current_unix_time().saturating_sub(10))));
        if let Some(token) = expired
            .services
            .musicbrainz
            .as_mut()
            .and_then(|c| c.session.as_mut().map(|s| &mut s.token))
        {
            token.refresh_token = Some("refresh-1".to_owned());
        }
        save_auth_file(&path, &expired).expect("save");

        let token =
            ensure_access_token_with_base(&path, &mock.server().uri(), true).await.expect("token");
        assert_eq!(token, "access-2");

        let stored = load_auth_file(&path).expect("load").expect("stored");
        let credential = stored.services.musicbrainz.expect("record");
        assert_eq!(credential.client_id, "stored-id");
        assert_eq!(credential.client_secret, "stored-secret");
        let token = credential.session.expect("session").token;
        assert_eq!(token.access_token, "access-2");
        assert_eq!(token.refresh_token.as_deref(), Some("refresh-2"));
    }

    #[tokio::test]
    async fn refresh_400_drops_token_and_reports_login_again() {
        let mock = MockMusicBrainz::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/oauth2/token"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "invalid_grant"
            })))
            .mount(mock.server())
            .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut expired = seeded_auth(Some(sample_token(current_unix_time().saturating_sub(10))));
        if let Some(token) = expired
            .services
            .musicbrainz
            .as_mut()
            .and_then(|c| c.session.as_mut().map(|s| &mut s.token))
        {
            token.refresh_token = Some("refresh-1".to_owned());
        }
        save_auth_file(&path, &expired).expect("save");

        let error = ensure_access_token_with_base(&path, &mock.server().uri(), true)
            .await
            .expect_err("expired refresh must fail");
        assert!(
            matches!(&error, AuthError::Service(message) if message.contains("login expired")),
            "unexpected error: {error}"
        );
        let loaded = load_auth_file(&path).expect("load").expect("file");
        assert!(loaded.services.musicbrainz.is_none(), "expired refresh should drop the record");
    }

    /// Pins that a failed refresh reports the service without echoing stored
    /// credentials or tokens.
    #[tokio::test]
    async fn refresh_failure_error_contains_no_stored_secrets() {
        let mock = MockMusicBrainz::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/oauth2/token"))
            .respond_with(ResponseTemplate::new(500).set_body_json(serde_json::json!({
                "error": "server_error"
            })))
            .mount(mock.server())
            .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut expired = seeded_auth(Some(sample_token(current_unix_time().saturating_sub(10))));
        if let Some(token) = expired
            .services
            .musicbrainz
            .as_mut()
            .and_then(|c| c.session.as_mut().map(|s| &mut s.token))
        {
            token.refresh_token = Some("refresh-1".to_owned());
        }
        save_auth_file(&path, &expired).expect("save");

        let error = ensure_access_token_with_base(&path, &mock.server().uri(), true)
            .await
            .expect_err("failed refresh must surface");
        let message = error.to_string();
        assert_eq!(
            message,
            "MusicBrainz rejected the token request. Run `mediapm auth login musicbrainz`."
        );
        assert!(!message.contains("stored-secret"), "client secret leaked: {message}");
        assert!(!message.contains("refresh-1"), "refresh token leaked: {message}");
        assert!(!message.contains("access-token"), "access token leaked: {message}");
    }

    /// A second login on a live token is refused and names the account and the
    /// way out, instead of overwriting a grant the user did not ask to replace.
    #[tokio::test]
    async fn login_refuses_a_live_token_and_names_the_account() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut auth = seeded_auth(Some(sample_token(current_unix_time() + 3600)));
        auth.cache.musicbrainz_identity = Some(CacheEntry {
            value: MusicBrainzIdentity { username: "alice".to_owned() },
            expires_at_unix: u64::MAX,
        });
        save_auth_file(&path, &auth).expect("seed logged-in state");

        let prompt = RecordingPrompt::new(Vec::new());
        let error = login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            unused_base(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |_| Ok(()),
        )
        .await
        .expect_err("a live token must refuse a second login");

        let message = error.to_string();
        assert!(message.contains("already logged in"), "{message}");
        assert!(message.contains("alice"), "the error must name the account: {message}");
        assert!(
            message.contains("mediapm auth logout musicbrainz"),
            "the error must name the way out: {message}"
        );
        assert!(prompt.events.borrow().is_empty(), "a refused login prompts for nothing");
        let stored = load_auth_file(&path).expect("load").expect("stored");
        assert_eq!(
            stored
                .services
                .musicbrainz
                .expect("record")
                .session
                .expect("session")
                .token
                .access_token,
            "access-token",
            "the stored grant must be untouched"
        );
    }

    /// An expired token is not a live login, so a re-login is allowed.
    #[tokio::test]
    async fn login_allows_a_relogin_after_the_token_expired() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-2", Some("refresh-2"), 3600, "profile").await;
        mock.mount_oauth_userinfo("alice").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(Some(sample_token(current_unix_time() - 1))))
            .expect("seed expired token");

        let prompt = RecordingPrompt::new(Vec::new());
        login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("an expired token permits a re-login");

        let stored = load_auth_file(&path).expect("load").expect("stored");
        assert_eq!(
            stored
                .services
                .musicbrainz
                .expect("record")
                .session
                .expect("session")
                .token
                .access_token,
            "access-2"
        );
    }

    #[tokio::test]
    async fn logout_revokes_and_deletes_file() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_revoke().await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(Some(sample_token(1_790_000_000)))).expect("seed");

        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());
        let outcome =
            logout_with_base(&path, &prompt, false, &mock.server().uri()).await.expect("logout");
        assert!(outcome.render_plain().contains("revoked"));

        let requests = mock.server().received_requests().await.expect("request log");
        let revoke = requests
            .iter()
            .find(|request| request.url.path() == "/oauth2/revoke")
            .expect("revocation request");
        let body = String::from_utf8_lossy(&revoke.body);
        assert!(body.contains("client_id=stored-id"), "revoke must use the stored id: {body}");
        assert!(
            body.contains("client_secret=stored-secret"),
            "revoke must use the stored secret: {body}"
        );

        let loaded = load_auth_file(&path).expect("load").expect("file");
        assert!(loaded.services.musicbrainz.is_none());
    }

    #[tokio::test]
    async fn failed_revocation_keeps_the_record_and_reports_a_secret_free_error() {
        let mock = MockMusicBrainz::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/oauth2/revoke"))
            .respond_with(ResponseTemplate::new(500))
            .mount(mock.server())
            .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let seeded = seeded_auth(Some(sample_token(current_unix_time() + 3600)));
        save_auth_file(&path, &seeded).expect("seed");

        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());
        let error = logout_with_base(&path, &prompt, false, &mock.server().uri())
            .await
            .expect_err("a failed revocation must not claim success");
        let AuthError::Service(message) = &error else {
            panic!("revocation failure must surface a service error: {error:?}");
        };
        assert_eq!(
            message,
            "MusicBrainz revocation failed. Run `mediapm auth logout musicbrainz --offline` to remove the local record."
        );
        assert!(!message.contains("stored-secret"), "client secret leaked: {message}");
        assert!(!message.contains("access-token"), "access token leaked: {message}");
        assert!(!message.contains("refresh-token"), "refresh token leaked: {message}");

        let loaded = load_auth_file(&path).expect("load").expect("record kept for retry");
        assert_eq!(loaded.services.musicbrainz, seeded.services.musicbrainz);
    }

    #[tokio::test]
    async fn offline_logout_skips_revocation_and_removes_the_record() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut auth = AuthFile::default();
        auth.services.musicbrainz = Some(MusicBrainzCredential {
            client_id: "id".to_owned(),
            client_secret: "secret".to_owned(),
            session: Some(MusicBrainzSession { token: sample_token(1_790_000_000) }),
        });
        save_auth_file(&path, &auth).expect("seed");
        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());
        let outcome = logout(&path, &prompt, true).await.expect("offline logout");
        assert!(outcome.render_plain().contains("without revocation"));
        let loaded = load_auth_file(&path).unwrap().unwrap();
        assert!(loaded.services.musicbrainz.is_none());
    }

    /// A logout with nothing stored says so instead of reporting a revocation.
    #[tokio::test]
    async fn logout_refuses_when_nothing_is_stored() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = RecordingPrompt::new(Vec::new());

        let error = logout(&path, &prompt, true).await.expect_err("nothing to log out of");

        let message = error.to_string();
        assert!(message.contains("already logged out"), "{message}");
        assert!(message.contains("mediapm auth login musicbrainz"), "{message}");
    }

    /// Credentials without a token are not a login, so logout removes them and
    /// says no token was revoked rather than refusing.
    #[tokio::test]
    async fn logout_removes_credentials_that_hold_no_token() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(None)).expect("seed credentials");

        let prompt = RecordingPrompt::new(Vec::new());
        let outcome = logout(&path, &prompt, true).await.expect("credentials are removable");

        assert!(
            outcome.render_plain().contains("no token to revoke"),
            "the outcome must not claim a revocation: {}",
            outcome.render_plain()
        );
        let stored = load_auth_file(&path).expect("load");
        assert!(
            stored.is_none_or(|auth| auth.services.musicbrainz.is_none()),
            "the credential record is gone"
        );
    }

    #[tokio::test]
    async fn logout_reports_nothing_stored_and_removes_a_credential_only_record() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let missing = dir.path().join("missing-auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());
        let error = logout(&missing, &prompt, false).await.expect_err("nothing stored");
        assert_eq!(
            error.to_string(),
            "You are already logged out of MusicBrainz. Run `mediapm auth login musicbrainz`."
        );

        let credentials_only = dir.path().join("credentials-only.json");
        save_auth_file(&credentials_only, &seeded_auth(None)).expect("seed");
        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());
        let outcome = logout(&credentials_only, &prompt, false)
            .await
            .expect("credential-only record should be removed");
        assert_eq!(
            outcome.render_plain(),
            "\u{2713} MusicBrainz: removed local record; no token to revoke"
        );
        let stored = load_auth_file(&credentials_only).expect("load");
        assert!(
            stored.is_none_or(|auth| auth.services.musicbrainz.is_none()),
            "the credential record is gone"
        );
    }

    fn authorize_param(url: &str, key: &str) -> String {
        let parsed = reqwest::Url::parse(url).expect("valid authorize URL");
        parsed
            .query_pairs()
            .find_map(|(name, value)| (name == key).then(|| value.into_owned()))
            .unwrap_or_else(|| panic!("authorize URL is missing {key}: {url}"))
    }

    /// Builds one loopback callback request from the authorize URL the flow produced.
    fn callback_url(
        redirect_uri: &str,
        state: &str,
        code: Option<&str>,
        error: Option<&str>,
    ) -> reqwest::Url {
        let mut callback = reqwest::Url::parse(redirect_uri).expect("valid redirect URI");
        let mut query = callback.query_pairs_mut();
        if let Some(code) = code {
            query.append_pair("code", code);
        }
        if let Some(error) = error {
            query.append_pair("error", error);
        }
        query.append_pair("state", state);
        drop(query);
        callback
    }

    /// Sends the callback with a blocking client, following the mock's redirect if any.
    fn spawn_callback(
        authorize_url: &str,
        build: impl FnOnce(&str, &str) -> reqwest::Url,
    ) -> JoinHandle<()> {
        let redirect_uri = authorize_param(authorize_url, "redirect_uri");
        let state = authorize_param(authorize_url, "state");
        let target = build(&redirect_uri, &state);
        std::thread::spawn(move || {
            let client = reqwest::blocking::Client::builder()
                .redirect(reqwest::redirect::Policy::limited(5))
                .build()
                .expect("local callback client");
            let _ = client.get(target).send();
        })
    }

    fn fake_browser(
        handles: Arc<Mutex<Option<JoinHandle<()>>>>,
        build: impl FnOnce(&str, &str) -> reqwest::Url,
    ) -> impl FnOnce(&str) -> Result<(), MusicBrainzAuthError> {
        move |url| {
            *handles.lock().expect("browser handle slot") = Some(spawn_callback(url, build));
            Ok(())
        }
    }

    fn test_endpoints(mock: &MockMusicBrainz) -> AuthEndpoints {
        AuthEndpoints {
            musicbrainz_base: mock.server().uri().parse().expect("mock base URL"),
            acoustid_base: "http://127.0.0.1:1".parse().expect("unused acoustid URL"),
            callback_port: Some(0),
        }
    }

    /// A callback delivered to a path other than the registered `/callback`
    /// must fail before any token exchange and leave the auth file untouched.
    #[tokio::test]
    async fn a_callback_on_an_unexpected_path_leaves_auth_file_untouched() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_token("unused-access", Some("unused-refresh"), 3600, "profile").await;
        let runtime = AuthRuntime::with_endpoints(test_endpoints(&mock));

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let before = std::fs::read(&path).ok();
        let prompt =
            RecordingPrompt::new(vec!["prompted-id".to_owned(), "prompted-secret".to_owned()]);
        let handles = Arc::new(Mutex::new(None));
        let error = runtime
            .login_musicbrainz_with_fake_browser(
                &path,
                &prompt,
                true,
                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                fake_browser(Arc::clone(&handles), |redirect, state| {
                    let mut callback = reqwest::Url::parse(redirect).expect("valid redirect URI");
                    callback.set_path("/callback2");
                    callback
                        .query_pairs_mut()
                        .append_pair("code", "test-code")
                        .append_pair("state", state);
                    callback
                }),
            )
            .await
            .expect_err("a callback on an unexpected path must fail login");
        handles
            .lock()
            .expect("browser handle slot")
            .take()
            .expect("opener ran")
            .join()
            .expect("fake browser thread");

        assert!(matches!(&error, AuthError::Service(_)), "typed service error expected: {error:?}");
        assert_eq!(
            error.to_string(),
            "The MusicBrainz login callback failed. Run `mediapm auth login musicbrainz`."
        );
        assert_eq!(
            std::fs::read(&path).ok(),
            before,
            "unexpected path must leave the auth file byte-identical"
        );
        let requests = mock.server().received_requests().await.expect("request log");
        assert!(
            !requests.iter().any(|request| request.url.path() == "/oauth2/token"),
            "unexpected path must not exchange a code"
        );
    }

    #[tokio::test]
    async fn a_denied_authorization_leaves_auth_file_untouched() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_token("unused-access", Some("unused-refresh"), 3600, "profile").await;
        let runtime = AuthRuntime::with_endpoints(test_endpoints(&mock));

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let before = std::fs::read(&path).ok();
        let prompt =
            RecordingPrompt::new(vec!["prompted-id".to_owned(), "prompted-secret".to_owned()]);
        let handles = Arc::new(Mutex::new(None));
        let error = runtime
            .login_musicbrainz_with_fake_browser(
                &path,
                &prompt,
                true,
                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                fake_browser(Arc::clone(&handles), |redirect, state| {
                    callback_url(redirect, state, None, Some("access_denied"))
                }),
            )
            .await
            .expect_err("denied authorization must fail login");
        handles
            .lock()
            .expect("browser handle slot")
            .take()
            .expect("opener ran")
            .join()
            .expect("fake browser thread");

        assert!(matches!(&error, AuthError::Service(_)), "typed service error expected: {error:?}");
        assert_eq!(
            error.to_string(),
            "MusicBrainz did not authorize the login. Run `mediapm auth login musicbrainz`."
        );
        assert_eq!(
            std::fs::read(&path).ok(),
            before,
            "denied authorization must leave the auth file byte-identical"
        );
        let requests = mock.server().received_requests().await.expect("request log");
        assert!(
            !requests.iter().any(|request| request.url.path() == "/oauth2/token"),
            "denied login must not exchange a code"
        );
    }

    #[tokio::test]
    async fn a_state_mismatch_leaves_auth_file_untouched() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_token("unused-access", Some("unused-refresh"), 3600, "profile").await;
        let runtime = AuthRuntime::with_endpoints(test_endpoints(&mock));

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let before = std::fs::read(&path).ok();
        let prompt =
            RecordingPrompt::new(vec!["prompted-id".to_owned(), "prompted-secret".to_owned()]);
        let handles = Arc::new(Mutex::new(None));
        let error = runtime
            .login_musicbrainz_with_fake_browser(
                &path,
                &prompt,
                true,
                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                fake_browser(Arc::clone(&handles), |redirect, _state| {
                    callback_url(redirect, "different-state", Some("test-code"), None)
                }),
            )
            .await
            .expect_err("a state mismatch must fail login");
        handles
            .lock()
            .expect("browser handle slot")
            .take()
            .expect("opener ran")
            .join()
            .expect("fake browser thread");

        assert!(matches!(&error, AuthError::Service(_)), "typed service error expected: {error:?}");
        assert_eq!(
            error.to_string(),
            "The MusicBrainz login callback failed. Run `mediapm auth login musicbrainz`."
        );
        assert_eq!(
            std::fs::read(&path).ok(),
            before,
            "state mismatch must leave the auth file byte-identical"
        );
        let requests = mock.server().received_requests().await.expect("request log");
        assert!(
            !requests.iter().any(|request| request.url.path() == "/oauth2/token"),
            "mismatched state must not exchange a code"
        );
    }

    #[tokio::test]
    async fn a_pkce_mismatch_leaves_auth_file_untouched() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token_rejecting_verifier("expected-verifier").await;
        let runtime = AuthRuntime::with_endpoints(test_endpoints(&mock));

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let before = std::fs::read(&path).ok();
        let prompt =
            RecordingPrompt::new(vec!["prompted-id".to_owned(), "prompted-secret".to_owned()]);
        let handles = Arc::new(Mutex::new(None));
        let error = runtime
            .login_musicbrainz_with_fake_browser(
                &path,
                &prompt,
                true,
                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                fake_browser(Arc::clone(&handles), |redirect, state| {
                    callback_url(redirect, state, Some("test-code"), None)
                }),
            )
            .await
            .expect_err("a rejected verifier must fail login");
        handles
            .lock()
            .expect("browser handle slot")
            .take()
            .expect("opener ran")
            .join()
            .expect("fake browser thread");

        assert!(matches!(&error, AuthError::Service(_)), "typed service error expected: {error:?}");
        assert_eq!(
            error.to_string(),
            "MusicBrainz rejected the token request. Run `mediapm auth login musicbrainz`."
        );
        assert_eq!(
            std::fs::read(&path).ok(),
            before,
            "PKCE mismatch must leave the auth file byte-identical"
        );
        let requests = mock.server().received_requests().await.expect("request log");
        let exchange = requests
            .iter()
            .find(|request| request.url.path() == "/oauth2/token")
            .expect("token exchange");
        let body = String::from_utf8_lossy(&exchange.body);
        assert!(body.contains("code_verifier="), "exchange must send a verifier: {body}");
        assert!(!body.contains("code_verifier=expected-verifier"), "mock must reject it: {body}");
    }

    #[tokio::test]
    async fn an_expired_token_is_refreshed_before_use() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_token("access-refreshed", Some("refresh-next"), 3600, "profile").await;
        let runtime = AuthRuntime::with_endpoints(test_endpoints(&mock));

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        save_auth_file(&path, &seeded_auth(Some(sample_token(1)))).expect("seed expired token");

        let access_token =
            runtime.ensure_musicbrainz_access_token(&path).await.expect("refresh before use");
        assert_eq!(access_token, "access-refreshed");

        let requests = mock.server().received_requests().await.expect("request log");
        let refresh = requests
            .iter()
            .find(|request| request.url.path() == "/oauth2/token")
            .expect("refresh request");
        let body = String::from_utf8_lossy(&refresh.body);
        assert!(body.contains("grant_type=refresh_token"), "must use the refresh grant: {body}");
        assert!(body.contains("refresh_token=refresh-token"), "must send the stored token: {body}");

        let stored = load_auth_file(&path).expect("load").expect("auth file");
        let credential = stored.services.musicbrainz.expect("record");
        let token = credential.session.expect("session").token;
        assert_eq!(token.access_token, "access-refreshed");
        assert_eq!(token.refresh_token.as_deref(), Some("refresh-next"));
    }

    #[tokio::test]
    async fn a_narrower_granted_scope_set_is_recorded_verbatim() {
        let granted = "profile tag";
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, granted).await;
        let runtime = AuthRuntime::with_endpoints(test_endpoints(&mock));

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt =
            RecordingPrompt::new(vec!["prompted-id".to_owned(), "prompted-secret".to_owned()]);
        let handles = Arc::new(Mutex::new(None));
        let outcome = runtime
            .login_musicbrainz_with_fake_browser(
                &path,
                &prompt,
                true,
                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                fake_browser(Arc::clone(&handles), |redirect, state| {
                    callback_url(redirect, state, Some("test-code"), None)
                }),
            )
            .await
            .expect("login");
        handles
            .lock()
            .expect("browser handle slot")
            .take()
            .expect("opener ran")
            .join()
            .expect("fake browser thread");

        assert_eq!(
            outcome.render_plain(),
            format!("\u{2713} MusicBrainz: logged in; account name unavailable; scopes: {granted}")
        );
        let stored = load_auth_file(&path).expect("load").expect("auth file");
        let credential = stored.services.musicbrainz.expect("record");
        let token = credential.session.expect("session").token;
        assert_eq!(token.scopes, ["profile", "tag"]);
        let reported = status(
            &path,
            false,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect("status")
        .render_plain();
        assert_eq!(reported, format!("\u{2713} MusicBrainz: logged in\n    scopes: {granted}"));
        assert!(!reported.contains("rating"), "ungranted scope leaked: {reported}");
        assert!(!reported.contains("collection"), "ungranted scope leaked: {reported}");
    }

    #[tokio::test]
    async fn status_refreshes_an_expired_identity_and_persists_it() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_userinfo("bob").await;
        let endpoints = crate::auth::service::AuthEndpoints {
            musicbrainz_base: reqwest::Url::parse(&mock.server().uri()).expect("url"),
            acoustid_base: reqwest::Url::parse(&mock.server().uri()).expect("url"),
            callback_port: Some(0),
        };

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut auth = seeded_auth(Some(sample_token(current_unix_time() + 3600)));
        auth.cache.musicbrainz_identity = Some(CacheEntry {
            value: MusicBrainzIdentity { username: "stale".to_owned() },
            expires_at_unix: 0,
        });
        save_auth_file(&path, &auth).expect("seed");

        let before = current_unix_time();
        let outcome = status_with_endpoints(
            &path,
            false,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &endpoints,
        )
        .await
        .expect("status");
        let after = current_unix_time();

        assert!(
            outcome.render_plain().contains("bob"),
            "status must report the refreshed account name: {}",
            outcome.render_plain()
        );
        let stored = load_auth_file(&path).expect("load").expect("auth file");
        let entry = stored.cache.musicbrainz_identity.as_ref().expect("identity cached");
        assert_eq!(entry.value.username, "bob");
        assert!(
            entry.expires_at_unix
                >= before.saturating_add(
                    crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS
                )
                && entry.expires_at_unix
                    <= after.saturating_add(
                        crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS
                    ),
            "expires_at_unix should be now + 86_400, got {} (before={}, after={})",
            entry.expires_at_unix,
            before,
            after
        );
        let requests = mock.server().received_requests().await.expect("requests");
        let userinfo_requests =
            requests.iter().filter(|request| request.url.path() == "/oauth2/userinfo").count();
        assert_eq!(userinfo_requests, 1);
    }

    #[tokio::test]
    async fn status_uses_a_fresh_identity_without_a_request() {
        use mediapm_test_support::MockAuthServer;

        let mock = MockAuthServer::start().await;
        let endpoints = crate::auth::service::AuthEndpoints {
            musicbrainz_base: mock.musicbrainz_base_url(),
            acoustid_base: mock.acoustid_base_url(),
            callback_port: Some(0),
        };

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut auth = seeded_auth(Some(sample_token(current_unix_time() + 3600)));
        auth.cache.musicbrainz_identity = Some(CacheEntry {
            value: MusicBrainzIdentity { username: "alice".to_owned() },
            expires_at_unix: u64::MAX,
        });
        save_auth_file(&path, &auth).expect("seed");

        let outcome = status_with_endpoints(
            &path,
            false,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &endpoints,
        )
        .await
        .expect("status");
        assert!(
            outcome.render_plain().contains("alice"),
            "fresh cached identity must be reported without a request: {}",
            outcome.render_plain()
        );
        assert_eq!(
            mock.userinfo_request_count(),
            0,
            "a fresh identity cache must not hit userinfo"
        );
    }

    #[tokio::test]
    async fn offline_status_keeps_an_expired_identity_and_calls_nothing() {
        let endpoints = crate::auth::service::AuthEndpoints {
            musicbrainz_base: reqwest::Url::parse("http://127.0.0.1:1").expect("url"),
            acoustid_base: reqwest::Url::parse("http://127.0.0.1:1").expect("url"),
            callback_port: Some(0),
        };

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut auth = seeded_auth(Some(sample_token(current_unix_time() + 3600)));
        auth.cache.musicbrainz_identity = Some(CacheEntry {
            value: MusicBrainzIdentity { username: "stale-alice".to_owned() },
            expires_at_unix: 0,
        });
        save_auth_file(&path, &auth).expect("seed");

        let outcome = status_with_endpoints(
            &path,
            true,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &endpoints,
        )
        .await
        .expect("status");
        assert!(
            outcome.render_plain().contains("stale-alice"),
            "offline status must keep the stored name: {}",
            outcome.render_plain()
        );

        let stored = load_auth_file(&path).expect("load").expect("auth file");
        let entry = stored.cache.musicbrainz_identity.as_ref().expect("identity still cached");
        assert_eq!(entry.value.username, "stale-alice");
        assert_eq!(entry.expires_at_unix, 0, "offline status must not rewrite the cache entry");
    }

    #[tokio::test]
    async fn status_without_a_session_never_reaches_userinfo() {
        let endpoints = crate::auth::service::AuthEndpoints {
            musicbrainz_base: reqwest::Url::parse("http://127.0.0.1:1").expect("url"),
            acoustid_base: reqwest::Url::parse("http://127.0.0.1:1").expect("url"),
            callback_port: Some(0),
        };

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");

        let outcome = status_with_endpoints(
            &path,
            false,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &endpoints,
        )
        .await
        .expect("status");
        assert_eq!(outcome.render_plain(), "\u{2013} MusicBrainz: not logged in");
    }

    #[tokio::test]
    async fn login_does_not_save_an_identity_when_the_lookup_fails() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-1", Some("refresh-1"), 3600, "profile").await;
        Mock::given(method("POST"))
            .and(path("/oauth2/userinfo"))
            .respond_with(ResponseTemplate::new(500))
            .mount(mock.server())
            .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let prompt = RecordingPrompt::new(vec!["id".to_owned(), "secret".to_owned()]);

        let outcome = login_with_base(
            &path,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login");

        let stored = load_auth_file(&path).expect("load").expect("stored");
        let token = stored.services.musicbrainz.expect("record").session.expect("session").token;
        assert_eq!(token.access_token, "access-1");
        assert!(
            stored.cache.musicbrainz_identity.is_none(),
            "a failed identity lookup must not create a cache entry"
        );
        assert!(
            outcome.render_plain().contains("account name unavailable"),
            "the message must say the name was not read: {}",
            outcome.render_plain()
        );
    }

    /// A fresh display-name cache left behind by a previous account must not be
    /// reported for a newly granted token.
    #[tokio::test]
    async fn login_ignores_a_fresh_identity_cache_from_a_previous_account() {
        let mock = MockMusicBrainz::start().await;
        mock.mount_oauth_authorize_redirect("test-code").await;
        mock.mount_oauth_token("access-bob", Some("refresh-bob"), 3600, "profile").await;
        mock.mount_oauth_userinfo("bob").await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let mut auth = seeded_auth(Some(sample_token(current_unix_time() + 3600)));
        auth.cache.musicbrainz_identity = Some(CacheEntry {
            value: MusicBrainzIdentity { username: "alice".to_owned() },
            expires_at_unix: u64::MAX,
        });
        save_auth_file(&path, &auth).expect("seed previous account");

        let logout_prompt = RecordingPrompt::new(Vec::new());
        logout_with_base(&path, &logout_prompt, true, DEFAULT_MUSICBRAINZ_OAUTH_BASE_URL)
            .await
            .expect("offline logout");

        let stored = load_auth_file(&path).expect("load").expect("stored after logout");
        assert!(
            stored.cache.musicbrainz_identity.is_none(),
            "logout must clear the MusicBrainz identity cache so a later login cannot reuse it"
        );

        let login_prompt = RecordingPrompt::new(vec![
            auth.services.musicbrainz.as_ref().expect("seeded").client_id.clone(),
            auth.services.musicbrainz.as_ref().expect("seeded").client_secret.clone(),
        ]);
        let outcome = login_with_base(
            &path,
            &login_prompt,
            false,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            &mock.server().uri(),
            bind_loopback_listener_on(0).expect("bind test listener"),
            |url| {
                let url = url.to_owned();
                std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("client");
                    let _ = client.get(url).send();
                });
                Ok(())
            },
        )
        .await
        .expect("login as different user");

        assert!(
            outcome.render_plain().contains("bob"),
            "login must report the freshly looked-up account, not a previous cache: {}",
            outcome.render_plain()
        );
        assert!(
            !outcome.render_plain().contains("alice"),
            "login must not leak a previous account name: {}",
            outcome.render_plain()
        );
        let stored = load_auth_file(&path).expect("load").expect("stored after login");
        let entry =
            stored.cache.musicbrainz_identity.as_ref().expect("fresh identity must be cached");
        assert_eq!(entry.value.username, "bob");
    }
}

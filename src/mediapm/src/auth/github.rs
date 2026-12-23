//! `GitHub` authentication with a fine-grained personal access token.
//!
//! The token is fine-grained and read-only, and it only needs access to public
//! repository metadata; [`GITHUB_TOKEN_URL`] is the page that creates and
//! revokes it. Login verifies it against `GET https://api.github.com/user` and
//! stores the account login beside it, so status can name the account without a
//! network call.

use std::path::Path;

use mediapm_conductor::http::client::{send_gated, shared_http_client};
use serde::Deserialize;

use super::error::AuthError;
use super::notices::{GITHUB_LOGIN_HELP, GITHUB_LOGOUT_HELP};
use super::prompt::SecretPrompt;
use super::service::{AuthOutcome, AuthReport, AuthReportEntry, AuthServiceId};
use super::store::{GitHubCredential, load_auth_file, remove_service, save_auth_file};

/// Canonical `GitHub` API endpoint returning the authenticated account.
pub const DEFAULT_GITHUB_API_ENDPOINT: &str = "https://api.github.com/user";

/// The fine-grained personal access token page, as a literal for `concat!`.
///
/// `concat!` accepts literals only, so the notice constants in
/// [`super::notices`] embed the URL through this macro. [`GITHUB_TOKEN_URL`] is
/// the same value for code that needs a `&str`.
macro_rules! github_token_url {
    () => {
        "https://github.com/settings/personal-access-tokens"
    };
}
pub(crate) use github_token_url;

/// Page that creates and revokes fine-grained personal access tokens.
///
/// The token only needs read-only access to public repository metadata.
pub const GITHUB_TOKEN_URL: &str = github_token_url!();

/// Account payload returned by the user endpoint.
///
/// Only `login` is read; the endpoint returns many other fields, so this record
/// is deliberately not closed.
#[derive(Debug, Deserialize)]
struct UserResponse {
    /// Account login name.
    login: String,
}

/// Verifies a `GitHub` token and returns the account login it belongs to.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from [`shared_http_client`].
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
///
/// # Errors
///
/// Returns [`AuthError::Service`] on HTTP client, transport, body-read, JSON
/// decode, a non-200 status, or a body without a login. The token is never
/// included in the error text: `reqwest::Error::Display` appends the request
/// URL, so the transport path strips it with [`reqwest::Error::without_url`].
async fn validate_token(endpoint: &str, token: &str) -> Result<String, AuthError> {
    let http_client = shared_http_client().map_err(|_error| {
        AuthError::Service(
            "could not create the GitHub HTTP client. Run `mediapm auth login github`.".to_owned(),
        )
    })?;
    let response = send_gated(http_client, http_client.get(endpoint).bearer_auth(token))
        .await
        .map_err(|error| {
            let _error = error.without_url();
            AuthError::Service(
                "the GitHub request failed. Run `mediapm auth login github`.".to_owned(),
            )
        })?;
    let status = response.status();
    let payload = response.text().await.map_err(|_error| {
        AuthError::Service(
            "could not read the GitHub response. Run `mediapm auth login github`.".to_owned(),
        )
    })?;
    if status != reqwest::StatusCode::OK {
        return Err(AuthError::Service(format!(
            "GitHub rejected the token (HTTP {status}). Run `mediapm auth login github`."
        )));
    }
    let decoded = serde_json::from_str::<UserResponse>(&payload).map_err(|_error| {
        AuthError::Service(
            "GitHub returned an unreadable response. Run `mediapm auth login github`.".to_owned(),
        )
    })?;
    let login = decoded.login.trim();
    if login.is_empty() {
        return Err(AuthError::Service(
            "GitHub returned no account login. Run `mediapm auth login github`.".to_owned(),
        ));
    }
    Ok(login.to_owned())
}

/// Prompts for a `GitHub` token, verifies it, and stores it with its account.
///
/// `--offline` stores the token without verification, so the account login is
/// left empty until the next online login.
///
/// # Errors
///
/// Returns [`AuthError`] when the prompt, verification, load, or save fails.
pub async fn login(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
) -> Result<AuthOutcome, AuthError> {
    login_with_endpoint(auth_file, prompt, offline, DEFAULT_GITHUB_API_ENDPOINT).await
}

/// Same as [`login`] against an explicit user endpoint for hermetic callers.
///
/// # Errors
///
/// Returns [`AuthError`] when the prompt, verification, load, or save fails.
async fn login_with_endpoint(
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
    offline: bool,
    endpoint: &str,
) -> Result<AuthOutcome, AuthError> {
    let mut auth = load_auth_file(auth_file)?.unwrap_or_default();
    if let Some(stored) = auth.services.github.as_ref()
        && !stored.token.trim().is_empty()
        && !stored.login.trim().is_empty()
    {
        return Err(super::service::already_logged_in_error(
            "GitHub",
            Some(&stored.login),
            "mediapm auth logout github",
        ));
    }
    prompt.write_notice(GITHUB_LOGIN_HELP)?;
    let token = prompt.read_secret("GitHub personal access token: ")?;
    let login = if offline { String::new() } else { validate_token(endpoint, &token).await? };
    let account = (!login.trim().is_empty()).then(|| login.clone());
    auth.services.github = Some(GitHubCredential { token, login });
    save_auth_file(auth_file, &auth)?;
    Ok(AuthOutcome::state(
        AuthServiceId::GitHub,
        super::service::AuthSessionState::LoggedIn,
        account.as_deref(),
    ))
}

/// Reads the stored `GitHub` credential, if any.
///
/// The caller decides whether the token is used; this never prints it.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read or decoded.
pub fn credentials(auth_file: &Path) -> Result<Option<GitHubCredential>, AuthError> {
    Ok(load_auth_file(auth_file)?.and_then(|auth| auth.services.github))
}

/// Reports whether the auth file holds a `GitHub` token, without printing it.
///
/// # Errors
///
/// Returns [`AuthError`] when the auth file cannot be read or decoded.
pub fn status(auth_file: &Path) -> Result<AuthOutcome, AuthError> {
    let stored = load_auth_file(auth_file)?.and_then(|auth| auth.services.github);
    let entry = match stored {
        Some(credential) if credential.login.trim().is_empty() => AuthReportEntry {
            service: AuthServiceId::GitHub,
            state: super::service::AuthSessionState::LoggedIn,
            account: None,
        },
        Some(credential) => AuthReportEntry {
            service: AuthServiceId::GitHub,
            state: super::service::AuthSessionState::LoggedIn,
            account: Some(credential.login),
        },
        None => AuthReportEntry {
            service: AuthServiceId::GitHub,
            state: super::service::AuthSessionState::LoggedOut,
            account: None,
        },
    };
    Ok(AuthOutcome::Report(AuthReport { entries: vec![entry] }))
}

/// Removes the stored `GitHub` token. There is no remote revocation step; the
/// logout notice points the user to the page where the token itself is managed.
///
/// # Errors
///
/// Returns [`AuthError`] when the prompt, auth file read, decode, or save fails.
pub fn logout(auth_file: &Path, prompt: &dyn SecretPrompt) -> Result<AuthOutcome, AuthError> {
    let stored = load_auth_file(auth_file)?.and_then(|auth| auth.services.github);
    if stored.is_none() {
        return Err(super::service::already_logged_out_error(
            "GitHub",
            "mediapm auth login github",
        ));
    }
    prompt.write_notice(GITHUB_LOGOUT_HELP)?;
    remove_service(auth_file, AuthServiceId::GitHub.as_str())?;
    Ok(AuthOutcome::state(AuthServiceId::GitHub, super::service::AuthSessionState::LoggedOut, None))
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::auth::store::{AcoustIdCredential, AuthFile, AuthServices};

    /// Starts a mock user endpoint answering every request with `body`.
    async fn user_endpoint(status: u16, body: &str) -> wiremock::MockServer {
        use wiremock::matchers::any;
        use wiremock::{Mock, ResponseTemplate};

        let server = wiremock::MockServer::start().await;
        Mock::given(any())
            .respond_with(
                ResponseTemplate::new(status).set_body_raw(body.to_owned(), "application/json"),
            )
            .mount(&server)
            .await;
        server
    }

    #[tokio::test]
    async fn login_stores_the_account_name() {
        use wiremock::matchers::{header, method};

        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(method("GET"))
            .and(header("authorization", "Bearer good-token"))
            .respond_with(
                wiremock::ResponseTemplate::new(200)
                    .set_body_raw(r#"{"login":"octocat","id":1}"#, "application/json"),
            )
            .mount(&server)
            .await;

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec!["good-token".to_owned()]);

        let outcome = login_with_endpoint(&auth_file, &prompt, false, &server.uri())
            .await
            .expect("login stores the account");
        assert_eq!(outcome.render_plain(), "\u{2713} GitHub: logged in as octocat");

        let stored = load_auth_file(&auth_file).expect("load").expect("auth file");
        let credential = stored.services.github.expect("stored credential");
        assert_eq!(credential.token, "good-token");
        assert_eq!(credential.login, "octocat");
    }

    #[tokio::test]
    async fn a_rejected_token_stores_nothing() {
        const TOKEN: &str = "rejected-token-that-must-not-leak";
        let server = user_endpoint(401, r#"{"message":"Bad credentials"}"#).await;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec![TOKEN.to_owned()]);

        let error = login_with_endpoint(&auth_file, &prompt, false, &server.uri())
            .await
            .expect_err("a rejected token must fail");
        let message = error.to_string();
        assert!(message.contains("HTTP 401"), "{message}");
        assert!(!message.contains(TOKEN), "the token leaked into the error: {message}");
        assert!(!auth_file.exists(), "a failed verification must not create an auth file");
    }

    #[tokio::test]
    async fn a_body_without_a_login_stores_nothing() {
        let server = user_endpoint(200, r#"{"message":"not an account"}"#).await;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec!["token".to_owned()]);

        let error = login_with_endpoint(&auth_file, &prompt, false, &server.uri())
            .await
            .expect_err("a body without a login must fail");
        assert!(error.to_string().contains("unreadable response"), "{error}");
        assert!(!auth_file.exists());
    }

    #[tokio::test]
    async fn an_empty_login_is_refused() {
        let server = user_endpoint(200, r#"{"login":"  "}"#).await;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec!["token".to_owned()]);

        let error = login_with_endpoint(&auth_file, &prompt, false, &server.uri())
            .await
            .expect_err("an empty login must fail");
        assert!(error.to_string().contains("no account login"), "{error}");
        assert!(!auth_file.exists());
    }

    #[tokio::test]
    async fn offline_login_stores_the_token_without_an_account() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(vec!["offline-token".to_owned()]);

        let outcome = login_with_endpoint(&auth_file, &prompt, true, "http://127.0.0.1:1")
            .await
            .expect("offline login");
        assert_eq!(outcome.render_plain(), "\u{2713} GitHub: logged in");

        let stored = load_auth_file(&auth_file).expect("load").expect("auth file");
        let credential = stored.services.github.expect("stored credential");
        assert_eq!(credential.token, "offline-token");
        assert_eq!(credential.login, "", "offline login cannot read the account name");
    }

    #[tokio::test]
    async fn status_names_the_account_and_never_the_token() {
        const TOKEN: &str = "status-token-that-must-not-leak";
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        assert_eq!(
            status(&auth_file).expect("status").render_plain(),
            "\u{2013} GitHub: not logged in"
        );

        save_auth_file(
            &auth_file,
            &AuthFile {
                services: AuthServices {
                    github: Some(GitHubCredential {
                        token: TOKEN.to_owned(),
                        login: "octocat".to_owned(),
                    }),
                    ..AuthServices::default()
                },
                ..AuthFile::default()
            },
        )
        .expect("seed");

        let outcome = status(&auth_file).expect("status");
        assert_eq!(outcome.render_plain(), "\u{2713} GitHub: logged in as octocat");
        assert!(!outcome.render_plain().contains(TOKEN));
        assert!(!format!("{outcome:?}").contains(TOKEN));

        let stored = load_auth_file(&auth_file).expect("load").expect("auth file");
        assert!(!format!("{stored:?}").contains(TOKEN), "Debug leaked the token");
    }

    #[test]
    fn an_offline_login_reports_logged_in_without_an_account() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        save_auth_file(
            &auth_file,
            &AuthFile {
                services: AuthServices {
                    github: Some(GitHubCredential {
                        token: "token".to_owned(),
                        login: String::new(),
                    }),
                    ..AuthServices::default()
                },
                ..AuthFile::default()
            },
        )
        .expect("seed");

        assert_eq!(
            status(&auth_file).expect("status").render_plain(),
            "\u{2713} GitHub: logged in"
        );
    }

    #[test]
    fn logout_clears_only_github() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        save_auth_file(
            &auth_file,
            &AuthFile {
                services: AuthServices {
                    acoustid: Some(AcoustIdCredential {
                        api_key: "acoustid-key".to_owned(),
                        user_api_key: "acoustid-user-key".to_owned(),
                    }),
                    github: Some(GitHubCredential {
                        token: "github-token".to_owned(),
                        login: "octocat".to_owned(),
                    }),
                    ..AuthServices::default()
                },
                ..AuthFile::default()
            },
        )
        .expect("seed");

        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());
        let outcome = logout(&auth_file, &prompt).expect("logout");
        assert_eq!(outcome.render_plain(), "\u{2713} GitHub: not logged in");

        let stored = load_auth_file(&auth_file).expect("load").expect("auth file");
        assert!(stored.services.github.is_none());
        assert_eq!(stored.services.acoustid.expect("acoustid survives").api_key, "acoustid-key");
    }

    #[tokio::test]
    async fn a_second_login_is_refused_while_a_verified_account_is_stored() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        save_auth_file(
            &auth_file,
            &AuthFile {
                services: AuthServices {
                    github: Some(GitHubCredential {
                        token: "token".to_owned(),
                        login: "octocat".to_owned(),
                    }),
                    ..AuthServices::default()
                },
                ..AuthFile::default()
            },
        )
        .expect("seed");

        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());
        let error = login_with_endpoint(&auth_file, &prompt, true, "http://127.0.0.1:1")
            .await
            .expect_err("a stored account must refuse a second login");
        assert!(error.to_string().contains("already logged in to GitHub as octocat"), "{error}");
        assert!(error.to_string().contains("mediapm auth logout github"), "{error}");
    }

    #[test]
    fn logout_refuses_when_nothing_is_stored() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = crate::auth::prompt::FixedPrompt::new(Vec::new());

        let error = logout(&auth_file, &prompt).expect_err("nothing to log out of");
        assert!(error.to_string().contains("already logged out"), "{error}");
        assert!(error.to_string().contains("mediapm auth login github"), "{error}");
    }

    #[test]
    fn credentials_read_the_stored_token_and_refuse_a_malformed_file() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        assert_eq!(credentials(&auth_file).expect("an absent file reads as none"), None);

        save_auth_file(
            &auth_file,
            &AuthFile {
                services: AuthServices {
                    github: Some(GitHubCredential {
                        token: "stored-token".to_owned(),
                        login: "octocat".to_owned(),
                    }),
                    ..AuthServices::default()
                },
                ..AuthFile::default()
            },
        )
        .expect("seed");
        let stored = credentials(&auth_file).expect("read").expect("present");
        assert_eq!(stored.token, "stored-token");

        std::fs::write(&auth_file, b"{not json").expect("seed malformed file");
        assert!(
            credentials(&auth_file).is_err(),
            "a malformed auth file must fail loudly, never read as an anonymous request"
        );
    }

    #[test]
    fn the_default_endpoint_is_the_user_api() {
        assert_eq!(DEFAULT_GITHUB_API_ENDPOINT, "https://api.github.com/user");
        assert!(GITHUB_LOGIN_HELP.contains(GITHUB_TOKEN_URL));
        assert!(GITHUB_LOGOUT_HELP.contains(GITHUB_TOKEN_URL));
    }

    #[test]
    fn the_token_page_is_the_fine_grained_one() {
        assert_eq!(GITHUB_TOKEN_URL, "https://github.com/settings/personal-access-tokens");
    }
}

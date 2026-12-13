//! The stored `GitHub` credential reaching the provider's API requests.
//!
//! The provider resolves release metadata through the GitHub REST API, and an
//! unauthenticated caller shares a much smaller rate limit than a token
//! holder. These tests pin the two halves of that contract: a request made
//! with a token carries it as a bearer credential, and a request made without
//! one stays anonymous. The resolve-level test proves the token reaches every
//! request of a resolve, not only the first.

use super::*;
use crate::example_isolation::lock_process_env;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// The token a test stores and expects on the wire.
const TOKEN: &str = "stored-github-token";

/// A request made with a token carries it as a bearer credential.
#[tokio::test]
async fn github_api_get_sends_the_stored_token_as_a_bearer_header() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(header("authorization", format!("Bearer {TOKEN}")))
        .respond_with(ResponseTemplate::new(200).set_body_string("release"))
        .mount(&server)
        .await;

    let url = format!("{}/repos/yt-dlp/yt-dlp/releases/latest", server.uri());
    let auth = GitHubAuth::new(TOKEN);
    let body = github_api_get(&reqwest::Client::new(), &url, Some(&auth))
        .await
        .expect("an authenticated request succeeds");
    assert_eq!(body, b"release");
}

/// Without a credential the request stays anonymous.
#[tokio::test]
async fn github_api_get_sends_no_authorization_without_a_token() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string("release"))
        .mount(&server)
        .await;

    let url = format!("{}/repos/yt-dlp/yt-dlp/releases/latest", server.uri());
    github_api_get(&reqwest::Client::new(), &url, None)
        .await
        .expect("an anonymous request succeeds");

    let requests = server.received_requests().await.expect("recorded requests");
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0].headers.get(reqwest::header::AUTHORIZATION).is_none(),
        "an anonymous request must carry no Authorization header"
    );
}

/// A credential stored in the auth file reaches the request, so the wire
/// header is proven from storage rather than from a literal token.
#[tokio::test]
async fn a_stored_credential_authenticates_the_request() {
    let dir = mediapm_utils::temp::output_dir().expect("temp dir");
    let auth_file = dir.path().join("auth.json");
    crate::auth::store::save_auth_file(
        &auth_file,
        &crate::auth::store::AuthFile {
            services: crate::auth::store::AuthServices {
                github: Some(crate::auth::store::GitHubCredential {
                    token: TOKEN.to_owned(),
                    login: "octocat".to_owned(),
                }),
                ..crate::auth::store::AuthServices::default()
            },
            ..crate::auth::store::AuthFile::default()
        },
    )
    .expect("seed auth file");
    let token = crate::auth::github::credentials(&auth_file).expect("read").expect("present").token;

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(header("authorization", format!("Bearer {TOKEN}")))
        .respond_with(ResponseTemplate::new(200).set_body_string("release"))
        .mount(&server)
        .await;

    let url = format!("{}/repos/yt-dlp/yt-dlp/releases/latest", server.uri());
    let auth = GitHubAuth::new(&token);
    github_api_get(&reqwest::Client::new(), &url, Some(&auth))
        .await
        .expect("the stored credential authenticates the request");
}

/// Every request of a resolve carries the token, including the tag-ref
/// dereference that follows the release lookup.
#[tokio::test]
async fn resolve_latest_github_tag_authenticates_every_request() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/repos/yt-dlp/yt-dlp/releases/latest"))
        .and(header("authorization", format!("Bearer {TOKEN}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "tag_name": "2025.07.15",
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/yt-dlp/yt-dlp/git/refs/tags/2025.07.15"))
        .and(header("authorization", format!("Bearer {TOKEN}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "object": { "type": "commit", "sha": "commit-sha" },
        })))
        .mount(&server)
        .await;

    let env_lock = lock_process_env();
    // SAFETY: the env lock scopes this process-global seam to this test.
    unsafe {
        std::env::set_var(GITHUB_API_BASE_ENV, server.uri());
    }
    let auth = GitHubAuth::new(TOKEN);
    let resolved = resolve_latest_github_tag("yt-dlp", "yt-dlp", None, Some(&auth)).await;
    // SAFETY: same env-lock scope as the set above.
    unsafe {
        std::env::remove_var(GITHUB_API_BASE_ENV);
    }
    drop(env_lock);

    let (tag, hash, cached) = resolved.expect("an authenticated resolve succeeds");
    assert_eq!((tag.as_str(), hash.as_str(), cached), ("2025.07.15", "commit-sha", false));
}

/// Serves `rejected` to any request carrying the bearer token and `release`
/// to an anonymous one.
async fn rejects_only_the_token(rejected: u16) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(move |request: &wiremock::Request| {
            if request.headers.get(reqwest::header::AUTHORIZATION).is_some() {
                ResponseTemplate::new(rejected)
            } else {
                ResponseTemplate::new(200).set_body_string("release")
            }
        })
        .mount(&server)
        .await;
    server
}

/// A 401 against the stored token is recorded and the request retries
/// anonymously, so a rejected credential does not end the sync.
#[tokio::test]
async fn a_rejected_token_is_recorded_and_retried_anonymously() {
    let server = rejects_only_the_token(401).await;
    let url = format!("{}/repos/yt-dlp/yt-dlp/releases/latest", server.uri());
    let auth = GitHubAuth::new(TOKEN);

    let body = github_api_get(&reqwest::Client::new(), &url, Some(&auth))
        .await
        .expect("the anonymous retry serves the request");

    assert_eq!(body, b"release");
    assert!(auth.was_used(), "the token was sent before the rejection");
    assert_eq!(auth.rejection_warning(), Some(GITHUB_UNAUTHORIZED_WARNING));
}

/// A 403 is recorded as its own cause, not as a 401.
#[tokio::test]
async fn a_forbidden_token_is_recorded_with_its_own_cause() {
    let server = rejects_only_the_token(403).await;
    let url = format!("{}/repos/yt-dlp/yt-dlp/releases/latest", server.uri());
    let auth = GitHubAuth::new(TOKEN);

    github_api_get(&reqwest::Client::new(), &url, Some(&auth))
        .await
        .expect("the anonymous retry serves the request");

    assert_eq!(auth.rejection_warning(), Some(GITHUB_FORBIDDEN_WARNING));
}

/// A rejected token whose anonymous retry also fails still names the login
/// command: the success-path warning would be lost with the failed sync.
#[tokio::test]
async fn a_failed_anonymous_retry_still_names_the_login_command() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(|request: &wiremock::Request| {
            if request.headers.get(reqwest::header::AUTHORIZATION).is_some() {
                ResponseTemplate::new(401)
            } else {
                ResponseTemplate::new(404)
            }
        })
        .mount(&server)
        .await;
    let url = format!("{}/repos/yt-dlp/yt-dlp/releases/latest", server.uri());
    let auth = GitHubAuth::new(TOKEN);

    let error = github_api_get(&reqwest::Client::new(), &url, Some(&auth))
        .await
        .expect_err("the anonymous retry also fails");

    let message = error.to_string();
    assert!(message.contains("mediapm auth login github"), "{message}");
    assert!(!message.contains(TOKEN), "the token never reaches the message: {message}");
}

/// Without a credential a 401 stays the final answer: there is nothing to
/// downgrade from.
#[tokio::test]
async fn a_401_without_a_credential_stays_fatal() {
    let server = MockServer::start().await;
    Mock::given(method("GET")).respond_with(ResponseTemplate::new(401)).mount(&server).await;
    let url = format!("{}/repos/yt-dlp/yt-dlp/releases/latest", server.uri());

    let error = github_api_get(&reqwest::Client::new(), &url, None)
        .await
        .expect_err("an anonymous 401 cannot be retried away");

    assert!(error.to_string().contains("HTTP 401"), "{error}");
}

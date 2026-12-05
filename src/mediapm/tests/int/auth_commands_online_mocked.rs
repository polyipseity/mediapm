//! Online auth commands exercised against the local mock through the library
//! endpoint seam. The fake opener sends the authorize request itself; the
//! loopback listener, callback parser, and token endpoints stay real.

use std::cell::RefCell;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use clap::Parser;
use mediapm::auth::error::AuthError;
use mediapm::auth::musicbrainz::MusicBrainzAuthError;
use mediapm::auth::prompt::SecretPrompt;
use mediapm::auth::service::{AuthAction, AuthEndpoints, AuthOptions, AuthRuntime, AuthServiceId};
use mediapm::auth::store::{AuthFile, MusicBrainzCredential, load_auth_file, save_auth_file};
use mediapm_cli::{Cli, Command};
use mediapm_test_support::MockAuthServer;

const CLIENT_ID: &str = "mock-library-client-id";
const CLIENT_SECRET: &str = "mock-library-client-secret";
const ACOUSTID_KEY: &str = "mock-acoustid-key";
const ACOUSTID_USER_KEY: &str = "mock-acoustid-user-key";

/// Refuses to supply a secret: the auth file must carry the client credentials.
struct FailOnPrompt;

impl SecretPrompt for FailOnPrompt {
    fn write_notice(&self, _text: &str) -> Result<(), AuthError> {
        Ok(())
    }

    fn read_secret(&self, _label: &'static str) -> Result<String, AuthError> {
        Err(AuthError::EmptySecret)
    }
}

#[tokio::test]
async fn mocked_online_musicbrainz_login_uses_loopback_and_rotates_tokens() {
    let mock = MockAuthServer::start().await.with_client_credentials(CLIENT_ID, CLIENT_SECRET);
    let runtime = AuthRuntime::with_endpoints(AuthEndpoints {
        musicbrainz_base: mock.musicbrainz_base_url(),
        acoustid_base: mock.acoustid_base_url(),
        callback_port: Some(0),
    });

    let dir = mediapm_utils::temp::output_dir().expect("temp dir");
    let auth_file = dir.path().join("auth.json");
    let mut auth = AuthFile::default();
    auth.services.musicbrainz = Some(MusicBrainzCredential {
        client_id: CLIENT_ID.to_owned(),
        client_secret: CLIENT_SECRET.to_owned(),
        session: None,
    });
    save_auth_file(&auth_file, &auth).expect("seed client credentials");

    let browser_thread: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> =
        Arc::new(Mutex::new(None));
    let thread_slot = Arc::clone(&browser_thread);
    let outcome = runtime
        .login_musicbrainz_with_fake_browser(
            &auth_file,
            &FailOnPrompt,
            false,
            mediapm::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            move |url| {
                let url = url.to_owned();
                let handle = std::thread::spawn(move || {
                    let client = reqwest::blocking::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(5))
                        .build()
                        .expect("local redirect client");
                    let _ = client.get(url).send();
                });
                *thread_slot.lock().expect("browser handle slot") = Some(handle);
                Ok(())
            },
        )
        .await
        .expect("mocked login");
    let handle = browser_thread.lock().expect("browser handle slot").take().expect("opener ran");
    handle.join().expect("fake browser thread");

    assert!(outcome.render_plain().contains("logged in"), "login outcome must report success");
    assert!(mock.saw_pkce_challenge(), "authorize must carry a PKCE challenge");
    assert!(mock.saw_loopback_redirect(), "authorize must redirect to the loopback listener");
    assert_eq!(mock.issued_token_count(), 1, "login exchanges one authorization code");

    let stored = load_auth_file(&auth_file).expect("load auth file").expect("auth file");
    let first_refresh = stored
        .services
        .musicbrainz
        .expect("stored record")
        .session
        .expect("stored session")
        .token
        .refresh_token
        .expect("issued refresh token");
    assert!(
        first_refresh == mock.latest_refresh_token(),
        "stored refresh token must match the one the mock issued"
    );

    let mut auth = load_auth_file(&auth_file).expect("load auth file").expect("auth file");
    auth.services
        .musicbrainz
        .as_mut()
        .expect("stored record")
        .session
        .as_mut()
        .expect("stored session")
        .token
        .expires_at_unix = 0;
    save_auth_file(&auth_file, &auth).expect("expire stored token");

    let access_token = runtime.ensure_musicbrainz_access_token(&auth_file).await.expect("refresh");
    assert!(!access_token.is_empty(), "refresh must return an access token");
    assert_eq!(mock.issued_token_count(), 2, "refresh uses the token endpoint once");

    let stored = load_auth_file(&auth_file).expect("load auth file").expect("auth file");
    let next_refresh = stored
        .services
        .musicbrainz
        .expect("stored record")
        .session
        .expect("refreshed session")
        .token
        .refresh_token
        .expect("rotated refresh token");
    assert!(next_refresh != first_refresh, "refresh must replace the refresh token");
    assert!(
        next_refresh == mock.latest_refresh_token(),
        "stored refresh token must match the rotated token"
    );
}

/// Maps a parsed CLI command to the API call the dispatch would make.
fn parse_auth(args: &[&str]) -> (AuthServiceId, AuthAction, bool) {
    let cli = Cli::try_parse_from(args).expect("valid auth CLI invocation");
    let Command::Auth { offline, command } = cli.command else {
        panic!("expected an auth command");
    };
    let (service, action) = mediapm::auth::cli::command_targets(&command)[0];
    (service, action, offline)
}

/// Endpoints whose socket is closed, so any request from a local-only action fails.
fn unreachable_endpoints() -> AuthEndpoints {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bound socket");
    let address = listener.local_addr().expect("bound address");
    drop(listener);
    let mut base = reqwest::Url::parse(&format!("http://{address}")).expect("loopback URL");
    let mut acoustid_base = base.clone();
    acoustid_base.set_path("/v2/lookup");
    base.set_path("");
    AuthEndpoints { musicbrainz_base: base, acoustid_base, callback_port: Some(0) }
}

/// Replaces the browser launch and keeps its thread for an explicit join.
#[derive(Default)]
struct FakeBrowser {
    thread: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
}

impl FakeBrowser {
    fn opener(&self) -> impl FnOnce(&str) -> Result<(), MusicBrainzAuthError> + '_ {
        let slot = Arc::clone(&self.thread);
        move |url| {
            let url = url.to_owned();
            let handle = std::thread::spawn(move || {
                let client = reqwest::blocking::Client::builder()
                    .redirect(reqwest::redirect::Policy::limited(5))
                    .build()
                    .expect("local redirect client");
                let _ = client.get(url).send();
            });
            *slot.lock().expect("browser handle slot") = Some(handle);
            Ok(())
        }
    }

    fn join(&self) {
        let handle = self.thread.lock().expect("browser handle slot").take().expect("opener ran");
        handle.join().expect("fake browser thread");
    }
}

/// Fails if an action that should not launch a browser reaches the opener.
fn no_browser(_url: &str) -> Result<(), MusicBrainzAuthError> {
    panic!("unexpected browser launch");
}

/// Feeds the two `AcoustID` keys to the login prompt without a terminal.
struct QueuePrompt {
    secrets: RefCell<Vec<String>>,
}

impl QueuePrompt {
    fn new(application_key: String, user_key: String) -> Self {
        Self { secrets: RefCell::new(vec![application_key, user_key]) }
    }
}

impl SecretPrompt for QueuePrompt {
    fn write_notice(&self, _text: &str) -> Result<(), AuthError> {
        Ok(())
    }

    fn read_secret(&self, _label: &'static str) -> Result<String, AuthError> {
        let secret = self.secrets.borrow_mut().remove(0);
        let trimmed = secret.trim();
        if trimmed.is_empty() {
            return Err(AuthError::EmptySecret);
        }
        Ok(trimmed.to_owned())
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "integration flow test covers login/status/logout against mock in one sequence"
)]
async fn mocked_online_musicbrainz_cli_login_status_logout_use_the_mock() {
    let mock = MockAuthServer::start().await.with_client_credentials(CLIENT_ID, CLIENT_SECRET);
    let endpoints = AuthRuntime::with_endpoints(AuthEndpoints {
        musicbrainz_base: mock.musicbrainz_base_url(),
        acoustid_base: mock.acoustid_base_url(),
        callback_port: Some(0),
    });

    let dir = mediapm_utils::temp::output_dir().expect("temp dir");
    let auth_file = dir.path().join("auth.json");
    let mut auth = AuthFile::default();
    auth.services.musicbrainz = Some(MusicBrainzCredential {
        client_id: CLIENT_ID.to_owned(),
        client_secret: CLIENT_SECRET.to_owned(),
        session: None,
    });
    save_auth_file(&auth_file, &auth).expect("seed client credentials");
    let runtime = AuthRuntime { auth_file: &auth_file, prompt: &FailOnPrompt };

    let (service, action, offline) = parse_auth(&["mediapm", "auth", "login", "musicbrainz"]);
    let browser = FakeBrowser::default();
    let login = endpoints
        .run(
            service,
            action,
            AuthOptions {
                offline,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    mediapm::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &runtime,
            browser.opener(),
        )
        .await
        .expect("CLI login");
    browser.join();
    assert!(login.render_plain().contains("logged in"), "login must report success");
    assert!(
        login.render_plain().contains("mock-user"),
        "login must report the identity from the mock userinfo endpoint: {}",
        login.render_plain()
    );
    assert!(mock.saw_pkce_challenge(), "authorize must carry a PKCE challenge");
    assert!(mock.saw_loopback_redirect(), "authorize must use the loopback listener");
    assert_eq!(mock.issued_token_count(), 1, "login exchanges one authorization code");

    let (service, action, offline) = parse_auth(&["mediapm", "auth", "status", "musicbrainz"]);
    let status = endpoints
        .run(
            service,
            action,
            AuthOptions {
                offline,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    mediapm::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &runtime,
            no_browser,
        )
        .await
        .expect("status against the mock endpoint");
    assert!(
        status.render_plain().contains("mock-user"),
        "status must report the cached identity: {}",
        status.render_plain()
    );
    assert_eq!(
        mock.userinfo_request_count(),
        1,
        "a fresh cached identity must not trigger another userinfo request"
    );
    assert_eq!(mock.issued_token_count(), 1, "status must not call the token endpoint");

    let closed = AuthRuntime::with_endpoints(unreachable_endpoints());
    let status = closed
        .run(
            service,
            action,
            AuthOptions {
                offline,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    mediapm::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &runtime,
            no_browser,
        )
        .await
        .expect("status must still work when the refresh endpoint is unreachable");
    assert!(
        status.render_plain().contains("logged in"),
        "a failed refresh must not make status fail: {}",
        status.render_plain()
    );
    assert_eq!(mock.issued_token_count(), 1, "status must not call the token endpoint");

    let (service, action, offline) = parse_auth(&["mediapm", "auth", "logout", "musicbrainz"]);
    let logout = endpoints
        .run(
            service,
            action,
            AuthOptions {
                offline,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    mediapm::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &runtime,
            no_browser,
        )
        .await
        .expect("CLI logout");
    assert!(logout.render_plain().contains("revoked"), "logout must report revocation");
    let stored = load_auth_file(&auth_file).expect("load auth file").expect("auth file");
    assert!(stored.services.musicbrainz.is_none(), "logout must remove the local record");
}

#[tokio::test]
async fn mocked_online_acoustid_cli_login_status_logout_keep_logout_local() {
    let mock = MockAuthServer::start().await;
    let endpoints = AuthRuntime::with_endpoints(AuthEndpoints {
        musicbrainz_base: mock.musicbrainz_base_url(),
        acoustid_base: mock.acoustid_base_url(),
        callback_port: Some(0),
    });

    let dir = mediapm_utils::temp::output_dir().expect("temp dir");
    let auth_file = dir.path().join("auth.json");
    let prompt = QueuePrompt::new(ACOUSTID_KEY.to_owned(), ACOUSTID_USER_KEY.to_owned());
    let runtime = AuthRuntime { auth_file: &auth_file, prompt: &prompt };

    let (service, action, offline) = parse_auth(&["mediapm", "auth", "login", "acoustid"]);
    let login = endpoints
        .run(
            service,
            action,
            AuthOptions {
                offline,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    mediapm::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &runtime,
            no_browser,
        )
        .await
        .expect("CLI login");
    assert!(login.render_plain().contains("validated"), "login must report a validated key");
    assert_eq!(mock.acoustid_probe_count(), 1, "login probes the key once");
    let stored = load_auth_file(&auth_file).expect("load auth file").expect("auth file");
    let credential = stored.services.acoustid.expect("stored credential");
    assert_eq!(credential.api_key, ACOUSTID_KEY, "login must store the application key");
    assert_eq!(credential.user_api_key, ACOUSTID_USER_KEY, "login must store the user key");

    let (service, action, offline) = parse_auth(&["mediapm", "auth", "status", "acoustid"]);
    let closed = AuthRuntime::with_endpoints(unreachable_endpoints());
    let status = closed
        .run(
            service,
            action,
            AuthOptions {
                offline,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    mediapm::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &runtime,
            no_browser,
        )
        .await
        .expect("status must work without reaching the endpoint");
    assert_eq!(status.render_plain(), "\u{2713} AcoustID: logged in");
    assert_eq!(mock.acoustid_probe_count(), 1, "status must not probe the key");

    let (service, action, offline) = parse_auth(&["mediapm", "auth", "logout", "acoustid"]);
    let logout = endpoints
        .run(
            service,
            action,
            AuthOptions {
                offline,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    mediapm::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &runtime,
            no_browser,
        )
        .await
        .expect("CLI logout");
    assert!(
        logout.render_plain().contains("https://acoustid.org/api-key"),
        "logout must direct the user to the API-key page"
    );
    assert_eq!(mock.acoustid_probe_count(), 1, "logout must not call the service");
    let stored = load_auth_file(&auth_file).expect("load auth file").expect("auth file");
    assert!(stored.services.acoustid.is_none(), "logout must remove the local key");
}

struct RestoreEnv(Option<std::ffi::OsString>);

impl Drop for RestoreEnv {
    fn drop(&mut self) {
        // SAFETY: this test holds the process env lock while restoring the
        // previous value.
        unsafe {
            match &self.0 {
                Some(value) => {
                    std::env::set_var(
                        mediapm::auth::musicbrainz::MUSICBRAINZ_CALLBACK_PORT_ENV,
                        value,
                    );
                }
                None => {
                    std::env::remove_var(mediapm::auth::musicbrainz::MUSICBRAINZ_CALLBACK_PORT_ENV);
                }
            }
        }
    }
}

#[tokio::test]
async fn cli_login_dispatches_the_callback_port_flag_and_the_env_var() {
    async fn assert_callback_port(
        mock: &MockAuthServer,
        endpoints: AuthEndpoints,
        args: &[&str],
        expected_port: u16,
    ) {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let mut auth = AuthFile::default();
        auth.services.musicbrainz = Some(MusicBrainzCredential {
            client_id: CLIENT_ID.to_owned(),
            client_secret: CLIENT_SECRET.to_owned(),
            session: None,
        });
        save_auth_file(&auth_file, &auth).expect("seed client credentials");
        let runtime = AuthRuntime { auth_file: &auth_file, prompt: &FailOnPrompt };
        let cli = Cli::try_parse_from(args).expect("valid auth CLI invocation");
        let Command::Auth { offline, command } = cli.command else {
            panic!("expected an auth command");
        };
        let (service, action) = mediapm::auth::cli::command_targets(&command)[0];
        let callback_port = match &command {
            mediapm_cli::AuthCommand::Login { callback_port, .. } => *callback_port,
            _ => panic!("expected a login command"),
        };
        let endpoints = AuthRuntime::with_endpoints(endpoints);
        let browser = FakeBrowser::default();
        endpoints
            .run(
                service,
                action,
                AuthOptions {
                    offline,
                    auto_refresh: true,
                    identity_cache_ttl_seconds:
                        mediapm::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                    callback_port,
                },
                &runtime,
                browser.opener(),
            )
            .await
            .expect("mocked login");
        browser.join();
        let redirect_uri = mock
            .last_authorize_redirect_uri()
            .expect("the authorize request must record a redirect URI");
        let redirect = reqwest::Url::parse(&redirect_uri).expect("redirect URI parses");
        assert_eq!(
            redirect.port(),
            Some(expected_port),
            "the authorize request must carry the requested callback port: {redirect_uri}"
        );
    }

    let flag_port = {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();
        drop(listener);
        port
    };
    let flag_port_arg = flag_port.to_string();
    let flag_mock = MockAuthServer::start().await.with_client_credentials(CLIENT_ID, CLIENT_SECRET);
    assert_callback_port(
        &flag_mock,
        AuthEndpoints {
            musicbrainz_base: flag_mock.musicbrainz_base_url(),
            acoustid_base: flag_mock.acoustid_base_url(),
            callback_port: None,
        },
        &["mediapm", "auth", "login", "musicbrainz", "--callback-port", &flag_port_arg],
        flag_port,
    )
    .await;

    let env_port = {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();
        drop(listener);
        port
    };
    let _env_lock = mediapm::example_isolation::lock_process_env();
    let previous = std::env::var_os(mediapm::auth::musicbrainz::MUSICBRAINZ_CALLBACK_PORT_ENV);
    // SAFETY: this test holds the process env lock, so no other test observes
    // a half-updated process environment.
    unsafe {
        std::env::set_var(
            mediapm::auth::musicbrainz::MUSICBRAINZ_CALLBACK_PORT_ENV,
            env_port.to_string(),
        );
    }
    let _restore = RestoreEnv(previous);
    let env_mock = MockAuthServer::start().await.with_client_credentials(CLIENT_ID, CLIENT_SECRET);
    assert_callback_port(
        &env_mock,
        AuthEndpoints {
            musicbrainz_base: env_mock.musicbrainz_base_url(),
            acoustid_base: env_mock.acoustid_base_url(),
            callback_port: None,
        },
        &["mediapm", "auth", "login", "musicbrainz"],
        env_port,
    )
    .await;
}

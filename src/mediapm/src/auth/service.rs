//! Auth command dispatch over every supported service.
//!
//! Every CLI action maps to exactly one pair of service and action through
//! [`run_auth_action`], which calls the matching `musicbrainz`, `acoustid`, or
//! `github` service function. All nine pairs (three services times three
//! actions) are explicit; there is no fallback.
//!
//! [`crate::auth::acoustid`] describes the two keys the `AcoustID` actions
//! prompt for and where the application key is registered.

use std::path::Path;

use console::style;
use mediapm_utils::report::StatusIcon;
use reqwest::Url;

use super::error::AuthError;
use super::musicbrainz::MusicBrainzAuthError;
use super::prompt::SecretPrompt;

/// Service whose credentials an auth command acts on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthServiceId {
    /// `MusicBrainz` OAuth credentials.
    MusicBrainz,
    /// `AcoustID` API key.
    AcoustId,
    /// `GitHub` personal access token.
    GitHub,
}

impl AuthServiceId {
    /// Returns the wire key understood by the versioned auth file store.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MusicBrainz => "musicbrainz",
            Self::AcoustId => "acoustid",
            Self::GitHub => "github",
        }
    }

    /// Returns the human-facing service label used in status output.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::MusicBrainz => "MusicBrainz",
            Self::AcoustId => "AcoustID",
            Self::GitHub => "GitHub",
        }
    }
}

/// Action to perform for one auth service.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthAction {
    /// Store credentials, prompting for any missing secret.
    Login,
    /// Report credential state without printing secrets.
    Status,
    /// Remove the stored credentials.
    Logout,
}

/// Options shared by every auth action.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuthOptions {
    /// Skip remote validation or revocation for this action.
    pub offline: bool,
    /// Refresh an expired access token before a credential-using action.
    pub auto_refresh: bool,
    /// Identity-cache TTL in seconds for services that cache identity.
    pub identity_cache_ttl_seconds: u64,
    /// Loopback callback port for the `MusicBrainz` browser flow.
    ///
    /// `None` means use the env/default resolution. Rejected for `AcoustID`
    /// and `GitHub`.
    pub callback_port: Option<u16>,
}

impl Default for AuthOptions {
    fn default() -> Self {
        Self {
            offline: false,
            auto_refresh: true,
            identity_cache_ttl_seconds:
                crate::config::defaults::default_auth_identity_cache_ttl_seconds(),
            callback_port: None,
        }
    }
}

/// Paths and injected seams an auth action needs.
pub struct AuthRuntime<'a> {
    /// Effective path of the unified `auth.json`.
    pub auth_file: &'a Path,
    /// Source of secrets supplied through hidden prompts.
    pub prompt: &'a dyn SecretPrompt,
}

/// Library/test-only endpoint overrides for auth actions.
///
/// Production callers use the real service endpoints; only tests pass a local
/// mock here. There is no CLI flag, config field, or environment variable for
/// these addresses.
#[derive(Clone, Debug)]
pub struct AuthEndpoints {
    /// `MusicBrainz` OAuth base URL, without the `/oauth2/...` suffix.
    pub musicbrainz_base: Url,
    /// Full `AcoustID` lookup endpoint used by the key probe.
    pub acoustid_base: Url,
    /// Callback port for test logins; `None` uses the fixed production port,
    /// while `Some(0)` asks the OS for an ephemeral loopback port.
    pub callback_port: Option<u16>,
}

/// Endpoint overrides returned by [`AuthRuntime::with_endpoints`].
///
/// The opener passed to [`Self::login_musicbrainz_with_fake_browser`] replaces
/// the browser launch; the loopback listener and HTTP exchanges are unchanged.
pub struct AuthEndpointOverrides {
    endpoints: AuthEndpoints,
}

impl AuthRuntime<'_> {
    /// Returns test-only auth actions bound to local endpoint overrides.
    #[must_use]
    pub fn with_endpoints(endpoints: AuthEndpoints) -> AuthEndpointOverrides {
        AuthEndpointOverrides { endpoints }
    }
}

impl AuthEndpointOverrides {
    /// Logs in to `MusicBrainz` with an injected opener instead of a browser.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError`] when prompting, storage, or the OAuth flow fails.
    pub async fn login_musicbrainz_with_fake_browser<F>(
        &self,
        auth_file: &Path,
        prompt: &dyn SecretPrompt,
        offline: bool,
        identity_cache_ttl_seconds: u64,
        open_browser: F,
    ) -> Result<AuthOutcome, AuthError>
    where
        F: FnOnce(&str) -> Result<(), MusicBrainzAuthError>,
    {
        super::musicbrainz::login_with_endpoints(
            auth_file,
            prompt,
            offline,
            identity_cache_ttl_seconds,
            &self.endpoints,
            open_browser,
        )
        .await
    }

    /// Returns a valid `MusicBrainz` access token, refreshing it if needed.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError`] when no token is stored or the refresh fails.
    pub async fn ensure_musicbrainz_access_token(
        &self,
        auth_file: &Path,
    ) -> Result<String, AuthError> {
        super::musicbrainz::ensure_access_token_with_endpoints(auth_file, &self.endpoints).await
    }

    /// Runs one CLI-parsed auth action through the overridden endpoints.
    ///
    /// The opener is used only by the `MusicBrainz` login action; other actions
    /// receive it but never call it.
    ///
    /// # Errors
    ///
    /// Returns the error from the selected service action, with no fallback.
    pub async fn run<F>(
        &self,
        service: AuthServiceId,
        action: AuthAction,
        options: AuthOptions,
        runtime: &AuthRuntime<'_>,
        open_browser: F,
    ) -> Result<AuthOutcome, AuthError>
    where
        F: FnOnce(&str) -> Result<(), MusicBrainzAuthError>,
    {
        let outcome = match (service, action) {
            (AuthServiceId::MusicBrainz, AuthAction::Login) => {
                // Precedence: CLI flag over endpoint override over env/default.
                let callback_port = options.callback_port.or(self.endpoints.callback_port);
                let endpoints = AuthEndpoints { callback_port, ..self.endpoints.clone() };
                super::musicbrainz::login_with_endpoints(
                    runtime.auth_file,
                    runtime.prompt,
                    options.offline,
                    options.identity_cache_ttl_seconds,
                    &endpoints,
                    open_browser,
                )
                .await?
            }
            (AuthServiceId::MusicBrainz, AuthAction::Status) => {
                super::musicbrainz::status_with_endpoints(
                    runtime.auth_file,
                    options.offline,
                    options.auto_refresh,
                    options.identity_cache_ttl_seconds,
                    &self.endpoints,
                )
                .await?
            }
            (AuthServiceId::MusicBrainz, AuthAction::Logout) => {
                super::musicbrainz::logout_with_endpoints(
                    runtime.auth_file,
                    runtime.prompt,
                    options.offline,
                    &self.endpoints,
                )
                .await?
            }
            (AuthServiceId::AcoustId, AuthAction::Login) => {
                if options.callback_port.is_some() {
                    return Err(AuthError::Service(
                        "The --callback-port flag is only supported for MusicBrainz login. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
                            .to_owned(),
                    ));
                }
                super::acoustid::login_with_endpoints(
                    runtime.auth_file,
                    runtime.prompt,
                    options.offline,
                    &self.endpoints,
                )
                .await?
            }
            (AuthServiceId::AcoustId, AuthAction::Status) => {
                super::acoustid::status(runtime.auth_file)?
            }
            (AuthServiceId::AcoustId, AuthAction::Logout) => {
                super::acoustid::logout(runtime.auth_file, runtime.prompt)?
            }
            (AuthServiceId::GitHub, AuthAction::Login) => {
                if options.callback_port.is_some() {
                    return Err(AuthError::Service(
                        "The --callback-port flag is only supported for MusicBrainz login. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
                            .to_owned(),
                    ));
                }
                super::github::login(runtime.auth_file, runtime.prompt, options.offline).await?
            }
            (AuthServiceId::GitHub, AuthAction::Status) => {
                super::github::status(runtime.auth_file)?
            }
            (AuthServiceId::GitHub, AuthAction::Logout) => {
                super::github::logout(runtime.auth_file, runtime.prompt)?
            }
        };
        Ok(outcome)
    }
}

/// Result of an auth action, safe to print verbatim.
///
/// A `Message` is one success line; a `Report` is the structured status block.
/// Neither variant may carry a secret value, so the derived `Debug` is safe.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AuthOutcome {
    /// One-line success message rendered with the success glyph.
    Message(String),
    /// Structured per-service status report.
    Report(AuthReport),
}

impl AuthOutcome {
    /// Renders the outcome as plain text with glyphs and no ANSI escapes.
    #[must_use]
    pub fn render_plain(&self) -> String {
        match self {
            Self::Message(text) => {
                if starts_with_status_glyph(text) {
                    text.clone()
                } else {
                    format!("{} {text}", StatusIcon::Success.glyph())
                }
            }
            Self::Report(report) => report.render_plain(),
        }
    }

    /// Renders the outcome with terminal styling.
    ///
    /// `console` degrades styled output when colour is disabled, so callers do
    /// not branch on colour support themselves.
    #[must_use]
    pub fn render_styled(&self) -> String {
        match self {
            Self::Message(text) => {
                if starts_with_status_glyph(text) {
                    text.clone()
                } else {
                    format!("{} {text}", StatusIcon::Success.styled_glyph())
                }
            }
            Self::Report(report) => report.render_styled(),
        }
    }
}

/// Structured status output for one or more auth services.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthReport {
    /// Per-service entries in the order they should be displayed.
    pub entries: Vec<AuthReportEntry>,
}

impl AuthReport {
    /// Renders every entry as plain text joined by newlines.
    #[must_use]
    pub fn render_plain(&self) -> String {
        self.entries.iter().map(AuthReportEntry::render_plain).collect::<Vec<_>>().join("\n")
    }

    /// Renders every entry with terminal styling joined by newlines.
    #[must_use]
    pub fn render_styled(&self) -> String {
        self.entries.iter().map(AuthReportEntry::render_styled).collect::<Vec<_>>().join("\n")
    }
}

/// Session state shown in an auth status report.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthSessionState {
    /// The stored session is usable now.
    LoggedIn,
    /// No stored session or credentials.
    LoggedOut,
    /// A stored session exists, but the access token is not confirmed usable.
    SessionStored,
    /// The refresh token is gone or was rejected; the human must log in again.
    LoginExpired,
}

/// One service's status inside an [`AuthReport`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthReportEntry {
    /// Service whose status is reported.
    pub service: AuthServiceId,
    /// Session state for the service.
    pub state: AuthSessionState,
    /// Ordered key/value details rendered on the second line.
    pub details: Vec<(&'static str, String)>,
}

impl AuthReportEntry {
    fn status_icon(&self) -> StatusIcon {
        match self.state {
            AuthSessionState::LoggedIn => StatusIcon::Success,
            AuthSessionState::LoggedOut | AuthSessionState::SessionStored => StatusIcon::NoChange,
            AuthSessionState::LoginExpired => StatusIcon::Warning,
        }
    }

    fn status_text(&self) -> &'static str {
        match self.state {
            AuthSessionState::LoggedIn => "logged in",
            AuthSessionState::LoggedOut => "not logged in",
            AuthSessionState::SessionStored => "session stored",
            AuthSessionState::LoginExpired => "login expired",
        }
    }

    fn detail_plain(&self) -> Option<String> {
        if self.details.is_empty() {
            return None;
        }
        let pairs = self
            .details
            .iter()
            .map(|(key, value)| format!("{key}: {value}"))
            .collect::<Vec<_>>()
            .join("  ");
        Some(format!("    {pairs}"))
    }

    /// Renders this entry as plain text with no ANSI escapes.
    #[must_use]
    pub fn render_plain(&self) -> String {
        let mut line = format!(
            "{} {}: {}",
            self.status_icon().glyph(),
            self.service.label(),
            self.status_text()
        );
        if let Some(details) = self.detail_plain() {
            line.push('\n');
            line.push_str(&details);
        }
        line
    }

    /// Renders this entry with terminal styling.
    #[must_use]
    pub fn render_styled(&self) -> String {
        let mut line = format!(
            "{} {}: {}",
            self.status_icon().styled_glyph(),
            style(self.service.label()).bold(),
            self.status_text()
        );
        if !self.details.is_empty() {
            let pairs = self
                .details
                .iter()
                .map(|(key, value)| format!("{}: {value}", style(*key).bold()))
                .collect::<Vec<_>>()
                .join("  ");
            line.push('\n');
            line.push_str("    ");
            line.push_str(&pairs);
        }
        line
    }
}

fn starts_with_status_glyph(text: &str) -> bool {
    [StatusIcon::Success, StatusIcon::NoChange, StatusIcon::Warning, StatusIcon::Error]
        .into_iter()
        .any(|icon| text.starts_with(&format!("{} ", icon.glyph())))
}

/// Explains that a live token already exists for the named service.
pub(super) fn already_logged_in_error(
    service: &str,
    account: Option<&str>,
    logout_command: &str,
) -> AuthError {
    let who = match account {
        Some(name) => format!(" as {name}"),
        None => String::new(),
    };
    AuthError::Service(format!(
        "You are already logged in to {service}{who}. Run `{logout_command}`."
    ))
}

/// Explains that there is nothing stored to remove for the named service.
pub(super) fn already_logged_out_error(service: &str, login_command: &str) -> AuthError {
    AuthError::Service(format!("You are already logged out of {service}. Run `{login_command}`."))
}

/// Runs one service/action pair against the effective auth file.
///
/// # Errors
///
/// Returns the error from the selected service action. Every service/action
/// pair has an explicit arm; there is no fallback that can silently succeed.
pub async fn run_auth_action(
    service: AuthServiceId,
    action: AuthAction,
    options: AuthOptions,
    runtime: &AuthRuntime<'_>,
) -> Result<AuthOutcome, AuthError> {
    let outcome = match (service, action) {
        (AuthServiceId::MusicBrainz, AuthAction::Login) => {
            super::musicbrainz::login(
                runtime.auth_file,
                runtime.prompt,
                options.offline,
                options.identity_cache_ttl_seconds,
                options.callback_port,
            )
            .await?
        }
        (AuthServiceId::MusicBrainz, AuthAction::Status) => {
            super::musicbrainz::status(
                runtime.auth_file,
                options.offline,
                options.auto_refresh,
                options.identity_cache_ttl_seconds,
            )
            .await?
        }
        (AuthServiceId::MusicBrainz, AuthAction::Logout) => {
            super::musicbrainz::logout(runtime.auth_file, runtime.prompt, options.offline).await?
        }
        (AuthServiceId::AcoustId, AuthAction::Login) => {
            if options.callback_port.is_some() {
                return Err(AuthError::Service(
                    "The --callback-port flag is only supported for MusicBrainz login. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
                        .to_owned(),
                ));
            }
            super::acoustid::login(runtime.auth_file, runtime.prompt, options.offline).await?
        }
        (AuthServiceId::AcoustId, AuthAction::Status) => {
            super::acoustid::status(runtime.auth_file)?
        }
        (AuthServiceId::AcoustId, AuthAction::Logout) => {
            super::acoustid::logout(runtime.auth_file, runtime.prompt)?
        }
        (AuthServiceId::GitHub, AuthAction::Login) => {
            if options.callback_port.is_some() {
                return Err(AuthError::Service(
                    "The --callback-port flag is only supported for MusicBrainz login. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
                        .to_owned(),
                ));
            }
            super::github::login(runtime.auth_file, runtime.prompt, options.offline).await?
        }
        (AuthServiceId::GitHub, AuthAction::Status) => super::github::status(runtime.auth_file)?,
        (AuthServiceId::GitHub, AuthAction::Logout) => {
            super::github::logout(runtime.auth_file, runtime.prompt)?
        }
    };
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::{
        AuthAction, AuthEndpoints, AuthOptions, AuthOutcome, AuthReport, AuthReportEntry,
        AuthRuntime, AuthServiceId, AuthSessionState, run_auth_action,
    };
    use crate::auth::prompt::FixedPrompt;
    use crate::auth::store::{
        AcoustIdCredential, AuthFile, AuthServices, CacheEntry, MusicBrainzCredential,
        MusicBrainzIdentity, MusicBrainzSession, MusicBrainzToken, save_auth_file,
    };
    use crate::auth::test_support::COLOUR_LOCK;

    #[test]
    fn auth_service_ids_use_the_wire_keys() {
        assert_eq!(AuthServiceId::MusicBrainz.as_str(), "musicbrainz");
        assert_eq!(AuthServiceId::AcoustId.as_str(), "acoustid");
        assert_eq!(AuthServiceId::GitHub.as_str(), "github");
        assert_eq!(AuthServiceId::GitHub.label(), "GitHub");
    }

    /// `--offline` keeps a stored `MusicBrainz` identity, while an online status
    /// refreshes an expired one through the endpoint seam.
    #[tokio::test]
    async fn musicbrainz_status_uses_cached_offline_and_refreshes_online() {
        use mediapm_test_support::MockAuthServer;

        let mock =
            MockAuthServer::start().await.with_client_credentials("client-id", "client-secret");
        mock.mount_oauth_userinfo("fetched-user");
        let endpoints = AuthEndpoints {
            musicbrainz_base: mock.musicbrainz_base_url(),
            acoustid_base: mock.acoustid_base_url(),
            callback_port: Some(0),
        };
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let prompt = FixedPrompt::new(Vec::new());

        let musicbrainz_file = dir.path().join("musicbrainz-auth.json");
        save_auth_file(
            &musicbrainz_file,
            &AuthFile {
                services: AuthServices {
                    musicbrainz: Some(MusicBrainzCredential {
                        client_id: "client-id".to_owned(),
                        client_secret: "musicbrainz-secret-that-must-not-leak".to_owned(),
                        session: Some(MusicBrainzSession {
                            token: MusicBrainzToken {
                                access_token: "access-token".to_owned(),
                                refresh_token: Some("refresh-token".to_owned()),
                                expires_at_unix: u64::MAX,
                                scopes: vec!["profile".to_owned()],
                                token_type: "Bearer".to_owned(),
                            },
                        }),
                    }),
                    ..AuthServices::default()
                },
                cache: crate::auth::store::AuthCache {
                    musicbrainz_identity: Some(CacheEntry {
                        value: MusicBrainzIdentity { username: "stored-user".to_owned() },
                        expires_at_unix: 0,
                    }),
                },
            },
        )
        .expect("seed");
        let endpoint_runtime = AuthRuntime::with_endpoints(endpoints);

        let status = |offline| {
            let runtime = AuthRuntime { auth_file: &musicbrainz_file, prompt: &prompt };
            let endpoint_runtime = &endpoint_runtime;
            async move {
                endpoint_runtime
                    .run(
                        AuthServiceId::MusicBrainz,
                        AuthAction::Status,
                        AuthOptions {
                            offline,
                            auto_refresh: true,
                            identity_cache_ttl_seconds:
                                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                            callback_port: None,
                        },
                        &runtime,
                        |_url| panic!("status must not open a browser"),
                    )
                    .await
                    .expect("status")
            }
        };
        let offline_plain = status(true).await.render_plain();
        let online_plain = status(false).await.render_plain();
        assert!(offline_plain.contains("stored-user"), "offline kept name: {offline_plain}");
        assert!(online_plain.contains("fetched-user"), "online refreshed: {online_plain}");
        assert!(
            !offline_plain.contains("musicbrainz-secret-that-must-not-leak"),
            "offline leaked: {offline_plain}"
        );
        assert!(
            !online_plain.contains("musicbrainz-secret-that-must-not-leak"),
            "online leaked: {online_plain}"
        );
    }

    #[tokio::test]
    async fn acoustid_status_is_local_and_does_not_leak_the_key() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let prompt = FixedPrompt::new(Vec::new());
        let acoustid_file = dir.path().join("acoustid-auth.json");
        save_auth_file(
            &acoustid_file,
            &AuthFile {
                services: AuthServices {
                    acoustid: Some(AcoustIdCredential {
                        api_key: "acoustid-key-that-must-not-leak".to_owned(),
                        user_api_key: "acoustid-user-key-that-must-not-leak".to_owned(),
                    }),
                    ..AuthServices::default()
                },
                ..AuthFile::default()
            },
        )
        .expect("seed");
        let acoustid_runtime = AuthRuntime { auth_file: &acoustid_file, prompt: &prompt };
        let acoustid_opts = |offline| AuthOptions {
            offline,
            auto_refresh: true,
            identity_cache_ttl_seconds:
                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            callback_port: None,
        };
        let acoustid_online = run_auth_action(
            AuthServiceId::AcoustId,
            AuthAction::Status,
            acoustid_opts(false),
            &acoustid_runtime,
        )
        .await
        .expect("online");
        let acoustid_offline = run_auth_action(
            AuthServiceId::AcoustId,
            AuthAction::Status,
            acoustid_opts(true),
            &acoustid_runtime,
        )
        .await
        .expect("offline");
        let online_plain = acoustid_online.render_plain();
        let offline_plain = acoustid_offline.render_plain();
        match &acoustid_offline {
            AuthOutcome::Report(report) => {
                let _colour = COLOUR_LOCK.lock();
                let previous_stdout = console::colors_enabled();
                let previous_stderr = console::colors_enabled_stderr();
                console::set_colors_enabled(true);
                console::set_colors_enabled_stderr(true);
                let styled = report.render_styled();
                console::set_colors_enabled(previous_stdout);
                console::set_colors_enabled_stderr(previous_stderr);
                assert!(
                    !styled.contains("--offline has no separate"),
                    "offline status must not append an explanatory clause, got: {styled}"
                );
                assert!(
                    styled.contains("\x1b["),
                    "offline status must keep report styling rather than flatten to a message: {styled}"
                );
                assert_ne!(
                    styled,
                    report.render_plain(),
                    "offline status must preserve styling: {styled}"
                );
            }
            other @ AuthOutcome::Message(_) => {
                panic!("offline status must stay a Report so styling survives, got {other:?}")
            }
        }
        assert!(
            !online_plain.contains("--offline has no separate"),
            "online status must not carry the offline validation notice: {online_plain}"
        );
        assert!(
            !offline_plain.contains("acoustid-key-that-must-not-leak"),
            "offline status leaked the key: {offline_plain}"
        );
        assert!(
            !online_plain.contains("acoustid-key-that-must-not-leak"),
            "online status leaked the key: {online_plain}"
        );
    }

    /// `AuthEndpointOverrides::run` must reject `callback_port` for `AcoustID`
    /// login with the same clear message as the normal dispatch path.
    #[tokio::test]
    async fn endpoint_overrides_run_rejects_callback_port_for_acoustid_login() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = FixedPrompt::new(Vec::new());
        let endpoints = AuthEndpoints {
            musicbrainz_base: "http://127.0.0.1:1".parse().expect("url"),
            acoustid_base: "http://127.0.0.1:1".parse().expect("url"),
            callback_port: Some(0),
        };
        let runtime = AuthRuntime { auth_file: &auth_file, prompt: &prompt };
        let error = AuthRuntime::with_endpoints(endpoints)
            .run(
                AuthServiceId::AcoustId,
                AuthAction::Login,
                AuthOptions {
                    offline: true,
                    auto_refresh: true,
                    identity_cache_ttl_seconds:
                        crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                    callback_port: Some(49312),
                },
                &runtime,
                |_url| panic!("browser must not open for AcoustID login"),
            )
            .await
            .expect_err("AcoustID login must reject callback_port");
        assert_eq!(
            error.to_string(),
            "The --callback-port flag is only supported for MusicBrainz login. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
        );
    }

    /// `MEDIAPM_MUSICBRAINZ_CALLBACK_PORT` is read only by the `MusicBrainz`
    /// login path; `AcoustID` dispatch must not reject it.
    #[tokio::test]
    async fn acoustid_dispatch_ignores_musicbrainz_callback_port_env() {
        struct Restore(Option<std::ffi::OsString>);
        impl Drop for Restore {
            fn drop(&mut self) {
                // SAFETY: the test still holds the process env lock while this
                // guard drops at test scope exit.
                unsafe {
                    match &self.0 {
                        Some(value) => std::env::set_var(
                            crate::auth::musicbrainz::MUSICBRAINZ_CALLBACK_PORT_ENV,
                            value,
                        ),
                        None => std::env::remove_var(
                            crate::auth::musicbrainz::MUSICBRAINZ_CALLBACK_PORT_ENV,
                        ),
                    }
                }
            }
        }

        let _env_lock = crate::example_isolation::lock_process_env();
        let previous = std::env::var_os(crate::auth::musicbrainz::MUSICBRAINZ_CALLBACK_PORT_ENV);
        // SAFETY: this test holds the process env lock, so no other test
        // observes a half-updated process environment.
        unsafe {
            std::env::set_var(
                crate::auth::musicbrainz::MUSICBRAINZ_CALLBACK_PORT_ENV,
                "not-a-port",
            );
        }
        let _restore = Restore(previous);

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let prompt =
            FixedPrompt::new(vec!["acoustid-key".to_owned(), "acoustid-user-key".to_owned()]);

        // Login: offline skips validation, so dispatch should succeed.
        let login_file = dir.path().join("login-auth.json");
        let login_runtime = AuthRuntime { auth_file: &login_file, prompt: &prompt };
        let login = run_auth_action(
            AuthServiceId::AcoustId,
            AuthAction::Login,
            AuthOptions {
                offline: true,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &login_runtime,
        )
        .await
        .expect("AcoustID login dispatch must not reject MusicBrainz callback-port env");
        let login_plain = login.render_plain();
        assert!(
            !login_plain.contains("callback-port"),
            "unexpected callback-port failure: {login_plain}",
        );

        // Status: reads stored state only.
        let status_file = dir.path().join("status-auth.json");
        let status_prompt = FixedPrompt::new(Vec::new());
        let status_runtime = AuthRuntime { auth_file: &status_file, prompt: &status_prompt };
        let status = run_auth_action(
            AuthServiceId::AcoustId,
            AuthAction::Status,
            AuthOptions {
                offline: false,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &status_runtime,
        )
        .await
        .expect("AcoustID status dispatch must not reject MusicBrainz callback-port env");
        let status_plain = status.render_plain();
        assert!(
            !status_plain.contains("callback-port"),
            "unexpected callback-port failure: {status_plain}",
        );

        // Logout: no stored credentials returns the normal already-logged-out
        // error, not a callback-port error.
        let logout_file = dir.path().join("logout-auth.json");
        let logout_prompt = FixedPrompt::new(Vec::new());
        let logout_runtime = AuthRuntime { auth_file: &logout_file, prompt: &logout_prompt };
        let logout_error = run_auth_action(
            AuthServiceId::AcoustId,
            AuthAction::Logout,
            AuthOptions {
                offline: false,
                auto_refresh: true,
                identity_cache_ttl_seconds:
                    crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
                callback_port: None,
            },
            &logout_runtime,
        )
        .await
        .expect_err("AcoustID logout with no credentials should fail normally");
        assert!(
            !logout_error.to_string().contains("callback-port"),
            "unexpected callback-port failure: {logout_error}"
        );
    }

    /// A status report renders the two-line block shape described by the auth
    /// rendering spec.
    #[test]
    fn render_plain_matches_the_two_line_status_block() {
        let outcome = AuthOutcome::Report(AuthReport {
            entries: vec![
                AuthReportEntry {
                    service: AuthServiceId::MusicBrainz,
                    state: AuthSessionState::LoggedIn,
                    details: vec![
                        ("account", "alice".to_owned()),
                        ("scopes", "profile tag rating collection".to_owned()),
                    ],
                },
                AuthReportEntry {
                    service: AuthServiceId::AcoustId,
                    state: AuthSessionState::LoggedOut,
                    details: Vec::new(),
                },
            ],
        });

        assert_eq!(
            outcome.render_plain(),
            concat!(
                "\u{2713} MusicBrainz: logged in\n",
                "    account: alice  scopes: profile tag rating collection\n",
                "\u{2013} AcoustID: not logged in",
            )
        );
    }

    /// A logged-in report entry with no details renders as one line.
    #[test]
    fn render_plain_matches_a_logged_in_service_without_details() {
        let outcome = AuthOutcome::Report(AuthReport {
            entries: vec![AuthReportEntry {
                service: AuthServiceId::AcoustId,
                state: AuthSessionState::LoggedIn,
                details: Vec::new(),
            }],
        });

        assert_eq!(outcome.render_plain(), "\u{2713} AcoustID: logged in");
    }

    /// Single-line success messages get the success glyph in plain rendering.
    #[test]
    fn render_plain_wraps_a_message_with_the_success_glyph() {
        let outcome =
            AuthOutcome::Message("MusicBrainz: logged in; account name unavailable".to_owned());

        assert_eq!(
            outcome.render_plain(),
            "\u{2713} MusicBrainz: logged in; account name unavailable"
        );
    }

    /// Styled rendering keeps the plain text and only adds ANSI around it.
    ///
    /// Colour is enabled for the assertion, so this is not the tautology of
    /// comparing two renderings that `console` has already flattened: the SGR
    /// sequences are stripped before the comparison, and the label must be the
    /// bold span.
    ///
    /// `nextest` runs each test in its own process, so the global console
    /// colour switch cannot leak to a sibling.
    #[test]
    fn render_styled_adds_ansi_structure_around_the_plain_rendering() {
        let _colour = COLOUR_LOCK.lock();
        let previous_stdout = console::colors_enabled();
        let previous_stderr = console::colors_enabled_stderr();
        console::set_colors_enabled(true);
        console::set_colors_enabled_stderr(true);

        let outcome = AuthOutcome::Report(AuthReport {
            entries: vec![AuthReportEntry {
                service: AuthServiceId::MusicBrainz,
                state: AuthSessionState::LoggedIn,
                details: vec![("account", "alice".to_owned())],
            }],
        });

        let plain = outcome.render_plain();
        let styled = outcome.render_styled();
        // Rendered while colour is enabled: outside that window `console`
        // degrades the expected span to the bare label and the check below
        // would pass for any output that merely contains the label.
        let styled_label = console::style(AuthServiceId::MusicBrainz.label()).bold().to_string();

        console::set_colors_enabled(previous_stdout);
        console::set_colors_enabled_stderr(previous_stderr);

        assert_ne!(styled, plain, "colour is enabled, so styling must apply: {styled:?}");
        assert_eq!(
            console::strip_ansi_codes(&styled).as_ref(),
            plain.as_str(),
            "styling must add ANSI only, never change the text: {styled:?}"
        );
        assert!(
            styled.contains(&styled_label),
            "the service label must be the bold span {styled_label:?}: {styled:?}"
        );
    }

    /// Styled rendering adds ANSI escapes for the service label when colour is
    /// enabled.
    ///
    /// `nextest` runs each test in its own process, so the global console
    /// colour switch cannot leak to a sibling.
    #[test]
    fn render_styled_adds_ansi_for_the_service_label() {
        let _colour = COLOUR_LOCK.lock();
        let previous_stdout = console::colors_enabled();
        let previous_stderr = console::colors_enabled_stderr();
        console::set_colors_enabled(true);
        console::set_colors_enabled_stderr(true);

        let outcome = AuthOutcome::Report(AuthReport {
            entries: vec![AuthReportEntry {
                service: AuthServiceId::MusicBrainz,
                state: AuthSessionState::LoggedIn,
                details: vec![("account", "alice".to_owned())],
            }],
        });

        let plain = outcome.render_plain();
        let styled = outcome.render_styled();

        console::set_colors_enabled(previous_stdout);
        console::set_colors_enabled_stderr(previous_stderr);

        assert!(styled.contains("\x1b["), "styled output should contain ANSI escapes: {styled:?}");
        assert_ne!(styled, plain);
    }

    /// With colour disabled, styled rendering degrades to the plain text and
    /// emits no ANSI escapes, keeping the report's two-line structure.
    ///
    /// `console::style` is the seam `render_styled` relies on, so disabling
    /// colour through it drives the same degradation path a non-terminal
    /// stream takes.
    ///
    /// `nextest` runs each test in its own process, so the global console
    /// colour switch cannot leak to a sibling.
    #[test]
    fn render_styled_degrades_to_plain_text_when_colour_is_disabled() {
        let _colour = COLOUR_LOCK.lock();
        let previous_stdout = console::colors_enabled();
        let previous_stderr = console::colors_enabled_stderr();
        console::set_colors_enabled(false);
        console::set_colors_enabled_stderr(false);

        let outcome = AuthOutcome::Report(AuthReport {
            entries: vec![AuthReportEntry {
                service: AuthServiceId::MusicBrainz,
                state: AuthSessionState::LoggedIn,
                details: vec![("account", "alice".to_owned())],
            }],
        });

        let styled = outcome.render_styled();

        console::set_colors_enabled(previous_stdout);
        console::set_colors_enabled_stderr(previous_stderr);

        assert!(
            !styled.contains('\x1b'),
            "colour-disabled output must carry no ANSI escapes: {styled:?}"
        );
        assert_eq!(
            styled,
            outcome.render_plain(),
            "colour-disabled styling must keep the plain text structure: {styled:?}"
        );
    }
}

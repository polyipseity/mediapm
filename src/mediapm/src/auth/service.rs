//! Auth command dispatch over the two supported services.
//!
//! Every CLI action maps to exactly one pair of service and action through
//! [`run_auth_action`], which calls the matching `musicbrainz` or `acoustid`
//! service function. All six pairs are explicit; there is no fallback.
//!
//! [`crate::auth::acoustid`] describes the two keys the `AcoustID` actions
//! prompt for and where the application key is registered.

use std::path::Path;

use reqwest::Url;

use super::error::AuthError;
use super::musicbrainz::MusicBrainzAuthError;
use super::prompt::SecretPrompt;

/// Service whose credentials an auth command acts on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthServiceId {
    /// `MusicBrainz` OAuth credentials.
    Musicbrainz,
    /// `AcoustID` API key.
    Acoustid,
}

impl AuthServiceId {
    /// Returns the wire key understood by the versioned auth file store.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Musicbrainz => "musicbrainz",
            Self::Acoustid => "acoustid",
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
        open_browser: F,
    ) -> Result<AuthOutcome, AuthError>
    where
        F: FnOnce(&str) -> Result<(), MusicBrainzAuthError>,
    {
        super::musicbrainz::login_with_endpoints(
            auth_file,
            prompt,
            offline,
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
        match (service, action) {
            (AuthServiceId::Musicbrainz, AuthAction::Login) => {
                super::musicbrainz::login_with_endpoints(
                    runtime.auth_file,
                    runtime.prompt,
                    options.offline,
                    &self.endpoints,
                    open_browser,
                )
                .await
            }
            (AuthServiceId::Musicbrainz, AuthAction::Status) => {
                let outcome = super::musicbrainz::status(runtime.auth_file)?;
                Ok(with_offline_notice(outcome, options.offline, "remote"))
            }
            (AuthServiceId::Musicbrainz, AuthAction::Logout) => {
                super::musicbrainz::logout_with_endpoints(
                    runtime.auth_file,
                    options.offline,
                    &self.endpoints,
                )
                .await
            }
            (AuthServiceId::Acoustid, AuthAction::Login) => {
                super::acoustid::login_with_endpoints(
                    runtime.auth_file,
                    runtime.prompt,
                    options.offline,
                    &self.endpoints,
                )
                .await
            }
            (AuthServiceId::Acoustid, AuthAction::Status) => {
                let outcome = super::acoustid::status(runtime.auth_file)?;
                Ok(with_offline_notice(outcome, options.offline, "remote"))
            }
            (AuthServiceId::Acoustid, AuthAction::Logout) => {
                let outcome = super::acoustid::logout(runtime.auth_file)?;
                Ok(with_offline_notice(outcome, options.offline, "revocation"))
            }
        }
    }
}

/// Result of an auth action, safe to print verbatim.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthOutcome {
    /// Human-readable outcome containing no secret value.
    pub message: String,
}

/// Appends the shared `--offline` notice when an action has no remote step.
///
/// Both `message` and `absent_step` are caller-controlled fixed strings, so
/// no credential value can enter the notice.
fn with_offline_notice(outcome: AuthOutcome, offline: bool, absent_step: &str) -> AuthOutcome {
    if !offline {
        return outcome;
    }
    AuthOutcome {
        message: format!("{} (--offline has no separate {absent_step} step)", outcome.message),
    }
}

/// Runs one service/action pair against the effective auth file.
///
/// # Errors
///
/// Returns the error from the selected service action. All six pairs have an
/// explicit arm; there is no fallback that can silently succeed.
pub async fn run_auth_action(
    service: AuthServiceId,
    action: AuthAction,
    options: AuthOptions,
    runtime: &AuthRuntime<'_>,
) -> Result<AuthOutcome, AuthError> {
    match (service, action) {
        (AuthServiceId::Musicbrainz, AuthAction::Login) => {
            super::musicbrainz::login(runtime.auth_file, runtime.prompt, options.offline).await
        }
        (AuthServiceId::Musicbrainz, AuthAction::Status) => {
            let outcome = super::musicbrainz::status(runtime.auth_file)?;
            Ok(with_offline_notice(outcome, options.offline, "remote"))
        }
        (AuthServiceId::Musicbrainz, AuthAction::Logout) => {
            super::musicbrainz::logout(runtime.auth_file, options.offline).await
        }
        (AuthServiceId::Acoustid, AuthAction::Login) => {
            super::acoustid::login(runtime.auth_file, runtime.prompt, options.offline).await
        }
        (AuthServiceId::Acoustid, AuthAction::Status) => {
            let outcome = super::acoustid::status(runtime.auth_file)?;
            Ok(with_offline_notice(outcome, options.offline, "remote"))
        }
        (AuthServiceId::Acoustid, AuthAction::Logout) => {
            let outcome = super::acoustid::logout(runtime.auth_file)?;
            Ok(with_offline_notice(outcome, options.offline, "revocation"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{AuthAction, AuthOptions, AuthRuntime, AuthServiceId, run_auth_action};
    use crate::auth::prompt::FixedPrompt;
    use crate::auth::store::{
        AcoustIdCredential, AuthFile, AuthServices, MusicBrainzCredential, save_auth_file,
    };

    const OFFLINE_STATUS_NOTICE: &str = "(--offline has no separate remote step)";

    #[test]
    fn auth_service_ids_use_the_wire_keys() {
        assert_eq!(AuthServiceId::Musicbrainz.as_str(), "musicbrainz");
        assert_eq!(AuthServiceId::Acoustid.as_str(), "acoustid");
    }

    #[tokio::test]
    async fn musicbrainz_status_reports_offline_notice_without_secrets() {
        const SECRET: &str = "musicbrainz-client-secret-that-must-not-leak";
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let auth = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client-id".to_owned(),
                    client_secret: SECRET.to_owned(),
                    token: None,
                }),
                ..AuthServices::default()
            },
        };
        save_auth_file(&auth_file, &auth).expect("seed");
        let prompt = FixedPrompt::new(Vec::new());
        let runtime = AuthRuntime { auth_file: &auth_file, prompt: &prompt };
        let base = "MusicBrainz: credentials configured; no user token";

        let online = run_auth_action(
            AuthServiceId::Musicbrainz,
            AuthAction::Status,
            AuthOptions { offline: false },
            &runtime,
        )
        .await
        .expect("online status");
        assert_eq!(online.message, base);

        let offline = run_auth_action(
            AuthServiceId::Musicbrainz,
            AuthAction::Status,
            AuthOptions { offline: true },
            &runtime,
        )
        .await
        .expect("offline status");
        assert_eq!(offline.message, format!("{base} {OFFLINE_STATUS_NOTICE}"));
        assert!(!offline.message.contains(SECRET), "status leaked the secret: {}", offline.message);
    }

    #[tokio::test]
    async fn acoustid_status_reports_offline_notice_without_secrets() {
        const SECRET: &str = "acoustid-key-that-must-not-leak";
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let auth = AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential {
                    api_key: SECRET.to_owned(),
                    user_api_key: "acoustid-user-key-that-must-not-leak".to_owned(),
                }),
                ..AuthServices::default()
            },
        };
        save_auth_file(&auth_file, &auth).expect("seed");
        let prompt = FixedPrompt::new(Vec::new());
        let runtime = AuthRuntime { auth_file: &auth_file, prompt: &prompt };
        let base = "AcoustID: logged in";

        let online = run_auth_action(
            AuthServiceId::Acoustid,
            AuthAction::Status,
            AuthOptions { offline: false },
            &runtime,
        )
        .await
        .expect("online status");
        assert_eq!(online.message, base);

        let offline = run_auth_action(
            AuthServiceId::Acoustid,
            AuthAction::Status,
            AuthOptions { offline: true },
            &runtime,
        )
        .await
        .expect("offline status");
        assert_eq!(offline.message, format!("{base} {OFFLINE_STATUS_NOTICE}"));
        assert!(!offline.message.contains(SECRET), "status leaked the key: {}", offline.message);
    }
}

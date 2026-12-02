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
    /// Loopback callback port for the `MusicBrainz` browser flow.
    ///
    /// `None` means use the env/default resolution. Rejected for `AcoustID`.
    pub callback_port: Option<u16>,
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
        let outcome = match (service, action) {
            (AuthServiceId::Musicbrainz, AuthAction::Login) => {
                super::musicbrainz::login_with_endpoints(
                    runtime.auth_file,
                    runtime.prompt,
                    options.offline,
                    &self.endpoints,
                    open_browser,
                )
                .await?
            }
            (AuthServiceId::Musicbrainz, AuthAction::Status) => {
                super::musicbrainz::status(runtime.auth_file)?
            }
            (AuthServiceId::Musicbrainz, AuthAction::Logout) => {
                super::musicbrainz::logout_with_endpoints(
                    runtime.auth_file,
                    runtime.prompt,
                    options.offline,
                    &self.endpoints,
                )
                .await?
            }
            (AuthServiceId::Acoustid, AuthAction::Login) => {
                super::acoustid::login_with_endpoints(
                    runtime.auth_file,
                    runtime.prompt,
                    options.offline,
                    &self.endpoints,
                )
                .await?
            }
            (AuthServiceId::Acoustid, AuthAction::Status) => {
                super::acoustid::status(runtime.auth_file)?
            }
            (AuthServiceId::Acoustid, AuthAction::Logout) => {
                let outcome = super::acoustid::logout(runtime.auth_file, runtime.prompt)?;
                with_offline_notice(outcome, options.offline, "revocation")
            }
        };
        Ok(outcome)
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

/// Explains that a live token already exists for the named service.
pub(super) fn already_logged_in_error(
    service: &str,
    account: Option<&str>,
    logout_command: &str,
) -> AuthError {
    let who = match account {
        Some(name) => format!(" to {name}"),
        None => String::new(),
    };
    AuthError::Service(format!("already logged in{who} to {service}; run '{logout_command}' first"))
}

/// Explains that there is nothing stored to remove for the named service.
pub(super) fn already_logged_out_error(service: &str, login_command: &str) -> AuthError {
    AuthError::Service(format!("already logged out of {service}; run '{login_command}' to sign in"))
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
    let outcome = match (service, action) {
        (AuthServiceId::Musicbrainz, AuthAction::Login) => {
            super::musicbrainz::login(
                runtime.auth_file,
                runtime.prompt,
                options.offline,
                options.callback_port,
            )
            .await?
        }
        (AuthServiceId::Musicbrainz, AuthAction::Status) => {
            super::musicbrainz::status(runtime.auth_file)?
        }
        (AuthServiceId::Musicbrainz, AuthAction::Logout) => {
            super::musicbrainz::logout(runtime.auth_file, runtime.prompt, options.offline).await?
        }
        (AuthServiceId::Acoustid, AuthAction::Login) => {
            if options.callback_port.is_some() {
                return Err(AuthError::Service(
                    "--callback-port is only supported for 'mediapm auth login musicbrainz'"
                        .to_owned(),
                ));
            }
            super::acoustid::login(runtime.auth_file, runtime.prompt, options.offline).await?
        }
        (AuthServiceId::Acoustid, AuthAction::Status) => {
            super::acoustid::status(runtime.auth_file)?
        }
        (AuthServiceId::Acoustid, AuthAction::Logout) => {
            let outcome = super::acoustid::logout(runtime.auth_file, runtime.prompt)?;
            with_offline_notice(outcome, options.offline, "revocation")
        }
    };
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::{AuthAction, AuthOptions, AuthRuntime, AuthServiceId, run_auth_action};
    use crate::auth::prompt::FixedPrompt;
    use crate::auth::store::{
        AcoustIdCredential, AuthFile, AuthServices, MusicBrainzCredential, save_auth_file,
    };

    #[test]
    fn auth_service_ids_use_the_wire_keys() {
        assert_eq!(AuthServiceId::Musicbrainz.as_str(), "musicbrainz");
        assert_eq!(AuthServiceId::Acoustid.as_str(), "acoustid");
    }

    /// Status is a read of stored state; `--offline` must not change its text.
    #[tokio::test]
    async fn status_outcome_is_unchanged_by_offline() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let prompt = FixedPrompt::new(Vec::new());

        let musicbrainz_file = dir.path().join("musicbrainz-auth.json");
        let musicbrainz_auth = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client-id".to_owned(),
                    client_secret: "musicbrainz-secret-that-must-not-leak".to_owned(),
                    session: None,
                }),
                ..AuthServices::default()
            },
        };
        save_auth_file(&musicbrainz_file, &musicbrainz_auth).expect("seed");
        let musicbrainz_runtime = AuthRuntime { auth_file: &musicbrainz_file, prompt: &prompt };
        let musicbrainz_online = run_auth_action(
            AuthServiceId::Musicbrainz,
            AuthAction::Status,
            AuthOptions { offline: false, callback_port: None },
            &musicbrainz_runtime,
        )
        .await
        .expect("online status");
        let musicbrainz_offline = run_auth_action(
            AuthServiceId::Musicbrainz,
            AuthAction::Status,
            AuthOptions { offline: true, callback_port: None },
            &musicbrainz_runtime,
        )
        .await
        .expect("offline status");
        assert_eq!(musicbrainz_offline.message, musicbrainz_online.message);
        assert!(
            !musicbrainz_offline.message.contains("musicbrainz-secret-that-must-not-leak"),
            "status leaked the secret: {}",
            musicbrainz_offline.message
        );

        let acoustid_file = dir.path().join("acoustid-auth.json");
        let acoustid_auth = AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential {
                    api_key: "acoustid-key-that-must-not-leak".to_owned(),
                    user_api_key: "acoustid-user-key-that-must-not-leak".to_owned(),
                }),
                ..AuthServices::default()
            },
        };
        save_auth_file(&acoustid_file, &acoustid_auth).expect("seed");
        let acoustid_runtime = AuthRuntime { auth_file: &acoustid_file, prompt: &prompt };
        let acoustid_online = run_auth_action(
            AuthServiceId::Acoustid,
            AuthAction::Status,
            AuthOptions { offline: false, callback_port: None },
            &acoustid_runtime,
        )
        .await
        .expect("online status");
        let acoustid_offline = run_auth_action(
            AuthServiceId::Acoustid,
            AuthAction::Status,
            AuthOptions { offline: true, callback_port: None },
            &acoustid_runtime,
        )
        .await
        .expect("offline status");
        assert_eq!(acoustid_offline.message, acoustid_online.message);
        assert!(
            !acoustid_offline.message.contains("acoustid-key-that-must-not-leak"),
            "status leaked the key: {}",
            acoustid_offline.message
        );
    }
}

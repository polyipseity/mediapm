//! Dispatches a parsed `mediapm auth` command through the shared auth service.
//!
//! The command types come from `mediapm-cli`, so this module adds no second
//! enum: it maps the six parsed service/action pairs and runs them against the
//! effective auth file with an injected secret prompt.

use std::path::Path;

use mediapm_cli::{AcoustidAuthCommand, AuthCommand, MusicbrainzAuthCommand};

use super::error::AuthError;
use super::prompt::SecretPrompt;
use super::service::{
    AuthAction, AuthOptions, AuthOutcome, AuthRuntime, AuthServiceId, run_auth_action,
};

/// One parsed auth command and the offline switch that accompanied it.
pub struct AuthInvocation {
    /// Skip remote validation or revocation for this action.
    pub offline: bool,
    /// Service and action parsed by `mediapm-cli`.
    pub command: AuthCommand,
}

impl AuthInvocation {
    /// Packages a parsed offline switch and command for [`run`].
    #[must_use]
    pub fn new(offline: bool, command: AuthCommand) -> Self {
        Self { offline, command }
    }
}

impl From<(bool, AuthCommand)> for AuthInvocation {
    /// Packages the pair returned by the example-support auth parser.
    fn from((offline, command): (bool, AuthCommand)) -> Self {
        Self::new(offline, command)
    }
}

/// Maps each parsed auth subcommand to the service and action the API runs.
///
/// All six pairs are explicit; there is no fallback.
#[must_use]
pub fn service_and_action(command: AuthCommand) -> (AuthServiceId, AuthAction) {
    match command {
        AuthCommand::Musicbrainz { command } => (
            AuthServiceId::Musicbrainz,
            match command {
                MusicbrainzAuthCommand::Login => AuthAction::Login,
                MusicbrainzAuthCommand::Status => AuthAction::Status,
                MusicbrainzAuthCommand::Logout => AuthAction::Logout,
            },
        ),
        AuthCommand::Acoustid { command } => (
            AuthServiceId::Acoustid,
            match command {
                AcoustidAuthCommand::Login => AuthAction::Login,
                AcoustidAuthCommand::Status => AuthAction::Status,
                AcoustidAuthCommand::Logout => AuthAction::Logout,
            },
        ),
    }
}

/// Runs one parsed auth invocation against the effective auth file.
///
/// The service action owns all prompting, credential storage, and remote calls;
/// this function only forwards the parsed command and the `--offline` switch.
///
/// # Errors
///
/// Returns the error from the selected service action.
pub async fn run(
    invocation: AuthInvocation,
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
) -> Result<AuthOutcome, AuthError> {
    let (service, action) = service_and_action(invocation.command);
    let runtime = AuthRuntime { auth_file, prompt };
    run_auth_action(service, action, AuthOptions { offline: invocation.offline }, &runtime).await
}

#[cfg(test)]
mod tests {
    use mediapm_cli::{AcoustidAuthCommand, AuthCommand, MusicbrainzAuthCommand};

    use super::{AuthInvocation, run, service_and_action};
    use crate::auth::prompt::FixedPrompt;
    use crate::auth::service::{AuthAction, AuthServiceId};
    use crate::auth::store::load_auth_file;

    #[test]
    fn service_and_action_maps_every_command_pair() {
        let cases = [
            (
                AuthCommand::Acoustid { command: AcoustidAuthCommand::Login },
                AuthServiceId::Acoustid,
                AuthAction::Login,
            ),
            (
                AuthCommand::Acoustid { command: AcoustidAuthCommand::Status },
                AuthServiceId::Acoustid,
                AuthAction::Status,
            ),
            (
                AuthCommand::Acoustid { command: AcoustidAuthCommand::Logout },
                AuthServiceId::Acoustid,
                AuthAction::Logout,
            ),
            (
                AuthCommand::Musicbrainz { command: MusicbrainzAuthCommand::Login },
                AuthServiceId::Musicbrainz,
                AuthAction::Login,
            ),
            (
                AuthCommand::Musicbrainz { command: MusicbrainzAuthCommand::Status },
                AuthServiceId::Musicbrainz,
                AuthAction::Status,
            ),
            (
                AuthCommand::Musicbrainz { command: MusicbrainzAuthCommand::Logout },
                AuthServiceId::Musicbrainz,
                AuthAction::Logout,
            ),
        ];
        for (command, expected_service, expected_action) in cases {
            let label = format!("{command:?}");
            assert_eq!(
                service_and_action(command),
                (expected_service, expected_action),
                "command: {label}"
            );
        }
    }

    #[tokio::test]
    async fn run_stores_the_prompted_key_for_offline_acoustid_login() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt =
            FixedPrompt::new(vec!["offline-cli-key".to_owned(), "offline-cli-user-key".to_owned()]);
        let invocation = AuthInvocation::new(
            true,
            AuthCommand::Acoustid { command: AcoustidAuthCommand::Login },
        );

        let outcome = run(invocation, &auth_file, &prompt).await.expect("offline login");

        assert!(
            outcome
                .message
                .starts_with("AcoustID application and user API keys stored without validation"),
            "offline login must report stored-without-validation; got: {}",
            outcome.message
        );
        let stored = load_auth_file(&auth_file).expect("load").expect("auth file");
        let credential = stored.services.acoustid.expect("credential");
        assert_eq!(credential.api_key, "offline-cli-key");
        assert_eq!(credential.user_api_key, "offline-cli-user-key");
    }

    #[tokio::test]
    async fn run_forwards_offline_to_musicbrainz_status() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = FixedPrompt::new(Vec::new());
        let invocation = AuthInvocation::from((
            true,
            AuthCommand::Musicbrainz { command: MusicbrainzAuthCommand::Status },
        ));

        let outcome = run(invocation, &auth_file, &prompt).await.expect("status");

        assert_eq!(
            outcome.message,
            "MusicBrainz: not logged in (--offline has no separate remote step)"
        );
    }
}

//! Dispatches a parsed `mediapm auth` command through the shared auth service.
//!
//! The command types come from `mediapm-cli`, so this module adds no second
//! enum: it maps the parsed action/service pairs and runs them against the
//! effective auth file with an injected secret prompt.

use std::path::Path;

use mediapm_cli::{AuthCommand, AuthService};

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

/// Maps a parsed auth command to the pairs the API runs.
///
/// Login and logout name one service; a bare status names both, `MusicBrainz`
/// first, so the printed order is stable across runs.
#[must_use]
pub fn command_targets(command: &AuthCommand) -> Vec<(AuthServiceId, AuthAction)> {
    let to_id = |service: AuthService| match service {
        AuthService::Musicbrainz => AuthServiceId::Musicbrainz,
        AuthService::Acoustid => AuthServiceId::Acoustid,
    };
    match command {
        AuthCommand::Login { service, .. } => vec![(to_id(*service), AuthAction::Login)],
        AuthCommand::Logout { service } => vec![(to_id(*service), AuthAction::Logout)],
        AuthCommand::Status { service: Some(service) } => {
            vec![(to_id(*service), AuthAction::Status)]
        }
        AuthCommand::Status { service: None } => vec![
            (AuthServiceId::Musicbrainz, AuthAction::Status),
            (AuthServiceId::Acoustid, AuthAction::Status),
        ],
    }
}

/// Runs one parsed auth invocation against the effective auth file.
///
/// # Errors
///
/// Returns the first failing service action, naming the service the caller
/// sees; a later target runs only when every earlier one succeeded.
pub async fn run(
    invocation: AuthInvocation,
    auth_file: &Path,
    prompt: &dyn SecretPrompt,
) -> Result<AuthOutcome, AuthError> {
    let callback_port = match &invocation.command {
        AuthCommand::Login { callback_port, .. } => *callback_port,
        AuthCommand::Logout { .. } | AuthCommand::Status { .. } => None,
    };
    let options = AuthOptions { offline: invocation.offline, callback_port };
    let runtime = AuthRuntime { auth_file, prompt };
    let mut messages = Vec::new();
    for (service, action) in command_targets(&invocation.command) {
        let outcome = run_auth_action(service, action, options, &runtime).await?;
        messages.push(outcome.message);
    }
    Ok(AuthOutcome { message: messages.join("\n") })
}

#[cfg(test)]
mod tests {
    use mediapm_cli::{AuthCommand, AuthService};

    use super::{AuthInvocation, command_targets, run};
    use crate::auth::prompt::FixedPrompt;
    use crate::auth::service::{AuthAction, AuthServiceId};
    use crate::auth::store::load_auth_file;

    #[test]
    fn command_targets_maps_every_command() {
        use AuthAction::{Login, Logout, Status};

        let cases = vec![
            (
                AuthCommand::Login { service: AuthService::Musicbrainz, callback_port: None },
                vec![(AuthServiceId::Musicbrainz, Login)],
            ),
            (
                AuthCommand::Logout { service: AuthService::Musicbrainz },
                vec![(AuthServiceId::Musicbrainz, Logout)],
            ),
            (
                AuthCommand::Login { service: AuthService::Acoustid, callback_port: None },
                vec![(AuthServiceId::Acoustid, Login)],
            ),
            (
                AuthCommand::Logout { service: AuthService::Acoustid },
                vec![(AuthServiceId::Acoustid, Logout)],
            ),
            (
                AuthCommand::Status { service: Some(AuthService::Acoustid) },
                vec![(AuthServiceId::Acoustid, Status)],
            ),
            (
                AuthCommand::Status { service: None },
                vec![(AuthServiceId::Musicbrainz, Status), (AuthServiceId::Acoustid, Status)],
            ),
        ];
        for (command, expected) in cases {
            let label = format!("{command:?}");
            assert_eq!(command_targets(&command), expected, "command: {label}");
        }
    }

    /// A bare status reports one line per service, in a stable order.
    #[tokio::test]
    async fn run_prints_one_line_per_service_for_a_bare_status() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = FixedPrompt::new(Vec::new());
        let invocation = AuthInvocation::new(false, AuthCommand::Status { service: None });

        let outcome = run(invocation, &auth_file, &prompt).await.expect("status");

        assert_eq!(
            outcome.message,
            concat!("MusicBrainz: not logged in\n", "AcoustID: not logged in",)
        );
    }

    #[tokio::test]
    async fn run_stores_the_prompted_key_for_offline_acoustid_login() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt =
            FixedPrompt::new(vec!["offline-cli-key".to_owned(), "offline-cli-user-key".to_owned()]);
        let invocation = AuthInvocation::new(
            true,
            AuthCommand::Login { service: AuthService::Acoustid, callback_port: None },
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
            AuthCommand::Status { service: Some(AuthService::Musicbrainz) },
        ));

        let outcome = run(invocation, &auth_file, &prompt).await.expect("status");

        assert_eq!(outcome.message, "MusicBrainz: not logged in");
    }

    #[tokio::test]
    async fn run_rejects_callback_port_for_acoustid_login() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = FixedPrompt::new(Vec::new());
        let invocation = AuthInvocation::new(
            false,
            AuthCommand::Login { service: AuthService::Acoustid, callback_port: Some(49312) },
        );

        let error = run(invocation, &auth_file, &prompt)
            .await
            .expect_err("callback port must be rejected for AcoustID");
        assert_eq!(
            error.to_string(),
            "The --callback-port flag is only supported for MusicBrainz login. Run `mediapm auth login musicbrainz --callback-port <PORT>`."
        );
    }
}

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
    AuthAction, AuthOptions, AuthOutcome, AuthReport, AuthRuntime, AuthServiceId, run_auth_action,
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
/// Login and logout name one service; a bare status names all three, sorted
/// by display label so a newly added service cannot land out of order.
#[must_use]
pub fn command_targets(command: &AuthCommand) -> Vec<(AuthServiceId, AuthAction)> {
    let to_id = |service: AuthService| match service {
        AuthService::MusicBrainz => AuthServiceId::MusicBrainz,
        AuthService::AcoustId => AuthServiceId::AcoustId,
        AuthService::GitHub => AuthServiceId::GitHub,
    };
    match command {
        AuthCommand::Login { service, .. } => vec![(to_id(*service), AuthAction::Login)],
        AuthCommand::Logout { service } => vec![(to_id(*service), AuthAction::Logout)],
        AuthCommand::Status { service: Some(service) } => {
            vec![(to_id(*service), AuthAction::Status)]
        }
        AuthCommand::Status { service: None } => {
            let mut targets =
                [AuthServiceId::MusicBrainz, AuthServiceId::AcoustId, AuthServiceId::GitHub]
                    .map(|service| (service, AuthAction::Status));
            targets.sort_by_key(|(service, _)| service.label());
            targets.to_vec()
        }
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
    auto_refresh: bool,
    identity_cache_ttl_seconds: u64,
) -> Result<AuthOutcome, AuthError> {
    let callback_port = match &invocation.command {
        AuthCommand::Login { callback_port, .. } => *callback_port,
        AuthCommand::Logout { .. } | AuthCommand::Status { .. } => None,
    };
    let options = AuthOptions {
        offline: invocation.offline,
        auto_refresh,
        identity_cache_ttl_seconds,
        callback_port,
    };
    let runtime = AuthRuntime { auth_file, prompt };
    let mut outcomes = Vec::new();
    for (service, action) in command_targets(&invocation.command) {
        let outcome = run_auth_action(service, action, options, &runtime).await?;
        outcomes.push(outcome);
    }
    merge_outcomes(outcomes)
}

fn merge_outcomes(outcomes: Vec<AuthOutcome>) -> Result<AuthOutcome, AuthError> {
    if outcomes.iter().all(|outcome| matches!(outcome, AuthOutcome::Report(_))) {
        let mut entries = Vec::new();
        for outcome in outcomes {
            match outcome {
                AuthOutcome::Report(report) => entries.extend(report.entries),
                AuthOutcome::Message(_) => {
                    return Err(AuthError::Service(
                        "internal auth dispatch mixed report and message outcomes".to_owned(),
                    ));
                }
            }
        }
        return Ok(AuthOutcome::Report(AuthReport { entries }));
    }
    if outcomes.iter().all(|outcome| matches!(outcome, AuthOutcome::Message(_))) {
        let messages = outcomes
            .into_iter()
            .map(|outcome| match outcome {
                AuthOutcome::Message(text) => text,
                AuthOutcome::Report(report) => report.render_plain(),
            })
            .collect::<Vec<_>>()
            .join("\n");
        return Ok(AuthOutcome::Message(messages));
    }
    let messages =
        outcomes.into_iter().map(|outcome| outcome.render_plain()).collect::<Vec<_>>().join("\n");
    Ok(AuthOutcome::Message(messages))
}

#[cfg(test)]
mod tests {
    use mediapm_cli::{AuthCommand, AuthService};

    use super::{AuthInvocation, command_targets, run};
    use crate::auth::prompt::FixedPrompt;
    use crate::auth::service::{AuthAction, AuthOutcome, AuthServiceId, AuthSessionState};
    use crate::auth::store::{
        AcoustIdCredential, AuthFile, AuthServices, GitHubCredential, MusicBrainzCredential,
        MusicBrainzSession, MusicBrainzToken, load_auth_file, save_auth_file,
    };

    #[test]
    fn command_targets_maps_every_command() {
        use AuthAction::{Login, Logout, Status};

        let cases = vec![
            (
                AuthCommand::Login { service: AuthService::MusicBrainz, callback_port: None },
                vec![(AuthServiceId::MusicBrainz, Login)],
            ),
            (
                AuthCommand::Logout { service: AuthService::MusicBrainz },
                vec![(AuthServiceId::MusicBrainz, Logout)],
            ),
            (
                AuthCommand::Login { service: AuthService::AcoustId, callback_port: None },
                vec![(AuthServiceId::AcoustId, Login)],
            ),
            (
                AuthCommand::Logout { service: AuthService::AcoustId },
                vec![(AuthServiceId::AcoustId, Logout)],
            ),
            (
                AuthCommand::Status { service: Some(AuthService::AcoustId) },
                vec![(AuthServiceId::AcoustId, Status)],
            ),
            (
                AuthCommand::Login { service: AuthService::GitHub, callback_port: None },
                vec![(AuthServiceId::GitHub, Login)],
            ),
            (
                AuthCommand::Logout { service: AuthService::GitHub },
                vec![(AuthServiceId::GitHub, Logout)],
            ),
            (
                AuthCommand::Status { service: Some(AuthService::GitHub) },
                vec![(AuthServiceId::GitHub, Status)],
            ),
            (
                AuthCommand::Status { service: None },
                vec![
                    (AuthServiceId::AcoustId, Status),
                    (AuthServiceId::GitHub, Status),
                    (AuthServiceId::MusicBrainz, Status),
                ],
            ),
        ];
        for (command, expected) in cases {
            let label = format!("{command:?}");
            assert_eq!(command_targets(&command), expected, "command: {label}");
        }
    }

    /// Status targets always produce report outcomes, never single-line messages.
    #[tokio::test]
    async fn status_targets_yield_report_outcomes() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = FixedPrompt::new(Vec::new());
        for command in [
            AuthCommand::Status { service: Some(AuthService::MusicBrainz) },
            AuthCommand::Status { service: Some(AuthService::AcoustId) },
            AuthCommand::Status { service: None },
        ] {
            let outcome = run(
                AuthInvocation::new(false, command),
                &auth_file,
                &prompt,
                true,
                crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
            )
            .await
            .expect("status");
            assert!(
                matches!(outcome, AuthOutcome::Report(_)),
                "status must yield a report: {outcome:?}"
            );
        }
    }

    /// A bare status reports one line per service, alphabetically.
    #[tokio::test]
    async fn run_prints_one_line_per_service_for_a_bare_status() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = FixedPrompt::new(Vec::new());
        let invocation = AuthInvocation::new(false, AuthCommand::Status { service: None });

        let outcome = run(
            invocation,
            &auth_file,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect("status");

        assert_eq!(
            outcome.render_plain(),
            concat!(
                "\u{2013} AcoustID: not logged in\n",
                "\u{2013} GitHub: not logged in\n",
                "\u{2013} MusicBrainz: not logged in",
            )
        );
    }

    /// A bare status merges report entries alphabetically by service label, so
    /// a future service cannot land out of order.
    #[tokio::test]
    async fn a_bare_status_report_is_sorted_by_service_label() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = FixedPrompt::new(Vec::new());
        let invocation = AuthInvocation::new(false, AuthCommand::Status { service: None });

        let outcome = run(
            invocation,
            &auth_file,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect("status");

        match outcome {
            AuthOutcome::Report(report) => {
                let services = report.entries.iter().map(|entry| entry.service).collect::<Vec<_>>();
                assert_eq!(
                    services,
                    vec![
                        AuthServiceId::AcoustId,
                        AuthServiceId::GitHub,
                        AuthServiceId::MusicBrainz
                    ]
                );
                assert!(
                    report
                        .entries
                        .windows(2)
                        .all(|window| window[0].service.label() <= window[1].service.label()),
                    "bare status entries must be alphabetical: {services:?}"
                );
            }
            AuthOutcome::Message(message) => {
                panic!("bare status should return a merged report, got message: {message}")
            }
        }
    }

    /// The start banner and `auth status` agree on service order for a mixed
    /// fixture: `AcoustID` and `GitHub` logged in, `MusicBrainz` expired. Both
    /// list services alphabetically by display label, and the banner announces
    /// exactly the entries status calls logged in, in that order.
    #[tokio::test]
    async fn auth_banner_and_status_agree_on_service_order() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let auth = AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential {
                    api_key: "key".to_owned(),
                    user_api_key: "user-key".to_owned(),
                }),
                github: Some(GitHubCredential {
                    token: "token".to_owned(),
                    login: "octocat".to_owned(),
                }),
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client".to_owned(),
                    client_secret: "secret".to_owned(),
                    session: Some(MusicBrainzSession {
                        token: MusicBrainzToken {
                            access_token: "access".to_owned(),
                            refresh_token: None,
                            expires_at_unix: u64::MAX,
                            scopes: Vec::new(),
                            token_type: "Bearer".to_owned(),
                        },
                    }),
                }),
            },
            ..AuthFile::default()
        };
        save_auth_file(&auth_file, &auth).expect("seed auth file");

        let outcome = run(
            AuthInvocation::new(true, AuthCommand::Status { service: None }),
            &auth_file,
            &FixedPrompt::new(Vec::new()),
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect("status");
        let AuthOutcome::Report(report) = outcome else {
            panic!("bare status should return a merged report")
        };

        let status_order =
            report.entries.iter().map(|entry| entry.service.label()).collect::<Vec<_>>();
        assert_eq!(status_order, vec!["AcoustID", "GitHub", "MusicBrainz"]);
        assert_eq!(
            report.entries.iter().map(|entry| entry.state).collect::<Vec<_>>(),
            vec![AuthSessionState::LoggedIn, AuthSessionState::LoggedIn, AuthSessionState::Expired]
        );

        let banner_order = crate::output::render_auth_in_use(Some(&auth))
            .lines()
            .map(|line| {
                let message =
                    line.strip_prefix("\u{2192} ").expect("banner lines carry the note marker");
                message
                    .split_once(": ")
                    .expect("banner lines use '<Service>: <state>'")
                    .0
                    .to_owned()
            })
            .collect::<Vec<_>>();
        let announced = report
            .entries
            .iter()
            .filter(|entry| entry.state == AuthSessionState::LoggedIn)
            .map(|entry| entry.service.label().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(banner_order, announced);
    }

    #[tokio::test]
    async fn run_stores_the_prompted_key_for_offline_acoustid_login() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt =
            FixedPrompt::new(vec!["offline-cli-key".to_owned(), "offline-cli-user-key".to_owned()]);
        let invocation = AuthInvocation::new(
            true,
            AuthCommand::Login { service: AuthService::AcoustId, callback_port: None },
        );

        let outcome = run(
            invocation,
            &auth_file,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect("offline login");

        let plain = outcome.render_plain();
        assert!(
            plain == "\u{2713} AcoustID: logged in",
            "offline login must report the shared logged-in template; got: {plain}",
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
            AuthCommand::Status { service: Some(AuthService::MusicBrainz) },
        ));

        let outcome = run(
            invocation,
            &auth_file,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect("status");

        assert_eq!(outcome.render_plain(), "\u{2013} MusicBrainz: not logged in");
    }

    #[tokio::test]
    async fn run_rejects_callback_port_for_github_login() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = FixedPrompt::new(Vec::new());
        let invocation = AuthInvocation::new(
            false,
            AuthCommand::Login { service: AuthService::GitHub, callback_port: Some(49312) },
        );

        let error = run(
            invocation,
            &auth_file,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect_err("callback port must be rejected for GitHub");
        assert_eq!(
            error.to_string(),
            "the --oauth-callback-port flag is only supported for MusicBrainz login. Run `mediapm auth login musicbrainz --oauth-callback-port <PORT>`."
        );
    }

    #[tokio::test]
    async fn run_rejects_callback_port_for_acoustid_login() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let prompt = FixedPrompt::new(Vec::new());
        let invocation = AuthInvocation::new(
            false,
            AuthCommand::Login { service: AuthService::AcoustId, callback_port: Some(49312) },
        );

        let error = run(
            invocation,
            &auth_file,
            &prompt,
            true,
            crate::config::defaults::DEFAULT_AUTH_IDENTITY_CACHE_TTL_SECONDS,
        )
        .await
        .expect_err("callback port must be rejected for AcoustID");
        assert_eq!(
            error.to_string(),
            "the --oauth-callback-port flag is only supported for MusicBrainz login. Run `mediapm auth login musicbrainz --oauth-callback-port <PORT>`."
        );
    }
}

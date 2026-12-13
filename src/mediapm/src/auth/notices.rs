//! Help text printed before an auth action prompts for anything.

use super::github::github_token_url;
use super::service::AuthServiceId;

/// Returns the `MusicBrainz` login walkthrough for this invocation.
///
/// `callback_uri` is the exact loopback redirect mediapm listens on for this
/// login.
#[must_use]
pub fn musicbrainz_login_help(callback_uri: &str) -> String {
    format!(
        "To log in to MusicBrainz:\n\
         1. Open https://musicbrainz.org/account/applications/register and sign in.\n\
         2. Choose Installed Application.\n\
         3. Fill in Name and Description. Leave the redirect URI empty; any loopback redirect is accepted for an installed application.\n\
         4. Save the application, then copy the Client ID and Client Secret.\n\
         5. Run `mediapm auth login musicbrainz` again with both values.\n\
         mediapm will listen on {callback_uri} for this login."
    )
}

/// Notice printed before an offline `MusicBrainz` login.
pub const MUSICBRAINZ_OFFLINE_LOGIN_NOTICE: &str =
    "--offline has no separate MusicBrainz validation step; the OAuth exchange still runs.";

/// Help printed before an `AcoustID` login collects anything.
pub const ACOUSTID_LOGIN_HELP: &str = concat!(
    "To log in to AcoustID:\n",
    "1. Register an application key at https://acoustid.org/new-application.\n",
    "2. Copy your user key from https://acoustid.org/api-key.\n",
    "3. Run `mediapm auth login acoustid` and enter both keys when prompted.",
);

/// Help printed before a `MusicBrainz` logout runs.
pub const MUSICBRAINZ_LOGOUT_HELP: &str = concat!(
    "Logging out of MusicBrainz removes the local session.\n",
    "To revoke the grant, remove the application at https://musicbrainz.org/account/applications.",
);

/// Help printed before an `AcoustID` logout runs.
pub const ACOUSTID_LOGOUT_HELP: &str = concat!(
    "Logging out of AcoustID removes the local keys.\n",
    "The keys stay valid until you replace them at https://acoustid.org/api-key.",
);

/// Help printed before a `GitHub` login collects anything.
pub const GITHUB_LOGIN_HELP: &str = concat!(
    "To log in to GitHub:\n",
    "1. Create a fine-grained personal access token at ",
    github_token_url!(),
    ".\n",
    "2. Grant it read-only access to public repositories only; mediapm needs only public repository metadata.\n",
    "3. Run `mediapm auth login github` and paste the token when prompted.",
);

/// Help printed before a `GitHub` logout runs.
pub const GITHUB_LOGOUT_HELP: &str = concat!(
    "Logging out of GitHub removes the local token.\n",
    "The token stays valid until you delete it at ",
    github_token_url!(),
    ".",
);

/// Help printed before a login collects anything.
///
/// `musicbrainz_callback_uri` is used only for `MusicBrainz`.
#[must_use]
pub fn login_help(service: AuthServiceId, musicbrainz_callback_uri: &str) -> String {
    match service {
        AuthServiceId::MusicBrainz => musicbrainz_login_help(musicbrainz_callback_uri),
        AuthServiceId::AcoustId => ACOUSTID_LOGIN_HELP.to_owned(),
        AuthServiceId::GitHub => GITHUB_LOGIN_HELP.to_owned(),
    }
}

/// Help printed before a logout runs.
#[must_use]
pub fn logout_help(service: AuthServiceId) -> &'static str {
    match service {
        AuthServiceId::MusicBrainz => MUSICBRAINZ_LOGOUT_HELP,
        AuthServiceId::AcoustId => ACOUSTID_LOGOUT_HELP,
        AuthServiceId::GitHub => GITHUB_LOGOUT_HELP,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::acoustid::{ACOUSTID_APPLICATION_KEY_URL, ACOUSTID_USER_KEY_URL};
    use crate::auth::github::GITHUB_TOKEN_URL;
    use crate::auth::musicbrainz::MUSICBRAINZ_APP_REGISTRATION_URL;

    #[test]
    fn musicbrainz_login_help_is_a_numbered_walkthrough_with_the_callback_uri() {
        let callback_uri = "http://127.0.0.1:49311/callback";
        let help = musicbrainz_login_help(callback_uri);
        let expected = concat!(
            "To log in to MusicBrainz:\n",
            "1. Open https://musicbrainz.org/account/applications/register and sign in.\n",
            "2. Choose Installed Application.\n",
            "3. Fill in Name and Description. Leave the redirect URI empty; any loopback redirect is accepted for an installed application.\n",
            "4. Save the application, then copy the Client ID and Client Secret.\n",
            "5. Run `mediapm auth login musicbrainz` again with both values.\n",
            "mediapm will listen on http://127.0.0.1:49311/callback for this login.",
        );
        assert_eq!(help, expected);
        assert!(help.contains(MUSICBRAINZ_APP_REGISTRATION_URL));
        assert!(help.contains(callback_uri));
    }

    #[test]
    fn acoustid_login_help_is_a_numbered_walkthrough() {
        let expected = concat!(
            "To log in to AcoustID:\n",
            "1. Register an application key at https://acoustid.org/new-application.\n",
            "2. Copy your user key from https://acoustid.org/api-key.\n",
            "3. Run `mediapm auth login acoustid` and enter both keys when prompted.",
        );
        assert_eq!(ACOUSTID_LOGIN_HELP, expected);
        assert!(ACOUSTID_LOGIN_HELP.contains(ACOUSTID_APPLICATION_KEY_URL));
        assert!(ACOUSTID_LOGIN_HELP.contains(ACOUSTID_USER_KEY_URL));
    }

    #[test]
    fn logout_help_names_the_revocation_page_and_local_effect() {
        let musicbrainz = logout_help(AuthServiceId::MusicBrainz);
        let musicbrainz_expected = concat!(
            "Logging out of MusicBrainz removes the local session.\n",
            "To revoke the grant, remove the application at https://musicbrainz.org/account/applications.",
        );
        assert_eq!(musicbrainz, musicbrainz_expected);

        let acoustid = logout_help(AuthServiceId::AcoustId);
        let acoustid_expected = concat!(
            "Logging out of AcoustID removes the local keys.\n",
            "The keys stay valid until you replace them at https://acoustid.org/api-key.",
        );
        assert_eq!(acoustid, acoustid_expected);
        assert!(acoustid.contains(ACOUSTID_USER_KEY_URL));

        let github = logout_help(AuthServiceId::GitHub);
        assert!(github.contains(GITHUB_TOKEN_URL));
        assert!(!github.contains("https://github.com/settings/tokens"));
    }

    #[test]
    fn github_login_help_is_a_numbered_walkthrough() {
        let expected = concat!(
            "To log in to GitHub:\n",
            "1. Create a fine-grained personal access token at ",
            github_token_url!(),
            ".\n",
            "2. Grant it read-only access to public repositories only; mediapm needs only public repository metadata.\n",
            "3. Run `mediapm auth login github` and paste the token when prompted.",
        );
        assert_eq!(GITHUB_LOGIN_HELP, expected);
        assert!(GITHUB_LOGIN_HELP.contains(GITHUB_TOKEN_URL));
        assert!(!GITHUB_LOGIN_HELP.contains("https://github.com/settings/tokens"));
    }

    #[test]
    fn no_notice_mentions_a_metabrainz_org_application_type() {
        let musicbrainz_login = musicbrainz_login_help("http://127.0.0.1:49311/callback");
        for notice in [
            musicbrainz_login.as_str(),
            ACOUSTID_LOGIN_HELP,
            GITHUB_LOGIN_HELP,
            MUSICBRAINZ_LOGOUT_HELP,
            ACOUSTID_LOGOUT_HELP,
            GITHUB_LOGOUT_HELP,
        ] {
            assert!(
                !notice.contains("metabrainz.org application type"),
                "notice must not mention a metabrainz.org application type: {notice}"
            );
        }
    }

    #[test]
    fn login_help_dispatches_by_service() {
        let callback_uri = "http://127.0.0.1:49311/callback";
        assert_eq!(
            login_help(AuthServiceId::MusicBrainz, callback_uri),
            musicbrainz_login_help(callback_uri)
        );
        assert_eq!(login_help(AuthServiceId::AcoustId, callback_uri), ACOUSTID_LOGIN_HELP);
        assert_eq!(login_help(AuthServiceId::GitHub, callback_uri), GITHUB_LOGIN_HELP);
        assert_eq!(logout_help(AuthServiceId::GitHub), GITHUB_LOGOUT_HELP);
    }
}

//! Help text printed before an auth action prompts for anything.

use super::service::AuthServiceId;

/// Help printed before a `MusicBrainz` login collects anything.
///
/// The callback URI is deliberately absent: `_check_redirect_uri` accepts any
/// loopback redirect for an installed application, which is the type the
/// registration page asks for.
pub const MUSICBRAINZ_LOGIN_HELP: &str = concat!(
    "MusicBrainz login needs an OAuth application.\n",
    "Create one at https://musicbrainz.org/account/applications/register and pick ",
    "Installed application. Leave the callback URI empty; a loopback redirect ",
    "is accepted without registering one.\n",
    "Run this command again with the client ID and secret it shows.",
);

/// Notice printed before an offline `MusicBrainz` login.
pub const MUSICBRAINZ_OFFLINE_LOGIN_NOTICE: &str =
    "--offline has no separate MusicBrainz validation step; the OAuth exchange still runs.";

/// Help printed before an `AcoustID` login collects anything.
pub const ACOUSTID_LOGIN_HELP: &str = concat!(
    "AcoustID login needs two keys.\n",
    "Register the application key at https://acoustid.org/new-application.\n",
    "Copy your user key from https://acoustid.org/api-key.",
);

/// Help printed before a `MusicBrainz` logout runs.
pub const MUSICBRAINZ_LOGOUT_HELP: &str = concat!(
    "MusicBrainz logout revokes the stored refresh token.\n",
    "To drop the grant entirely, delete the application at ",
    "https://musicbrainz.org/account/applications/register.",
);

/// Help printed before an `AcoustID` logout runs.
pub const ACOUSTID_LOGOUT_HELP: &str = concat!(
    "AcoustID logout removes the local keys only.\n",
    "They keep working until you replace them at https://acoustid.org/api-key.",
);

/// Help printed before a login collects anything.
#[must_use]
pub fn login_help(service: AuthServiceId) -> &'static str {
    match service {
        AuthServiceId::Musicbrainz => MUSICBRAINZ_LOGIN_HELP,
        AuthServiceId::Acoustid => ACOUSTID_LOGIN_HELP,
    }
}

/// Help printed before a logout runs.
#[must_use]
pub fn logout_help(service: AuthServiceId) -> &'static str {
    match service {
        AuthServiceId::Musicbrainz => MUSICBRAINZ_LOGOUT_HELP,
        AuthServiceId::Acoustid => ACOUSTID_LOGOUT_HELP,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::acoustid::{ACOUSTID_APPLICATION_KEY_URL, ACOUSTID_USER_KEY_URL};
    use crate::auth::musicbrainz::MUSICBRAINZ_APP_REGISTRATION_URL;

    #[test]
    fn login_help_names_the_registration_page_and_the_application_type() {
        let musicbrainz = login_help(AuthServiceId::Musicbrainz);
        assert!(
            musicbrainz.contains(MUSICBRAINZ_APP_REGISTRATION_URL),
            "the help must name the registration page: {musicbrainz}"
        );
        assert!(
            musicbrainz.contains("Installed application"),
            "the help must name the type that makes the callback optional: {musicbrainz}"
        );
        assert!(
            !musicbrainz.contains("callback URL http"),
            "the help must not ask for a callback to be registered: {musicbrainz}"
        );

        let acoustid = login_help(AuthServiceId::Acoustid);
        assert!(acoustid.contains(ACOUSTID_APPLICATION_KEY_URL), "{acoustid}");
        assert!(acoustid.contains(ACOUSTID_USER_KEY_URL), "{acoustid}");
    }

    #[test]
    fn logout_help_names_the_page_or_step_that_finishes_the_task() {
        let musicbrainz = logout_help(AuthServiceId::Musicbrainz);
        assert!(
            musicbrainz.contains(MUSICBRAINZ_APP_REGISTRATION_URL),
            "logout help must name the application page: {musicbrainz}"
        );

        let acoustid = logout_help(AuthServiceId::Acoustid);
        assert!(acoustid.contains(ACOUSTID_USER_KEY_URL), "{acoustid}");
    }
}

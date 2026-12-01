//! Help text printed before an auth action prompts for anything.

use super::service::AuthServiceId;

/// Help printed before a `MusicBrainz` login collects anything.
pub const MUSICBRAINZ_LOGIN_HELP: &str = concat!(
    "MusicBrainz login needs an OAuth application.\n",
    "Register one at https://metabrainz.org/profile/applications",
    " with callback URL http://127.0.0.1:49311/callback.\n",
    "After login, check with 'mediapm auth status musicbrainz'.",
);

/// Notice printed before an offline `MusicBrainz` login.
pub const MUSICBRAINZ_OFFLINE_LOGIN_NOTICE: &str =
    "--offline has no separate MusicBrainz validation step; the OAuth exchange still runs.";

/// Help printed before an `AcoustID` login collects anything.
pub const ACOUSTID_LOGIN_HELP: &str = concat!(
    "AcoustID login needs two keys.\n",
    "Register the application key at https://acoustid.org/new-application.\n",
    "Copy your user key from https://acoustid.org/api-key.\n",
    "After login, check with 'mediapm auth status acoustid'.",
);

/// Help printed before a `MusicBrainz` logout runs.
pub const MUSICBRAINZ_LOGOUT_HELP: &str = concat!(
    "MusicBrainz logout revokes the stored refresh token.\n",
    "To revoke access granted before it, delete the application at ",
    "https://metabrainz.org/profile/applications.",
);

/// Help printed before an `AcoustID` logout runs.
pub const ACOUSTID_LOGOUT_HELP: &str = concat!(
    "AcoustID logout removes the local keys only.\n",
    "The keys stay valid until they are replaced at https://acoustid.org/api-key.",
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
    use crate::auth::musicbrainz::{
        MUSICBRAINZ_APP_REGISTRATION_URL, MUSICBRAINZ_CALLBACK_PORT, callback_uri,
    };

    #[test]
    fn login_help_names_the_pages_that_issue_each_credential() {
        let musicbrainz = login_help(AuthServiceId::Musicbrainz);
        assert!(
            musicbrainz.contains(MUSICBRAINZ_APP_REGISTRATION_URL),
            "MusicBrainz login help must name the registration page: {musicbrainz}"
        );
        let callback = callback_uri(MUSICBRAINZ_CALLBACK_PORT);
        assert!(
            musicbrainz.contains(&callback),
            "MusicBrainz login help must name the callback URL: {musicbrainz}"
        );

        let acoustid = login_help(AuthServiceId::Acoustid);
        assert!(
            acoustid.contains(ACOUSTID_APPLICATION_KEY_URL),
            "AcoustID login help must name the application-key page: {acoustid}"
        );
        assert!(
            acoustid.contains(ACOUSTID_USER_KEY_URL),
            "AcoustID login help must name the user-key page: {acoustid}"
        );
    }

    #[test]
    fn logout_help_names_the_page_or_step_that_finishes_the_task() {
        let musicbrainz = logout_help(AuthServiceId::Musicbrainz);
        assert!(
            musicbrainz.contains(MUSICBRAINZ_APP_REGISTRATION_URL),
            "MusicBrainz logout help must name the application page: {musicbrainz}"
        );

        let acoustid = logout_help(AuthServiceId::Acoustid);
        assert!(
            acoustid.contains(ACOUSTID_USER_KEY_URL),
            "AcoustID logout help must name the user-key page: {acoustid}"
        );
    }
}

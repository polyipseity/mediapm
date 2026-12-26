//! Version 4 wire records for the unified auth file.
//!
//! These structs describe the on-disk shape only. Every record is closed: an
//! unknown field or service name fails deserialization rather than being
//! ignored. Domain conversion lives in the parent module. Version 4 replaces
//! the optional `MusicBrainz` token with an optional session whose token is
//! mandatory; a v3 record is migrated into this shape on read.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - This file owns only the version-4 wire records and must never import
//!   unversioned domain structs from outside `versions/`.
//! - A `vX` file may only reference the most recent previous version, and only
//!   for version-to-version migration. This file references `v3` only for
//!   migration.
//! - Latest-version bridging to the unversioned auth domain types is owned by
//!   `versions/mod.rs`.
//! - Files outside `versions/` must interact with the versioned records only
//!   through `versions/mod.rs`, never through a direct `versions::v4` path.
//! - Do not re-export these wire structs. The `versions` module is private and
//!   exposes only the unversioned `decode`/`encode` bridge.

use serde::{Deserialize, Serialize};

use super::v3;

/// Root record of an `auth.json` file at schema version 4.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(
    title = "mediapm auth v4",
    description = "Mediapm auth store (version 4, historical). Generated schema; this file is machine-managed."
)]
pub(super) struct AuthFileV4 {
    /// Integer schema version.
    pub(super) version: u32,
    /// Credentials keyed by service name.
    pub(super) services: ServicesV4,
}

/// Closed set of services that version 4 can store.
#[derive(Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ServicesV4 {
    /// `MusicBrainz` client credentials and optional user session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) musicbrainz: Option<MusicBrainzV4>,
    /// `AcoustID` API credential with both required keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) acoustid: Option<AcoustIdV4>,
}

/// Stored `MusicBrainz` OAuth client credentials and user session.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzV4 {
    /// OAuth client identifier.
    pub(super) client_id: String,
    /// OAuth client secret.
    pub(super) client_secret: String,
    /// User session, absent when no login has completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) session: Option<MusicBrainzSessionV4>,
}

/// Stored `MusicBrainz` session.
///
/// The token is mandatory: a session record without a token is malformed, so
/// the field has no default.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzSessionV4 {
    /// Access token and metadata for the authenticated user.
    pub(super) token: MusicBrainzTokenV4,
}

/// Stored `MusicBrainz` OAuth access token.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzTokenV4 {
    /// Access token used for authenticated requests.
    pub(super) access_token: String,
    /// Refresh token, when the authorization server issued one.
    #[serde(default)]
    pub(super) refresh_token: Option<String>,
    /// Unix timestamp in seconds when the access token expires.
    pub(super) expires_at_unix: u64,
    /// Scopes granted to the access token.
    #[serde(default)]
    pub(super) scopes: Vec<String>,
    /// Token type, defaulting to `Bearer` when omitted.
    #[serde(default = "default_token_type")]
    pub(super) token_type: String,
    /// Account name the token belongs to, when the login could read it.
    #[serde(default)]
    pub(super) username: Option<String>,
}

/// Stored `AcoustID` API credentials: the application key and the user key.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct AcoustIdV4 {
    /// Application API key, sent as `client`.
    pub(super) api_key: String,
    /// User API key, sent as `user`. No default: a record without it is not
    /// a record this build can use, and an empty string is the honest value
    /// for a v1 file that never had one.
    pub(super) user_api_key: String,
}

/// Default token type for records that omit `token_type`.
fn default_token_type() -> String {
    "Bearer".to_owned()
}

/// Returns the JSON Schema for the mediapm auth v4 wire record.
pub(super) fn json_schema_value() -> serde_json::Value {
    let mut value =
        serde_json::to_value(schemars::schema_for!(AuthFileV4)).expect("auth v4 schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert("title".to_owned(), serde_json::Value::String("mediapm auth v4".to_owned()));
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Mediapm auth store (version 4, historical). Generated schema; this file is machine-managed."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({"type":"integer","const":4,"format":"uint32","minimum":0,"description":"Integer schema version."}),
            );
        }
    }
    value
}

impl From<v3::AuthFileV3> for AuthFileV4 {
    fn from(old: v3::AuthFileV3) -> Self {
        Self {
            version: super::AUTH_FILE_VERSION,
            services: ServicesV4 {
                musicbrainz: old.services.musicbrainz.map(|service| MusicBrainzV4 {
                    client_id: service.client_id,
                    client_secret: service.client_secret,
                    session: service.token.map(|token| MusicBrainzSessionV4 {
                        token: MusicBrainzTokenV4 {
                            access_token: token.access_token,
                            refresh_token: token.refresh_token,
                            expires_at_unix: token.expires_at_unix,
                            scopes: token.scopes,
                            token_type: token.token_type,
                            username: token.username,
                        },
                    }),
                }),
                acoustid: old.services.acoustid.map(|service| AcoustIdV4 {
                    api_key: service.api_key,
                    user_api_key: service.user_api_key,
                }),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_v4_rejects_unknown_fields() {
        let json = r#"{"version":4,"services":{},"surprise":true}"#;
        assert!(serde_json::from_str::<AuthFileV4>(json).is_err());
    }

    #[test]
    fn auth_v4_rejects_unknown_services() {
        let json = r#"{"version":4,"services":{"lastfm":{"api_key":"x"}}}"#;
        assert!(serde_json::from_str::<AuthFileV4>(json).is_err());
    }

    #[test]
    fn auth_v4_rejects_a_non_integer_version() {
        let json = r#"{"version":4.5,"services":{}}"#;
        assert!(serde_json::from_str::<AuthFileV4>(json).is_err());
    }

    #[test]
    fn auth_v4_rejects_a_session_without_a_token() {
        let json = concat!(
            r#"{"version":4,"services":{"musicbrainz":{"#,
            r#""client_id":"id","client_secret":"secret","session":{}}}}"#,
        );
        let error =
            serde_json::from_str::<AuthFileV4>(json).err().expect("session without token fails");
        assert!(error.to_string().contains("token"), "{error}");
    }
}

//! Version 3 wire records for the unified auth file.
//!
//! These structs describe the on-disk shape only. Every record is closed: an
//! unknown field or service name fails deserialization rather than being
//! ignored. Domain conversion lives in the parent module. Version 3 adds the
//! optional `MusicBrainz` account name; a v2 file is migrated into this shape
//! on read with no name.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - This file owns only the version-3 wire records and must never import
//!   unversioned domain structs from outside `versions/`.
//! - A `vX` file may only reference the most recent previous version, and only
//!   for version-to-version migration. This file references `v2` only for
//!   migration.
//! - Latest-version bridging to the unversioned auth domain types is owned by
//!   `versions/mod.rs`.
//! - Files outside `versions/` must interact with the versioned records only
//!   through `versions/mod.rs`, never through a direct `versions::v3` path.
//! - Do not re-export these wire structs. The `versions` module is private and
//!   exposes only the unversioned `decode`/`encode` bridge.

use serde::{Deserialize, Serialize};

use super::v2;

/// Root record of an `auth.json` file at schema version 3.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(
    title = "mediapm auth v3",
    description = "Mediapm auth store (version 3, historical). Generated schema; this file is machine-managed."
)]
pub(super) struct AuthFileV3 {
    /// Integer schema version.
    pub(super) version: u32,
    /// Credentials keyed by service name.
    pub(super) services: ServicesV3,
}

/// Closed set of services that version 3 can store.
#[derive(Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ServicesV3 {
    /// `MusicBrainz` client credentials and optional user token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) musicbrainz: Option<MusicBrainzV3>,
    /// `AcoustID` API credential with both required keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) acoustid: Option<AcoustIdV3>,
}

/// Stored `MusicBrainz` OAuth client credentials and user token.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzV3 {
    /// OAuth client identifier.
    pub(super) client_id: String,
    /// OAuth client secret.
    pub(super) client_secret: String,
    /// User token, absent when no login has completed.
    #[serde(default)]
    pub(super) token: Option<MusicBrainzTokenV3>,
}

/// Stored `MusicBrainz` OAuth access token.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzTokenV3 {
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
    #[serde(default = "v2::default_token_type")]
    pub(super) token_type: String,
    /// Account name the token belongs to, when the login could read it.
    #[serde(default)]
    pub(super) username: Option<String>,
}

/// Stored `AcoustID` API credentials: the application key and the user key.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct AcoustIdV3 {
    /// Application API key, sent as `client`.
    pub(super) api_key: String,
    /// User API key, sent as `user`. No default: a record without it is not
    /// a record this build can use, and an empty string is the honest value
    /// for a v1 file that never had one.
    pub(super) user_api_key: String,
}

/// Returns the JSON Schema for the mediapm auth v3 wire record.
pub(super) fn json_schema_value() -> serde_json::Value {
    let mut value =
        serde_json::to_value(schemars::schema_for!(AuthFileV3)).expect("auth v3 schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert("title".to_owned(), serde_json::Value::String("mediapm auth v3".to_owned()));
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Mediapm auth store (version 3, historical). Generated schema; this file is machine-managed."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({"type":"integer","const":3,"format":"uint32","minimum":0,"description":"Integer schema version."}),
            );
        }
    }
    value
}

impl From<v2::AuthFileV2> for AuthFileV3 {
    fn from(old: v2::AuthFileV2) -> Self {
        Self {
            version: super::AUTH_FILE_VERSION,
            services: ServicesV3 {
                musicbrainz: old.services.musicbrainz.map(|service| MusicBrainzV3 {
                    client_id: service.client_id,
                    client_secret: service.client_secret,
                    token: service.token.map(|token| MusicBrainzTokenV3 {
                        access_token: token.access_token,
                        refresh_token: token.refresh_token,
                        expires_at_unix: token.expires_at_unix,
                        scopes: token.scopes,
                        token_type: token.token_type,
                        username: None,
                    }),
                }),
                acoustid: old.services.acoustid.map(|service| AcoustIdV3 {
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
    fn auth_v3_rejects_unknown_fields() {
        let json = r#"{"version":3,"services":{},"surprise":true}"#;
        assert!(serde_json::from_str::<AuthFileV3>(json).is_err());
    }

    #[test]
    fn auth_v3_rejects_unknown_services() {
        let json = r#"{"version":3,"services":{"lastfm":{"api_key":"x"}}}"#;
        assert!(serde_json::from_str::<AuthFileV3>(json).is_err());
    }

    #[test]
    fn auth_v3_rejects_a_non_integer_version() {
        let json = r#"{"version":3.5,"services":{}}"#;
        assert!(serde_json::from_str::<AuthFileV3>(json).is_err());
    }

    #[test]
    fn auth_v3_rejects_a_record_without_a_user_key() {
        let json = r#"{"version":3,"services":{"acoustid":{"api_key":"x"}}}"#;
        let error =
            serde_json::from_str::<AuthFileV3>(json).err().expect("the user key is required");
        assert!(error.to_string().contains("user_api_key"), "{error}");
    }
}

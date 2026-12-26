//! Version 5 wire records for the unified auth file.
//!
//! These structs describe the on-disk shape only. Every record is closed: an
//! unknown field or service name fails deserialization rather than being
//! ignored. Domain conversion lives in the parent module. Version 5 moves the
//! `MusicBrainz` account name out of the token and into a typed file-level
//! cache map; a v4 record is migrated into this shape on read.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - This file owns only the version-5 wire records and must never import
//!   unversioned domain structs from outside `versions/`.
//! - A `vX` file may only reference the most recent previous version, and only
//!   for version-to-version migration. This file references `v4` only for
//!   migration.
//! - Latest-version bridging to the unversioned auth domain types is owned by
//!   `versions/mod.rs`.
//! - Files outside `versions/` must interact with the versioned records only
//!   through `versions/mod.rs`, never through a direct `versions::v5` path.
//! - Do not re-export these wire structs. The `versions` module is private and
//!   exposes only the unversioned `decode`/`encode` bridge.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::v4;

/// Root record of an `auth.json` file at schema version 5.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(
    title = "mediapm auth v5",
    description = "Mediapm auth store (version 5, historical). Generated schema; this file is machine-managed."
)]
pub(super) struct AuthFileV5 {
    /// Integer schema version.
    pub(super) version: u32,
    /// Credentials keyed by service name.
    pub(super) services: ServicesV5,
    /// Typed file-level cache entries, absent when no cache entry is stored.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) cache: BTreeMap<AuthCacheKeyV5, AuthCacheEntryV5>,
}

/// Closed set of cache keys that version 5 can store.
///
/// Every cache key is declared here so an unknown key fails deserialization
/// instead of being silently carried as opaque data.
#[derive(
    Clone, Copy, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord, schemars::JsonSchema,
)]
pub(super) enum AuthCacheKeyV5 {
    /// Cached `MusicBrainz` account identity.
    #[serde(rename = "musicbrainz.identity")]
    MusicBrainzIdentity,
}

/// One versioned cache entry: a key-shaped value and its expiry.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct AuthCacheEntryV5 {
    /// The key-specific cached value, interpreted by the version bridge.
    pub(super) value: serde_json::Value,
    /// Unix timestamp in seconds at or after which the value is stale.
    pub(super) expires_at_unix: u64,
}

/// Closed set of services that version 5 can store.
#[derive(Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ServicesV5 {
    /// `MusicBrainz` client credentials and optional user session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) musicbrainz: Option<MusicBrainzV5>,
    /// `AcoustID` API credential with both required keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) acoustid: Option<AcoustIdV5>,
}

/// Stored `MusicBrainz` OAuth client credentials and user session.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzV5 {
    /// OAuth client identifier.
    pub(super) client_id: String,
    /// OAuth client secret.
    pub(super) client_secret: String,
    /// User session, absent when no login has completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) session: Option<MusicBrainzSessionV5>,
}

/// Stored `MusicBrainz` session.
///
/// The token is mandatory: a session record without a token is malformed, so
/// the field has no default.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzSessionV5 {
    /// Access token and metadata for the authenticated user.
    pub(super) token: MusicBrainzTokenV5,
}

/// Stored `MusicBrainz` OAuth access token.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzTokenV5 {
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
}

/// Stored `AcoustID` API credentials: the application key and the user key.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct AcoustIdV5 {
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

/// Returns the JSON Schema for the mediapm auth v5 wire record.
pub(super) fn json_schema_value() -> serde_json::Value {
    let mut value =
        serde_json::to_value(schemars::schema_for!(AuthFileV5)).expect("auth v5 schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert("title".to_owned(), serde_json::Value::String("mediapm auth v5".to_owned()));
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Mediapm auth store (version 5, historical). Generated schema; this file is machine-managed."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({"type":"integer","const":5,"format":"uint32","minimum":0,"description":"Integer schema version."}),
            );
        }
    }
    value
}

impl From<v4::AuthFileV4> for AuthFileV5 {
    fn from(old: v4::AuthFileV4) -> Self {
        let mut cache = BTreeMap::new();
        let musicbrainz = old.services.musicbrainz.map(|service| {
            let username = service
                .session
                .as_ref()
                .and_then(|session| session.token.username.as_deref())
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_owned);
            if let Some(username) = username {
                // `0` is already expired at every real timestamp, so the next
                // command refreshes it. A name whose age is unknown is recorded
                // as stale rather than given an invented freshness window.
                cache.insert(
                    AuthCacheKeyV5::MusicBrainzIdentity,
                    AuthCacheEntryV5 {
                        value: serde_json::json!({ "username": username }),
                        expires_at_unix: 0,
                    },
                );
            }
            MusicBrainzV5 {
                client_id: service.client_id,
                client_secret: service.client_secret,
                session: service.session.map(|session| MusicBrainzSessionV5 {
                    token: MusicBrainzTokenV5 {
                        access_token: session.token.access_token,
                        refresh_token: session.token.refresh_token,
                        expires_at_unix: session.token.expires_at_unix,
                        scopes: session.token.scopes,
                        token_type: session.token.token_type,
                    },
                }),
            }
        });
        Self {
            version: super::AUTH_FILE_VERSION,
            services: ServicesV5 {
                musicbrainz,
                acoustid: old.services.acoustid.map(|service| AcoustIdV5 {
                    api_key: service.api_key,
                    user_api_key: service.user_api_key,
                }),
            },
            cache,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_v5_rejects_unknown_fields() {
        let json = r#"{"version":5,"services":{},"surprise":true}"#;
        assert!(serde_json::from_str::<AuthFileV5>(json).is_err());
    }

    #[test]
    fn auth_v5_rejects_unknown_services() {
        let json = r#"{"version":5,"services":{"lastfm":{"api_key":"x"}}}"#;
        assert!(serde_json::from_str::<AuthFileV5>(json).is_err());
    }

    #[test]
    fn auth_v5_rejects_a_non_integer_version() {
        let json = r#"{"version":5.5,"services":{}}"#;
        assert!(serde_json::from_str::<AuthFileV5>(json).is_err());
    }

    #[test]
    fn auth_v5_rejects_a_session_without_a_token() {
        let json = concat!(
            r#"{"version":5,"services":{"musicbrainz":{"#,
            r#""client_id":"id","client_secret":"secret","session":{}}}}"#,
        );
        let error =
            serde_json::from_str::<AuthFileV5>(json).err().expect("session without token fails");
        assert!(error.to_string().contains("token"), "{error}");
    }
}

//! Version 6 wire records for the unified auth file.
//!
//! These structs describe the on-disk shape only. Every record is closed: an
//! unknown field or service name fails deserialization rather than being
//! ignored. Domain conversion lives in the parent module. Version 6 adds the
//! `github` service: a personal access token plus the account login it belongs
//! to. A v5 record is migrated into this shape on read, with no `github`
//! record.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - This file owns only the version-6 wire records and must never import
//!   unversioned domain structs from outside `versions/`.
//! - A `vX` file may only reference the most recent previous version, and only
//!   for version-to-version migration. This file references `v5` only for
//!   migration.
//! - Latest-version bridging to the unversioned auth domain types is owned by
//!   `versions/mod.rs`.
//! - Files outside `versions/` must interact with the versioned records only
//!   through `versions/mod.rs`, never through a direct `versions::v6` path.
//! - Do not re-export these wire structs. The `versions` module is private and
//!   exposes only the unversioned `decode`/`encode` bridge.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::v5;

/// Root record of an `auth.json` file at schema version 6.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(
    title = "mediapm auth v6",
    description = "Mediapm unified credential store (version 6). Generated schema; edit auth.json via mediapm auth commands, not this file."
)]
pub(super) struct AuthFileV6 {
    /// JSON Schema reference (relative path). Accepted and emitted by mediapm.
    #[serde(default, rename = "$schema", skip_serializing_if = "Option::is_none")]
    #[schemars(rename = "$schema")]
    pub(super) schema: Option<String>,
    /// Integer schema version.
    pub(super) version: u32,
    /// Credentials keyed by service name.
    pub(super) services: ServicesV6,
    /// Typed file-level cache entries, absent when no cache entry is stored.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) cache: BTreeMap<AuthCacheKeyV6, AuthCacheEntryV6>,
}

/// Closed set of cache keys that version 6 can store.
///
/// Every cache key is declared here so an unknown key fails deserialization
/// instead of being silently carried as opaque data.
#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord, JsonSchema)]
pub(super) enum AuthCacheKeyV6 {
    /// Cached `MusicBrainz` account identity.
    #[serde(rename = "musicbrainz.identity")]
    MusicBrainzIdentity,
}

/// One versioned cache entry: a key-shaped value and its expiry.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct AuthCacheEntryV6 {
    /// The key-specific cached value, interpreted by the version bridge.
    pub(super) value: serde_json::Value,
    /// Unix timestamp in seconds at or after which the value is stale.
    pub(super) expires_at_unix: u64,
}

/// Closed per-key value record for the `musicbrainz.identity` cache slot.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzIdentityV6 {
    /// Account name reported by the `MusicBrainz` userinfo endpoint.
    pub(super) username: String,
}

/// Closed set of services that version 6 can store.
#[derive(Clone, Default, Deserialize, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ServicesV6 {
    /// `MusicBrainz` client credentials and optional user session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) musicbrainz: Option<MusicBrainzV6>,
    /// `AcoustID` API credential with both required keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) acoustid: Option<AcoustIdV6>,
    /// `GitHub` personal access token and its account login.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) github: Option<GitHubV6>,
}

/// Stored `MusicBrainz` OAuth client credentials and user session.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzV6 {
    /// OAuth client identifier.
    pub(super) client_id: String,
    /// OAuth client secret.
    pub(super) client_secret: String,
    /// User session, absent when no login has completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) session: Option<MusicBrainzSessionV6>,
}

/// Stored `MusicBrainz` session.
///
/// The token is mandatory: a session record without a token is malformed, so
/// the field has no default.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzSessionV6 {
    /// Access token and metadata for the authenticated user.
    pub(super) token: MusicBrainzTokenV6,
}

/// Stored `MusicBrainz` OAuth access token.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzTokenV6 {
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
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct AcoustIdV6 {
    /// Application API key, sent as `client`.
    pub(super) api_key: String,
    /// User API key, sent as `user`. No default: a record without it is not
    /// a record this build can use, and an empty string is the honest value
    /// for a v1 file that never had one.
    pub(super) user_api_key: String,
}

/// Stored `GitHub` personal access token and the account login it belongs to.
///
/// Both fields are mandatory. An empty login records an offline login whose
/// token was never verified, so the field stays a `String` rather than an
/// `Option` that could be confused with an absent record.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct GitHubV6 {
    /// Personal access token sent as a bearer credential.
    pub(super) token: String,
    /// Account login reported by `GET https://api.github.com/user`.
    pub(super) login: String,
}

/// Default token type for records that omit `token_type`.
fn default_token_type() -> String {
    "Bearer".to_owned()
}

/// Returns the JSON Schema for the mediapm auth v6 wire record.
pub(super) fn json_schema_value() -> serde_json::Value {
    let mut value =
        serde_json::to_value(schemars::schema_for!(AuthFileV6)).expect("auth v6 schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert("title".to_owned(), serde_json::Value::String("mediapm auth v6".to_owned()));
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Mediapm unified credential store (version 6). Generated schema; edit auth.json via mediapm auth commands, not this file."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({"type":"integer","const":6,"format":"uint32","minimum":0,"description":"Integer schema version."}),
            );
        }
    }
    value
}

impl From<v5::AuthFileV5> for AuthFileV6 {
    fn from(old: v5::AuthFileV5) -> Self {
        let cache = old
            .cache
            .into_iter()
            .map(|(key, entry)| {
                let key = match key {
                    v5::AuthCacheKeyV5::MusicBrainzIdentity => AuthCacheKeyV6::MusicBrainzIdentity,
                };
                (
                    key,
                    AuthCacheEntryV6 { value: entry.value, expires_at_unix: entry.expires_at_unix },
                )
            })
            .collect();
        Self {
            schema: None,
            version: super::AUTH_FILE_VERSION,
            services: ServicesV6 {
                musicbrainz: old.services.musicbrainz.map(|service| MusicBrainzV6 {
                    client_id: service.client_id,
                    client_secret: service.client_secret,
                    session: service.session.map(|session| MusicBrainzSessionV6 {
                        token: MusicBrainzTokenV6 {
                            access_token: session.token.access_token,
                            refresh_token: session.token.refresh_token,
                            expires_at_unix: session.token.expires_at_unix,
                            scopes: session.token.scopes,
                            token_type: session.token.token_type,
                        },
                    }),
                }),
                acoustid: old.services.acoustid.map(|service| AcoustIdV6 {
                    api_key: service.api_key,
                    user_api_key: service.user_api_key,
                }),
                github: None,
            },
            cache,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_v6_rejects_unknown_fields() {
        let json = r#"{"version":6,"services":{},"surprise":true}"#;
        assert!(serde_json::from_str::<AuthFileV6>(json).is_err());
    }

    #[test]
    fn auth_v6_rejects_unknown_services() {
        let json = r#"{"version":6,"services":{"lastfm":{"api_key":"x"}}}"#;
        assert!(serde_json::from_str::<AuthFileV6>(json).is_err());
    }

    #[test]
    fn auth_v6_rejects_a_non_integer_version() {
        let json = r#"{"version":6.5,"services":{}}"#;
        assert!(serde_json::from_str::<AuthFileV6>(json).is_err());
    }

    #[test]
    fn auth_v6_rejects_a_session_without_a_token() {
        let json = concat!(
            r#"{"version":6,"services":{"musicbrainz":{"#,
            r#""client_id":"id","client_secret":"secret","session":{}}}}"#,
        );
        let error =
            serde_json::from_str::<AuthFileV6>(json).err().expect("session without token fails");
        assert!(error.to_string().contains("token"), "{error}");
    }

    #[test]
    fn auth_v6_rejects_an_unknown_github_field() {
        let json = concat!(
            r#"{"version":6,"services":{"github":{"token":"t","#,
            r#""login":"octocat","scope":"repo"}}}"#,
        );
        assert!(serde_json::from_str::<AuthFileV6>(json).is_err());
    }

    #[test]
    fn auth_v6_rejects_a_github_record_missing_the_login() {
        let json = r#"{"version":6,"services":{"github":{"token":"t"}}}"#;
        let error =
            serde_json::from_str::<AuthFileV6>(json).err().expect("a missing login must fail");
        assert!(error.to_string().contains("login"), "{error}");
    }

    #[test]
    fn auth_v6_rejects_a_non_string_github_token() {
        let json = r#"{"version":6,"services":{"github":{"token":42,"login":"octocat"}}}"#;
        assert!(serde_json::from_str::<AuthFileV6>(json).is_err());
    }

    #[test]
    fn a_v5_record_migrates_without_a_github_service() {
        let old: v5::AuthFileV5 = serde_json::from_str(
            r#"{"version":5,"services":{"acoustid":{"api_key":"k","user_api_key":"u"}}}"#,
        )
        .expect("v5 record");
        let migrated = AuthFileV6::from(old);
        assert_eq!(migrated.version, super::super::AUTH_FILE_VERSION);
        assert!(migrated.services.github.is_none());
        assert_eq!(migrated.services.acoustid.expect("acoustid survives").api_key, "k");
    }
}

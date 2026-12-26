//! Version 1 wire records for the unified auth file.
//!
//! These structs describe the on-disk shape only. Every record is closed: an
//! unknown field or service name fails deserialization rather than being
//! ignored. Domain conversion lives in the parent module.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - This file owns only the version-1 wire records and must never import
//!   unversioned domain structs from outside `versions/`.
//! - A `vX` file may only reference the most recent previous version, and only
//!   for version-to-version migration. Version 1 is the first rung and has no
//!   previous version to reference.
//! - Latest-version bridging to the unversioned auth domain types is owned by
//!   `versions/mod.rs`.
//! - Files outside `versions/` must interact with the versioned records only
//!   through `versions/mod.rs`, never through a direct `versions::v1` path.
//! - Do not re-export these wire structs. The `versions` module is private and
//!   exposes only the unversioned `decode`/`encode` bridge.

use serde::{Deserialize, Serialize};

/// Root record of an `auth.json` file at schema version 1.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(
    title = "mediapm auth v1",
    description = "Mediapm auth store (version 1, historical). Generated schema; this file is machine-managed."
)]
pub(super) struct AuthFileV1 {
    /// Integer schema version.
    pub(super) version: u32,
    /// Credentials keyed by service name.
    pub(super) services: ServicesV1,
}

/// Closed set of services that version 1 can store.
#[derive(Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ServicesV1 {
    /// `MusicBrainz` client credentials and optional user token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) musicbrainz: Option<MusicBrainzV1>,
    /// `AcoustID` API credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) acoustid: Option<AcoustIdV1>,
}

/// Stored `MusicBrainz` OAuth client credentials and user token.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzV1 {
    /// OAuth client identifier.
    pub(super) client_id: String,
    /// OAuth client secret.
    pub(super) client_secret: String,
    /// User token, absent when no login has completed.
    #[serde(default)]
    pub(super) token: Option<MusicBrainzTokenV1>,
}

/// Stored `MusicBrainz` OAuth access token.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MusicBrainzTokenV1 {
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

/// Stored `AcoustID` API credential.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct AcoustIdV1 {
    /// `AcoustID` API key.
    pub(super) api_key: String,
}

/// Default token type for records that omit `token_type`.
fn default_token_type() -> String {
    "Bearer".to_owned()
}

/// Returns the JSON Schema for the mediapm auth v1 wire record.
pub(super) fn json_schema_value() -> serde_json::Value {
    let mut value =
        serde_json::to_value(schemars::schema_for!(AuthFileV1)).expect("auth v1 schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert("title".to_owned(), serde_json::Value::String("mediapm auth v1".to_owned()));
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Mediapm auth store (version 1, historical). Generated schema; this file is machine-managed."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({"type":"integer","const":1,"format":"uint32","minimum":0,"description":"Integer schema version."}),
            );
        }
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_v1_rejects_unknown_fields() {
        let json = r#"{"version":1,"services":{},"surprise":true}"#;
        assert!(serde_json::from_str::<AuthFileV1>(json).is_err());
    }

    #[test]
    fn auth_v1_rejects_unknown_services() {
        let json = r#"{"version":1,"services":{"lastfm":{"api_key":"x"}}}"#;
        assert!(serde_json::from_str::<AuthFileV1>(json).is_err());
    }

    #[test]
    fn auth_v1_rejects_a_non_integer_version() {
        let json = r#"{"version":1.5,"services":{}}"#;
        assert!(serde_json::from_str::<AuthFileV1>(json).is_err());
    }
}

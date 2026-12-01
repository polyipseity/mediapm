//! Serialization bridge between versioned auth wire records and domain types.
//!
//! This is the only module that knows both representations: callers work with
//! [`AuthFile`], while disk bytes always carry an integer schema version.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - `vX.rs` files own only version-local wire records and must never import
//!   unversioned domain structs from outside `versions/`.
//! - A `vX` file may only reference the most recent previous version, and only
//!   for version-to-version migration.
//! - This `mod.rs` is the only place where versioned auth records are bridged
//!   to unversioned domain types, through `decode` and `encode`.
//! - Files outside `versions/` must interact with the versioned records only
//!   through this module's `decode`/`encode` entry points, never through a
//!   direct `versions::vX` path.
//! - Do not re-export `versions::vX` structs. The `versions` module is private
//!   to `auth`, and its wire types stay inside this directory.

mod v1;
mod v2;
mod v3;

use serde::Deserialize;

use super::error::AuthError;
use super::store::{
    AcoustIdCredential, AuthFile, AuthServices, MusicBrainzCredential, MusicBrainzToken,
};

/// The single auth file schema version this build reads and writes.
pub(super) const AUTH_FILE_VERSION: u32 = 3;

/// Version field read before selecting a wire schema.
#[derive(Deserialize)]
struct VersionOnly {
    /// Integer schema version in the file.
    version: u32,
}

/// Decodes auth file bytes into unversioned domain types.
///
/// # Errors
///
/// Returns [`AuthError::UnknownVersion`] for any version outside 1 to 3 and
/// [`AuthError::Decode`] for malformed or unexpected records.
pub(super) fn decode(bytes: &[u8]) -> Result<AuthFile, AuthError> {
    let declared: VersionOnly = serde_json::from_slice(bytes)
        .map_err(|source| AuthError::Decode { detail: source.to_string() })?;
    let wire = match declared.version {
        1 => {
            let old: v1::AuthFileV1 = serde_json::from_slice(bytes)
                .map_err(|source| AuthError::Decode { detail: source.to_string() })?;
            v3::AuthFileV3::from(migrate_v1_to_v2(old))
        }
        2 => {
            let old: v2::AuthFileV2 = serde_json::from_slice(bytes)
                .map_err(|source| AuthError::Decode { detail: source.to_string() })?;
            v3::AuthFileV3::from(old)
        }
        AUTH_FILE_VERSION => serde_json::from_slice(bytes)
            .map_err(|source| AuthError::Decode { detail: source.to_string() })?,
        other => return Err(AuthError::UnknownVersion(other)),
    };
    Ok(AuthFile {
        services: AuthServices {
            musicbrainz: wire.services.musicbrainz.map(|service| MusicBrainzCredential {
                client_id: service.client_id,
                client_secret: service.client_secret,
                token: service.token.map(|token| MusicBrainzToken {
                    access_token: token.access_token,
                    refresh_token: token.refresh_token,
                    expires_at_unix: token.expires_at_unix,
                    scopes: token.scopes,
                    token_type: token.token_type,
                    username: token.username,
                }),
            }),
            acoustid: wire.services.acoustid.map(|service| AcoustIdCredential {
                api_key: service.api_key,
                user_api_key: service.user_api_key,
            }),
        },
    })
}

/// Carries a v1 record into the v2 shape, leaving the user key empty.
///
/// A v1 file could never send a user key, so an empty string records that fact
/// instead of inventing a value. The next non-offline login check surfaces the
/// missing half without losing the application key.
fn migrate_v1_to_v2(old: v1::AuthFileV1) -> v2::AuthFileV2 {
    v2::AuthFileV2 {
        version: AUTH_FILE_VERSION,
        services: v2::ServicesV2 {
            musicbrainz: old.services.musicbrainz.map(|service| v2::MusicBrainzV2 {
                client_id: service.client_id,
                client_secret: service.client_secret,
                token: service.token.map(|token| v2::MusicBrainzTokenV2 {
                    access_token: token.access_token,
                    refresh_token: token.refresh_token,
                    expires_at_unix: token.expires_at_unix,
                    scopes: token.scopes,
                    token_type: token.token_type,
                }),
            }),
            acoustid: old.services.acoustid.map(|service| v2::AcoustIdV2 {
                api_key: service.api_key,
                user_api_key: String::new(),
            }),
        },
    }
}

/// Encodes domain types as pretty version-3 JSON terminated by a newline.
///
/// # Errors
///
/// Returns [`AuthError::Encode`] if serialization fails.
pub(super) fn encode(auth: &AuthFile) -> Result<Vec<u8>, AuthError> {
    let wire = v3::AuthFileV3 {
        version: AUTH_FILE_VERSION,
        services: v3::ServicesV3 {
            musicbrainz: auth.services.musicbrainz.as_ref().map(|service| v3::MusicBrainzV3 {
                client_id: service.client_id.clone(),
                client_secret: service.client_secret.clone(),
                token: service.token.as_ref().map(|token| v3::MusicBrainzTokenV3 {
                    access_token: token.access_token.clone(),
                    refresh_token: token.refresh_token.clone(),
                    expires_at_unix: token.expires_at_unix,
                    scopes: token.scopes.clone(),
                    token_type: token.token_type.clone(),
                    username: token.username.clone(),
                }),
            }),
            acoustid: auth.services.acoustid.as_ref().map(|service| v3::AcoustIdV3 {
                api_key: service.api_key.clone(),
                user_api_key: service.user_api_key.clone(),
            }),
        },
    };
    let mut bytes = serde_json::to_vec_pretty(&wire)
        .map_err(|source| AuthError::Encode { detail: source.to_string() })?;
    bytes.push(b'\n');
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_decode_rejects_an_unknown_version() {
        let error = decode(br#"{"version":4,"services":{}}"#).expect_err("version 4 must fail");
        assert!(matches!(error, AuthError::UnknownVersion(4)), "{error:?}");
    }

    #[test]
    fn a_v1_file_loads_with_an_empty_user_key() {
        let bytes = br#"{"version":1,"services":{"acoustid":{"api_key":"old-key"}}}"#;
        let auth = decode(bytes).expect("a v1 file still loads");
        let acoustid = auth.services.acoustid.expect("the record survives");
        assert_eq!(acoustid.api_key, "old-key");
        assert_eq!(acoustid.user_api_key, "", "the missing half is empty, not guessed");
    }

    #[test]
    fn a_v2_record_without_a_user_key_fails_to_decode() {
        let bytes = br#"{"version":2,"services":{"acoustid":{"api_key":"k"}}}"#;
        let error = decode(bytes).expect_err("absent is not the same as empty");
        assert!(matches!(error, AuthError::Decode { .. }), "{error:?}");
    }

    #[test]
    fn a_v2_file_round_trips_both_keys() {
        let auth = AuthFile {
            services: AuthServices {
                musicbrainz: None,
                acoustid: Some(AcoustIdCredential {
                    api_key: "application".to_owned(),
                    user_api_key: "user".to_owned(),
                }),
            },
        };
        let bytes = encode(&auth).expect("encode");
        assert!(bytes.windows(9).any(|w| w == b"\"version\""), "version field present");
        assert_eq!(decode(&bytes).expect("decode"), auth);
    }

    #[test]
    fn auth_round_trip_keeps_every_service() {
        let auth = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client-id-value".to_owned(),
                    client_secret: "client-secret-value".to_owned(),
                    token: Some(MusicBrainzToken {
                        access_token: "access-value".to_owned(),
                        refresh_token: Some("refresh-value".to_owned()),
                        expires_at_unix: 1_790_000_000,
                        scopes: vec!["profile".to_owned()],
                        token_type: "Bearer".to_owned(),
                        username: None,
                    }),
                }),
                acoustid: Some(AcoustIdCredential {
                    api_key: "api-key-value".to_owned(),
                    user_api_key: "user-key-value".to_owned(),
                }),
            },
        };
        let bytes = encode(&auth).expect("encode");
        assert!(bytes.ends_with(b"\n"), "auth file ends with a newline");
        assert_eq!(decode(&bytes).expect("decode"), auth);
        let debug = format!("{auth:?}");
        for secret in [
            "client-secret-value",
            "access-value",
            "refresh-value",
            "api-key-value",
            "user-key-value",
        ] {
            assert!(!debug.contains(secret), "debug output contains a secret: {secret}");
        }
    }

    #[test]
    fn a_v2_file_migrates_to_v3_without_an_account_name() {
        let bytes = br#"{"version":2,"services":{"musicbrainz":{"client_id":"id","client_secret":"secret","token":{"access_token":"a","expires_at_unix":10}}}}"#;
        let auth = decode(bytes).expect("a v2 file still loads");
        let token = auth.services.musicbrainz.expect("record").token.expect("token");
        assert_eq!(token.username, None, "a v2 file never recorded an account name");
        assert_eq!(token.access_token, "a");
    }

    #[test]
    fn a_v3_record_round_trips_the_account_name() {
        assert_eq!(AUTH_FILE_VERSION, 3, "the account name is a v3 field");
        let auth = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "id".to_owned(),
                    client_secret: "secret".to_owned(),
                    token: Some(MusicBrainzToken {
                        access_token: "a".to_owned(),
                        refresh_token: None,
                        expires_at_unix: 10,
                        scopes: Vec::new(),
                        token_type: "Bearer".to_owned(),
                        username: Some("alice".to_owned()),
                    }),
                }),
                acoustid: None,
            },
        };
        let bytes = encode(&auth).expect("encode");
        assert_eq!(decode(&bytes).expect("decode"), auth);
    }
}

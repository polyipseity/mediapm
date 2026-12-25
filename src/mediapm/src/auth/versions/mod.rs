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
mod v4;
mod v5;
mod v6;

use serde::Deserialize;

use super::error::AuthError;
use super::store::{
    AcoustIdCredential, AuthCache, AuthFile, AuthServices, CacheEntry, GitHubCredential,
    MusicBrainzCredential, MusicBrainzIdentity, MusicBrainzSession, MusicBrainzToken,
};

/// The single auth file schema version this build reads and writes.
pub(super) const AUTH_FILE_VERSION: u32 = 6;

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
/// Returns [`AuthError::UnknownVersion`] for any version outside 1 to 6 and
/// [`AuthError::Decode`] for malformed or unexpected records.
pub(super) fn decode(bytes: &[u8]) -> Result<AuthFile, AuthError> {
    let declared: VersionOnly = serde_json::from_slice(bytes)
        .map_err(|source| AuthError::Decode { detail: source.to_string() })?;
    let wire = match declared.version {
        1 => {
            let old: v1::AuthFileV1 = serde_json::from_slice(bytes)
                .map_err(|source| AuthError::Decode { detail: source.to_string() })?;
            v6::AuthFileV6::from(v5::AuthFileV5::from(v4::AuthFileV4::from(v3::AuthFileV3::from(
                migrate_v1_to_v2(old),
            ))))
        }
        2 => {
            let old: v2::AuthFileV2 = serde_json::from_slice(bytes)
                .map_err(|source| AuthError::Decode { detail: source.to_string() })?;
            v6::AuthFileV6::from(v5::AuthFileV5::from(v4::AuthFileV4::from(v3::AuthFileV3::from(
                old,
            ))))
        }
        3 => {
            let old: v3::AuthFileV3 = serde_json::from_slice(bytes)
                .map_err(|source| AuthError::Decode { detail: source.to_string() })?;
            v6::AuthFileV6::from(v5::AuthFileV5::from(v4::AuthFileV4::from(old)))
        }
        4 => {
            let old: v4::AuthFileV4 = serde_json::from_slice(bytes).map_err(|source| {
                session_without_token_error(bytes)
                    .unwrap_or_else(|| AuthError::Decode { detail: source.to_string() })
            })?;
            v6::AuthFileV6::from(v5::AuthFileV5::from(old))
        }
        5 => {
            let old: v5::AuthFileV5 = serde_json::from_slice(bytes).map_err(|source| {
                session_without_token_error(bytes)
                    .unwrap_or_else(|| AuthError::Decode { detail: source.to_string() })
            })?;
            v6::AuthFileV6::from(old)
        }
        AUTH_FILE_VERSION => serde_json::from_slice(bytes).map_err(|source| {
            session_without_token_error(bytes)
                .unwrap_or_else(|| AuthError::Decode { detail: source.to_string() })
        })?,
        other => return Err(AuthError::UnknownVersion(other)),
    };
    wire_to_domain(wire)
}

/// Converts a v6 wire record into the unversioned domain shape.
fn wire_to_domain(wire: v6::AuthFileV6) -> Result<AuthFile, AuthError> {
    Ok(AuthFile {
        services: AuthServices {
            musicbrainz: wire.services.musicbrainz.map(|service| MusicBrainzCredential {
                client_id: service.client_id,
                client_secret: service.client_secret,
                session: service.session.map(|session| MusicBrainzSession {
                    token: MusicBrainzToken {
                        access_token: session.token.access_token,
                        refresh_token: session.token.refresh_token,
                        expires_at_unix: session.token.expires_at_unix,
                        scopes: session.token.scopes,
                        token_type: session.token.token_type,
                    },
                }),
            }),
            acoustid: wire.services.acoustid.map(|service| AcoustIdCredential {
                api_key: service.api_key,
                user_api_key: service.user_api_key,
            }),
            github: wire
                .services
                .github
                .map(|service| GitHubCredential { token: service.token, login: service.login }),
        },
        cache: wire_cache_to_domain(wire.cache)?,
    })
}

/// Converts typed wire cache entries into the domain cache.
///
/// Each entry's JSON value is decoded as the shape declared by its key, so a
/// wrong-shaped value fails here with the key named in the error.
fn wire_cache_to_domain(
    cache: std::collections::BTreeMap<v6::AuthCacheKeyV6, v6::AuthCacheEntryV6>,
) -> Result<AuthCache, AuthError> {
    let mut domain = AuthCache::default();
    for (key, entry) in cache {
        match key {
            v6::AuthCacheKeyV6::MusicBrainzIdentity => {
                let identity: v6::MusicBrainzIdentityV6 = serde_json::from_value(entry.value)
                    .map_err(|source| AuthError::Decode {
                        detail: format!(
                            "cache entry 'musicbrainz.identity' has the wrong shape: {source}"
                        ),
                    })?;
                domain.musicbrainz_identity = Some(CacheEntry {
                    value: MusicBrainzIdentity { username: identity.username },
                    expires_at_unix: entry.expires_at_unix,
                });
            }
        }
    }
    Ok(domain)
}

/// Returns a targeted decode error when a v4, v5, or v6 record declares a
/// session with no token.
///
/// A session without a token is unrepresentable in the domain model, so the
/// wire shape rejects it and this helper names the command that creates a
/// valid session.
fn session_without_token_error(bytes: &[u8]) -> Option<AuthError> {
    let value: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let session = value.get("services")?.get("musicbrainz")?.get("session")?;
    let session = session.as_object()?;
    if session.contains_key("token") {
        return None;
    }
    Some(AuthError::Decode {
        detail: "MusicBrainz session is missing a token; run 'mediapm auth login musicbrainz'"
            .to_owned(),
    })
}

/// Carries a v1 record into the v2 shape, leaving the user key empty.
///
/// A v1 file could never send a user key, so an empty string records that fact
/// instead of inventing a value. The next non-offline login check surfaces the
/// missing half without losing the application key.
fn migrate_v1_to_v2(old: v1::AuthFileV1) -> v2::AuthFileV2 {
    v2::AuthFileV2 {
        version: 2,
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

/// Returns the JSON Schema for the auth v6 wire record.
pub(crate) fn json_schema_value() -> serde_json::Value {
    let mut value = serde_json::to_value(schemars::schema_for!(v6::AuthFileV6))
        .expect("auth schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert("title".to_owned(), serde_json::Value::String("mediapm auth v6".to_owned()));
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Mediapm unified credential store (version 6). Generated schema; edit auth.json via mediapm auth commands, not this file."
                    .to_owned(),
            ),
        );
    }
    value
}

/// Encodes domain types as pretty version-6 JSON terminated by a newline.
///
/// # Errors
///
/// Returns [`AuthError::Encode`] if serialization fails.
pub(super) fn encode(auth: &AuthFile, schema: Option<String>) -> Result<Vec<u8>, AuthError> {
    let wire = v6::AuthFileV6 {
        schema,
        version: AUTH_FILE_VERSION,
        services: v6::ServicesV6 {
            musicbrainz: auth.services.musicbrainz.as_ref().map(|service| v6::MusicBrainzV6 {
                client_id: service.client_id.clone(),
                client_secret: service.client_secret.clone(),
                session: service.session.as_ref().map(|session| v6::MusicBrainzSessionV6 {
                    token: v6::MusicBrainzTokenV6 {
                        access_token: session.token.access_token.clone(),
                        refresh_token: session.token.refresh_token.clone(),
                        expires_at_unix: session.token.expires_at_unix,
                        scopes: session.token.scopes.clone(),
                        token_type: session.token.token_type.clone(),
                    },
                }),
            }),
            acoustid: auth.services.acoustid.as_ref().map(|service| v6::AcoustIdV6 {
                api_key: service.api_key.clone(),
                user_api_key: service.user_api_key.clone(),
            }),
            github: auth.services.github.as_ref().map(|service| v6::GitHubV6 {
                token: service.token.clone(),
                login: service.login.clone(),
            }),
        },
        cache: domain_cache_to_wire(&auth.cache)?,
    };
    let mut bytes = serde_json::to_vec_pretty(&wire)
        .map_err(|source| AuthError::Encode { detail: source.to_string() })?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Converts the domain cache into its typed wire representation.
///
/// Every declared domain cache slot has a wire key; a slot that cannot be
/// represented is an encode error rather than a silent drop.
fn domain_cache_to_wire(
    cache: &AuthCache,
) -> Result<std::collections::BTreeMap<v6::AuthCacheKeyV6, v6::AuthCacheEntryV6>, AuthError> {
    let mut wire = std::collections::BTreeMap::new();
    if let Some(entry) = &cache.musicbrainz_identity {
        let value = serde_json::to_value(v6::MusicBrainzIdentityV6 {
            username: entry.value.username.clone(),
        })
        .map_err(|source| AuthError::Encode {
            detail: format!("cache entry 'musicbrainz.identity' could not be encoded: {source}"),
        })?;
        wire.insert(
            v6::AuthCacheKeyV6::MusicBrainzIdentity,
            v6::AuthCacheEntryV6 { value, expires_at_unix: entry.expires_at_unix },
        );
    }
    Ok(wire)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_decode_rejects_an_unknown_version() {
        let error = decode(br#"{"version":7,"services":{}}"#).expect_err("version 7 must fail");
        assert!(matches!(error, AuthError::UnknownVersion(7)), "{error:?}");
        let message = error.to_string();
        assert!(message.contains("versions 1 to 6"), "{message}");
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
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        let bytes = encode(&auth, None).expect("encode");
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
                    session: Some(MusicBrainzSession {
                        token: MusicBrainzToken {
                            access_token: "access-value".to_owned(),
                            refresh_token: Some("refresh-value".to_owned()),
                            expires_at_unix: 1_790_000_000,
                            scopes: vec!["profile".to_owned()],
                            token_type: "Bearer".to_owned(),
                        },
                    }),
                }),
                acoustid: Some(AcoustIdCredential {
                    api_key: "api-key-value".to_owned(),
                    user_api_key: "user-key-value".to_owned(),
                }),
                github: Some(GitHubCredential {
                    token: "github-token-value".to_owned(),
                    login: "octocat".to_owned(),
                }),
            },
            ..AuthFile::default()
        };
        let bytes = encode(&auth, None).expect("encode");
        assert!(bytes.ends_with(b"\n"), "auth file ends with a newline");
        assert_eq!(decode(&bytes).expect("decode"), auth);
        let debug = format!("{auth:?}");
        for secret in [
            "client-secret-value",
            "access-value",
            "refresh-value",
            "api-key-value",
            "user-key-value",
            "github-token-value",
        ] {
            assert!(!debug.contains(secret), "debug output contains a secret: {secret}");
        }
    }

    #[test]
    fn a_v2_file_migrates_without_an_account_name() {
        let bytes = br#"{"version":2,"services":{"musicbrainz":{"client_id":"id","client_secret":"secret","token":{"access_token":"a","expires_at_unix":10}}}}"#;
        let auth = decode(bytes).expect("a v2 file still loads");
        let session = auth.services.musicbrainz.expect("record").session.expect("session");
        assert_eq!(session.token.access_token, "a");
        assert_eq!(auth.cache, AuthCache::default(), "a v2 file never recorded an account name");
    }

    #[test]
    fn a_v4_record_with_an_account_name_migrates_into_a_stale_cache_entry() {
        let bytes = concat!(
            r#"{"version":4,"services":{"musicbrainz":{"client_id":"id","#,
            r#""client_secret":"secret","session":{"token":{"access_token":"a","#,
            r#""expires_at_unix":10,"scopes":[],"token_type":"Bearer","#,
            r#""username":"alice"}}}}}"#,
        )
        .as_bytes();
        let auth = decode(bytes).expect("a v4 file with a name still loads");
        let entry =
            auth.cache.musicbrainz_identity.expect("the account name becomes a cache entry");
        assert_eq!(entry.value.username, "alice");
        assert_eq!(entry.expires_at_unix, 0);
        assert!(entry.is_expired(1), "a name of unknown age is already stale");
    }

    #[test]
    fn a_v4_record_without_an_account_name_migrates_to_an_empty_cache() {
        let bytes = concat!(
            r#"{"version":4,"services":{"musicbrainz":{"client_id":"id","#,
            r#""client_secret":"secret","session":{"token":{"access_token":"a","#,
            r#""expires_at_unix":10}}}}}"#,
        )
        .as_bytes();
        let auth = decode(bytes).expect("a v4 file without a name still loads");
        assert_eq!(auth.cache, AuthCache::default());
    }

    #[test]
    fn a_v5_file_migrates_to_v6_without_a_github_service() {
        let bytes = concat!(
            r#"{"version":5,"services":{"acoustid":{"api_key":"k","user_api_key":"u"}},"#,
            r#""cache":{"musicbrainz.identity":{"value":{"username":"alice"},"#,
            r#""expires_at_unix":10}}}"#,
        )
        .as_bytes();
        let auth = decode(bytes).expect("a v5 file still loads");
        assert!(auth.services.github.is_none(), "a v5 file never stored a GitHub token");
        assert_eq!(auth.services.acoustid.as_ref().expect("acoustid survives").api_key, "k");
        let entry = auth.cache.musicbrainz_identity.as_ref().expect("the cache entry survives");
        assert_eq!(entry.value.username, "alice");
        assert_eq!(entry.expires_at_unix, 10);

        let rewritten = encode(&auth, None).expect("encode as v6");
        let text = String::from_utf8(rewritten.clone()).expect("utf8");
        assert!(text.contains("\"version\": 6"), "the migration writes v6: {text}");
        assert_eq!(decode(&rewritten).expect("decode v6"), auth);
    }

    #[test]
    fn a_v6_github_record_round_trips_its_login() {
        let auth = AuthFile {
            services: AuthServices {
                github: Some(GitHubCredential {
                    token: "token-value".to_owned(),
                    login: "octocat".to_owned(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        let bytes = encode(&auth, None).expect("encode");
        let decoded = decode(&bytes).expect("decode");
        assert_eq!(decoded.services.github.as_ref().expect("github survives").login, "octocat");
        assert_eq!(decoded, auth);
    }

    #[test]
    fn a_v6_github_record_with_an_unknown_field_is_a_decode_error() {
        let bytes = concat!(
            r#"{"version":6,"services":{"github":{"token":"t","#,
            r#""login":"octocat","scope":"repo"}}}"#,
        )
        .as_bytes();
        let error = decode(bytes).expect_err("an unknown field must fail");
        assert!(matches!(error, AuthError::Decode { .. }), "{error:?}");
    }

    #[test]
    fn a_cache_entry_round_trips_through_the_current_version() {
        let auth = AuthFile {
            services: AuthServices::default(),
            cache: AuthCache {
                musicbrainz_identity: Some(CacheEntry {
                    value: MusicBrainzIdentity { username: "alice".to_owned() },
                    expires_at_unix: 1_790_000_000,
                }),
            },
        };
        let bytes = encode(&auth, None).expect("encode");
        assert_eq!(decode(&bytes).expect("decode"), auth);
    }

    #[test]
    fn a_v5_cache_key_outside_the_declared_set_is_a_decode_error() {
        let bytes = concat!(
            r#"{"version":5,"services":{},"cache":{"musicbrainz.genre":{"#,
            r#""value":{"name":"rock"},"expires_at_unix":1}}}"#,
        )
        .as_bytes();
        let error = decode(bytes).expect_err("an unknown cache key must fail");
        let message = error.to_string();
        assert!(
            message.contains("musicbrainz.identity"),
            "the error must name the allowed key: {message}"
        );
    }

    #[test]
    fn a_v5_cache_value_of_the_wrong_shape_names_the_key() {
        let bytes = concat!(
            r#"{"version":5,"services":{},"cache":{"musicbrainz.identity":{"#,
            r#""value":{"album":"x"},"expires_at_unix":1}}}"#,
        )
        .as_bytes();
        let error = decode(bytes).expect_err("a wrong-shaped cache value must fail");
        let message = error.to_string();
        assert!(message.contains("musicbrainz.identity"), "the error must name the key: {message}");
    }

    #[test]
    fn an_empty_cache_is_absent_from_the_encoded_bytes() {
        let auth = AuthFile::default();
        let bytes = encode(&auth, None).expect("encode");
        let text = String::from_utf8(bytes).expect("utf8");
        assert!(!text.contains("\"cache\""), "an empty cache must not be written: {text}");
    }

    #[test]
    fn a_v3_file_with_a_token_decodes_to_a_session() {
        let bytes = concat!(
            r#"{"version":3,"services":{"musicbrainz":{"client_id":"id","#,
            r#""client_secret":"secret","token":{"access_token":"a","#,
            r#""refresh_token":"r","expires_at_unix":10,"scopes":["profile"],"#,
            r#""token_type":"Bearer","username":"alice"}}}}"#,
        )
        .as_bytes();
        let auth = decode(bytes).expect("v3 with token decodes");
        let session = auth.services.musicbrainz.expect("record").session.expect("session");
        assert_eq!(session.token.access_token, "a");
        assert_eq!(session.token.refresh_token.as_deref(), Some("r"));
        assert_eq!(session.token.expires_at_unix, 10);
        assert_eq!(session.token.scopes, vec!["profile".to_owned()]);
        let entry =
            auth.cache.musicbrainz_identity.expect("a v3 username migrates into the typed cache");
        assert_eq!(entry.value.username, "alice");
        assert_eq!(entry.expires_at_unix, 0);
        assert!(entry.is_expired(1));
    }

    #[test]
    fn a_v3_file_with_a_null_token_decodes_to_no_session() {
        let bytes = br#"{"version":3,"services":{"musicbrainz":{"client_id":"id","client_secret":"secret","token":null}}}"#;
        let auth = decode(bytes).expect("v3 with null token decodes");
        let credential = auth.services.musicbrainz.expect("record");
        assert_eq!(credential.session, None);
    }

    #[test]
    fn a_v4_session_without_a_token_is_a_decode_error_naming_login() {
        let bytes = concat!(
            r#"{"version":4,"services":{"musicbrainz":{"client_id":"id","#,
            r#""client_secret":"secret","session":{}}}}"#,
        )
        .as_bytes();
        let error = decode(bytes).expect_err("session without token must fail");
        assert!(
            matches!(
                &error,
                AuthError::Decode { detail }
                    if detail == "MusicBrainz session is missing a token; run 'mediapm auth login musicbrainz'"
            ),
            "{error:?}"
        );
    }

    #[test]
    fn a_v5_session_without_a_token_is_a_decode_error_naming_login() {
        let bytes = concat!(
            r#"{"version":5,"services":{"musicbrainz":{"client_id":"id","#,
            r#""client_secret":"secret","session":{}}}}"#,
        )
        .as_bytes();
        let error = decode(bytes).expect_err("session without token must fail");
        assert!(
            matches!(
                &error,
                AuthError::Decode { detail }
                    if detail == "MusicBrainz session is missing a token; run 'mediapm auth login musicbrainz'"
            ),
            "{error:?}"
        );
    }

    #[test]
    fn v1_and_v2_files_still_decode_through_the_chain() {
        let v1 = br#"{"version":1,"services":{"musicbrainz":{"client_id":"id","client_secret":"secret","token":{"access_token":"a","expires_at_unix":10}}}}"#;
        let v1_auth = decode(v1).expect("v1 decodes");
        let v1_session = v1_auth.services.musicbrainz.expect("record").session.expect("session");
        assert_eq!(v1_session.token.access_token, "a");
        assert_eq!(v1_auth.cache, AuthCache::default());

        let v2 = br#"{"version":2,"services":{"musicbrainz":{"client_id":"id","client_secret":"secret","token":{"access_token":"b","expires_at_unix":20}}}}"#;
        let v2_auth = decode(v2).expect("v2 decodes");
        let v2_session = v2_auth.services.musicbrainz.expect("record").session.expect("session");
        assert_eq!(v2_session.token.access_token, "b");
        assert_eq!(v2_auth.cache, AuthCache::default());
    }
}

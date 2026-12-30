//! Unversioned auth domain types and strict atomic file IO.
//!
//! The versioned representation is private to `super::versions`; every
//! filesystem entry point in this module goes through that bridge.

use std::fmt;
use std::path::Path;

use super::error::AuthError;
use super::versions;

/// All credentials in one unified auth file.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AuthFile {
    /// Credential records keyed by service.
    pub services: AuthServices,
    /// File-level cache entries keyed by the declared typed cache slots.
    pub cache: AuthCache,
}

/// Closed set of services stored in an [`AuthFile`].
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AuthServices {
    /// `MusicBrainz` client credentials and an optional user session.
    pub musicbrainz: Option<MusicBrainzCredential>,
    /// `AcoustID` API credential.
    pub acoustid: Option<AcoustIdCredential>,
    /// `GitHub` personal access token and the account it belongs to.
    pub github: Option<GitHubCredential>,
}

/// File-level cache entries, one optional slot per declared cache key.
///
/// Each slot is typed so a wrong-shaped value is unrepresentable in domain
/// code; the versioned wire bridge converts bytes into these slots.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AuthCache {
    /// Cached `MusicBrainz` account identity, when one has been read.
    pub musicbrainz_identity: Option<CacheEntry<MusicBrainzIdentity>>,
}

/// One cached value with the Unix second at which it expires.
///
/// `is_expired` has no early-expiry skew, unlike [`MusicBrainzToken::is_expired`]:
/// a token expiring mid-request is a hard failure, while a display name one
/// second stale is not, so the two policies stay separate on purpose.
#[derive(Clone, PartialEq, Eq)]
pub struct CacheEntry<T> {
    /// The cached value.
    pub value: T,
    /// Unix timestamp in seconds at or after which the value is stale.
    pub expires_at_unix: u64,
}

impl<T> CacheEntry<T> {
    /// Returns true when the cache entry is expired at `now_unix`.
    #[must_use]
    pub fn is_expired(&self, now_unix: u64) -> bool {
        now_unix >= self.expires_at_unix
    }
}

/// Cached `MusicBrainz` account identity used for display.
#[derive(Clone, PartialEq, Eq)]
pub struct MusicBrainzIdentity {
    /// Account name reported by the `MusicBrainz` userinfo endpoint.
    pub username: String,
}

/// `MusicBrainz` OAuth client credentials and optional user session.
#[derive(Clone, PartialEq, Eq)]
pub struct MusicBrainzCredential {
    /// OAuth client identifier.
    pub client_id: String,
    /// OAuth client secret.
    pub client_secret: String,
    /// User session, absent until login completes.
    pub session: Option<MusicBrainzSession>,
}

/// Stored `MusicBrainz` session: a token that is mandatory while the session exists.
#[derive(Clone, PartialEq, Eq)]
pub struct MusicBrainzSession {
    /// Access, refresh, and metadata for the authenticated user.
    pub token: MusicBrainzToken,
}

/// Stored `MusicBrainz` OAuth token.
#[derive(Clone, PartialEq, Eq)]
pub struct MusicBrainzToken {
    /// Access token used for authenticated requests.
    pub access_token: String,
    /// Refresh token, when the authorization server issued one.
    pub refresh_token: Option<String>,
    /// Unix timestamp in seconds when the access token expires.
    pub expires_at_unix: u64,
    /// Scopes granted to the access token.
    pub scopes: Vec<String>,
    /// Token type, normally `Bearer`.
    pub token_type: String,
}

impl MusicBrainzToken {
    /// Returns true when the token is expired or within 60 seconds of expiry.
    #[must_use]
    pub fn is_expired(&self, now_unix: u64) -> bool {
        now_unix >= self.expires_at_unix.saturating_sub(60)
    }
}

/// Stored `AcoustID` API credential.
///
/// The application key is registered at `https://acoustid.org/new-application`
/// and the user key is copied from `https://acoustid.org/api-key`;
/// [`super::acoustid`] explains how a lookup uses them.
#[derive(Clone, PartialEq, Eq)]
pub struct AcoustIdCredential {
    /// Application API key, sent as `client`.
    pub api_key: String,
    /// User API key, sent as `user`. An empty value means the credential was
    /// stored before user keys were required.
    pub user_api_key: String,
}

/// Stored `GitHub` personal access token.
///
/// The token is a fine-grained, read-only personal access token with public
/// repository metadata access, created at
/// [`super::github::GITHUB_TOKEN_URL`]. The account login is kept beside it so
/// status can name the account without a network call; an empty login means the
/// token was stored offline and has never been verified.
#[derive(Clone, PartialEq, Eq)]
pub struct GitHubCredential {
    /// Personal access token sent as a bearer credential.
    pub token: String,
    /// Account login reported by `GET https://api.github.com/user`.
    pub login: String,
}

impl fmt::Debug for AuthFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthFile")
            .field("services", &self.services)
            .field("cache", &self.cache)
            .finish()
    }
}

impl fmt::Debug for AuthCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthCache")
            .field("musicbrainz_identity", &self.musicbrainz_identity.as_ref().map(|_| "present"))
            .finish()
    }
}

impl<T> fmt::Debug for CacheEntry<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheEntry")
            .field("value", &"[REDACTED]")
            .field("expires_at_unix", &self.expires_at_unix)
            .finish()
    }
}

impl fmt::Debug for MusicBrainzIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MusicBrainzIdentity").field("username", &"[REDACTED]").finish()
    }
}

impl fmt::Debug for AuthServices {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthServices")
            .field("musicbrainz", &self.musicbrainz)
            .field("acoustid", &self.acoustid)
            .field("github", &self.github)
            .finish()
    }
}

impl fmt::Debug for GitHubCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GitHubCredential")
            .field("token", &"[REDACTED]")
            .field("login", &self.login)
            .finish()
    }
}

impl fmt::Debug for MusicBrainzCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MusicBrainzCredential")
            .field("client_id", &self.client_id)
            .field("client_secret", &"[REDACTED]")
            .field("session", &self.session.as_ref().map(|_| "present"))
            .finish()
    }
}

impl fmt::Debug for MusicBrainzSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MusicBrainzSession").field("token", &self.token).finish()
    }
}

impl fmt::Debug for MusicBrainzToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MusicBrainzToken")
            .field("access_token", &"[REDACTED]")
            .field("refresh_token", &self.refresh_token.as_ref().map(|_| "[REDACTED]"))
            .field("expires_at_unix", &self.expires_at_unix)
            .field("scopes", &self.scopes)
            .field("token_type", &self.token_type)
            .finish()
    }
}

impl fmt::Debug for AcoustIdCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcoustIdCredential")
            .field("api_key", &"[REDACTED]")
            .field("user_api_key", &"[REDACTED]")
            .finish()
    }
}

/// Writes an auth file atomically with mode `0600` on Unix.
///
/// When the bytes are already identical, the file is left untouched and its
/// permissions are reasserted on Unix. Otherwise the serialized bytes go to
/// `path.with_extension("json.tmp")` first; on Unix that file is restricted to
/// mode `0600` before any bytes are written, including when it already exists,
/// then chmodded, then renamed over `path`, and the mode is reasserted on the
/// destination. A failed write, chmod, or rename removes the temporary sibling so
/// a retry starts clean.
///
/// # Errors
///
/// Returns [`AuthError`] when directory creation, serialization, write,
/// rename, or permission setting fails.
fn default_auth_schema_ref(auth_file: &Path) -> Option<String> {
    let schema =
        auth_file.parent()?.join("schemas").join("mediapm").join("auth").join("v6.schema.json");
    Some(mediapm_utils::path::relative_json_ref(auth_file, &schema))
}

/// Saves an auth file as pretty JSON atomically and applies restrictive permissions.
///
/// The file is `0600` on Unix because it contains credentials. The directory
/// is created when absent so a first login works before any other command has
/// initialized the runtime root.
///
/// # Errors
///
/// Returns [`AuthError::CreateDir`], [`AuthError::Write`], or an encode error
/// when the file cannot be written safely.
pub fn save_auth_file(path: &Path, auth: &AuthFile) -> Result<(), AuthError> {
    save_auth_file_with_schema(path, auth, default_auth_schema_ref(path))
}

/// Saves an auth file with an explicit `$schema` reference.
///
/// # Errors
///
/// Returns [`AuthError::CreateDir`], [`AuthError::Write`], or an encode error
/// when the file cannot be written safely.
pub fn save_auth_file_with_schema(
    path: &Path,
    auth: &AuthFile,
    schema_ref: Option<String>,
) -> Result<(), AuthError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|source| AuthError::CreateDir { path: parent.to_path_buf(), source })?;
    }
    let bytes = versions::encode(auth, schema_ref)?;
    if std::fs::read(path).is_ok_and(|existing| existing == bytes) {
        #[cfg(unix)]
        {
            restrict_permissions(path)
                .map_err(|source| AuthError::Write { path: path.to_path_buf(), source })?;
        }
        return Ok(());
    }
    let tmp_path = path.with_extension("json.tmp");
    if let Err(source) = write_auth_bytes(&tmp_path, &bytes) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(AuthError::Write { path: tmp_path, source });
    }
    #[cfg(unix)]
    {
        if let Err(source) = restrict_permissions(&tmp_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(AuthError::Write { path: tmp_path, source });
        }
    }
    if let Err(source) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(AuthError::Write { path: path.to_path_buf(), source });
    }
    #[cfg(unix)]
    {
        restrict_permissions(path)
            .map_err(|source| AuthError::Write { path: path.to_path_buf(), source })?;
    }
    Ok(())
}

/// Creates and fills the temporary auth file with owner-only permissions on
/// Unix, so credential bytes are never briefly readable by other users.
///
/// `OpenOptions::mode` applies only on creation, so an existing temporary file
/// is restricted on the open handle before any credential bytes are written. A
/// symlink at the temporary path is rejected before the path is opened.
#[cfg(unix)]
fn write_auth_bytes(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    reject_temp_symlink(path)?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    file.write_all(bytes)
}

/// Creates and fills the temporary auth file on non-Unix platforms.
#[cfg(not(unix))]
fn write_auth_bytes(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    std::fs::write(path, bytes)
}

/// Rejects a symlink at the auth temp path before any write opens it.
#[cfg(unix)]
fn reject_temp_symlink(path: &Path) -> std::io::Result<()> {
    use std::io::ErrorKind;
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(std::io::Error::new(
            ErrorKind::AlreadyExists,
            "auth temporary file must not be a symlink",
        )),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Restricts a file to owner read/write on Unix.
#[cfg(unix)]
fn restrict_permissions(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}

/// Loads an auth file, returning `None` only when the file is absent.
///
/// # Errors
///
/// Returns [`AuthError`] for I/O failures, malformed JSON, unknown fields, or
/// an unsupported schema version. None of those cases are treated as logged
/// out.
pub fn load_auth_file(path: &Path) -> Result<Option<AuthFile>, AuthError> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => return Err(AuthError::Read { path: path.to_path_buf(), source }),
    };
    versions::decode(&bytes)
        .map_err(|error| match error {
            AuthError::Decode { detail } => {
                AuthError::Decode { detail: format!("{}: {detail}", path.display()) }
            }
            other => other,
        })
        .map(Some)
}

/// Clears one named service record and saves the resulting auth file.
///
/// Callers name services with their wire keys, `musicbrainz`, `acoustid`, and
/// `github`, so this store stays independent of the auth command enum. A
/// missing file is treated as an empty auth file and written with the service
/// cleared.
///
/// # Errors
///
/// Returns [`AuthError`] for an unknown service name or a failed load/save.
pub fn remove_service(path: &Path, service: impl AsRef<str>) -> Result<(), AuthError> {
    let mut auth = load_auth_file(path)?.unwrap_or_default();
    match service.as_ref() {
        "musicbrainz" => {
            auth.services.musicbrainz = None;
            auth.cache.musicbrainz_identity = None;
        }
        "acoustid" => auth.services.acoustid = None,
        "github" => auth.services.github = None,
        other => return Err(AuthError::Service(format!("unknown auth service: {other}"))),
    }
    save_auth_file(path, &auth)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acoustid_credential_has_no_shape_without_a_user_key() {
        // Both fields are plain `String`, so an unpaired credential cannot be
        // constructed at all; this pins the intent against a future `Option`.
        let source = include_str!("store.rs");
        let start = source.find("pub struct AcoustIdCredential").expect("type present");
        let end = start + source[start..].find('}').expect("closing brace");
        let body = &source[start..end];
        assert!(!body.contains("Option<"), "neither key may be optional");
        assert!(body.contains("user_api_key"), "the user key is a field");
    }

    #[test]
    fn auth_file_write_is_atomic_and_redacts_secrets_in_debug() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let auth = AuthFile {
            services: AuthServices {
                musicbrainz: None,
                acoustid: Some(AcoustIdCredential {
                    api_key: "super-secret".to_owned(),
                    user_api_key: "super-secret-user".to_owned(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        save_auth_file(&path, &auth).expect("save");
        assert_eq!(load_auth_file(&path).expect("load").expect("present"), auth);
        assert!(!format!("{auth:?}").contains("super-secret"));
        assert!(!format!("{auth:?}").contains("super-secret-user"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn saving_musicbrainz_state_preserves_a_foreign_acoustid_entry() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let acoustid = AcoustIdCredential {
            api_key: "acoustid-application-key".to_owned(),
            user_api_key: "acoustid-user-key".to_owned(),
        };
        save_auth_file(
            &path,
            &AuthFile {
                services: AuthServices {
                    acoustid: Some(acoustid.clone()),
                    ..AuthServices::default()
                },
                ..AuthFile::default()
            },
        )
        .expect("seed acoustid");

        let mut auth = load_auth_file(&path).expect("load").expect("present");
        auth.services.musicbrainz = Some(MusicBrainzCredential {
            client_id: "musicbrainz-client".to_owned(),
            client_secret: "musicbrainz-secret".to_owned(),
            session: Some(MusicBrainzSession {
                token: MusicBrainzToken {
                    access_token: "access".to_owned(),
                    refresh_token: Some("refresh".to_owned()),
                    expires_at_unix: u64::MAX,
                    scopes: vec!["profile".to_owned()],
                    token_type: "Bearer".to_owned(),
                },
            }),
        });
        auth.cache.musicbrainz_identity = Some(CacheEntry {
            value: MusicBrainzIdentity { username: "musicbrainz-user".to_owned() },
            expires_at_unix: u64::MAX,
        });
        save_auth_file(&path, &auth).expect("save musicbrainz state");

        let stored = load_auth_file(&path).expect("reload").expect("present");
        assert_eq!(stored.services.acoustid, Some(acoustid));
        assert_eq!(
            stored.services.musicbrainz.as_ref().map(|credential| credential.client_id.as_str()),
            Some("musicbrainz-client")
        );
        assert_eq!(
            stored.cache.musicbrainz_identity.as_ref().map(|entry| entry.value.username.as_str()),
            Some("musicbrainz-user")
        );
    }

    #[cfg(unix)]
    #[test]
    fn failed_auth_write_removes_the_temporary_sibling() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let tmp_path = path.with_extension("json.tmp");
        // Opening this symlink for creation fails because its target parent
        // does not exist, so no regular temp file is created.
        std::os::unix::fs::symlink(dir.path().join("missing-parent/auth.json.tmp"), &tmp_path)
            .expect("seed broken temp symlink");
        assert!(save_auth_file(&path, &AuthFile::default()).is_err());
        assert!(
            std::fs::symlink_metadata(&tmp_path).is_err(),
            "failed write must remove the temporary sibling"
        );
        assert!(!path.exists(), "failed write must not publish the auth file");
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_auth_temp_file_is_rejected_without_touching_the_target() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_path = dir.path().join("auth.json");
        let tmp_path = auth_path.with_extension("json.tmp");
        let target_path = dir.path().join("outside.json");
        std::fs::write(&target_path, b"untouched").expect("seed target");
        std::os::unix::fs::symlink(&target_path, &tmp_path).expect("seed temp symlink");

        let auth = AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential {
                    api_key: "secret-key".to_owned(),
                    user_api_key: "secret-user-key".to_owned(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        assert!(save_auth_file(&auth_path, &auth).is_err());
        assert_eq!(std::fs::read(&target_path).expect("target bytes"), b"untouched");
        assert!(!auth_path.exists(), "a rejected temp path must not publish the auth file");
    }

    #[cfg(unix)]
    #[test]
    fn auth_temp_file_is_created_with_owner_only_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let tmp_path = dir.path().join("auth.json.tmp");
        write_auth_bytes(&tmp_path, b"credential bytes").expect("write temp");
        let mode =
            std::fs::metadata(&tmp_path).expect("temp metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "temp file must be 0600 at creation, before chmod");
    }

    #[cfg(unix)]
    #[test]
    fn preexisting_permissive_temp_file_is_restricted_during_write() {
        use std::os::unix::fs::PermissionsExt;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let tmp_path = dir.path().join("auth.json.tmp");
        std::fs::write(&tmp_path, b"previous content").expect("seed temp");
        std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o666))
            .expect("seed permissive mode");

        // Call the write path directly: `save_auth_file` chmods afterwards,
        // which would mask a secret exposed during the write itself.
        write_auth_bytes(&tmp_path, b"credential bytes").expect("write temp");

        let mode =
            std::fs::metadata(&tmp_path).expect("temp metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "existing temp must be 0600 before credential bytes are written");
        assert_eq!(std::fs::read(&tmp_path).expect("temp bytes"), b"credential bytes");
    }

    #[test]
    fn auth_file_missing_is_none_and_malformed_is_an_error() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        assert!(load_auth_file(&path).expect("load").is_none());
        std::fs::write(&path, b"{not json").expect("seed malformed file");
        assert!(load_auth_file(&path).is_err());
    }

    #[test]
    fn remove_service_clears_one_service_and_saves() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let auth = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "id".to_owned(),
                    client_secret: "secret".to_owned(),
                    session: None,
                }),
                acoustid: Some(AcoustIdCredential {
                    api_key: "key".to_owned(),
                    user_api_key: "user-key".to_owned(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        save_auth_file(&path, &auth).expect("seed");
        remove_service(&path, "acoustid").expect("remove acoustid");
        let loaded = load_auth_file(&path).expect("load").expect("present");
        assert!(loaded.services.acoustid.is_none());
        assert_eq!(loaded.services.musicbrainz, auth.services.musicbrainz);
    }

    #[test]
    fn remove_service_rejects_an_unknown_service() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let error = remove_service(&path, "lastfm").expect_err("unknown service must fail");
        assert!(matches!(error, super::AuthError::Service(_)), "{error:?}");
    }

    #[cfg(unix)]
    #[test]
    fn unchanged_auth_save_preserves_mtime_inode_and_mode() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let auth = AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential {
                    api_key: "k".to_owned(),
                    user_api_key: "u".to_owned(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        save_auth_file(&path, &auth).expect("seed");
        let old = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open for mtime")
            .set_modified(old)
            .expect("set old mtime");
        let before = std::fs::metadata(&path).expect("metadata");
        let inode = before.ino();
        let mtime = before.modified().expect("mtime");

        save_auth_file(&path, &auth).expect("unchanged save");

        let after = std::fs::metadata(&path).expect("metadata after");
        assert_eq!(after.ino(), inode, "unchanged auth save must not replace inode");
        assert_eq!(
            after.modified().expect("mtime"),
            mtime,
            "unchanged auth save must not bump mtime"
        );
        assert_eq!(after.permissions().mode() & 0o777, 0o600, "mode must remain 0600");
        let names: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read dir")
            .map(|entry| entry.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["auth.json".to_string()], "unchanged save must leave no temp file");
    }

    #[test]
    fn default_auth_schema_ref_uses_schemas_layout() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join(".mediapm").join("auth.json");
        let schema_ref = default_auth_schema_ref(&auth_file).expect("schema ref");
        assert_eq!(schema_ref, "schemas/mediapm/auth/v6.schema.json");
        assert!(
            !schema_ref.contains("config/mediapm"),
            "schema ref must not use legacy config/mediapm path: {schema_ref}"
        );
    }
}

//! User-scope JSON configuration (`<user config dir>/config.json`).
//!
//! Workspace-scope settings live in `mediapm.ncl`; this document carries the
//! settings that belong to the user rather than to one workspace, so every
//! field name starts with `user_`. The document lives at
//! `<user config dir>/config.json`; by default the user config dir is the
//! platform config directory's `mediapm/` subdirectory (overridable via
//! `MEDIAPM_USER_CONFIG_DIR` or an explicit directory override).
//!
//! The document is integer-versioned JSON (version 1 today), decoded strictly:
//! an unknown key, a missing field, malformed JSON, or a version this build
//! does not read is an error. Only a missing file is generated; saves follow
//! data -> schemas -> cleanup order: config bytes are written only when
//! changed, then readable schema versions are exported under
//! `schemas/user-config/vN.schema.json` (skipping byte-identical files) and
//! stale generated schema files inside that schema-id dir are removed. The
//! config is written atomically with every value explicit, so a reader sees
//! the whole surface rather than a partial document whose meaning depends on
//! defaults.
//!
//! ## Precedence
//!
//! Each setting resolves as CLI flag > `MEDIAPM_USER_*` environment variable >
//! this JSON document > built-in default. `clap` ranks the first two into one
//! value, and [`UserConfig::resolve`] applies the document beneath it.
//!
//! ## Field selection for cache domains
//!
//! [`UserConfig::resolve`] returns [`UserCacheTimings`]. A cache domain with a
//! dedicated field (tool content, tool metadata) uses that field; every other
//! domain uses the generic entry TTL as its fallback. The prune interval
//! schedules only the background prune loop and never a domain TTL, and a
//! manual prune is an explicit user request that runs without a cooldown.
//!
//! ## Versions
//!
//! The unversioned [`UserConfig`] is the source of truth; wire records live in
//! `versions/`, which owns the version dispatch and the encode/decode bridge.

mod versions;

use std::path::{Path, PathBuf};

use thiserror::Error;

/// Environment variable overriding the user-scope config directory.
///
/// The default is the platform config directory; a test or a scripted run sets
/// this so it never reads or generates the real user document.
pub const USER_CONFIG_DIR_ENV: &str = "MEDIAPM_USER_CONFIG_DIR";

/// Default generic cache entry TTL (7 days).
pub const DEFAULT_USER_CACHE_ENTRY_TTL_SECONDS: u64 =
    mediapm_conductor::defaults::DEFAULT_CACHE_ENTRY_TTL_SECONDS;
/// Default tool content cache TTL (7 days).
pub const DEFAULT_USER_TOOL_CONTENT_CACHE_TTL_SECONDS: u64 =
    mediapm_conductor::defaults::DEFAULT_TOOL_CONTENT_CACHE_TTL_SECONDS;
/// Default tool metadata cache TTL (1 day).
pub const DEFAULT_USER_TOOL_METADATA_CACHE_TTL_SECONDS: u64 =
    mediapm_conductor::defaults::DEFAULT_TOOL_METADATA_CACHE_TTL_SECONDS;
/// Default background cache prune interval (1 day).
pub const DEFAULT_USER_CACHE_PRUNE_INTERVAL_SECONDS: u64 =
    mediapm_conductor::defaults::DEFAULT_CACHE_PRUNE_INTERVAL_SECONDS;

/// Unversioned user-scope settings.
///
/// This is the resolved source of truth; disk bytes are versioned wire records
/// under `versions/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserConfig {
    /// Generic cache entry TTL in seconds.
    pub cache_entry_ttl_seconds: u64,
    /// Tool content cache TTL in seconds.
    pub tool_content_cache_ttl_seconds: u64,
    /// Tool metadata cache TTL in seconds.
    pub tool_metadata_cache_ttl_seconds: u64,
    /// Background cache prune interval in seconds.
    pub cache_prune_interval_seconds: u64,
}

impl Default for UserConfig {
    fn default() -> Self {
        Self {
            cache_entry_ttl_seconds: DEFAULT_USER_CACHE_ENTRY_TTL_SECONDS,
            tool_content_cache_ttl_seconds: DEFAULT_USER_TOOL_CONTENT_CACHE_TTL_SECONDS,
            tool_metadata_cache_ttl_seconds: DEFAULT_USER_TOOL_METADATA_CACHE_TTL_SECONDS,
            cache_prune_interval_seconds: DEFAULT_USER_CACHE_PRUNE_INTERVAL_SECONDS,
        }
    }
}

/// Per-setting overrides from the CLI/environment layer.
///
/// `clap` has already ranked the CLI flag over the environment variable, so
/// each field is the single value that won there, or `None` when neither named
/// one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UserCacheOverrides {
    /// Override for [`UserConfig::cache_entry_ttl_seconds`].
    pub cache_entry_ttl_seconds: Option<u64>,
    /// Override for [`UserConfig::tool_content_cache_ttl_seconds`].
    pub tool_content_cache_ttl_seconds: Option<u64>,
    /// Override for [`UserConfig::tool_metadata_cache_ttl_seconds`].
    pub tool_metadata_cache_ttl_seconds: Option<u64>,
    /// Override for [`UserConfig::cache_prune_interval_seconds`].
    pub cache_prune_interval_seconds: Option<u64>,
}

/// Resolved user-scope cache timings after precedence is applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserCacheTimings {
    /// Generic cache entry TTL in seconds.
    pub cache_entry_ttl_seconds: u64,
    /// Tool content cache TTL in seconds.
    pub tool_content_cache_ttl_seconds: u64,
    /// Tool metadata cache TTL in seconds.
    pub tool_metadata_cache_ttl_seconds: u64,
    /// Background cache prune interval in seconds.
    pub cache_prune_interval_seconds: u64,
}

impl UserConfig {
    /// Applies overrides over this document: an override wins, otherwise the
    /// document's value stands.
    #[must_use]
    pub fn resolve(&self, overrides: UserCacheOverrides) -> UserCacheTimings {
        UserCacheTimings {
            cache_entry_ttl_seconds: overrides
                .cache_entry_ttl_seconds
                .unwrap_or(self.cache_entry_ttl_seconds),
            tool_content_cache_ttl_seconds: overrides
                .tool_content_cache_ttl_seconds
                .unwrap_or(self.tool_content_cache_ttl_seconds),
            tool_metadata_cache_ttl_seconds: overrides
                .tool_metadata_cache_ttl_seconds
                .unwrap_or(self.tool_metadata_cache_ttl_seconds),
            cache_prune_interval_seconds: overrides
                .cache_prune_interval_seconds
                .unwrap_or(self.cache_prune_interval_seconds),
        }
    }
}

/// Error reading, decoding, or writing the user-scope config.
#[derive(Debug, Error)]
pub enum UserConfigError {
    /// The platform exposes no config directory and no override was set.
    #[error("no user config directory is available on this platform")]
    NoConfigDir,
    /// Filesystem failure with the operation and path that produced it.
    #[error("I/O error while {operation} at '{path}': {source}")]
    Io {
        /// Human-readable operation label.
        operation: &'static str,
        /// Filesystem target.
        path: PathBuf,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
    /// The document is not valid JSON for its declared version.
    #[error("user config at '{path}' is not valid: {detail}")]
    Decode {
        /// Document path.
        path: PathBuf,
        /// Decoder detail, including the offending key when serde names it.
        detail: String,
    },
    /// The document declares a version this build does not read.
    #[error(
        "user config at '{path}' declares unsupported version {version}; this build reads version {supported}"
    )]
    UnsupportedVersion {
        /// Document path.
        path: PathBuf,
        /// Version found in the document.
        version: u32,
        /// Version this build reads.
        supported: u32,
    },
    /// The resolved document could not be serialized.
    #[error("user config at '{path}' could not be encoded: {detail}")]
    Encode {
        /// Document path.
        path: PathBuf,
        /// Serializer detail.
        detail: String,
    },
}

/// Returns the user-config document path for one user config directory.
#[must_use]
pub fn user_config_path_in(config_dir: &Path) -> PathBuf {
    config_dir.join("config.json")
}

/// Returns the user-config document path.
///
/// `MEDIAPM_USER_CONFIG_DIR` wins when set; otherwise this is
/// `dirs::config_dir()/mediapm/config.json`.
///
/// # Errors
///
/// Returns [`UserConfigError::NoConfigDir`] when the platform exposes no
/// config directory and no override is set.
pub fn user_config_path() -> Result<PathBuf, UserConfigError> {
    user_config_path_with(None)
}

/// Returns the user-config root directory, preferring an explicit override.
///
/// Precedence for the path itself: `override_dir` > `MEDIAPM_USER_CONFIG_DIR`
/// environment variable > platform config directory.
///
/// # Errors
///
/// Returns [`UserConfigError::NoConfigDir`] when the platform exposes no
/// config directory and no override is set.
pub fn user_config_dir_with(override_dir: Option<&Path>) -> Result<PathBuf, UserConfigError> {
    if let Some(path) = override_dir {
        return Ok(path.to_path_buf());
    }
    if let Some(path) = std::env::var_os(USER_CONFIG_DIR_ENV) {
        return Ok(PathBuf::from(path));
    }
    dirs::config_dir().map(|dir| dir.join("mediapm")).ok_or(UserConfigError::NoConfigDir)
}

/// Returns the user-config document path, preferring an explicit directory override.
///
/// # Errors
///
/// Returns [`UserConfigError::NoConfigDir`] when the platform exposes no
/// config directory and no override is set.
pub fn user_config_path_with(override_dir: Option<&Path>) -> Result<PathBuf, UserConfigError> {
    Ok(user_config_dir_with(override_dir)?.join("config.json"))
}

/// Loads the user config from its default path, generating it when missing.
///
/// # Errors
///
/// Returns [`UserConfigError`] when the path cannot be resolved, the document
/// cannot be read or decoded, or a missing document cannot be generated.
pub fn load_user_config() -> Result<UserConfig, UserConfigError> {
    load_user_config_with(None)
}

/// Loads the user config, preferring an explicit user config directory override.
///
/// `override_dir` wins over `MEDIAPM_USER_CONFIG_DIR` and the platform
/// default. A missing file at the resolved path is written atomically with
/// every value explicit and then returned as [`UserConfig::default`].
///
/// # Errors
///
/// Returns [`UserConfigError`] when the path cannot be resolved, the document
/// cannot be read or decoded, or a missing document cannot be generated.
pub fn load_user_config_with(override_dir: Option<&Path>) -> Result<UserConfig, UserConfigError> {
    load_user_config_at(&user_config_path_with(override_dir)?)
}

/// Decodes user-config bytes without reading or writing the filesystem.
///
/// # Errors
///
/// Returns [`UserConfigError`] when the bytes are malformed or declare an
/// unsupported version.
pub(crate) fn decode_user_config_bytes(
    path: &Path,
    bytes: &[u8],
) -> Result<UserConfig, UserConfigError> {
    versions::decode(path, bytes)
}

/// Loads the user config at `path`.
///
/// A missing file is written atomically with every value explicit and then
/// returned as [`UserConfig::default`]. Any other read failure, and any
/// malformed, unknown-key, missing-field, or unsupported-version document, is
/// an error: the file is never silently rebuilt over.
///
/// # Errors
///
/// Returns [`UserConfigError`] for I/O, decode, version, or generation
/// failures.
pub fn load_user_config_at(path: &Path) -> Result<UserConfig, UserConfigError> {
    match std::fs::read(path) {
        Ok(bytes) => versions::decode(path, &bytes),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            let config = UserConfig::default();
            save_user_config_at(path, &config)?;
            Ok(config)
        }
        Err(source) => Err(UserConfigError::Io {
            operation: "read user config",
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// Returns the JSON Schema for the current user-config wire record.
#[must_use]
pub fn json_schema_value() -> serde_json::Value {
    versions::json_schema_value()
}

/// Returns JSON Schemas for every readable user-config version.
#[must_use]
pub fn json_schema_values() -> Vec<(u32, serde_json::Value)> {
    versions::json_schema_values()
}

/// Writes the user config at `path` atomically, creating its parent directory.
///
/// The write follows data -> schemas -> cleanup order: config bytes are encoded
/// with the current `$schema` ref and written only when changed, then all
/// readable user-config schema versions are written under
/// `schemas/user-config/` (skipping byte-identical files) and stale generated
/// schema files inside that schema-id directory are removed even when config
/// bytes were unchanged. This function never manages adjacent files in the
/// config directory root.
///
/// # Errors
///
/// Returns [`UserConfigError`] when the directory cannot be created, the
/// document cannot be encoded, or any atomic write/remove fails.
pub fn save_user_config_at(path: &Path, config: &UserConfig) -> Result<(), UserConfigError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|source| UserConfigError::Io {
            operation: "create user config directory",
            path: parent.to_path_buf(),
            source,
        })?;
    }

    let bytes = versions::encode(config, Some(versions::schema_ref())).map_err(|source| {
        UserConfigError::Encode { path: path.to_path_buf(), detail: source.to_string() }
    })?;
    mediapm_utils::fs::write_bytes_if_changed(path, &bytes).map_err(|source| {
        UserConfigError::Io { operation: "write user config", path: path.to_path_buf(), source }
    })?;

    let config_dir = path.parent().unwrap_or_else(|| Path::new("."));
    crate::user_cache_schema::write_schema_dir(
        config_dir,
        versions::USER_CONFIG_SCHEMA_ID,
        "v",
        &versions::json_schema_values(),
    )
    .map_err(|source| UserConfigError::Io {
        operation: "write user config schema",
        path: config_dir
            .join("schemas")
            .join(versions::USER_CONFIG_SCHEMA_ID)
            .join(format!("v{}.schema.json", versions::CURRENT_VERSION)),
        source,
    })?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Restores one environment variable on every exit path.
    struct EnvRestore(&'static str, Option<std::ffi::OsString>);

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: every test in this module holds the process env lock for
            // its whole body, so no other test thread reads or writes env.
            unsafe {
                match &self.1 {
                    Some(value) => std::env::set_var(self.0, value),
                    None => std::env::remove_var(self.0),
                }
            }
        }
    }

    fn temp_config_path() -> (mediapm_utils::temp::ManagedTempDir, PathBuf) {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("mediapm").join("config.json");
        (dir, path)
    }

    /// A missing document is generated with every value explicit, and the
    /// generated bytes are exactly the documented JSON.
    #[test]
    fn a_missing_document_is_generated_with_every_value_explicit() {
        let (_dir, path) = temp_config_path();
        let loaded = load_user_config_at(&path).expect("missing config generates");
        assert_eq!(loaded, UserConfig::default());

        let written = std::fs::read_to_string(&path).expect("generated file");
        assert_eq!(
            written,
            concat!(
                "{\n",
                "  \"$schema\": \"schemas/user-config/v1.schema.json\",\n",
                "  \"version\": 1,\n",
                "  \"user_cache_entry_ttl_seconds\": 604800,\n",
                "  \"user_tool_content_cache_ttl_seconds\": 604800,\n",
                "  \"user_tool_metadata_cache_ttl_seconds\": 86400,\n",
                "  \"user_cache_prune_interval_seconds\": 86400\n",
                "}\n",
            )
        );

        let schema_path = path
            .parent()
            .expect("parent")
            .join("schemas")
            .join("user-config")
            .join("v1.schema.json");
        assert!(schema_path.exists(), "schema should be written under schemas/user-config/");
        let schema: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&schema_path).expect("schema")).unwrap();
        assert_eq!(schema["title"], "mediapm user config v1");
    }

    /// Save writes schema files only under `schemas/user-config/` and removes stale
    /// generated schema files inside that schema-id dir, while preserving unknown
    /// files there and leaving adjacent root files untouched.
    #[test]
    fn save_writes_schemas_under_schema_dir_and_cleans_only_inside_schema_dir() {
        let (_dir, path) = temp_config_path();
        std::fs::create_dir_all(path.parent().expect("parent")).expect("create dir");
        let schema_dir = path.parent().expect("parent").join("schemas").join("user-config");
        std::fs::create_dir_all(&schema_dir).expect("create schema dir");
        let stale = schema_dir.join("v0.schema.json");
        let unknown = schema_dir.join("README.txt");
        let adjacent_legacy = path.with_file_name("config.v0.schema.json");
        std::fs::write(&stale, "{}\n").expect("write stale");
        std::fs::write(&unknown, "keep\n").expect("write unknown");
        std::fs::write(&adjacent_legacy, "{}\n").expect("write adjacent legacy");

        save_user_config_at(&path, &UserConfig::default()).expect("save");

        assert!(!stale.exists(), "stale generated schema inside schema-id dir should be removed");
        assert!(unknown.exists(), "unknown file inside schema-id dir must be preserved");
        assert!(
            adjacent_legacy.exists(),
            "save must not remove adjacent legacy schema files in config root"
        );
        let current = schema_dir.join("v1.schema.json");
        assert!(current.exists(), "current schema should exist");
    }

    /// Loading then saving normalizes an old config file (no $schema) to include
    /// the current schema ref and writes schemas under `schemas/user-config/`.
    #[test]
    fn load_then_save_migrates_config_to_include_schema_ref() {
        let (_dir, path) = temp_config_path();
        std::fs::create_dir_all(path.parent().expect("parent")).expect("create dir");
        // Simulate an older v1 file that predates $schema emission.
        std::fs::write(
            &path,
            concat!(
                "{\n",
                "  \"version\": 1,\n",
                "  \"user_cache_entry_ttl_seconds\": 604800,\n",
                "  \"user_tool_content_cache_ttl_seconds\": 604800,\n",
                "  \"user_tool_metadata_cache_ttl_seconds\": 86400,\n",
                "  \"user_cache_prune_interval_seconds\": 86400\n",
                "}\n",
            ),
        )
        .expect("write old config");

        let loaded = load_user_config_at(&path).expect("load");
        // load of existing file does not rewrite; explicit save does.
        save_user_config_at(&path, &loaded).expect("save");

        let written: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).unwrap();
        assert_eq!(written["$schema"], "schemas/user-config/v1.schema.json");
        let schema_path = path
            .parent()
            .expect("parent")
            .join("schemas")
            .join("user-config")
            .join("v1.schema.json");
        assert!(schema_path.exists());
    }

    /// The decoder accepts a $schema field (closed-field checks still apply).
    #[test]
    fn decode_accepts_schema_field_and_rejects_unknown_fields() {
        let (_dir, path) = temp_config_path();
        let bytes = br#"{
  "$schema": "schemas/user-config/v1.schema.json",
  "version": 1,
  "user_cache_entry_ttl_seconds": 604800,
  "user_tool_content_cache_ttl_seconds": 604800,
  "user_tool_metadata_cache_ttl_seconds": 86400,
  "user_cache_prune_interval_seconds": 86400
}
"#;
        let loaded = versions::decode(&path, bytes).expect("decode with $schema");
        assert_eq!(loaded, UserConfig::default());

        let bad = br#"{
  "$schema": "schemas/user-config/v1.schema.json",
  "version": 1,
  "user_cache_entry_ttl_seconds": 604800,
  "user_tool_content_cache_ttl_seconds": 604800,
  "user_tool_metadata_cache_ttl_seconds": 86400,
  "user_cache_prune_interval_seconds": 86400,
  "surprise": true
}
"#;
        let err = versions::decode(&path, bad).expect_err("unknown field still rejected");
        assert!(matches!(err, UserConfigError::Decode { .. }), "{err:?}");
    }

    /// Explicit values round-trip through the versioned wire record.
    #[test]
    fn explicit_values_round_trip() {
        let (_dir, path) = temp_config_path();
        let config = UserConfig {
            cache_entry_ttl_seconds: 1,
            tool_content_cache_ttl_seconds: 2,
            tool_metadata_cache_ttl_seconds: 3,
            cache_prune_interval_seconds: 4,
        };
        save_user_config_at(&path, &config).expect("write");
        assert_eq!(load_user_config_at(&path).expect("read"), config);
    }

    /// Malformed JSON fails fast and is never replaced by a default document.
    #[test]
    fn malformed_json_fails_fast_and_is_not_rebuilt() {
        let (_dir, path) = temp_config_path();
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dirs");
        std::fs::write(&path, b"not json").expect("seed");

        let error = load_user_config_at(&path).expect_err("malformed must fail");
        assert!(matches!(error, UserConfigError::Decode { .. }), "{error:?}");
        assert_eq!(std::fs::read(&path).expect("file survives"), b"not json");
    }

    /// An unknown key is refused rather than ignored.
    #[test]
    fn an_unknown_key_fails_fast() {
        let (_dir, path) = temp_config_path();
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dirs");
        std::fs::write(
            &path,
            br#"{"version":1,"user_cache_entry_ttl_seconds":1,"user_tool_content_cache_ttl_seconds":2,"user_tool_metadata_cache_ttl_seconds":3,"user_cache_prune_interval_seconds":4,"surprise":5}"#,
        )
        .expect("seed");

        let error = load_user_config_at(&path).expect_err("unknown key must fail");
        assert!(error.to_string().contains("surprise"), "{error}");
    }

    /// An unsupported version fails fast instead of being migrated blindly.
    #[test]
    fn an_unsupported_version_fails_fast() {
        let (_dir, path) = temp_config_path();
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dirs");
        std::fs::write(
            &path,
            br#"{"version":2,"user_cache_entry_ttl_seconds":1,"user_tool_content_cache_ttl_seconds":2,"user_tool_metadata_cache_ttl_seconds":3,"user_cache_prune_interval_seconds":4}"#,
        )
        .expect("seed");

        let error = load_user_config_at(&path).expect_err("v2 must fail");
        assert!(
            matches!(error, UserConfigError::UnsupportedVersion { version: 2, .. }),
            "{error:?}"
        );
    }

    /// The user config file lives at `config.json` inside the user config dir.
    #[test]
    fn user_config_path_in_uses_config_json_under_the_user_config_dir() {
        let cases = [
            "/Users/example/Library/Application Support/mediapm",
            "/home/example/.config/mediapm",
            "C:/Users/example/AppData/Roaming/mediapm",
        ];
        for base in cases {
            assert_eq!(
                user_config_path_in(Path::new(base)),
                Path::new(base).join("config.json"),
                "{base}"
            );
        }
    }

    /// The default path is the platform config directory, and the seam
    /// overrides it verbatim.
    #[test]
    fn the_path_seam_overrides_the_platform_config_directory() {
        let _env = crate::example_isolation::lock_process_env();
        let _restore = EnvRestore(USER_CONFIG_DIR_ENV, std::env::var_os(USER_CONFIG_DIR_ENV));
        // SAFETY: the env lock is held and the guard restores the variable.
        unsafe { std::env::remove_var(USER_CONFIG_DIR_ENV) };
        let platform = user_config_path().expect("a platform config dir");
        assert_eq!(
            platform,
            dirs::config_dir().expect("platform config dir").join("mediapm").join("config.json")
        );

        // SAFETY: the env lock is held and the guard restores the variable.
        unsafe { std::env::set_var(USER_CONFIG_DIR_ENV, "/custom/config-dir") };
        assert_eq!(
            user_config_path().expect("seam path"),
            PathBuf::from("/custom/config-dir/config.json")
        );
    }

    /// Overrides win per setting, and an explicit `0` is a value, not absence.
    #[test]
    fn resolve_applies_overrides_over_the_document() {
        let document = UserConfig {
            cache_entry_ttl_seconds: 10,
            tool_content_cache_ttl_seconds: 20,
            tool_metadata_cache_ttl_seconds: 30,
            cache_prune_interval_seconds: 40,
        };
        assert_eq!(
            document.resolve(UserCacheOverrides::default()),
            UserCacheTimings {
                cache_entry_ttl_seconds: 10,
                tool_content_cache_ttl_seconds: 20,
                tool_metadata_cache_ttl_seconds: 30,
                cache_prune_interval_seconds: 40,
            }
        );
        assert_eq!(
            document.resolve(UserCacheOverrides {
                cache_entry_ttl_seconds: Some(0),
                tool_content_cache_ttl_seconds: Some(1),
                tool_metadata_cache_ttl_seconds: None,
                cache_prune_interval_seconds: Some(2),
            }),
            UserCacheTimings {
                cache_entry_ttl_seconds: 0,
                tool_content_cache_ttl_seconds: 1,
                tool_metadata_cache_ttl_seconds: 30,
                cache_prune_interval_seconds: 2,
            },
            "an override replaces only its own setting, and zero is a real TTL"
        );
    }

    /// Fresh save writes config data before schema files.
    #[test]
    fn save_writes_config_data_before_schema_files() {
        let (_dir, path) = temp_config_path();
        let parent = path.parent().expect("parent");
        std::fs::create_dir_all(parent).expect("create parent");
        // Make `schemas` a file so schema writing fails after config data write.
        std::fs::write(parent.join("schemas"), "not a dir").expect("block schemas dir");

        let err =
            save_user_config_at(&path, &UserConfig::default()).expect_err("schema write must fail");
        assert!(path.exists(), "config data must be written before schema files: {err}");
        let written: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read config")).unwrap();
        assert_eq!(written["$schema"], "schemas/user-config/v1.schema.json");
        assert_eq!(written["version"], 1);
    }

    /// Unchanged config bytes still trigger stale schema-dir cleanup, and
    /// byte-identical rewrites preserve file mtimes.
    #[test]
    fn unchanged_config_still_cleans_stale_schema_dir_and_preserves_mtime() {
        let (_dir, path) = temp_config_path();
        save_user_config_at(&path, &UserConfig::default()).expect("initial save");
        let config_meta_before = std::fs::metadata(&path).expect("config meta");
        let schema_path = path
            .parent()
            .expect("parent")
            .join("schemas")
            .join("user-config")
            .join("v1.schema.json");
        let schema_meta_before = std::fs::metadata(&schema_path).expect("schema meta");

        let stale = schema_path.with_file_name("v0.schema.json");
        std::fs::write(&stale, "{}\n").expect("write stale");

        std::thread::sleep(std::time::Duration::from_millis(20));
        save_user_config_at(&path, &UserConfig::default()).expect("second save");

        assert!(!stale.exists(), "stale schema inside schema-id dir must be removed");
        let config_meta_after = std::fs::metadata(&path).expect("config meta after");
        let schema_meta_after = std::fs::metadata(&schema_path).expect("schema meta after");
        assert_eq!(
            config_meta_before.modified().ok(),
            config_meta_after.modified().ok(),
            "unchanged config bytes must not be rewritten"
        );
        assert_eq!(
            schema_meta_before.modified().ok(),
            schema_meta_after.modified().ok(),
            "unchanged schema bytes must not be rewritten"
        );
    }
}

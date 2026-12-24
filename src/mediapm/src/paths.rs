//! Filesystem path layout helpers for `mediapm` state.
//!
//! This module centralizes where `mediapm` keeps user policy, conductor-facing
//! Nickel documents, machine-managed state, and staging directories.

use std::path::{Path, PathBuf};

/// Path-override parameters resolved from `mediapm.ncl` runtime storage.
///
/// Optional fields represent config-level overrides; absent fields fall back
/// to defaults computed by [`MediaPmPaths`].
pub struct MediaPmPathOverrides {
    /// Override for `mediapm_dir`.
    pub mediapm_dir: Option<PathBuf>,
    /// Override for `hierarchy_root_dir`.
    pub hierarchy_root_dir: Option<PathBuf>,
    /// Override for conductor user config path.
    pub conductor_config: Option<PathBuf>,
    /// Override for conductor machine/generated config path.
    pub conductor_generated_config: Option<PathBuf>,
    /// Override for conductor state config path.
    pub conductor_state_config: Option<PathBuf>,
    /// Override for conductor schema dir.
    pub conductor_schema_dir: Option<PathBuf>,
    /// Override for mediapm state config path.
    pub media_state_config: Option<PathBuf>,
    /// Override for env file path.
    pub env_file: Option<PathBuf>,
    /// Override for env generated file path.
    pub env_generated_file: Option<PathBuf>,
    /// Override for the versioned credential store path.
    pub auth_file: Option<PathBuf>,
    /// Override for the directory the `mediapm.ncl` contract sources are
    /// exported to (`None` = skip the export).
    #[expect(
        clippy::option_option,
        reason = "triple-state config field (unset/disabled/path); nested Option encodes serde semantics"
    )]
    pub mediapm_schema_dir: Option<Option<PathBuf>>,
}

/// Canonical path bundle for one `mediapm` workspace root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaPmPaths {
    /// Root directory that contains all `mediapm` files.
    pub root_dir: PathBuf,
    /// User-edited `mediapm` policy/config Nickel document.
    pub mediapm_ncl: PathBuf,
    /// Conductor user Nickel document used by mediapm orchestration.
    pub conductor_user_ncl: PathBuf,
    /// Conductor generated Nickel document.
    pub conductor_generated_ncl: PathBuf,
    /// Conductor volatile runtime state document path.
    pub conductor_state_config: PathBuf,
    /// Conductor execution-sandbox temporary directory.
    pub conductor_tmp_dir: PathBuf,
    /// Conductor contract export directory.
    pub conductor_schema_dir: PathBuf,
    /// `mediapm` machine-managed state document (`state.json`).
    pub mediapm_state_json: PathBuf,
    /// Runtime dotenv file for local credential overrides.
    pub env_file: PathBuf,
    /// Machine-generated runtime dotenv file.
    pub env_generated_file: PathBuf,
    /// Versioned credential store (`auth.json`).
    pub auth_file: PathBuf,
    /// Runtime root for `mediapm`-owned state under the workspace.
    pub runtime_root: PathBuf,
    /// Directory the Nickel contract sources for `mediapm.ncl` are exported
    /// to: the `mod.ncl`, `v1.ncl`, `v2.ncl`, `v3.ncl`, and `v4.ncl` the runtime evaluates.
    /// `None` means the export is skipped.
    pub schema_export_dir: Option<PathBuf>,
    /// Materialized media library root.
    pub hierarchy_root_dir: PathBuf,
    /// Tool-content unpack cache under the workspace runtime root.
    pub tools_dir: PathBuf,
}

impl MediaPmPaths {
    /// Computes canonical mediapm paths from one workspace root.
    #[must_use]
    pub fn from_root(root_dir: impl Into<PathBuf>) -> Self {
        let root_dir = root_dir.into();
        let runtime_root = root_dir.join(".mediapm");
        let conductor_tmp_dir = mediapm_utils::temp::runtime_dir_for_workspace(&root_dir);
        let auth_file = runtime_root.join("auth.json");

        Self {
            mediapm_ncl: root_dir.join("mediapm.ncl"),
            conductor_user_ncl: root_dir.join("mediapm.conductor.ncl"),
            conductor_generated_ncl: root_dir.join("mediapm.conductor.generated.ncl"),
            conductor_state_config: runtime_root.join("state.conductor.json"),
            conductor_tmp_dir,
            conductor_schema_dir: runtime_root.join("config").join("conductor"),
            mediapm_state_json: runtime_root.join("state.json"),
            env_file: runtime_root.join(".env"),
            env_generated_file: runtime_root.join(".env.generated"),
            schema_export_dir: Some(runtime_root.join("config").join("mediapm")),
            hierarchy_root_dir: root_dir.clone(),
            tools_dir: runtime_root.join("tools"),
            auth_file,
            runtime_root,
            root_dir,
        }
    }

    /// Returns the default path layout rooted at the current working directory.
    #[must_use]
    pub fn from_current_dir() -> Self {
        Self::from_root(Path::new("."))
    }

    /// Returns the runtime-scoped cache root (`<runtime>/cache`).
    ///
    /// The conductor owns this layout and derives the same root for its
    /// maintenance cursor; mediapm reuses that helper instead of joining
    /// `cache` a second time.
    #[must_use]
    pub fn workspace_cache_dir(&self) -> PathBuf {
        mediapm_conductor::cache::workspace_cache_root(&self.runtime_root)
    }

    /// Returns the runtime-scoped shared cache store (`<runtime>/cache/store`).
    #[must_use]
    pub fn workspace_cache_store_dir(&self) -> PathBuf {
        self.workspace_cache_dir().join("store")
    }

    /// Returns the managed yt-dlp cache directory (`<runtime>/cache/yt-dlp`).
    #[must_use]
    pub fn workspace_yt_dlp_cache_dir(&self) -> PathBuf {
        self.workspace_cache_dir().join("yt-dlp")
    }

    /// Returns the managed media-tagger cache root (`<runtime>/cache/media-tagger`).
    #[must_use]
    pub fn workspace_media_tagger_cache_dir(&self) -> PathBuf {
        self.workspace_cache_dir().join("media-tagger")
    }

    /// Returns the workspace cache root (`<runtime>/cache/mediapm`), which
    /// holds `metadata.json` and, when the materializer has written one,
    /// `materialization.json`.
    #[must_use]
    pub fn workspace_mediapm_cache_dir(&self) -> PathBuf {
        self.workspace_cache_dir().join("mediapm")
    }

    /// Applies path overrides from `mediapm.ncl` runtime storage.
    ///
    /// Resolution rules:
    /// - `mediapm_dir` is resolved relative to the outermost `mediapm.ncl`
    ///   directory when provided as a relative path,
    /// - `hierarchy_root_dir` resolves relative to the outermost
    ///   `mediapm.ncl` directory,
    /// - conductor config paths resolve relative to the outermost
    ///   `mediapm.ncl` directory,
    /// - omitted fields keep defaults.
    #[must_use]
    pub fn with_overrides(&self, overrides: &MediaPmPathOverrides) -> Self {
        let config_dir = self.mediapm_ncl.parent().unwrap_or(&self.root_dir);

        let runtime_root = overrides
            .mediapm_dir
            .clone()
            .map_or_else(|| self.runtime_root.clone(), |raw| resolve_path(config_dir, raw));

        let hierarchy_root_dir = normalize_path(
            &overrides
                .hierarchy_root_dir
                .clone()
                .map_or_else(|| config_dir.to_path_buf(), |raw| resolve_path(config_dir, raw)),
        );

        let conductor_tmp_dir = mediapm_utils::temp::runtime_dir_for_workspace(&self.root_dir);

        let conductor_user_ncl = overrides
            .conductor_config
            .clone()
            .map_or_else(|| self.conductor_user_ncl.clone(), |raw| resolve_path(config_dir, raw));

        let conductor_generated_ncl = overrides.conductor_generated_config.clone().map_or_else(
            || self.conductor_generated_ncl.clone(),
            |raw| resolve_path(config_dir, raw),
        );

        let conductor_state_config = overrides.conductor_state_config.clone().map_or_else(
            || runtime_root.join("state.conductor.json"),
            |raw| resolve_path(config_dir, raw),
        );

        let conductor_schema_dir = overrides.conductor_schema_dir.clone().map_or_else(
            || runtime_root.join("config").join("conductor"),
            |raw| resolve_path(config_dir, raw),
        );

        let mediapm_state_json = overrides
            .media_state_config
            .clone()
            .map_or_else(|| runtime_root.join("state.json"), |raw| resolve_path(config_dir, raw));

        let env_file = overrides
            .env_file
            .clone()
            .map_or_else(|| runtime_root.join(".env"), |raw| resolve_path(config_dir, raw));

        let env_generated_file = overrides.env_generated_file.clone().map_or_else(
            || runtime_root.join(".env.generated"),
            |raw| resolve_path(config_dir, raw),
        );

        let schema_export_dir = match &overrides.mediapm_schema_dir {
            None => Some(runtime_root.join("config").join("mediapm")),
            Some(None) => None,
            Some(Some(raw)) => Some(resolve_path(config_dir, raw)),
        };

        let auth_file = overrides
            .auth_file
            .clone()
            .map_or_else(|| runtime_root.join("auth.json"), |raw| resolve_path(config_dir, raw));

        Self {
            root_dir: self.root_dir.clone(),
            mediapm_ncl: self.mediapm_ncl.clone(),
            conductor_user_ncl,
            conductor_generated_ncl,
            conductor_state_config,
            conductor_tmp_dir,
            conductor_schema_dir,
            mediapm_state_json,
            env_file,
            env_generated_file,
            schema_export_dir,
            runtime_root: runtime_root.clone(),
            hierarchy_root_dir,
            tools_dir: runtime_root.join("tools"),
            auth_file,
        }
    }
}

/// Resolves one path value against a base directory unless it is absolute.
#[must_use]
fn resolve_path(base_dir: &Path, raw: impl AsRef<Path>) -> PathBuf {
    let raw = raw.as_ref();
    if raw.is_absolute() { raw.to_path_buf() } else { base_dir.join(raw) }
}

/// Removes `.` components (and a trailing separator) so two spellings of the
/// same path compare equal.
///
/// A document may spell a path as `"."` for "here", which a plain `join`
/// turns into `/workspace/.`: usable for joins, but unequal to `/workspace`.
#[must_use]
fn normalize_path(path: &Path) -> PathBuf {
    path.components().collect()
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{MediaPmPathOverrides, MediaPmPaths};
    use mediapm_utils::temp::runtime_dir_for_workspace;

    #[test]
    fn default_paths_use_dot_mediapm_root() {
        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let paths = MediaPmPaths::from_root(root.path());
        let expected_tmp_dir = runtime_dir_for_workspace(root.path());

        assert_eq!(paths.runtime_root, root.path().join(".mediapm"));
        assert_eq!(paths.hierarchy_root_dir, root.path());
        assert_eq!(
            paths.conductor_state_config,
            root.path().join(".mediapm").join("state.conductor.json")
        );
        assert_eq!(paths.conductor_tmp_dir, expected_tmp_dir);
        assert_eq!(
            paths.conductor_schema_dir,
            root.path().join(".mediapm").join("config").join("conductor")
        );
        assert_eq!(paths.mediapm_state_json, root.path().join(".mediapm").join("state.json"));
        assert_eq!(paths.env_file, root.path().join(".mediapm").join(".env"));
        assert_eq!(paths.env_generated_file, root.path().join(".mediapm").join(".env.generated"));
        assert_eq!(
            paths.schema_export_dir,
            Some(root.path().join(".mediapm").join("config").join("mediapm"))
        );
        assert_eq!(paths.workspace_cache_dir(), root.path().join(".mediapm").join("cache"));
        assert_eq!(
            paths.workspace_cache_store_dir(),
            root.path().join(".mediapm").join("cache").join("store")
        );
        assert_eq!(
            paths.workspace_yt_dlp_cache_dir(),
            root.path().join(".mediapm").join("cache").join("yt-dlp")
        );
        assert_eq!(
            paths.workspace_media_tagger_cache_dir(),
            root.path().join(".mediapm").join("cache").join("media-tagger")
        );
        assert_eq!(
            paths.workspace_mediapm_cache_dir(),
            root.path().join(".mediapm").join("cache").join("mediapm")
        );
        assert_eq!(paths.tools_dir, root.path().join(".mediapm").join("tools"));
    }

    #[test]
    fn overrides_resolve_with_split_roots() {
        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let base = MediaPmPaths::from_root(root.path());
        let overrides = MediaPmPathOverrides {
            mediapm_dir: Some(PathBuf::from(".mediapm-runtime")),
            hierarchy_root_dir: Some(PathBuf::from("library-custom")),
            conductor_config: Some(PathBuf::from("configs/custom.conductor.ncl")),
            conductor_generated_config: Some(PathBuf::from(
                "configs/custom.conductor.generated.ncl",
            )),
            conductor_state_config: Some(PathBuf::from("state/custom.state.ncl")),
            conductor_schema_dir: Some(PathBuf::from("schemas/conductor")),
            media_state_config: Some(PathBuf::from("state/custom.state.mediapm.ncl")),
            env_file: Some(PathBuf::from("state/custom.env")),
            env_generated_file: None,
            auth_file: Some(PathBuf::from("credentials/custom.auth.json")),
            mediapm_schema_dir: Some(Some(PathBuf::from("schemas/mediapm"))),
        };

        let resolved = base.with_overrides(&overrides);
        let expected_tmp_dir = runtime_dir_for_workspace(root.path());

        assert_eq!(resolved.runtime_root, root.path().join(".mediapm-runtime"));
        assert_eq!(resolved.hierarchy_root_dir, root.path().join("library-custom"));
        assert_eq!(resolved.conductor_tmp_dir, expected_tmp_dir);
        assert_eq!(resolved.conductor_schema_dir, root.path().join("schemas/conductor"));
        assert_eq!(
            resolved.conductor_user_ncl,
            root.path().join("configs").join("custom.conductor.ncl")
        );
        assert_eq!(
            resolved.conductor_generated_ncl,
            root.path().join("configs").join("custom.conductor.generated.ncl")
        );
        assert_eq!(
            resolved.conductor_state_config,
            root.path().join("state").join("custom.state.ncl")
        );
        assert_eq!(
            resolved.mediapm_state_json,
            root.path().join("state").join("custom.state.mediapm.ncl")
        );
        assert_eq!(resolved.env_file, root.path().join("state").join("custom.env"));
        assert_eq!(resolved.auth_file, root.path().join("credentials").join("custom.auth.json"));

        let resolved_no_schema =
            MediaPmPaths::from_root(root.path()).with_overrides(&MediaPmPathOverrides {
                mediapm_schema_dir: Some(None),
                ..MediaPmPathOverrides {
                    mediapm_dir: None,
                    hierarchy_root_dir: None,
                    conductor_config: None,
                    conductor_generated_config: None,
                    conductor_state_config: None,
                    conductor_schema_dir: None,
                    media_state_config: None,
                    env_file: None,
                    env_generated_file: None,
                    auth_file: None,
                    mediapm_schema_dir: Some(None),
                }
            });
        assert_eq!(resolved_no_schema.schema_export_dir, None);
    }

    /// A document spells "the workspace root" as `.`; the resolved path is the
    /// normalized directory, so it compares equal to other spellings.
    #[test]
    fn hierarchy_root_dir_normalizes_a_dot_override() {
        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let overrides = MediaPmPathOverrides {
            mediapm_dir: None,
            hierarchy_root_dir: Some(PathBuf::from(".")),
            conductor_config: None,
            conductor_generated_config: None,
            conductor_state_config: None,
            conductor_schema_dir: None,
            media_state_config: None,
            env_file: None,
            env_generated_file: None,
            auth_file: None,
            mediapm_schema_dir: None,
        };
        let resolved = MediaPmPaths::from_root(root.path()).with_overrides(&overrides);
        assert_eq!(resolved.hierarchy_root_dir, root.path());
    }
}

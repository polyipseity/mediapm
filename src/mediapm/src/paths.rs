//! Filesystem path layout helpers for `mediapm` state.

use std::path::{Path, PathBuf};

/// Path-override parameters resolved from `mediapm.ncl` runtime storage (v18).
#[derive(Debug, Default, Clone)]
pub struct MediaPmPathOverrides {
    pub mediapm_dir: Option<PathBuf>,
    pub mediapm_hierarchy_root_dir: Option<PathBuf>,
    pub mediapm_state_config_file: Option<PathBuf>,
    pub mediapm_schema_dir: Option<Option<PathBuf>>,
    pub mediapm_env_generated_file: Option<PathBuf>,
    pub mediapm_generated_conductor_config_file: Option<PathBuf>,
    pub mediapm_auth_file: Option<PathBuf>,
    pub mediapm_cache_dir: Option<PathBuf>,

    pub conductor_config_file: Option<PathBuf>,
    pub conductor_schema_dir: Option<PathBuf>,
    pub conductor_state_config_file: Option<PathBuf>,
    pub conductor_env_file: Option<PathBuf>,
    pub conductor_env_example_file: Option<PathBuf>,
    pub conductor_gitignore_file: Option<PathBuf>,
    pub conductor_step_outputs_dir: Option<PathBuf>,
    pub conductor_provisioned_tools_dir: Option<PathBuf>,
    pub conductor_cache_dir: Option<PathBuf>,
    pub cas_store_dir: Option<PathBuf>,
}

/// Canonical path bundle for one `mediapm` workspace root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaPmPaths {
    pub root_dir: PathBuf,
    pub mediapm_ncl: PathBuf,
    pub conductor_user_ncl: PathBuf,
    pub conductor_generated_ncl: PathBuf,
    pub conductor_state_config: PathBuf,
    pub conductor_tmp_dir: PathBuf,
    pub conductor_schema_dir: PathBuf,
    pub mediapm_state_json: PathBuf,
    pub env_file: PathBuf,
    pub env_generated_file: PathBuf,
    pub auth_file: PathBuf,
    pub runtime_root: PathBuf,
    pub schema_export_dir: Option<PathBuf>,
    pub hierarchy_root_dir: PathBuf,
    pub tools_dir: PathBuf,
    pub mediapm_cache_dir: PathBuf,
    pub conductor_cache_dir: PathBuf,
    pub cas_store_dir: PathBuf,
    pub env_example_file: PathBuf,
    pub gitignore_file: PathBuf,
    pub step_outputs_dir: PathBuf,
}

impl MediaPmPaths {
    #[must_use]
    pub fn from_root(root_dir: impl Into<PathBuf>) -> Self {
        let root_dir = root_dir.into();
        let runtime_root = root_dir.join(".mediapm");
        let conductor_tmp_dir = mediapm_utils::temp::runtime_dir_for_workspace(&root_dir);
        let auth_file = runtime_root.join("auth.json");
        let cache_root = runtime_root.join("cache");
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
            env_example_file: runtime_root.join(".env.example"),
            gitignore_file: runtime_root.join(".gitignore"),
            schema_export_dir: Some(runtime_root.join("config").join("mediapm")),
            hierarchy_root_dir: root_dir.clone(),
            tools_dir: runtime_root.join("tools"),
            mediapm_cache_dir: cache_root.clone(),
            conductor_cache_dir: cache_root,
            cas_store_dir: runtime_root.join("store"),
            step_outputs_dir: runtime_root.join("outputs"),
            auth_file,
            runtime_root,
            root_dir,
        }
    }

    #[must_use]
    pub fn from_current_dir() -> Self {
        Self::from_root(Path::new("."))
    }

    /// Returns the runtime-scoped cache root (`<conductor_cache_dir>`).
    #[must_use]
    pub fn workspace_cache_dir(&self) -> PathBuf {
        self.conductor_cache_dir.clone()
    }

    /// Returns the runtime-scoped shared cache store (`<mediapm_cache_dir>/store`).
    #[must_use]
    pub fn workspace_cache_store_dir(&self) -> PathBuf {
        self.mediapm_cache_dir.join("store")
    }

    /// Returns the managed yt-dlp cache directory (`<mediapm_cache_dir>/yt-dlp`).
    #[must_use]
    pub fn workspace_yt_dlp_cache_dir(&self) -> PathBuf {
        self.mediapm_cache_dir.join("yt-dlp")
    }

    /// Returns the managed media-tagger cache root (`<mediapm_cache_dir>/media-tagger`).
    #[must_use]
    pub fn workspace_media_tagger_cache_dir(&self) -> PathBuf {
        self.mediapm_cache_dir.join("media-tagger")
    }

    /// Returns the workspace mediapm cache root (`<mediapm_cache_dir>/mediapm`).
    #[must_use]
    pub fn workspace_mediapm_cache_dir(&self) -> PathBuf {
        self.mediapm_cache_dir.join("mediapm")
    }

    #[must_use]
    pub fn with_overrides(&self, overrides: &MediaPmPathOverrides) -> Self {
        let config_dir = self.mediapm_ncl.parent().unwrap_or(&self.root_dir);

        let runtime_root = overrides
            .mediapm_dir
            .clone()
            .map_or_else(|| self.runtime_root.clone(), |raw| resolve_path(config_dir, raw));

        let hierarchy_root_dir = normalize_path(
            &overrides
                .mediapm_hierarchy_root_dir
                .clone()
                .map_or_else(|| config_dir.to_path_buf(), |raw| resolve_path(config_dir, raw)),
        );

        let conductor_tmp_dir = mediapm_utils::temp::runtime_dir_for_workspace(&self.root_dir);

        let conductor_user_ncl = overrides
            .conductor_config_file
            .clone()
            .map_or_else(|| self.conductor_user_ncl.clone(), |raw| resolve_path(config_dir, raw));

        let conductor_generated_ncl =
            overrides.mediapm_generated_conductor_config_file.clone().map_or_else(
                || self.conductor_generated_ncl.clone(),
                |raw| resolve_path(config_dir, raw),
            );

        let conductor_state_config = overrides.conductor_state_config_file.clone().map_or_else(
            || runtime_root.join("state.conductor.json"),
            |raw| resolve_path(config_dir, raw),
        );

        let conductor_schema_dir = overrides.conductor_schema_dir.clone().map_or_else(
            || runtime_root.join("config").join("conductor"),
            |raw| resolve_path(config_dir, raw),
        );

        let mediapm_state_json = overrides
            .mediapm_state_config_file
            .clone()
            .map_or_else(|| runtime_root.join("state.json"), |raw| resolve_path(config_dir, raw));

        let env_file = overrides
            .conductor_env_file
            .clone()
            .map_or_else(|| runtime_root.join(".env"), |raw| resolve_path(config_dir, raw));

        let env_generated_file = overrides.mediapm_env_generated_file.clone().map_or_else(
            || runtime_root.join(".env.generated"),
            |raw| resolve_path(config_dir, raw),
        );

        let schema_export_dir = match &overrides.mediapm_schema_dir {
            None => Some(runtime_root.join("config").join("mediapm")),
            Some(None) => None,
            Some(Some(raw)) => Some(resolve_path(config_dir, raw)),
        };

        let auth_file = overrides
            .mediapm_auth_file
            .clone()
            .map_or_else(|| runtime_root.join("auth.json"), |raw| resolve_path(config_dir, raw));

        let mediapm_cache_dir = overrides
            .mediapm_cache_dir
            .clone()
            .map_or_else(|| runtime_root.join("cache"), |raw| resolve_path(config_dir, raw));
        let conductor_cache_dir = overrides
            .conductor_cache_dir
            .clone()
            .map_or_else(|| mediapm_cache_dir.clone(), |raw| resolve_path(config_dir, raw));
        let cas_store_dir = overrides
            .cas_store_dir
            .clone()
            .map_or_else(|| runtime_root.join("store"), |raw| resolve_path(config_dir, raw));
        let env_example_file = overrides
            .conductor_env_example_file
            .clone()
            .map_or_else(|| runtime_root.join(".env.example"), |raw| resolve_path(config_dir, raw));
        let gitignore_file = overrides
            .conductor_gitignore_file
            .clone()
            .map_or_else(|| runtime_root.join(".gitignore"), |raw| resolve_path(config_dir, raw));
        let step_outputs_dir = overrides
            .conductor_step_outputs_dir
            .clone()
            .map_or_else(|| runtime_root.join("outputs"), |raw| resolve_path(config_dir, raw));
        let tools_dir = overrides
            .conductor_provisioned_tools_dir
            .clone()
            .map_or_else(|| runtime_root.join("tools"), |raw| resolve_path(config_dir, raw));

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
            env_example_file,
            schema_export_dir,
            runtime_root: runtime_root.clone(),
            hierarchy_root_dir,
            tools_dir,
            mediapm_cache_dir,
            conductor_cache_dir,
            cas_store_dir,
            gitignore_file,
            step_outputs_dir,
            auth_file,
        }
    }
}

#[must_use]
fn resolve_path(base_dir: &Path, raw: impl AsRef<Path>) -> PathBuf {
    let raw = raw.as_ref();
    if raw.is_absolute() { raw.to_path_buf() } else { base_dir.join(raw) }
}

#[must_use]
fn normalize_path(path: &Path) -> PathBuf {
    path.components().collect()
}

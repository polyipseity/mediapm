//! Filesystem path layout helpers for `mediapm` state.

use std::path::{Path, PathBuf};

/// Three-state override for the mediapm schema export directory.
///
/// `Default` keeps the resolved default (`{runtime_root}/schemas/mediapm/`),
/// `Disabled` skips export, and `Path` exports to an explicit directory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum MediapmSchemasDirOverride {
    /// Use the default `{runtime_root}/schemas/mediapm/`.
    #[default]
    Default,
    /// Disable mediapm schema export.
    Disabled,
    /// Export to this explicit path.
    Path(PathBuf),
}

/// Path-override parameters resolved from `mediapm.ncl` runtime storage (v18).
#[derive(Debug, Default, Clone)]
pub struct MediaPmPathOverrides {
    pub mediapm_dir: Option<PathBuf>,
    pub mediapm_hierarchy_root_dir: Option<PathBuf>,
    pub mediapm_state_config_file: Option<PathBuf>,
    pub mediapm_schemas_dir: MediapmSchemasDirOverride,
    pub mediapm_env_generated_file: Option<PathBuf>,
    pub mediapm_generated_conductor_config_file: Option<PathBuf>,
    pub mediapm_auth_file: Option<PathBuf>,
    pub mediapm_cache_dir: Option<PathBuf>,

    pub conductor_config_file: Option<PathBuf>,
    pub conductor_schemas_dir: Option<PathBuf>,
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
    pub conductor_schemas_dir: PathBuf,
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
            conductor_schemas_dir: runtime_root.join("schemas").join("conductor"),
            mediapm_state_json: runtime_root.join("state.json"),
            env_file: runtime_root.join(".env"),
            env_generated_file: runtime_root.join(".env.generated"),
            env_example_file: runtime_root.join(".env.example"),
            gitignore_file: runtime_root.join(".gitignore"),
            schema_export_dir: Some(runtime_root.join("schemas").join("mediapm")),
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
        let runtime_root =
            resolve_override(config_dir, overrides.mediapm_dir.clone(), &self.runtime_root);
        let hierarchy_root_dir = normalize_path(&resolve_override(
            config_dir,
            overrides.mediapm_hierarchy_root_dir.clone(),
            config_dir,
        ));
        let conductor_tmp_dir = mediapm_utils::temp::runtime_dir_for_workspace(&self.root_dir);
        let mediapm_cache_dir = resolve_override(
            config_dir,
            overrides.mediapm_cache_dir.clone(),
            &runtime_root.join("cache"),
        );
        let schema_export_dir = match &overrides.mediapm_schemas_dir {
            MediapmSchemasDirOverride::Default => {
                Some(runtime_root.join("schemas").join("mediapm"))
            }
            MediapmSchemasDirOverride::Disabled => None,
            MediapmSchemasDirOverride::Path(raw) => Some(resolve_path(config_dir, raw)),
        };
        Self {
            root_dir: self.root_dir.clone(),
            mediapm_ncl: self.mediapm_ncl.clone(),
            conductor_user_ncl: resolve_override(
                config_dir,
                overrides.conductor_config_file.clone(),
                &self.conductor_user_ncl,
            ),
            conductor_generated_ncl: resolve_override(
                config_dir,
                overrides.mediapm_generated_conductor_config_file.clone(),
                &self.conductor_generated_ncl,
            ),
            conductor_state_config: resolve_override(
                config_dir,
                overrides.conductor_state_config_file.clone(),
                &runtime_root.join("state.conductor.json"),
            ),
            conductor_tmp_dir,
            conductor_schemas_dir: resolve_override(
                config_dir,
                overrides.conductor_schemas_dir.clone(),
                &runtime_root.join("schemas").join("conductor"),
            ),
            mediapm_state_json: resolve_override(
                config_dir,
                overrides.mediapm_state_config_file.clone(),
                &runtime_root.join("state.json"),
            ),
            env_file: resolve_override(
                config_dir,
                overrides.conductor_env_file.clone(),
                &runtime_root.join(".env"),
            ),
            env_generated_file: resolve_override(
                config_dir,
                overrides.mediapm_env_generated_file.clone(),
                &runtime_root.join(".env.generated"),
            ),
            env_example_file: resolve_override(
                config_dir,
                overrides.conductor_env_example_file.clone(),
                &runtime_root.join(".env.example"),
            ),
            schema_export_dir,
            runtime_root: runtime_root.clone(),
            hierarchy_root_dir,
            tools_dir: resolve_override(
                config_dir,
                overrides.conductor_provisioned_tools_dir.clone(),
                &runtime_root.join("tools"),
            ),
            mediapm_cache_dir: mediapm_cache_dir.clone(),
            conductor_cache_dir: resolve_override(
                config_dir,
                overrides.conductor_cache_dir.clone(),
                &mediapm_cache_dir,
            ),
            cas_store_dir: resolve_override(
                config_dir,
                overrides.cas_store_dir.clone(),
                &runtime_root.join("store"),
            ),
            gitignore_file: resolve_override(
                config_dir,
                overrides.conductor_gitignore_file.clone(),
                &runtime_root.join(".gitignore"),
            ),
            step_outputs_dir: resolve_override(
                config_dir,
                overrides.conductor_step_outputs_dir.clone(),
                &runtime_root.join("outputs"),
            ),
            auth_file: resolve_override(
                config_dir,
                overrides.mediapm_auth_file.clone(),
                &runtime_root.join("auth.json"),
            ),
        }
    }
}

#[must_use]
fn resolve_override(config_dir: &Path, raw: Option<PathBuf>, default: &Path) -> PathBuf {
    raw.map_or_else(|| default.to_path_buf(), |raw| resolve_path(config_dir, raw))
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

#[cfg(test)]
mod tests {
    use super::*;

    /// `Disabled` is a programmatic override that skips mediapm schema export.
    #[test]
    fn mediapm_schemas_dir_disabled_skips_export() {
        let paths = MediaPmPaths::from_root("/repo");
        let resolved = paths.with_overrides(&MediaPmPathOverrides {
            mediapm_schemas_dir: MediapmSchemasDirOverride::Disabled,
            ..MediaPmPathOverrides::default()
        });
        assert_eq!(resolved.schema_export_dir, None);
    }
}

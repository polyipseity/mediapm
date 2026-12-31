//! Standalone helper functions for mediapm service operations.
//!
//! This module provides reusable functions used by [`MediaPmService`] that
//! are not directly tied to the service struct's lifecycle, including
//! document loading.
//!
//! [`MediaPmService`]: crate::service::MediaPmService

use std::path::{Path, PathBuf};

use crate::config::{MediaPmDocument, MediaRuntimeStorage, load_mediapm_document};
use crate::error::MediaPmError;
use crate::paths::{MediaPmPathOverrides, MediaPmPaths, MediapmSchemasDirOverride};

/// Returns the builtin tool ids a generated document may carry.
///
/// Derived from the conductor's production builtin set rather than restated
/// here: a builtin added to the registry reaches this list without a second
/// edit, and a registration marked `test_only` never does. The document writer
/// enumerates that set directly; this is the flat id list for callers that need
/// only the ids.
#[must_use]
pub fn registered_builtin_ids() -> Vec<String> {
    mediapm_conductor::tools::registered_production_builtin_ids()
}

/// Ensures the mediapm document exists, loading it from disk or creating an
/// explicit default.
///
/// A missing document is generated from the resolved default model with every
/// schema value stated (see [`crate::config::versions::explicit_document`]) and
/// published atomically, so the first reader of a fresh workspace sees the
/// whole surface rather than an empty file it has to interpret through
/// defaults. An existing document is never rewritten here.
///
/// # Errors
///
/// Returns [`MediaPmError::Io`] if the document file exists but cannot be
/// read, if its directory cannot be created, or if the default cannot be
/// written, and [`MediaPmError::Serialization`] if it cannot be parsed.
pub(crate) fn ensure_and_load_mediapm_document(
    paths: &MediaPmPaths,
) -> Result<MediaPmDocument, MediaPmError> {
    if paths.mediapm_ncl.exists() {
        load_mediapm_document(&paths.mediapm_ncl)
    } else {
        let document = MediaPmDocument::default();
        let config_dir = paths.mediapm_ncl.parent().unwrap_or(&paths.root_dir);
        let explicit = crate::config::versions::explicit_document(&document, config_dir)?;
        if let Some(parent) = paths.mediapm_ncl.parent() {
            std::fs::create_dir_all(parent).map_err(|source| MediaPmError::Io {
                operation: "create mediapm document directory".to_string(),
                path: parent.to_path_buf(),
                source,
            })?;
        }
        crate::config::save_mediapm_document(&paths.mediapm_ncl, &explicit)?;
        Ok(explicit)
    }
}

/// Returns the explicit path override, or `None` when the value is defaulted.
#[must_use]
fn opt_path(path: &mediapm_utils::Value::Resolved<PathBuf>) -> Option<PathBuf> {
    if path.is_explicit() { Some(path.value().clone()) } else { None }
}

/// Resolves effective paths for a given root, merging the mediapm
/// document with caller overrides exactly as the service does.
///
/// A missing document resolves to the default runtime meaning. This function
/// never creates `mediapm.ncl`; the service constructor is the bootstrap path.
///
/// # Errors
///
/// Returns [`MediaPmError::Io`] if the document cannot be read, or
/// [`MediaPmError::Serialization`] if it cannot be parsed.
pub fn resolve_effective_paths_for_root(
    root_dir: &Path,
    runtime_storage_overrides: &MediaRuntimeStorage,
) -> Result<MediaPmPaths, MediaPmError> {
    let merged = resolve_effective_runtime_storage_for_root(root_dir, runtime_storage_overrides)?;
    Ok(paths_for_runtime_storage(root_dir, &merged))
}

/// Resolves effective paths from already-merged runtime storage.
#[must_use]
fn paths_for_runtime_storage(root_dir: &Path, merged: &MediaRuntimeStorage) -> MediaPmPaths {
    let p = &merged.paths;
    let overrides = MediaPmPathOverrides {
        mediapm_dir: opt_path(&p.mediapm_dir),
        mediapm_hierarchy_root_dir: opt_path(&p.mediapm_hierarchy_root_dir),
        mediapm_state_config_file: opt_path(&p.mediapm_state_config_file),
        mediapm_schemas_dir: opt_path(&p.mediapm_schemas_dir)
            .map_or(MediapmSchemasDirOverride::Default, MediapmSchemasDirOverride::Path),
        mediapm_env_generated_file: opt_path(&p.mediapm_env_generated_file),
        mediapm_generated_conductor_config_file: opt_path(
            &p.mediapm_generated_conductor_config_file,
        ),
        mediapm_auth_file: opt_path(&merged.auth.file),
        mediapm_cache_dir: opt_path(&p.mediapm_cache_dir),
        conductor_config_file: opt_path(&p.conductor_config_file),
        conductor_schemas_dir: opt_path(&p.conductor_schemas_dir),
        conductor_state_config_file: opt_path(&p.conductor_state_config_file),
        conductor_env_file: opt_path(&p.conductor_env_file),
        conductor_env_example_file: opt_path(&p.conductor_env_example_file),
        conductor_gitignore_file: opt_path(&p.conductor_gitignore_file),
        conductor_step_outputs_dir: opt_path(&p.conductor_step_outputs_dir),
        conductor_provisioned_tools_dir: opt_path(&p.conductor_provisioned_tools_dir),
        conductor_cache_dir: opt_path(&p.conductor_cache_dir),
        cas_store_dir: opt_path(&p.cas_store_dir),
    };
    MediaPmPaths::from_root(root_dir).with_overrides(&overrides)
}

/// Resolves the workspace runtime policy for a root, merging the mediapm
/// document with caller overrides exactly as the service does.
///
/// A missing document resolves to the default runtime meaning and is not
/// created.
///
/// # Errors
///
/// Returns [`MediaPmError::Io`] if the document cannot be read, or
/// [`MediaPmError::Serialization`] if it cannot be parsed.
pub fn resolve_effective_runtime_storage_for_root(
    root_dir: &Path,
    runtime_storage_overrides: &MediaRuntimeStorage,
) -> Result<MediaRuntimeStorage, MediaPmError> {
    let effective_paths = MediaPmPaths::from_root(root_dir);
    let doc = if effective_paths.mediapm_ncl.exists() {
        crate::config::load_mediapm_document(&effective_paths.mediapm_ncl)?
    } else {
        MediaPmDocument::default()
    };
    let mut runtime = doc.runtime_value();
    runtime.tools = doc.tools_map().clone();
    let base_paths = crate::config::RuntimeBasePaths {
        workspace_root: root_dir.to_path_buf(),
        mediapm_dir: effective_paths.runtime_root.clone(),
    };
    let resolved_document_runtime =
        crate::config::versions::resolve_runtime_storage(&runtime, &base_paths);
    Ok(crate::merge_runtime_storage(&resolved_document_runtime, runtime_storage_overrides))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RuntimePathsConfig;

    /// Ensures `registered_builtin_ids` follows the registry's production
    /// entries: the five real builtins are present and the `flaky` double is
    /// not, because a generated document may carry only production builtins.
    #[test]
    fn registered_builtin_ids_returns_expected_set() {
        let ids = registered_builtin_ids();
        for expected in ["echo@v1", "fs@v1", "import@v1", "export@v1", "archive@v1"] {
            assert!(ids.iter().any(|id| id == expected), "missing {expected}");
        }
        assert!(
            !ids.iter().any(|id| id == "flaky@v1"),
            "the flaky test double must never be offered to a document writer"
        );
    }

    #[test]
    fn auth_file_override_reaches_effective_paths() {
        let mut rt = MediaRuntimeStorage::default();
        rt.auth.file = mediapm_utils::Value::Resolved::Explicit(std::path::PathBuf::from(
            "/elsewhere/auth.json",
        ));
        let paths = resolve_effective_paths_for_root(std::path::Path::new("/workspace"), &rt)
            .expect("resolve paths");
        assert_eq!(paths.auth_file, std::path::PathBuf::from("/elsewhere/auth.json"));
    }

    #[test]
    fn auth_file_defaults_inside_the_runtime_root() {
        let paths = crate::paths::MediaPmPaths::from_root("/workspace");
        assert_eq!(paths.auth_file, paths.runtime_root.join("auth.json"));
    }

    /// A missing document is created on disk with every schema value stated,
    /// and loading it again reads the file instead of regenerating it.
    #[test]
    fn ensure_and_load_creates_the_explicit_default_document() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let paths = crate::paths::MediaPmPaths::from_root(dir.path());
        assert!(!paths.mediapm_ncl.exists(), "fresh root has no document");

        let document = ensure_and_load_mediapm_document(&paths).expect("create the default");
        assert!(paths.mediapm_ncl.exists(), "the default document must be written");
        assert!(
            document
                .runtime
                .as_stated()
                .expect("runtime stated")
                .paths
                .as_stated()
                .expect("paths stated")
                .mediapm_dir
                .is_stated(),
            "the default is fully stated"
        );

        let source = std::fs::read_to_string(&paths.mediapm_ncl).expect("read the default");
        assert!(
            source.contains("conductor_config_file = \"mediapm.conductor.ncl\""),
            "the written default states the conductor path:\n{source}"
        );

        // A second call must not rewrite an existing document: append a marker
        // and check it survives.
        let mut marked = source;
        marked.push_str("\n# user marker\n");
        std::fs::write(&paths.mediapm_ncl, &marked).expect("mark the document");
        ensure_and_load_mediapm_document(&paths).expect("load the existing document");
        assert_eq!(
            std::fs::read_to_string(&paths.mediapm_ncl).expect("read again"),
            marked,
            "an existing document is never rewritten by ensure"
        );
    }

    /// Ensures `resolve_effective_paths_for_root` works with overrides.
    #[test]
    fn resolve_effective_paths_for_root_applies_overrides() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let overrides = MediaRuntimeStorage {
            paths: RuntimePathsConfig {
                mediapm_dir: mediapm_utils::Value::Resolved::Explicit(std::path::PathBuf::from(
                    ".custom-mediapm",
                )),
                ..RuntimePathsConfig::default()
            },
            ..MediaRuntimeStorage::default()
        };
        let paths =
            resolve_effective_paths_for_root(dir.path(), &overrides).expect("resolve paths");
        assert_eq!(paths.runtime_root, dir.path().join(".custom-mediapm"));
    }

    /// A document-declared hierarchy root must be visible to standalone path
    /// resolution so post-sync consumers inspect the same library tree the
    /// service materialized.
    #[test]
    fn resolve_effective_paths_for_root_reads_document_hierarchy_root() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        std::fs::write(
            dir.path().join("mediapm.ncl"),
            "{ version = 21, runtime.paths.mediapm_hierarchy_root_dir = \"media\" }\n",
        )
        .expect("write document");
        let paths = resolve_effective_paths_for_root(dir.path(), &MediaRuntimeStorage::default())
            .expect("resolve paths");
        assert_eq!(paths.hierarchy_root_dir, dir.path().join("media"));
    }

    /// Caller overrides outrank document-declared runtime paths.
    #[test]
    fn resolve_effective_paths_for_root_prefers_caller_override_over_document() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        std::fs::write(
            dir.path().join("mediapm.ncl"),
            "{ version = 21, runtime.paths.mediapm_hierarchy_root_dir = \"media\" }\n",
        )
        .expect("write document");
        let overrides = MediaRuntimeStorage {
            paths: RuntimePathsConfig {
                mediapm_hierarchy_root_dir: mediapm_utils::Value::Resolved::Explicit(
                    std::path::PathBuf::from("override-media"),
                ),
                ..RuntimePathsConfig::default()
            },
            ..MediaRuntimeStorage::default()
        };
        let paths =
            resolve_effective_paths_for_root(dir.path(), &overrides).expect("resolve paths");
        assert_eq!(paths.hierarchy_root_dir, dir.path().join("override-media"));
    }
}

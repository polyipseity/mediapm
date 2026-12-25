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
use crate::paths::{MediaPmPathOverrides, MediaPmPaths};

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
        if let Some(parent) = paths.mediapm_ncl.parent() {
            std::fs::create_dir_all(parent).map_err(|source| MediaPmError::Io {
                operation: "create mediapm document directory".to_string(),
                path: parent.to_path_buf(),
                source,
            })?;
        }
        crate::config::save_mediapm_document(&paths.mediapm_ncl, &document)?;
        // Return the same explicit value that was written, so an in-memory
        // caller and the file agree instead of the caller seeing the sparse
        // default the writer expanded.
        let config_dir = paths.mediapm_ncl.parent().unwrap_or(&paths.root_dir);
        crate::config::versions::explicit_document(&document, config_dir)
    }
}

/// Converts a `PathBuf` override into an `Option<PathBuf>`, mapping empty
/// paths to `None` (use computed default).
#[must_use]
fn opt_path(path: &Path) -> Option<PathBuf> {
    if path.as_os_str().is_empty() { None } else { Some(path.to_path_buf()) }
}

/// Resolves effective paths for a given root, applying runtime storage
/// overrides.
///
/// This is the standalone version that does not require a service instance.
#[must_use]
pub fn resolve_effective_paths_for_root(
    root_dir: &Path,
    runtime_storage_overrides: &MediaRuntimeStorage,
) -> MediaPmPaths {
    let overrides = MediaPmPathOverrides {
        mediapm_dir: opt_path(&runtime_storage_overrides.paths.mediapm_dir),
        hierarchy_root_dir: opt_path(&runtime_storage_overrides.paths.hierarchy_root_dir),
        conductor_config: opt_path(&runtime_storage_overrides.paths.conductor.conductor_config),
        conductor_generated_config: opt_path(
            &runtime_storage_overrides.paths.conductor.conductor_generated_config,
        ),
        conductor_state_config: opt_path(
            &runtime_storage_overrides.paths.conductor.conductor_state_config,
        ),
        conductor_schema_dir: opt_path(
            &runtime_storage_overrides.paths.conductor.conductor_schema_dir,
        ),
        media_state_config: opt_path(&runtime_storage_overrides.paths.mediapm_state_config),
        env_file: opt_path(&runtime_storage_overrides.paths.conductor.env_file),
        env_generated_file: opt_path(&runtime_storage_overrides.paths.conductor.env_generated_file),
        auth_file: opt_path(&runtime_storage_overrides.auth.file),
        mediapm_schema_dir: if runtime_storage_overrides
            .paths
            .mediapm_schema_dir
            .as_os_str()
            .is_empty()
        {
            None
        } else {
            Some(Some(runtime_storage_overrides.paths.mediapm_schema_dir.clone()))
        },
    };
    MediaPmPaths::from_root(root_dir).with_overrides(&overrides)
}

/// Resolves the workspace runtime policy for a root, merging the mediapm
/// document with caller overrides exactly as the service does.
///
/// Standalone entry points that touch a CAS without building a service (the
/// global tool-cache maintenance commands) use this so the verify strategies
/// and reconstructed-bytes cache TTL they open with are the same ones a run
/// would use.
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
    let doc = ensure_and_load_mediapm_document(&effective_paths)?;
    let mut runtime = doc.runtime.clone();
    runtime.tools = doc.tools.clone();
    let base_paths = crate::config::RuntimeBasePaths {
        workspace_root: root_dir.to_path_buf(),
        mediapm_dir: effective_paths.runtime_root.clone(),
    };
    let resolved_document_runtime =
        crate::config::versions::resolve_runtime_storage(&runtime, &doc.auth, &base_paths);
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
        rt.auth.file = std::path::PathBuf::from("/elsewhere/auth.json");
        let paths = resolve_effective_paths_for_root(std::path::Path::new("/workspace"), &rt);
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
        assert!(document.runtime.paths.mediapm_dir.is_some(), "the default is fully stated");

        let source = std::fs::read_to_string(&paths.mediapm_ncl).expect("read the default");
        assert!(
            source.contains("conductor_config = \"mediapm.conductor.ncl\""),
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
                mediapm_dir: ".custom-mediapm".into(),
                ..RuntimePathsConfig::default()
            },
            ..MediaRuntimeStorage::default()
        };
        let paths = resolve_effective_paths_for_root(dir.path(), &overrides);
        assert_eq!(paths.runtime_root, dir.path().join(".custom-mediapm"));
    }
}

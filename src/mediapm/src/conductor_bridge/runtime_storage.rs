//! Runtime-storage path defaulting helpers.
//!
//! These are the one statement of how a conductor runtime path resolves. Both
//! the runtime (when it loads a document) and the writers (when they record the
//! default a document stands for) call them, so a written value cannot mean
//! something different from what the next run resolves.

use std::path::{Path, PathBuf};

use crate::paths::MediaPmPaths;

/// The directory the conductor resolves a relative runtime path against.
///
/// The conductor derives it from the first document it loads, in rank order:
/// `mediapm.conductor.ncl` then `mediapm.conductor.generated.ncl` (see
/// [`conductor_config_sources`](crate::conductor_bridge::documents::conductor_config_sources)).
/// Only existing documents count, so a moved
/// conductor config directory moves the base with it. When neither document
/// exists, this sync is about to write the generated one, so its directory is
/// the first source the next conductor load will see; the conductor's own
/// fallback (`conductor_dir`, the runtime root here) only applies to a load
/// that never sees either document.
pub(crate) fn conductor_config_base_dir(paths: &MediaPmPaths) -> PathBuf {
    let outermost = if paths.conductor_user_ncl.exists() {
        &paths.conductor_user_ncl
    } else {
        &paths.conductor_generated_ncl
    };
    outermost.parent().unwrap_or(paths.root_dir.as_path()).to_path_buf()
}

/// Resolves the step-outputs root a mediapm document setting selects.
///
/// An empty setting is the omitted sentinel and keeps
/// `<conductor dir>/outputs` (the runtime root here). An absolute setting is
/// kept, and a relative one resolves against the outermost conductor config
/// directory, exactly as the conductor resolves it at run time.
pub(crate) fn resolved_step_outputs_root(paths: &MediaPmPaths, stated: &Path) -> PathBuf {
    let default_root = paths.runtime_root.join("outputs");
    if stated.as_os_str().is_empty() {
        default_root
    } else if stated.is_absolute() {
        stated.to_path_buf()
    } else {
        conductor_config_base_dir(paths).join(stated)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::resolved_step_outputs_root;
    use crate::paths::MediaPmPaths;

    #[test]
    fn resolved_step_outputs_root_anchors_relative_paths_on_the_outermost_document() {
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let conductor_dir = tmp.path().join("conductor-config");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor config dir");
        let mut paths = MediaPmPaths::from_root(tmp.path());
        paths.conductor_user_ncl = conductor_dir.join("mediapm.conductor.ncl");
        std::fs::write(&paths.conductor_user_ncl, "{ version = 12 }")
            .expect("write the user conductor document");

        assert_eq!(
            resolved_step_outputs_root(&paths, Path::new("custom/outputs")),
            conductor_dir.join("custom/outputs"),
            "a relative setting resolves against the outermost conductor document"
        );
        assert_eq!(
            resolved_step_outputs_root(&paths, Path::new("")),
            paths.runtime_root.join("outputs"),
            "an omitted setting keeps the runtime-root default"
        );
    }
}

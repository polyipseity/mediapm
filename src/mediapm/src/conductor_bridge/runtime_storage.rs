//! Runtime-storage path defaulting helpers.
//!
//! These are the one statement of how a conductor runtime path resolves. Both
//! the runtime (when it loads a document) and the writers (when they record the
//! default a document stands for) call them, so a written value cannot mean
//! something different from what the next run resolves.

#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;

use crate::paths::MediaPmPaths;

/// The directory the conductor resolves a relative runtime path against.
///
/// The outermost conductor config document is the user config
/// (`mediapm.conductor.ncl`, rank 0). Resolution is anchored on that document's
/// directory regardless of whether either config file exists at stamp time, so
/// the same layout always produces the same base.
pub(crate) fn conductor_config_base_dir(paths: &MediaPmPaths) -> PathBuf {
    paths.conductor_user_ncl.parent().unwrap_or(paths.root_dir.as_path()).to_path_buf()
}

/// Resolves the step-outputs root a mediapm document setting selects.
///
/// An empty setting is the omitted sentinel and keeps
/// `<conductor dir>/outputs` (the runtime root here). An absolute setting is
/// kept, and a relative one resolves against the outermost conductor config
/// directory, exactly as the conductor resolves it at run time.
#[cfg(test)]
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

    use super::{conductor_config_base_dir, resolved_step_outputs_root};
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

    /// A relative step-outputs path resolves against the outermost (user)
    /// conductor config directory regardless of which config files exist at
    /// stamp time.
    #[test]
    fn resolved_step_outputs_root_is_deterministic_independent_of_config_file_existence() {
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let user_dir = tmp.path().join("user-config");
        let generated_dir = tmp.path().join("generated-config");
        std::fs::create_dir_all(&user_dir).expect("create user config dir");
        std::fs::create_dir_all(&generated_dir).expect("create generated config dir");

        let mut paths = MediaPmPaths::from_root(tmp.path());
        paths.conductor_user_ncl = user_dir.join("mediapm.conductor.ncl");
        paths.conductor_generated_ncl = generated_dir.join("mediapm.conductor.generated.ncl");

        let expected = user_dir.join("custom/outputs");

        // Absent: neither config file exists.
        assert!(
            !paths.conductor_user_ncl.exists(),
            "precondition: user config file must be absent"
        );
        assert!(
            !paths.conductor_generated_ncl.exists(),
            "precondition: generated config file must be absent"
        );
        assert_eq!(
            conductor_config_base_dir(&paths),
            user_dir,
            "base dir must be the outermost config dir when no config files exist"
        );
        assert_eq!(
            resolved_step_outputs_root(&paths, Path::new("custom/outputs")),
            expected,
            "a relative setting resolves against the outermost config dir when no config files exist"
        );

        // Absent user, existing generated.
        std::fs::write(&paths.conductor_generated_ncl, "{ version = 12 }")
            .expect("write the generated conductor document");
        assert!(
            !paths.conductor_user_ncl.exists(),
            "precondition: user config file must still be absent"
        );
        assert!(
            paths.conductor_generated_ncl.exists(),
            "precondition: generated config file must exist"
        );
        assert_eq!(
            conductor_config_base_dir(&paths),
            user_dir,
            "base dir must be the outermost config dir when only the generated config exists"
        );
        assert_eq!(
            resolved_step_outputs_root(&paths, Path::new("custom/outputs")),
            expected,
            "a relative setting resolves against the outermost config dir when only the generated config exists"
        );

        // Both exist.
        std::fs::write(&paths.conductor_user_ncl, "{ version = 12 }")
            .expect("write the user conductor document");
        assert!(paths.conductor_user_ncl.exists(), "precondition: user config file must exist");
        assert_eq!(
            conductor_config_base_dir(&paths),
            user_dir,
            "base dir must be the outermost config dir when both config files exist"
        );
        assert_eq!(
            resolved_step_outputs_root(&paths, Path::new("custom/outputs")),
            expected,
            "a relative setting resolves against the outermost config dir when both config files exist"
        );
    }
}

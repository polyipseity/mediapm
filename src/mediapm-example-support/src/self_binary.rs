//! Host self-binary lookup shared by the example preflight.
//!
//! The preflight itself lives in [`crate::platform_binaries`]. This module owns
//! the two pieces that need the running example's own location: the
//! [`SELF_BINARY_DIR_ENV`] hook name and the `mediapm` binary cargo built beside
//! the example.

use std::path::{Path, PathBuf};

/// Environment hook that makes the provisioner resolve release-layout
/// siblings from this directory instead of the running binary's directory.
pub const SELF_BINARY_DIR_ENV: &str = "MEDIAPM_SELF_BINARY_DIR";

/// The `mediapm` executable cargo built beside the running example.
///
/// The example runs from inside the target directory
/// (`target/<profile>/examples/...` or `target/<triple>/<profile>/...`), so the
/// binary is `target/<profile>/mediapm[.exe]`. It is required, not searched for
/// elsewhere: an example that executes a payload cannot run without it, and
/// examples do not receive `CARGO_BIN_EXE_mediapm`, which cargo defines for
/// integration tests and benches only.
///
/// # Errors
///
/// Returns a message naming the missing binary and the build command when the
/// running example is outside a cargo target directory or the binary is absent.
pub(crate) fn host_self_binary() -> Result<PathBuf, String> {
    let exe = std::env::current_exe()
        .map_err(|error| format!("cannot resolve the running example's path: {error}"))?;
    let components: Vec<_> = exe.components().collect();
    let target = components
        .iter()
        .rposition(|component| component.as_os_str() == std::ffi::OsStr::new("target"))
        .ok_or_else(|| {
            format!(
                "the running example '{}' is not inside a cargo target directory, \
                 so the mediapm binary it needs cannot be located",
                exe.display(),
            )
        })?;
    let component = |index: usize| {
        components.get(index).map(|part| part.as_os_str().to_string_lossy().into_owned())
    };
    let profile = match component(target + 1) {
        Some(after) if matches!(after.as_str(), "debug" | "release") => after,
        _ => component(target + 2).ok_or_else(|| {
            format!(
                "the running example '{}' names no cargo profile after its target directory",
                exe.display(),
            )
        })?,
    };
    let mut target_dir = PathBuf::new();
    for part in &components[..=target] {
        target_dir.push(part.as_os_str());
    }
    let path = target_dir.join(profile).join(format!("mediapm{}", std::env::consts::EXE_SUFFIX));
    if !path.is_file() {
        return Err(format!(
            "the mediapm binary '{}' is missing; build it with `cargo build -p mediapm`",
            path.display(),
        ));
    }
    Ok(path)
}

/// Gives `path` the executable bit the provisioner expects of the host payload.
///
/// A hard link already inherits it; a copy needs it restored.
#[cfg_attr(
    not(unix),
    expect(
        clippy::unnecessary_wraps,
        reason = "the executable bit this sets exists only on unix, but the signature is shared with the fallible unix body"
    )
)]
pub(crate) fn set_executable(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::symlink_metadata(path)?.permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(path, permissions)?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

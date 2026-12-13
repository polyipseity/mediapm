//! Hermetic stand-ins for the self-binary payloads a tool sync provisions.
//!
//! A sync provisions the `mediapm` executable itself for every supported
//! platform, resolving one release-layout sibling per platform under
//! `libexec/mediapm/` beside the running binary. Integration tests compile the crate without `cfg(test)` and
//! take the real path, so they write those siblings themselves and point the
//! service's `self_binary_dir_override` at them.
//!
//! The platform names come from the caller, which reads them from `mediapm`'s
//! own matrix (`mediapm::self_binary_spec::platforms`). This crate must never
//! name a platform itself, or it would become a second copy of that matrix.

use std::io::Write;
use std::path::Path;

/// Environment hook that makes the provisioner treat this directory as the
/// running binary's directory, resolving `libexec/mediapm/` under it.
///
/// The runtime-storage override wins over it; integration tests keep it absent
/// and use the override.
pub const SELF_BINARY_DIR_ENV: &str = "MEDIAPM_SELF_BINARY_DIR";

/// Writes one executable stand-in per platform into `dir`.
///
/// `platforms` holds `(os, arch, release-layout sibling name)` for each
/// supported platform, in matrix order. Only the release name is used here;
/// the contents differ per OS so the provisioned content map keeps three
/// distinct hashes, which is what the strict three-platform contract checks.
/// The architecture is part of the name, not of the bytes.
///
/// `dir` is `<exe-dir>/libexec/mediapm`, the layout an installation has. The
/// caller owns it: create it first, keep it alive for as long as the service
/// reads it, and pass `<exe-dir>` as `self_binary_dir_override`; the service
/// resolves `libexec/mediapm/` under that directory.
///
/// Every file is created with `create_new`, which refuses an existing path
/// (including a symlink) rather than following it.
///
/// # Errors
///
/// Returns the I/O error when a fixture cannot be created or made executable.
pub fn write_self_binary_fixtures(
    dir: &Path,
    platforms: &[(&str, &str, String)],
) -> std::io::Result<()> {
    for (os, _arch, release_name) in platforms {
        let path = dir.join(release_name);
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path)?;
        file.write_all(format!("{os}-self-binary").as_bytes())?;
        set_executable(&path)?;
    }
    Ok(())
}

/// Gives `path` the executable bit the provisioner expects of a payload.
#[cfg_attr(
    not(unix),
    expect(
        clippy::unnecessary_wraps,
        reason = "the executable bit this sets exists only on unix, but the signature is shared with the fallible unix body"
    )
)]
fn set_executable(path: &Path) -> std::io::Result<()> {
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    /// A symlink squatting on a fixture name is refused, never followed.
    #[test]
    fn an_existing_symlink_is_refused_not_followed() {
        let root = mediapm_utils::temp::output_dir().expect("temp dir");
        let target = root.path().join("outside");
        std::fs::write(&target, b"outside").expect("write target");
        let name = "mediapm-linux-x86_64";
        std::os::unix::fs::symlink(&target, root.path().join(name)).expect("symlink");
        let platforms = [("linux", "x86_64", name.to_string())];

        let result = write_self_binary_fixtures(root.path(), &platforms);

        assert!(result.is_err(), "a pre-existing symlink must be refused");
        assert_eq!(
            std::fs::read(&target).expect("read target"),
            b"outside",
            "the symlink target must stay untouched"
        );
    }
}

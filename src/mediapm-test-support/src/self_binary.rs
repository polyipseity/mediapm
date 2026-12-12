//! Hermetic stand-ins for the self-binary payloads a tool sync provisions.
//!
//! A sync provisions the `mediapm` executable itself for every supported
//! platform, resolving one release-layout sibling per platform next to the
//! running binary. Unit tests have an in-crate fallback, but integration tests
//! compile the crate without `cfg(test)` and take the real path, so they need
//! those siblings to exist and the [`SELF_BINARY_DIR_ENV`] hook to point at
//! them.
//!
//! The platform names come from the caller, which reads them from `mediapm`'s
//! own matrix (`mediapm::self_binary_spec::platforms`). This crate must never
//! name a platform itself, or it would become a second copy of that matrix.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use mediapm_utils::temp::{ManagedTempDir, output_dir};

/// Environment hook that makes the provisioner resolve release-layout
/// siblings from this directory instead of the running binary's directory.
pub const SELF_BINARY_DIR_ENV: &str = "MEDIAPM_SELF_BINARY_DIR";

/// Ensures one executable stand-in per platform exists and points
/// [`SELF_BINARY_DIR_ENV`] at the directory holding them, once per process.
///
/// `platforms` holds `(os, arch, release-layout sibling name)` for each
/// supported platform, in matrix order. Only the release name is used here;
/// the contents differ per OS so the provisioned content map keeps three
/// distinct hashes, which is what the strict three-platform contract checks.
/// The architecture is part of the name, not of the bytes.
///
/// The fixture root is a fresh `mediapm-output-*` directory owned by a static,
/// so it is unique to this process: two nextest processes can never share a
/// path and read each other's half-written fixture. It lives until the process
/// exits and the temp janitor reclaims it, because the hook stays set for the
/// whole run.
///
/// Returns the fixture directory. The environment hook is set on the first
/// call and never restored: every later call in the process sees the same
/// matrix, and a cleanup would race the tests still reading it.
///
/// # Panics
///
/// Panics when the fixture directory or a fixture executable cannot be
/// created. An existing path is never reused or followed: every fixture is
/// created with `create_new`, which refuses a regular file or symlink already
/// sitting at that name.
#[must_use]
pub fn ensure_self_binary_test_fixtures(platforms: &[(&str, &str, String)]) -> PathBuf {
    /// The fixture root, held for the process lifetime.
    static ROOT: OnceLock<ManagedTempDir> = OnceLock::new();
    /// The same root as a plain path, handed back to every caller.
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let root = ROOT.get_or_init(|| output_dir().expect("create self-binary fixture dir"));
        let dir = root.path().to_path_buf();
        write_fixtures(&dir, platforms).expect("write self-binary fixtures");
        // SAFETY: this runs once per process inside the `OnceLock`, before any
        // reader in this process can see a different value, and the value never
        // changes again, so no reader observes a torn write.
        unsafe { std::env::set_var(SELF_BINARY_DIR_ENV, &dir) };
        dir
    })
    .clone()
}

/// Writes one executable stand-in per platform into `dir`.
///
/// Every file is created with `create_new`, which refuses an existing path
/// (including a symlink) rather than following it.
fn write_fixtures(dir: &Path, platforms: &[(&str, &str, String)]) -> std::io::Result<()> {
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
        let root = output_dir().expect("temp dir");
        let target = root.path().join("outside");
        std::fs::write(&target, b"outside").expect("write target");
        let name = "mediapm-linux-x86_64";
        std::os::unix::fs::symlink(&target, root.path().join(name)).expect("symlink");
        let platforms = [("linux", "x86_64", name.to_string())];

        let result = write_fixtures(root.path(), &platforms);

        assert!(result.is_err(), "a pre-existing symlink must be refused");
        assert_eq!(
            std::fs::read(&target).expect("read target"),
            b"outside",
            "the symlink target must stay untouched"
        );
    }
}

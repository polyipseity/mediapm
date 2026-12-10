//! Self-binary payloads for examples.
//!
//! An example runs the real provisioner, which wants the `mediapm` executable
//! itself for every supported platform: one release-layout sibling per
//! platform next to the running binary. An example never cross-builds, so the
//! host platform gets the `mediapm` binary cargo already built beside it and
//! every other platform gets a marked placeholder, with the
//! [`SELF_BINARY_DIR_ENV`] hook pointing the provisioner at the set.
//!
//! The host binary is real because a demo's `media-tagger` step executes it,
//! and it must be built first: examples do not get `CARGO_BIN_EXE_mediapm`, so
//! run `cargo build -p mediapm` (or a command that builds all targets) before
//! `cargo test --example` / `cargo run --example`. A placeholder is a text
//! file, never an executable: its first line names the format and the rest
//! names the platform, so a run that tried to execute a foreign one fails on
//! the header rather than running the wrong bytes. Every file is written under
//! a per-process temp directory, never beside the real target binary.
//!
//! The platform names come from the caller, which reads them from `mediapm`'s
//! own matrix. This crate must never name a platform itself, or it would
//! become a second copy of that matrix.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use mediapm_utils::temp::{ManagedTempDir, output_dir};

/// Environment hook that makes the provisioner resolve release-layout
/// siblings from this directory instead of the running binary's directory.
pub const SELF_BINARY_DIR_ENV: &str = "MEDIAPM_SELF_BINARY_DIR";

/// Installs the self-binary payload set for `platforms` and points
/// [`SELF_BINARY_DIR_ENV`] at it, once per process.
///
/// `platforms` holds `(os, arch, release-layout sibling name)` for each
/// supported platform, in matrix order. Returns the payload directory.
///
/// The payload root is a fresh `mediapm-output-*` directory owned by a static,
/// so it is unique to this process: two example processes can never share a
/// path and read each other's half-written payload. It lives until the process
/// exits and the temp janitor reclaims it, because the hook stays set for the
/// whole run. The environment hook is set on the first call and never
/// restored: every later call in the process sees the same matrix, and a
/// cleanup would race the example tests still reading it.
///
/// # Panics
///
/// Panics when the host `mediapm` binary cannot be located, or when a payload
/// file cannot be created. An existing path is never reused or followed:
/// every file is created with `create_new`, which refuses a regular file or
/// symlink already sitting at that name.
#[must_use]
pub fn install_self_binary_payloads(platforms: &[(&str, &str, String)]) -> PathBuf {
    /// The payload root, held for the process lifetime.
    static ROOT: OnceLock<ManagedTempDir> = OnceLock::new();
    /// The same root as a plain path, handed back to every caller.
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let root = ROOT.get_or_init(|| output_dir().expect("create self-binary payload dir"));
        let dir = root.path().to_path_buf();
        let host_binary = host_self_binary().unwrap_or_else(|error| panic!("{error}"));
        write_payloads(&dir, platforms, &host_binary).expect("write self-binary payloads");
        // SAFETY: this runs once per process inside the `OnceLock`, before any
        // reader in this process can see a different value, and the value never
        // changes again, so no reader observes a torn write.
        unsafe { std::env::set_var(SELF_BINARY_DIR_ENV, &dir) };
        dir
    })
    .clone()
}

/// Writes one payload per platform into `dir`.
///
/// The platform matching the running host is a copy of `host_binary`; every
/// other one is a marked text placeholder. Split from
/// [`install_self_binary_payloads`] so the file contents are testable without
/// touching the process environment.
///
/// Every file is created with `create_new`, which refuses an existing path
/// (including a symlink) rather than following it.
///
/// # Errors
///
/// Returns the I/O error from copying the host binary or writing a
/// placeholder.
pub fn write_payloads(
    dir: &Path,
    platforms: &[(&str, &str, String)],
    host_binary: &Path,
) -> std::io::Result<()> {
    let host = (std::env::consts::OS, std::env::consts::ARCH);
    for (os, arch, release_name) in platforms {
        let path = dir.join(release_name);
        let mut payload = std::fs::OpenOptions::new().write(true).create_new(true).open(&path)?;
        if (*os, *arch) == host {
            let mut source = std::fs::File::open(host_binary)?;
            std::io::copy(&mut source, &mut payload)?;
            drop(payload);
            set_executable(&path)?;
        } else {
            write!(
                payload,
                "mediapm-example-placeholder v1\nos={os}\narch={arch}\nrelease={release_name}\n"
            )?;
        }
    }
    Ok(())
}

/// Gives `path` the executable bit the provisioner expects of the host payload.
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

/// The `mediapm` executable cargo built beside the running example.
///
/// The example runs from inside the target directory
/// (`target/<profile>/examples/...` or `target/<triple>/<profile>/...`), so the
/// binary is `target/<profile>/mediapm[.exe]`. It is required, not searched for
/// elsewhere: an example that executes a payload cannot run without it, and
/// examples do not receive `CARGO_BIN_EXE_mediapm`, which cargo defines for
/// integration tests and benches only.
fn host_self_binary() -> Result<PathBuf, String> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_host_platforms_are_marked_text_placeholders() {
        let root = mediapm_utils::temp::output_dir().expect("temp dir");
        let host_binary = root.path().join("mediapm");
        std::fs::write(&host_binary, b"host-binary").expect("write host binary");
        let foreign = if std::env::consts::OS == "linux" { "windows" } else { "linux" };
        let platforms = [
            (foreign, "x86_64", format!("mediapm-{foreign}-x86_64")),
            (
                std::env::consts::OS,
                std::env::consts::ARCH,
                format!("mediapm-{}-{}", std::env::consts::OS, std::env::consts::ARCH),
            ),
        ];

        write_payloads(root.path(), &platforms, &host_binary).expect("write payloads");

        let placeholder =
            std::fs::read_to_string(root.path().join(&platforms[0].2)).expect("read placeholder");
        assert!(placeholder.starts_with("mediapm-example-placeholder v1\n"));
        assert!(placeholder.contains(&format!("os={foreign}\n")));
        assert!(placeholder.contains("arch=x86_64\n"));
        let host = std::fs::read(root.path().join(&platforms[1].2)).expect("read host payload");
        assert_eq!(host, b"host-binary");
    }

    /// A symlink squatting on a payload name is refused, never followed.
    #[cfg(unix)]
    #[test]
    fn an_existing_symlink_is_refused_not_followed() {
        let root = mediapm_utils::temp::output_dir().expect("temp dir");
        let host_binary = root.path().join("mediapm");
        std::fs::write(&host_binary, b"host-binary").expect("write host binary");
        let target = root.path().join("outside");
        std::fs::write(&target, b"outside").expect("write target");
        let name = format!("mediapm-{}-{}", std::env::consts::OS, std::env::consts::ARCH);
        std::os::unix::fs::symlink(&target, root.path().join(&name)).expect("symlink");
        let platforms = [(std::env::consts::OS, std::env::consts::ARCH, name)];

        let result = write_payloads(root.path(), &platforms, &host_binary);

        assert!(result.is_err(), "a pre-existing symlink must be refused");
        assert_eq!(
            std::fs::read(&target).expect("read target"),
            b"outside",
            "the symlink target must stay untouched"
        );
    }
}

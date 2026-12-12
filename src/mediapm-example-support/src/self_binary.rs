//! Host self-binary lookup shared by the example preflight.
//!
//! The preflight itself lives in [`crate::platform_binaries`]. This module owns
//! the two pieces that need the running example's own location: the
//! [`SELF_BINARY_DIR_ENV`] hook name and the `mediapm` binary cargo built beside
//! the example.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Command;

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
/// A missing binary is built on demand with `cargo build -p mediapm` (honouring
/// `CARGO` and `CARGO_TARGET_DIR`, and `--release` for a release example), so
/// `cargo run --example` works on a clean target. A test build never builds:
/// the examples' embedded `#[cfg(test)]` tests call the same `main`, and must
/// stay hermetic and deterministic.
///
/// # Errors
///
/// Returns a message naming the missing binary and the build command when the
/// running example is outside a cargo target directory, when the binary is
/// absent and may not be built, or when the build fails.
pub(crate) fn host_self_binary() -> Result<PathBuf, String> {
    let exe = std::env::current_exe()
        .map_err(|error| format!("cannot resolve the running example's path: {error}"))?;
    ensure_self_binary(&exe, !cfg!(test))
}

/// Where the `mediapm` binary cargo built beside `exe` lives.
struct SelfBinaryLayout {
    /// Cargo target directory holding the example.
    target_dir: PathBuf,
    /// Cargo profile directory name, `debug`, `release`, or a custom profile.
    profile: String,
}

impl SelfBinaryLayout {
    /// Derives the layout from the running example's path.
    fn resolve(exe: &Path) -> Result<Self, String> {
        let components: Vec<_> = exe.components().collect();
        let target = components
            .iter()
            .rposition(|component| component.as_os_str() == OsStr::new("target"))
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
        Ok(Self { target_dir, profile })
    }

    /// Path of the `mediapm` binary for this layout.
    fn binary(&self) -> PathBuf {
        self.target_dir.join(&self.profile).join(format!("mediapm{}", std::env::consts::EXE_SUFFIX))
    }

    /// The existing error for a binary that is still absent.
    fn missing(&self) -> String {
        format!(
            "the mediapm binary '{}' is missing; build it with `cargo build -p mediapm`",
            self.binary().display(),
        )
    }

    /// The `cargo build -p mediapm` command that produces this layout's binary.
    fn build_command(&self) -> Command {
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"));
        let mut command = Command::new(cargo);
        command.args(["build", "-p", "mediapm"]);
        if self.profile == "release" {
            command.arg("--release");
        }
        if let Some(target_dir) = std::env::var_os("CARGO_TARGET_DIR") {
            command.arg("--target-dir").arg(target_dir);
        }
        command
    }
}

/// Renders `command` for an error message, program first.
fn command_line(command: &Command) -> String {
    let mut parts = vec![command.get_program().to_string_lossy().into_owned()];
    parts.extend(command.get_args().map(|arg| arg.to_string_lossy().into_owned()));
    parts.join(" ")
}

/// Resolves the binary beside `exe`, building it once when missing and allowed.
fn ensure_self_binary(exe: &Path, may_build: bool) -> Result<PathBuf, String> {
    let layout = SelfBinaryLayout::resolve(exe)?;
    let binary = layout.binary();
    if binary.is_file() {
        return Ok(binary);
    }
    if !may_build {
        return Err(layout.missing());
    }
    let mut command = layout.build_command();
    let line = command_line(&command);
    let status = command.status().map_err(|error| format!("cannot run `{line}`: {error}"))?;
    if !status.success() {
        return Err(format!("`{line}` failed with {status}"));
    }
    if binary.is_file() { Ok(binary) } else { Err(layout.missing()) }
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

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    #[cfg(unix)]
    use std::fs;
    use std::sync::{Mutex, MutexGuard, OnceLock};

    #[cfg(unix)]
    use mediapm_utils::temp::ManagedTempDir;
    use mediapm_utils::temp::output_dir;

    use super::*;

    /// Serializes environment mutation across this test binary, restoring on drop.
    static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

    const CONTROLLED_ENV: [&str; 5] =
        ["CARGO", "CARGO_TARGET_DIR", "FAKE_CARGO_LOG", "FAKE_CARGO_CREATE", "FAKE_CARGO_FAILS"];

    struct EnvGuard {
        _lock: MutexGuard<'static, ()>,
        previous: Vec<(&'static str, Option<OsString>)>,
    }

    impl EnvGuard {
        fn take() -> Self {
            let lock = ENV_LOCK
                .get_or_init(|| Mutex::new(()))
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let previous =
                CONTROLLED_ENV.iter().map(|name| (*name, std::env::var_os(name))).collect();
            Self { _lock: lock, previous }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            // SAFETY: the guard still owns the process-wide env lock here.
            unsafe {
                for (name, value) in &self.previous {
                    match value {
                        Some(value) => std::env::set_var(name, value),
                        None => std::env::remove_var(name),
                    }
                }
            }
        }
    }

    /// A fake `cargo` that records its argv, then creates (or refuses to create)
    /// the binary the example expects.
    #[cfg(unix)]
    struct FakeCargo {
        _guard: EnvGuard,
        root: ManagedTempDir,
        example: PathBuf,
        binary: PathBuf,
        log: PathBuf,
    }

    #[cfg(unix)]
    impl FakeCargo {
        fn new(profile: &str) -> Self {
            const SCRIPT: &str = "#!/bin/sh\n\
                printf '%s\\n' \"$@\" > \"$FAKE_CARGO_LOG\"\n\
                if [ \"${FAKE_CARGO_FAILS:-}\" = 1 ]; then exit 1; fi\n\
                mkdir -p \"$(dirname \"$FAKE_CARGO_CREATE\")\"\n\
                : > \"$FAKE_CARGO_CREATE\"\n";
            let guard = EnvGuard::take();
            let root = output_dir().expect("temp root");
            let script = root.path().join("fake-cargo.sh");
            fs::write(&script, SCRIPT).expect("write fake cargo");
            set_executable(&script).expect("make fake cargo executable");
            let example = root.path().join("target").join(profile).join("examples").join("demo");
            let binary = root
                .path()
                .join("target")
                .join(profile)
                .join(format!("mediapm{}", std::env::consts::EXE_SUFFIX));
            let log = root.path().join("invocations");
            // SAFETY: `_guard` owns the process-wide env lock for this test.
            unsafe {
                std::env::set_var("CARGO", &script);
                std::env::set_var("FAKE_CARGO_LOG", &log);
                std::env::set_var("FAKE_CARGO_CREATE", &binary);
            }
            Self { _guard: guard, root, example, binary, log }
        }

        fn invocations(&self) -> Vec<String> {
            match fs::read_to_string(&self.log) {
                Ok(text) => text.lines().map(str::to_owned).collect(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(error) => panic!("cannot read the invocation log: {error}"),
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_present_binary_runs_no_build() {
        let fake = FakeCargo::new("debug");
        fs::create_dir_all(fake.binary.parent().expect("binary parent")).expect("binary dir");
        fs::write(&fake.binary, b"binary").expect("write binary");

        let path = ensure_self_binary(&fake.example, true).expect("a present binary resolves");

        assert_eq!(path, fake.binary);
        assert_eq!(fake.invocations(), Vec::<String>::new(), "no build when the binary exists");
    }

    #[cfg(unix)]
    #[test]
    fn a_missing_binary_builds_once_in_debug() {
        let fake = FakeCargo::new("debug");

        let path = ensure_self_binary(&fake.example, true).expect("the on-demand build resolves");

        assert_eq!(path, fake.binary);
        assert_eq!(fake.invocations(), ["build", "-p", "mediapm"]);
    }

    #[cfg(unix)]
    #[test]
    fn a_release_example_builds_with_release() {
        let fake = FakeCargo::new("release");

        ensure_self_binary(&fake.example, true).expect("the release build resolves");

        assert_eq!(fake.invocations(), ["build", "-p", "mediapm", "--release"]);
    }

    #[cfg(unix)]
    #[test]
    fn cargo_target_dir_is_forwarded() {
        let fake = FakeCargo::new("debug");
        let target_dir = fake.root.path().join("shared-target");
        // SAFETY: the fake's guard owns the process-wide env lock.
        unsafe { std::env::set_var("CARGO_TARGET_DIR", &target_dir) };

        ensure_self_binary(&fake.example, true).expect("the build resolves");

        let argv = fake.invocations();
        let flag = argv.iter().position(|arg| arg == "--target-dir").expect("flag forwarded");
        assert_eq!(argv.get(flag + 1), Some(&target_dir.to_string_lossy().into_owned()));
    }

    #[cfg(unix)]
    #[test]
    fn a_failing_build_names_the_command_and_status() {
        let fake = FakeCargo::new("debug");
        // SAFETY: the fake's guard owns the process-wide env lock.
        unsafe { std::env::set_var("FAKE_CARGO_FAILS", "1") };

        let error =
            ensure_self_binary(&fake.example, true).expect_err("a failed build is an error");

        assert!(error.contains("build -p mediapm"), "the error names the command: {error}");
        assert!(error.contains("exit status: 1"), "the error names the exit status: {error}");
        assert!(!fake.binary.exists(), "a failed build must not invent the binary");
    }

    #[test]
    fn a_test_build_returns_the_existing_error_without_spawning() {
        let _guard = EnvGuard::take();
        let root = output_dir().expect("temp root");
        let example = root.path().join("target").join("debug").join("examples").join("demo");
        let log = root.path().join("invocations");
        // SAFETY: `_guard` owns the process-wide env lock for this test.
        unsafe {
            std::env::set_var("CARGO", root.path().join("never-run"));
            std::env::set_var("FAKE_CARGO_LOG", &log);
        }

        let error = ensure_self_binary(&example, !cfg!(test))
            .expect_err("a test build never builds the binary");

        let binary = root
            .path()
            .join("target")
            .join("debug")
            .join(format!("mediapm{}", std::env::consts::EXE_SUFFIX));
        assert_eq!(
            error,
            format!(
                "the mediapm binary '{}' is missing; build it with `cargo build -p mediapm`",
                binary.display()
            )
        );
        assert!(!log.exists(), "no cargo invocation may happen in a test build");
    }

    #[cfg(unix)]
    #[test]
    fn host_self_binary_never_spawns_in_a_test_build() {
        let _guard = EnvGuard::take();
        let root = output_dir().expect("temp root");
        let script = root.path().join("fake-cargo.sh");
        fs::write(&script, "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$FAKE_CARGO_LOG\"\n")
            .expect("write fake cargo");
        set_executable(&script).expect("make fake cargo executable");
        let log = root.path().join("invocations");
        // SAFETY: `_guard` owns the process-wide env lock for this test.
        unsafe {
            std::env::set_var("CARGO", &script);
            std::env::set_var("FAKE_CARGO_LOG", &log);
        }

        let _ = host_self_binary();

        assert!(!log.exists(), "host_self_binary must not spawn a build under cfg(test)");
    }
}

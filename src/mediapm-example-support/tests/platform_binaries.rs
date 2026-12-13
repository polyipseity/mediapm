//! Contract tests for the example platform-binary preflight.
//!
//! The preflight stages the release-layout sibling set a tool sync provisions
//! the `mediapm` binary from: the host platform is the real binary, every other
//! platform is a marked shim. These tests pin the report, the shim format, the
//! opt-out, and the `MEDIAPM_SELF_BINARY_DIR` hook.
//!
//! The host payload is the `mediapm` binary cargo built beside the test binary,
//! so a clean target needs `cargo build -p mediapm` first. `cargo test-all` and
//! `cargo test-pkg` build every target and need no extra step.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard, OnceLock};

use mediapm_example_support::SELF_BINARY_DIR_ENV;
use mediapm_example_support::platform_binaries::{PreflightOptions, ensure_self_binaries};
use mediapm_platforms::{PLATFORMS, Platform};
use mediapm_utils::temp::output_dir;

/// Serializes env mutation across this test binary, restoring on drop.
static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

struct EnvGuard {
    _lock: MutexGuard<'static, ()>,
    previous: Option<OsString>,
}

impl EnvGuard {
    fn take() -> Self {
        let lock = ENV_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let previous = std::env::var_os(SELF_BINARY_DIR_ENV);
        Self { _lock: lock, previous }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        // SAFETY: the guard still owns the process-wide env lock here.
        unsafe {
            match &self.previous {
                Some(value) => std::env::set_var(SELF_BINARY_DIR_ENV, value),
                None => std::env::remove_var(SELF_BINARY_DIR_ENV),
            }
        }
    }
}

/// The matrix entry this test process runs on, or `None` outside the matrix.
fn host_platform() -> Option<Platform> {
    mediapm_platforms::host(&PLATFORMS).copied()
}

#[test]
fn host_platform_is_real_and_the_other_two_are_marked_shims() {
    let _guard = EnvGuard::take();
    let root = output_dir().expect("temp root");

    let report =
        ensure_self_binaries(root.path(), PreflightOptions::default()).expect("preflight runs");

    let host = host_platform();
    if let Some(host) = host {
        assert_eq!(report.real, vec![host], "exactly the host platform is real");
        let expected_shims: Vec<Platform> =
            PLATFORMS.into_iter().filter(|platform| *platform != host).collect();
        assert_eq!(report.shimmed, expected_shims, "every other platform is shimmed");
    } else {
        // Documented `None` behaviour: a host outside the matrix (an x86_64
        // macOS host) owns no payload, so every platform is staged as a shim.
        assert!(report.real.is_empty(), "an unsupported host has no real payload");
        assert_eq!(report.shimmed, PLATFORMS.to_vec(), "an unsupported host shims every platform");
    }

    let hook = std::env::var_os(SELF_BINARY_DIR_ENV).expect("the hook points at the exe directory");
    let exe_dir = PathBuf::from(hook);
    assert_eq!(exe_dir, root.path(), "the hook names the directory standing in for the executable");
    let dir = exe_dir.join("libexec").join("mediapm");
    assert!(dir.starts_with(root.path()), "payloads live under the given root: {}", dir.display());
    for platform in PLATFORMS {
        let path = dir.join(platform.release_name());
        let bytes = std::fs::read(&path)
            .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
        if host_platform() == Some(platform) {
            assert!(
                !bytes.starts_with(b"mediapm-shim v1"),
                "the host payload must be the real binary, not a shim: {}",
                path.display()
            );
            assert!(
                !bytes.is_empty(),
                "the host payload is the running binary: {}",
                path.display()
            );
        } else {
            let text = String::from_utf8(bytes)
                .unwrap_or_else(|error| panic!("{} is not text: {error}", path.display()));
            assert!(
                text.starts_with("mediapm-shim v1\n"),
                "{} must start with the shim header, got {text:?}",
                path.display()
            );
            assert!(text.contains(&format!("os={}\n", platform.os)), "{text:?}");
            assert!(text.contains(&format!("arch={}\n", platform.arch)), "{text:?}");
        }
    }
}

#[test]
fn skip_reports_nothing_and_writes_nothing() {
    let _guard = EnvGuard::take();
    let root = output_dir().expect("temp root");
    let sentinel = root.path().join("sentinel");
    // SAFETY: `EnvGuard` owns the process-wide env lock for this test.
    unsafe { std::env::set_var(SELF_BINARY_DIR_ENV, &sentinel) };

    let report =
        ensure_self_binaries(root.path(), PreflightOptions { skip: true }).expect("skip succeeds");

    assert!(report.real.is_empty(), "skip reports no real platform");
    assert!(report.shimmed.is_empty(), "skip reports no shimmed platform");
    assert_eq!(
        std::fs::read_dir(root.path()).expect("read root").count(),
        0,
        "skip must write nothing"
    );
    assert_eq!(
        std::env::var_os(SELF_BINARY_DIR_ENV),
        Some(sentinel.into_os_string()),
        "skip must leave the hook untouched"
    );
}

/// A symlink squatting on a payload name is replaced, never followed.
#[cfg(unix)]
#[test]
fn an_existing_symlink_is_replaced_not_followed() {
    let _guard = EnvGuard::take();
    let root = output_dir().expect("temp root");
    let foreign = PLATFORMS
        .into_iter()
        .find(|platform| host_platform() != Some(*platform))
        .expect("a non-host platform exists");
    let dir = root.path().join("libexec").join("mediapm");
    std::fs::create_dir_all(&dir).expect("payload dir");
    let target = root.path().join("outside");
    std::fs::write(&target, b"outside").expect("write target");
    std::os::unix::fs::symlink(&target, dir.join(foreign.release_name())).expect("symlink");

    ensure_self_binaries(root.path(), PreflightOptions::default()).expect("preflight runs");

    assert_eq!(std::fs::read(&target).expect("read target"), b"outside", "target stays untouched");
    let payload = std::fs::read(dir.join(foreign.release_name())).expect("payload is a real file");
    assert!(payload.starts_with(b"mediapm-shim v1"), "the symlink was replaced by a shim");
}

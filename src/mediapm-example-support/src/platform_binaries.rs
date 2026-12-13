//! Example preflight for the self-binary payload set.
//!
//! A tool sync provisions the `mediapm` executable itself for every supported
//! platform: one release-layout sibling per platform under
//! `libexec/mediapm/` beside the running binary. An example never cross-builds,
//! so [`ensure_self_binaries`] stages the set under the example's isolated cache
//! root instead: the host platform is the real `mediapm` binary cargo built
//! beside the example, and every other platform is a marked shim.
//! [`SELF_BINARY_DIR_ENV`] then points the provisioner at the directory
//! standing in for the executable, so it resolves the same
//! `libexec/mediapm/<release-name>` layout an installation has.
//!
//! The host platform is [`mediapm_platforms::host`]'s answer, which is `None` on
//! a host outside the matrix (an `x86_64` macOS host, since the matrix's macOS
//! payload is fixed to aarch64). Nothing can be the real payload there, so every
//! platform is staged as a shim.
//!
//! A shim carries the [`SHIM_HEADER`] marker and its platform, so a run that
//! tried to execute a foreign one fails on the header instead of running the
//! wrong bytes. The consumer in `mediapm` refuses a shim staged for a platform
//! whose OS is the host OS; see `provision_self_binary_payload_from_exe`.
//!
//! Examples do not get `CARGO_BIN_EXE_mediapm`: the self-binary lookup builds
//! the host payload on demand when it is missing, except in test builds, which
//! never build.
//!
//! Every file is written under the caller's root, never beside the real target
//! binary. The platform names come from [`PLATFORMS`], the one matrix shared with
//! `mediapm`'s provisioner and the cross-build tool.

use std::io::{self, Write};
use std::path::Path;

use mediapm_platforms::{PLATFORMS, Platform};

use crate::self_binary::{SELF_BINARY_DIR_ENV, host_self_binary, set_executable};

/// First line of every staged shim, marking it as not executable payload.
pub const SHIM_HEADER: &str = "mediapm-shim v1";

/// Environment variable that opts an example out of the preflight.
///
/// The `--no-cross-build` flag is the same opt-out on the command line; either
/// one restores the provisioner's hard error for a missing platform binary.
pub const SKIP_CROSS_BUILD_ENV: &str = "MEDIAPM_SKIP_CROSS_BUILD";

/// Subdirectory of the example cache root holding the staged payload set.
///
/// The same `libexec/mediapm` shape an installation has, so a staged example
/// resolves through exactly the production path.
const PAYLOAD_SUBDIR: &str = "libexec/mediapm";

/// What the preflight should do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PreflightOptions {
    /// Stage nothing and report nothing, leaving the provisioner's own
    /// resolution (and its hard error) in charge.
    pub skip: bool,
}

impl PreflightOptions {
    /// Options for an example that parsed `--no-cross-build`.
    ///
    /// The flag and [`SKIP_CROSS_BUILD_ENV`] are one opt-out: either one skips.
    #[must_use]
    pub fn from_flag(no_cross_build: bool) -> Self {
        Self { skip: no_cross_build || std::env::var_os(SKIP_CROSS_BUILD_ENV).is_some() }
    }
}

/// What the preflight staged.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PreflightReport {
    /// Platforms whose sibling is the real host binary, in matrix order.
    pub real: Vec<Platform>,
    /// Platforms whose sibling is a marked shim, in matrix order.
    pub shimmed: Vec<Platform>,
}

/// Stages the self-binary payload set for every platform under `root`.
///
/// The files land in `root/libexec/mediapm/<release-layout sibling name>` and
/// the [`SELF_BINARY_DIR_ENV`] hook is set to `root`, the directory standing in
/// for the running executable. The host platform is
/// a hard link to the `mediapm` binary cargo built beside the running example,
/// or a copy when a link is impossible (a different filesystem, or a Windows
/// account without link privilege). Every other platform, and every platform on
/// a host outside the matrix, is a shim whose first line is [`SHIM_HEADER`].
///
/// An existing file or symlink at a payload name is removed and replaced, never
/// followed; a directory there is an error. Re-running against the same root is
/// therefore safe and refreshes every payload.
///
/// With [`PreflightOptions::skip`] set, nothing is written, the hook is left
/// untouched, and the report is empty.
///
/// # Errors
///
/// Returns an error when the host `mediapm` binary cannot be located or read,
/// when the payload directory cannot be created, or when a payload cannot be
/// written.
pub fn ensure_self_binaries(root: &Path, opts: PreflightOptions) -> io::Result<PreflightReport> {
    if opts.skip {
        return Ok(PreflightReport::default());
    }
    let host_binary =
        host_self_binary().map_err(|message| io::Error::new(io::ErrorKind::NotFound, message))?;
    let dir = root.join(PAYLOAD_SUBDIR);
    std::fs::create_dir_all(&dir)?;
    let host = host_platform();
    let mut report = PreflightReport::default();
    for platform in PLATFORMS {
        let path = dir.join(platform.release_name());
        clear_payload_path(&path)?;
        if Some(platform) == host {
            stage_host_payload(&host_binary, &path)?;
            report.real.push(platform);
        } else {
            write_shim(&path, platform)?;
            report.shimmed.push(platform);
        }
    }
    // SAFETY: example callers hold `mediapm::example_isolation`'s process env
    // lock around this call, and the value is written once before the tool sync
    // that reads it starts. The test binary serializes its own calls the same way.
    unsafe { std::env::set_var(SELF_BINARY_DIR_ENV, root) };
    Ok(report)
}

/// Prints one line per staged platform to stderr.
///
/// stderr, not stdout: the progress examples print their transcript on stdout,
/// and a redirected capture must stay byte-for-byte comparable.
pub fn print_preflight_report(report: &PreflightReport) {
    for platform in PLATFORMS {
        let state = if report.real.contains(&platform) {
            "real"
        } else if report.shimmed.contains(&platform) {
            "shim"
        } else {
            continue;
        };
        eprintln!("self-binary {}: {state}", platform.release_name());
    }
}

/// The matrix entry this process runs on, or `None` outside the matrix.
fn host_platform() -> Option<Platform> {
    mediapm_platforms::host(&PLATFORMS).copied()
}

/// Removes whatever regular file or symlink sits at `path`, without following it.
fn clear_payload_path(path: &Path) -> io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() || metadata.is_file() => {
            std::fs::remove_file(path)
        }
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("self-binary payload path '{}' is a directory", path.display()),
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Puts the real host binary at `path`, linking when possible and copying otherwise.
fn stage_host_payload(host_binary: &Path, path: &Path) -> io::Result<()> {
    match std::fs::hard_link(host_binary, path) {
        Ok(()) => Ok(()),
        // A link needs one filesystem and, on Windows, link privilege; a copy is
        // the same bytes and is always allowed. A real failure resurfaces below.
        Err(_link_error) => {
            let mut source = std::fs::File::open(host_binary)?;
            let mut payload =
                std::fs::OpenOptions::new().write(true).create_new(true).open(path)?;
            io::copy(&mut source, &mut payload)?;
            drop(payload);
            set_executable(path)
        }
    }
}

/// Writes the marked shim for `platform` at `path`.
fn write_shim(path: &Path, platform: Platform) -> io::Result<()> {
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(path)?;
    write!(file, "{SHIM_HEADER}\nos={}\narch={}\n", platform.os, platform.arch)
}

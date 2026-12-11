//! The platform matrix shared by mediapm's self-binary provisioner and its
//! cross-build tooling.
//!
//! A tool sync provisions the `mediapm` binary itself for every supported
//! platform, and the cross-build tool builds the same set. Keeping the matrix
//! here is what stops the two from disagreeing about which platforms exist.

#![warn(clippy::all, clippy::pedantic, missing_docs)]

/// One supported self-binary target platform (D12/R79).
///
/// The matrix is the single source of truth for content-map keys, OS exec
/// selector values, release-layout sibling names, development-layout target
/// triples, and the build command reported on a miss. `content_map` and
/// `os_exec_paths` are derived from it together so they cannot disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Platform {
    /// Conductor OS label (`linux`/`macos`/`windows`).
    pub os: &'static str,
    /// Architecture label used in the release-layout sibling name.
    pub arch: &'static str,
    /// Rust target triple used in the development-layout path.
    pub target_triple: &'static str,
    /// Executable suffix (`""` or `".exe"`).
    pub exe_suffix: &'static str,
}

impl Platform {
    /// Flat content-map key / OS-prefixed payload path (`{os}/mediapm[.exe]`).
    #[must_use]
    pub fn content_key(self) -> String {
        format!("{}/mediapm{}", self.os, self.exe_suffix)
    }

    /// OS exec selector value (the executable name, without the OS prefix).
    #[must_use]
    pub fn exec_name(self) -> String {
        format!("mediapm{}", self.exe_suffix)
    }

    /// Release-layout sibling name (`mediapm-<os>-<arch>[.exe]`).
    #[must_use]
    pub fn release_name(self) -> String {
        format!("mediapm-{}-{}{}", self.os, self.arch, self.exe_suffix)
    }

    /// Exact cross-build command for this platform.
    #[must_use]
    pub fn build_command(self) -> String {
        format!("cargo build --release --target {}", self.target_triple)
    }
}

/// Returns the matrix entry this process runs on, or `None` when the host is
/// outside the matrix.
///
/// The matrix is a fixed payload set, never resolved from the host: the macOS
/// entry is `aarch64`, so an `x86_64` macOS host matches nothing. Callers treat
/// `None` as "this host owns no payload": every platform is foreign and must be
/// built or staged elsewhere.
#[must_use]
pub fn host(platforms: &[Platform]) -> Option<&Platform> {
    matched_host(std::env::consts::OS, std::env::consts::ARCH, platforms)
}

/// The pure lookup behind [`host`], so the outside-the-matrix answer is testable
/// on any host.
fn matched_host<'a>(os: &str, arch: &str, platforms: &'a [Platform]) -> Option<&'a Platform> {
    platforms.iter().find(|platform| platform.os == os && platform.arch == arch)
}

/// The supported self-binary platform matrix (D12), in stable order.
///
/// Every entry is fixed: linux and windows to `x86_64`, macOS to `aarch64`.
/// Fixing the arch is what lets one matrix entry describe exactly one payload;
/// a host outside the set resolves to no entry (see [`host`]).
pub const PLATFORMS: [Platform; 3] = [
    Platform {
        os: "linux",
        arch: "x86_64",
        target_triple: "x86_64-unknown-linux-gnu",
        exe_suffix: "",
    },
    Platform {
        os: "macos",
        arch: "aarch64",
        target_triple: "aarch64-apple-darwin",
        exe_suffix: "",
    },
    Platform {
        os: "windows",
        arch: "x86_64",
        target_triple: "x86_64-pc-windows-msvc",
        exe_suffix: ".exe",
    },
];

#[cfg(test)]
mod tests {
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    use super::host;
    use super::{PLATFORMS, matched_host};

    #[test]
    fn matrix_lists_the_three_supported_platforms_in_order() {
        assert_eq!(PLATFORMS.len(), 3);
        assert_eq!(PLATFORMS[0].os, "linux");
        assert_eq!(PLATFORMS[1].os, "macos");
        assert_eq!(PLATFORMS[2].os, "windows");
    }

    #[test]
    fn content_keys_are_flat_os_slots() {
        assert_eq!(PLATFORMS[0].content_key(), "linux/mediapm");
        assert_eq!(PLATFORMS[1].content_key(), "macos/mediapm");
        assert_eq!(PLATFORMS[2].content_key(), "windows/mediapm.exe");
    }

    #[test]
    fn exec_names_drop_the_os_prefix() {
        assert_eq!(PLATFORMS[0].exec_name(), "mediapm");
        assert_eq!(PLATFORMS[1].exec_name(), "mediapm");
        assert_eq!(PLATFORMS[2].exec_name(), "mediapm.exe");
    }

    #[test]
    fn release_names_carry_os_arch_and_exe_suffix() {
        assert_eq!(PLATFORMS[0].release_name(), "mediapm-linux-x86_64");
        assert_eq!(PLATFORMS[1].release_name(), "mediapm-macos-aarch64");
        assert_eq!(PLATFORMS[2].release_name(), "mediapm-windows-x86_64.exe");
    }

    #[test]
    fn target_triples_match_the_installed_rust_targets() {
        let toolchain = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../rust-toolchain.toml"),
        )
        .expect("read rust-toolchain.toml");
        for platform in PLATFORMS {
            assert!(
                toolchain.contains(platform.target_triple),
                "{} is not an installed target: {toolchain}",
                platform.target_triple
            );
        }
    }

    #[test]
    fn macos_entry_is_the_fixed_aarch64_build() {
        let macos = PLATFORMS[1];
        assert_eq!(macos.os, "macos");
        assert_eq!(macos.arch, "aarch64");
        assert_eq!(macos.target_triple, "aarch64-apple-darwin");
        assert_eq!(macos.exe_suffix, "");
    }

    #[test]
    fn host_detector_finds_the_macos_entry_on_an_arm64_mac() {
        assert_eq!(matched_host("macos", "aarch64", &PLATFORMS), Some(&PLATFORMS[1]));
        assert_eq!(matched_host("linux", "x86_64", &PLATFORMS), Some(&PLATFORMS[0]));
        assert_eq!(matched_host("windows", "x86_64", &PLATFORMS), Some(&PLATFORMS[2]));
    }

    #[test]
    fn host_detector_returns_none_for_an_x86_64_mac() {
        // The macOS payload is fixed to aarch64, so an Intel mac is outside
        // the matrix rather than silently matched to a payload it cannot run.
        assert_eq!(matched_host("macos", "x86_64", &PLATFORMS), None);
        assert_eq!(matched_host("freebsd", "x86_64", &PLATFORMS), None);
    }

    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    #[test]
    fn host_detector_resolves_this_arm64_mac_to_the_macos_entry() {
        assert_eq!(host(&PLATFORMS), Some(&PLATFORMS[1]));
    }

    #[test]
    fn build_commands_name_the_target_triple() {
        for platform in PLATFORMS {
            assert_eq!(
                platform.build_command(),
                format!("cargo build --release --target {}", platform.target_triple)
            );
        }
    }
}

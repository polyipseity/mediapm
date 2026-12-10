//! Cross-build toolchain detection and provisioning hints.
//!
//! The build recipes need more than the Rust toolchain for two targets:
//! `cargo zigbuild` needs `cargo-zigbuild` and `zig`, and `cargo xwin build`
//! needs `cargo-xwin` and `clang`. This module is the single source of truth
//! for which tools a recipe needs, how to detect them on `PATH`, and the exact
//! install command to report when one is missing. It never installs anything.

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::path::Path;

/// A tool a cross-build recipe needs beyond the Rust toolchain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Tool {
    /// `cargo-zigbuild`, the cargo subcommand driving zig as the linker.
    Zigbuild,
    /// `zig`, the cross linker used by `cargo-zigbuild`.
    Zig,
    /// `cargo-xwin`, the cargo subcommand that fetches the MSVC CRT.
    Xwin,
    /// `clang`, the C compiler `cargo-xwin` drives for Windows targets.
    Clang,
}

impl Tool {
    /// Executable name resolved on `PATH`.
    #[must_use]
    pub const fn executable(self) -> &'static str {
        match self {
            Self::Zigbuild => "cargo-zigbuild",
            Self::Zig => "zig",
            Self::Xwin => "cargo-xwin",
            Self::Clang => "clang",
        }
    }
}

/// A cross-build recipe that needs extra tools.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrossTool {
    /// GNU/Linux targets: `cargo zigbuild`.
    Zigbuild,
    /// Windows MSVC targets: `cargo xwin build`.
    Xwin,
}

impl CrossTool {
    /// The tools this recipe needs on `PATH`.
    #[must_use]
    pub const fn required(self) -> &'static [Tool] {
        match self {
            Self::Zigbuild => &[Tool::Zigbuild, Tool::Zig],
            Self::Xwin => &[Tool::Xwin, Tool::Clang],
        }
    }
}

/// A host package manager whose install line can be reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackageManager {
    /// Nix, the provisioned package manager on this host.
    Nix,
    /// Homebrew, the usual macOS package manager.
    Brew,
    /// APT, the usual Debian/Ubuntu package manager.
    Apt,
}

impl PackageManager {
    /// Command probed on `PATH` to detect this manager.
    #[must_use]
    pub const fn probe(self) -> &'static str {
        match self {
            Self::Nix => "nix",
            Self::Brew => "brew",
            Self::Apt => "apt-get",
        }
    }
}

/// Package managers in detection priority order.
///
/// Nix comes first because a host provisioned by Nix keeps its toolchain in
/// the Nix profile even when Homebrew or APT is also installed.
pub const PACKAGE_MANAGERS: [PackageManager; 3] =
    [PackageManager::Nix, PackageManager::Brew, PackageManager::Apt];

/// Exact install command for `tool` under `manager`.
///
/// Cargo subcommands come from crates.io on every host, so only the system
/// tools (`zig`, `clang`) differ between managers.
#[must_use]
pub const fn provisioning_command(tool: Tool, manager: PackageManager) -> &'static str {
    match (tool, manager) {
        (Tool::Zigbuild, _) => "cargo install cargo-zigbuild",
        (Tool::Xwin, _) => "cargo install cargo-xwin",
        (Tool::Zig, PackageManager::Nix) => "nix profile install nixpkgs#zig",
        (Tool::Zig, PackageManager::Brew) => "brew install zig",
        (Tool::Zig, PackageManager::Apt) => "sudo apt install zig",
        (Tool::Clang, PackageManager::Nix) => "nix profile install nixpkgs#clang",
        (Tool::Clang, PackageManager::Brew) => "brew install llvm",
        (Tool::Clang, PackageManager::Apt) => "sudo apt install clang",
    }
}

/// Every tool this module knows about.
const TOOLS: [Tool; 4] = [Tool::Zigbuild, Tool::Zig, Tool::Xwin, Tool::Clang];

/// Whether `name` resolves to an executable file in one of `path`'s entries.
fn executable_in(path: &OsStr, name: &str) -> bool {
    let file = format!("{name}{}", std::env::consts::EXE_SUFFIX);
    std::env::split_paths(path).any(|dir| is_executable(&dir.join(&file)))
}

/// Whether `path` is a file this process could execute.
fn is_executable(path: &Path) -> bool {
    let Ok(metadata) = path.metadata() else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// The tools resolved on `path`.
#[must_use]
pub fn present_tools(path: &OsStr) -> BTreeSet<Tool> {
    TOOLS.into_iter().filter(|tool| executable_in(path, tool.executable())).collect()
}

/// The first package manager in [`PACKAGE_MANAGERS`] resolved on `path`.
#[must_use]
pub fn detect_package_manager(path: &OsStr) -> Option<PackageManager> {
    PACKAGE_MANAGERS.into_iter().find(|manager| executable_in(path, manager.probe()))
}

/// Reason text naming each missing tool and how to install it.
///
/// `manager` adds the exact host install line; without one, the reason still
/// names the tool and its cargo-independent source so the failure is
/// actionable.
#[must_use]
pub fn missing_reason(missing: &[Tool], manager: Option<PackageManager>) -> String {
    let names = missing.iter().map(|tool| tool.executable()).collect::<Vec<_>>().join(", ");
    format!("missing {names}{}", missing_hints(missing, manager))
}

/// Install hints appended to [`missing_reason`]'s tool list.
fn missing_hints(missing: &[Tool], manager: Option<PackageManager>) -> String {
    if let Some(manager) = manager {
        return missing.iter().map(|&tool| install_hint(tool, manager)).collect();
    }
    let cargo_tools = missing
        .iter()
        .copied()
        .filter(|tool| matches!(tool, Tool::Zigbuild | Tool::Xwin))
        .map(cargo_hint)
        .collect::<String>();
    format!(
        "; no package manager (nix, brew, apt-get) found on PATH, so install zig/clang with your package manager{cargo_tools}"
    )
}

/// Appends "; install <tool> with <command>" for one tool and manager.
fn install_hint(tool: Tool, manager: PackageManager) -> String {
    let mut hint = String::from("; install ");
    hint.push_str(tool.executable());
    hint.push_str(" with `");
    hint.push_str(provisioning_command(tool, manager));
    hint.push('`');
    hint
}

/// Appends "; <tool> comes from cargo: cargo install <tool>" for one cargo tool.
fn cargo_hint(tool: Tool) -> String {
    let mut hint = String::from("; `");
    hint.push_str(tool.executable());
    hint.push_str("` comes from cargo: `cargo install ");
    hint.push_str(tool.executable());
    hint.push('`');
    hint
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::ffi::OsString;
    use std::path::Path;

    use mediapm_utils::temp::output_dir;

    use super::{
        CrossTool, PACKAGE_MANAGERS, PackageManager, Tool, detect_package_manager, missing_reason,
        present_tools, provisioning_command,
    };

    /// Writes an executable stub named `name` into `dir`.
    fn write_executable(dir: &Path, name: &str) {
        let path = dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
        std::fs::write(&path, b"stub").expect("write stub");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        }
    }

    #[test]
    fn each_cross_recipe_requires_its_two_tools() {
        assert_eq!(CrossTool::Zigbuild.required(), [Tool::Zigbuild, Tool::Zig]);
        assert_eq!(CrossTool::Xwin.required(), [Tool::Xwin, Tool::Clang]);
    }

    #[test]
    fn provisioning_commands_are_exact_per_manager() {
        assert_eq!(
            provisioning_command(Tool::Zigbuild, PackageManager::Brew),
            "cargo install cargo-zigbuild"
        );
        assert_eq!(
            provisioning_command(Tool::Xwin, PackageManager::Apt),
            "cargo install cargo-xwin"
        );
        assert_eq!(
            provisioning_command(Tool::Zig, PackageManager::Nix),
            "nix profile install nixpkgs#zig"
        );
        assert_eq!(provisioning_command(Tool::Zig, PackageManager::Brew), "brew install zig");
        assert_eq!(provisioning_command(Tool::Zig, PackageManager::Apt), "sudo apt install zig");
        assert_eq!(
            provisioning_command(Tool::Clang, PackageManager::Nix),
            "nix profile install nixpkgs#clang"
        );
        assert_eq!(provisioning_command(Tool::Clang, PackageManager::Brew), "brew install llvm");
        assert_eq!(
            provisioning_command(Tool::Clang, PackageManager::Apt),
            "sudo apt install clang"
        );
    }

    #[test]
    fn present_tools_reports_only_stubs_on_the_given_path() {
        let dir = output_dir().expect("temp dir");
        write_executable(dir.path(), "zig");
        let path = OsString::from(dir.path());
        assert_eq!(present_tools(&path), BTreeSet::from([Tool::Zig]));
    }

    #[test]
    fn present_tools_is_empty_for_an_empty_path() {
        assert!(present_tools(&OsString::new()).is_empty());
    }

    #[test]
    fn non_executable_files_are_not_tools() {
        let dir = output_dir().expect("temp dir");
        std::fs::write(
            dir.path().join(format!("zig{}", std::env::consts::EXE_SUFFIX)),
            b"not executable",
        )
        .expect("write");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(
                dir.path().join(format!("zig{}", std::env::consts::EXE_SUFFIX)),
                std::fs::Permissions::from_mode(0o644),
            )
            .expect("chmod");
        }
        let path = OsString::from(dir.path());
        #[cfg(unix)]
        assert!(present_tools(&path).is_empty(), "a file without an executable bit cannot run");
        // On Windows the executable suffix alone decides presence.
        #[cfg(not(unix))]
        assert_eq!(present_tools(&path), BTreeSet::from([Tool::Zig]));
    }

    #[test]
    fn package_manager_detection_prefers_nix_then_brew_then_apt() {
        assert_eq!(
            PACKAGE_MANAGERS,
            [PackageManager::Nix, PackageManager::Brew, PackageManager::Apt]
        );
        let dir = output_dir().expect("temp dir");
        let path = OsString::from(dir.path());
        assert_eq!(detect_package_manager(&path), None);
        write_executable(dir.path(), "apt-get");
        assert_eq!(detect_package_manager(&path), Some(PackageManager::Apt));
        write_executable(dir.path(), "brew");
        assert_eq!(detect_package_manager(&path), Some(PackageManager::Brew));
        write_executable(dir.path(), "nix");
        assert_eq!(detect_package_manager(&path), Some(PackageManager::Nix));
    }

    #[test]
    fn missing_reason_names_each_tool_and_its_install_line() {
        let reason = missing_reason(&[Tool::Zig, Tool::Zigbuild], Some(PackageManager::Brew));
        assert!(reason.contains("zig"), "{reason}");
        assert!(reason.contains("cargo-zigbuild"), "{reason}");
        assert!(reason.contains("brew install zig"), "{reason}");
        assert!(reason.contains("cargo install cargo-zigbuild"), "{reason}");
    }

    #[test]
    fn missing_reason_without_a_manager_still_names_the_tools() {
        let reason = missing_reason(&[Tool::Clang], None);
        assert!(reason.contains("clang"), "{reason}");
        assert!(reason.contains("no package manager"), "{reason}");
    }
}

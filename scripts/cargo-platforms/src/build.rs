//! Status and build/stage logic for the platform matrix.
//!
//! Every platform fact comes from [`mediapm_platforms::PLATFORMS`]: this
//! module only decides where a platform's binary is expected, which cargo
//! recipe produces it on this host, and whether the staged sibling the
//! provisioner resolves exists.

use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use mediapm_platforms::Platform;
use serde::Serialize;

use crate::tools::{self, CrossTool, PackageManager, Tool};

/// Cargo profile the status check and the default build look at.
pub const DEFAULT_PROFILE: &str = "release";

/// Where a platform's build stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    /// The staged sibling exists next to the other target binaries.
    Present,
    /// The toolchain is available but nothing has been staged yet.
    Missing,
    /// The platform cannot be built here: a required tool is not installed,
    /// or the platform has no recipe from this host.
    Unavailable,
}

impl State {
    /// Lowercase label used by the table and the JSON output.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Present => "present",
            Self::Missing => "missing",
            Self::Unavailable => "unavailable",
        }
    }
}

/// One row of `cargo platforms status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StatusRow {
    /// Conductor OS label from the matrix.
    pub os: &'static str,
    /// Architecture label from the matrix.
    pub arch: &'static str,
    /// Rust target triple from the matrix.
    pub triple: &'static str,
    /// Whether the staged sibling exists and whether it could be built.
    pub state: State,
    /// Staged sibling path when it exists.
    pub path: Option<PathBuf>,
    /// What is wrong when the row is not `present`.
    pub reason: Option<String>,
}

impl fmt::Display for StatusRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:<11} {:<7} {:<6} {}", self.state.label(), self.os, self.arch, self.triple)?;
        if let Some(path) = &self.path {
            write!(f, "  {}", path.display())?;
        }
        if let Some(reason) = &self.reason {
            write!(f, "  {reason}")?;
        }
        Ok(())
    }
}

/// What this host offers the build recipes.
#[derive(Debug, Clone)]
pub struct Host {
    /// Matrix entry matching this host, when the host is a supported platform.
    pub platform: Option<Platform>,
    /// Host operating system as reported by Rust's target constants.
    pub os: &'static str,
    /// Host architecture as reported by Rust's target constants.
    pub arch: &'static str,
    /// Cross-build tools resolved on `PATH`.
    pub tools: BTreeSet<Tool>,
    /// Package manager used only to phrase install hints.
    pub manager: Option<PackageManager>,
}

impl Host {
    /// Probes this process's environment for the supported platform and tools.
    #[must_use]
    pub fn detect() -> Self {
        let path = std::env::var_os("PATH");
        // An absent PATH resolves no tools; that is the truthful answer, not a
        // default standing in for a real value.
        let path = path.as_deref().unwrap_or_default();
        Self {
            platform: mediapm_platforms::host(&mediapm_platforms::PLATFORMS).copied(),
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            tools: tools::present_tools(path),
            manager: tools::detect_package_manager(path),
        }
    }
}

/// Whether `platform` is the one this host builds without a `--target`.
fn is_host(platform: Platform, host: Option<Platform>) -> bool {
    host.is_some_and(|host| host.target_triple == platform.target_triple)
}

/// The extra toolchain `platform` needs when built from this host.
///
/// The matrix owns the platform set; this match only maps a platform's OS
/// label to the recipe that OS needs, and the host entry needs none.
#[must_use]
pub fn cross_tool(platform: Platform, host: Option<Platform>) -> Option<CrossTool> {
    if is_host(platform, host) {
        return None;
    }
    match platform.os {
        "linux" => Some(CrossTool::Zigbuild),
        "windows" => Some(CrossTool::Xwin),
        _ => None,
    }
}

/// Why no recipe can build `platform` from this host, or `None` when one exists.
///
/// A platform is buildable when it is the host itself or when its OS has a cross
/// recipe. The matrix's macOS entry has no cross toolchain, so requesting it from
/// another host can never succeed and must be refused before any build starts.
#[must_use]
fn unavailable_reason(
    platform: Platform,
    host: Option<Platform>,
    host_os: &str,
    host_arch: &str,
) -> Option<String> {
    if is_host(platform, host) || cross_tool(platform, host).is_some() {
        return None;
    }
    Some(format!(
        "{}/{}: no cross-build recipe from this host ({host_os}/{host_arch}); build it on a {}/{} host",
        platform.os, platform.arch, platform.os, platform.arch
    ))
}

/// Where a platform's staged sibling lives.
///
/// One `libexec/mediapm/` directory per profile, the same shape an installed
/// tree has, so a development tree resolves through the production path.
#[must_use]
pub fn staged_path(target_dir: &Path, profile: &str, platform: Platform) -> PathBuf {
    target_dir.join(profile).join("libexec").join("mediapm").join(platform.release_name())
}

/// Where cargo writes `platform`'s binary before staging.
///
/// Host builds land directly under the profile directory; `--target` builds
/// nest under the target triple.
#[must_use]
pub fn source_path(
    target_dir: &Path,
    profile: &str,
    platform: Platform,
    host: Option<Platform>,
) -> PathBuf {
    let executable = format!("mediapm{}", platform.exe_suffix);
    if is_host(platform, host) {
        target_dir.join(profile).join(executable)
    } else {
        target_dir.join(platform.target_triple).join(profile).join(executable)
    }
}

/// One cargo invocation and where its binary lands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildPlan {
    /// Platform this plan builds.
    pub platform: Platform,
    /// Program to spawn (`cargo`).
    pub program: String,
    /// Arguments passed to the program.
    pub args: Vec<String>,
    /// Binary cargo writes.
    pub source: PathBuf,
    /// Sibling name the provisioner resolves.
    pub staged: PathBuf,
}

impl BuildPlan {
    /// The command line, for diagnostics and tests.
    #[must_use]
    pub fn command_line(&self) -> String {
        std::iter::once(self.program.as_str())
            .chain(self.args.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// The cargo recipe for one platform.
#[must_use]
pub fn plan(
    platform: Platform,
    target_dir: &Path,
    profile: &str,
    host: Option<Platform>,
) -> BuildPlan {
    let mut args = vec!["--locked".to_owned()];
    match cross_tool(platform, host) {
        Some(CrossTool::Zigbuild) => {
            args.push("zigbuild".to_owned());
            args.extend(["--target".to_owned(), platform.target_triple.to_owned()]);
        }
        Some(CrossTool::Xwin) => {
            args.push("xwin".to_owned());
            args.push("build".to_owned());
            args.extend(["--target".to_owned(), platform.target_triple.to_owned()]);
        }
        None => {
            args.push("build".to_owned());
            if !is_host(platform, host) {
                args.extend(["--target".to_owned(), platform.target_triple.to_owned()]);
            }
        }
    }
    // Select the package explicitly: this is a virtual workspace, so a bare
    // `cargo build` would build every member (cwd-dependent, slow, and a cross
    // build could fail on an unrelated member before mediapm is produced).
    args.extend([
        "-p".to_owned(),
        "mediapm".to_owned(),
        "--bin".to_owned(),
        "mediapm".to_owned(),
        "--profile".to_owned(),
        profile.to_owned(),
    ]);
    BuildPlan {
        platform,
        program: "cargo".to_owned(),
        args,
        source: source_path(target_dir, profile, platform, host),
        staged: staged_path(target_dir, profile, platform),
    }
}

/// Executes one [`BuildPlan`].
pub trait Runner {
    /// Runs the plan's cargo command and checks the binary appeared.
    ///
    /// # Errors
    ///
    /// Returns the command line and the underlying failure when cargo cannot
    /// be spawned, exits non-zero, or exits successfully without producing
    /// the expected binary.
    fn run(&self, plan: &BuildPlan) -> Result<()>;
}

/// The real runner: spawns cargo with inherited stdio.
#[derive(Debug, Clone, Copy)]
pub struct ProcessRunner;

impl Runner for ProcessRunner {
    fn run(&self, plan: &BuildPlan) -> Result<()> {
        let status = Command::new(&plan.program)
            .args(&plan.args)
            .status()
            .with_context(|| format!("running `{}`", plan.command_line()))?;
        if !status.success() {
            bail!("`{}` failed with {status}", plan.command_line());
        }
        if !plan.source.is_file() {
            bail!("`{}` succeeded but {} is missing", plan.command_line(), plan.source.display());
        }
        Ok(())
    }
}

/// Narrows the matrix to the requested OS labels.
///
/// An empty request selects every platform. An unknown label is an error
/// naming the supported ones rather than a silently ignored filter.
///
/// # Errors
///
/// Returns an error for a label no matrix entry carries.
pub fn select(targets: &[String], platforms: &[Platform]) -> Result<Vec<Platform>> {
    if targets.is_empty() {
        return Ok(platforms.to_vec());
    }
    let mut selected = Vec::new();
    for target in targets {
        let platform = platforms
            .iter()
            .copied()
            .find(|platform| platform.os == target.as_str())
            .with_context(|| {
                let supported = platforms.iter().map(|platform| platform.os).collect::<Vec<_>>();
                format!("unknown target `{target}`; supported targets: {}", supported.join(", "))
            })?;
        if !selected.contains(&platform) {
            selected.push(platform);
        }
    }
    Ok(selected)
}

/// Fails when a selected platform cannot be built on this host.
///
/// Checks every requested platform before any build starts, so a request can
/// never produce a partial set of siblings. A platform is refused when it has
/// no recipe from this host at all (a non-host macOS entry) or when the recipe's
/// cross toolchain is incomplete.
///
/// # Errors
///
/// Returns an error naming every unbuildable platform and every missing tool
/// with its install command.
pub fn check_tools(selected: &[Platform], host: &Host) -> Result<()> {
    let mut problems = Vec::new();
    for &platform in selected {
        if let Some(reason) = unavailable_reason(platform, host.platform, host.os, host.arch) {
            problems.push(reason);
            continue;
        }
        let Some(cross) = cross_tool(platform, host.platform) else {
            continue;
        };
        let missing = cross
            .required()
            .iter()
            .copied()
            .filter(|tool| !host.tools.contains(tool))
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            problems.push(format!(
                "{}/{}: {}",
                platform.os,
                platform.arch,
                tools::missing_reason(&missing, host.manager)
            ));
        }
    }
    if problems.is_empty() {
        return Ok(());
    }
    bail!("cannot build every requested platform:\n  {}", problems.join("\n  "))
}

/// Copies a built binary to the sibling name the provisioner resolves.
fn stage(plan: &BuildPlan) -> Result<()> {
    let parent = plan
        .staged
        .parent()
        .with_context(|| format!("{} has no parent directory", plan.staged.display()))?;
    std::fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    std::fs::copy(&plan.source, &plan.staged).with_context(|| {
        format!("copying {} to {}", plan.source.display(), plan.staged.display())
    })?;
    Ok(())
}

/// Builds every selected platform, staging unless `stage` is false.
///
/// All toolchain checks run before the first cargo invocation.
///
/// # Errors
///
/// Returns an error when a tool is missing, a recipe fails, or staging fails.
pub fn build(
    selected: &[Platform],
    target_dir: &Path,
    profile: &str,
    stage_output: bool,
    host: &Host,
    runner: &dyn Runner,
) -> Result<Vec<PathBuf>> {
    check_tools(selected, host)?;
    let mut staged = Vec::new();
    for &platform in selected {
        let plan = plan(platform, target_dir, profile, host.platform);
        runner.run(&plan)?;
        if stage_output {
            stage(&plan)?;
            staged.push(plan.staged);
        }
    }
    Ok(staged)
}

/// Reports every matrix platform's staged sibling and toolchain state.
#[must_use]
pub fn status_rows(
    platforms: &[Platform],
    target_dir: &Path,
    profile: &str,
    host: &Host,
) -> Vec<StatusRow> {
    platforms
        .iter()
        .map(|&platform| {
            let path = staged_path(target_dir, profile, platform);
            if path.is_file() {
                return StatusRow {
                    os: platform.os,
                    arch: platform.arch,
                    triple: platform.target_triple,
                    state: State::Present,
                    path: Some(path),
                    reason: None,
                };
            }
            let (state, reason) = if let Some(reason) =
                unavailable_reason(platform, host.platform, host.os, host.arch)
            {
                (State::Unavailable, reason)
            } else {
                let missing = cross_tool(platform, host.platform).map_or_else(Vec::new, |cross| {
                    cross
                        .required()
                        .iter()
                        .copied()
                        .filter(|tool| !host.tools.contains(tool))
                        .collect()
                });
                if missing.is_empty() {
                    (
                        State::Missing,
                        format!(
                            "not staged; run `cargo platforms build --targets {}`",
                            platform.os
                        ),
                    )
                } else {
                    (State::Unavailable, tools::missing_reason(&missing, host.manager))
                }
            };
            StatusRow {
                os: platform.os,
                arch: platform.arch,
                triple: platform.target_triple,
                state,
                path: None,
                reason: Some(reason),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::path::Path;

    use anyhow::Result;
    use mediapm_platforms::PLATFORMS;

    use super::{
        BuildPlan, Host, Runner, State, StatusRow, build, plan, select, source_path, staged_path,
        status_rows, unavailable_reason,
    };
    use crate::tools::{PackageManager, Tool};

    /// Every tool the cross recipes can need.
    const ALL_TOOLS: [Tool; 4] = [Tool::Zigbuild, Tool::Zig, Tool::Xwin, Tool::Clang];

    /// A host whose matrix entry is `platform` and whose PATH carries `tools`.
    fn host_with(platform: mediapm_platforms::Platform, tools: &[Tool]) -> Host {
        Host {
            platform: Some(platform),
            os: platform.os,
            arch: platform.arch,
            tools: tools.iter().copied().collect(),
            manager: Some(PackageManager::Brew),
        }
    }

    /// A runner that records each command and writes the expected binary.
    #[derive(Default)]
    struct RecordingRunner {
        commands: RefCell<Vec<String>>,
    }

    impl RecordingRunner {
        fn commands(&self) -> Vec<String> {
            self.commands.borrow().clone()
        }
    }

    impl Runner for RecordingRunner {
        fn run(&self, plan: &BuildPlan) -> Result<()> {
            self.commands.borrow_mut().push(plan.command_line());
            if let Some(parent) = plan.source.parent() {
                std::fs::create_dir_all(parent).expect("source directory");
            }
            std::fs::write(&plan.source, b"fake").expect("source binary");
            Ok(())
        }
    }

    fn target_dir() -> mediapm_utils::temp::ManagedTempDir {
        mediapm_utils::temp::output_dir().expect("temp dir")
    }

    #[test]
    fn detected_host_is_the_platform_for_this_process_triple() {
        // Independent of the detector under test: literal triples, so a
        // detector that answered the wrong matrix entry fails here instead of
        // being compared against itself.
        let expected = match (std::env::consts::OS, std::env::consts::ARCH) {
            ("linux", "x86_64") => Some("x86_64-unknown-linux-gnu"),
            ("macos", "aarch64") => Some("aarch64-apple-darwin"),
            ("windows", "x86_64") => Some("x86_64-pc-windows-msvc"),
            _ => None,
        };
        assert_eq!(
            Host::detect().platform.map(|platform| platform.target_triple),
            expected,
            "the host entry must be the matrix entry for this process's OS and arch"
        );
    }

    #[test]
    fn unavailable_reason_names_the_actual_host_and_the_required_target_arch() {
        // macOS has no cross recipe and its payload is aarch64-only: an Intel
        // mac told only "build it on a macos host" would build and then fail,
        // so the reason has to name the arch too. The reason also names the
        // actual host so the operator can see which machine refused the build.
        let reason = unavailable_reason(PLATFORMS[1], Some(PLATFORMS[0]), "linux", "x86_64")
            .expect("no recipe");
        assert_eq!(
            reason,
            "macos/aarch64: no cross-build recipe from this host (linux/x86_64); build it on a macos/aarch64 host"
        );
        assert_eq!(unavailable_reason(PLATFORMS[0], Some(PLATFORMS[1]), "macos", "aarch64"), None);
    }

    // Staging uses the sibling name, so a test can look it up without
    // repeating the matrix's naming rule.
    fn staged_file(target: &Path, platform: mediapm_platforms::Platform) -> std::path::PathBuf {
        staged_path(target, "release", platform)
    }

    #[test]
    fn staging_uses_one_libexec_directory_for_every_platform() {
        let target = Path::new("/workspace/target");
        assert_eq!(
            staged_path(target, "release", PLATFORMS[0]),
            Path::new("/workspace/target/release/libexec/mediapm/mediapm-linux-x86_64")
        );
        assert_eq!(
            staged_path(target, "release", PLATFORMS[2]),
            Path::new("/workspace/target/release/libexec/mediapm/mediapm-windows-x86_64.exe")
        );
    }

    #[test]
    fn status_reports_present_when_the_sibling_exists() {
        let dir = target_dir();
        let target = dir.path().join("target");
        let platform = PLATFORMS[0];
        let staged = staged_file(&target, platform);
        std::fs::create_dir_all(staged.parent().expect("parent")).expect("create");
        std::fs::write(&staged, b"staged").expect("write");

        let rows =
            status_rows(&[platform], &target, "release", &host_with(PLATFORMS[1], &ALL_TOOLS));
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state, State::Present);
        assert_eq!(rows[0].path.as_deref(), Some(staged.as_path()));
        assert_eq!(rows[0].os, "linux");
    }

    #[test]
    fn status_reports_missing_when_the_toolchain_but_not_the_binary_exists() {
        let dir = target_dir();
        let target = dir.path().join("target");
        let rows =
            status_rows(&[PLATFORMS[0]], &target, "release", &host_with(PLATFORMS[1], &ALL_TOOLS));
        assert_eq!(rows[0].state, State::Missing);
        assert!(
            rows[0]
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains("cargo platforms build"))
        );
    }

    #[test]
    fn status_reports_unavailable_naming_the_absent_tool() {
        let dir = target_dir();
        let target = dir.path().join("target");
        // zigbuild is installed, zig is not.
        let rows = status_rows(
            &[PLATFORMS[0]],
            &target,
            "release",
            &host_with(PLATFORMS[1], &[Tool::Zigbuild]),
        );
        assert_eq!(rows[0].state, State::Unavailable);
        let reason = rows[0].reason.as_deref().expect("reason");
        assert!(reason.contains("zig"), "{reason}");
        assert!(reason.contains("brew install zig"), "{reason}");
    }

    #[test]
    fn status_reports_unavailable_for_a_platform_with_no_recipe_from_this_host() {
        let dir = target_dir();
        let target = dir.path().join("target");
        let host = Host {
            platform: Some(PLATFORMS[0]),
            os: "linux",
            arch: "x86_64",
            tools: ALL_TOOLS.into_iter().collect(),
            manager: Some(PackageManager::Brew),
        };

        let rows = status_rows(&[PLATFORMS[1]], &target, "release", &host);
        assert_eq!(rows[0].state, State::Unavailable);
        let reason = rows[0].reason.as_deref().expect("reason");
        assert!(reason.contains("macos"), "the reason names the platform: {reason}");
        assert!(
            reason.contains("no cross-build recipe"),
            "the reason names the missing recipe: {reason}"
        );
    }

    #[test]
    fn status_json_rows_carry_the_documented_fields() {
        let dir = target_dir();
        let target = dir.path().join("target");
        let rows =
            status_rows(&[PLATFORMS[2]], &target, "release", &host_with(PLATFORMS[1], &ALL_TOOLS));
        let value = serde_json::to_value(&rows).expect("serializes");
        let row = &value[0];
        assert_eq!(row["os"], "windows");
        assert_eq!(row["arch"], "x86_64");
        assert_eq!(row["triple"], "x86_64-pc-windows-msvc");
        assert_eq!(row["state"], "missing");
        assert!(row["path"].is_null());
        assert!(row["reason"].is_string());
    }

    #[test]
    fn status_table_names_state_platform_and_triple() {
        let dir = target_dir();
        let target = dir.path().join("target");
        let rows =
            status_rows(&[PLATFORMS[2]], &target, "release", &host_with(PLATFORMS[1], &ALL_TOOLS));
        let row: &StatusRow = &rows[0];
        let table = row.to_string();
        assert!(table.starts_with("missing     windows x86_64"), "{table}");
        assert!(table.contains("x86_64-pc-windows-msvc"), "{table}");
    }

    #[test]
    fn host_recipe_builds_in_the_profile_directory() {
        let dir = target_dir();
        let target = dir.path();
        let host = host_with(PLATFORMS[1], &ALL_TOOLS);
        let macos = plan(PLATFORMS[1], target, "release", host.platform);
        assert_eq!(macos.source, target.join("release/mediapm"));
        assert_eq!(
            macos.command_line(),
            "cargo --locked build -p mediapm --bin mediapm --profile release"
        );
        assert_eq!(macos.staged, staged_file(target, PLATFORMS[1]));
    }

    #[test]
    fn cross_recipes_name_their_target_and_toolchain() {
        let dir = target_dir();
        let target = dir.path();
        let host = host_with(PLATFORMS[1], &ALL_TOOLS);
        let linux = plan(PLATFORMS[0], target, "release", host.platform);
        assert_eq!(linux.source, target.join("x86_64-unknown-linux-gnu/release/mediapm"));
        assert_eq!(
            linux.command_line(),
            "cargo --locked zigbuild --target x86_64-unknown-linux-gnu -p mediapm --bin mediapm --profile release"
        );
        let windows = plan(PLATFORMS[2], target, "release", host.platform);
        assert_eq!(windows.source, target.join("x86_64-pc-windows-msvc/release/mediapm.exe"));
        assert_eq!(
            windows.command_line(),
            "cargo --locked xwin build --target x86_64-pc-windows-msvc -p mediapm --bin mediapm --profile release"
        );
    }

    #[test]
    fn every_recipe_selects_the_mediapm_package_and_binary() {
        let dir = target_dir();
        let host = host_with(PLATFORMS[1], &ALL_TOOLS);
        for platform in PLATFORMS {
            let plan = plan(platform, dir.path(), "release", host.platform);
            assert!(
                plan.args.windows(2).any(|pair| pair[0] == "-p" && pair[1] == "mediapm"),
                "{} lacks the package selection: {}",
                platform.os,
                plan.command_line()
            );
            assert!(
                plan.args.windows(2).any(|pair| pair[0] == "--bin" && pair[1] == "mediapm"),
                "{} lacks the binary selection: {}",
                platform.os,
                plan.command_line()
            );
        }
    }

    #[test]
    fn source_paths_follow_the_target_layout() {
        let dir = target_dir();
        let target = dir.path();
        let host = host_with(PLATFORMS[1], &ALL_TOOLS);
        assert_eq!(
            source_path(target, "debug", PLATFORMS[1], host.platform),
            target.join("debug/mediapm")
        );
        assert_eq!(
            source_path(target, "debug", PLATFORMS[2], host.platform),
            target.join("x86_64-pc-windows-msvc/debug/mediapm.exe")
        );
    }

    #[test]
    fn build_stages_the_sibling_name_for_every_matrix_platform() {
        let dir = target_dir();
        let target = dir.path();
        let runner = RecordingRunner::default();
        let staged = build(
            &PLATFORMS,
            target,
            "release",
            true,
            &host_with(PLATFORMS[1], &ALL_TOOLS),
            &runner,
        )
        .expect("builds");
        assert_eq!(staged.len(), PLATFORMS.len());
        for platform in PLATFORMS {
            let file = staged_file(target, platform);
            assert_eq!(
                file.file_name().and_then(std::ffi::OsStr::to_str),
                Some(platform.release_name().as_str())
            );
            assert_eq!(std::fs::read(&file).expect("staged binary"), b"fake");
        }
        assert_eq!(runner.commands().len(), PLATFORMS.len());
    }

    #[test]
    fn targets_restrict_the_build_to_the_named_platform() {
        let dir = target_dir();
        let target = dir.path();
        let runner = RecordingRunner::default();
        let selected = select(&["linux".to_owned()], &PLATFORMS).expect("selects");
        assert_eq!(selected, [PLATFORMS[0]]);
        build(&selected, target, "release", true, &host_with(PLATFORMS[1], &ALL_TOOLS), &runner)
            .expect("builds");
        assert!(staged_file(target, PLATFORMS[0]).is_file());
        assert!(!staged_file(target, PLATFORMS[1]).exists());
        assert!(!staged_file(target, PLATFORMS[2]).exists());
        assert_eq!(runner.commands().len(), 1);
        assert!(runner.commands()[0].contains("zigbuild"));
    }

    #[test]
    fn no_stage_builds_without_copying() {
        let dir = target_dir();
        let target = dir.path();
        let runner = RecordingRunner::default();
        let staged = build(
            &[PLATFORMS[0]],
            target,
            "release",
            false,
            &host_with(PLATFORMS[1], &ALL_TOOLS),
            &runner,
        )
        .expect("builds");
        assert_eq!(staged.len(), 0);
        assert_eq!(runner.commands().len(), 1);
        assert!(!staged_file(target, PLATFORMS[0]).exists());
    }

    #[test]
    fn missing_tool_fails_before_any_build_and_reports_install_lines() {
        let dir = target_dir();
        let target = dir.path();
        let runner = RecordingRunner::default();
        let error = build(
            &[PLATFORMS[0]],
            target,
            "release",
            true,
            &host_with(PLATFORMS[1], &[Tool::Zigbuild]),
            &runner,
        )
        .expect_err("zig is missing");
        let message = format!("{error:#}");
        assert!(message.contains("zig"), "{message}");
        assert!(message.contains("brew install zig"), "{message}");
        assert!(runner.commands().is_empty(), "no partial build");
        assert!(!staged_file(target, PLATFORMS[0]).exists());
    }

    #[test]
    fn non_host_macos_request_is_refused_before_any_build_or_staging() {
        let dir = target_dir();
        let target = dir.path();
        let runner = RecordingRunner::default();
        let host = Host {
            platform: Some(PLATFORMS[0]),
            os: "linux",
            arch: "x86_64",
            tools: ALL_TOOLS.into_iter().collect(),
            manager: Some(PackageManager::Brew),
        };

        let error = build(&[PLATFORMS[0], PLATFORMS[1]], target, "release", true, &host, &runner)
            .expect_err("macOS has no cross recipe from a Linux host");
        let message = format!("{error:#}");
        assert!(message.contains("macos"), "the error names the platform: {message}");
        assert!(message.contains("no cross-build recipe"), "the error names the reason: {message}");
        assert!(runner.commands().is_empty(), "the preflight runs before any build");
        assert!(!staged_file(target, PLATFORMS[0]).exists(), "no earlier platform is staged");
        assert!(
            !staged_file(target, PLATFORMS[1]).exists(),
            "the unbuildable platform is not staged"
        );
    }

    #[test]
    fn unknown_target_is_refused_with_the_supported_labels() {
        let error = select(&["mac".to_owned()], &PLATFORMS).expect_err("unknown");
        let message = format!("{error:#}");
        assert!(message.contains("unknown target `mac`"), "{message}");
        assert!(message.contains("linux, macos, windows"), "{message}");
    }

    #[test]
    fn empty_target_list_selects_the_whole_matrix() {
        assert_eq!(select(&[], &PLATFORMS).expect("all"), PLATFORMS);
    }
}

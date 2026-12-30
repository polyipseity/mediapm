//! Host prerequisite installation for CI jobs.
//!
//! `cargo platforms provision` is the only command in this tool that installs
//! software. `status` and `build` only report or build; they never install a
//! toolchain. Provisioning is explicit so local runs do not mutate the host by
//! accident.

use std::io::Write;
use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, bail};

use crate::tools;

/// A host that `provision` knows how to prepare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProvisionHost {
    /// Linux CI host: install `ffmpeg` with APT.
    Linux,
    /// Windows CI host: install `ffmpeg` with Chocolatey.
    Windows,
    /// macOS arm64 CI host: install the cross-build toolchains.
    MacOsAarch64,
}

impl ProvisionHost {
    /// Detects the host from Rust's target constants.
    ///
    /// # Errors
    ///
    /// Returns an error naming the actual host OS and architecture when this
    /// host has no provision plan.
    pub fn detect() -> Result<Self> {
        Self::from_os_arch(std::env::consts::OS, std::env::consts::ARCH)
    }

    /// Maps an OS/architecture pair to a provision host.
    ///
    /// # Errors
    ///
    /// Returns an error naming the actual host OS and architecture when the
    /// pair has no provision plan.
    pub fn from_os_arch(os: &str, arch: &str) -> Result<Self> {
        match (os, arch) {
            ("linux", _) => Ok(Self::Linux),
            ("windows", _) => Ok(Self::Windows),
            ("macos", "aarch64") => Ok(Self::MacOsAarch64),
            _ => bail!("no provision plan for this host ({os}/{arch})"),
        }
    }
}

/// One command to spawn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSpec {
    /// Program name or path.
    pub program: String,
    /// Arguments passed to the program.
    pub args: Vec<String>,
}

impl CommandSpec {
    /// Creates a command spec.
    #[must_use]
    pub fn new(
        program: impl Into<String>,
        args: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self { program: program.into(), args: args.into_iter().map(Into::into).collect() }
    }
}

/// The commands and checks needed to provision one host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionPlan {
    /// Commands to run in order.
    pub commands: Vec<CommandSpec>,
    /// Executables that must resolve on `PATH` after the commands complete.
    pub verify_on_path: Vec<String>,
    /// Command that prints the Homebrew LLVM prefix whose `bin/` directory
    /// should be added to `GITHUB_PATH`.
    pub llvm_prefix_command: Option<CommandSpec>,
}

/// Returns the provision plan for `host`.
#[must_use]
pub fn plan(host: ProvisionHost) -> ProvisionPlan {
    match host {
        ProvisionHost::Linux => ProvisionPlan {
            commands: vec![
                CommandSpec::new("sudo", ["apt-get", "update"]),
                CommandSpec::new("sudo", ["apt-get", "install", "-y", "ffmpeg"]),
            ],
            verify_on_path: vec!["ffmpeg".to_owned(), "ffprobe".to_owned()],
            llvm_prefix_command: None,
        },
        ProvisionHost::Windows => ProvisionPlan {
            commands: vec![
                CommandSpec::new(
                    "choco",
                    ["feature", "disable", "--name=usePackageRepositoryOptimizations"],
                ),
                CommandSpec::new(
                    "choco",
                    ["install", "ffmpeg", "--version=9.1.0", "-y", "--no-progress"],
                ),
            ],
            verify_on_path: vec!["ffmpeg".to_owned(), "ffprobe".to_owned()],
            llvm_prefix_command: None,
        },
        ProvisionHost::MacOsAarch64 => ProvisionPlan {
            commands: vec![
                CommandSpec::new("brew", ["install", "zig", "llvm"]),
                CommandSpec::new("rustup", ["component", "add", "llvm-tools"]),
                CommandSpec::new("cargo", ["install", "--locked", "cargo-zigbuild", "cargo-xwin"]),
            ],
            verify_on_path: Vec::new(),
            llvm_prefix_command: Some(CommandSpec::new("brew", ["--prefix", "llvm"])),
        },
    }
}

/// Runs host commands and environment checks for provisioning.
///
/// The real implementation spawns processes and inspects `PATH`; tests supply a
/// fake that records calls without installing anything.
pub trait ProvisionRunner {
    /// Runs a command and fails on a non-zero exit status.
    ///
    /// # Errors
    ///
    /// Returns an error when the command cannot be started or exits non-zero.
    fn run(&self, program: &str, args: &[&str]) -> Result<()>;

    /// Runs a command and returns its trimmed stdout.
    ///
    /// # Errors
    ///
    /// Returns an error when the command cannot be started or exits non-zero.
    fn output(&self, program: &str, args: &[&str]) -> Result<String>;

    /// Reports whether an executable name is currently resolvable on `PATH`.
    fn executable_exists(&self, name: &str) -> bool;
}

/// The real provision runner: spawns commands and checks the process `PATH`.
#[derive(Debug, Clone, Copy)]
pub struct ProcessRunner;

impl ProvisionRunner for ProcessRunner {
    fn run(&self, program: &str, args: &[&str]) -> Result<()> {
        let status = Command::new(program)
            .args(args)
            .status()
            .with_context(|| format!("running `{}`", display_command(program, args)))?;
        if !status.success() {
            bail!("`{}` failed with {status}", display_command(program, args));
        }
        Ok(())
    }

    fn output(&self, program: &str, args: &[&str]) -> Result<String> {
        let output = Command::new(program)
            .args(args)
            .output()
            .with_context(|| format!("running `{}`", display_command(program, args)))?;
        if !output.status.success() {
            bail!("`{}` failed with {}", display_command(program, args), output.status);
        }
        String::from_utf8(output.stdout)
            .context("command stdout was not UTF-8")
            .map(|text| text.trim().to_owned())
    }

    fn executable_exists(&self, name: &str) -> bool {
        let path = std::env::var_os("PATH");
        let path = path.as_deref().unwrap_or_default();
        tools::executable_in(path, name)
    }
}

/// Formats a command line for diagnostics.
fn display_command(program: &str, args: &[&str]) -> String {
    std::iter::once(program).chain(args.iter().copied()).collect::<Vec<_>>().join(" ")
}

/// Executes a provision plan.
///
/// `github_path` is the file named by the `GITHUB_PATH` environment variable
/// when GitHub Actions sets it. When the plan needs to expose Homebrew LLVM and
/// `github_path` is present, the resolved `bin/` directory is appended to that
/// file. When it is absent, the path is written to `out` so an operator can add
/// it manually.
///
/// # Errors
///
/// Returns an error when a command fails, a required executable is missing
/// after installation, or the `GITHUB_PATH` file cannot be updated.
pub fn execute(
    plan: &ProvisionPlan,
    runner: &dyn ProvisionRunner,
    github_path: Option<&Path>,
    out: &mut dyn Write,
) -> Result<()> {
    for command in &plan.commands {
        let args = command.args.iter().map(String::as_str).collect::<Vec<_>>();
        runner.run(&command.program, &args)?;
    }

    for name in &plan.verify_on_path {
        if !runner.executable_exists(name) {
            bail!("`{name}` was not found on PATH after provisioning");
        }
    }

    if let Some(resolve) = &plan.llvm_prefix_command {
        let args = resolve.args.iter().map(String::as_str).collect::<Vec<_>>();
        let prefix = runner.output(&resolve.program, &args)?;
        let prefix = prefix.trim();
        let bin_dir = Path::new(prefix).join("bin");
        if let Some(github_path) = github_path {
            append_line(github_path, &bin_dir)?;
        } else {
            writeln!(out, "Add the Homebrew LLVM bin directory to PATH: {}", bin_dir.display())
                .context("writing LLVM PATH guidance")?;
        }
    }

    Ok(())
}

/// Appends `value` as a new line to `path`, creating the file if needed.
fn append_line(path: &Path, value: &Path) -> Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("opening {} for append", path.display()))?;
    writeln!(file, "{}", value.display())
        .with_context(|| format!("appending to {}", path.display()))
}

/// Installs the host prerequisites needed by CI.
///
/// # Errors
///
/// Returns an error when the host is unsupported or provisioning fails.
pub fn provision(github_path: Option<&Path>, out: &mut dyn Write) -> Result<()> {
    let host = ProvisionHost::detect()?;
    let plan = plan(host);
    execute(&plan, &ProcessRunner, github_path, out)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeSet;
    use std::path::PathBuf;

    use anyhow::{Result, bail};

    use super::{CommandSpec, ProvisionHost, ProvisionPlan, ProvisionRunner, execute, plan};

    #[derive(Default)]
    struct FakeRunner {
        calls: RefCell<Vec<String>>,
        outputs: RefCell<Vec<(String, String)>>,
        executables: BTreeSet<String>,
        fail_on: Option<String>,
    }

    impl FakeRunner {
        fn with_executables(executables: &[&str]) -> Self {
            Self {
                executables: executables.iter().map(|name| (*name).to_owned()).collect(),
                ..Self::default()
            }
        }

        fn with_output(self, command: &str, output: &str) -> Self {
            self.outputs.borrow_mut().push((command.to_owned(), output.to_owned()));
            self
        }

        fn fail_on(mut self, command: &str) -> Self {
            self.fail_on = Some(command.to_owned());
            self
        }

        fn calls(&self) -> Vec<String> {
            self.calls.borrow().clone()
        }
    }

    impl ProvisionRunner for FakeRunner {
        fn run(&self, program: &str, args: &[&str]) -> Result<()> {
            let line = super::display_command(program, args);
            self.calls.borrow_mut().push(line.clone());
            if self.fail_on.as_deref() == Some(line.as_str()) {
                bail!("injected failure: {line}");
            }
            Ok(())
        }

        fn output(&self, program: &str, args: &[&str]) -> Result<String> {
            let line = super::display_command(program, args);
            self.calls.borrow_mut().push(line.clone());
            if self.fail_on.as_deref() == Some(line.as_str()) {
                bail!("injected failure: {line}");
            }
            for (command, output) in &*self.outputs.borrow() {
                if command == &line {
                    return Ok(output.clone());
                }
            }
            bail!("unexpected output command: {line}");
        }

        fn executable_exists(&self, name: &str) -> bool {
            self.executables.contains(name)
        }
    }

    fn command_lines(plan: &ProvisionPlan) -> Vec<String> {
        plan.commands
            .iter()
            .map(|command| {
                std::iter::once(command.program.as_str())
                    .chain(command.args.iter().map(String::as_str))
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect()
    }

    #[test]
    fn host_selection_maps_supported_hosts_and_names_unsupported_ones() {
        assert_eq!(
            ProvisionHost::from_os_arch("linux", "x86_64").expect("linux"),
            ProvisionHost::Linux
        );
        assert_eq!(
            ProvisionHost::from_os_arch("windows", "x86_64").expect("windows"),
            ProvisionHost::Windows
        );
        assert_eq!(
            ProvisionHost::from_os_arch("macos", "aarch64").expect("macos"),
            ProvisionHost::MacOsAarch64
        );
        let error = ProvisionHost::from_os_arch("macos", "x86_64").expect_err("unsupported");
        assert_eq!(error.to_string(), "no provision plan for this host (macos/x86_64)");
    }

    #[test]
    fn linux_plan_installs_and_verifies_ffmpeg() {
        let plan = plan(ProvisionHost::Linux);
        assert_eq!(
            command_lines(&plan),
            vec!["sudo apt-get update".to_owned(), "sudo apt-get install -y ffmpeg".to_owned(),]
        );
        assert_eq!(plan.verify_on_path, vec!["ffmpeg".to_owned(), "ffprobe".to_owned()]);
        assert_eq!(plan.llvm_prefix_command, None);
    }

    #[test]
    fn windows_plan_applies_choco_workaround_and_verifies_ffmpeg() {
        let plan = plan(ProvisionHost::Windows);
        assert_eq!(
            command_lines(&plan),
            vec![
                "choco feature disable --name=usePackageRepositoryOptimizations".to_owned(),
                "choco install ffmpeg --version=9.1.0 -y --no-progress".to_owned(),
            ]
        );
        assert_eq!(plan.verify_on_path, vec!["ffmpeg".to_owned(), "ffprobe".to_owned()]);
        assert_eq!(plan.llvm_prefix_command, None);
    }

    #[test]
    fn macos_plan_installs_cross_toolchains_and_resolves_llvm() {
        let plan = plan(ProvisionHost::MacOsAarch64);
        assert_eq!(
            command_lines(&plan),
            vec![
                "brew install zig llvm".to_owned(),
                "rustup component add llvm-tools".to_owned(),
                "cargo install --locked cargo-zigbuild cargo-xwin".to_owned(),
            ]
        );
        assert_eq!(plan.verify_on_path, Vec::<String>::new());
        assert_eq!(plan.llvm_prefix_command, Some(CommandSpec::new("brew", ["--prefix", "llvm"])));
    }

    #[test]
    fn execute_runs_commands_in_order_and_checks_ffmpeg() {
        let plan = plan(ProvisionHost::Linux);
        let runner = FakeRunner::with_executables(&["ffmpeg", "ffprobe"]);
        let mut out = Vec::new();
        execute(&plan, &runner, None, &mut out).expect("provisions");
        assert_eq!(
            runner.calls(),
            vec!["sudo apt-get update".to_owned(), "sudo apt-get install -y ffmpeg".to_owned(),]
        );
        assert_eq!(out, Vec::<u8>::new());
    }

    #[test]
    fn execute_reports_missing_ffmpeg_after_install() {
        let plan = plan(ProvisionHost::Linux);
        let runner = FakeRunner::with_executables(&["ffmpeg"]);
        let mut out = Vec::new();
        let error = execute(&plan, &runner, None, &mut out).expect_err("ffprobe missing");
        assert_eq!(error.to_string(), "`ffprobe` was not found on PATH after provisioning");
    }

    #[test]
    fn execute_propagates_command_failures() {
        let plan = plan(ProvisionHost::Linux);
        let runner = FakeRunner::default().fail_on("sudo apt-get update");
        let mut out = Vec::new();
        let error = execute(&plan, &runner, None, &mut out).expect_err("fails");
        assert!(error.to_string().contains("injected failure: sudo apt-get update"));
        assert_eq!(runner.calls(), vec!["sudo apt-get update".to_owned()]);
    }

    #[test]
    fn execute_appends_llvm_bin_to_github_path_file() {
        let plan = plan(ProvisionHost::MacOsAarch64);
        let runner =
            FakeRunner::default().with_output("brew --prefix llvm", "/opt/homebrew/opt/llvm\n");
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let github_path = dir.path().join("github_path.txt");
        std::fs::write(&github_path, "/usr/bin\n").expect("seed file");
        let mut out = Vec::new();

        execute(&plan, &runner, Some(&github_path), &mut out).expect("provisions");

        assert_eq!(
            runner.calls(),
            vec![
                "brew install zig llvm".to_owned(),
                "rustup component add llvm-tools".to_owned(),
                "cargo install --locked cargo-zigbuild cargo-xwin".to_owned(),
                "brew --prefix llvm".to_owned(),
            ]
        );
        let content = std::fs::read_to_string(&github_path).expect("read github path");
        assert_eq!(content.replace('\\', "/"), "/usr/bin\n/opt/homebrew/opt/llvm/bin\n");
        assert_eq!(out, Vec::<u8>::new());
    }

    #[test]
    fn execute_prints_llvm_path_guidance_without_github_path() {
        let plan = plan(ProvisionHost::MacOsAarch64);
        let runner =
            FakeRunner::default().with_output("brew --prefix llvm", "/opt/homebrew/opt/llvm");
        let mut out = Vec::new();

        execute(&plan, &runner, None, &mut out).expect("provisions");

        let text = String::from_utf8(out).expect("utf8");
        assert_eq!(
            text.replace('\\', "/"),
            "Add the Homebrew LLVM bin directory to PATH: /opt/homebrew/opt/llvm/bin\n"
        );
    }

    #[test]
    fn execute_reports_github_path_append_errors() {
        let plan = plan(ProvisionHost::MacOsAarch64);
        let runner =
            FakeRunner::default().with_output("brew --prefix llvm", "/opt/homebrew/opt/llvm");
        let mut out = Vec::new();
        let missing_parent = PathBuf::from("/no/such/mediapm-github-path");

        let error = execute(&plan, &runner, Some(&missing_parent), &mut out).expect_err("fails");
        let message = format!("{error:#}");
        assert!(message.contains("mediapm-github-path"), "{message}");
    }
}

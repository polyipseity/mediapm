//! `cargo platforms`: report and build the mediapm self-binary matrix.
//!
//! The provisioner resolves one sibling binary per matrix platform under
//! `libexec/mediapm/` beside the running executable, named
//! `mediapm-<os>-<arch>[.exe]`. This tool reports which of those siblings exist
//! and which toolchain is missing, and builds them into the same layout. It never installs a toolchain: a missing tool is
//! reported with its exact install command and the build exits non-zero.

mod build;
mod cli;
mod tools;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::Parser;
use mediapm_platforms::PLATFORMS;

use crate::build::{DEFAULT_PROFILE, Host};
use crate::cli::{BuildArgs, Cli, Command, StatusArgs};

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

/// Dispatches a parsed command line.
fn run(cli: Cli) -> Result<()> {
    let target_dir = target_dir()?;
    match cli.command {
        Command::Status(args) => status(&args, &target_dir),
        Command::Build(args) => build(&args, &target_dir),
    }
}

/// Prints the matrix status table or its JSON form.
fn status(args: &StatusArgs, target_dir: &Path) -> Result<()> {
    let rows = build::status_rows(&PLATFORMS, target_dir, DEFAULT_PROFILE, &Host::detect());
    if args.json {
        println!("{}", serde_json::to_string_pretty(&rows)?);
    } else {
        for row in rows {
            println!("{row}");
        }
    }
    Ok(())
}

/// Builds and stages the requested platforms.
fn build(args: &BuildArgs, target_dir: &Path) -> Result<()> {
    let selected = build::select(&args.targets, &PLATFORMS)?;
    let host = Host::detect();
    let staged = build::build(
        &selected,
        target_dir,
        &args.profile,
        !args.no_stage,
        &host,
        &build::ProcessRunner,
    )?;
    for path in staged {
        println!("staged {}", path.display());
    }
    Ok(())
}

/// The workspace target directory, honouring `CARGO_TARGET_DIR`.
fn target_dir() -> Result<PathBuf> {
    if let Some(dir) = std::env::var_os("CARGO_TARGET_DIR") {
        return Ok(PathBuf::from(dir));
    }
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .context("resolving the workspace root from CARGO_MANIFEST_DIR")?;
    Ok(workspace.join("target"))
}

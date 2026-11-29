//! Command-line interface for `mediapm-cas`.
//!
//! This module owns argument parsing and command dispatch for the CAS CLI. The
//! clap definition it parses with lives in `mediapm-cas-cli` and is re-exported
//! below: a build script cannot depend on the package it builds, so a
//! definition that lived here would be unreachable from this package's own
//! build script.

use clap::{CommandFactory, Parser};
use clap_complete::{Shell, generate};
use std::io::{self, Read, Write};

use crate::api::{
    CasApi, CasConvergenceApi, CasMaintenanceApi, ConvergenceReport, ConvergenceStatus,
};
use crate::config::CasConfig;
use crate::defaults;
use crate::error::CasError;
use crate::hash::Hash;

pub use mediapm_cas_cli::{CasCommand, Cli};

/// Run the CLI from environment arguments and exit.
///
/// # Errors
///
/// Returns anyhow errors from argument parsing and CAS operations.
pub async fn run_from_env() -> anyhow::Result<()> {
    let cli = Cli::parse();
    run(cli).await
}

/// Run the CLI from explicit arguments (for library API callers).
///
/// The vector carries the caller's arguments only. The program name clap reads
/// from position zero is supplied here from the command definition, so a caller
/// cannot omit it: a vector without one has its first real argument read as the
/// program name and its second as the subcommand, which routes nothing while
/// still looking like a successful parse.
///
/// # Errors
///
/// Returns anyhow errors from argument parsing and CAS operations.
pub async fn run_from_passthrough_args(args: &[String]) -> anyhow::Result<()> {
    let name = Cli::command().get_name().to_owned();
    let with_program_name = std::iter::once(name.as_str()).chain(args.iter().map(String::as_str));
    let cli = match Cli::try_parse_from(with_program_name) {
        Ok(cli) => cli,
        Err(err)
            if err.kind() == clap::error::ErrorKind::DisplayHelp
                || err.kind() == clap::error::ErrorKind::DisplayVersion =>
        {
            // clap returns help and version as errors instead of printing them,
            // so a caller that returned here without rendering would report
            // success while showing the user nothing. Rendering here also keeps
            // subcommand help (`cas stat --help`) correct: clap builds the help
            // for the command it actually parsed, not the root.
            err.print().map_err(|error| anyhow::anyhow!("printing CLI help failed: {error}"))?;
            return Ok(());
        }
        Err(err) => {
            return Err(anyhow::anyhow!("CLI parse error: {err}"));
        }
    };
    run(cli).await
}

/// Renders the convergence snapshot the `status` command prints.
///
/// Pure so the exact wording is assertable without opening a store. Both CLIs
/// call this, so the CAS half of `conductor status` reads the same as
/// `mediapm-cas status`.
#[must_use]
pub fn format_convergence_status(status: &ConvergenceStatus) -> String {
    format!(
        concat!(
            "cas convergence:\n",
            "  pending wal entries: {}\n",
            "  pending hashes: {}\n",
            "  last converged epoch: {}\n",
            "  idle: {}",
        ),
        status.pending_wal_entries, status.pending_hashes, status.last_converged_epoch, status.idle,
    )
}

/// Renders the run-to-completion report the `drain` command prints.
///
/// Every field comes from [`ConvergenceReport`]; nothing is recomputed here,
/// which keeps the command output and the library entry point in step.
#[must_use]
pub fn format_convergence_report(report: &ConvergenceReport) -> String {
    format!(
        concat!(
            "cas convergence drained:\n",
            "  wal entries consumed: {}\n",
            "  hashes converged: {}\n",
            "  ticks: {}\n",
            "  maintenance done: {}\n",
            "  streamed objects: {}\n",
            "  corrupted objects: {}\n",
            "  converged epoch: {}",
        ),
        report.wal_entries_consumed,
        report.hashes_converged,
        report.ticks,
        report.maintenance_done,
        report.streamed_objects,
        report.corrupted_objects,
        report.converged_epoch,
    )
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    let config = CasConfig::from_locator_with_options(
        &cli.storage,
        &defaults::LOCATOR_PARSE_OPTIONS,
        defaults::INTEGRITY_CONFIG,
    )?;
    let cas = config.open().await?;

    match cli.command {
        CasCommand::Put => {
            let mut buf = Vec::new();
            io::stdin().read_to_end(&mut buf)?;
            let data = bytes::Bytes::from(buf);
            let hash = cas.put(data).await?;
            println!("{hash}");
        }
        CasCommand::Get { hash } => {
            let hash: Hash = hash.parse()?;
            let data = cas.get(hash).await.map_err(|e| match e {
                CasError::NotFound(h) => anyhow::anyhow!("object {h} not found"),
                other => anyhow::anyhow!("{other}"),
            })?;
            io::stdout().write_all(&data)?;
        }
        CasCommand::Stat { hash } => {
            let hash: Hash = hash.parse()?;
            let info = cas.stat(hash).await.map_err(|e| match e {
                CasError::NotFound(h) => anyhow::anyhow!("object {h} not found"),
                other => anyhow::anyhow!("{other}"),
            })?;
            println!("hash: {hash}");
            println!("len: {}", info.len);
            println!("encoding: {:?}", info.encoding);
        }
        CasCommand::Delete { hash } => {
            let hash: Hash = hash.parse()?;
            cas.delete(hash).await?;
            println!("deleted {hash}");
        }
        CasCommand::Completions { shell } => {
            let mut cmd = Cli::command();
            let name = cmd.get_name().to_string();
            let shell = shell.as_str();
            let mut stdout = io::stdout();
            match shell {
                "bash" => generate(Shell::Bash, &mut cmd, &name, &mut stdout),
                "elvish" => generate(Shell::Elvish, &mut cmd, &name, &mut stdout),
                "fish" => generate(Shell::Fish, &mut cmd, &name, &mut stdout),
                "powershell" => generate(Shell::PowerShell, &mut cmd, &name, &mut stdout),
                "zsh" => generate(Shell::Zsh, &mut cmd, &name, &mut stdout),
                _ => return Err(anyhow::anyhow!("unsupported shell: {shell}")),
            }
        }
        CasCommand::Drain => {
            let report = cas.drain_convergence().await?;
            println!("{}", format_convergence_report(&report));
        }
        CasCommand::Status => {
            let status = cas.convergence_status().await;
            println!("{}", format_convergence_status(&status));
        }
        CasCommand::Corrupted => {
            let corrupted = cas.list_corrupted_objects().await?;
            if corrupted.is_empty() {
                println!("no corrupt objects recorded");
                return Ok(());
            }
            println!("{} corrupt object(s) recorded:", corrupted.len());
            for hash in corrupted {
                // Both candidate paths, because the diagnostic is which file
                // reads wrong and the store cannot say more than "one of these
                // two, or both".
                println!("{hash}");
                match cas.object_path_for_hash(hash) {
                    Some(full) => println!("  full:  {}", full.display()),
                    None => println!("  full:  (this backend has no on-disk path)"),
                }
                if let Some(delta) = cas.delta_path_for_hash(hash) {
                    println!("  delta: {}", delta.display());
                }
            }
        }
    }

    Ok(())
}

//! Command-line interface for `mediapm-cas`.
//!
//! This module owns argument parsing and command dispatch for the CAS CLI. The
//! clap definition it parses with lives in `mediapm-cas-cli` and is re-exported
//! below: a build script cannot depend on the package it builds, so a
//! definition that lived here would be unreachable from this package's own
//! build script.

use clap::{CommandFactory, Parser};
use clap_complete::{Shell, generate};
use mediapm_utils::report::{
    StatusIcon, format_report_block, format_report_item, format_result_line,
};
use std::io::{self, Read, Write};

use crate::api::{
    CasApi, CasConvergenceApi, CasMaintenanceApi, ConvergenceReport, ConvergenceStatus,
};
use crate::config::{CasConfig, ConfiguredCas};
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
            return Err(anyhow::anyhow!("CLI parse error: {}", parse_error_reason(&err)));
        }
    };
    run(cli).await
}

/// clap's first rendered line without its `error:` label.
///
/// The shared error line adds its own marker, and clap continues with usage
/// text after the first line, which a caller can get from `--help` instead.
fn parse_error_reason(err: &clap::Error) -> String {
    let rendered = err.to_string();
    let first_line = rendered.lines().next().expect("a clap error renders at least one line");
    match first_line.trim().split_once(": ") {
        Some((_, reason)) => reason.to_string(),
        None => first_line.trim().to_string(),
    }
}

/// Renders the convergence snapshot the `status` command prints.
///
/// Pure so the exact wording is assertable without opening a store. Both CLIs
/// call this, so the CAS half of `conductor status` reads the same as
/// `mediapm-cas status`. The block shape comes from
/// [`format_report_block`], the one owner of a heading plus indented facts.
#[must_use]
pub fn format_convergence_status(status: &ConvergenceStatus) -> String {
    format_report_block(
        "cas convergence",
        &[
            ("pending wal entries", &status.pending_wal_entries),
            ("pending hashes", &status.pending_hashes),
            ("last converged epoch", &status.last_converged_epoch),
            ("idle", &status.idle),
        ],
    )
}

/// Renders the run-to-completion report the `drain` command prints.
///
/// Every field comes from [`ConvergenceReport`]; nothing is recomputed here,
/// which keeps the command output and the library entry point in step. Shared
/// with the conductor CLI through the same [`format_report_block`] shape.
#[must_use]
pub fn format_convergence_report(report: &ConvergenceReport) -> String {
    format_report_block(
        "cas convergence drained",
        &[
            ("wal entries consumed", &report.wal_entries_consumed),
            ("hashes converged", &report.hashes_converged),
            ("ticks", &report.ticks),
            ("maintenance done", &report.maintenance_done),
            ("streamed objects", &report.streamed_objects),
            ("corrupted objects", &report.corrupted_objects),
            ("converged epoch", &report.converged_epoch),
        ],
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
            println!(
                "{}",
                format_report_block(
                    "object",
                    &[
                        ("hash", &hash),
                        ("len", &info.len),
                        ("encoding", &format!("{:?}", info.encoding)),
                    ],
                )
            );
        }
        CasCommand::Delete { hash } => {
            let hash: Hash = hash.parse()?;
            cas.delete(hash).await?;
            println!(
                "{}",
                format_result_line(StatusIcon::Success, "delete object", &[("hash", &hash)], None)
            );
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
            print_corrupted_objects(&cas, &corrupted);
        }
    }

    Ok(())
}

/// Prints the corruption report: one outcome line, then one nested item per
/// recorded object.
///
/// The count line carries the outcome glyph: `–` for a store with no records
/// (nothing to do) and `Δ` for recorded corruption (a warning, since the
/// command itself succeeded). Each item names both candidate paths, because
/// the diagnostic is which file reads wrong and the store cannot say more than
/// "one of these two, or both".
fn print_corrupted_objects(cas: &ConfiguredCas, corrupted: &[Hash]) {
    if corrupted.is_empty() {
        println!(
            "{}",
            format_result_line(
                StatusIcon::NoChange,
                "corrupt objects",
                &[("count", &0usize)],
                None,
            )
        );
        return;
    }
    println!(
        "{}",
        format_result_line(
            StatusIcon::Warning,
            "corrupt objects",
            &[("count", &corrupted.len())],
            None,
        )
    );
    for hash in corrupted {
        println!("{}", corrupted_object_item(cas, *hash));
    }
}

/// One item block for a recorded hash.
///
/// The file-system backend names both candidate paths, because the diagnostic
/// is which file reads wrong and it cannot say more than "one of these two, or
/// both". A backend that exposes no delta path gets the full path alone.
fn corrupted_object_item(cas: &ConfiguredCas, hash: Hash) -> String {
    let full = match cas.object_path_for_hash(hash) {
        Some(full) => full.display().to_string(),
        None => "(this backend has no on-disk path)".to_string(),
    };
    match cas.delta_path_for_hash(hash) {
        Some(delta) => {
            let delta = delta.display().to_string();
            format_report_item(&hash.to_string(), &[("full", &full), ("delta", &delta)])
        }
        None => format_report_item(&hash.to_string(), &[("full", &full)]),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ConvergenceReport, ConvergenceStatus, corrupted_object_item, format_convergence_report,
        format_convergence_status,
    };
    use crate::config::ConfiguredCas;
    use crate::hash::Hash;

    /// The status snapshot is a report block: a heading and indented facts, in
    /// the order the struct declares them.
    #[test]
    fn convergence_status_renders_a_report_block() {
        let status = ConvergenceStatus {
            pending_wal_entries: 7,
            pending_hashes: 3,
            last_converged_epoch: 42,
            idle: false,
        };
        assert_eq!(
            format_convergence_status(&status),
            concat!(
                "cas convergence:\n",
                "  pending wal entries: 7\n",
                "  pending hashes: 3\n",
                "  last converged epoch: 42\n",
                "  idle: false",
            ),
        );
    }

    /// A backend without a delta path renders the item with the full path
    /// alone, so the `delta` line appears only where a delta candidate can be.
    #[test]
    fn corrupted_item_omits_the_delta_line_without_a_delta_candidate() {
        let cas = ConfiguredCas::InMemory(Box::default());
        let hash = Hash::empty();
        assert_eq!(
            corrupted_object_item(&cas, hash),
            format!("  {hash}:\n    full: (this backend has no on-disk path)"),
        );
    }

    /// A parse error renders as one line: the shared error class allows no
    /// trailing usage text, which a caller can get from `--help`.
    #[tokio::test]
    async fn a_parse_error_is_a_one_line_message() {
        let error = super::run_from_passthrough_args(&["definitely-not-a-command".to_string()])
            .await
            .expect_err("an unknown subcommand is rejected");
        let message = error.to_string();
        assert_eq!(message.lines().count(), 1, "the shared error line stays one line: {message}");
        assert!(message.starts_with("CLI parse error: "), "{message}");
    }

    /// Every drain field is rendered, so a count can neither be dropped nor
    /// renamed without failing this exact text.
    #[test]
    fn convergence_report_renders_every_field_as_a_report_block() {
        let report = ConvergenceReport {
            wal_entries_consumed: 11,
            hashes_converged: 5,
            ticks: 2,
            maintenance_done: true,
            streamed_objects: 1,
            corrupted_objects: 4,
            converged_epoch: 9,
        };
        assert_eq!(
            format_convergence_report(&report),
            concat!(
                "cas convergence drained:\n",
                "  wal entries consumed: 11\n",
                "  hashes converged: 5\n",
                "  ticks: 2\n",
                "  maintenance done: true\n",
                "  streamed objects: 1\n",
                "  corrupted objects: 4\n",
                "  converged epoch: 9",
            ),
        );
    }
}

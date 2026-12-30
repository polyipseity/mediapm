//! The command-line surface of `cargo platforms`.
//!
//! This module owns everything the user types: the [`Cli`] parser and the
//! [`Command`] subcommand set. Nothing here touches the filesystem or spawns a
//! process; the parsed values are plain data that [`crate::run`] dispatches on.

use clap::{Args, Parser, Subcommand};

/// Parsed command line.
#[derive(Debug, Parser)]
#[command(
    name = "cargo-platforms",
    bin_name = "cargo platforms",
    version,
    about = "Report, build, provision, and verify the mediapm self-binary platform matrix."
)]
pub struct Cli {
    /// The subcommand to run.
    #[command(subcommand)]
    pub command: Command,
}

/// The things this tool can do.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Report each matrix platform's staged binary and build toolchain.
    Status(StatusArgs),
    /// Build the mediapm binary for each platform and stage its sibling name.
    Build(BuildArgs),
    /// Install the host prerequisites needed by CI.
    Provision(ProvisionArgs),
    /// Verify the staged release bundle and write checksums.
    Verify(VerifyArgs),
}

/// Arguments of `cargo platforms status`.
#[derive(Debug, Args)]
pub struct StatusArgs {
    /// Print the rows as a JSON array instead of a table.
    #[arg(long)]
    pub json: bool,
}

/// Arguments of `cargo platforms build`.
#[derive(Debug, Args)]
pub struct BuildArgs {
    /// Cargo profile whose output directory receives the staged siblings.
    ///
    /// The value doubles as the directory name under the target directory, so
    /// a debug build passes `debug` rather than cargo's `dev` alias (which
    /// also writes to `debug`).
    #[arg(long, default_value = "release", value_name = "NAME")]
    pub profile: String,
    /// Restrict the build to these OS labels; repeatable or comma separated.
    #[arg(long, value_delimiter = ',', value_name = "OS")]
    pub targets: Vec<String>,
    /// Build without copying each result to its sibling name.
    #[arg(long)]
    pub no_stage: bool,
}

/// Arguments of `cargo platforms provision`.
#[derive(Debug, Args)]
pub struct ProvisionArgs {}

/// Arguments of `cargo platforms verify`.
#[derive(Debug, Args)]
pub struct VerifyArgs {
    /// Cargo profile whose staged bundle directory is verified.
    #[arg(long, default_value = "release", value_name = "NAME")]
    pub profile: String,
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::{Cli, Command};

    #[test]
    fn status_defaults_to_the_table_and_accepts_json() {
        let Cli { command: Command::Status(args) } =
            Cli::try_parse_from(["cargo-platforms", "status"]).expect("parses")
        else {
            panic!("status subcommand");
        };
        assert!(!args.json);

        let Cli { command: Command::Status(args) } =
            Cli::try_parse_from(["cargo-platforms", "status", "--json"]).expect("parses")
        else {
            panic!("status subcommand");
        };
        assert!(args.json);
    }

    #[test]
    fn build_defaults_to_the_release_profile_and_every_target() {
        let Cli { command: Command::Build(args) } =
            Cli::try_parse_from(["cargo-platforms", "build"]).expect("parses")
        else {
            panic!("build subcommand");
        };
        assert_eq!(args.profile, "release");
        assert_eq!(args.targets.len(), 0);
        assert!(!args.no_stage);
    }

    #[test]
    fn build_splits_comma_separated_targets_and_accepts_flags() {
        let Cli { command: Command::Build(args) } = Cli::try_parse_from([
            "cargo-platforms",
            "build",
            "--profile",
            "debug",
            "--targets",
            "linux,windows",
            "--no-stage",
        ])
        .expect("parses") else {
            panic!("build subcommand");
        };
        assert_eq!(args.profile, "debug");
        assert_eq!(args.targets, ["linux", "windows"]);
        assert!(args.no_stage);
    }

    #[test]
    fn provision_accepts_no_arguments() {
        let cli = Cli::try_parse_from(["cargo-platforms", "provision"]).expect("parses");
        assert!(matches!(cli.command, Command::Provision(_)));
    }

    #[test]
    fn verify_defaults_to_the_release_profile() {
        let Cli { command: Command::Verify(args) } =
            Cli::try_parse_from(["cargo-platforms", "verify"]).expect("parses")
        else {
            panic!("verify subcommand");
        };
        assert_eq!(args.profile, "release");
    }

    #[test]
    fn verify_accepts_an_explicit_profile() {
        let Cli { command: Command::Verify(args) } =
            Cli::try_parse_from(["cargo-platforms", "verify", "--profile", "debug"])
                .expect("parses")
        else {
            panic!("verify subcommand");
        };
        assert_eq!(args.profile, "debug");
    }
}

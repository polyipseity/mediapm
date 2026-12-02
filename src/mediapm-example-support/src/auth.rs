//! Clap parsing for the `mediapm auth` surface shared by binary and examples.

use clap::Parser;
use mediapm_cli::AuthCommand;

/// Parsed `mediapm auth <action> <service>` invocation.
#[derive(Debug, Parser)]
#[command(name = "auth", about = "Authentication commands for upstream services")]
pub struct AuthArgs {
    /// Skip remote validation or revocation for this auth action.
    #[arg(long, global = true)]
    offline: bool,
    /// Auth service and action selected from the binary's own command definition.
    #[command(subcommand)]
    command: AuthCommand,
}

impl AuthArgs {
    /// Splits the parsed offline switch from the shared auth command.
    #[must_use]
    pub fn into_parts(self) -> (bool, AuthCommand) {
        (self.offline, self.command)
    }
}

//! Common CLI flags accepted by every mediapm example.

use std::path::PathBuf;

use clap::Args;

/// Flags an example flattens into its own clap parser.
#[derive(Debug, Default, Args)]
pub struct ExampleArgs {
    /// Workspace root the example mutates; unset resolves an env override or a fresh temp dir.
    #[arg(long, value_name = "DIR")]
    pub workspace_root: Option<PathBuf>,
    /// User-level tool cache root; unset resolves an env override or a fresh temp dir.
    #[arg(long, value_name = "DIR")]
    pub cache_root: Option<PathBuf>,
    /// Keep created roots on exit instead of removing them.
    #[arg(long)]
    pub keep: bool,
    /// Credentials file; unset resolves `MEDIAPM_AUTH_FILE` or the repo-local default.
    #[arg(long, value_name = "FILE")]
    pub auth_file: Option<PathBuf>,
}

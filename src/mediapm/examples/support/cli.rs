//! The one command line parser shared by the `mediapm_progress_*` examples.
//!
//! `ExampleArgs` is flattened into this parser, so the shared invocation flags
//! and the screen flags are read in one pass: a capture can name its roots, its
//! retention, its scenario, and its size in any order. The value parsers below
//! delegate to the existing scenario and size validators so a rejected value
//! still says what the hand parsers said.

use clap::Parser;
use mediapm_example_support::ExampleArgs;

use crate::scenarios::{Scenario, ScenarioName, split_scenario_flag};
use crate::support::{DEFAULT_WIDTH, ScreenConfig, parse_screen_config};

/// Every flag a progress example accepts.
#[derive(Debug, Default, Parser)]
#[command(name = "mediapm_progress", about = "Render a progress screen transcript")]
pub struct ProgressArgs {
    /// Roots and retention, shared by every example.
    #[command(flatten)]
    pub example: ExampleArgs,
    /// Shape of the screen to draw; absent means the baseline scenario.
    #[arg(long, value_name = "NAME", value_parser = parse_scenario)]
    pub scenario: Option<ScenarioName>,
    /// Terminal width in columns; absent means the suite default.
    #[arg(long, value_name = "COLS", value_parser = parse_width)]
    pub width: Option<u16>,
    /// Terminal height in rows; absent means the scenario's own height.
    #[arg(long, value_name = "ROWS", value_parser = parse_height)]
    pub height: Option<u16>,
    /// Stage no shims for the other platforms; `MEDIAPM_SKIP_CROSS_BUILD` does the same.
    #[arg(long)]
    pub no_cross_build: bool,
}

/// Read this process's argv, keeping the examples' best-effort behaviour.
///
/// A rejected command line is printed to stderr and falls back to defaults:
/// these examples are also transcript printers, so a bad flag must not add a
/// stack trace to stdout.
pub fn parse_process_args() -> ProgressArgs {
    match ProgressArgs::try_parse_from(std::env::args_os()) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("{error}");
            ProgressArgs::default()
        }
    }
}

/// The size the selected scenario should be drawn at.
///
/// An absent height is the scenario's derived height, not the suite default;
/// an explicit height overrides it, which is what a hand-captured transcript
/// asks for.
pub fn screen_config(args: &ProgressArgs, scenario: &Scenario) -> ScreenConfig {
    ScreenConfig {
        width: args.width.unwrap_or(DEFAULT_WIDTH),
        height: args.height.unwrap_or_else(|| scenario.height()),
    }
}

/// Whether the caller chose a height instead of deriving it from the scenario.
pub fn height_was_asked_for(args: &ProgressArgs) -> bool {
    args.height.is_some()
}

/// Validate a `--scenario` value with the scenario parser the transcripts use.
fn parse_scenario(value: &str) -> Result<ScenarioName, String> {
    split_scenario_flag(["--scenario".to_owned(), value.to_owned()])
        .map(|(scenario, _)| scenario)
        .map_err(|error| error.to_string())
}

/// Validate a `--width` value with the size parser the transcripts use.
fn parse_width(value: &str) -> Result<u16, String> {
    parse_screen_config(["--width".to_owned(), value.to_owned()])
        .map(|config| config.width)
        .map_err(|error| error.to_string())
}

/// Validate a `--height` value with the size parser the transcripts use.
fn parse_height(value: &str) -> Result<u16, String> {
    parse_screen_config(["--height".to_owned(), value.to_owned()])
        .map(|config| config.height)
        .map_err(|error| error.to_string())
}

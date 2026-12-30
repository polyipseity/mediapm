//! Shared helpers for conductor examples.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use clap::Parser;
use mediapm_conductor::{ToolKindSpec, ToolRuntime, ToolSpec};
use mediapm_example_support::ExampleArgs;

pub(crate) use mediapm_example_support::{ExampleResult, ExampleRoots};

/// Common flags are the entire CLI surface of the conductor examples.
#[derive(Debug, Parser)]
pub(crate) struct ExampleCli {
    /// Shared example invocation flags.
    #[command(flatten)]
    pub(crate) common: ExampleArgs,
}

/// Returns parsed flags for a real run, or a test-safe default when the harness owns argv.
pub(crate) fn example_args() -> ExampleArgs {
    if cfg!(test) { ExampleArgs::default() } else { ExampleCli::parse().common }
}

pub(crate) fn write_text_file(path: &Path, content: &str) -> ExampleResult<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, content)?;
    Ok(())
}

/// Builds the shared `echo@v1` tool spec used by all conductor examples.
///
/// A builtin tool spec declares no `inputs`/`default_inputs`: the builtin
/// registry owns its input contract, and the config contract rejects a spec
/// that restates it.
pub(crate) fn echo_tool() -> ToolSpec {
    ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".into() },
        name: "echo".into(),
        inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        default_inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        outputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        runtime: mediapm_utils::Value::Resolved::Default(ToolRuntime::default()),
    }
}

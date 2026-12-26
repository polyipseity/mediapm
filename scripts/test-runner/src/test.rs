//! The `test` subcommand.
//!
//! The subcommand owns the suite run plus four gates: the docs-budget gate,
//! vendor Picard parity, the unprefixed-tempdir invariant, and the
//! temp-directory janitor. The docs-budget gate runs first, before nextest,
//! so an overrun is visible in inherited pre-push/CI output and fails before
//! spending test time. The tempdir gate runs after parity as a pure in-process
//! scan, so a naming violation is reported without spending a subprocess on a
//! tree that is already wrong.

use std::path::Path;

use anyhow::{Context, Result};

use crate::cargo;
use crate::cli::Selection;

/// Runs the docs-budget gate, the nextest suite for `selection`, then the
/// remaining gates that guard it.
///
/// The docs-budget gate runs before nextest and fails strictly above the hard
/// limit; it is not deferred by `--no-fail-fast` because it is not a test
/// failure. A non-zero nextest exit returns immediately: running the
/// temp-directory gates after a failed suite would report leftovers belonging
/// to a run that had already been rejected.
pub fn run(selection: &Selection) -> Result<i32> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let metadata = cargo::metadata(manifest_dir)?;
    let root = metadata.workspace_root;

    crate::gates::docs_budget::enforce(&root)?;

    let code = run_nextest(selection)?;
    if code != 0 {
        return Ok(code);
    }

    crate::gates::picard::enforce(&root)?;
    crate::gates::tempdir::enforce(&root)?;
    crate::gates::janitor::enforce(&root)?;
    Ok(0)
}

/// Spawns the nextest suite and returns its exit code.
fn run_nextest(selection: &Selection) -> Result<i32> {
    let status = std::process::Command::new(cargo::cargo_binary())
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")))
        .args(crate::nextest::argv(selection))
        .status()
        .context("spawn the nextest suite")?;
    cargo::status_code(status, "the nextest suite")
}

#[cfg(test)]
mod tests {
    /// The docs-budget gate must run before nextest so an overrun is reported
    /// even when the test suite would pass.
    #[test]
    fn docs_budget_gate_runs_before_nextest() {
        let source = include_str!("test.rs");
        let budget = source
            .find("crate::gates::docs_budget::enforce(&root)?;")
            .expect("test.rs must call the docs budget gate");
        let nextest =
            source.find("let code = run_nextest(selection)?;").expect("test.rs must call nextest");
        assert!(
            budget < nextest,
            "docs budget gate must run before nextest: budget at {budget}, nextest at {nextest}"
        );
    }
}

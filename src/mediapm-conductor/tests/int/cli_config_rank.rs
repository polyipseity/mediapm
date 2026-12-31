//! The spawned binary's `--config <RANK>:<PATH>` arguments decide the merge.
//!
//! The parser and the library API are pinned in process (`cli` unit tests and
//! `config::versions::merge`), but the overrides reach the conductor through
//! process-global cells, so only a subprocess can prove the flag's full path
//! from argument vector to merged document. Both tests here read the merged
//! document back through `state compile`, whose JSON is the effective
//! configuration the CLI prints.
//!
//! A retention value stands in for "some observable value": `step_outputs` is a
//! ranked runtime field, so it both wins by rank and conflicts at equal rank,
//! and its number is unambiguous in the printed JSON.

use std::path::Path;

use mediapm_conductor::NickelDocument;
use mediapm_conductor::config::{
    ConductorRuntimeConfig, RuntimeConductorConfig, StepOutputPolicy, versions::encode_document,
};

use crate::run_binary;

/// Retention of the rank-0 document; the rank-1 document states another one.
const LOWER_RANK_RETENTION: u64 = 100;
/// Retention of the document that must lose, or conflict, against the above.
const OTHER_RETENTION: u64 = 200;

/// Writes one conductor config document that states only a step-output
/// retention.
fn write_retention_doc(path: &Path, retention_seconds: u64) {
    let document = NickelDocument {
        runtime: mediapm_utils::value::Resolved::Explicit(ConductorRuntimeConfig {
            conductor: RuntimeConductorConfig {
                step_outputs: StepOutputPolicy {
                    enabled: mediapm_utils::value::Resolved::Explicit(true),
                    retention_seconds: mediapm_utils::value::Resolved::Explicit(Some(
                        retention_seconds,
                    )),
                },
                ..RuntimeConductorConfig::default()
            },
            ..ConductorRuntimeConfig::default()
        }),
        ..NickelDocument::default()
    };
    std::fs::write(path, encode_document(document).expect("encode config document"))
        .expect("write config document");
}

/// The `retention_seconds` in `state compile`'s printed JSON.
fn compiled_retention(stdout: &str) -> serde_json::Value {
    let value: serde_json::Value =
        serde_json::from_str(stdout).expect("`state compile` prints JSON");
    value["runtime"]["conductor"]["step_outputs"]["retention_seconds"].clone()
}

/// A rank-0 document beats a rank-1 document that states another value.
///
/// The two documents disagree on one field, so the printed value is exactly
/// the declaration the rank decides: a merge that ignored the rank, or that
/// took the last argument, would print the other number.
#[test]
fn lower_rank_config_wins_in_the_spawned_cli() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let user = dir.path().join("user.ncl");
    let generated = dir.path().join("generated.ncl");
    write_retention_doc(&user, LOWER_RANK_RETENTION);
    write_retention_doc(&generated, OTHER_RETENTION);

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        dir.path().to_str().expect("tempdir path is utf-8"),
        "--config",
        &format!("0:{}", user.display()),
        "--config",
        &format!("1:{}", generated.display()),
        "state",
        "compile",
    ]);

    assert!(run.success, "`state compile` must succeed; stderr: {}", run.stderr);
    assert_eq!(
        compiled_retention(&run.stdout),
        serde_json::json!(LOWER_RANK_RETENTION),
        "the rank-0 declaration must win; stdout: {}",
        run.stdout
    );
}

/// Two documents of the same rank that disagree fail the command.
///
/// Equal rank means neither declaration is authoritative, so the merge reports
/// a conflict instead of silently preferring one file's order. The exit status
/// and the message naming the field are both asserted: a success would mean
/// the conflict was swallowed.
#[test]
fn equal_rank_config_conflict_fails_the_spawned_cli() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let first = dir.path().join("first.ncl");
    let second = dir.path().join("second.ncl");
    write_retention_doc(&first, LOWER_RANK_RETENTION);
    write_retention_doc(&second, OTHER_RETENTION);

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        dir.path().to_str().expect("tempdir path is utf-8"),
        "--config",
        &format!("0:{}", first.display()),
        "--config",
        &format!("0:{}", second.display()),
        "state",
        "compile",
    ]);

    assert!(!run.success, "an equal-rank disagreement must fail; stdout: {}", run.stdout);
    assert_eq!(run.code, Some(1), "the CLI reports a top-level failure as exit 1");
    assert!(
        run.stderr.contains("merge conflicts in config documents"),
        "the error must name the merge conflict; stderr: {}",
        run.stderr
    );
    assert!(
        run.stderr.contains("runtime field 'conductor.step_outputs'"),
        "the error must name the conflicting field; stderr: {}",
        run.stderr
    );
}

/// A path named explicitly through `--config` must exist.
///
/// The flag names a file the caller asked for, so a missing one fails the
/// command and names the path instead of running against a smaller document
/// set than requested. The mediapm bridge is different: its workspace
/// documents are marked optional and keep being skipped when absent.
#[test]
fn missing_explicit_config_path_fails_the_spawned_cli() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let missing = dir.path().join("absent.ncl");

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        dir.path().to_str().expect("tempdir path is utf-8"),
        "--config",
        &format!("0:{}", missing.display()),
        "state",
        "compile",
    ]);

    assert!(!run.success, "a missing explicit config path must fail; stdout: {}", run.stdout);
    assert_eq!(run.code, Some(1), "the CLI reports a top-level failure as exit 1");
    assert!(
        run.stderr.contains(&missing.display().to_string()),
        "the error must name the missing path; stderr: {}",
        run.stderr
    );
}

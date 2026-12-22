//! End-to-end coverage for how a failed `conductor run` reports its warnings.
//!
//! A successful run renders its warnings from the summary, but a failed run
//! returns no summary, so a caller-supplied step-outputs failure has to be
//! printed on the error path instead of vanishing with the error. This runs the
//! real binary: the blocked outputs root makes the run-folder allocation fail,
//! and the unknown workflow makes the run itself fail, which is the one pairing
//! where the message would otherwise be lost.

use super::subprocess::run_conductor;

/// The caller's step-outputs failure is printed before the run's own error.
///
/// The outputs root is a file, so the conductor cannot allocate the run folder
/// and hands the failure to the run as a request it must not retry. The run
/// then fails on a workflow name the document does not declare. Both lines must
/// reach stderr: the warning first, then the error that ended the run.
#[test]
fn conductor_run_prints_the_step_outputs_failure_before_its_error() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");
    let outputs_root = workspace.path().join(".mediapm").join("outputs");
    std::fs::create_dir_all(outputs_root.parent().expect("runtime root"))
        .expect("create the runtime root");
    std::fs::write(&outputs_root, b"a file where the outputs root should be")
        .expect("block the outputs root");

    let output = run_conductor(workspace.path(), cache_home.path(), &["run", "does-not-exist"]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "an unknown workflow must fail the run; stderr:\n{stderr}");
    let warning_at = stderr.find("\u{394} step outputs: ").unwrap_or_else(|| {
        panic!(
            "the caller's step-outputs failure must be printed, not lost with the error; \
             stderr:\n{stderr}"
        )
    });
    let error_at = stderr
        .find("workflow 'does-not-exist' not found")
        .unwrap_or_else(|| panic!("the run's own error must be reported; stderr:\n{stderr}"));
    assert!(
        warning_at < error_at,
        "the warning precedes the error it accompanies; stderr:\n{stderr}"
    );
}

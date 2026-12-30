//! Per-step RPC layering: the `ExecuteStep` dispatch carries no transport
//! timeout of its own, and the run-level budget reports itself honestly.
//!
//! The 2026-10-19 media-tagger demo hang exposed three co-sized 300s
//! watchdogs — the per-step `ExecuteStep` RPC cap, the executable watchdog
//! inside the step worker, and the node's `run_workflow` RPC budget. Whichever
//! fired first hid the real cause behind a transport-flavored "RPC timeout".
//! The per-step cap is gone: a step's duration bound is the executable
//! watchdog in its worker, and the run-level bound is the `run_workflow` RPC.
//! The run-level bound keeps its budget, but its timeout error must name that
//! budget and the knob that set it so the caller learns which policy layer
//! fired rather than a bare transport failure.
//!
//! # The stub needs no build step of its own
//!
//! Every test in this module runs the stub tool from `mediapm-test-support`,
//! which is a dev-dependency, and `cargo test-pkg mediapm-conductor` selects that
//! package alone, so Cargo builds no binary target from it. `stub_tool_path()`
//! answers that absence by compiling the stub from the source the crate embeds,
//! into the running test binary's directory, so this module runs on a clean
//! `target/` without a prior `cargo build-pkg mediapm-test-support`. The workspace
//! gate (`cargo test-all`) passes `--workspace --all-targets` and reaches the stub
//! Cargo built itself.

use std::collections::BTreeMap;

use crate::{RpcEnvGuard, TestConductor, doc_with_workflows, rpc_env_lock, workflow_with_steps};
use mediapm_conductor::api::RunWorkflowOptions;
use mediapm_conductor::{ConductorError, ToolKindSpec, ToolRuntime, ToolSpec, WorkflowStepSpec};
use mediapm_test_support::stub_tool_path;

/// Asserts `result` failed with the RPC layer's own short timeout text.
///
/// The three control-plane arms are administrative calls: they report the
/// transport failure the RPC layer produced. The fix that made `run_workflow`'s
/// timeout name the budget and the knobs applies to that arm alone, so this
/// helper asserts both halves of the control-plane contract — the failure is a
/// timeout, and it carries neither the budget nor the knob.
fn assert_short_timeout_text<E: std::fmt::Display>(arm: &str, result: Result<(), E>) {
    let error = match result {
        Ok(()) => panic!("the {arm} arm must time out while the actor is busy"),
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(
        message.contains("RPC timeout"),
        "the {arm} arm reports the RPC layer's own timeout text: {message}"
    );
    assert!(
        !message.contains("MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS"),
        "the {arm} arm is not the run-level watchdog, so its text must not name the knob: {message}"
    );
    assert!(
        !message.contains("budget of"),
        "the {arm} arm reports no budget, which only the run-level arm computes: {message}"
    );
}

/// Builds a one-step workflow whose step sleeps through the stub tool.
///
/// The stub is a Rust binary this workspace ships, so the step is a real
/// process on every platform and the sleep is long enough that the 1s budgets
/// these tests install expire while it is still running. It is this module's
/// only sleeper: every test here needs a step that outlasts a short budget, and
/// none of them may depend on a shell being present.
fn stub_sleeping_workflow(tc: &TestConductor, seconds: u64) {
    let sleeper = ToolSpec {
        version: mediapm_utils::value::Resolved::Explicit(None),
        kind: ToolKindSpec::Executable {
            command: vec![
                stub_tool_path().to_string_lossy().into_owned(),
                "--mode".to_string(),
                "sleep".to_string(),
                "--seconds".to_string(),
                seconds.to_string(),
            ],
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: "sleeper".into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime::default()),
    };
    let step = WorkflowStepSpec {
        id: "s1".into(),
        tool: "sleeper".into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(Some(
            mediapm_conductor::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
            },
        )),
        depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
    };
    tc.write_config(doc_with_workflows(
        BTreeMap::from([("sleeper".to_string(), sleeper)]),
        vec![workflow_with_steps("default", vec![step])],
    ));
}

/// The control-plane arms keep the short `RPC timeout` text.
///
/// The run-level watchdog's error names the budget and the knobs so a caller
/// learns which policy layer fired. The three administrative calls are not that
/// watchdog, and the fix must not have widened to them: a control-plane caller
/// that reads a budget it never set is worse off than one that reads the
/// transport failure the RPC layer produced. Each arm is called while the actor
/// is busy with a step that outlasts the 1s budget, so each times out.
#[tokio::test]
async fn the_control_plane_arms_keep_their_short_rpc_timeout_text() {
    let _lock = rpc_env_lock().await;
    // Set before the first RPC: the client OnceCell captures the budget on
    // first use, and the first use here is the run below. See `rpc_env_lock`.
    let _budget = RpcEnvGuard::set_seconds("1");

    let tc = TestConductor::new();
    stub_sleeping_workflow(&tc, 20);

    // The run-level budget expires first, which leaves the actor busy with the
    // step rather than idle, so the three calls below reach their own timeout.
    let _ = tc.conductor().run_workflow("default", RunWorkflowOptions::default()).await;

    let diagnostics = tc.conductor().get_runtime_diagnostics().await;
    assert_short_timeout_text("runtime_diagnostics", diagnostics.map(|_| ()));

    let gc = tc.conductor().run_gc().await;
    assert_short_timeout_text("RunGc", gc.map(|_| ()));

    // The shutdown RPC shares the run's budget, which the 20s sleeper still
    // holds, so it times out too.
    let shutdown =
        tokio::time::timeout(std::time::Duration::from_secs(10), tc.conductor().shutdown())
            .await
            .expect("shutdown must stop the sleeper rather than wait it out");
    assert_short_timeout_text("Shutdown", shutdown);

    // The timed-out shutdown must not return with the sleeper still running:
    // it cancels the step, reaps the child, and stops the actor before
    // removing the runtime root. A live child holds its sandbox open, which is
    // what leaves the roots behind on Windows.
    assert!(
        !tc.runtime_tmp_root().exists(),
        "the runtime tmp root must be gone once shutdown returns",
    );
    let fixture_root = tc.path().to_path_buf();
    drop(tc);
    assert!(
        !fixture_root.exists(),
        "the fixture root must be removable: {}",
        fixture_root.display()
    );
}

/// Proves a step that outlives a short per-step RPC budget still completes.
///
/// Protects the guarantee that step duration is bounded by the worker's own
/// executable watchdog and the run-level budget, never by transport: on the
/// pre-fix coordinator (per-dispatch `Some(1s)` cap) this 3-second step is
/// killed by the RPC layer and the run reports an opaque step failure; with
/// the cap removed the run succeeds and the step executes exactly once.
#[tokio::test]
async fn a_step_longer_than_the_per_step_rpc_budget_still_completes() {
    let _lock = rpc_env_lock().await;
    // Start from the unset default so the run-level RPC budget is captured
    // at that default; restores any prior state on drop.
    let _restore = RpcEnvGuard::remove();
    let tc = TestConductor::new();
    // Force the actor client to initialise now, capturing the default
    // run-level budget. The client is a OnceCell built on first use
    // (conductor_impl.rs `ensure_actor_client`), not at `Conductor::new`.
    let _diagnostics = tc
        .conductor()
        .get_runtime_diagnostics()
        .await
        .expect("diagnostics pin the run-level budget");
    // Regression tripwire: set a 1s knob value AFTER the client captured
    // its budget. The passing run must not be affected — production reads
    // the knob exactly once, at client-init capture — but if a per-dispatch
    // read of the knob ever returns, this 1s value kills the 3s step and
    // the summary assertions below fail (see rpc_env_lock docs).
    let _shrink = RpcEnvGuard::set_seconds("1");

    stub_sleeping_workflow(&tc, 3);

    let summary = tc
        .conductor()
        .run_workflow("default", RunWorkflowOptions::default())
        .await
        .expect("workflow completes when only the run-level budget applies");

    assert_eq!(summary.total_steps, 1);
    assert_eq!(summary.executed_steps, 1, "the 3s step executes exactly once: {summary:?}");
    assert_eq!(summary.failed_steps, 0, "no step fails: {summary:?}");
    tc.shutdown().await;
}

/// Proves a run-workflow RPC timeout reports the budget and the knob.
///
/// Protects the caller-facing contract of the run-level watchdog: when the
/// budget expires while the workflow is still executing, the error must name
/// the budget in seconds, the `MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS` knob
/// that set it, and the sibling per-step bound
/// (`MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS`), so the caller learns which
/// policy layer fired. Before the fix this surfaced as the bare
/// `RPC call to 'ConductorActor' failed: RPC timeout`, which is what turned
/// the demo's legitimate long run into a misleading transport error.
#[tokio::test]
async fn a_run_workflow_rpc_timeout_names_the_budget_and_the_knob() {
    let _lock = rpc_env_lock().await;
    // Set BEFORE the first RPC: the client OnceCell captures the budget on
    // first use, and here that first use is the `run_workflow` call under
    // test, so the 1s budget is the one that fires. See `rpc_env_lock` docs.
    let _budget = RpcEnvGuard::set_seconds("1");

    let tc = TestConductor::new();
    stub_sleeping_workflow(&tc, 3);

    let error = tc
        .conductor()
        .run_workflow("default", RunWorkflowOptions::default())
        .await
        .expect_err("the 1s run-level budget expires while the 3s step still runs");

    // The step is still in flight when the caller gives up; the actor is
    // torn down with this test's runtime rather than joined, which is why the
    // fixture stops it through the path that tolerates the client's own
    // timed-out shutdown RPC.
    let message = error.to_string();
    assert!(
        message.contains("MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS"),
        "timeout error must name the knob: {message}"
    );
    assert!(message.contains("budget of 1s"), "timeout error must report the budget: {message}");
    assert!(
        message.contains("MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS"),
        "timeout error must name the per-step bound: {message}"
    );
    tc.shutdown_broken_client().await;
}

/// A run deadline stops a sleeping step and removes its sandbox.
///
/// Unlike the RPC budget, which is captured once when the client is built and
/// only abandons the caller, the deadline travels with the run: the actor kills
/// and reaps the child, drains the run, removes the runtime tmp tree, and
/// answers with the typed error. The 20s sleeper would outlive a 10s bound if
/// any of that were missing.
#[tokio::test]
async fn a_run_deadline_stops_a_sleeping_step_and_removes_its_sandbox() {
    let _lock = rpc_env_lock().await;
    // The RPC budget must not be what fires: unset it so the client captures
    // the default, which is far longer than this deadline.
    let _restore = RpcEnvGuard::remove();
    let tc = TestConductor::new();
    stub_sleeping_workflow(&tc, 20);

    let started = std::time::Instant::now();
    let error = tc
        .conductor()
        .run_workflow(
            "default",
            RunWorkflowOptions {
                deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(1)),
                ..RunWorkflowOptions::default()
            },
        )
        .await
        .expect_err("the 1s deadline expires while the 20s step sleeps");

    assert!(
        matches!(error, ConductorError::RunDeadlineExceeded),
        "the deadline is reported as itself, not as a step failure: {error}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "the deadline must stop the sleeper rather than wait it out: {:?}",
        started.elapsed()
    );
    assert!(
        !tc.runtime_tmp_root().exists(),
        "the run drains before it answers, so the sandbox tree is removed",
    );
    tc.shutdown().await;
}

/// A shutdown whose own RPC budget expires still stops the abandoned run.
///
/// The run-level budget abandoned a 20s step, so the actor is busy when the
/// Shutdown RPC arrives and that RPC times out too. Returning there would leave
/// the actor and its step child alive: the child holds a sandbox under the
/// runtime tmp root, so on Windows the root cannot be removed and the fixture
/// leaks a `mediapm-output-*` directory. The second shutdown is the
/// cross-platform observation that the first one did not return with the run
/// still executing: a live-but-busy actor times it out, a stopped one cannot
/// answer at all.
#[tokio::test]
async fn a_timed_out_shutdown_stops_the_abandoned_run() {
    let _lock = rpc_env_lock().await;
    let _budget = RpcEnvGuard::set_seconds("1");
    let tc = TestConductor::new();
    stub_sleeping_workflow(&tc, 20);

    let _ = tc.conductor().run_workflow("default", RunWorkflowOptions::default()).await;

    let first = tc.conductor().shutdown().await;
    let first = first.expect_err("the shutdown RPC shares the run's budget and must time out");
    assert!(
        first.to_string().contains("RPC timeout"),
        "the first shutdown reports the timeout: {first}"
    );

    let second = tc.conductor().shutdown().await;
    let message = second.expect_err("a stopped actor cannot answer").to_string();
    assert!(
        !message.contains("RPC timeout"),
        "the timed-out shutdown must not leave the actor running: {message}",
    );

    let root = tc.runtime_tmp_root();
    assert!(!root.exists(), "the runtime tmp root must be gone: {}", root.display());
    let fixture_root = tc.path().to_path_buf();
    drop(tc);
    assert!(
        !fixture_root.exists(),
        "the fixture root must be removable: {}",
        fixture_root.display(),
    );
}

//! Runtime tmp dir lifecycle: sandbox roots must be removed on both normal
//! workflow exit and failed workflows (unknown tool in a later level).
//!
//! The runtime tmp root is `mediapm_utils::temp::runtime_dir_for_workspace`
//! (`$TMPDIR/mediapm-runtime-{16hex}`); the conductor sandboxes step trees
//! under it (`{root}/sandbox/{instance_key}`). A leaked root would survive the
//! run and force janitor cleanup later.

use std::collections::BTreeMap;

use mediapm_conductor::RunWorkflowOptions;
use mediapm_conductor::instance_key_secret::ResolvedSecretMode;

use crate::{
    TestConductor, bare_step, doc_with_workflows, echo_step, echo_tool, echo_workflow,
    workflow_with_steps,
};

#[tokio::test]
async fn runtime_tmp_removed_on_normal_workflow_exit() {
    let (test, runtime_tmp) = TestConductor::with_runtime_tmp();

    test.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![echo_workflow("default", "echo@v1", "hello")],
    ));

    let summary = test
        .conductor()
        .run_workflow("default", RunWorkflowOptions::default())
        .await
        .expect("workflow runs");
    assert_eq!(summary.executed_steps, 1, "echo step executes");

    assert!(
        !runtime_tmp.exists(),
        "runtime tmp root removed on normal exit: {}",
        runtime_tmp.display()
    );
    test.shutdown().await;
}

#[tokio::test]
async fn runtime_tmp_removed_on_failed_workflow_unknown_tool() {
    let (test, runtime_tmp) = TestConductor::with_runtime_tmp();

    // Level 0 executes a valid echo step (creating the sandbox tree under the
    // runtime tmp root); level 1 references an unknown tool, which fails the
    // workflow after the level-0 sandbox already exists.
    test.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![workflow_with_steps(
            "default",
            vec![echo_step("echo@v1", "hello"), bare_step("s2", "no-such-tool", &["s1"])],
        )],
    ));

    let error = test
        .conductor()
        .run_workflow("default", RunWorkflowOptions::default())
        .await
        .expect_err("unknown tool fails the workflow");
    assert!(error.to_string().contains("no-such-tool"), "error names the unknown tool: {error}");

    assert!(
        !runtime_tmp.exists(),
        "runtime tmp root removed on failed workflow: {}",
        runtime_tmp.display()
    );
    test.shutdown().await;
}

#[tokio::test]
async fn default_runtime_tmp_is_removed_after_a_failed_workflow() {
    use std::path::Path;
    use std::time::Duration;

    use mediapm_cas::Hash;
    use mediapm_conductor::api::RuntimeStoragePaths;
    use mediapm_conductor::derived_hash::DerivedHash;
    use mediapm_conductor::{
        Conductor, ConductorState, RunWorkflowOptions, ToolCallInstance, encode_state_json,
    };
    use mediapm_utils::Timestamp;

    /// Reads the GC epoch a background pass published to the state file.
    fn gc_epoch(state_file: &Path) -> u64 {
        let bytes = std::fs::read(state_file).expect("read the conductor state file");
        let state: ConductorState =
            serde_json::from_slice(&bytes).expect("decode the conductor state file");
        state.conductor_gc_ran_at.as_unix_nanos()
    }

    /// Seeds one recorded instance so every pass classifies and advances the
    /// GC epoch: an unseeded document makes the pass abstain without one.
    fn write_seeded_state(paths: &RuntimeStoragePaths) {
        let key = Hash::from_content(b"the background pass needs one live seed");
        let instance = ToolCallInstance {
            key_version: 8,
            attempted_key_version_nk: 8,
            tool_call_id: "seed@v1".to_string(),
            command_args: Vec::new(),
            env_vars_ck: BTreeMap::new(),
            materialized_inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            impure_nk: false,
            invalidated_at_nk: None,
            executed_at_nk: Timestamp::default(),
            last_referenced_at_nk: Timestamp::default(),
            step_ids_nk: std::collections::BTreeSet::new(),
        };
        let mut state = ConductorState::new_empty();
        state.step_instances.insert(
            "default".to_string(),
            BTreeMap::from([("s1".to_string(), DerivedHash::from(key))]),
        );
        state.tool_call_instances.insert(DerivedHash::from(key), instance);
        let bytes = encode_state_json(&state, None).expect("encode the seeded state");
        std::fs::write(&paths.state_file_path, bytes).expect("write the seeded state file");
    }

    // The loop waits this long between passes, so an unstopped conductor
    // advances the published epoch during the post-shutdown wait below.
    let interval_secs = 1;
    let quiescent_wait = Duration::from_secs(3);

    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let mut doc = crate::doc_with_workflows(
        BTreeMap::new(),
        vec![crate::workflow_with_steps(
            "default",
            vec![crate::bare_step("s1", "no-such-tool", &[])],
        )],
    );
    doc.runtime.value_mut().conductor.instance_ttl_seconds =
        mediapm_utils::value::Resolved::Explicit(86_400);
    doc.runtime.value_mut().conductor.maintenance_interval_seconds =
        mediapm_utils::value::Resolved::Explicit(interval_secs);
    crate::write_conductor_config(dir.path(), doc);
    let paths = RuntimeStoragePaths::new(dir.path());
    let state_file = paths.state_file_path.clone();
    write_seeded_state(&paths);
    let conductor =
        Conductor::new(paths, mediapm_cas::InMemoryCas::new(), ResolvedSecretMode::Unkeyed, None);

    let error = conductor
        .run_workflow("default", RunWorkflowOptions::default())
        .await
        .expect_err("an unknown tool fails the workflow");
    assert!(error.to_string().contains("no-such-tool"), "error names the tool: {error}");

    // A pass starts with the first workflow run and publishes its epoch to
    // the state file; wait for that write before testing what stops it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if state_file.exists() {
            let epoch = gc_epoch(&state_file);
            if epoch > 0 {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the {interval_secs}s background pass must publish a GC epoch"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    conductor.shutdown().await.expect("conductor shutdown");
    assert!(
        !dir.path().join("tmp").exists(),
        "the default runtime tmp root must be gone before its owner drops: {}",
        dir.path().display(),
    );

    let settled = gc_epoch(&state_file);
    tokio::time::sleep(quiescent_wait).await;
    assert_eq!(
        gc_epoch(&state_file),
        settled,
        "shutdown must stop the {interval_secs}s background pass; the GC epoch advanced"
    );
}

/// A fixture dropped without a shutdown must not outlive the directory it
/// writes into.
///
/// Field drop order is declaration order, so a tempdir declared before the
/// conductor is removed while the conductor still owns an actor that can
/// create `{dir}/tmp`. CI run 46328924058 leaked two such roots on Windows,
/// each holding exactly `tmp`.
#[tokio::test]
async fn a_dropped_fixture_does_not_recreate_its_runtime_tmp_root() {
    // fixture-teardown-exempt: this test exercises drop without shutdown.
    let (test, runtime_tmp) = TestConductor::with_runtime_tmp();
    test.write_config(doc_with_workflows(
        BTreeMap::from([("echo@v1".into(), echo_tool("echo@v1"))]),
        vec![echo_workflow("default", "echo@v1", "hello")],
    ));
    let summary = test
        .conductor()
        .run_workflow("default", RunWorkflowOptions::default())
        .await
        .expect("workflow runs");
    assert_eq!(summary.executed_steps, 1);

    // Deliberately no `shutdown().await`: drop is the path under test.
    let workspace = test.path().to_path_buf();
    drop(test);

    assert!(!workspace.exists(), "the fixture left its own root behind: {}", workspace.display());
    assert!(!runtime_tmp.exists(), "the runtime tmp root survived: {}", runtime_tmp.display());
}

/// Drop order is the contract, so assert it without relying on a race.
///
/// `Conductor::drop` is what closes the runtime gate and requests the actor
/// stop; the tempdir's removal must come after both. A test that cannot see
/// the drop order must at least see the declaration order it derives from.
#[test]
fn the_fixture_declares_its_conductor_before_its_tempdir() {
    let source = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/mod.rs"))
        .expect("read the fixture module");
    let struct_start = source.find("struct TestConductor {").expect("fixture struct present");
    let body = &source[struct_start..];
    let body = &body[..body.find('}').expect("fixture struct closes")];
    let conductor_at = body.find("conductor: Conductor<InMemoryCas>").expect("conductor field");
    let dir_at = body.find("dir: mediapm_utils::temp::ManagedTempDir").expect("dir field");
    assert!(
        conductor_at < dir_at,
        "the conductor must be declared before the tempdir it writes into: {body}"
    );
}

/// The facade owns `{conductor_dir}/tmp` (the default `conductor_tmp_dir`), so
/// shutting it down removes that tree even though no `run_workflow` call ever
/// had a chance to clean it up.
#[tokio::test]
async fn shutdown_removes_the_default_runtime_tmp_dir() {
    let test = TestConductor::new();
    let tmp_dir = test.path().join("tmp");

    // A sandbox tree under the default tmp root stands in for one a run left
    // behind after its own cleanup failed.
    std::fs::create_dir_all(tmp_dir.join("sandbox").join("leftover"))
        .expect("create a sandbox tree");

    // Stop the facade without consuming the fixture: the fixture owns the
    // directory that holds `tmp`, so dropping it here would hide the result.
    let conductor_dir = test.path().to_path_buf();
    test.conductor().shutdown().await.expect("conductor shutdown");

    assert!(
        !conductor_dir.join("tmp").exists(),
        "shutdown removes the default runtime tmp dir: {}",
        conductor_dir.join("tmp").display()
    );
    drop(test);
}

/// A facade dropped without an awaited shutdown still leaves nothing behind:
/// `Drop` closes the gate so no worker can recreate a sandbox, then removes the
/// tree best-effort. The unwind path reaches the same `Drop` code.
#[tokio::test]
async fn drop_removes_the_runtime_tmp_dir_after_closing_the_gate() {
    use mediapm_cas::InMemoryCas;
    use mediapm_conductor::{Conductor, RuntimeStoragePaths};

    // Own the directory separately so its drop cannot hide the facade's own
    // removal: the conductor is dropped while the parent still exists.
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let conductor_dir = dir.path().to_path_buf();
    let tmp_dir = conductor_dir.join("tmp");
    std::fs::create_dir_all(tmp_dir.join("sandbox").join("leftover"))
        .expect("create a sandbox tree");

    let conductor = Conductor::new(
        RuntimeStoragePaths::new(dir.path()),
        InMemoryCas::new(),
        ResolvedSecretMode::Unkeyed,
        None,
    );
    drop(conductor);

    assert!(
        !conductor_dir.join("tmp").exists(),
        "dropping the facade removes the runtime tmp dir: {}",
        conductor_dir.join("tmp").display()
    );
}

/// A runtime tmp root that survives removal is recorded in the survivor log.
///
/// `Conductor::drop` removes the tree itself rather than through
/// `ManagedTempDir`, so before this its only report was a stderr line that a
/// test harness captures and discards, and the janitor gate printed an empty
/// log for exactly the root shape the earlier Windows failure left behind. A
/// regular file where the directory belongs is the portable removal failure
/// (every platform refuses it), so the record is asserted on Windows CI too.
/// The log lives in the process temp dir, the directory the gate reads, so the
/// test removes its record again.
#[tokio::test]
async fn a_surviving_runtime_tmp_root_is_recorded_in_the_survivor_log() {
    use mediapm_cas::InMemoryCas;
    use mediapm_conductor::{Conductor, RuntimeStoragePaths};

    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let conductor_dir = dir.path().to_path_buf();
    let tmp_dir = conductor_dir.join("tmp");
    std::fs::write(&tmp_dir, b"not a directory").expect("stand-in for the runtime tmp root");

    let conductor = Conductor::new(
        RuntimeStoragePaths::new(dir.path()),
        InMemoryCas::new(),
        ResolvedSecretMode::Unkeyed,
        None,
    );
    drop(conductor);

    assert!(tmp_dir.exists(), "the stand-in survived removal, so it must be recorded");
    // Not beside the root: the root's parent is the conductor dir, which the
    // gate never looks at.
    let log_path = std::env::temp_dir().join(mediapm_utils::temp::TEMP_SURVIVORS_LOG_FILE_NAME);
    let log = std::fs::read_to_string(&log_path).expect("survivor log in the process temp dir");
    remove_survivor_log_entry(&log_path, &tmp_dir);
    assert!(log.contains(&format!("path={} ", tmp_dir.display())), "log: {log}");
    assert!(log.contains("created_at="), "the record names the removal site: {log}");
    assert!(log.contains(&format!("pid={}", std::process::id())), "log: {log}");
}

/// Removes one test root's record from the shared survivor log.
///
/// A deliberate survivor must not leave a stale entry for the janitor gate to
/// reprint as a fresh leak.
fn remove_survivor_log_entry(log_path: &std::path::Path, root: &std::path::Path) {
    let Ok(contents) = std::fs::read_to_string(log_path) else { return };
    let marker = format!("path={} ", root.display());
    let mut kept = String::new();
    for line in contents.lines().filter(|line| !line.starts_with(&marker)) {
        kept.push_str(line);
        kept.push('\n');
    }
    if kept.is_empty() {
        let _ = std::fs::remove_file(log_path);
    } else if let Err(error) = std::fs::write(log_path, kept) {
        eprintln!("failed to rewrite the survivor log {}: {error}", log_path.display());
    }
}

/// A timed-out executable step must not leak the runtime tmp root.
///
/// The child runs with its CWD inside the sandbox. On Windows a killed process
/// can keep that directory busy until it is fully reaped, which blocks sandbox
/// cleanup; removal of the runtime tmp root is therefore the CWD-handle proof
/// on Windows. On Unix, directory removal succeeds even while a CWD is held, so
/// the unit test in `process.rs` also probes the child PID directly.
#[cfg(any(unix, windows))]
#[tokio::test]
async fn runtime_tmp_removed_when_an_executable_step_times_out() {
    let _env_lock = crate::rpc_env_lock().await;
    let _timeout = crate::EnvVarGuard::set("MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS", "1");

    let (test, runtime_tmp) = TestConductor::with_runtime_tmp();
    #[cfg(unix)]
    let command = vec!["sh".into(), "-c".into(), "sleep 30".into()];
    #[cfg(windows)]
    let command = {
        let Ok(system_root) = std::env::var("SystemRoot") else {
            panic!("SystemRoot env var must be set on Windows");
        };
        let ping = std::path::PathBuf::from(system_root).join("System32").join("ping.exe");
        vec![ping.to_string_lossy().into_owned(), "-n".into(), "30".into(), "127.0.0.1".into()]
    };
    let sleeper = mediapm_conductor::ToolSpec {
        version: mediapm_utils::value::Resolved::Explicit(None),
        kind: mediapm_conductor::ToolKindSpec::Executable {
            command,
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: "sleeper@v1".into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(mediapm_conductor::ToolRuntime::default()),
    };
    test.write_config(doc_with_workflows(
        BTreeMap::from([("sleeper@v1".into(), sleeper)]),
        vec![workflow_with_steps("default", vec![bare_step("s1", "sleeper@v1", &[])])],
    ));

    let outcome = test.conductor().run_workflow("default", RunWorkflowOptions::default()).await;
    let timeout_seen = match &outcome {
        Ok(summary) => summary
            .failed_step_details
            .iter()
            .any(|detail| detail.failure.to_string().contains("timed out")),
        Err(error) => error.to_string().contains("timed out"),
    };
    assert!(timeout_seen, "the sleeping step must hit the watchdog timeout: {outcome:?}");

    assert!(
        !runtime_tmp.exists(),
        "runtime tmp root removed after a timed-out executable step: {}",
        runtime_tmp.display()
    );
    test.shutdown().await;
}

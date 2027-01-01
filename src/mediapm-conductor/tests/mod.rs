//! Integration test harness for `mediapm-conductor`.
//!
//! `int` covers contract-focused integration behavior, `e2e` contains
//! multi-step workflows.

// The integration suites dispatch to the `flaky@v1` and `slow@v1` test
// doubles, which exist only under `test-builtins`. The `[[test]]` target
// requires that feature so `--all-targets` checks and default test runs do
// not compile a partial suite. Use `cargo test-pkg mediapm-conductor`.

use std::collections::BTreeMap;
#[cfg(feature = "cli")]
use std::process::Command;

use mediapm_cas::InMemoryCas;
use mediapm_conductor::{
    Conductor, NickelDocument, RuntimeStoragePaths, ToolKindSpec, ToolRuntime, ToolSpec,
    WorkflowSpec, WorkflowStepSpec, config::versions::encode_document,
    instance_key_secret::ResolvedSecretMode,
};

mod e2e;
mod int;

// ---------------------------------------------------------------------------
// Shared harness helpers
// ---------------------------------------------------------------------------

/// What one run of the built binary produced.
///
/// `cli`-gated: the `CARGO_BIN_EXE_mediapm-conductor` macro below only exists
/// when Cargo builds the binary, which `required-features = ["cli"]` makes a
/// feature of its own.
#[cfg(feature = "cli")]
struct BinaryRun {
    /// Whether the process exited with a success status.
    success: bool,
    /// The process exit code, or `None` when it was killed by a signal.
    code: Option<i32>,
    /// Everything the process wrote to standard output.
    stdout: String,
    /// Everything the process wrote to standard error.
    stderr: String,
}

/// Runs the built conductor binary with `args` and captures its result.
///
/// The binary is located through Cargo's `CARGO_BIN_EXE_mediapm-conductor`,
/// which Cargo sets for integration tests of the package that declares the
/// binary, so no target-directory path is guessed. A missing binary is a
/// build-configuration failure, and `.expect` reports it as one.
#[cfg(feature = "cli")]
fn run_binary(args: &[&str]) -> BinaryRun {
    run_binary_with_env(args, &[])
}

/// Runs the built conductor binary with extra environment entries.
///
/// A test that has to control what a passthrough child resolves (the `cas`
/// passthrough searches `PATH`) sets it here rather than mutating this
/// process's environment, which sibling tests share.
#[cfg(feature = "cli")]
fn run_binary_with_env(args: &[&str], envs: &[(&str, &std::ffi::OsStr)]) -> BinaryRun {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mediapm-conductor"));
    command.args(args);
    for (name, value) in envs {
        command.env(name, value);
    }
    let output = command.output().expect("spawn the conductor binary");
    BinaryRun {
        success: output.status.success(),
        code: output.status.code(),
        stdout: String::from_utf8(output.stdout).expect("conductor stdout is utf-8"),
        stderr: String::from_utf8(output.stderr).expect("conductor stderr is utf-8"),
    }
}

/// Creates an echo@v1 `ToolSpec`.
fn echo_tool(name: &str) -> ToolSpec {
    ToolSpec {
        version: mediapm_utils::value::Resolved::Explicit(None),
        kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
        name: name.into(),
        inputs: mediapm_utils::value::Resolved::defaulted(BTreeMap::new()),
        default_inputs: mediapm_utils::value::Resolved::defaulted(BTreeMap::new()),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime::default()),
    }
}

/// Creates a single echo `WorkflowStepSpec` (`id: "s1"`).
fn echo_step(tool_id: &str, text: &str) -> WorkflowStepSpec {
    WorkflowStepSpec {
        id: "s1".into(),
        tool: tool_id.into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
            "text".into(),
            mediapm_conductor::InputBinding::from(text.to_string()),
        )])),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(Some(
            mediapm_conductor::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
            },
        )),
        depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
    }
}

/// Creates a flaky@v1 `ToolSpec` (test-only builtin that fails its first N
/// invocations then succeeds).
#[cfg(any(test, feature = "progress"))]
fn flaky_tool(name: &str) -> ToolSpec {
    ToolSpec {
        version: mediapm_utils::value::Resolved::Explicit(None),
        kind: ToolKindSpec::Builtin { builtin_id: "flaky@v1".to_string() },
        name: name.into(),
        inputs: mediapm_utils::value::Resolved::defaulted(BTreeMap::new()),
        default_inputs: mediapm_utils::value::Resolved::defaulted(BTreeMap::new()),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime::default()),
    }
}

/// Creates an input-less `WorkflowStepSpec` with explicit dependencies.
fn bare_step(id: &str, tool: &str, depends_on: &[&str]) -> WorkflowStepSpec {
    WorkflowStepSpec {
        id: id.into(),
        tool: tool.into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(Some(
            mediapm_conductor::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
            },
        )),
        depends_on: mediapm_utils::value::Resolved::Explicit(
            depends_on.iter().map(ToString::to_string).collect(),
        ),
    }
}

/// Creates a `WorkflowSpec` from raw steps.
fn workflow_with_steps(name: &str, steps: Vec<WorkflowStepSpec>) -> WorkflowSpec {
    WorkflowSpec {
        name: name.into(),
        display_name: mediapm_utils::value::Resolved::Explicit(None),
        description: mediapm_utils::value::Resolved::Explicit(None),
        steps: mediapm_utils::value::Resolved::Explicit(steps),
    }
}

/// Creates a single-step echo `WorkflowSpec`.
fn echo_workflow(name: &str, tool_id: &str, text: &str) -> WorkflowSpec {
    workflow_with_steps(name, vec![echo_step(tool_id, text)])
}

/// Creates a `NickelDocument` with the given tools and workflows.
fn doc_with_workflows(
    tools: BTreeMap<String, ToolSpec>,
    workflows: Vec<WorkflowSpec>,
) -> NickelDocument {
    NickelDocument {
        tools: mediapm_utils::value::Resolved::Explicit(tools),
        workflows: mediapm_utils::value::Resolved::Explicit(workflows),
        ..NickelDocument::default()
    }
}

/// Creates a `NickelDocument` with one echo tool and one workflow.
fn single_echo_doc(tool_id: &str, workflow_name: &str) -> NickelDocument {
    doc_with_workflows(
        BTreeMap::from([(tool_id.into(), echo_tool(tool_id))]),
        vec![echo_workflow(workflow_name, tool_id, workflow_name)],
    )
}

/// Creates a `NickelDocument` with two echo tools and two workflows
/// (distinct `tool_id` keys for independent cache entries).
fn dual_echo_doc() -> NickelDocument {
    doc_with_workflows(
        BTreeMap::from([
            ("echo-v1@v1".into(), echo_tool("echo-v1@v1")),
            ("echo-v2@v1".into(), echo_tool("echo-v2@v1")),
        ]),
        vec![
            echo_workflow("default", "echo-v1@v1", "default"),
            echo_workflow("updated", "echo-v2@v1", "updated"),
        ],
    )
}

/// Writes `doc` as the conductor config at `dir/conductor.ncl`.
fn write_conductor_config(dir: &std::path::Path, doc: NickelDocument) {
    std::fs::write(dir.join("conductor.ncl"), encode_document(doc).expect("encode"))
        .expect("write config");
}

/// A test fixture that owns a tempdir + `InMemoryCas` + `Conductor`.
///
/// The tempdir is cleaned up on drop, and the field order is load-bearing:
/// `Conductor::drop` only requests an actor stop, so an actor still inside
/// `create_sandbox` can recreate `{dir}/tmp` after the directory is gone.
/// Declaring the conductor first makes the owner drop first. Prefer
/// [`Self::shutdown`]; this ordering is the backstop for a test that drops the
/// fixture on a panic path.
struct TestConductor {
    conductor: Conductor<InMemoryCas>,
    dir: mediapm_utils::temp::ManagedTempDir,
}

impl TestConductor {
    fn new() -> Self {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(dir.path()),
            InMemoryCas::new(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        Self { conductor, dir }
    }

    /// Builds a conductor whose config document is pinned to
    /// `dir/conductor.ncl`.
    ///
    /// Pinning keeps a fixture off discovery, which checks
    /// `conductor_dir.parent()/conductor.ncl` before scanning `conductor_dir`:
    /// a `conductor.ncl` above the tempdir would otherwise silently redirect
    /// the run. mediapm wires its documents the same way.
    fn with_pinned_config() -> Self {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let mut paths = RuntimeStoragePaths::new(dir.path());
        paths.config_doc_paths =
            vec![mediapm_conductor::ConfigSource::user(dir.path().join("conductor.ncl"))];
        let conductor =
            Conductor::new(paths, InMemoryCas::new(), ResolvedSecretMode::Unkeyed, None);
        Self { conductor, dir }
    }

    /// Builds a conductor whose runtime tmp root is the stable
    /// `mediapm-runtime-{16hex}` path for its own tempdir (mirrors the
    /// mediapm app layer wiring in `paths.rs`), returning the runtime tmp
    /// root path for lifecycle assertions.
    fn with_runtime_tmp() -> (Self, std::path::PathBuf) {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let runtime_tmp = mediapm_utils::temp::runtime_dir_for_workspace(dir.path());
        let mut paths = RuntimeStoragePaths::new(dir.path());
        paths.conductor_tmp_dir.clone_from(&runtime_tmp);
        let conductor =
            Conductor::new(paths, InMemoryCas::new(), ResolvedSecretMode::Unkeyed, None);
        (Self { conductor, dir }, runtime_tmp)
    }

    fn path(&self) -> &std::path::Path {
        self.dir.path()
    }

    /// The runtime tmp root this fixture's conductor owns.
    ///
    /// The step worker sandboxes live under it, so a child left running is
    /// what keeps it from being removed on Windows.
    fn runtime_tmp_root(&self) -> std::path::PathBuf {
        self.conductor.storage_paths().conductor_tmp_dir.clone()
    }

    /// Stops the conductor and waits for its background pass to finish.
    ///
    /// A fixture owns the directory its conductor writes into, so it must
    /// quiesce that conductor before the directory goes: dropping a
    /// [`mediapm_cas::BackgroundMaintenanceGuard`] only requests the abort, and
    /// the pass that is already running would otherwise reach the state file
    /// after the directory has been removed. Consuming `self` keeps the two
    /// facts in order — a fixture cannot be read after it has been stopped.
    async fn shutdown(self) {
        self.conductor.shutdown().await.expect("conductor shutdown");
    }

    /// Stops the conductor when the test has already broken its actor client,
    /// then proves the fixture left nothing behind.
    ///
    /// [`Conductor::shutdown`] stops the background pass first and
    /// unconditionally, then asks the actor client to stop. A test that shrinks
    /// the RPC budget to make a run time out has already broken that second
    /// half, so its error says nothing about the fixture — but only that error
    /// is tolerated here, because the pass is what writes into the directory
    /// the fixture owns and any other failure is still a fixture problem.
    ///
    /// The removal assertions are the point: a step child the abandoned run
    /// left running holds its sandbox as its working directory, and on Windows
    /// that keeps both the runtime tmp root and the fixture root from being
    /// removed, leaving a `mediapm-output-*` behind. Dropping the fixture here,
    /// inside the test, is what turns the silent best-effort removal into a
    /// failure.
    async fn shutdown_broken_client(self) {
        // Bound in this order so the pattern's reverse drop order still drops
        // the conductor before the directory it writes into, as the struct's
        // field order does.
        let Self { dir, conductor } = self;
        if let Err(error) = conductor.shutdown().await {
            assert!(
                error.to_string().contains("RPC timeout"),
                "only the client's own timed-out shutdown is expected here: {error}",
            );
        }
        assert!(
            !conductor.storage_paths().conductor_tmp_dir.exists(),
            "the runtime tmp root must be gone once shutdown returns",
        );
        drop(conductor);
        let root = dir.path().to_path_buf();
        drop(dir);
        assert!(!root.exists(), "the fixture root must be removable: {}", root.display());
    }

    fn conductor(&self) -> &Conductor<InMemoryCas> {
        &self.conductor
    }

    /// Write a `NickelDocument` as the config for this conductor.
    fn write_config(&self, doc: NickelDocument) {
        write_conductor_config(self.dir.path(), doc);
    }
}

/// Serializes tests that mutate a process-wide environment knob.
///
/// `MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS` has exactly one production read: the
/// lazily-initialised `ConductorActorClient` captures it once on first client
/// use (any `run_workflow` / `get_runtime_diagnostics` call). The coordinator
/// reads it no more — the `ExecuteStep` dispatch carries no transport timeout.
/// Tests that mutate the knob between client construction and that first RPC
/// must serialize against each other so a concurrent run cannot capture the
/// mutated value at capture time. (A `tokio::sync::Mutex` has no poisoning, so
/// a failing test cannot cascade here.)
///
/// `MEDIAPM_SOURCE_FETCH_CONCURRENCY` is the other knob under this lock: the
/// tool-source fetch pipeline reads it once per fetch, and the progress test
/// pins it to one so its snapshots are the pipeline's schedule rather than a
/// race. Holding the lock covers that `set_var` too.
///
/// Tests that once asserted a knob was absent now take this lock and control
/// their own variables, so a developer shell's exported
/// `MEDIAPM_STUB_MANIFEST` or `MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS` does not
/// decide their result. A shell's knob can still affect tests that do not take
/// the lock or do not control a variable they read, and nextest is the exact
/// runner.
///
/// Sibling workflow tests read the knob at client init *without* this lock, so
/// `cargo test` threads mode is best-effort for these tests. The lock is a
/// `tokio::sync::Mutex` because the mutation window spans `.await` points
/// (client init and the workflow calls), which a `std::sync::MutexGuard`
/// cannot cover (`clippy::await_holding_lock`, and it is not `Send`).
///
/// Note: the lib-side constant is `orchestration::config::ENV_RPC_TIMEOUT_SECONDS`,
/// which is not visible from this integration-test crate; the literal here
/// must stay in sync with it.
//
// `int::step_rpc_layering` and `int::provider_pipeline` are this module's
// consumers, and both compile on every platform, so these items must be too; a
// gate here would leave them with an unresolved import wherever the gate
// applied.
pub(crate) async fn rpc_env_lock() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

/// RAII guard for one process-wide environment knob: applies one mutation and
/// restores the prior state (value or absence) on drop, so a panicking test
/// cannot leak the mutation into sibling tests.
///
/// Hold [`rpc_env_lock`] for the guard's whole lifetime — `set_var` is not
/// thread-safe and sibling tests read these variables.
pub(crate) struct EnvVarGuard {
    /// Name of the variable this guard mutated.
    name: &'static str,
    /// Value the variable held before the guard mutated it, if any.
    previous: Option<String>,
}

impl EnvVarGuard {
    /// Sets `name` to `value` for the guard's lifetime.
    ///
    /// # Safety
    ///
    /// Caller must hold [`rpc_env_lock`].
    pub(crate) fn set(name: &'static str, value: &str) -> Self {
        let previous = std::env::var(name).ok();
        // SAFETY: caller holds rpc_env_lock; see struct docs.
        unsafe { std::env::set_var(name, value) };
        Self { name, previous }
    }

    /// Removes `name` for the guard's lifetime.
    ///
    /// # Safety
    ///
    /// Caller must hold [`rpc_env_lock`].
    pub(crate) fn unset(name: &'static str) -> Self {
        let previous = std::env::var(name).ok();
        // SAFETY: caller holds rpc_env_lock; see struct docs.
        unsafe { std::env::remove_var(name) };
        Self { name, previous }
    }

    /// Removes `MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS` for the guard's lifetime
    /// (the lib falls back to its default budget while unset).
    ///
    /// # Safety
    ///
    /// Caller must hold [`rpc_env_lock`].
    pub(crate) fn remove() -> Self {
        Self::unset("MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS")
    }

    /// Sets `MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS` to `seconds` for the
    /// guard's lifetime.
    ///
    /// # Safety
    ///
    /// Caller must hold [`rpc_env_lock`].
    pub(crate) fn set_seconds(seconds: &str) -> Self {
        Self::set("MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS", seconds)
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        // SAFETY: caller holds rpc_env_lock for the guard's lifetime; see struct docs.
        unsafe {
            match &self.previous {
                Some(value) => std::env::set_var(self.name, value),
                None => std::env::remove_var(self.name),
            }
        }
    }
}

/// The [`EnvVarGuard`] spelling the transport tests use for
/// `MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS`.
// Compiled on every platform, like its consumers; see [`rpc_env_lock`].
pub(crate) type RpcEnvGuard = EnvVarGuard;

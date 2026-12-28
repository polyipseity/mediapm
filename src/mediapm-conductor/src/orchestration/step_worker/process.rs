//! External process execution and builtin tool dispatching.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::time::Instant;

use mediapm_cas::{CasApi, Hash};
use tokio::process::{Child, Command};
use tokio::time::timeout;

use super::{
    DeadlineRace, EXECUTABLE_TIMEOUT_ENV_VAR, StepCancellation, executable_timeout, race_deadline,
};
use crate::error::ConductorError;
use crate::tools::{HostBuiltinRequest, HostBuiltins};

/// Test-only builtin that fails its first `failures` invocations (keyed by
/// `key`) then succeeds. Used to exercise retry-to-success paths.
#[cfg(any(test, feature = "test-builtins"))]
const FLAKY_BUILTIN_ID: &str = "flaky@v1";

/// Test-only builtin that records `start`/`finish` events to a log file and
/// optionally holds until the log contains an awaited line. Used by the
/// ready-queue scheduler tests to observe dispatch order as schedule facts
/// rather than timing guesses.
#[cfg(any(test, feature = "test-builtins"))]
const SLOW_BUILTIN_ID: &str = "slow@v1";

/// Poll interval while a `slow@v1` invocation holds for an awaited line.
#[cfg(any(test, feature = "test-builtins"))]
const SLOW_HOLD_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);

/// Fallback cap (milliseconds) on a `slow@v1` hold when the step declares
/// no `hold_timeout_ms` input. Bounds the wait so a run whose schedule never
/// produces the awaited line fails instead of hanging.
#[cfg(any(test, feature = "test-builtins"))]
const SLOW_HOLD_TIMEOUT_DEFAULT_MS: u64 = 5_000;

/// Per-key attempt counter for [`FLAKY_BUILTIN_ID`].
#[cfg(any(test, feature = "test-builtins"))]
static FLAKY_ATTEMPTS: std::sync::Mutex<std::collections::BTreeMap<String, usize>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Result of executing a tool process.
#[derive(Debug, Clone, Default)]
pub(super) struct ExecutionResult {
    /// Captured stdout bytes.
    pub(crate) stdout: Vec<u8>,
    /// Captured stderr bytes.
    pub(crate) stderr: Vec<u8>,
    /// Process exit code.
    ///
    /// `-1` is the sentinel for a child killed by a signal: the code is
    /// rendered from `status.code().unwrap_or(-1)`, so a signal death is
    /// distinguishable from a real exit status of 0..255.
    pub(crate) exit_code: i32,
}

/// Sets a tool's child environment to exactly the resolved whitelist.
///
/// The child starts from an empty environment: every ambient variable is
/// cleared before the resolved entries are applied. A name present in
/// `execution_env_vars` with a non-empty value is set on the child; an entry
/// whose value is empty means the name was declared but the host did not define
/// it, so it is left unset. Names absent from the map never reach the child.
///
/// `execution_env_vars` is the fully resolved map for the tool: platform and
/// tool inherited names read from the host, with the tool's own literal values
/// folded last so a literal stays authoritative. Clearing before applying keeps
/// that order intact at the spawn boundary.
///
/// The step worker's [`run_executable_process`] and the conductor passthrough
/// spawn sites route through this function so the whitelist contract cannot
/// diverge between them.
pub(crate) fn set_child_environment(
    cmd: &mut Command,
    execution_env_vars: &BTreeMap<String, String>,
) {
    cmd.env_clear();
    for (key, value) in execution_env_vars {
        if !value.is_empty() {
            cmd.env(key, value);
        }
    }
}

/// Kills a timed-out child and reaps it.
///
/// On Windows the job terminates the whole process tree; on other platforms the
/// child is killed directly. The child is always waited so its CWD handle is
/// released before sandbox cleanup.
async fn kill_and_reap_child(
    child: &mut Child,
    #[cfg(windows)] job: Option<&mediapm_winjob::ChildJob>,
) {
    #[cfg(windows)]
    if let Some(job) = job {
        let _ = job.terminate();
    } else {
        let _ = child.kill().await;
    }
    #[cfg(not(windows))]
    {
        let _ = child.kill().await;
    }
    let _ = child.wait().await;
}

/// Runs an executable process with the given inputs and env vars.
///
/// The child is spawned with piped stdout/stderr and `kill_on_drop`: on a
/// watchdog timeout the surrounding future is dropped, which terminates the
/// process, while the caller-owned capture buffers survive for diagnostics.
/// On Windows the child is placed in a job object so a timeout kills the whole
/// process tree, not only the direct child.
///
/// `cancellation` is the conductor's shutdown signal. A step abandoned by the
/// run-level RPC budget keeps running inside the actor, and this is the only
/// path that can reach its child: when the signal fires, the child (and its
/// tree on Windows) is killed and reaped here, before the caller removes the
/// sandbox the child holds as its working directory.
///
/// `deadline` is the run's own bound (see
/// [`RunWorkflowOptions::deadline`](crate::RunWorkflowOptions::deadline)). It
/// reaches the child the same way the shutdown signal does: on expiry the
/// child is killed and reaped before this returns, so a run that outlived its
/// budget leaves no process behind.
///
/// # Errors
///
/// Returns [`ConductorError::Io`] when the process cannot be spawned, a
/// captured stream cannot be read, or the child cannot be waited on,
/// [`ConductorError::Workflow`] when the watchdog times the process out,
/// cancellation is requested, the run deadline expired, or its exit code is
/// not in `success_codes`. A timeout error carries the captured output tails
/// (last 2048 bytes of each stream) so a killed step still reports what its
/// child wrote before the kill.
pub(super) async fn run_executable_process(
    command_parts: &[String],
    success_codes: &[i32],
    sandbox_dir: &Path,
    execution_env_vars: &BTreeMap<String, String>,
    cancellation: &StepCancellation,
    deadline: Option<Instant>,
) -> Result<ExecutionResult, ConductorError> {
    run_executable_process_with_progress_sink(
        command_parts,
        success_codes,
        sandbox_dir,
        execution_env_vars,
        cancellation,
        deadline,
        &mut default_progress_frame_sink,
    )
    .await
}

/// Runs an executable process and forwards stripped `::mediapm-progress:` frames
/// to `on_progress_frame`.
#[expect(
    clippy::too_many_lines,
    reason = "one process lifetime: spawn, pump both streams, and settle exit, timeout, cancel, or deadline in one place"
)]
pub(super) async fn run_executable_process_with_progress_sink(
    command_parts: &[String],
    success_codes: &[i32],
    sandbox_dir: &Path,
    execution_env_vars: &BTreeMap<String, String>,
    cancellation: &StepCancellation,
    deadline: Option<Instant>,
    on_progress_frame: &mut (dyn FnMut(&str) + Send),
) -> Result<ExecutionResult, ConductorError> {
    let timeout_duration = executable_timeout();

    let Some((command, args)) = command_parts.split_first() else {
        return Err(ConductorError::Workflow(
            "executable process called with empty command_parts".to_string(),
        ));
    };
    // A step dispatched after the cancellation would spawn a child nobody is
    // waiting for any more, so it is refused before the spawn rather than
    // killed right after it.
    if cancellation.is_cancelled() {
        return Err(cancelled_process_error(command, &[], &[]));
    }
    // Same for a run that already outlived its deadline: spawning and killing
    // would only cost a process lifetime.
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(ConductorError::RunDeadlineExceeded);
    }

    let command_path = Path::new(command);
    // A relative path with a separator is a path the step staged, not a name to
    // look up on PATH. On Windows, CreateProcess resolves such a path relative
    // to the parent process's current directory, so spawning it as-given would
    // ignore the child's `current_dir`; resolving it against the sandbox here
    // makes the spawn find the same file on every platform. A bare command name
    // stays a name so PATH lookup still applies.
    let spawn_command = if command_path.is_relative()
        && !command_path.has_root()
        && (command.contains('/') || command.contains('\\'))
    {
        sandbox_dir.join(command_path)
    } else {
        command_path.to_path_buf()
    };

    let mut cmd = Command::new(&spawn_command);
    cmd.args(args);
    cmd.current_dir(sandbox_dir);
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    cmd.kill_on_drop(true);

    // The whitelist is applied here, shared with the passthrough spawn
    // sites, so every step child starts from a cleared environment.
    set_child_environment(&mut cmd, execution_env_vars);

    let mut child = cmd
        .spawn()
        .map_err(|source| ConductorError::io("spawn executable process", command, source))?;

    #[cfg(windows)]
    let child_job = {
        let handle = child.raw_handle().ok_or_else(|| {
            ConductorError::io(
                "read child process handle for job assignment",
                command,
                std::io::Error::other("child process handle unavailable"),
            )
        })?;
        Some(mediapm_winjob::ChildJob::attach(handle).map_err(|source| {
            ConductorError::io("assign executable process to job object", command, source)
        })?)
    };

    // Buffers live outside the timed future: a timeout drops the future (and
    // with it the pipe handles), but bytes the child wrote before the kill
    // stay readable for the timeout error below.
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();

    let exit_code = match wait_for_child(
        &mut child,
        &mut stdout,
        &mut stderr,
        command,
        timeout_duration,
        cancellation,
        deadline,
        on_progress_frame,
    )
    .await
    {
        ChildWaitOutcome::Exited(status) => {
            let exit_code = status.code().unwrap_or(-1);
            if !status.success() {
                let stderr_str = String::from_utf8_lossy(&stderr);
                tracing::warn!("process exited with code {exit_code}: {stderr_str}");
            }
            exit_code
        }
        ChildWaitOutcome::Failed(error) => {
            // Drain or wait failed while the child may still be running. Kill and reap
            // before returning so the sandbox CWD handle is released on Windows.
            kill_and_reap_child(
                &mut child,
                #[cfg(windows)]
                child_job.as_ref(),
            )
            .await;
            return Err(error);
        }
        ChildWaitOutcome::TimedOut => {
            // The timed future was dropped, which dropped the pipe handles.
            // Kill and reap the child (and its tree on Windows) so its sandbox
            // CWD handle is released before the caller removes the sandbox
            // directory.
            kill_and_reap_child(
                &mut child,
                #[cfg(windows)]
                child_job.as_ref(),
            )
            .await;
            return Err(ConductorError::Workflow(format!(
                "executable process '{command}' timed out after {timeout_duration:?} \
                 ({EXECUTABLE_TIMEOUT_ENV_VAR}); stdout tail (last 2048 bytes): {}; \
                 stderr tail (last 2048 bytes): {}",
                output_tail(&stdout),
                output_tail(&stderr),
            )));
        }
        ChildWaitOutcome::Cancelled => {
            // The run this child belongs to was abandoned (its run-level RPC
            // budget expired) and the conductor is shutting down. Kill and
            // reap the child (and its tree on Windows) so it cannot hold the
            // sandbox as its working directory while the runtime tmp tree is
            // removed.
            kill_and_reap_child(
                &mut child,
                #[cfg(windows)]
                child_job.as_ref(),
            )
            .await;
            return Err(cancelled_process_error(command, &stdout, &stderr));
        }
        ChildWaitOutcome::Deadline => {
            // The run outlived the deadline its caller set. Kill and reap the
            // child (and its tree on Windows) for the same reason as a
            // cancellation: the sandbox is removed once the run drains. The
            // captured streams are logged because the typed error cannot carry
            // them, and they are the only evidence of what the child did
            // before the kill.
            kill_and_reap_child(
                &mut child,
                #[cfg(windows)]
                child_job.as_ref(),
            )
            .await;
            tracing::warn!(
                "executable process '{command}' was stopped by the workflow run deadline; \
                 stdout tail (last 2048 bytes): {}; stderr tail (last 2048 bytes): {}",
                output_tail(&stdout),
                output_tail(&stderr),
            );
            return Err(ConductorError::RunDeadlineExceeded);
        }
    };

    check_exit_code(command, success_codes, exit_code, &stderr)?;

    Ok(ExecutionResult { stdout, stderr, exit_code })
}

/// Fails the step when the child's exit code is not one it accepts.
///
/// An empty `success_codes` accepts any exit code.
fn check_exit_code(
    command: &str,
    success_codes: &[i32],
    exit_code: i32,
    stderr: &[u8],
) -> Result<(), ConductorError> {
    if success_codes.is_empty() || success_codes.contains(&exit_code) {
        return Ok(());
    }
    let stderr_str = String::from_utf8_lossy(stderr);
    Err(ConductorError::ProcessExited {
        command: command.to_owned(),
        exit_code,
        stderr: stderr_str.into_owned(),
    })
}

/// Why waiting for a step child ended, before cleanup and diagnostics.
enum ChildWaitOutcome {
    /// The child exited with this status.
    Exited(std::process::ExitStatus),
    /// Draining its output or waiting on it failed.
    Failed(ConductorError),
    /// The executable watchdog expired.
    TimedOut,
    /// Conductor shutdown cancelled the step.
    Cancelled,
    /// The run's deadline expired.
    Deadline,
}

/// Waits for `child` under the executable watchdog and the shutdown signal.
///
/// The captured buffers stay with the caller: the timed future is dropped on
/// timeout or cancellation (dropping the pipe handles), but bytes the child
/// wrote before the kill stay readable for the diagnostics.
#[expect(
    clippy::too_many_arguments,
    reason = "the wait observes one child plus the buffers, watchdog, cancellation, and deadline it settles against"
)]
async fn wait_for_child(
    child: &mut Child,
    stdout: &mut Vec<u8>,
    stderr: &mut Vec<u8>,
    command: &str,
    timeout_duration: std::time::Duration,
    cancellation: &StepCancellation,
    deadline: Option<Instant>,
    on_progress_frame: &mut (dyn FnMut(&str) + Send),
) -> ChildWaitOutcome {
    // A run with no deadline waits on a future that never resolves, so the
    // select below stays one shape whether or not a deadline was set.
    let deadline_wait = async {
        match deadline {
            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
            None => std::future::pending().await,
        }
    };
    // The select is what lets cancellation reach a running child: when the
    // signal wins, the timed future is dropped (with its pipe handles) and the
    // child is free to be killed and reaped by the caller. The deadline is
    // raced through `race_deadline`, so a child that finished in the same poll
    // as the deadline reports its exit instead of a timeout.
    let work = timeout(timeout_duration, async {
        drain_child_output(child, stdout, stderr, on_progress_frame).await?;
        child
            .wait()
            .await
            .map_err(|source| ConductorError::io("wait for child process", command, source))
    });
    let raced = race_deadline(work, deadline_wait);
    tokio::pin!(raced);
    let outcome = tokio::select! {
        biased;
        raced = &mut raced => match raced {
            DeadlineRace::Completed(outcome) => Some(outcome),
            DeadlineRace::Deadline => return ChildWaitOutcome::Deadline,
        },
        () = cancellation.cancelled() => None,
    };
    match outcome {
        Some(Ok(Ok(status))) => ChildWaitOutcome::Exited(status),
        Some(Ok(Err(error))) => ChildWaitOutcome::Failed(error),
        Some(Err(_elapsed)) => ChildWaitOutcome::TimedOut,
        None => ChildWaitOutcome::Cancelled,
    }
}

/// Renders the last 2048 bytes of one captured output stream for timeout
/// diagnostics; an empty buffer renders as `(empty)`.
fn output_tail(bytes: &[u8]) -> String {
    const TAIL_BYTES: usize = 2048;
    if bytes.is_empty() {
        return "(empty)".to_string();
    }
    String::from_utf8_lossy(&bytes[bytes.len() - TAIL_BYTES.min(bytes.len())..]).into_owned()
}

/// The failure a step reports when conductor shutdown stopped its child.
///
/// It carries the same output tails as the watchdog timeout, because both
/// paths kill the child and the captured streams are the only evidence of what
/// it did before the kill.
fn cancelled_process_error(command: &str, stdout: &[u8], stderr: &[u8]) -> ConductorError {
    ConductorError::Workflow(format!(
        "executable process '{command}' was cancelled by conductor shutdown; \
         stdout tail (last 2048 bytes): {}; stderr tail (last 2048 bytes): {}",
        output_tail(stdout),
        output_tail(stderr),
    ))
}

/// Default sink: forward each stripped progress frame to the conductor progress
/// tracing target.
fn default_progress_frame_sink(payload: &str) {
    tracing::debug!(
        target: "mediapm_conductor::progress",
        progress_frame = %payload,
        "forwarded mediapm progress frame from child stdout"
    );
}

/// Drains the child's stdout and stderr into caller-owned buffers.
///
/// The buffers live outside the timed future in [`run_executable_process`], so
/// bytes written before a timeout or drain error remain available to the
/// caller's diagnostic. [`run_executable_process`] awaits drain and exit inside
/// that timed future and owns kill-and-reap on timeout or error so the child's
/// CWD handle is released before sandbox cleanup on Windows.
///
/// Stripped `::mediapm-progress:` frames are forwarded to `on_progress_frame` so
/// they reach the conductor progress sink rather than being only counted.
async fn drain_child_output(
    child: &mut Child,
    stdout: &mut Vec<u8>,
    stderr: &mut Vec<u8>,
    on_progress_frame: &mut (dyn FnMut(&str) + Send),
) -> Result<(), ConductorError> {
    use tokio::io::AsyncReadExt;

    let mut out = child.stdout.take();
    let mut err = child.stderr.take();

    let drain_stdout =
        async {
            match out.as_mut() {
                Some(reader) => {
                    reader.read_to_end(stdout).await.map(|_| ()).map_err(|source| {
                        ConductorError::io("read child stdout", "stdout", source)
                    })?;
                    let filtered = strip_progress_frames(stdout, |payload| {
                        on_progress_frame(payload);
                    });
                    *stdout = filtered;
                    Ok(())
                }
                None => Ok(()),
            }
        };
    let drain_stderr = async {
        match err.as_mut() {
            Some(reader) => reader
                .read_to_end(stderr)
                .await
                .map(|_| ())
                .map_err(|source| ConductorError::io("read child stderr", "stderr", source)),
            None => Ok(()),
        }
    };
    tokio::try_join!(drain_stdout, drain_stderr)?;
    Ok(())
}

/// Strips `::mediapm-progress:` framed lines from captured stdout, routing
/// each frame payload to `on_frame`. Unrecognised lines pass through unchanged.
fn strip_progress_frames(stdout: &[u8], mut on_frame: impl FnMut(&str)) -> Vec<u8> {
    const PREFIX: &[u8] = mediapm_utils::progress::MEDIAPM_PROGRESS_PREFIX.as_bytes();
    if stdout.is_empty() || !stdout.windows(PREFIX.len()).any(|w| w == PREFIX) {
        return stdout.to_vec();
    }
    let mut out = Vec::with_capacity(stdout.len());
    let mut start = 0;
    while start < stdout.len() {
        let line_end = stdout[start..]
            .iter()
            .position(|&b| b == b'\n')
            .map_or(stdout.len(), |p| start + p + 1);
        let line_bytes = &stdout[start..line_end];
        let line_text =
            std::str::from_utf8(line_bytes).ok().map(|s| s.trim_end_matches(['\r', '\n']));
        match line_text.and_then(mediapm_utils::progress::parse_progress_frame) {
            Some(payload) => on_frame(payload),
            None => out.extend_from_slice(line_bytes),
        }
        start = line_end;
    }
    out
}

/// Runs a builtin tool.
///
/// The arms below are the builtins this build ships, and the
/// [`ALL_BUILTINS`](crate::tools::ALL_BUILTINS) registry names them: a match arm
/// and a registry entry are two halves of one dispatcher, and a build that
/// dropped either would advertise a builtin it cannot run. An id none of them
/// answers for falls through to `host_builtins`, where a program built on the
/// conductor registers its own runners; static arms first is what makes a host
/// runner unable to shadow a shipped builtin, and
/// [`HostBuiltins::new`](crate::tools::HostBuiltins::new) refuses that
/// registration for the same reason.
///
/// `cas` backs hash-valued builtin inputs (e.g. import `kind=cas_hash`);
/// impure builtins that ingest pre-existing content resolve their hashes
/// against the shared store rather than materializing sandbox copies. A host
/// runner sees the same store through
/// [`HostBuiltinCas`](crate::tools::HostBuiltinCas).
pub(super) async fn run_builtin<C: CasApi + Send + Sync>(
    cas: &C,
    tool_name: &str,
    args: &BTreeMap<String, String>,
    outermost_config_dir: &Path,
    sandbox_dir: &Path,
    host_builtins: &HostBuiltins,
) -> Result<ExecutionResult, ConductorError> {
    match tool_name {
        n if n == mediapm_conductor_builtin_echo::TOOL_BUILTIN_ID => {
            let result = mediapm_conductor_builtin_echo::execute(args, &BTreeMap::new())
                .map_err(|e| ConductorError::Workflow(format!("echo builtin failed: {e}")))?;
            // Serialize the StringMap to JSON stdout.
            let stdout = serde_json::to_vec(&result)
                .map_err(|e| ConductorError::Workflow(format!("echo serialization failed: {e}")))?;
            Ok(ExecutionResult { stdout, stderr: Vec::new(), exit_code: 0 })
        }
        n if n == mediapm_conductor_builtin_fs::TOOL_BUILTIN_ID => {
            mediapm_conductor_builtin_fs::execute_string_map(sandbox_dir, args, &BTreeMap::new())
                .map_err(|e| ConductorError::Workflow(format!("fs builtin failed: {e}")))?;
            // fs impure — success payload is the filesystem side effect.
            Ok(ExecutionResult { stdout: Vec::new(), stderr: Vec::new(), exit_code: 0 })
        }
        n if n == mediapm_conductor_builtin_import::TOOL_BUILTIN_ID => {
            run_import_builtin(cas, args, outermost_config_dir).await
        }
        n if n == mediapm_conductor_builtin_archive::TOOL_BUILTIN_ID => {
            let bytes = mediapm_conductor_builtin_archive::execute_content_map(
                args,
                &BTreeMap::<String, Vec<u8>>::new(),
            )
            .map_err(|e| ConductorError::Workflow(format!("archive builtin failed: {e}")))?;
            Ok(ExecutionResult { stdout: bytes, stderr: Vec::new(), exit_code: 0 })
        }
        n if n == mediapm_conductor_builtin_export::TOOL_BUILTIN_ID => {
            let result = mediapm_conductor_builtin_export::execute_string_map(
                outermost_config_dir,
                args,
                &BTreeMap::<String, Vec<u8>>::new(),
            )
            .map_err(|e| ConductorError::Workflow(format!("export builtin failed: {e}")))?;
            let stdout = serde_json::to_vec(&result).map_err(|e| {
                ConductorError::Workflow(format!("export serialization failed: {e}"))
            })?;
            Ok(ExecutionResult { stdout, stderr: Vec::new(), exit_code: 0 })
        }
        #[cfg(any(test, feature = "test-builtins"))]
        n if n == FLAKY_BUILTIN_ID => {
            let failures: usize = args.get("failures").and_then(|s| s.parse().ok()).unwrap_or(0);
            let key = args.get("key").cloned().unwrap_or_else(|| "default".to_string());
            let attempt = {
                let mut map = FLAKY_ATTEMPTS.lock().expect("flaky lock");
                let entry = map.entry(key).or_insert(0);
                *entry += 1;
                *entry
            };
            if attempt <= failures {
                return Err(ConductorError::Workflow(format!(
                    "flaky builtin failed on attempt {attempt} of {failures}"
                )));
            }
            let stdout = serde_json::to_vec(&mediapm_utils::StringMap::from([
                ("stdout".to_string(), "ok".to_string()),
                ("stderr".to_string(), String::new()),
            ]))
            .map_err(|e| ConductorError::Workflow(format!("flaky serialization failed: {e}")))?;
            Ok(ExecutionResult { stdout, stderr: Vec::new(), exit_code: 0 })
        }
        #[cfg(any(test, feature = "test-builtins"))]
        n if n == SLOW_BUILTIN_ID => run_slow_builtin(args).await,
        name => match host_builtins.get(name) {
            Some(runner) => {
                let output = runner
                    .run(HostBuiltinRequest { args, cas, outermost_config_dir, sandbox_dir })
                    .await?;
                Ok(ExecutionResult {
                    stdout: output.stdout,
                    stderr: output.stderr,
                    exit_code: output.exit_code,
                })
            }
            None => Err(ConductorError::Workflow(format!(
                "builtin tool '{name}' has no execute implementation"
            ))),
        },
    }
}

/// Runs the `import` builtin: it ingests a file, folder, fetch source or CAS
/// hash and returns the bytes, so a `cas_hash` input is resolved against the
/// run's store before the builtin's own argument validation runs.
///
/// The synchronous content-map execution runs on a blocking thread: a fetch
/// can block for a whole HTTP round trip (and on the per-host gate), and a
/// blocking call on a runtime worker could neither be cancelled by the step
/// deadline nor leave the worker free for other steps.
///
/// # Errors
///
/// Returns [`ConductorError::Workflow`] when the arguments or the resolved
/// content are rejected, forwards a CAS read failure the same way, and reports
/// a panicked blocking task as a workflow error.
async fn run_import_builtin<C: CasApi + Send + Sync>(
    cas: &C,
    args: &BTreeMap<String, String>,
    outermost_config_dir: &Path,
) -> Result<ExecutionResult, ConductorError> {
    let bytes = if args.get("kind").map(String::as_str) == Some("cas_hash") {
        // Resolve the CAS payload up front (the builtin resolver is
        // synchronous), then hand the fetched bytes to the builtin so
        // its argument/format validation still runs.
        let hash_text = args.get("hash").ok_or_else(|| {
            ConductorError::Workflow("import kind='cas_hash' requires 'hash'".to_string())
        })?;
        let hash = hash_text.parse::<Hash>().map_err(|e| {
            ConductorError::Workflow(format!(
                "import kind='cas_hash' invalid hash '{hash_text}': {e}"
            ))
        })?;
        let content = cas
            .get(hash)
            .await
            .map_err(|e| {
                ConductorError::Workflow(format!("import kind='cas_hash' CAS read failed: {e}"))
            })?
            .to_vec();
        mediapm_conductor_builtin_import::execute_content_map_with_hash_resolver(
            outermost_config_dir,
            args,
            &BTreeMap::new(),
            |_hash_text| Ok(content.clone()),
        )
        .map_err(|e| ConductorError::Workflow(format!("import builtin failed: {e}")))?
    } else {
        // The builtin's content-map execution is synchronous, and a fetch
        // blocks on the network and the per-host gate. Offloading it keeps the
        // runtime worker free, so the step deadline can drop this future while
        // the blocking task finishes on its own thread.
        let import_root_dir = outermost_config_dir.to_path_buf();
        let args = args.clone();
        tokio::task::spawn_blocking(move || {
            mediapm_conductor_builtin_import::execute_content_map(
                &import_root_dir,
                &args,
                &BTreeMap::new(),
            )
        })
        .await
        .map_err(|join_error| {
            ConductorError::Workflow(format!("import builtin task failed: {join_error}"))
        })?
        .map_err(|e| ConductorError::Workflow(format!("import builtin failed: {e}")))?
    };
    Ok(ExecutionResult { stdout: bytes, stderr: Vec::new(), exit_code: 0 })
}

/// Runs the `slow@v1` test builtin: appends `start <label>` to the log file
/// named by the `log` argument, optionally waits until the log contains the
/// `hold_until` line, then appends `finish <label>`.
///
/// The hold is what lets scheduler tests assert cross-branch ordering
/// deterministically: a held step can only finish after the awaited line was
/// appended, so "the held step finished after X started" is a schedule fact,
/// not a wall-clock race. The wait is bounded by `hold_timeout_ms` (default
/// [`SLOW_HOLD_TIMEOUT_DEFAULT_MS`]) so a schedule that never produces the
/// line fails the step instead of deadlocking the run.
///
/// # Errors
///
/// Returns [`ConductorError::Workflow`] when `log` or `label` is missing or
/// empty, when the log file cannot be opened or written, or when the hold
/// times out waiting for the awaited line.
#[cfg(any(test, feature = "test-builtins"))]
async fn run_slow_builtin(
    args: &BTreeMap<String, String>,
) -> Result<ExecutionResult, ConductorError> {
    use std::io::Write as _;

    let log_path = args.get("log").filter(|path| !path.is_empty()).ok_or_else(|| {
        ConductorError::Workflow("slow builtin requires a non-empty 'log' path".to_string())
    })?;
    let label = args.get("label").filter(|label| !label.is_empty()).ok_or_else(|| {
        ConductorError::Workflow("slow builtin requires a non-empty 'label'".to_string())
    })?;
    let mut log =
        std::fs::OpenOptions::new().create(true).append(true).open(log_path).map_err(|e| {
            ConductorError::Workflow(format!("slow builtin could not open log '{log_path}': {e}"))
        })?;

    writeln!(log, "start {label}").map_err(|e| {
        ConductorError::Workflow(format!("slow builtin could not write to log '{log_path}': {e}"))
    })?;

    if let Some(hold_until) = args.get("hold_until").filter(|line| !line.is_empty()) {
        let timeout_ms: u64 = args
            .get("hold_timeout_ms")
            .and_then(|value| value.parse().ok())
            .unwrap_or(SLOW_HOLD_TIMEOUT_DEFAULT_MS);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
        loop {
            // A transient read error or a line still being appended just
            // defers to the next poll; the deadline below is the failure
            // authority, so nothing is masked here.
            if let Ok(contents) = std::fs::read_to_string(log_path)
                && contents.lines().any(|line| line == hold_until)
            {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ConductorError::Workflow(format!(
                    "slow builtin '{label}' timed out after {timeout_ms}ms waiting for \
                     '{hold_until}' in '{log_path}'"
                )));
            }
            tokio::time::sleep(SLOW_HOLD_POLL_INTERVAL).await;
        }
    }

    writeln!(log, "finish {label}").map_err(|e| {
        ConductorError::Workflow(format!("slow builtin could not write to log '{log_path}': {e}"))
    })?;
    Ok(ExecutionResult::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::step_worker::EXECUTABLE_TIMEOUT_ENV_VAR;

    /// Every builtin this build ships answers its own id from a static arm.
    ///
    /// The arms inside [`run_builtin`] and the
    /// [`ALL_BUILTINS`](crate::tools::ALL_BUILTINS) entries are two halves of one
    /// dispatcher, and nothing else ties them together: an argv or argument
    /// failure is fine here, because what is asserted is only that each entry has
    /// an arm to fail in rather than falling through to the registry fallback —
    /// a build that advertised a builtin it cannot run would answer with `has no
    /// execute implementation`. The empty registry is what makes that fallback
    /// answer nothing, so a missing arm cannot be mistaken for a host runner.
    #[tokio::test]
    async fn every_production_builtin_has_a_static_arm() {
        let cas = mediapm_cas::InMemoryCas::default();
        let config_dir = mediapm_utils::temp::output_dir().expect("config dir");
        let sandbox = mediapm_utils::temp::output_dir().expect("sandbox dir");
        let no_args = BTreeMap::new();

        for entry in crate::tools::production_builtins() {
            let error = match run_builtin(
                &cas,
                entry.builtin_id,
                &no_args,
                config_dir.path(),
                sandbox.path(),
                &HostBuiltins::default(),
            )
            .await
            {
                Ok(_) => continue,
                Err(error) => error.to_string(),
            };
            assert!(
                !error.contains("has no execute implementation"),
                "{} is in ALL_BUILTINS but has no static arm: {error}",
                entry.builtin_id,
            );
        }
    }

    /// A blocked import fetch is cancellable: the synchronous fetch runs on a
    /// blocking thread, so the step deadline can drop its future while the
    /// request is still waiting for the server to answer.
    ///
    /// The server accepts the request and holds it past the deadline, then
    /// answers, so the offloaded fetch finishes instead of outliving the test
    /// runtime.
    #[cfg(feature = "fetch")]
    #[tokio::test]
    async fn the_import_builtin_is_cancellable_while_a_fetch_blocks() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stalled server");
        let address = listener.local_addr().expect("stalled server address");
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut request = [0u8; 1024];
                let _ = stream.read(&mut request);
                std::thread::sleep(std::time::Duration::from_millis(300));
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
        });

        let cas = mediapm_cas::InMemoryCas::default();
        let config_dir = mediapm_utils::temp::output_dir().expect("config dir");
        let sandbox = mediapm_utils::temp::output_dir().expect("sandbox dir");
        let args = BTreeMap::from([
            ("kind".to_string(), "fetch".to_string()),
            ("url".to_string(), format!("http://{address}/stalled")),
            ("expected_hash".to_string(), format!("blake3:{}", "0".repeat(64))),
        ]);

        let outcome = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            run_builtin(
                &cas,
                mediapm_conductor_builtin_import::TOOL_BUILTIN_ID,
                &args,
                config_dir.path(),
                sandbox.path(),
                &HostBuiltins::default(),
            ),
        )
        .await;

        assert!(outcome.is_err(), "the deadline must cancel a blocked import fetch");
    }

    /// RAII guard that overrides [`EXECUTABLE_TIMEOUT_ENV_VAR`] for one test
    /// and restores the prior value (or removes the variable) on drop, so a
    /// panicking assertion cannot leak the override into sibling tests.
    ///
    /// Every guard user holds `EXECUTABLE_TIMEOUT_ENV_LOCK` for the whole
    /// override window — see that lock's docs for the race this closes.
    ///
    /// Compiled only where a user exists. `executable_timeout_reaps_child_before_removing_sandbox_cwd`
    /// runs on Unix and Windows; the output-tail timeout tests are unix-only.
    /// Any other target has no user, so the guard is compiled out.
    #[cfg(any(unix, windows))]
    struct ExecutableTimeoutOverride(Option<String>);

    #[cfg(any(unix, windows))]
    impl ExecutableTimeoutOverride {
        /// Sets the executable-timeout env override to `secs` for this guard's lifetime.
        fn set(secs: u64) -> Self {
            let prior = std::env::var(EXECUTABLE_TIMEOUT_ENV_VAR).ok();
            // Safety: env mutation is process-global; EXECUTABLE_TIMEOUT_ENV_LOCK
            // is held for the override window, and the guard restores the
            // prior value on drop before the lock is released.
            unsafe { std::env::set_var(EXECUTABLE_TIMEOUT_ENV_VAR, secs.to_string()) };
            Self(prior)
        }
    }

    #[cfg(any(unix, windows))]
    impl Drop for ExecutableTimeoutOverride {
        fn drop(&mut self) {
            // Safety: mirrors `set`; restores the pre-test env state.
            unsafe {
                match &self.0 {
                    Some(value) => std::env::set_var(EXECUTABLE_TIMEOUT_ENV_VAR, value),
                    None => std::env::remove_var(EXECUTABLE_TIMEOUT_ENV_VAR),
                }
            }
        }
    }

    /// Protects the guarantee that a watchdog-killed executable keeps its
    /// captured stdout/stderr: the error message must carry both output
    /// tails, because that message is the only evidence surviving the kill
    /// (the demo's stalled media-tagger step lost everything written by the
    /// child when the timeout dropped the buffers).
    #[cfg(unix)]
    #[tokio::test]
    async fn executable_timeout_error_carries_captured_output_tails() {
        let _lock = super::super::EXECUTABLE_TIMEOUT_ENV_LOCK.lock().await;
        let _timeout_override = ExecutableTimeoutOverride::set(1);
        let sandbox_dir = std::env::current_dir().expect("current dir");
        let command: Vec<String> =
            ["sh", "-c", "echo marker-stdout; echo marker-stderr >&2; sleep 30"]
                .iter()
                .map(|part| (*part).to_string())
                .collect();

        let error = run_executable_process(
            &command,
            &[],
            &sandbox_dir,
            &BTreeMap::<String, String>::new(),
            &StepCancellation::new(),
            None,
        )
        .await
        .expect_err("watchdog timeout must fail the step");

        let message = error.to_string();
        assert!(message.contains("timed out"), "timeout wording missing: {message}");
        assert!(
            message.contains("MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS"),
            "timeout error must name the knob: {message}"
        );
        assert!(message.contains("marker-stdout"), "stdout tail missing: {message}");
        assert!(message.contains("marker-stderr"), "stderr tail missing: {message}");
    }

    /// Proves the concurrent stream drain cannot be wedged by a chatty child.
    ///
    /// The child floods stderr with ~300KB (20000 lines) before sleeping, so
    /// a sequential stdout-then-stderr drain would block on the full stderr
    /// pipe while stdout never reaches EOF — wedging the step until the
    /// watchdog fires with no progress. With the concurrent drain, the flood
    /// is consumed as it is written, and the watchdog's error carries the
    /// last 2048 bytes of it (truncated) plus an empty stdout tail.
    #[cfg(unix)]
    #[tokio::test]
    async fn executable_timeout_stderr_flood_does_not_wedge_the_drain() {
        let _lock = super::super::EXECUTABLE_TIMEOUT_ENV_LOCK.lock().await;
        let _timeout_override = ExecutableTimeoutOverride::set(1);
        let sandbox_dir = std::env::current_dir().expect("current dir");
        let command: Vec<String> = [
            "sh",
            "-c",
            "i=0; while [ $i -lt 20000 ]; do echo stderr-line-$i >&2; i=$((i+1)); done; sleep 30",
        ]
        .iter()
        .map(|part| (*part).to_string())
        .collect();

        let error = run_executable_process(
            &command,
            &[],
            &sandbox_dir,
            &BTreeMap::<String, String>::new(),
            &StepCancellation::new(),
            None,
        )
        .await
        .expect_err("watchdog timeout must fail the wedged-free step");

        let message = error.to_string();
        assert!(message.contains("timed out"), "timeout wording missing: {message}");
        assert!(
            message.contains("stdout tail (last 2048 bytes): (empty);"),
            "child wrote nothing to stdout: {message}"
        );
        // Everything after the stderr marker is the tail itself: assert it
        // exists, is capped near 2048 bytes, and holds the flood's end —
        // proof the drain consumed the stream rather than deadlocking.
        let tail = message
            .split_once("stderr tail (last 2048 bytes): ")
            .expect("stderr tail section present")
            .1;
        assert!(
            tail.len() <= 2048,
            "stderr tail must be capped near 2048 bytes, got {}: {message}",
            tail.len()
        );
        assert!(tail.contains("stderr-line-"), "stderr tail must carry the flood's end: {message}");
        assert!(
            !tail.contains("stderr-line-0\n"),
            "stderr tail must be truncated, not the whole flood: {message}"
        );
    }

    #[test]
    fn strip_progress_frames_routes_frames_and_preserves_other_lines() {
        let framed = mediapm_utils::progress::frame_progress_json(r#"{"kind":"tick"}"#);
        let input = format!("hello\n{framed}\nworld\n");
        let mut seen = Vec::new();
        let output =
            super::strip_progress_frames(input.as_bytes(), |payload| seen.push(payload.to_owned()));
        assert_eq!(seen, vec![r#"{"kind":"tick"}"#.to_string()]);
        assert_eq!(output, b"hello\nworld\n");
    }

    /// Progress frames stripped from a real child process must reach the sink,
    /// while normal stdout lines remain in the captured output unchanged.
    #[cfg(unix)]
    #[tokio::test]
    async fn run_executable_process_forwards_progress_frames_to_sink() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let framed = mediapm_utils::progress::frame_progress_json(r#"{"kind":"tick"}"#);
        let command = vec![
            "sh".to_string(),
            "-c".to_string(),
            "printf 'hello\\n'; printf '%s\\n' \"$1\"; printf 'world\\n'".to_string(),
            "sh".to_string(),
            framed,
        ];
        let mut seen: Vec<String> = Vec::new();
        let mut sink = |payload: &str| seen.push(payload.to_owned());
        let result = super::run_executable_process_with_progress_sink(
            &command,
            &[0],
            dir.path(),
            &BTreeMap::<String, String>::new(),
            &StepCancellation::new(),
            None,
            &mut sink,
        )
        .await
        .expect("run");
        assert_eq!(seen, vec![r#"{"kind":"tick"}"#.to_string()]);
        assert_eq!(result.stdout, b"hello\nworld\n");
        assert_eq!(result.exit_code, 0);
    }

    /// A timed-out child must be reaped before the timeout error is returned.
    ///
    /// The step worker sets the child's CWD to the sandbox directory. On
    /// Windows a killed process can keep that directory busy until it has fully
    /// exited, so sandbox cleanup fails and the runtime tmp root leaks. On
    /// Windows the removable-sandbox assertion below is the CWD-handle proof; on
    /// Unix removal succeeds even while a CWD is held, so the test also confirms
    /// the child process is gone.
    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn executable_timeout_reaps_child_before_removing_sandbox_cwd() {
        let _lock = super::super::EXECUTABLE_TIMEOUT_ENV_LOCK.lock().await;
        let _timeout_override = ExecutableTimeoutOverride::set(1);
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let sandbox = dir.path().join("sandbox");
        std::fs::create_dir_all(&sandbox).expect("create sandbox");
        #[cfg(unix)]
        let pid_file = dir.path().join("child.pid");

        #[cfg(unix)]
        let command: Vec<String> = vec![
            "sh".into(),
            "-c".into(),
            // Write the shell PID, then exec sleep so the timed-out process keeps
            // that PID (and the sandbox as its CWD) until it is reaped.
            "echo $$ > \"$1\"; exec sleep 30".into(),
            "_".into(),
            pid_file.display().to_string(),
        ];
        #[cfg(windows)]
        let command: Vec<String> = {
            let Ok(system_root) = std::env::var("SystemRoot") else {
                panic!("SystemRoot env var must be set on Windows");
            };
            let ping = std::path::PathBuf::from(system_root).join("System32").join("ping.exe");
            vec![ping.to_string_lossy().into_owned(), "-n".into(), "30".into(), "127.0.0.1".into()]
        };

        let error = run_executable_process(
            &command,
            &[],
            &sandbox,
            &BTreeMap::<String, String>::new(),
            &StepCancellation::new(),
            None,
        )
        .await
        .expect_err("watchdog timeout must fail the step");
        assert!(error.to_string().contains("timed out"), "timeout wording missing: {error}");

        // The sandbox was the child's CWD. On Windows, removal fails while a
        // terminated process still holds its CWD handle, so this proves reap.
        std::fs::remove_dir_all(&sandbox).expect("sandbox removable after timeout");

        // On Unix, directory removal succeeds even while a process still holds
        // the directory as CWD, so also confirm the child process is gone.
        #[cfg(unix)]
        {
            let pid =
                std::fs::read_to_string(&pid_file).expect("child wrote pid").trim().to_owned();
            let mut probe = tokio::process::Command::new("kill");
            super::set_child_environment(&mut probe, &BTreeMap::<String, String>::new());
            let status = probe
                .args(["-0", &pid])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .await
                .expect("probe child process");
            assert!(
                !status.success(),
                "timed-out child process {pid} must be reaped before return"
            );
        }
    }

    /// A cancelled child must be reaped before the cancellation error returns.
    ///
    /// Mirrors `executable_timeout_reaps_child_before_removing_sandbox_cwd` for
    /// the shutdown path: the sandbox is the child's CWD, so on Windows a
    /// removable sandbox proves the child no longer holds it, and on Unix the
    /// PID probe proves the process is gone. The cancel runs on a task, after
    /// the child is running, so the test exercises the kill path rather than
    /// the pre-spawn refusal.
    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn cancellation_reaps_child_before_removing_sandbox_cwd() {
        let _lock = super::super::EXECUTABLE_TIMEOUT_ENV_LOCK.lock().await;
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let sandbox = dir.path().join("sandbox");
        std::fs::create_dir_all(&sandbox).expect("create sandbox");
        #[cfg(unix)]
        let pid_file = dir.path().join("child.pid");

        #[cfg(unix)]
        let command: Vec<String> = vec![
            "sh".into(),
            "-c".into(),
            // Write the shell PID, then exec sleep so the cancelled process keeps
            // that PID (and the sandbox as its CWD) until it is reaped.
            "echo $$ > \"$1\"; exec sleep 30".into(),
            "_".into(),
            pid_file.display().to_string(),
        ];
        #[cfg(windows)]
        let command: Vec<String> = {
            let Ok(system_root) = std::env::var("SystemRoot") else {
                panic!("SystemRoot env var must be set on Windows");
            };
            let ping = std::path::PathBuf::from(system_root).join("System32").join("ping.exe");
            vec![ping.to_string_lossy().into_owned(), "-n".into(), "30".into(), "127.0.0.1".into()]
        };

        let cancellation = StepCancellation::new();
        let cancel_handle = cancellation.clone();
        #[cfg(unix)]
        let ready_file = pid_file.clone();
        let cancel_task = tokio::spawn(async move {
            // Wait until the child is running before cancelling.
            #[cfg(unix)]
            while !ready_file.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            #[cfg(windows)]
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            cancel_handle.cancel();
        });

        let error = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_executable_process(
                &command,
                &[],
                &sandbox,
                &BTreeMap::<String, String>::new(),
                &cancellation,
                None,
            ),
        )
        .await
        .expect("cancellation must stop the sleeping child")
        .expect_err("cancellation must fail the step");
        cancel_task.await.expect("cancel task");
        assert!(
            error.to_string().contains("cancelled by conductor shutdown"),
            "cancellation wording missing: {error}"
        );

        // The sandbox was the child's CWD. On Windows, removal fails while a
        // terminated process still holds its CWD handle, so this proves reap.
        std::fs::remove_dir_all(&sandbox).expect("sandbox removable after cancellation");

        // On Unix, directory removal succeeds even while a process still holds
        // the directory as CWD, so also confirm the child process is gone.
        #[cfg(unix)]
        {
            let pid =
                std::fs::read_to_string(&pid_file).expect("child wrote pid").trim().to_owned();
            let mut probe = tokio::process::Command::new("kill");
            super::set_child_environment(&mut probe, &BTreeMap::<String, String>::new());
            let status = probe
                .args(["-0", &pid])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .await
                .expect("probe child process");
            assert!(
                !status.success(),
                "cancelled child process {pid} must be reaped before return"
            );
        }
    }
}

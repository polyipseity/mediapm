//! The conductor binary's own entry point reaches its subcommands.
//!
//! The conductor has two entry points: [`mediapm_conductor::cli::run_from_args`]
//! takes an explicit argument vector, and `run_from_env` reads the process's
//! own. Only the first had coverage, and that gap is how `run_from_env` came to
//! drop the program name from the vector: clap reads position zero as the
//! program name, so a vector without it makes clap read the first real
//! argument as the program name and the second as the top-level subcommand.
//! Every subcommand a user typed was then swallowed, and the process printed
//! the root command's help instead.
//!
//! These tests spawn the built binary, because `run_from_env` reads
//! `std::env::args()`, which an in-process test cannot set. They are the only
//! coverage of the path a user actually takes.

use mediapm_conductor::{ConductorState, encode_state_json};
use mediapm_utils::Timestamp;

use crate::run_binary;

/// Seeds a conductor directory whose GC clock is a known value.
///
/// The clock is `now()` in a real sweep, which would make an exact-output test
/// impossible. Writing it directly keeps the assertion on the report the CLI
/// builds from persisted state rather than on the wall clock. Secrets are off so
/// the boot cannot publish a file beside this hand-written state.
fn conductor_dir_with_gc_epoch(epoch_nanos: u64) -> mediapm_utils::temp::ManagedTempDir {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let mut state = ConductorState::new_empty();
    state.conductor_gc_ran_at = Timestamp::from_unix_nanos(epoch_nanos);
    std::fs::write(dir.path().join("state.json"), encode_state_json(&state).expect("encode state"))
        .expect("write state");
    dir
}

/// Returns the usage line of a clap help text, or `None` when it has none.
///
/// clap renders exactly one line beginning `Usage:`, and it is the line that
/// says which command the help describes, so it is the line these tests read.
fn usage_line(stdout: &str) -> Option<&str> {
    stdout.lines().find(|line| line.starts_with("Usage:"))
}

/// A subcommand's `--help` describes that subcommand, not the root command.
///
/// The usage line distinguishes the two without depending on wording. A leaf
/// command that takes no subcommand renders no `<COMMAND>` placeholder, while
/// the root command requires one, so a help text carrying the placeholder came
/// from the root command whatever else it says. That is exactly the shape the
/// regression produced: `gc --help` printed the root help under
/// `Usage: gc [OPTIONS] <COMMAND>`, with the subcommand name stolen into the
/// program-name position.
///
/// Two subcommands are probed because the defect swallowed every one of them,
/// so a test that probed only one could pass while the rest stayed broken.
#[test]
fn subcommand_help_describes_the_subcommand() {
    for subcommand in ["gc", "cas"] {
        let run = run_binary(&[subcommand, "--help"]);
        assert!(run.success, "`{subcommand} --help` exited with failure; stderr: {}", run.stderr);
        let usage = usage_line(&run.stdout).unwrap_or_else(|| {
            panic!("`{subcommand} --help` printed no usage line; stdout: {}", run.stdout)
        });
        assert!(
            usage.contains(subcommand),
            "`{subcommand} --help` printed the usage of another command: {usage}",
        );
        assert!(
            !usage.contains("<COMMAND>"),
            "`{subcommand} --help` printed the root command's help, whose usage line carries \
             the subcommand placeholder because the root command requires a subcommand: {usage}",
        );
    }
}

/// `completions <shell>` reaches its handler and emits a script for this CLI.
///
/// The handler is reached rather than merely parsed: a completion script is
/// only produced by running it. The assertions name a subcommand of this CLI and
/// the function the script registers, so the script cannot be an empty or
/// generic one, and they read the script rather than only the exit status
/// because a handler that printed nothing would still exit successfully.
///
/// The registered name is the half the build script and this handler share only
/// while both take it from the command: the binary's file name is
/// `mediapm-conductor` while the command's name is `conductor`, so a handler
/// naming the command itself would emit a script registering under a name no
/// invocation reaches while every installed script kept working.
#[test]
fn completions_reaches_its_handler() {
    let run = run_binary(&["completions", "bash"]);
    assert!(run.success, "`completions bash` exited with failure; stderr: {}", run.stderr);
    assert!(
        run.stdout.contains("export-schemas"),
        "the completion script does not name this CLI's subcommands; stdout: {}",
        run.stdout,
    );
    assert!(
        run.stdout.contains("_conductor()"),
        "the completion script must register `_conductor()`, the command's name rather than the \
         binary's; stdout: {}",
        run.stdout,
    );
}

/// The root command's own `--help` still lists the subcommands.
///
/// This is the control for the two tests above: a change that made a
/// subcommand's help work by always printing something else, or that broke the
/// root command's help, would otherwise pass them.
#[test]
fn root_help_still_lists_subcommands() {
    let run = run_binary(&["--help"]);
    assert!(run.success, "`--help` exited with failure; stderr: {}", run.stderr);
    assert!(
        run.stdout.contains("Commands:"),
        "the root command's help no longer lists its subcommands; stdout: {}",
        run.stdout,
    );
    let usage = usage_line(&run.stdout)
        .unwrap_or_else(|| panic!("`--help` printed no usage line; stdout: {}", run.stdout));
    assert!(
        usage.contains("<COMMAND>"),
        "the root command requires a subcommand, so its usage line carries the placeholder: \
         {usage}",
    );
}

/// The binary's top-level error path prints one shared `✗` line and exits 1.
///
/// Rust's default `Error: …` debug block and a bare `{err}` line are both
/// rejected by the shape assertion, so a regression to either is caught here
/// rather than only in the moved code.
#[test]
fn a_failed_command_prints_one_error_line_and_exits_non_zero() {
    let dir = conductor_dir_with_gc_epoch(0);
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "state",
        "invalidate-tool-call",
        "not-a-hash",
    ]);

    assert!(!run.success, "an unknown instance key must exit non-zero");
    assert!(run.stdout.is_empty(), "a failed state command prints no stdout: {}", run.stdout);
    assert!(
        run.stderr.starts_with("\u{2717} "),
        "the error path must print the shared error line, got: {}",
        run.stderr,
    );
    assert!(
        !run.stderr.starts_with("Error:"),
        "the error path must not fall back to Rust's debug block: {}",
        run.stderr,
    );
}

/// `status` prints the CAS convergence snapshot followed by conductor GC state.
///
/// Both loops are in the output because the operator of this CLI owns both.
/// The comparison is exact: the seeded GC clock proves the second section came
/// from persisted conductor state, and the zero counters prove the first came
/// from the CAS store this process opened.
#[test]
fn status_prints_exact_cas_and_conductor_gc_state() {
    let dir = conductor_dir_with_gc_epoch(42);
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary(&["--no-use-instance-key-secret", "--conductor-dir", root, "status"]);

    assert!(run.success, "`status` exited with failure; stderr: {}", run.stderr);
    assert_eq!(
        run.stdout,
        concat!(
            "cas convergence:\n",
            "  pending wal entries: 0\n",
            "  pending hashes: 0\n",
            "  last converged epoch: 0\n",
            "  idle: true\n",
            "conductor gc:\n",
            "  last converged epoch: 42\n",
            "  recorded instances: 0\n",
        )
    );
}

/// `drain` drains the CAS loop and still reports conductor GC state.
///
/// The drain is the CAS entry point, not a second GC sweep: the seeded clock is
/// printed unchanged, so an operator can tell which loop ran and which was only
/// inspected.
#[test]
fn drain_prints_exact_report_and_conductor_gc_state() {
    let dir = conductor_dir_with_gc_epoch(42);
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary(&["--no-use-instance-key-secret", "--conductor-dir", root, "drain"]);

    assert!(run.success, "`drain` exited with failure; stderr: {}", run.stderr);
    assert_eq!(
        run.stdout,
        concat!(
            "cas convergence drained:\n",
            "  wal entries consumed: 0\n",
            "  hashes converged: 0\n",
            "  ticks: 0\n",
            "  maintenance done: false\n",
            "  streamed objects: 0\n",
            "  corrupted objects: 0\n",
            "  converged epoch: 0\n",
            "conductor gc:\n",
            "  last converged epoch: 42\n",
            "  recorded instances: 0\n",
        )
    );
}

/// `run` announces the step-outputs root as its first stdout line.
///
/// The root is the only path known before a run; the run folder is printed
/// afterwards. Reading the first line from the real binary's stdout proves the
/// announcement precedes the work rather than only compiling, and
/// `starts_with` would fail if it moved after the first workflow started.
#[test]
fn run_announces_the_step_outputs_root_before_the_workflow_line() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    crate::write_conductor_config(dir.path(), crate::single_echo_doc("echo@v1", "default"));
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run =
        run_binary(&["--no-use-instance-key-secret", "--conductor-dir", root, "run", "default"]);

    assert!(run.success, "`run` exited with failure; stderr: {}", run.stderr);
    let expected = mediapm_conductor::step_outputs_root_line(&dir.path().join("outputs"));
    assert!(
        run.stdout.starts_with(&expected),
        "the root must be the first stdout line; stdout: {}",
        run.stdout,
    );
    let workflow_at = run
        .stdout
        .find("workflow 'default'")
        .unwrap_or_else(|| panic!("`run` printed no workflow line; stdout: {}", run.stdout));
    assert!(
        expected.len() < workflow_at,
        "the root must precede the workflow line; stdout: {}",
        run.stdout,
    );
}

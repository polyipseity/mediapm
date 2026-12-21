//! The CAS binary's own entry point reaches its subcommands.
//!
//! `mediapm-cas` renders completion scripts from two places: its build script,
//! which writes them into `OUT_DIR` for installation, and its own `completions`
//! subcommand, which renders them to stdout on demand. Both drive the same
//! `clap_complete` generator over the same command definition, and nothing in
//! the compiler connects the two, so they agree only while each names the
//! command the same way.
//!
//! The on-the-fly half had no coverage: this crate's other integration tests
//! drive the library API, and the definition crate's unit tests parse the
//! command tree without ever spawning the binary. A handler that named the
//! command wrongly would still exit successfully and still print a script, and
//! a shell sourcing that script would register a completion function no
//! invocation reaches — a failure that looks exactly like completion being
//! unimplemented.
//!
//! These tests spawn the built binary, because that is the only way to reach the
//! path a user takes. Cargo builds the binary only when the `cli` feature is on,
//! so the module is gated to match.

use std::collections::BTreeSet;
use std::io::Write as _;
use std::process::{Command, Stdio};

use bytes::Bytes;
use mediapm_cas::api::{CasApi, CasMaintenanceApi, ConstraintApi};
use mediapm_cas::hash::Hash;

use crate::common;

/// The name this CLI's completion scripts register their completions under.
///
/// Spelled out rather than read from `mediapm_cas_cli::command()`, because a
/// name derived from the code under test agrees with that code by construction.
/// This is the name a user types, and the name the build script bakes into the
/// installed scripts, so it is the independent fact the binary has to match. The
/// definition crate pins it with `#[command(name = "mediapm-cas")]`; its unit
/// tests assert the pin, and these assert the binary honours it.
const COMMAND_NAME: &str = "mediapm-cas";

/// The defining crate's name, which is what the command would be called if the
/// `#[command(name = ...)]` pin were dropped.
const DEFINING_CRATE_NAME: &str = "mediapm-cas-cli";

/// A subcommand of this CLI, used to prove a script describes this command
/// rather than an empty or generic one.
const DISTINCTIVE_SUBCOMMAND: &str = "delete";

/// One shell this CLI emits completions for, paired with the text its script
/// uses to register the completion under the command's name.
struct ShellRegistration {
    /// Shell name this CLI accepts as the `completions` argument.
    shell: &'static str,
    /// Text the rendered script must contain, with `{name}` standing in for the
    /// command name. The placeholder keeps the name stated once, in
    /// [`COMMAND_NAME`], so every shell's expectation moves with it.
    registers: &'static str,
}

/// Every shell this CLI advertises, with its own registration form.
///
/// The five shells register in five different ways, so one assertion cannot
/// cover them all: only bash and zsh define a `_<name>` function, fish names the
/// command on every `complete` line, elvish keys an `arg-completer` map by it,
/// and PowerShell passes it to `Register-ArgumentCompleter`. Each entry states
/// the form its own generator emits, so a script that registered under the wrong
/// name fails here whatever shell it is.
const SHELL_REGISTRATIONS: &[ShellRegistration] = &[
    ShellRegistration { shell: "bash", registers: "_{name}()" },
    ShellRegistration { shell: "zsh", registers: "_{name}()" },
    ShellRegistration { shell: "fish", registers: "complete -c {name}" },
    ShellRegistration { shell: "elvish", registers: "arg-completer[{name}]" },
    ShellRegistration { shell: "powershell", registers: "-CommandName '{name}'" },
];

/// What one run of the built binary produced.
struct BinaryRun {
    /// Whether the process exited with a success status.
    success: bool,
    /// The process exit code, or `None` when a signal ended it.
    code: Option<i32>,
    /// Everything the process wrote to standard output.
    stdout: String,
    /// Everything the process wrote to standard error.
    stderr: String,
}

/// Runs the built CAS binary with `args` and captures its result.
///
/// The binary is located through Cargo's `CARGO_BIN_EXE_mediapm-cas`, which
/// Cargo sets for integration tests of the package that declares the binary, so
/// no target-directory path is guessed. A missing binary is a build
/// configuration failure, and `.expect` reports it as one.
fn run_binary(args: &[&str]) -> BinaryRun {
    run_binary_with_stdin(args, b"")
}

/// Runs the built CAS binary with `args`, feeding `stdin` to it, and captures
/// its result.
///
/// Separate from [`run_binary`] because `put` reads the blob from standard
/// input: closing an empty pipe is what a caller with no payload would do, and
/// a test that needs to write bytes needs the pipe kept open while it does.
fn run_binary_with_stdin(args: &[&str], stdin: &[u8]) -> BinaryRun {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mediapm-cas"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn the mediapm-cas binary");
    child.stdin.as_mut().expect("piped stdin").write_all(stdin).expect("write to the CAS stdin");
    let output = child.wait_with_output().expect("wait for the mediapm-cas binary");
    BinaryRun {
        success: output.status.success(),
        code: output.status.code(),
        stdout: String::from_utf8(output.stdout).expect("CAS stdout is utf-8"),
        stderr: String::from_utf8(output.stderr).expect("CAS stderr is utf-8"),
    }
}

/// `completions <shell>` reaches its handler and emits a script for this CLI.
///
/// The handler is reached rather than merely parsed: a completion script is only
/// produced by running it. The assertion names a subcommand of this CLI, so the
/// script cannot be an empty or generic one, and it reads the script rather than
/// only the exit status, because a handler that printed nothing would still exit
/// successfully.
#[test]
fn completions_reaches_its_handler() {
    let run = run_binary(&["completions", "bash"]);
    assert!(run.success, "`completions bash` exited with failure; stderr: {}", run.stderr);
    assert!(
        run.stdout.contains(DISTINCTIVE_SUBCOMMAND),
        "the completion script does not name this CLI's subcommands; stdout: {}",
        run.stdout,
    );
}

/// Every advertised shell renders a script that registers under the command's
/// name.
///
/// A shell sources a script and then calls the completion it registered, so a
/// script registering under another name completes nothing while reporting no
/// error. The command name reaches the script through `Command::get_name`, which
/// is why the definition crate pins it: without that pin the name would be the
/// defining crate's, and every script would register under a name no user's
/// invocation reaches.
#[test]
fn every_advertised_shell_registers_under_the_command_name() {
    for entry in SHELL_REGISTRATIONS {
        let run = run_binary(&["completions", entry.shell]);
        assert!(
            run.success,
            "`completions {}` exited with failure; stderr: {}",
            entry.shell, run.stderr,
        );
        assert!(
            run.stdout.contains(&entry.registers.replace("{name}", COMMAND_NAME)),
            "the {} script must register the completion as `{}`; stdout: {}",
            entry.shell,
            entry.registers.replace("{name}", COMMAND_NAME),
            run.stdout,
        );
        assert!(
            !run.stdout.contains(DEFINING_CRATE_NAME),
            "the {} script registered under the defining crate's name, which is what dropping the \
             `#[command(name = ...)]` pin would produce; stdout: {}",
            entry.shell,
            run.stdout,
        );
    }
}

/// A shell this CLI does not support is rejected rather than silently accepted.
///
/// The `shell` argument is a free-form string, so nothing in the type system
/// restricts it to the shells the generator knows. The handler is the only thing
/// between a typo and a user believing completion is installed, so an
/// unsupported name has to fail loudly instead of emitting an empty script.
#[test]
fn an_unsupported_shell_is_rejected() {
    let run = run_binary(&["completions", "not-a-shell"]);
    assert!(
        !run.success,
        "`completions not-a-shell` must not report success; stdout: {}",
        run.stdout,
    );
    assert!(
        run.stderr.contains("not-a-shell"),
        "the failure must name the shell it rejected; stderr: {}",
        run.stderr,
    );
    assert!(
        run.stdout.is_empty(),
        "a rejected shell must not leave a script on stdout; stdout: {}",
        run.stdout,
    );
}

/// `corrupted` reports every hash the store has already recorded as corrupt.
///
/// The command is a read over recorded state, not a probe: it must name the hash
/// and both candidate paths, because the diagnostic is which file reads wrong and
/// the store cannot say more than "one of these two, or both".
#[tokio::test]
async fn corrupted_lists_recorded_objects() {
    let dir = common::output_dir();
    let target = {
        let cas = common::open_file_cas_verifying_at(dir.path()).await;
        let base = cas.put(Bytes::from(common::similar(b'F', b"CHANGED"))).await.unwrap();
        let target = cas.put(Bytes::from(common::similar(b'F', b"REPLACED"))).await.unwrap();
        cas.set_constraint(base, BTreeSet::from([Hash::empty()])).await.unwrap();
        cas.set_constraint(target, BTreeSet::from([base])).await.unwrap();
        cas.run_maintenance_cycle().await.unwrap();

        let (full, delta) = common::form_paths(&cas, target);
        common::corrupt(&full);
        common::corrupt(&delta);
        assert_eq!(cas.run_maintenance_cycle().await.unwrap().corrupted_objects, 1);
        target
    };

    let storage = dir.path().to_str().expect("artifact dir is utf-8");
    let run = run_binary(&["--storage", storage, "corrupted"]);
    assert!(run.success, "`corrupted` exited with failure; stderr: {}", run.stderr);

    let (full, delta) = {
        let cas = common::open_file_cas_verifying_at(dir.path()).await;
        common::form_paths(&cas, target)
    };
    assert_eq!(
        run.stdout,
        format!(
            "\u{0394} corrupt objects    count=1\n  {target}:\n    full: {}\n    delta: {}\n",
            full.display(),
            delta.display(),
        ),
        "the corrupt record is a warning line plus one nested item block",
    );
}

/// `status` prints the CAS convergence snapshot, and nothing else, on stdout.
///
/// The comparison is exact so a field can neither be dropped nor renamed
/// without a failing test. A fresh store has no queued work, which makes every
/// count and the idle verdict deterministic across runs.
#[test]
fn status_prints_the_exact_convergence_snapshot() {
    let dir = common::output_dir();
    let storage = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary(&["--storage", storage, "status"]);

    assert!(run.success, "`status` exited with failure; stderr: {}", run.stderr);
    assert_eq!(
        run.stdout,
        concat!(
            "cas convergence:\n",
            "  pending wal entries: 0\n",
            "  pending hashes: 0\n",
            "  last converged epoch: 0\n",
            "  idle: true\n",
        )
    );
}

/// `drain` prints the convergence report, and nothing else, on stdout.
///
/// An empty store drains in zero ticks, so the whole report is deterministic.
/// The assertion still covers every field: a drain that stopped reporting a
/// count or inverted the maintenance flag changes this exact text.
#[test]
fn drain_prints_the_exact_convergence_report() {
    let dir = common::output_dir();
    let storage = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary(&["--storage", storage, "drain"]);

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
        )
    );
}

/// `stat` prints an object report block with the hash, length, and encoding.
///
/// The block is the human face of [`ObjectMeta`]: a heading names the subject
/// and every fact is an indented `key: value` line, so a reader never parses a
/// sentence to find the length.
#[tokio::test]
async fn stat_prints_an_object_report_block() {
    let dir = common::output_dir();
    let payload = b"stat block payload";
    let hash = {
        let cas = common::open_file_cas_verifying_at(dir.path()).await;
        cas.put(Bytes::from_static(payload)).await.unwrap()
    };

    let storage = dir.path().to_str().expect("artifact dir is utf-8");
    let run = run_binary(&["--storage", storage, "stat", &hash.to_string()]);

    assert!(run.success, "`stat` exited with failure; stderr: {}", run.stderr);
    assert_eq!(
        run.stdout,
        format!("object:\n  hash: {hash}\n  len: {}\n  encoding: Full\n", payload.len()),
    );
}

/// `delete` prints one result line naming the object it removed, and the
/// object is gone afterwards.
#[tokio::test]
async fn delete_prints_a_result_line_and_removes_the_object() {
    let dir = common::output_dir();
    let hash = {
        let cas = common::open_file_cas_verifying_at(dir.path()).await;
        cas.put(Bytes::from_static(b"delete me")).await.unwrap()
    };

    let storage = dir.path().to_str().expect("artifact dir is utf-8");
    let run = run_binary(&["--storage", storage, "delete", &hash.to_string()]);

    assert!(run.success, "`delete` exited with failure; stderr: {}", run.stderr);
    assert_eq!(run.stdout, format!("\u{2713} delete object    hash={hash}\n"));
    assert!(run.stderr.is_empty(), "a successful delete says nothing on stderr: {}", run.stderr);

    let after = run_binary(&["--storage", storage, "get", &hash.to_string()]);
    assert_eq!(after.code, Some(1), "the deleted object must not read back");
}

/// `corrupted` on a store with no records is a no-change line, not a sentence.
#[test]
fn corrupted_with_no_records_prints_the_no_change_line() {
    let dir = common::output_dir();
    let storage = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary(&["--storage", storage, "corrupted"]);

    assert!(run.success, "`corrupted` exited with failure; stderr: {}", run.stderr);
    assert_eq!(run.stdout, "\u{2013} corrupt objects    count=0\n");
}

/// A failed command prints one shared `✗` line on stderr, nothing on stdout,
/// and exits 1.
///
/// The line is the vocabulary's error class, not Rust's default `Error:`
/// rendering: every binary of the workspace reports a top-level failure the
/// same way, so a reader (or a script) sees one shape.
#[test]
fn an_unknown_object_is_one_shared_error_line_and_exit_one() {
    let dir = common::output_dir();
    let storage = dir.path().to_str().expect("artifact dir is utf-8");
    let absent = mediapm_cas::Hash::from_content(b"never stored");

    let run = run_binary(&["--storage", storage, "get", &absent.to_string()]);

    assert_eq!(run.code, Some(1), "a failed command exits 1");
    assert!(run.stdout.is_empty(), "a failed command writes no stdout: {}", run.stdout);
    assert_eq!(run.stderr, format!("\u{2717} object {absent} not found\n"));
    assert!(
        !run.stderr.contains("Error:"),
        "the default anyhow rendering must not reach stderr: {}",
        run.stderr
    );
}

/// `put` and `get` are machine commands: the hash and the blob bytes are the
/// whole stdout, with no glyph, spacing, or diagnostic mixed in.
#[test]
fn put_and_get_keep_machine_output_undecorated() {
    let dir = common::output_dir();
    let storage = dir.path().to_str().expect("artifact dir is utf-8");
    let payload = b"machine output payload";

    let put = run_binary_with_stdin(&["--storage", storage, "put"], payload);
    assert!(put.success, "`put` exited with failure; stderr: {}", put.stderr);
    assert!(put.stderr.is_empty(), "`put` writes no stderr: {}", put.stderr);
    let hash = put.stdout.trim_end();
    assert!(!hash.is_empty(), "`put` prints the hash");
    assert!(
        !put.stdout.contains('\u{2713}') && !put.stdout.contains('\u{2192}'),
        "the hash is raw, with no glyph: {}",
        put.stdout
    );

    let get = run_binary(&["--storage", storage, "get", hash]);
    assert!(get.success, "`get` exited with failure; stderr: {}", get.stderr);
    assert_eq!(get.stdout.as_bytes(), payload, "`get` writes the blob bytes only");
    assert!(get.stderr.is_empty(), "`get` writes no stderr: {}", get.stderr);

    let completions = run_binary(&["completions", "bash"]);
    assert!(
        completions.success,
        "`completions` exited with failure; stderr: {}",
        completions.stderr
    );
    assert!(!completions.stdout.is_empty(), "`completions` writes a script");
    assert!(
        completions.stderr.is_empty(),
        "`completions` writes no stderr: {}",
        completions.stderr
    );
    assert!(
        !completions.stdout.contains('\u{2713}') && !completions.stdout.contains('\u{2192}'),
        "a completion script is machine output, with no human glyph",
    );
}

/// `corrupted` renders every recorded hash: two records, one item block each.
///
/// The single-record test cannot tell a list from its first element, so this
/// one records two objects. Both are plain full-encoded blobs, and the
/// file-system backend still names the delta candidate for each (the store
/// cannot say which file reads wrong), so the block shape is `full` plus
/// `delta` while only the full file exists. The no-delta branch is covered by
/// `corrupted_item_omits_the_delta_line_without_a_delta_candidate` (unit), since
/// only an in-memory backend has no delta path and a spawned CLI cannot carry
/// one across processes. The sort is the store's own (`list_corrupted` sorts
/// the hashes), so the expected order is derived the same way instead of
/// assumed.
#[tokio::test]
async fn corrupted_lists_multiple_records() {
    use std::fmt::Write as _;

    let dir = common::output_dir();
    let mut records = Vec::new();
    {
        let cas = common::open_file_cas_verifying_at(dir.path()).await;
        let mut hashes = Vec::new();
        for payload in [&b"first corrupt payload"[..], &b"second corrupt payload"[..]] {
            hashes.push(cas.put(Bytes::copy_from_slice(payload)).await.unwrap());
        }
        // A put stages the payload; the cycle commits it at its object path,
        // which is where an external tamper can reach it.
        cas.run_maintenance_cycle().await.unwrap();

        for hash in hashes {
            let (full, delta) = common::form_paths(&cas, hash);
            assert!(!delta.exists(), "a plain object has no delta path to corrupt");
            common::corrupt(&full);
            records.push((hash, full, delta));
        }
        // A read that finds no sound form records the corruption; maintenance
        // only does so for an object holding both forms, and these hold one.
        for (hash, _, _) in &records {
            assert!(cas.get(*hash).await.is_err(), "the tampered payload no longer verifies");
        }
        assert_eq!(
            cas.list_corrupted_objects().await.unwrap().len(),
            2,
            "both corrupted objects are recorded"
        );
    }
    records.sort_by_key(|(hash, _, _)| *hash);

    let storage = dir.path().to_str().expect("artifact dir is utf-8");
    let run = run_binary(&["--storage", storage, "corrupted"]);
    assert!(run.success, "`corrupted` exited with failure; stderr: {}", run.stderr);

    let mut expected = String::from("\u{0394} corrupt objects    count=2\n");
    for (hash, full, delta) in &records {
        write!(
            expected,
            "  {hash}:\n    full: {}\n    delta: {}\n",
            full.display(),
            delta.display()
        )
        .expect("writing to a String cannot fail");
    }
    assert_eq!(run.stdout, expected, "one item block per recorded hash, sorted");
}

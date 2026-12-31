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

use std::collections::BTreeMap;

use bytes::Bytes;
use mediapm_cas::{CasApi, FileSystemCas, Hash};
use mediapm_conductor::derived_hash::DerivedHash;
use mediapm_conductor::{
    ConductorState, ExternalDataEntry, NickelDocument, OutputSaveMode, RuntimeStoragePaths,
    ToolKindSpec, ToolRuntime, ToolSpec, decode_document, encode_state_json,
};
use mediapm_utils::Timestamp;

use super::gc::sample_instance;
use crate::{
    bare_step, doc_with_workflows, echo_tool, run_binary, run_binary_with_env, workflow_with_steps,
    write_conductor_config,
};

/// An executable tool that runs the shared stub tool with `args`.
///
/// The stub is a real compiled binary, so a step or passthrough driven through
/// it has a real child process and a real exit code, on every platform.
fn stub_tool(name: &str, args: &[&str]) -> ToolSpec {
    let mut command = vec![mediapm_test_support::stub_tool_path().to_string_lossy().into_owned()];
    command.extend(args.iter().map(|arg| (*arg).to_string()));
    ToolSpec {
        version: mediapm_utils::value::Resolved::Explicit(None),
        kind: ToolKindSpec::Executable {
            command,
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: name.into(),
        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime::default()),
    }
}

/// A path that does not exist, for the stub's `cat` mode to fail on.
fn missing_file(dir: &std::path::Path) -> String {
    dir.join("does-not-exist").to_string_lossy().into_owned()
}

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
    std::fs::write(
        dir.path().join("state.json"),
        encode_state_json(&state, None).expect("encode state"),
    )
    .expect("write state");
    dir
}

/// Seeds a conductor directory whose state records one instance under `key`,
/// so the marker commands can be driven to both of their outcomes.
fn conductor_dir_with_one_instance(key: Hash) -> mediapm_utils::temp::ManagedTempDir {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let paths = RuntimeStoragePaths::new(dir.path());
    let mut state = ConductorState::new_empty();
    state.tool_call_instances.insert(DerivedHash::from(key), sample_instance(key));
    std::fs::write(&paths.state_file_path, encode_state_json(&state, None).expect("encode state"))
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
    assert_eq!(run.code, Some(1), "the shared error path exits 1, never clap's 2 or a panic code");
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

/// The marker commands print one exact result line per outcome, on stdout.
///
/// Both polarities of both commands run against the same seeded instance: a
/// call site that printed nothing, printed to stderr, or swapped "already
/// invalidated" with "not marked invalid" fails an exact assertion.
#[test]
fn marker_commands_print_exact_result_lines_for_both_polarities() {
    let key = Hash::from_content(b"marker command instance");
    let dir = conductor_dir_with_one_instance(key);
    let root = dir.path().to_str().expect("artifact dir is utf-8");
    let key = key.to_string();
    let base = ["--no-use-instance-key-secret", "--conductor-dir", root, "state"];

    let changed = run_binary(&[&base[..], &["invalidate-tool-call", key.as_str()]].concat());
    assert!(changed.success, "invalidate failed; stderr: {}", changed.stderr);
    assert_eq!(changed.stdout, format!("\u{2713} invalidate tool call instance    key={key}\n"));
    assert_eq!(changed.stderr, "");

    let repeated = run_binary(&[&base[..], &["invalidate-tool-call", key.as_str()]].concat());
    assert!(repeated.success, "a repeated invalidate must succeed; stderr: {}", repeated.stderr);
    assert_eq!(
        repeated.stdout,
        format!("\u{2013} invalidate tool call instance    key={key}  state=already invalidated\n"),
    );

    let cleared = run_binary(&[&base[..], &["revalidate-tool-call", key.as_str()]].concat());
    assert!(cleared.success, "revalidate failed; stderr: {}", cleared.stderr);
    assert_eq!(cleared.stdout, format!("\u{2713} revalidate tool call instance    key={key}\n"));

    let nothing_to_clear =
        run_binary(&[&base[..], &["revalidate-tool-call", key.as_str()]].concat());
    assert!(
        nothing_to_clear.success,
        "a repeated revalidate must succeed; stderr: {}",
        nothing_to_clear.stderr,
    );
    assert_eq!(
        nothing_to_clear.stdout,
        format!("\u{2013} revalidate tool call instance    key={key}  state=not marked invalid\n"),
    );
}

/// A run with a failed step exits 1 through the shortfall status.
///
/// `cmd_run` used to call `std::process::exit` inside the service scope; it now
/// returns the status and exits after the service shutdown. The status is the
/// only observable proof that the restructured path still reports a failed run
/// as shortfall, so the exit code is asserted from the real binary.
#[test]
fn run_exits_one_when_a_step_fails() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let missing = missing_file(dir.path());
    let failing = stub_tool("failing@v1", &["--mode", "cat", "--file", &missing]);
    write_conductor_config(
        dir.path(),
        doc_with_workflows(
            BTreeMap::from([("failing@v1".into(), failing)]),
            vec![workflow_with_steps("default", vec![bare_step("s1", "failing@v1", &[])])],
        ),
    );
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run =
        run_binary(&["--no-use-instance-key-secret", "--conductor-dir", root, "run", "default"]);

    assert_eq!(
        run.code,
        Some(1),
        "a run with a failed step is shortfall, not success; stdout: {} stderr: {}",
        run.stdout,
        run.stderr,
    );
}

/// `tool run` exits with the passthrough child's code, not the conductor's.
///
/// The stub's `cat` of a missing file is an I/O failure with code 3, distinct
/// from the conductor's own error path (1), so the process status proves the
/// child's code survived the shutdown that now precedes the exit.
#[test]
fn tool_run_exits_with_the_passthrough_childs_code() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let missing = missing_file(dir.path());
    write_conductor_config(
        dir.path(),
        doc_with_workflows(
            BTreeMap::from([("stub@v1".into(), stub_tool("stub@v1", &[]))]),
            Vec::new(),
        ),
    );
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "tool",
        "run",
        "--tool",
        "stub@v1",
        "--mode",
        "cat",
        "--file",
        &missing,
    ]);

    assert_eq!(
        run.code,
        Some(3),
        "the passthrough child's I/O failure code must be the process status; stderr: {}",
        run.stderr,
    );
}

/// `cas` exits with the passthrough child's code, not the conductor's.
///
/// The stub is named `mediapm-cas` and answers an unknown argument with a usage
/// failure (2), the same code the real CAS CLI exits with for an unknown
/// subcommand, so the assertion holds whichever binary the locator finds. A
/// conductor-side failure would exit 1 instead.
#[test]
fn cas_passthrough_exits_with_the_childs_code() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let stub_dir = dir.path().join("bin");
    std::fs::create_dir(&stub_dir).expect("create the stub bin dir");
    let stub = mediapm_test_support::stub_tool_path();
    std::fs::copy(&stub, stub_dir.join("mediapm-cas")).expect("copy the stub as mediapm-cas");
    // The locator probes the extensionless name, while Windows appends `.exe`
    // when it executes it, so the executable copy has to exist under both.
    std::fs::copy(&stub, stub_dir.join(format!("mediapm-cas{}", std::env::consts::EXE_SUFFIX)))
        .expect("copy the stub under the platform executable name");
    let path = std::env::join_paths(
        std::iter::once(stub_dir)
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())),
    )
    .expect("join PATH");
    write_conductor_config(dir.path(), doc_with_workflows(BTreeMap::new(), Vec::new()));
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary_with_env(
        &[
            "--no-use-instance-key-secret",
            "--conductor-dir",
            root,
            "cas",
            "--definitely-not-a-subcommand",
        ],
        &[("PATH", path.as_os_str())],
    );

    assert_eq!(
        run.code,
        Some(2),
        "the passthrough child's usage code must be the process status; stderr: {}",
        run.stderr,
    );
}

/// `remove data` prints the exact result line after deleting the blob.
#[tokio::test]
async fn remove_data_prints_an_exact_result_line() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let paths = RuntimeStoragePaths::new(dir.path());
    let store = FileSystemCas::open(&paths.cas_store_dir).await.expect("open the store");
    let hash = store.put(Bytes::from_static(b"removable external data")).await.expect("stage");
    store.flush().await.expect("flush");
    drop(store);
    let root = dir.path().to_str().expect("artifact dir is utf-8");
    let hash_text = hash.to_string();

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "remove",
        "data",
        &hash_text,
    ]);

    assert!(run.success, "remove data failed; stderr: {}", run.stderr);
    assert_eq!(run.stdout, format!("\u{2713} remove external data    hash={hash_text}\n"));
}

/// `remove tool` prints the exact result line for the name and metadata flag.
#[test]
fn remove_tool_prints_an_exact_result_line() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    write_conductor_config(
        dir.path(),
        doc_with_workflows(
            BTreeMap::from([("echo@v1".to_string(), echo_tool("echo@v1"))]),
            Vec::new(),
        ),
    );
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "remove",
        "tool",
        "echo@v1",
        "--metadata",
    ]);

    assert!(run.success, "remove tool failed; stderr: {}", run.stderr);
    assert_eq!(run.stdout, "\u{2713} remove tool    name=echo@v1  metadata=true\n");
}

/// `export-schemas` prints the exact result line naming its output directory.
#[test]
fn export_schemas_prints_an_exact_result_line() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let root = dir.path().to_str().expect("artifact dir is utf-8");
    let output = dir.path().join("schemas");
    let output_arg = output.to_str().expect("output path is utf-8");

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "export-schemas",
        output_arg,
    ]);

    assert!(run.success, "export-schemas failed; stderr: {}", run.stderr);
    assert_eq!(run.stdout, format!("\u{2713} export schemas    output={output_arg}\n"));
}

/// `export-schemas` removes stale old-layout NCL files, preserves unknown
/// files, and is idempotent when run again.
#[test]
fn export_schemas_removes_stale_old_layout_preserves_unknown_and_is_idempotent() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let root = dir.path().to_str().expect("artifact dir is utf-8");
    let output = dir.path().join("schemas");
    let output_arg = output.to_str().expect("output path is utf-8");

    // Old-layout stale files plus unknown files that must be preserved.
    std::fs::create_dir_all(output.join("config")).unwrap();
    std::fs::create_dir_all(output.join("versions")).unwrap();
    std::fs::create_dir_all(output.join("tools")).unwrap();
    std::fs::create_dir_all(output.join("shared")).unwrap();
    std::fs::write(output.join("config/mod.ncl"), "old renamed config dir").unwrap();
    std::fs::write(output.join("mod.ncl"), "old root").unwrap();
    std::fs::write(output.join("v13.ncl"), "old flat").unwrap();
    std::fs::write(output.join("versions/v13.ncl"), "old fragment").unwrap();
    std::fs::write(output.join("tools/v13.ncl"), "old fragment").unwrap();
    std::fs::write(output.join("shared/v1.ncl"), "old fragment").unwrap();
    std::fs::write(output.join("notes.txt"), "keep").unwrap();
    std::fs::write(output.join("versions/keep.txt"), "keep").unwrap();

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "export-schemas",
        output_arg,
    ]);
    assert!(run.success, "export-schemas failed; stderr: {}", run.stderr);

    // Expected files are written with the exact embedded source content (banner-stamped).
    // Contract source keys stay as `config/mod.ncl` and `config/vN.ncl`; export
    // renames the directory to `conductor-config/`.
    let conductor_sources: std::collections::BTreeMap<&str, &str> =
        mediapm_conductor::config::versions::contract_sources().iter().copied().collect();
    let mut expected: Vec<(String, String)> = conductor_sources
        .iter()
        .map(|(name, source)| {
            (name.replacen("config/", "conductor-config/", 1), (*source).to_owned())
        })
        .collect();
    expected.sort();
    for (name, source) in &expected {
        let bytes =
            std::fs::read(output.join(name)).unwrap_or_else(|e| panic!("conductor {name}: {e}"));
        let text = std::str::from_utf8(&bytes).expect("utf8");
        let expected_text =
            format!("{}{}", mediapm_utils::generated::GENERATED_FILE_BANNER, source);
        assert_eq!(text, expected_text, "{name}");
    }

    // Conductor exports CAS-owned metadata schemas (semantic owner: CAS) and its own state schemas.
    for version in 1..=3 {
        let name = format!("cas-metadata/v{version}.schema.json");
        assert!(output.join(&name).is_file(), "missing {name}");
    }
    for version in 1..=7 {
        let name = format!("conductor-state/v{version}.schema.json");
        assert!(output.join(&name).is_file(), "missing {name}");
    }

    // Stale old-layout NCL files removed.
    assert!(!output.join("config").exists(), "old renamed config dir pruned");
    assert!(!output.join("mod.ncl").exists());
    assert!(!output.join("v13.ncl").exists());
    assert!(!output.join("versions/v13.ncl").exists());
    assert!(!output.join("tools/v13.ncl").exists());
    assert!(!output.join("shared/v1.ncl").exists());

    // Unknown files preserved; non-empty old dir preserved.
    assert_eq!(std::fs::read_to_string(output.join("notes.txt")).unwrap(), "keep");
    assert_eq!(std::fs::read_to_string(output.join("versions/keep.txt")).unwrap(), "keep");
    assert!(output.join("versions").is_dir(), "non-empty old dir preserved");

    // Empty old dirs pruned.
    assert!(!output.join("tools").exists());
    assert!(!output.join("shared").exists());

    // Repeated export is idempotent (no rewrites for unchanged files).
    #[cfg(unix)]
    let inode = {
        use std::os::unix::fs::MetadataExt as _;
        std::fs::metadata(output.join("conductor-config/v13.ncl")).expect("meta").ino()
    };
    let run2 = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "export-schemas",
        output_arg,
    ]);
    assert!(run2.success, "second export-schemas failed; stderr: {}", run2.stderr);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let inode2 =
            std::fs::metadata(output.join("conductor-config/v13.ncl")).expect("meta").ino();
        assert_eq!(inode2, inode, "unchanged export must not rewrite");
    }
}

/// `import tool` was silent before the conversion; it now prints the exact
/// result line with the defaulted name and the imported file count.
///
/// The document declares the two imported blobs as external data. The import
/// writes a tool content map but no `external_data` entries, and save-time
/// validation refuses a content-map hash the document does not declare, so a
/// bare import would fail before printing anything.
#[tokio::test]
async fn import_tool_prints_an_exact_result_line() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let source = dir.path().join("acme");
    std::fs::create_dir_all(&source).expect("create the tool directory");
    std::fs::write(source.join("a.txt"), "a").expect("write a");
    std::fs::write(source.join("b.txt"), "b").expect("write b");
    // Skipped by the import, so it proves the count is imported files rather
    // than every file in the directory.
    std::fs::write(source.join("metadata.json"), "{}").expect("write metadata");

    let paths = RuntimeStoragePaths::new(dir.path());
    let store = FileSystemCas::open(&paths.cas_store_dir).await.expect("open the store");
    let a = store.put(Bytes::from_static(b"a")).await.expect("stage a");
    let b = store.put(Bytes::from_static(b"b")).await.expect("stage b");
    store.flush().await.expect("flush");
    drop(store);
    write_conductor_config(
        dir.path(),
        NickelDocument {
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
                (
                    a,
                    ExternalDataEntry {
                        description: mediapm_utils::value::Resolved::Explicit(None),
                        save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Saved),
                    },
                ),
                (
                    b,
                    ExternalDataEntry {
                        description: mediapm_utils::value::Resolved::Explicit(None),
                        save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Saved),
                    },
                ),
            ])),
            ..NickelDocument::default()
        },
    );

    let root = dir.path().to_str().expect("artifact dir is utf-8");
    let source_arg = source.to_str().expect("source path is utf-8");

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "import",
        "tool",
        source_arg,
    ]);

    assert!(run.success, "import tool failed; stderr: {}", run.stderr);
    assert_eq!(run.stdout, "\u{2713} import tool    name=acme  files=2\n");
}

/// `import tool` with no path is refused, naming the path it needs.
///
/// `path` is optional in the clap definition, so the parse succeeds and the
/// command itself has to answer rather than importing nothing. There is no
/// `--preset` argument, so the message names only the path: one promising a
/// flag that does not exist sends the reader to `--help` for something they
/// cannot find.
#[test]
fn import_tool_without_a_path_names_the_path_it_needs() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run =
        run_binary(&["--no-use-instance-key-secret", "--conductor-dir", root, "import", "tool"]);

    assert!(!run.success, "an import with no path must exit non-zero");
    assert_eq!(run.code, Some(1), "the command error path exits 1; stderr: {}", run.stderr);
    assert!(
        run.stderr.contains("tool import requires a path"),
        "the refusal must name what is missing; stderr: {}",
        run.stderr
    );
}

/// `import tool` declares the content-map hashes it writes, so an import into
/// a document that declared none succeeds and the saved document still decodes.
///
/// The document is the import's own output, re-read through the same decoder a
/// later run uses: decoding enforces the content-map subset `external_data`
/// invariant, so a passing decode is the save-time validation round trip.
#[test]
fn import_tool_declares_imported_content_map_hashes() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let source = dir.path().join("acme");
    std::fs::create_dir_all(&source).expect("create the tool directory");
    std::fs::write(source.join("a.txt"), "a").expect("write a");
    std::fs::write(source.join("b.txt"), "b").expect("write b");

    let root = dir.path().to_str().expect("artifact dir is utf-8");
    let source_arg = source.to_str().expect("source path is utf-8");

    let run = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "import",
        "tool",
        source_arg,
    ]);

    assert!(run.success, "import tool failed; stderr: {}", run.stderr);
    assert_eq!(run.stdout, "\u{2713} import tool    name=acme  files=2\n");

    // No document existed, so the import created the first one it found a slot
    // for: `conductor.ncl` under the conductor directory.
    let saved = std::fs::read(dir.path().join("conductor.ncl")).expect("read saved document");
    let document = decode_document(&saved).expect("the saved document satisfies the invariant");
    let tool = document.tools.value().get("acme").expect("the imported tool is in the document");
    assert_eq!(tool.runtime.value().content_map.value().len(), 2);
    for value in tool.runtime.value().content_map.value().values() {
        let hash: Hash = value.parse().expect("content-map value is a hash");
        let entry =
            document.external_data.value().get(&hash).expect("the import declared the hash");
        assert_eq!(*entry.save_mode.value(), OutputSaveMode::Saved);
        assert_eq!(entry.description.value().as_deref(), None);
    }
}

/// `remove tool` retires the declarations `import tool` made, so an
/// import/remove cycle leaves the document's `external_data` empty.
#[test]
fn remove_tool_retires_imported_external_data_declarations() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let source = dir.path().join("acme");
    std::fs::create_dir_all(&source).expect("create the tool directory");
    std::fs::write(source.join("a.txt"), "a").expect("write a");
    std::fs::write(source.join("b.txt"), "b").expect("write b");

    let root = dir.path().to_str().expect("artifact dir is utf-8");
    let source_arg = source.to_str().expect("source path is utf-8");
    let imported = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "import",
        "tool",
        source_arg,
    ]);
    assert!(imported.success, "import tool failed; stderr: {}", imported.stderr);

    let removed = run_binary(&[
        "--no-use-instance-key-secret",
        "--conductor-dir",
        root,
        "remove",
        "tool",
        "acme",
    ]);
    assert!(removed.success, "remove tool failed; stderr: {}", removed.stderr);

    let saved = std::fs::read(dir.path().join("conductor.ncl")).expect("read saved document");
    let document = decode_document(&saved).expect("the saved document is still valid");
    assert!(!document.tools.value().contains_key("acme"));
    assert!(
        document.external_data.value().is_empty(),
        "the removed tool's declarations were retired"
    );
}

/// A boot with no configuration seeds both standalone documents, so a project
/// needs no hand-written file to start.
///
/// The user document is the minimal schema-valid one (no generated banner):
/// it is intent, and an all-explicit footing would outrank the generated
/// document for values the owner never chose. The generated document is the
/// explicit snapshot, so it states the resolved step-output path.
#[test]
fn boot_creates_the_standalone_config_documents() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run = run_binary(&["--no-use-instance-key-secret", "--conductor-dir", root, "status"]);
    assert!(run.success, "status failed; stderr: {}", run.stderr);

    let user = std::fs::read(dir.path().join("conductor.ncl")).expect("boot creates conductor.ncl");
    let generated = std::fs::read(dir.path().join("conductor.generated.ncl"))
        .expect("boot creates conductor.generated.ncl");
    let user_source = std::str::from_utf8(&user).expect("nickel source is utf-8");
    assert!(
        !user_source.starts_with("# @generated"),
        "the user document is not machine-owned: {user_source}"
    );
    let user_document = decode_document(&user).expect("the created user document satisfies v12");
    let generated_document =
        decode_document(&generated).expect("the created generated document satisfies v12");
    assert_eq!(
        user_document.runtime,
        mediapm_utils::value::Resolved::Explicit(
            mediapm_conductor::config::ConductorRuntimeConfig::default()
        ),
        "the user document states nothing the owner did not choose"
    );
    assert_eq!(
        generated_document.runtime.value().paths.conductor_step_outputs_dir,
        mediapm_utils::value::Resolved::Explicit(std::path::PathBuf::from("outputs")),
        "the generated document states the resolved step-output path"
    );
    assert!(!dir.path().join("config.ncl").exists(), "the legacy name is never created");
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

/// `run` announces its step-outputs run directory once, before the workflow.
///
/// The conductor allocates the folder before the run, so the announcement names
/// the exact `<outputs>/<unix_ms>` directory mediapm names too, through the same
/// shared wording and note formatter. Reading the first line from the real
/// binary's stdout proves the announcement precedes the work rather than only
/// compiling, and the single-occurrence count proves the end-of-run repeat is
/// gone.
#[test]
fn run_announces_the_step_outputs_run_before_the_workflow_line() {
    let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
    crate::write_conductor_config(dir.path(), crate::single_echo_doc("echo@v1", "default"));
    let root = dir.path().to_str().expect("artifact dir is utf-8");

    let run =
        run_binary(&["--no-use-instance-key-secret", "--conductor-dir", root, "run", "default"]);

    assert!(run.success, "`run` exited with failure; stderr: {}", run.stderr);
    let first = run
        .stdout
        .lines()
        .next()
        .unwrap_or_else(|| panic!("`run` printed nothing; stdout: {}", run.stdout));
    let announced = first.strip_prefix("\u{2192} step outputs: ").unwrap_or_else(|| {
        panic!("the first stdout line must be the step-outputs note; stdout: {}", run.stdout)
    });
    let announced = std::path::Path::new(announced);
    let outputs_root = dir.path().join("outputs");
    assert!(
        announced.starts_with(&outputs_root),
        "the announced run directory must live under the conductor outputs root: {}",
        announced.display(),
    );
    assert!(
        announced
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.parse::<u64>().is_ok()),
        "the run directory is named by a Unix millisecond: {}",
        announced.display(),
    );
    assert!(announced.is_dir(), "the announced directory must exist before the run");
    assert_eq!(
        run.stdout.matches("step outputs:").count(),
        1,
        "the run directory is announced once, never repeated at the end; stdout: {}",
        run.stdout,
    );
    let workflow_at = run
        .stdout
        .find("✓ workflow")
        .or_else(|| run.stdout.find("workflow '"))
        .unwrap_or_else(|| panic!("`run` printed no workflow line; stdout: {}", run.stdout));
    assert!(
        first.len() < workflow_at,
        "the run directory must precede the workflow line; stdout: {}",
        run.stdout,
    );
}

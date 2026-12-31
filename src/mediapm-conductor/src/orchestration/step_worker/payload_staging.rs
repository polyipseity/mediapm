//! Tests for the payload staging strategies a step may declare.
//!
//! Every step used to copy its tool's payload out of the CAS into its own
//! sandbox, so a workflow with sixteen steps wrote the same tool tree sixteen
//! times. The document's `payload_staging` decides what a step does instead:
//! execute from the provisioned tree, link that tree into the sandbox, or copy
//! it as before. These tests pin all three against one payload, and pin the
//! refusal that keeps a document with no usable root from running a tool.
//!
//! Every test drives the same stub binary the rest of the test support uses, so
//! the run-based tests execute on every platform rather than compiling out behind
//! unix-only gates.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mediapm_utils::dir_gate::DirGate;

use bytes::Bytes;
use mediapm_cas::{CasApi, Hash, InMemoryCas};

use crate::config::{
    CaptureKind, ConductorRuntimeConfig, OutputCaptureSpec, PayloadStaging, SaveMode, ToolRuntime,
    WorkflowStepSpec,
};
use crate::error::ConductorError;
use crate::orchestration::protocol::{
    StepExecutionBundle, StepExecutionRequest, UnifiedNickelDocument, UnifiedToolSpec,
};
use crate::provision::ProvisionCache;
use crate::runtime_env::{provisioned_payload_dir, write_generated_dotenv};
use crate::state::ConductorState;

use super::StepCancellation;
use super::executor::execute_step;
use super::sandbox::prepare_tool_payload;

/// The archive companion's directory key, which the provisioner unpacks.
fn companion_dir_key() -> String {
    format!("deps/ffmpeg/{}/", host_platform_dir())
}

/// The path inside the archive companion's tree that a flag names.
fn companion_file_path_key() -> String {
    format!("deps/ffmpeg/{}/ffmpeg", host_platform_dir())
}

/// The file companion's content-map key.
fn companion_binary_key() -> String {
    format!("deps/deno/{}/deno", host_platform_dir())
}

/// The argument the script echoes, so every strategy can be compared by bytes.
const ARGUMENT: &str = "payload-bytes";

/// The top-level payload directory this host executes from.
///
/// A provisioned payload carries every supported platform, and the linker keeps
/// only the host's directory, so a fixture has to put its tool where a real one
/// would be for the host it runs on.
fn host_platform_dir() -> &'static str {
    if cfg!(target_os = "macos") {
        "macos"
    } else if cfg!(target_os = "windows") {
        "windows"
    } else {
        "linux"
    }
}

/// The content-map key of the fixture tool.
///
/// The key carries the host's own executable suffix because the staged file is
/// the stub binary itself: a `.exe` on Windows, a bare name elsewhere. A real
/// provisioned payload is shaped the same way.
fn script_key() -> String {
    format!("{}/tool{}", host_platform_dir(), std::env::consts::EXE_SUFFIX)
}

/// The command parts that make the fixture tool write its arguments to
/// `downloads/out.txt`.
///
/// The stub selects its mode from these flags rather than from a shell, which is
/// the whole reason these fixtures no longer need unix-only gates.
fn echo_command_parts() -> Vec<String> {
    vec![
        "--mode".to_string(),
        "echo".to_string(),
        "--output".to_string(),
        "downloads/out.txt".to_string(),
    ]
}

/// The content-map key of the inlined companion script.
///
/// `inline_same_step_deps` copies a `SameStep` companion's payload into the
/// requester's content map under `deps/<tool id>/`, keeping the companion's own
/// key, so this is the shape a document carries when the executable it names is
/// a companion rather than the tool's own binary.
fn companion_key() -> String {
    format!("deps/companion/{}", script_key())
}

/// One run's filesystem: the conductor tmp root, the provisioned payload root,
/// and the CAS the payload was imported into.
struct Fixture {
    /// Kept alive for the whole test: the runtime root and the payload live
    /// under it. Read directly by a test that needs a path outside both.
    tmp: mediapm_utils::temp::ManagedTempDir,
    /// Runtime root handed to the worker as `conductor_tmp_dir`.
    ///
    /// Only the execution-based tests read it, and those drive a `#!/bin/sh`
    /// fixture, so they compile out on Windows.
    runtime_root: PathBuf,
    /// Tools root handed to the worker as `conductor_tools_dir`.
    tools_root: PathBuf,
    /// Directory the provisioner would have filled, derived from `tools_root`
    /// and the tool id exactly as the worker derives it.
    payload_root: PathBuf,
    /// Store the payload bytes were imported into.
    cas: Arc<InMemoryCas>,
    /// The shared provisioning cache a worker pool hands its steps.
    provision_cache: ProvisionCache<InMemoryCas>,
}

impl Fixture {
    /// Builds a fixture whose payload root already holds `linux/tool.sh`.
    async fn with_script() -> Self {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let runtime_root = tmp.path().join("runtime");
        let tools_root = tmp.path().join("tools");
        let payload_root = provisioned_payload_dir(&tools_root, "script");
        let cas = Arc::new(InMemoryCas::new());
        write_script(&payload_root);
        let script =
            std::fs::read(payload_root.join(script_key())).expect("the fixture script is readable");
        cas.put(Bytes::from(script)).await.expect("import the fixture script");
        let provision_cache = ProvisionCache::new(tools_root.clone(), Arc::clone(&cas), None);
        Self { tmp, runtime_root, tools_root, payload_root, cas, provision_cache }
    }

    /// The content map that names the fixture script, which is also the payload
    /// entry each strategy has to place where the command expects it.
    async fn content_map(&self) -> BTreeMap<String, String> {
        self.content_map_for(&[script_key()]).await
    }

    /// The content map naming each of `keys`, with the bytes each payload file
    /// holds imported into the CAS first.
    ///
    /// A real content map names every entry the payload root carries, so a test
    /// that gives a tool more than its own binary builds its map the same way
    /// the reconciler does.
    async fn content_map_for(&self, keys: &[String]) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        for key in keys {
            let bytes = std::fs::read(self.payload_root.join(key))
                .expect("the fixture payload file is readable");
            let hash = self.cas.put(Bytes::from(bytes)).await.expect("import the fixture payload");
            map.insert(key.clone(), hash.to_hex());
        }
        map
    }
}

/// Minimal fixture for hard-link staging: a payload root with the stub binary,
/// a tool spec that stages by hard link, and a gate the caller controls.
///
/// The temp dir is kept alive by the fixture; `runtime_root`, `cas`, `tool`, and
/// `gate` are the fields a test reads.
struct HardLinkFixture {
    _tmp: mediapm_utils::temp::ManagedTempDir,
    runtime_root: PathBuf,
    tools_root: PathBuf,
    cas: Arc<InMemoryCas>,
    provision_cache: ProvisionCache<InMemoryCas>,
    tool: UnifiedToolSpec,
    gate: Arc<DirGate>,
}

impl HardLinkFixture {
    /// Builds a fixture whose payload root holds the stub binary under its
    /// host key, staged by hard link.
    async fn new() -> Self {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let runtime_root = tmp.path().join("runtime");
        let tools_root = tmp.path().join("tools");
        let payload_root = provisioned_payload_dir(&tools_root, "script");
        write_script(&payload_root);
        let bytes =
            std::fs::read(payload_root.join(script_key())).expect("the fixture script is readable");
        let hash = Hash::from_content(&bytes);
        let content_map = BTreeMap::from([(script_key(), hash.to_hex())]);
        let tool = script_tool(content_map, PayloadStaging::HardLink);
        let cas = Arc::new(InMemoryCas::new());
        cas.put(Bytes::from(bytes)).await.expect("import the fixture script");
        let provision_cache = ProvisionCache::new(tools_root.clone(), Arc::clone(&cas), None);
        Self {
            _tmp: tmp,
            runtime_root,
            tools_root,
            cas,
            provision_cache,
            tool,
            gate: Arc::new(DirGate::new()),
        }
    }
}

/// Writes the fixture tool under its own key, executable where the platform
/// has a mode.
fn write_script(payload_root: &Path) -> PathBuf {
    write_script_at(payload_root, &script_key())
}

/// Writes the fixture tool under `key` as a copy of the stub binary.
///
/// A copy rather than a link, because a test asserts what the payload root holds
/// and a shared inode would let a staging bug corrupt the running stub.
fn write_script_at(payload_root: &Path, key: &str) -> PathBuf {
    write_payload_file(
        payload_root,
        key,
        &std::fs::read(mediapm_test_support::stub_tool_path())
            .expect("the stub binary is readable to build a fixture from"),
        true,
    )
}

/// Writes `bytes` at `key` under `payload_root`, executable where the platform
/// has a mode.
fn write_payload_file(payload_root: &Path, key: &str, bytes: &[u8], executable: bool) -> PathBuf {
    let path = payload_root.join(key);
    std::fs::create_dir_all(path.parent().expect("the payload path names a directory"))
        .expect("create the payload directory");
    std::fs::write(&path, bytes).expect("write the payload file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if executable {
            let mut permissions = std::fs::metadata(&path).expect("payload metadata").permissions();
            permissions.set_mode(permissions.mode() | 0o700);
            std::fs::set_permissions(&path, permissions).expect("make the payload executable");
        }
    }
    #[cfg(not(unix))]
    {
        let _ = executable;
    }
    path
}

/// Builds the tool spec a fixture runs under `staging`.
fn script_tool(content_map: BTreeMap<String, String>, staging: PayloadStaging) -> UnifiedToolSpec {
    UnifiedToolSpec {
        name: "script".to_string(),
        version: None,
        is_impure: false,
        max_concurrent_calls: None,
        max_retries: 0,
        inputs: BTreeMap::new(),
        default_inputs: BTreeMap::new(),
        command_parts: {
            let mut parts = vec![script_key()];
            parts.extend(echo_command_parts());
            parts.push(ARGUMENT.to_string());
            parts
        },
        success_codes: vec![0],
        execution_env_vars: BTreeMap::new(),
        literal_env_vars: BTreeMap::new(),
        outputs: BTreeMap::from([(
            "out".to_string(),
            OutputCaptureSpec {
                name: "out".to_string(),
                capture: crate::config::CaptureKind::parse_token("file:downloads/out.txt")
                    .expect("valid capture"),
                save: mediapm_utils::value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::value::Resolved::Explicit(false),
            },
        )]),
        tool_content_map: content_map,
        payload_staging: staging,
        builtin_id: None,
    }
}

/// Runs one `script` step against `fixture` and answers its bundle.
///
/// `variant` distinguishes each run's logical tool identity so that runs
/// comparing different staging topologies produce independent instance keys and
/// sandboxes.
async fn run_step(
    fixture: &Fixture,
    tool: UnifiedToolSpec,
    step_id: &str,
    variant: &str,
) -> Result<(StepExecutionBundle, PathBuf), ConductorError> {
    run_step_in(fixture, tool, step_id, variant, fixture.runtime_root.clone(), true).await
}

/// Runs one step with an explicit `conductor_tmp_dir`.
///
/// The payload directory comes from `conductor_tools_dir`, never from a
/// neighbouring temporary directory, so a test can put the two roots in
/// unrelated places and still expect the tool to run.
async fn run_step_in(
    fixture: &Fixture,
    tool: UnifiedToolSpec,
    step_id: &str,
    variant: &str,
    conductor_tmp_dir: PathBuf,
    provision_payload: bool,
) -> Result<(StepExecutionBundle, PathBuf), ConductorError> {
    let tool_id = format!("{}@{variant}", tool.name);
    if provision_payload {
        let target = provisioned_payload_dir(&fixture.tools_root, &tool_id);
        if !target.exists() {
            copy_tree(&fixture.payload_root, &target);
        }
    }
    let request = StepExecutionRequest {
        unified: Arc::new(UnifiedNickelDocument {
            tools: BTreeMap::from([(tool_id.clone(), tool)]),
            workflows: BTreeMap::new(),
            tool_content_hashes: BTreeSet::new(),
            external_data_policies: BTreeMap::new(),
            runtime: ConductorRuntimeConfig::default(),
        }),
        step: WorkflowStepSpec {
            id: step_id.to_string(),
            tool: tool_id,
            inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(Some(crate::config::StepRuntime {
                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
            })),
            depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
        },
        workflow_id: "test-workflow".to_string(),
        impure_timestamp: None,
        state_snapshot: Arc::new(ConductorState::new_empty()),
        outermost_config_dir: fixture.runtime_root.clone(),
        conductor_tmp_dir: conductor_tmp_dir.clone(),
        conductor_tools_dir: fixture.tools_root.clone(),
        runtime_gate: Arc::new(mediapm_utils::dir_gate::DirGate::new()),
        host_builtins: Arc::new(crate::tools::HostBuiltins::default()),
        step_outputs: Arc::new(BTreeMap::new()),
        required_output_names: BTreeSet::from(["out".to_string()]),
        force_rerun: false,
        instance_key_mode: crate::instance_key_secret::ResolvedSecretMode::Unkeyed,
        deadline: None,
    };
    let bundle =
        execute_step(&fixture.cas, &fixture.provision_cache, request, &StepCancellation::new())
            .await?;
    // The sandbox is named for the instance key, so the answer names the tree the
    // run actually used rather than whichever tree a directory scan finds first.
    let sandbox = conductor_tmp_dir.join("sandbox").join(super::sandbox::sanitize_for_path(
        &mediapm_cas::Hash::from_content(bundle.instance_key.to_string().as_bytes()).to_hex(),
    ));
    Ok((bundle, sandbox))
}

/// Copies a payload tree, preserving file contents and permissions.
///
/// A run addresses its tool by the conductor tool id, while the fixture
/// provisions one payload under `script`. Copying it to the id the run uses
/// keeps the fixture's tree and the real layout (`<tools>/<tool id>/payload`)
/// the same shape without provisioning twice.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create the copied payload directory");
    for entry in std::fs::read_dir(from).expect("the source payload is readable") {
        let entry = entry.expect("a payload entry is readable");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("the entry type is readable").is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copy a payload entry");
        }
    }
}

/// Reads the file the fixture script wrote, which is the run's observable
/// result under every strategy.
fn written_output(sandbox: &Path) -> Vec<u8> {
    std::fs::read(sandbox.join("downloads").join("out.txt"))
        .expect("the script writes its argument into the sandbox")
}

/// Reads one `NAME="value"` assignment out of a generated dotenv file.
fn generated_env_value(path: &Path, name: &str) -> String {
    let content = std::fs::read_to_string(path).expect("the generated dotenv is readable");
    for line in content.lines() {
        if let Some(value) = line.strip_prefix(&format!("{name}=")) {
            return value.trim_matches('"').to_string();
        }
    }
    panic!("the generated dotenv must name {name}:\n{content}");
}

/// `in_place` runs the tool where the provisioner put it.
///
/// The sandbox holds nothing from the content map — that is the whole point of
/// the strategy — while the command still resolves, so a step's inputs and
/// outputs keep their sandbox-relative names.
#[tokio::test]
async fn a_step_executes_the_provisioned_payload() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let tool = script_tool(content_map, PayloadStaging::InPlace);

    let (bundle, sandbox) =
        run_step(&fixture, tool, "in-place-step", "in-place").await.expect("the step runs");
    assert!(!bundle.cache_hit, "a first run of this work has no instance to reuse");
    assert!(
        !sandbox.join(host_platform_dir()).exists(),
        "an in-place step must not copy the payload into its sandbox",
    );
    assert_eq!(
        written_output(&sandbox),
        ARGUMENT.as_bytes(),
        "the payload binary must still run, or the strategy saved bytes by not working",
    );
    assert!(
        fixture.payload_root.join(script_key()).is_file(),
        "the provisioned payload has to survive the run it served",
    );
}

/// A step that uses a `.env.generated` payload path finds the payload
/// materialized before its process starts.
///
/// Sync writes the path without extracting anything, so the first step that
/// runs the tool is what makes it valid. The stub reads the env-named payload
/// file as its input: a process started before materialization could not copy
/// it, so the copied bytes prove the ordering.
#[tokio::test]
async fn a_step_using_a_generated_env_path_has_its_payload_materialized_first() {
    let fixture = Fixture::with_script().await;
    let variant = "generated-env-path";
    let tool_id = format!("script@{variant}");
    let data_key = format!("{}/data.txt", host_platform_dir());
    let data: &[u8] = b"payload the generated env var names";
    let data_hash = fixture
        .cas
        .put(Bytes::from_static(b"payload the generated env var names"))
        .await
        .expect("import the payload data");
    let script_bytes =
        std::fs::read(fixture.payload_root.join(script_key())).expect("read the fixture script");
    let content_map = BTreeMap::from([
        (script_key(), Hash::from_content(&script_bytes).to_hex()),
        (data_key, data_hash.to_hex()),
    ]);
    let runtimes = BTreeMap::from([(
        tool_id,
        ToolRuntime {
            content_map: mediapm_utils::value::Resolved::Explicit(content_map.clone()),
            ..ToolRuntime::default()
        },
    )]);
    std::fs::create_dir_all(&fixture.runtime_root).expect("create the runtime root");
    write_generated_dotenv(
        &fixture.runtime_root.join(crate::runtime_env::RUNTIME_DOTENV_GENERATED_FILE_NAME),
        &fixture.tools_root,
        &runtimes,
    )
    .expect("write the generated dotenv");
    let env_name = format!("MEDIAPM_SCRIPT_{}", host_platform_dir().to_uppercase());
    let env_path = generated_env_value(
        &fixture.runtime_root.join(crate::runtime_env::RUNTIME_DOTENV_GENERATED_FILE_NAME),
        &env_name,
    );
    assert!(
        !Path::new(&env_path).exists(),
        "sync must not materialize the payload a generated env path names",
    );

    let mut tool = script_tool(content_map, PayloadStaging::InPlace);
    tool.command_parts = vec![
        script_key(),
        "--mode".to_string(),
        "copy".to_string(),
        "-i".to_string(),
        format!("${{env.{env_name}}}"),
        "out.txt".to_string(),
    ];
    tool.execution_env_vars = BTreeMap::from([(env_name, env_path.clone())]);
    tool.literal_env_vars = tool.execution_env_vars.clone();
    tool.outputs = BTreeMap::from([(
        "out".to_string(),
        OutputCaptureSpec {
            name: "out".to_string(),
            capture: CaptureKind::parse_token("file:out.txt").expect("valid capture"),
            save: mediapm_utils::value::Resolved::Explicit(SaveMode::True),
            allow_empty: mediapm_utils::value::Resolved::Explicit(false),
        },
    )]);

    let (_bundle, sandbox) = run_step_in(
        &fixture,
        tool,
        "generated-env-path-step",
        variant,
        fixture.runtime_root.clone(),
        false,
    )
    .await
    .expect("the step runs with the generated env path");

    assert!(Path::new(&env_path).is_file(), "the step materialized the path the env names");
    assert_eq!(
        std::fs::read(sandbox.join("out.txt")).expect("read the copied output"),
        data,
        "the process must read the env-named payload it was started with",
    );
}

/// The payload directory is found even when the temporary root is elsewhere.
///
/// Deriving the tools root from `conductor_tmp_dir`'s parent would work only
/// while the two are siblings. This run puts them in unrelated trees, so a
/// derived path that guessed from the temp root would resolve to a directory
/// that does not exist and the step would fail.
#[tokio::test]
async fn a_tools_root_apart_from_the_tmp_root_is_still_found() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let tool = script_tool(content_map, PayloadStaging::InPlace);
    let unrelated = mediapm_utils::temp::output_dir().expect("artifact dir");

    let (_bundle, sandbox) = run_step_in(
        &fixture,
        tool,
        "split-root-step",
        "split-root",
        unrelated.path().join("runtime"),
        true,
    )
    .await
    .expect("the payload is found through the tools root, not the temp root");

    assert_eq!(
        written_output(&sandbox),
        ARGUMENT.as_bytes(),
        "the provisioned payload binary must run from the tools root",
    );
}

/// A relative output path stays relative to the sandbox under `in_place`.
///
/// The tool's working directory is the sandbox, not the payload root: a tool
/// that wrote `downloads/x` next to its own binary would put run output inside
/// the provisioned tree, where the next step would find it.
#[tokio::test]
async fn a_relative_output_still_lands_in_the_sandbox() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let tool = script_tool(content_map, PayloadStaging::InPlace);

    let (_bundle, sandbox) = run_step(&fixture, tool, "relative-output-step", "relative-output")
        .await
        .expect("the step runs");
    assert_eq!(written_output(&sandbox), ARGUMENT.as_bytes());
    assert!(
        !fixture.payload_root.join("downloads").exists(),
        "the payload directory must not collect the run's outputs",
    );
}

/// A closed gate must refuse hard-link staging instead of re-creating the
/// runtime tmp tree its owner already removed.
///
/// `link_to_sandbox` creates `{conductor_tmp_dir}/sandbox/<key>`, so running it
/// outside the gate resurrects `tmp` after `Conductor::drop` removed it. That is
/// the leftover `mediapm-output-*/tmp` the Windows janitor reported in run
/// 46631891458, where the removal itself had succeeded.
#[tokio::test]
async fn a_closed_gate_refuses_payload_linking_instead_of_recreating_the_tmp_tree() {
    let fixture = HardLinkFixture::new().await;
    let sandbox = fixture.runtime_root.join("sandbox").join("instance");
    std::fs::create_dir_all(&sandbox).expect("create the sandbox");
    fixture.gate.close();

    let error = prepare_tool_payload(
        &fixture.cas,
        &fixture.provision_cache,
        &fixture.tool,
        "script",
        &fixture.tools_root,
        &sandbox,
        &fixture.gate,
        None,
        &StepCancellation::new(),
    )
    .await
    .expect_err("a closed gate must refuse the link");

    assert!(
        error.to_string().contains("could not link its payload"),
        "the refusal must name the staging: {error}"
    );
    let entries = std::fs::read_dir(&sandbox)
        .expect("the sandbox is readable after the refusal")
        .collect::<Result<Vec<_>, _>>()
        .expect("the sandbox entries are readable after the refusal");
    assert!(
        entries.is_empty(),
        "a refused link must leave no file behind in {}: {:?}",
        sandbox.display(),
        entries.iter().map(std::fs::DirEntry::file_name).collect::<Vec<_>>()
    );
}

/// A step records the inputs its command staged, and nothing else.
///
/// `materialized_inputs` used to be a copy of the tool's content map — the
/// payload the provisioner handed the step — which no command ever read as an
/// input. What a selector stages is the fact the record exists for: the
/// destination in the sandbox and the object whose bytes were written there.
#[tokio::test]
async fn a_step_records_the_inputs_its_command_stages() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let first_hash = fixture
        .cas
        .put(Bytes::from_static(b"first-staged-bytes"))
        .await
        .expect("import the first input");
    let second_hash = fixture
        .cas
        .put(Bytes::from_static(b"second-staged-bytes"))
        .await
        .expect("import the second input");
    let mut tool = script_tool(content_map, PayloadStaging::InPlace);
    let mut command_parts = vec![script_key()];
    command_parts.extend(echo_command_parts());
    command_parts.push(format!("${{external_data.{first_hash}:file(inputs/first.bin)}}"));
    command_parts.push(format!("${{external_data.{second_hash}:file(inputs/second.bin)}}"));
    tool.command_parts = command_parts;

    let (bundle, _sandbox) =
        run_step(&fixture, tool, "staged-input-step", "staged-input").await.expect("the step runs");

    assert_eq!(
        bundle.instance.materialized_inputs,
        BTreeMap::from([
            ("inputs/first.bin".to_string(), first_hash),
            ("inputs/second.bin".to_string(), second_hash),
        ]),
        "the record must name the destinations the command staged at and the objects staged \
         there, and carry no entry from the tool content map",
    );
}

/// A hard-linked payload is the same file as the provisioned one.
///
/// The strategy exists to keep the payload out of the CAS-read path per step:
/// a link costs an entry, a copy costs the bytes.
#[tokio::test]
async fn a_hard_linked_payload_shares_the_payload_inode() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let tool = script_tool(content_map, PayloadStaging::HardLink);

    let (_bundle, sandbox) =
        run_step(&fixture, tool, "hard-link-step", "hard-link").await.expect("the step runs");
    let staged = sandbox.join(script_key());
    let provisioned =
        provisioned_payload_dir(&fixture.tools_root, "script@hard-link").join(script_key());
    // Identity is read from the filesystem, not from a write through the link:
    // overwriting a provisioned executable invalidates its macOS code signature.
    assert!(
        same_file::is_same_file(&staged, &provisioned).expect("both payload paths exist"),
        "a hard-linked payload is one file under two names",
    );
    assert_eq!(written_output(&sandbox), ARGUMENT.as_bytes());
}

/// An archive payload is unpacked into the payload root once, not per step.
///
/// The content map names a directory key, which the `copy` strategy unpacks into
/// the sandbox on every step. Under `hard_link` the provisioner's unpacked tree
/// is linked, so a second step extracts nothing and both sandboxes hold the same
/// file.
#[tokio::test]
async fn an_archive_payload_is_unpacked_once() {
    let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
    let runtime_root = tmp.path().join("runtime");
    let tools_root = tmp.path().join("tools");
    let payload_root = provisioned_payload_dir(&tools_root, "script");
    let cas = Arc::new(InMemoryCas::new());
    let stub_bytes = std::fs::read(mediapm_test_support::stub_tool_path())
        .expect("the stub binary is readable to build a fixture from");

    // What the provisioner leaves behind for a directory key: the archive is
    // unpacked under the key's relative directory.
    let archive =
        make_zip(&[(&format!("tool{}", std::env::consts::EXE_SUFFIX), stub_bytes.as_slice())]);
    let archive_hash = cas.put(Bytes::from(archive.clone())).await.expect("import the archive");
    mediapm_conductor_builtin_archive::unpack_zip_bytes_to_directory(
        &archive,
        &payload_root.join(host_platform_dir()),
    )
    .expect("unpack the payload the provisioner would have unpacked");
    write_payload_file(&payload_root, &script_key(), &stub_bytes, true);
    let fixture = Fixture {
        provision_cache: ProvisionCache::new(tools_root.clone(), Arc::clone(&cas), None),
        tmp,
        runtime_root,
        tools_root,
        payload_root,
        cas,
    };
    let dir_key = format!("{}/", host_platform_dir());
    let content_map = BTreeMap::from([(dir_key, archive_hash.to_hex())]);

    for step_id in ["archive-step-a", "archive-step-b"] {
        let tool = script_tool(content_map.clone(), PayloadStaging::HardLink);
        let (_bundle, sandbox) =
            run_step(&fixture, tool, step_id, step_id).await.expect("the step runs");
        let staged = sandbox.join(script_key());
        let run_root = provisioned_payload_dir(&fixture.tools_root, &format!("script@{step_id}"));
        let provisioned = run_root.join(script_key());
        // File identity is checked without writing through the link: overwriting
        // an executable after macOS has run it invalidates the kernel's
        // code-signature trust, and the next launch is killed with SIGKILL.
        assert!(
            same_file::is_same_file(&staged, &provisioned).expect("both payload paths exist"),
            "step {step_id} has to link the unpacked payload rather than extract it again, so \
             the staged and provisioned tools must be one file",
        );
        assert_eq!(written_output(&sandbox), ARGUMENT.as_bytes());
        let entries = std::fs::read_dir(run_root.join(host_platform_dir()))
            .expect("the run's payload directory is readable")
            .count();
        assert_eq!(entries, 1, "step {step_id} must not add anything to the payload tree");
    }
}

/// All three strategies produce the same bytes, by the topology each declares.
///
/// This is the test that keeps `copy` honest: it stays in the enum, so a
/// strategy that misbehaves on a platform still has a covered alternative, and
/// every alternative has to produce what `copy` produced.
#[tokio::test]
async fn payload_staging_matrix() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let stub_bytes = std::fs::read(mediapm_test_support::stub_tool_path())
        .expect("the stub binary is readable to build a fixture from");
    // Warm the CAS with the same bytes every strategy will see.
    fixture.cas.put(Bytes::from(stub_bytes.clone())).await.expect("import script");

    let mut produced: Vec<(PayloadStaging, Vec<u8>)> = Vec::new();
    for (index, staging) in
        [PayloadStaging::InPlace, PayloadStaging::HardLink, PayloadStaging::Copy]
            .into_iter()
            .enumerate()
    {
        let tool = script_tool(content_map.clone(), staging);
        let step_id = format!("matrix-step-{index}");
        let (bundle, sandbox) =
            run_step(&fixture, tool, &step_id, staging.as_str()).await.expect("the step runs");
        let staged = sandbox.join(script_key());

        match staging {
            PayloadStaging::InPlace => {
                assert!(!staged.exists(), "in_place writes nothing into the sandbox for the tool");
            }
            PayloadStaging::HardLink => {
                let provisioned = provisioned_payload_dir(
                    &fixture.tools_root,
                    &format!("script@{}", staging.as_str()),
                )
                .join(script_key());
                assert!(
                    same_file::is_same_file(&staged, &provisioned)
                        .expect("both payload paths exist"),
                    "hard_link shares the provisioned file",
                );
            }
            PayloadStaging::Copy => {
                assert_eq!(
                    std::fs::read(&staged).expect("the copy is readable"),
                    stub_bytes.as_slice(),
                    "copy writes the content map into the sandbox",
                );
                let provisioned = fixture.payload_root.join(script_key());
                assert!(
                    !same_file::is_same_file(&staged, &provisioned)
                        .expect("both payload paths exist"),
                    "copy must not share the provisioned file",
                );
            }
        }

        assert!(
            bundle.instance.outputs.contains_key("out"),
            "every strategy has to capture the declared output, not only run the tool",
        );
        produced.push((staging, written_output(&sandbox)));
    }

    let (_, expected) = produced.first().expect("the matrix runs at least once").clone();
    for (staging, bytes) in &produced {
        assert_eq!(
            *bytes, expected,
            "{staging:?} has to produce the bytes every other strategy produces",
        );
    }
}

/// An inlined companion stages like the tool's own payload under every
/// strategy.
///
/// `inline_same_step_deps` copies a `SameStep` companion's payload into the
/// requester's content map under `deps/<tool id>/`, and a requester whose
/// executable is a companion names that key in `command_parts[0]`. A strategy
/// that resolved only the tool's own entries would leave the companion
/// unreachable, and the step would fail with "not found" for a payload the
/// document had declared.
#[tokio::test]
async fn a_deps_prefixed_payload_stages_under_every_strategy() {
    let fixture = Fixture::with_script().await;
    write_script_at(&fixture.payload_root, &companion_key());
    let content_map = fixture.content_map_for(&[script_key(), companion_key()]).await;

    let mut produced: Vec<(PayloadStaging, Vec<u8>)> = Vec::new();
    for staging in [PayloadStaging::InPlace, PayloadStaging::HardLink, PayloadStaging::Copy] {
        let mut tool = script_tool(content_map.clone(), staging);
        tool.command_parts[0].clone_from(&companion_key());
        let step_id = format!("deps-step-{}", staging.as_str());
        let (bundle, sandbox) = run_step(&fixture, tool, &step_id, &step_id)
            .await
            .expect("the step runs with its companion payload");
        let staged = sandbox.join(companion_key());

        match staging {
            PayloadStaging::InPlace => assert!(
                !sandbox.join("deps").exists(),
                "an in-place step runs the companion where the provisioner put it",
            ),
            PayloadStaging::HardLink => {
                let provisioned =
                    provisioned_payload_dir(&fixture.tools_root, &format!("script@{step_id}"))
                        .join(companion_key());
                assert!(
                    same_file::is_same_file(&staged, &provisioned)
                        .expect("both payload paths exist"),
                    "a hard-linked payload is one file under two names",
                );
            }
            PayloadStaging::Copy => {
                let stub = std::fs::read(mediapm_test_support::stub_tool_path())
                    .expect("the stub is readable");
                assert_eq!(
                    std::fs::read(&staged).expect("the copied companion is readable"),
                    stub,
                    "copy writes the companion into the sandbox",
                );
                let provisioned = fixture.payload_root.join(companion_key());
                assert!(
                    !same_file::is_same_file(&staged, &provisioned)
                        .expect("both payload paths exist"),
                    "copy must not share the provisioned file",
                );
            }
        }

        assert!(
            bundle.instance.outputs.contains_key("out"),
            "{staging:?} has to run the companion and capture the declared output",
        );
        produced.push((staging, written_output(&sandbox)));
    }

    let (_, expected) = produced.first().expect("the matrix runs at least once").clone();
    for (staging, bytes) in &produced {
        assert_eq!(*bytes, expected, "{staging:?} has to produce the bytes its companions produce");
    }
}

/// Reads the argument vector the fixture tool recorded.
///
/// The argument-writing tool puts one argument per line, so the comparison can
/// say which argument resolved where instead of only that some argument did.
fn recorded_arguments(sandbox: &Path) -> Vec<String> {
    let text = String::from_utf8(written_output(sandbox))
        .expect("the fixture script writes its arguments as text");
    text.lines().map(str::to_string).collect()
}

/// Builds a fixture whose payload root holds the tool and both shapes of
/// inlined companion: an archive unpacked under a directory key, and a file
/// under a file key.
///
/// The two argument spellings the fixture feeds the tool are the ones
/// `mediapm`'s yt-dlp spec emits (`--ffmpeg-location deps/ffmpeg/<os>/ffmpeg`
/// and `--js-runtimes deno:deps/deno/<os>/deno`). They are spelled out here
/// because this crate cannot depend on `mediapm` to import them, so a change to
/// those spellings has to be mirrored here.
///
/// These are the two shapes a reconciled content map carries, and a flag that
/// names a path inside an unpacked archive is the case a key-by-key comparison
/// would miss.
async fn fixture_with_companions() -> (Fixture, BTreeMap<String, String>) {
    let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
    let runtime_root = tmp.path().join("runtime");
    let tools_root = tmp.path().join("tools");
    let payload_root = provisioned_payload_dir(&tools_root, "script");
    let cas = Arc::new(InMemoryCas::new());

    let stub_bytes = std::fs::read(mediapm_test_support::stub_tool_path())
        .expect("the stub binary is readable to build a fixture from");
    write_payload_file(&payload_root, &script_key(), &stub_bytes, true);
    // The provisioner unpacks an archive source under its directory key, so the
    // path a flag names inside it exists before any step runs.
    let archive = make_zip(&[("ffmpeg", b"companion-binary")]);
    let archive_hash = cas.put(Bytes::from(archive)).await.expect("import the archive");
    write_payload_file(&payload_root, &companion_file_path_key(), b"companion-binary", true);

    let deno_bytes = b"deno-binary";
    let deno_hash = cas.put(Bytes::from_static(deno_bytes)).await.expect("import the deno bytes");
    write_payload_file(&payload_root, &companion_binary_key(), deno_bytes, true);

    let tool_hash = cas.put(Bytes::from(stub_bytes)).await.expect("import the tool body");
    let content_map = BTreeMap::from([
        (script_key(), tool_hash.to_hex()),
        (companion_dir_key(), archive_hash.to_hex()),
        (companion_binary_key(), deno_hash.to_hex()),
    ]);
    (
        Fixture {
            provision_cache: ProvisionCache::new(tools_root.clone(), Arc::clone(&cas), None),
            tmp,
            runtime_root,
            tools_root,
            payload_root,
            cas,
        },
        content_map,
    )
}

/// Builds the tool whose arguments name both companion shapes the way the
/// yt-dlp spec does: one as a bare path, one inside a `<runtime>:<path>` pair.
fn companion_argument_tool(
    content_map: BTreeMap<String, String>,
    staging: PayloadStaging,
) -> UnifiedToolSpec {
    let mut tool = script_tool(content_map, staging);
    let mut parts = vec![script_key()];
    parts.extend(echo_command_parts());
    parts.extend([
        "--ffmpeg-location".to_string(),
        companion_file_path_key(),
        "--js-runtimes".to_string(),
        format!("deno:{}", companion_binary_key()),
        "--marker".to_string(),
        "tail".to_string(),
    ]);
    tool.command_parts = parts;
    tool
}

/// `in_place` names every companion under the payload root.
///
/// A companion is named by an *argument*, not by the executable, and the sandbox
/// no longer holds the `deps/` tree it once did. A step that left those values
/// relative would hand the tool a path that does not exist, and the failure would
/// report itself as the tool's rather than as the document's.
#[tokio::test]
async fn an_in_place_step_names_its_companions_absolutely() {
    let (fixture, content_map) = fixture_with_companions().await;
    let tool = companion_argument_tool(content_map, PayloadStaging::InPlace);
    let (bundle, sandbox) = run_step(&fixture, tool, "companions-in-place", "companions-in-place")
        .await
        .expect("the step runs with its companions");

    let root = provisioned_payload_dir(&fixture.tools_root, "script@companions-in-place")
        .to_string_lossy()
        .into_owned();
    assert_eq!(
        recorded_arguments(&sandbox),
        vec![
            "--ffmpeg-location".to_string(),
            format!("{root}/{}", companion_file_path_key()),
            "--js-runtimes".to_string(),
            format!("deno:{root}/{}", companion_binary_key()),
            "--marker".to_string(),
            "tail".to_string(),
        ],
        "an in-place step has to name each companion under the payload root, and has to leave a \
         value that names no payload entry alone",
    );
    assert!(
        !sandbox.join("deps").exists(),
        "in_place still must not copy any part of the payload into the sandbox",
    );
    assert!(
        bundle.instance.outputs.contains_key("out"),
        "the step has to run and capture its declared output",
    );
}

/// `hard_link` keeps the arguments the document wrote.
///
/// The tree is in the sandbox under exactly those names, so rewriting them would
/// point the tool at the provisioned tree instead of the staged one — and would
/// make the two strategies indistinguishable in the recorded arguments.
#[tokio::test]
async fn a_hard_link_step_keeps_its_companion_arguments_relative() {
    let (fixture, content_map) = fixture_with_companions().await;
    let tool = companion_argument_tool(content_map, PayloadStaging::HardLink);
    let (_bundle, sandbox) =
        run_step(&fixture, tool, "companions-hard-link", "companions-hard-link")
            .await
            .expect("the step runs with its companions");

    assert_eq!(
        recorded_arguments(&sandbox),
        vec![
            "--ffmpeg-location".to_string(),
            companion_file_path_key(),
            "--js-runtimes".to_string(),
            format!("deno:{}", companion_binary_key()),
            "--marker".to_string(),
            "tail".to_string(),
        ],
        "a hard-linked step resolves the companions the document named, unchanged",
    );
    assert!(
        sandbox.join(companion_binary_key()).is_file(),
        "hard_link puts the companion tree in the sandbox under the key the document used",
    );
}

/// The payload root a qualifier writes, spelled the way it writes it.
///
/// `pre_qualify_payload_arguments` joins the root and the matched key with a
/// forward slash, while the root itself comes from `Path` display, so on Windows
/// it carries backslashes. Deriving the prefix from the same helper keeps the
/// expectation platform-correct instead of hard-coding a POSIX spelling.
fn qualified_root(tools_dir: &Path) -> String {
    let root = provisioned_payload_dir(tools_dir, "script").to_string_lossy().into_owned();
    root.trim_end_matches(['/', '\\']).to_string()
}

/// A comma-separated list of companions resolves every member.
///
/// A document may name several paths in one argument, and a comma ends one path
/// and begins the next, so a matcher that only accepted a separator before a
/// path would resolve the second member and leave the first relative.
#[tokio::test]
async fn a_comma_separated_list_of_companions_is_fully_qualified() {
    let (_fixture, content_map) = fixture_with_companions().await;
    let tools_dir = Path::new("/tools");
    let mut tool = companion_argument_tool(content_map, crate::config::PayloadStaging::InPlace);
    tool.command_parts = vec![
        script_key(),
        "--paths".to_string(),
        format!("{},{}", companion_file_path_key(), companion_binary_key()),
    ];

    let spec = tool.clone();
    super::sandbox::pre_qualify_payload_arguments(
        &mut tool.command_parts,
        &spec,
        "script",
        tools_dir,
    );

    let root = qualified_root(tools_dir);
    assert_eq!(
        tool.command_parts[2],
        format!("{root}/{},{root}/{}", companion_file_path_key(), companion_binary_key()),
        "both members of a separated list name payload entries and both have to resolve",
    );
}

/// A value that names only a directory above a payload entry resolves too.
///
/// A tool takes a directory where another takes a file, so a value that spells
/// `deps/ffmpeg/<os>` — a tree the payload holds but the content map does not
/// name as a key — still has to point at the payload rather than at a sandbox the
/// `in_place` strategy left empty.
#[tokio::test]
async fn a_directory_that_holds_payload_entries_is_qualified() {
    let (_fixture, content_map) = fixture_with_companions().await;
    let tools_dir = Path::new("/tools");
    let mut tool = companion_argument_tool(content_map, crate::config::PayloadStaging::InPlace);
    let directory = format!("deps/ffmpeg/{}", host_platform_dir());
    tool.command_parts = vec![script_key(), "--dir".to_string(), directory.clone()];

    let spec = tool.clone();
    super::sandbox::pre_qualify_payload_arguments(
        &mut tool.command_parts,
        &spec,
        "script",
        tools_dir,
    );

    assert_eq!(
        tool.command_parts[2],
        format!("{}/{directory}", qualified_root(tools_dir)),
        "a directory the payload holds has to resolve under the payload root",
    );
}

/// A companion spelled with backslashes resolves as the same tree.
///
/// Windows accepts both spellings of a separator, and a document written for it
/// may use either, so matching has to read the two the same way — while leaving
/// every byte of a value it does not rewrite exactly as written.
#[tokio::test]
async fn a_backslash_spelled_companion_is_qualified() {
    let (_fixture, content_map) = fixture_with_companions().await;
    let tools_dir = Path::new("/tools");
    let mut tool = companion_argument_tool(content_map, crate::config::PayloadStaging::InPlace);
    let spelled = companion_binary_key().replace('/', "\\");
    tool.command_parts = vec![script_key(), "--runtime".to_string(), spelled];

    let spec = tool.clone();
    super::sandbox::pre_qualify_payload_arguments(
        &mut tool.command_parts,
        &spec,
        "script",
        tools_dir,
    );

    assert_eq!(
        tool.command_parts[2],
        format!("{}/{}", qualified_root(tools_dir), companion_binary_key()),
        "a backslash-spelled companion names the same payload entry and has to resolve",
    );
}

/// A drive-relative path is left alone.
///
/// `C:deps/deno/...` names a path relative to the working directory of the `C:`
/// drive, so the colon belongs to the path and not to a value separator.
/// Resolving it against the payload root would point the tool at a different
/// absolute path than the document meant.
#[tokio::test]
async fn a_drive_relative_path_is_not_qualified() {
    let (_fixture, content_map) = fixture_with_companions().await;
    let tools_dir = Path::new("/tools");
    let mut tool = companion_argument_tool(content_map, crate::config::PayloadStaging::InPlace);
    let drive_relative = format!("C:{}", companion_binary_key());
    tool.command_parts = vec![script_key(), "--runtime".to_string(), drive_relative.clone()];

    let spec = tool.clone();
    super::sandbox::pre_qualify_payload_arguments(
        &mut tool.command_parts,
        &spec,
        "script",
        tools_dir,
    );

    assert_eq!(
        tool.command_parts[2], drive_relative,
        "a drive-relative value names a path of its own and must not be rewritten",
    );
}

/// The staging step itself is platform-neutral, and this pins each strategy's
/// topology without executing anything.
///
/// The execution-based tests above drive a `#!/bin/sh` fixture, so they compile
/// out on Windows. The step that decides what the sandbox holds is not platform
/// specific, so it is checked here on every platform: `copy` writes the content
/// map, `in_place` writes nothing into the sandbox, and `hard_link` stages the
/// payload without going through the CAS.
#[tokio::test]
async fn payload_staging_prepares_the_sandbox_on_every_platform() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let stub_bytes = std::fs::read(mediapm_test_support::stub_tool_path())
        .expect("the stub binary is readable to build a fixture from");

    for staging in [PayloadStaging::InPlace, PayloadStaging::HardLink, PayloadStaging::Copy] {
        let tool = script_tool(content_map.clone(), staging);
        let sandbox = fixture.tmp.path().join(format!("sandbox-{}", staging.as_str()));
        std::fs::create_dir_all(&sandbox).expect("create the sandbox");
        let gate = Arc::new(mediapm_utils::dir_gate::DirGate::new());
        let _guard = prepare_tool_payload(
            &fixture.cas,
            &fixture.provision_cache,
            &tool,
            "script",
            &fixture.tools_root,
            &sandbox,
            &gate,
            None, // no run deadline
            &StepCancellation::new(),
        )
        .await
        .expect("staging a payload root this fixture holds succeeds");
        let staged = sandbox.join(script_key());
        match staging {
            PayloadStaging::InPlace => assert!(
                !staged.exists(),
                "in_place stages nothing: the tool runs where the provisioner put it",
            ),
            PayloadStaging::HardLink => assert_eq!(
                std::fs::read(&staged).expect("the linked payload is readable"),
                stub_bytes.as_slice(),
                "hard_link stages the payload bytes into the sandbox",
            ),
            PayloadStaging::Copy => assert_eq!(
                std::fs::read(&staged).expect("the copied payload is readable"),
                stub_bytes.as_slice(),
                "copy stages the payload bytes into the sandbox",
            ),
        }
    }
}

/// A missing or stale payload root is materialized on demand.
///
/// The directory is derived from the tools root and the tool id. Demand
/// materialization builds it from the document's content map the first time a
/// step needs it, so a run that never touched the tool costs nothing; a file
/// squatting on the entry path is a stale entry the provisioner replaces
/// rather than a reason to fail the step.
#[tokio::test]
async fn a_missing_or_stale_payload_root_is_materialized_on_demand() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let gate = Arc::new(mediapm_utils::dir_gate::DirGate::new());

    for staging in [PayloadStaging::InPlace, PayloadStaging::HardLink] {
        let tool = script_tool(content_map.clone(), staging);
        let tool_id = format!("script@demand-{}", staging.as_str());
        let sandbox = fixture.tmp.path().join(format!("demand-sandbox-{}", staging.as_str()));
        std::fs::create_dir_all(&sandbox).expect("create the sandbox");
        let root = provisioned_payload_dir(&fixture.tools_root, &tool_id);

        let guard = prepare_tool_payload(
            &fixture.cas,
            &fixture.provision_cache,
            &tool,
            &tool_id,
            &fixture.tools_root,
            &sandbox,
            &gate,
            None, // no run deadline
            &StepCancellation::new(),
        )
        .await
        .expect("a missing payload root is materialized before the step runs")
        .expect("a hash-valued content map yields a guard");
        assert!(root.join(script_key()).is_file(), "the {staging:?} payload was materialized");
        drop(guard);

        std::fs::remove_dir_all(&root).expect("remove the materialized payload");
        std::fs::write(&root, b"not a directory").expect("plant a stale entry");
        let guard = prepare_tool_payload(
            &fixture.cas,
            &fixture.provision_cache,
            &tool,
            &tool_id,
            &fixture.tools_root,
            &sandbox,
            &gate,
            None, // no run deadline
            &StepCancellation::new(),
        )
        .await
        .expect("a stale entry is replaced, not reported as the tool's failure")
        .expect("a hash-valued content map yields a guard");
        assert!(root.is_dir(), "the {staging:?} stale entry became a payload directory");
        assert!(root.join(script_key()).is_file(), "the {staging:?} payload is complete again");
        drop(guard);
    }
}

/// Demand materialization keys on the identity the run addresses, not on the
/// spec's display name.
///
/// The conductor tool id is the key of the tools map, and the provisioner lays
/// out `<tools>/<sanitized tool id>/payload`. A spec's `name` is a display
/// field: a document may key a tool as `script@other-key` while its name says
/// `script`. Materializing under the name would run the step from another
/// tool's tree; materializing under the addressed id builds a separate entry.
#[tokio::test]
async fn a_tool_materializes_under_the_identity_the_run_addresses() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let tool = script_tool(content_map, PayloadStaging::InPlace);
    let gate = Arc::new(mediapm_utils::dir_gate::DirGate::new());
    let sandbox = fixture.tmp.path().join("identity-split-sandbox");
    std::fs::create_dir_all(&sandbox).expect("create the sandbox");

    let owned = prepare_tool_payload(
        &fixture.cas,
        &fixture.provision_cache,
        &tool,
        "script",
        &fixture.tools_root,
        &sandbox,
        &gate,
        None,
        &StepCancellation::new(),
    )
    .await
    .expect("the payload under the tool's own id is usable")
    .expect("a hash-valued content map yields a guard");
    assert_eq!(
        owned.as_ref(),
        provisioned_payload_dir(&fixture.tools_root, "script"),
        "the guard names the entry the id addresses"
    );

    let other = prepare_tool_payload(
        &fixture.cas,
        &fixture.provision_cache,
        &tool,
        "script@other-key",
        &fixture.tools_root,
        &sandbox,
        &gate,
        None, // no run deadline
        &StepCancellation::new(),
    )
    .await
    .expect("the addressed identity is materialized from CAS, not borrowed from `script`")
    .expect("a hash-valued content map yields a guard");
    let other_dir = provisioned_payload_dir(&fixture.tools_root, "script@other-key");
    assert_eq!(other.as_ref(), other_dir, "the guard names the addressed identity's entry");
    assert!(
        other_dir.join(script_key()).is_file(),
        "the addressed identity owns a complete payload of its own"
    );
}

/// A payload root that exists but lacks a declared entry fails the step.
///
/// Executing whatever happens to be there is the failure this refuses: the tool
/// would run with the wrong tree behind it, and the run would report a tool
/// defect rather than a document one. The entry is materialized from CAS first
/// and then damaged, which is the state the completeness check exists for: the
/// metadata still names the entry, so the fast path hands it back and only the
/// per-entry check can notice the file is gone.
#[tokio::test]
async fn strict_an_incomplete_payload_root_fails_before_execution() {
    let fixture = Fixture::with_script().await;
    let content_map = fixture.content_map().await;
    let tool_name = "script-without-the-script";
    let tool_id = format!("{tool_name}@strict-incomplete");
    let tool = script_tool(content_map, PayloadStaging::InPlace);
    let gate = Arc::new(mediapm_utils::dir_gate::DirGate::new());
    let sandbox = fixture.tmp.path().join("incomplete-sandbox");
    std::fs::create_dir_all(&sandbox).expect("create the sandbox");
    let root = provisioned_payload_dir(&fixture.tools_root, &tool_id);

    let guard = prepare_tool_payload(
        &fixture.cas,
        &fixture.provision_cache,
        &tool,
        &tool_id,
        &fixture.tools_root,
        &sandbox,
        &gate,
        None,
        &StepCancellation::new(),
    )
    .await
    .expect("the payload is materialized on demand")
    .expect("a hash-valued content map yields a guard");
    assert!(root.join(script_key()).is_file(), "the first call built the entry");
    std::fs::remove_file(root.join(script_key())).expect("remove the materialized entry");

    let error = prepare_tool_payload(
        &fixture.cas,
        &fixture.provision_cache,
        &tool,
        &tool_id,
        &fixture.tools_root,
        &sandbox,
        &gate,
        None,
        &StepCancellation::new(),
    )
    .await
    .expect_err("a payload root that lacks a declared entry must fail before the step runs");
    drop(guard);
    let message = error.to_string();
    assert!(message.contains(tool_name), "the diagnostic has to name the tool: {message}");
    assert!(
        message.contains(&script_key()),
        "the diagnostic has to name the entry that is missing: {message}",
    );
    assert!(
        message.contains(&root.to_string_lossy().to_string()),
        "the diagnostic has to name the root it searched: {message}",
    );
    assert!(
        message.contains("does not hold the content-map entry"),
        "the step has to be refused by the check before execution, not by the resolver \
         afterwards: {message}",
    );
}

/// A payload root that holds the tool's own script but not its inlined
/// companion fails before the step runs, naming the missing entry.
///
/// The completeness check reads every content-map key, not only the one the
/// command names: a companion the root lacks is a payload the document declared
/// and the disk does not hold, and finding that out before the step runs is what
/// keeps the failure attributable to the document.
#[tokio::test]
async fn strict_a_missing_deps_entry_fails_before_execution() {
    let fixture = Fixture::with_script().await;
    // The companion's bytes are in the CAS, as a reconciled map would have them,
    // so the first materialization writes both entries into the payload root.
    let stub_bytes = std::fs::read(mediapm_test_support::stub_tool_path())
        .expect("the stub binary is readable to build a fixture from");
    let companion_hash =
        fixture.cas.put(Bytes::from(stub_bytes)).await.expect("import the companion script");
    let mut content_map = fixture.content_map().await;
    content_map.insert(companion_key(), companion_hash.to_hex());

    let gate = Arc::new(mediapm_utils::dir_gate::DirGate::new());
    for staging in [PayloadStaging::InPlace, PayloadStaging::HardLink] {
        let tool = script_tool(content_map.clone(), staging);
        let step_id = format!("strict-deps-{}", staging.as_str());
        let tool_id = format!("script@{step_id}");
        let sandbox = fixture.tmp.path().join(format!("deps-sandbox-{}", staging.as_str()));
        std::fs::create_dir_all(&sandbox).expect("create the sandbox");
        let expected_path =
            provisioned_payload_dir(&fixture.tools_root, &tool_id).join(companion_key());

        let guard = prepare_tool_payload(
            &fixture.cas,
            &fixture.provision_cache,
            &tool,
            &tool_id,
            &fixture.tools_root,
            &sandbox,
            &gate,
            None, // no run deadline
            &StepCancellation::new(),
        )
        .await
        .expect("the payload is materialized on demand")
        .expect("a hash-valued content map yields a guard");
        assert!(expected_path.is_file(), "the companion was materialized with the tool");
        std::fs::remove_file(&expected_path).expect("remove the materialized companion");

        let error = prepare_tool_payload(
            &fixture.cas,
            &fixture.provision_cache,
            &tool,
            &tool_id,
            &fixture.tools_root,
            &sandbox,
            &gate,
            None, // no run deadline
            &StepCancellation::new(),
        )
        .await
        .expect_err("a payload root missing a declared companion must fail the step");
        drop(guard);
        let message = error.to_string();
        assert!(
            message.contains(&companion_key()),
            "the {staging:?} diagnostic has to name the entry that is missing: {message}",
        );
        assert!(
            message.contains(&expected_path.to_string_lossy().to_string()),
            "the {staging:?} diagnostic has to name where it looked: {message}",
        );
        assert!(
            message.contains("does not hold the content-map entry"),
            "the {staging:?} step has to be refused before it runs, not fail as the tool: \
             {message}",
        );
    }
}

/// Creates a small uncompressed ZIP with the given entries.
///
/// The payload of a directory key is an uncompressed archive, which is what the
/// provisioner unpacks and what these fixtures hand it.
fn make_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    use std::io::Write;
    let cursor = std::io::Cursor::new(Vec::new());
    let mut writer = zip::ZipWriter::new(cursor);
    let options =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    for (name, content) in entries {
        writer.start_file(*name, options).expect("the ZIP entry starts");
        writer.write_all(content).expect("the ZIP entry is written");
    }
    writer.finish().expect("the ZIP is finished").into_inner()
}

/// A CAS whose reads never complete, so a materialization can only end by a
/// bound rather than by finishing.
#[derive(Default)]
struct BlockingCas {
    inner: InMemoryCas,
}

#[async_trait::async_trait]
impl CasApi for BlockingCas {
    async fn put(&self, data: Bytes) -> Result<Hash, mediapm_cas::CasError> {
        self.inner.put(data).await
    }

    async fn stat(&self, hash: Hash) -> Result<mediapm_cas::ObjectMeta, mediapm_cas::CasError> {
        self.inner.stat(hash).await
    }

    async fn delete(&self, hash: Hash) -> Result<(), mediapm_cas::CasError> {
        self.inner.delete(hash).await
    }

    async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
        &self,
        _hash: Hash,
        _writer: W,
    ) -> Result<(), mediapm_cas::CasError> {
        std::future::pending().await
    }
}

/// Builds the roots and tool for a materialization that will block in CAS.
async fn blocking_materialization_fixture() -> (
    mediapm_utils::temp::ManagedTempDir,
    ProvisionCache<BlockingCas>,
    UnifiedToolSpec,
    PathBuf,
    Arc<BlockingCas>,
) {
    let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
    let tools_root = tmp.path().join("tools");
    let sandbox = tmp.path().join("sandbox");
    std::fs::create_dir_all(&sandbox).expect("create the sandbox");
    let cas = Arc::new(BlockingCas::default());
    let hash = cas.inner.put(Bytes::from_static(b"payload")).await.expect("seed the CAS");
    let tool =
        script_tool(BTreeMap::from([(script_key(), hash.to_hex())]), PayloadStaging::InPlace);
    let cache = ProvisionCache::new(tools_root.clone(), Arc::clone(&cas), None);
    (tmp, cache, tool, sandbox, cas)
}

/// A blocked materialization is bounded by the step's run deadline.
///
/// The pre-dispatch deadline check runs before it, so a deadline the CAS fetch
/// outlives would keep the worker busy after the run was given up on. Racing
/// the future at the bound drops it and answers the typed deadline error.
#[tokio::test]
async fn materialization_is_stopped_by_the_step_deadline() {
    let (tmp, cache, tool, sandbox, cas) = blocking_materialization_fixture().await;
    let tools_root = tmp.path().join("tools");
    let gate = Arc::new(DirGate::new());

    let error = prepare_tool_payload(
        &cas,
        &cache,
        &tool,
        "script",
        &tools_root,
        &sandbox,
        &gate,
        Some(std::time::Instant::now() + std::time::Duration::from_millis(50)),
        &StepCancellation::new(),
    )
    .await
    .expect_err("the deadline ends a blocked materialization");

    assert!(
        matches!(error, ConductorError::RunDeadlineExceeded),
        "the step reports the deadline, not an extraction failure: {error:?}"
    );
}

/// A blocked materialization is bounded by the conductor's cancellation.
///
/// A shutdown must not wait for a CAS fetch or an extraction that the
/// abandoned run will never consume.
#[tokio::test]
async fn materialization_is_stopped_by_cancellation() {
    let (tmp, cache, tool, sandbox, cas) = blocking_materialization_fixture().await;
    let tools_root = tmp.path().join("tools");
    let gate = Arc::new(DirGate::new());
    let cancellation = StepCancellation::new();
    let cancel = cancellation.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        cancel.cancel();
    });

    let error = prepare_tool_payload(
        &cas,
        &cache,
        &tool,
        "script",
        &tools_root,
        &sandbox,
        &gate,
        None,
        &cancellation,
    )
    .await
    .expect_err("the cancellation ends a blocked materialization");

    assert!(
        error.to_string().contains("cancelled by conductor shutdown"),
        "the step reports the shutdown: {error}"
    );
}

/// A step's payload survives a retain pass while the step holds its guard.
///
/// The guard is the shared lock `retain_only` must respect: a sweep that
/// removed a payload under a running step would delete the executable out
/// from under it. Once the guard is gone the next pass reclaims the entry.
#[tokio::test]
async fn a_held_payload_guard_survives_a_retain_pass() {
    let fixture = HardLinkFixture::new().await;
    let sandbox = fixture.runtime_root.join("sandbox").join("instance");
    std::fs::create_dir_all(&sandbox).expect("create the sandbox");
    let gate = Arc::new(DirGate::new());

    let guard = prepare_tool_payload(
        &fixture.cas,
        &fixture.provision_cache,
        &fixture.tool,
        "script",
        &fixture.tools_root,
        &sandbox,
        &gate,
        None,
        &StepCancellation::new(),
    )
    .await
    .expect("the payload is materialized")
    .expect("a hash-valued content map yields a guard");

    let entry = fixture.tools_root.join(crate::provision::helpers::sanitize_tool_id("script"));
    assert!(entry.is_dir(), "the materialized entry exists");
    fixture
        .provision_cache
        .retain_only(&std::collections::HashSet::new())
        .await
        .expect("retain pass");
    assert!(entry.is_dir(), "a retain pass must not remove a payload a step holds");

    drop(guard);
    fixture
        .provision_cache
        .retain_only(&std::collections::HashSet::new())
        .await
        .expect("second retain pass");
    assert!(!entry.exists(), "the entry is reclaimed once no step holds it");
}

/// A CAS that announces each read and waits for the test to release it, so two
/// materializations can be held overlapping.
struct GatedCas {
    inner: InMemoryCas,
    gets: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl Default for GatedCas {
    fn default() -> Self {
        Self {
            inner: InMemoryCas::default(),
            gets: std::sync::atomic::AtomicUsize::new(0),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

impl GatedCas {
    fn gets(&self) -> usize {
        self.gets.load(std::sync::atomic::Ordering::Acquire)
    }
}

#[async_trait::async_trait]
impl CasApi for GatedCas {
    async fn put(&self, data: Bytes) -> Result<Hash, mediapm_cas::CasError> {
        self.inner.put(data).await
    }

    async fn stat(&self, hash: Hash) -> Result<mediapm_cas::ObjectMeta, mediapm_cas::CasError> {
        self.inner.stat(hash).await
    }

    async fn delete(&self, hash: Hash) -> Result<(), mediapm_cas::CasError> {
        self.inner.delete(hash).await
    }

    async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
        &self,
        hash: Hash,
        writer: W,
    ) -> Result<(), mediapm_cas::CasError> {
        self.gets.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.entered.add_permits(1);
        self.release.acquire().await.expect("release semaphore").forget();
        self.inner.get_to_writer(hash, writer).await
    }
}

/// Two concurrent materializations of one tool drive one extraction.
///
/// A cache per step would give each step its own single-flight map, so the
/// second would miss the pending entry and start an extraction that blocks on
/// the entry's exclusive lock for the first one's whole fetch. Sharing the
/// cache makes the second wait on the completion notification instead, and it
/// then takes the shared lock the first guard already holds.
#[tokio::test]
async fn concurrent_materializations_of_one_tool_share_one_extraction() {
    let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
    let tools_root = tmp.path().join("tools");
    let sandbox = tmp.path().join("sandbox");
    std::fs::create_dir_all(&sandbox).expect("create the sandbox");
    let cas = Arc::new(GatedCas::default());
    let hash = cas.inner.put(Bytes::from_static(b"payload")).await.expect("seed the CAS");
    let tool =
        script_tool(BTreeMap::from([(script_key(), hash.to_hex())]), PayloadStaging::InPlace);
    let cache = Arc::new(ProvisionCache::new(tools_root.clone(), Arc::clone(&cas), None));

    let spawn_materialize = |tool: UnifiedToolSpec| {
        let cas = Arc::clone(&cas);
        let cache = Arc::clone(&cache);
        let sandbox = sandbox.clone();
        let tools_root = tools_root.clone();
        tokio::spawn(async move {
            let gate = Arc::new(DirGate::new());
            prepare_tool_payload(
                &cas,
                &cache,
                &tool,
                "script",
                &tools_root,
                &sandbox,
                &gate,
                None,
                &StepCancellation::new(),
            )
            .await
        })
    };

    let first = spawn_materialize(tool.clone());
    cas.entered.acquire().await.expect("the first extraction enters CAS").forget();
    let second = spawn_materialize(tool);

    // If the second step had its own cache, it would drive a second extraction
    // and block on the entry lock. With the shared one it waits on `pending`.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(
        cas.gets(),
        1,
        "the second step must wait on the first extraction, not fetch the payload again"
    );

    cas.release.add_permits(2);
    let first_guard = first
        .await
        .expect("the first task did not panic")
        .expect("the first materialization succeeds")
        .expect("a hash-valued content map yields a guard");
    let second_guard = tokio::time::timeout(std::time::Duration::from_secs(5), second)
        .await
        .expect("the second materialization must not wait for the held guard")
        .expect("the second task did not panic")
        .expect("the second materialization succeeds")
        .expect("a hash-valued content map yields a guard");

    assert_eq!(cas.gets(), 1, "one payload was fetched once");
    drop((first_guard, second_guard));
}

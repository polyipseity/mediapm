//! Example for adding managed tool requirements without downloading tool binaries.
//!
//! Bootstraps a clean `mediapm` workspace, populates the `tools` block with
//! every managed tool in the default stack, and writes dummy tool payload
//! files so the conductor machine config shows concrete `content_map` entries.
//!
//! The sync needs the `mediapm` binary as the media-tagger payload; a missing
//! one is built on demand, and a `cargo test-pkg` run builds every target.

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

use clap::Parser;
use mediapm::{
    ConfigVersionSpec, MediaPmService, MediaRuntimeStorage, ToolRequirement, example_isolation,
    load_mediapm_document, save_mediapm_document,
};
use mediapm_cas::Hash;
use mediapm_conductor::{
    ConfigPayloadStaging, NickelDocument, OutputSaveMode, ToolKindSpec, ToolRuntime, ToolSpec,
    config::ExternalDataEntry, decode_document, encode_document,
};
use mediapm_example_support::platform_binaries::{self, PreflightOptions};
use mediapm_example_support::{ExampleArgs, ExampleRoots};
use mediapm_utils::report::{
    format_example_end, format_example_section, format_example_start, print_error,
};

const TOOL_NAMES: [&str; 6] = ["yt-dlp", "ffmpeg", "deno", "rsgain", "sd", "media-tagger"];

/// This example's whole command line: the shared invocation flags and no
/// route of its own.
#[derive(Debug, Default, Parser)]
#[command(
    name = "mediapm_cli_add_tools",
    about = "Add managed tool requirements in a mediapm example workspace"
)]
struct AddToolsCli {
    /// Roots and retention, shared by every example.
    #[command(flatten)]
    example: ExampleArgs,
    /// Stage no shims for the other platforms; `MEDIAPM_SKIP_CROSS_BUILD` does the same.
    #[arg(long)]
    no_cross_build: bool,
}

/// Runtime storage for example runs, using the resolved user-level cache root.
fn example_runtime_storage(roots: &ExampleRoots) -> MediaRuntimeStorage {
    MediaRuntimeStorage {
        user_cache_dir_override: Some(roots.cache_root.clone()),
        user_config_dir_override: Some(roots.workspace_root.join(".mediapm-user-config")),
        ..MediaRuntimeStorage::default()
    }
}

type ExampleResult<T> = Result<T, Box<dyn Error>>;

/// Wipes only a workspace this invocation created. A caller-supplied root is
/// created when missing but is otherwise left intact.
fn reset_output_root(roots: &ExampleRoots) -> ExampleResult<()> {
    let root = &roots.workspace_root;
    if roots.owns_workspace() && root.exists() {
        example_isolation::remove_dir_all_with_retry(root)?;
    }
    fs::create_dir_all(root)?;
    Ok(())
}

fn write_dummy_tool_payload(root: &Path, tool_name: &str) -> ExampleResult<(PathBuf, Hash)> {
    let tool_dir = root.join("dummy-tools").join(tool_name);
    fs::create_dir_all(&tool_dir)?;
    let payload_path = tool_dir.join("tool.bin");
    let payload = format!("dummy tool payload for {tool_name}\n");
    fs::write(&payload_path, payload.as_bytes())?;
    Ok((payload_path, Hash::from_content(payload.as_bytes())))
}

fn tool_id_for(logical_tool_name: &str) -> String {
    format!("mediapm.tools.{}+demo@latest", logical_tool_name.trim().to_ascii_lowercase())
}

fn tool_requirement_for(logical_tool_name: &str) -> ToolRequirement {
    let dependencies: BTreeMap<String, ConfigVersionSpec> = match logical_tool_name {
        "yt-dlp" => BTreeMap::from([
            ("ffmpeg".to_string(), ConfigVersionSpec::Inherit),
            ("deno".to_string(), ConfigVersionSpec::Inherit),
        ]),
        "media-tagger" => BTreeMap::from([
            ("ffmpeg".to_string(), ConfigVersionSpec::Inherit),
            ("media-tag-edit".to_string(), ConfigVersionSpec::Inherit),
        ]),
        "rsgain" => BTreeMap::from([
            ("ffmpeg".to_string(), ConfigVersionSpec::Inherit),
            ("sd".to_string(), ConfigVersionSpec::Inherit),
        ]),
        _ => BTreeMap::new(),
    };

    let mut requirement = ToolRequirement {
        version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
        dependencies: mediapm_utils::Value::Raw::Stated(dependencies),
        recheck_seconds: mediapm_utils::Value::Raw::Stated(mediapm::config::ToolRecheck::Always),
        payload_staging: mediapm_utils::Value::Raw::Stated(ConfigPayloadStaging::Inherit),
        ..ToolRequirement::default()
    };
    if logical_tool_name == "ffmpeg" {
        requirement.max_input_slots = mediapm_utils::Value::Raw::Stated(16);
        requirement.max_output_slots = mediapm_utils::Value::Raw::Stated(4);
    }
    requirement
}

/// Populates the managed-tool requirements this example documents.
///
/// Shuts the service down before returning: `MediaPmService::shutdown`
/// quiesces the conductor's background pass, which would otherwise write into
/// the caller's removed directory.
async fn run_add_tools_example(roots: &ExampleRoots) -> ExampleResult<()> {
    reset_output_root(roots)?;
    let root = &roots.workspace_root;

    let mut service = MediaPmService::new_fs_at_with_runtime_storage_overrides(
        root,
        example_runtime_storage(roots),
    )
    .await?;
    let _ = service.sync_tools().await?;

    let paths = service.paths();
    let mut document = load_mediapm_document(&paths.mediapm_ncl)?;
    document.media_map_mut().clear();
    *document.tools_map_mut() = TOOL_NAMES
        .iter()
        .map(|name| (name.to_string(), tool_requirement_for(name)))
        .collect::<BTreeMap<_, _>>();
    save_mediapm_document(&paths.mediapm_ncl, &document)?;

    let machine_bytes = fs::read(&paths.conductor_generated_ncl)?;
    let mut machine: NickelDocument = decode_document(&machine_bytes)?;

    let mut tool_ids = Vec::new();
    for logical_tool_name in TOOL_NAMES {
        let tool_id = tool_id_for(logical_tool_name);
        tool_ids.push(tool_id.clone());

        let (payload_path, payload_hash) = write_dummy_tool_payload(root, logical_tool_name)?;
        let relative_payload_path = payload_path
            .strip_prefix(root)
            .expect("dummy tool path should stay under artifact root")
            .to_string_lossy()
            .replace('\\', "/");

        // Declare the dummy payload hash so the machine doc satisfies the
        // `content_map ⊆ external_data` invariant enforced at encode time.
        machine.external_data.value_mut().insert(
            payload_hash,
            ExternalDataEntry {
                description: mediapm_utils::Value::Resolved::Explicit(Some(format!(
                    "dummy tool payload for {logical_tool_name}"
                ))),
                save_mode: mediapm_utils::Value::Resolved::Explicit(OutputSaveMode::Saved),
            },
        );

        machine.tools.value_mut().insert(
            tool_id.clone(),
            ToolSpec {
                version: mediapm_utils::Value::Resolved::Default(None),
                name: tool_id.clone(),
                kind: ToolKindSpec::Executable {
                    command: vec![relative_payload_path.clone()],
                    env_vars: BTreeMap::new(),
                    success_codes: vec![0],
                },
                runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                    content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                        relative_payload_path,
                        payload_hash.to_string(),
                    )])),
                    // The fabricated payload lives in CAS and no provisioned
                    // directory names it, so the document stages it by copy.
                    payload_staging: mediapm_utils::Value::Resolved::Explicit(
                        ConfigPayloadStaging::Copy,
                    ),
                    ..ToolRuntime::default()
                }),
                ..ToolSpec::default()
            },
        );
    }

    fs::write(&paths.conductor_generated_ncl, encode_document(machine)?)?;

    service.shutdown().await?;
    drop(service);

    Ok(())
}

#[tokio::main]
async fn main() -> ExampleResult<()> {
    // Under `cargo test` argv belongs to the harness; the parser is tested
    // directly and the embedded test passes defaults through the env roots.
    let cli = if cfg!(test) { AddToolsCli::default() } else { AddToolsCli::parse() };
    let roots =
        ExampleRoots::resolve_without_auth(&cli.example, Path::new(env!("CARGO_MANIFEST_DIR")))?;

    println!("{}", format_example_start("mediapm_cli_add_tools"));
    println!(
        "{}",
        format_example_section(
            "start",
            [
                format!("workspace root: {}", roots.workspace_root.display()),
                format!("cache root: {}", roots.cache_root.display()),
            ],
        )
    );

    // A tool sync provisions the `mediapm` executable itself for every
    // platform, which an example never cross-builds: the host gets the binary
    // cargo built beside this example, the others marked shims under the cache
    // root. `--no-cross-build` and `MEDIAPM_SKIP_CROSS_BUILD` restore the
    // provisioner's own hard error instead. The env lock serializes the write
    // against other examples.
    let outcome: ExampleResult<()> = async {
        {
            let _env_lock = mediapm::example_isolation::lock_process_env();
            platform_binaries::ensure_self_binaries(
                &roots.cache_root,
                PreflightOptions::from_flag(cli.no_cross_build),
            )?;
        }
        run_add_tools_example(&roots).await
    }
    .await;
    match &outcome {
        Ok(()) => println!(
            "{}",
            format_example_section(
                "result",
                [format!("mediapm config: {}", roots.workspace_root.join("mediapm.ncl").display())],
            )
        ),
        Err(error) => print_error(error.as_ref()),
    }
    println!("{}", format_example_end("mediapm_cli_add_tools"));

    outcome
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};

    use clap::Parser;
    use mediapm::{example_isolation::IsolatedExampleRoots, load_mediapm_document};
    use mediapm_conductor::{NickelDocument, decode_document};
    use mediapm_example_support::{ExampleArgs, ExampleRoots};

    use super::run_add_tools_example;

    /// Roots for a test: the env overrides installed by `IsolatedExampleRoots`
    /// are read by the shared resolver, so no test argv is parsed.
    fn test_roots() -> ExampleRoots {
        ExampleRoots::resolve_without_auth(
            &ExampleArgs::default(),
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )
        .expect("resolve test roots")
    }

    /// A caller-supplied env root must keep files the example did not generate:
    /// embedded tests use that same route, and caller roots are never removed.
    #[test]
    fn caller_supplied_workspace_root_keeps_unrelated_files_on_reset() {
        let isolated = IsolatedExampleRoots::with_cache();
        let sentinel = isolated.output_root_path().join("caller-sentinel.txt");
        fs::write(&sentinel, b"caller data").expect("seed caller sentinel");
        let roots = test_roots();

        super::reset_output_root(&roots).expect("reset caller-owned workspace root");

        assert_eq!(
            fs::read(&sentinel).expect("caller sentinel must survive reset"),
            b"caller data",
            "reset_output_root must not delete a caller-supplied root"
        );
    }

    #[tokio::test]
    async fn add_tools_writes_expected_config_documents() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let roots = test_roots();
        run_add_tools_example(&roots).await.expect("run add-tools example");
        let root = &roots.workspace_root;

        assert!(
            !root.join("manifest.json").exists(),
            "add-tools manifest is redundant; the config documents already record the tools"
        );
        assert!(
            roots.cache_root.join("store").exists(),
            "tool sync should have used the resolved user cache root"
        );

        let mediapm_ncl = root.join("mediapm.ncl");
        let conductor_generated_ncl = root.join("mediapm.conductor.generated.ncl");
        assert!(mediapm_ncl.exists(), "mediapm config should exist");
        assert!(conductor_generated_ncl.exists(), "conductor generated config should exist");

        let document = load_mediapm_document(&mediapm_ncl).expect("load mediapm.ncl");
        assert!(document.media_map().is_empty(), "tools example should leave media empty");
        assert_eq!(
            document.tools_map().len(),
            super::TOOL_NAMES.len(),
            "tools example should register every managed tool requirement"
        );

        let machine_bytes = fs::read(&conductor_generated_ncl).expect("read machine doc");
        let machine: NickelDocument = decode_document(&machine_bytes).expect("decode machine doc");

        for logical_tool_name in super::TOOL_NAMES {
            let tool_id = super::tool_id_for(logical_tool_name);
            let tool = machine
                .tools
                .value()
                .get(&tool_id)
                .unwrap_or_else(|| panic!("expected tool '{tool_id}'"));
            assert!(
                !tool.runtime.value().content_map.value().is_empty(),
                "expected content map entries for dummy tool '{tool_id}'"
            );
        }
    }

    /// Ensures the documented CLI entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        let _isolated = IsolatedExampleRoots::with_cache();
        super::main().expect("example main should run to completion");
    }

    /// The shared flags must be parsed by this example's own clap parser, in
    /// any order, so the roots helper can see them.
    #[test]
    fn example_parser_reads_shared_flags() {
        let args = super::AddToolsCli::try_parse_from([
            "mediapm_cli_add_tools",
            "--keep",
            "--workspace-root",
            "/tmp/tools-workspace",
            "--cache-root",
            "/tmp/tools-cache",
            "--auth-file",
            "/tmp/tools-auth.json",
            "--no-cross-build",
        ])
        .expect("shared flags must parse");
        assert!(args.example.keep, "--keep must reach the roots helper");
        assert!(args.no_cross_build, "--no-cross-build must reach the preflight");
        assert_eq!(args.example.workspace_root, Some(PathBuf::from("/tmp/tools-workspace")));
        assert_eq!(args.example.cache_root, Some(PathBuf::from("/tmp/tools-cache")));
        assert_eq!(args.example.auth_file, Some(PathBuf::from("/tmp/tools-auth.json")));
    }
}

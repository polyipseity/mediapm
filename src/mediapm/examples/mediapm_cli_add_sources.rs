//! Example for inspecting default `media add` source outputs via the library API.
//!
//! Uses `MediaPmService::add_local_source` and `add_media_source` directly
//! instead of spawning the CLI. Writes generated documents into the
//! resolved example workspace root.

use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

use clap::Parser;
use mediapm::{
    AddInsertPosition, MediaPmService, MediaRuntimeStorage, MediaSourceSpec, example_isolation,
};
use mediapm_example_support::{ExampleArgs, ExampleRoots};
use mediapm_utils::report::{
    format_example_end, format_example_section, format_example_start, print_error,
};
use url::Url;

const DUMMY_LOCAL_SOURCE_FILE: &str = "dummy-local-video.mp4";
const DUMMY_YOUTUBE_URL: &str = "https://www.youtube.com/watch?v=dQw4w9WgXcQ";

/// Embedded tiny MP4 payload containing both video and audio tracks.
const SAMPLE_AV_MP4_BYTES: &[u8] = include_bytes!("../tests/fixtures/media/sample-av.mp4");

type ExampleResult<T> = Result<T, Box<dyn Error>>;

/// This example's whole command line: the shared invocation flags and no
/// route of its own.
#[derive(Debug, Default, Parser)]
#[command(
    name = "mediapm_cli_add_sources",
    about = "Add local and remote sources in a mediapm example workspace"
)]
struct AddSourcesCli {
    /// Roots and retention, shared by every example.
    #[command(flatten)]
    example: ExampleArgs,
}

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

fn write_dummy_local_source(root: &Path) -> ExampleResult<PathBuf> {
    let local_source_path = root.join("inputs").join(DUMMY_LOCAL_SOURCE_FILE);
    fs::create_dir_all(local_source_path.parent().expect("local source parent"))?;
    fs::write(&local_source_path, SAMPLE_AV_MP4_BYTES)?;
    Ok(local_source_path)
}

/// Registers one local and one remote media source in a clean workspace.
///
/// Shuts the service down before returning: `MediaPmService::shutdown`
/// quiesces the conductor's background pass, which would otherwise write into
/// the caller's removed directory.
fn example_runtime_storage(roots: &ExampleRoots) -> MediaRuntimeStorage {
    MediaRuntimeStorage {
        user_cache_dir_override: Some(roots.cache_root.clone()),
        user_config_dir_override: Some(roots.workspace_root.join(".mediapm-user-config")),
        ..MediaRuntimeStorage::default()
    }
}

async fn run_add_sources_example(roots: &ExampleRoots) -> ExampleResult<()> {
    reset_output_root(roots)?;
    let root = &roots.workspace_root;

    let mut service = MediaPmService::new_fs_at_with_runtime_storage_overrides(
        root,
        example_runtime_storage(roots),
    )
    .await?;

    let local_source_path = write_dummy_local_source(root)?;
    service.add_local_source(&local_source_path, "ffprobe", None, AddInsertPosition::End).await?;

    let remote_uri = Url::parse(DUMMY_YOUTUBE_URL)?;
    let remote_media_id = mediapm::media_id_from_uri(&remote_uri);
    service.add_media_source(
        &MediaSourceSpec::default(),
        remote_media_id,
        &remote_uri,
        None,
        None,
    )?;

    service.shutdown().await?;

    Ok(())
}

#[tokio::main]
async fn main() -> ExampleResult<()> {
    // Under `cargo test` argv belongs to the harness; the parser is tested
    // directly and the embedded test passes defaults through the env roots.
    let cli = if cfg!(test) { AddSourcesCli::default() } else { AddSourcesCli::parse() };
    let roots =
        ExampleRoots::resolve_without_auth(&cli.example, Path::new(env!("CARGO_MANIFEST_DIR")))?;

    println!("{}", format_example_start("mediapm_cli_add_sources"));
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

    let outcome = run_add_sources_example(&roots).await;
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
    println!("{}", format_example_end("mediapm_cli_add_sources"));

    outcome
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use clap::Parser;
    use mediapm::{
        MediaStepTool, TransformInputValue, example_isolation::IsolatedExampleRoots,
        load_mediapm_document,
    };
    use mediapm_example_support::{ExampleArgs, ExampleRoots};

    use super::run_add_sources_example;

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
        let isolated = IsolatedExampleRoots::output_only();
        let sentinel = isolated.output_root_path().join("caller-sentinel.txt");
        std::fs::write(&sentinel, b"caller data").expect("seed caller sentinel");
        let roots = test_roots();

        super::reset_output_root(&roots).expect("reset caller-owned workspace root");

        assert_eq!(
            std::fs::read(&sentinel).expect("caller sentinel must survive reset"),
            b"caller data",
            "reset_output_root must not delete a caller-supplied root"
        );
    }

    #[tokio::test]
    async fn cli_add_sources_writes_expected_config_documents() {
        let _isolated = IsolatedExampleRoots::output_only();
        let roots = test_roots();
        run_add_sources_example(&roots).await.expect("run add-sources example");
        let root = &roots.workspace_root;
        let mediapm_ncl = root.join("mediapm.ncl");

        assert!(
            !root.join("manifest.json").exists(),
            "add-sources manifest is redundant; the config documents already record the sources"
        );
        assert!(mediapm_ncl.exists(), "mediapm config should exist");

        let document = load_mediapm_document(&mediapm_ncl).expect("load mediapm.ncl");
        assert_eq!(
            document.media_map().len(),
            2,
            "example should register exactly two media sources"
        );

        let (remote_media_id, remote_source) = document
            .media_map()
            .iter()
            .find(|(_, source)| {
                source.steps_list().is_empty() && source.metadata_map().is_empty()
            })
            .expect("remote add registers a bare source spec");
        let (local_media_id, local_source) = document
            .media_map()
            .iter()
            .find(|(_, source)| {
                source
                    .steps_list()
                    .first()
                    .is_some_and(|step| step.tool == MediaStepTool::Import)
            })
            .expect("local add registers an imported source spec");
        assert_ne!(
            local_media_id, remote_media_id,
            "local and remote sources must have different ids"
        );

        assert!(
            !local_source.title.as_stated().is_none_or(|s| s.trim().is_empty()),
            "local add should auto-populate a non-empty title from ffprobe"
        );
        assert!(
            !local_source.description.as_stated().is_none_or(|s| s.trim().is_empty()),
            "local add should auto-populate a non-empty description from ffprobe"
        );

        assert_eq!(local_source.steps_list()[0].tool, MediaStepTool::Import);
        assert_eq!(
            local_source.steps_list()[0].options.as_stated().and_then(|m| m.get("kind")),
            Some(&TransformInputValue::String("cas_hash".to_string())),
            "local add should synthesize import cas-hash kind"
        );

        assert_eq!(
            remote_source.steps_list().len(),
            0,
            "remote add registers a bare source spec"
        );
        assert!(
            remote_source.metadata_map().is_empty(),
            "remote add registers a bare source spec with no metadata"
        );
        assert!(
            remote_source.title.as_stated().is_none_or(|s| s.is_empty())
                && remote_source.description.as_stated().is_none_or(|s| s.is_empty()),
            "remote add registers a bare source spec with no title/description"
        );

        // Conductor documents (user/generated) and managed workflows are only
        // produced by an explicit `mediapm sync` run, not by library-API add
        // flows; config-mutation examples verify the declarative mediapm.ncl
        // state only.
    }

    /// Ensures the documented CLI entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        let _isolated = IsolatedExampleRoots::output_only();
        super::main().expect("example main should run to completion");
    }

    /// The shared flags must be parsed by this example's own clap parser, in
    /// any order, so the roots helper can see them.
    #[test]
    fn example_parser_reads_shared_flags() {
        let args = super::AddSourcesCli::try_parse_from([
            "mediapm_cli_add_sources",
            "--keep",
            "--workspace-root",
            "/tmp/sources-workspace",
            "--cache-root",
            "/tmp/sources-cache",
            "--auth-file",
            "/tmp/sources-auth.json",
        ])
        .expect("shared flags must parse");
        assert!(args.example.keep, "--keep must reach the roots helper");
        assert_eq!(args.example.workspace_root, Some(PathBuf::from("/tmp/sources-workspace")));
        assert_eq!(args.example.cache_root, Some(PathBuf::from("/tmp/sources-cache")));
        assert_eq!(args.example.auth_file, Some(PathBuf::from("/tmp/sources-auth.json")));
    }
}

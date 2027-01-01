//! Example for adding hierarchy presets on top of registered media sources.
//!
//! Bootstraps a clean `mediapm` workspace, registers one local and one online
//! media source, applies local and yt-dlp hierarchy presets, and writes a small
//! manifest recording the hierarchy node count.

use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

use clap::Parser;
use mediapm::{
    AddInsertPosition, MediaHierarchyPreset, MediaPmService, MediaRuntimeStorage, MediaSourceSpec,
    example_isolation, load_mediapm_document,
};
use mediapm_example_support::{ExampleArgs, ExampleRoots};
use mediapm_utils::report::{
    format_example_end, format_example_section, format_example_start, print_error,
};
use serde::{Deserialize, Serialize};
use url::Url;

const DUMMY_LOCAL_SOURCE_FILE: &str = "dummy-local-video.mp4";
const DUMMY_YOUTUBE_URL: &str = "https://www.youtube.com/watch?v=dQw4w9WgXcQ";

/// Embedded tiny MP4 payload containing both video and audio tracks.
const SAMPLE_AV_MP4_BYTES: &[u8] = include_bytes!("../tests/fixtures/media/sample-av.mp4");

type ExampleResult<T> = Result<T, Box<dyn Error>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct AddHierarchyManifest {
    hierarchy_node_count: usize,
}

/// This example's whole command line: the shared invocation flags and no
/// route of its own.
#[derive(Debug, Default, Parser)]
#[command(
    name = "mediapm_cli_add_hierarchy",
    about = "Add hierarchy presets in a mediapm example workspace"
)]
struct AddHierarchyCli {
    /// Roots and retention, shared by every example.
    #[command(flatten)]
    example: ExampleArgs,
}

/// Runtime storage for example runs, using the resolved user-level cache root.
fn example_runtime_storage(roots: &ExampleRoots) -> MediaRuntimeStorage {
    MediaRuntimeStorage {
        user_cache_dir_override: Some(roots.cache_root.clone()),
        user_config_dir_override: Some(roots.workspace_root.join(".mediapm-user-config")),
        ..MediaRuntimeStorage::default()
    }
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
    let path = root.join("inputs").join(DUMMY_LOCAL_SOURCE_FILE);
    fs::create_dir_all(path.parent().expect("parent"))?;
    fs::write(&path, SAMPLE_AV_MP4_BYTES)?;
    Ok(path)
}

/// Builds the hierarchy manifest this example documents.
///
/// Shuts the service down before returning: `MediaPmService::shutdown`
/// quiesces the conductor's background pass, which would otherwise write into
/// the caller's removed directory.
async fn run_add_hierarchy_example(roots: &ExampleRoots) -> ExampleResult<AddHierarchyManifest> {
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
    let remote_media_id = "youtube-dQw4w9WgXcQ".to_string();
    service.add_media_source(
        &MediaSourceSpec::default(),
        remote_media_id,
        &remote_uri,
        None,
        None,
    )?;

    service.add_media_hierarchy_preset(MediaHierarchyPreset::Local)?;
    service.add_media_hierarchy_preset(MediaHierarchyPreset::YtDlpChannel)?;

    let paths = service.paths();
    let document = load_mediapm_document(&paths.mediapm_ncl)?;
    let manifest = AddHierarchyManifest { hierarchy_node_count: document.hierarchy_list().len() };

    fs::write(root.join("manifest.json"), serde_json::to_vec_pretty(&manifest)?)?;

    service.shutdown().await?;
    drop(service);

    Ok(manifest)
}

#[tokio::main]
async fn main() -> ExampleResult<()> {
    // Under `cargo test` argv belongs to the harness; the parser is tested
    // directly and the embedded test passes defaults through the env roots.
    let cli = if cfg!(test) { AddHierarchyCli::default() } else { AddHierarchyCli::parse() };
    let roots =
        ExampleRoots::resolve_without_auth(&cli.example, Path::new(env!("CARGO_MANIFEST_DIR")))?;

    println!("{}", format_example_start("mediapm_cli_add_hierarchy"));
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

    let outcome = run_add_hierarchy_example(&roots).await;
    match &outcome {
        Ok(manifest) => println!(
            "{}",
            format_example_section(
                "result",
                [format!("hierarchy node count: {}", manifest.hierarchy_node_count)],
            )
        ),
        Err(error) => print_error(error.as_ref()),
    }
    println!("{}", format_example_end("mediapm_cli_add_hierarchy"));

    outcome.map(|_manifest| ())
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use clap::Parser;
    use mediapm::{
        HierarchyNodeKind, example_isolation::IsolatedExampleRoots, load_mediapm_document,
    };
    use mediapm_example_support::{ExampleArgs, ExampleRoots};

    use super::run_add_hierarchy_example;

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
    async fn add_hierarchy_writes_expected_hierarchy_nodes() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let roots = test_roots();
        let manifest = run_add_hierarchy_example(&roots).await.expect("run add-hierarchy example");
        let mediapm_ncl = roots.workspace_root.join("mediapm.ncl");

        assert!(mediapm_ncl.exists(), "mediapm config should exist");

        let document = load_mediapm_document(&mediapm_ncl).expect("load mediapm.ncl");
        assert_eq!(document.hierarchy_list().len(), 2, "example should add two hierarchy nodes");
        assert_eq!(
            manifest.hierarchy_node_count,
            document.hierarchy_list().len(),
            "manifest records the hierarchy node count observed in this run"
        );

        assert_eq!(
            document.media_map().len(),
            2,
            "example should register exactly two media sources"
        );
        let (local_media_id, local_source) = document
            .media_map()
            .iter()
            .find(|(_, source)| {
                source.steps_list().first().is_some_and(|step| {
                    step.tool == mediapm::MediaStepTool::Import
                        && step.options.as_stated().and_then(|m| m.get("kind"))
                            == Some(&mediapm::TransformInputValue::String("cas_hash".to_string()))
                })
            })
            .expect("local add should register an imported source with cas_hash kind");
        let (remote_media_id, remote_source) = document
            .media_map()
            .iter()
            .find(|(_, source)| {
                source.steps_list().is_empty()
                    && source.metadata_map().is_empty()
                    && source.title.as_stated().is_none_or(|s| s.is_empty())
                    && source.description.as_stated().is_none_or(|s| s.is_empty())
            })
            .expect("remote add should register a bare source spec");
        assert_ne!(
            local_media_id, remote_media_id,
            "local and remote sources must have different ids"
        );

        let local_root = document
            .hierarchy_list()
            .iter()
            .find(|node| node.id.as_stated().is_some_and(|s| s == "media_root"))
            .expect("local preset root should carry the media_root template id");
        let remote_root = document
            .hierarchy_list()
            .iter()
            .find(|node| node.id.as_stated().is_some_and(|s| s == "media_root_ytdlp"))
            .expect("yt-dlp preset root should carry the media_root_ytdlp template id");

        for root in [local_root, remote_root] {
            assert_eq!(
                root.kind_value(),
                HierarchyNodeKind::Folder,
                "preset root should be a folder"
            );
            assert!(root.media_id.is_missing(), "preset root folder should not carry media_id");
            let artist_or_playlist =
                root.children_list().first().expect("preset root should include a child");
            assert_eq!(
                artist_or_playlist.kind_value(),
                HierarchyNodeKind::Folder,
                "preset template folder should be a folder"
            );
            assert!(
                artist_or_playlist.media_id.is_missing(),
                "preset template folder should not carry media_id"
            );
        }

        assert!(
            !local_source.title.as_stated().is_none_or(|s| s.trim().is_empty()),
            "local add should auto-populate a non-empty title from ffprobe"
        );
        assert!(
            remote_source.steps_list().is_empty(),
            "remote hierarchy example registers a bare source spec with no steps"
        );
        assert!(
            remote_source.metadata_map().is_empty(),
            "remote hierarchy example registers a bare source spec with no metadata"
        );

        // Conductor documents (user/generated) and managed workflows are only
        // produced by an explicit `mediapm sync` run, not by library-API add
        // flows; config-mutation examples verify the declarative mediapm.ncl
        // state only.
    }

    /// Ensures the documented CLI entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        let _isolated = IsolatedExampleRoots::with_cache();
        super::main().expect("example main should run to completion");
    }

    /// Explicit roots must bypass env lookup and land on the flags' paths.
    #[test]
    fn shared_flags_direct_the_workspace_and_cache_roots() {
        let args = ExampleArgs {
            workspace_root: Some(PathBuf::from("/tmp/hierarchy-workspace")),
            cache_root: Some(PathBuf::from("/tmp/hierarchy-cache")),
            keep: false,
            auth_file: None,
        };
        let roots =
            ExampleRoots::resolve_without_auth(&args, Path::new(env!("CARGO_MANIFEST_DIR")))
                .expect("resolve explicit roots");
        let expected_workspace =
            std::path::absolute(Path::new("/tmp/hierarchy-workspace")).expect("absolute fixture");
        let expected_cache =
            std::path::absolute(Path::new("/tmp/hierarchy-cache")).expect("absolute fixture");
        assert_eq!(roots.workspace_root, expected_workspace);
        assert_eq!(roots.cache_root, expected_cache);
    }

    /// The shared flags must be parsed by this example's own clap parser, in
    /// any order, so the roots helper can see them.
    #[test]
    fn example_parser_reads_shared_flags() {
        let args = super::AddHierarchyCli::try_parse_from([
            "mediapm_cli_add_hierarchy",
            "--keep",
            "--workspace-root",
            "/tmp/hierarchy-workspace",
            "--cache-root",
            "/tmp/hierarchy-cache",
            "--auth-file",
            "/tmp/hierarchy-auth.json",
        ])
        .expect("shared flags must parse");
        assert!(args.example.keep, "--keep must reach the roots helper");
        assert_eq!(args.example.workspace_root, Some(PathBuf::from("/tmp/hierarchy-workspace")));
        assert_eq!(args.example.cache_root, Some(PathBuf::from("/tmp/hierarchy-cache")));
        assert_eq!(args.example.auth_file, Some(PathBuf::from("/tmp/hierarchy-auth.json")));
    }
}

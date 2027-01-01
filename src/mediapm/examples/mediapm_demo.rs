//! Persistent `mediapm` demo producing inspectable artifacts.
//!
//! Demonstrates local ingest: bundled MP4 fixture → CAS → `import` → materialized
//! hierarchy entry.
//! Default sync enabled; the offline demo always runs a full sync.
//!
//! The demo deliberately runs only the `import` builtin, twice: once for the
//! media fixture its hierarchy links, and once for a scratch payload nothing
//! links. The second step exists so the document shows both halves of the save
//! policy — the linked variant keeps its bytes whole, the scratch capture is
//! declared unsaved — and it stays inside the demo's defining property: it needs
//! no network, so it cannot include tools that fetch payloads or make network
//! lookups. Real-binary coverage of the transform and tagging stages lives
//! behind the online demo's `--online` flag instead; see
//! `.agents/instructions/examples-and-demos.instructions.md`.
//!
//! The scratch capture is deliberately absent from the tree below: nothing in the
//! hierarchy selects it, which is what `save = false` states.
//!
//! # Expected post-sync hierarchy
//!
//! Paths below are relative to `<output_root>/media/` (`runtime.hierarchy_root_dir = "media"`).
//! Canonical machine checks: `tests/fixtures/demo_hierarchy_golden.json` (`offline`) and
//! [`mediapm::demo_hierarchy_spec`]. Online demo tree: see `mediapm_demo_online`.
//!
//! Shared constants: artist `Rick Astley`, title `Never Gonna Give You Up`, library root `music videos`.
//!
//! **Media id:** `demo.local.dQw4w9WgXcQ`
//!
//! ## On-disk tree
//!
//! ```text
//! media/
//! ├── music videos/
//! │   └── Rick Astley - Never Gonna Give You Up [demo.local.dQw4w9WgXcQ]/
//! │       └── Rick Astley - Never Gonna Give You Up [demo.local.dQw4w9WgXcQ].untagged.mp4   # variant video_untagged
//! └── playlists/
//!     └── local-demo.m3u8                                                                   # playlist, 3 entries (shorthand, absolute, relative) → imported leaf
//! ```
//!
//! ## Hierarchy config (`mediapm.ncl`)
//!
//! ```text
//! music videos/                                           [Folder]
//! └── ${artist} - ${title} [${id}]/                       [Folder, id=demo.local.dQw4w9WgXcQ.media_folder]
//!     └── ${artist} - ${title} [${id}].untagged${video_ext_untagged}   [Media, variant=video_untagged]
//! playlists/
//! └── local-demo.m3u8                                     [Playlist, 3 entries: shorthand, absolute, relative → demo.local.dQw4w9WgXcQ.untagged]
//! ```
//!
//! Resolved metadata: `video_ext_untagged` → `.mp4`.
//!
//! # Verification
//!
//! ```bash
//! cargo test -p mediapm demo_hierarchy_golden
//! cargo test -p mediapm --example mediapm_demo -- --skip main_is_exercised
//! cargo run -p mediapm --example mediapm_demo
//! ```
//!
//! The explicit `cargo run --example` run resolves its workspace and user-level
//! tool cache through the shared example roots; embedded tests stay isolated
//! via `MEDIAPM_EXAMPLE_OUTPUT_ROOT` and `MEDIAPM_EXAMPLE_CACHE_ROOT`.
//!
//! `main_is_exercised` runs a real tool sync, which executes the `mediapm`
//! binary as the media-tagger payload; a missing one is built on demand, and a
//! `cargo test-pkg` / `test-all` run builds every target.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use clap::Parser;
use mediapm::config::versions::{RuntimeBoundaryDeviations, runtime_boundary};
use mediapm::{
    AddInsertPosition, ConfigPayloadStaging, ConfigVersionSpec, HierarchyNode, HierarchyNodeKind,
    HierarchyPath, MediaMetadataValue, MediaPmService, MediaRuntimeStorage, MediaSourceSpec,
    MediaStep, MediaStepTool, OutputVariantValue, PlaylistFormat, PlaylistItemRef,
    PlaylistOutputMode, SanitizeNamesConfig, ToolRequirement, TransformInputValue, YtDlpOutputKind,
    YtDlpOutputVariantConfig, example_isolation, load_mediapm_document,
    load_mediapm_state_document, save_mediapm_document,
};
use mediapm_cas::{CasApi, FileSystemCas, Hash};
use mediapm_example_support::platform_binaries::{self, PreflightOptions};
use mediapm_example_support::{ExampleArgs, ExampleRoots};
use mediapm_utils::report::{
    format_example_end, format_example_section, format_example_start, format_note_line, format_rule,
};
use same_file::is_same_file;
use serde::Serialize;

/// Shared result type for this demo.
type ExampleResult<T> = Result<T, Box<dyn Error>>;

/// Embedded tiny MP4 payload containing both video and audio tracks.
const SAMPLE_AV_MP4_BYTES: &[u8] = include_bytes!("../tests/fixtures/media/sample-av.mp4");

/// Payload the offline demo seeds only to have a second object to capture.
///
/// The demo's only local tool is `import`, which copies bytes verbatim, so any
/// second capture it can produce is another object rather than a transformation of
/// the first one. This payload is that object: the demo's scratch step captures
/// it and declares the capture unsaved, so the document shows both halves of the
/// save policy without adding a managed tool or a network fetch.
const OFFLINE_DEMO_SCRATCH_PAYLOAD: &[u8] =
    b"offline demo scratch payload: captured by a step, never linked from the library\n";

const DEMO_MEDIA_ID: &str = "demo.local.dQw4w9WgXcQ";
const DEMO_UNTAGGED_HIERARCHY_ID: &str = "demo.local.dQw4w9WgXcQ.untagged";
const DEMO_MEDIA_FOLDER_HIERARCHY_ID: &str = "demo.local.dQw4w9WgXcQ.media_folder";
const DEMO_METADATA_TITLE: &str = "Never Gonna Give You Up";
const DEMO_METADATA_ARTIST: &str = "Rick Astley";
const DEMO_METADATA_VIDEO_ID: &str = "dQw4w9WgXcQ";
const DEMO_METADATA_SOURCE_LITERAL: &str = "local-fixture";
const DEMO_LIBRARY_ROOT: &str = "music videos";
const DEMO_MEDIA_FOLDER_TEMPLATE: &str =
    "${media.metadata.artist} - ${media.metadata.title} [${media.id}]";
const IMPORT_KIND_CAS_HASH: &str = "cas_hash";

/// Name this example's framing rules carry.
const DEMO_EXAMPLE_NAME: &str = "mediapm_demo";

/// One offline demo run, summarized.
///
/// Paths are deliberately absent except [`Self::library_root`]: the workspace,
/// the document, and the state file all sit at fixed offsets from the artifact
/// root, and a reader who has the manifest has the root. What stays is what no
/// other file records for this run: the counters and the sizes.
#[derive(Debug, Clone, PartialEq, Serialize, schemars::JsonSchema)]
#[schemars(
    title = "mediapm demo manifest",
    description = "Offline demo run manifest. Generated schema for manifest.json."
)]
struct DemoManifest {
    /// JSON Schema reference (relative path).
    #[serde(rename = "$schema")]
    schema: String,
    generated_unix_epoch_seconds: u64,
    configured_tool_count: usize,
    configured_step_count: usize,
    executed_steps: usize,
    cached_steps: usize,
    materialized_paths: usize,
    removed_paths: usize,
    warning_count: usize,
    store_size_bytes: u64,
    store_size_without_delta_bytes: u64,
    store_size_with_delta_bytes: u64,
    store_size_ratio_with_delta_over_without: f64,
    /// The one path anchor: where this run's hierarchy landed.
    library_root: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StoreSizeStats {
    without_delta_bytes: u64,
    with_delta_bytes: u64,
}

impl StoreSizeStats {
    #[must_use]
    #[expect(
        clippy::cast_precision_loss,
        reason = "manifest ratio output is intentionally approximate for human-facing diagnostics"
    )]
    fn ratio_with_delta_over_without(self) -> f64 {
        if self.without_delta_bytes == 0 {
            1.0
        } else {
            self.with_delta_bytes as f64 / self.without_delta_bytes as f64
        }
    }
}

/// This example's whole command line: the shared invocation flags and no
/// route of its own.
#[derive(Debug, Default, Parser)]
#[command(name = "mediapm_demo", about = "Generate a complete mediapm demo workspace")]
struct DemoCli {
    /// Roots and retention, shared by every example.
    #[command(flatten)]
    example: ExampleArgs,
    /// Stage no shims for the other platforms; `MEDIAPM_SKIP_CROSS_BUILD` does the same.
    #[arg(long)]
    no_cross_build: bool,
}

/// Runtime storage for demo runs, using the resolved user-level cache root.
fn example_runtime_storage(roots: &ExampleRoots) -> MediaRuntimeStorage {
    MediaRuntimeStorage {
        user_cache_dir_override: Some(roots.cache_root.clone()),
        user_config_dir_override: Some(roots.workspace_root.join(".mediapm-user-config")),
        ..MediaRuntimeStorage::default()
    }
}

#[derive(Debug, Clone)]
struct DemoRunPaths {
    output_root: PathBuf,
}

fn unix_timestamp_seconds() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |duration| duration.as_secs())
}

fn display_path(path: &Path) -> String {
    path.display().to_string().replace('\\', "/")
}

/// Wipes only a workspace this invocation created. A caller-supplied root is
/// created when missing but is otherwise left intact.
fn reset_output_root(
    roots: &ExampleRoots,
) -> ExampleResult<(PathBuf, Option<mediapm_utils::temp::ManagedTempDir>)> {
    let root = &roots.workspace_root;
    if roots.owns_workspace()
        && root.exists()
        && let Err(error) = example_isolation::remove_dir_all_with_retry(root)
    {
        if is_share_violation_remove_error(&error) {
            let (fallback_dir, fallback_path) = example_isolation::isolated_output_dir()?;
            eprintln!(
                "{}",
                format_note_line(format!(
                    "[demo] canonical artifact root '{}' is locked; using fallback root '{}'",
                    root.display(),
                    fallback_path.display()
                ))
            );
            return Ok((fallback_path, Some(fallback_dir)));
        }

        return Err(error.into());
    }
    fs::create_dir_all(root)?;
    Ok((root.clone(), None))
}

/// Checks the whole source chain: [`example_isolation::remove_dir_all_with_retry`]
/// wraps the OS error in `io::Error::other`, so the sharing violation sits on
/// an inner `io::Error`, not on the one callers see first.
fn is_share_violation_remove_error(error: &(dyn Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(io_error) = error.downcast_ref::<std::io::Error>()
            && (io_error.kind() == std::io::ErrorKind::PermissionDenied
                || io_error.raw_os_error() == Some(32))
        {
            return true;
        }
        current = error.source();
    }
    false
}

fn write_json_file<T>(path: &Path, value: &T) -> ExampleResult<()>
where
    T: Serialize,
{
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, serde_json::to_vec_pretty(value)?)?;
    Ok(())
}

#[must_use]
fn is_hex_segment(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn parse_hash_from_store_object_path(objects_root: &Path, path: &Path) -> Option<Hash> {
    let relative = path.strip_prefix(objects_root).ok()?;
    let mut components = relative.iter();
    let algorithm = components.next()?.to_string_lossy().to_string();
    if algorithm.is_empty() {
        return None;
    }

    let mut hex = String::new();
    for component in components {
        let segment = component.to_string_lossy();
        let segment = segment.strip_suffix(".diff").unwrap_or(segment.as_ref());
        if !is_hex_segment(segment) {
            return None;
        }
        hex.push_str(segment);
    }

    if hex.len() != 64 {
        return None;
    }

    Hash::from_str(&format!("{algorithm}:{hex}")).ok()
}

fn collect_store_object_hashes_recursive(
    objects_root: &Path,
    current_dir: &Path,
    hashes: &mut BTreeSet<Hash>,
) -> ExampleResult<()> {
    for entry in fs::read_dir(current_dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            collect_store_object_hashes_recursive(objects_root, &path, hashes)?;
            continue;
        }

        if !entry.file_type()?.is_file() {
            continue;
        }

        if let Some(hash) = parse_hash_from_store_object_path(objects_root, &path) {
            let _ = hashes.insert(hash);
        }
    }

    Ok(())
}

/// Collects all persisted object hashes currently present in one CAS root.
fn collect_store_object_hashes(cas_root: &Path) -> ExampleResult<BTreeSet<Hash>> {
    let mut hashes = BTreeSet::new();
    let objects_root = cas_root.join("v1");
    if !objects_root.exists() {
        return Ok(hashes);
    }

    collect_store_object_hashes_recursive(&objects_root, &objects_root, &mut hashes)?;

    Ok(hashes)
}

/// Returns lockfile-relative managed path for one materialized output file.
fn managed_relative_path(hierarchy_root: &Path, output_path: &Path) -> ExampleResult<String> {
    let relative = output_path.strip_prefix(hierarchy_root).map_err(|error| {
        std::io::Error::other(format!(
            "materialized path '{}' is outside hierarchy root '{}': {error}",
            output_path.display(),
            hierarchy_root.display()
        ))
    })?;

    Ok(relative.to_string_lossy().replace('\\', "/"))
}

fn output_is_hardlinked_to_cas_object(
    source_path: &Path,
    output_path: &Path,
) -> ExampleResult<bool> {
    if !source_path.is_file() || !output_path.is_file() {
        return Ok(false);
    }

    Ok(is_same_file(source_path, output_path)? && fs::read(source_path)? == fs::read(output_path)?)
}

/// Describes how the CAS blob and the materialized output relate on disk.
///
/// Reported in the "not hardlinked" failure message because the distinct
/// readings name distinct bugs. Equal inodes on different devices would mean
/// a mount boundary between the store and the hierarchy root. Two different
/// inodes are ambiguous on their own and need `nlink` to separate them: when
/// something replaced the *output* path, the blob keeps `nlink=2`; when
/// something replaced the *blob* path, the orphaned inode the output still
/// points at drops to `nlink=1` and the fresh blob file is also `nlink=1`.
#[cfg(unix)]
fn describe_linkage(cas_path: &Path, out_path: &Path) -> String {
    use std::os::unix::fs::MetadataExt;

    match (fs::metadata(cas_path), fs::metadata(out_path)) {
        (Ok(cas), Ok(out)) => format!(
            "cas dev={} ino={} nlink={} | out dev={} ino={} nlink={}",
            cas.dev(),
            cas.ino(),
            cas.nlink(),
            out.dev(),
            out.ino(),
            out.nlink(),
        ),
        (cas, out) => format!(
            "linkage stat failed: cas={} out={}",
            cas.err().map_or_else(|| "ok".to_string(), |error| error.to_string()),
            out.err().map_or_else(|| "ok".to_string(), |error| error.to_string()),
        ),
    }
}

/// Non-unix counterpart of [`describe_linkage`]: no portable inode identity
/// API exists, so report the identity the platform does expose.
#[cfg(not(unix))]
fn describe_linkage(cas_path: &Path, out_path: &Path) -> String {
    format!(
        "cas len={:?} | out len={:?} | same_file={}",
        fs::metadata(cas_path).map(|meta| meta.len()),
        fs::metadata(out_path).map(|meta| meta.len()),
        is_same_file(cas_path, out_path).unwrap_or(false),
    )
}

async fn assert_materialized_output_hardlinked_to_cas(
    cas: &FileSystemCas,
    hierarchy_root: &Path,
    lock: &mediapm::MediaPmState,
    output_path: &Path,
) -> ExampleResult<()> {
    let relative_path = managed_relative_path(hierarchy_root, output_path)?;
    let record = lock.managed_files.get(relative_path.as_str()).ok_or_else(|| {
        std::io::Error::other(format!(
            "managed output '{relative_path}' missing from lockfile tracking"
        ))
    })?;
    let hash = record.hash.parse::<Hash>().map_err(|error| {
        std::io::Error::other(format!(
            "managed output '{relative_path}' has invalid CAS hash '{}': {error}",
            record.hash
        ))
    })?;

    let bytes = std::fs::read(output_path)?;
    let content_hash = Hash::from_content(&bytes);
    if content_hash != hash {
        return Err(std::io::Error::other(format!(
            "managed output '{relative_path}' content hash '{content_hash}' does not match lockfile hash '{hash}'"
        ))
        .into());
    }

    if !output_path.is_file() {
        return Err(std::io::Error::other(format!(
            "materialized output '{}' is missing on disk",
            output_path.display()
        ))
        .into());
    }

    cas.ensure_blob_materialized(hash).await.map_err(|source| {
        std::io::Error::other(format!(
            "ensure CAS blob materialized for managed output '{relative_path}' ({hash}): {source}"
        ))
    })?;
    let source_path = cas.object_path_for_hash(hash).ok_or_else(|| {
        std::io::Error::other(format!(
            "CAS store has no filesystem path for managed output '{relative_path}' ({hash})"
        ))
    })?;

    if !output_is_hardlinked_to_cas_object(&source_path, output_path)? {
        return Err(std::io::Error::other(format!(
            "materialized output '{}' is not hardlinked to CAS object '{}' [{}]",
            output_path.display(),
            source_path.display(),
            describe_linkage(&source_path, output_path),
        ))
        .into());
    }

    Ok(())
}

async fn summarize_store_sizes(
    cas: &FileSystemCas,
    cas_root: &Path,
) -> ExampleResult<StoreSizeStats> {
    let mut without_delta = 0u64;
    let mut with_delta = 0u64;

    for hash in collect_store_object_hashes(cas_root)? {
        let info = cas.stat(hash).await?;
        without_delta = without_delta.saturating_add(info.len);
        with_delta = with_delta.saturating_add(info.len);
    }

    Ok(StoreSizeStats { without_delta_bytes: without_delta, with_delta_bytes: with_delta })
}

fn write_local_av_fixture(path: &Path) -> ExampleResult<Vec<u8>> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    fs::write(path, SAMPLE_AV_MP4_BYTES)?;
    Ok(SAMPLE_AV_MP4_BYTES.to_vec())
}

/// Stores one payload in the demo's CAS and returns its hash.
///
/// The demo seeds every object its steps import this way, including the scratch
/// payload no hierarchy entry links: an import step resolves its payload by hash,
/// so the object has to be in the store before the workflow runs.
async fn seed_object_into_cas(cas: &FileSystemCas, payload: &[u8]) -> ExampleResult<Hash> {
    let hash = cas.put(payload.to_vec().into()).await?;
    Ok(hash)
}

/// Builds the full platform inherited-env-var group for the demo document.
///
/// The demo writes all three platforms so the same `mediapm.ncl` can be synced
/// from any host. Values are the conductor platform defaults; `extra` names are
/// added to every platform (deduped, sorted) for host-provided stub secrets.
fn all_platform_inherited_env_vars(
    extra: &[&str],
) -> mediapm_conductor::config::PlatformInheritedEnvVars {
    let names_for = |platform: &str| {
        let mut names =
            mediapm_conductor::config::default_platform_inherited_env_var_names(platform)
                .iter()
                .map(|&name| name.to_owned())
                .collect::<Vec<_>>();
        for name in extra {
            if !names.iter().any(|existing| existing == name) {
                names.push((*name).to_owned());
            }
        }
        names.sort();
        names.dedup();
        names
    };
    mediapm_conductor::config::PlatformInheritedEnvVars {
        windows: mediapm_utils::Value::Resolved::Explicit(names_for("windows")),
        linux: mediapm_utils::Value::Resolved::Explicit(names_for("linux")),
        macos: mediapm_utils::Value::Resolved::Explicit(names_for("macos")),
    }
}

/// Builds the offline demo's media document: one import step the hierarchy links,
/// and one scratch import step nothing links.
///
/// The kept step's single output is materialized as the demo's untagged media
/// leaf, so it declares `"full"`: the library links to that object, and `full`
/// keeps the blob whole instead of storing it as a delta. The scratch step's
/// output is declared `save = false` because no hierarchy entry reads it, which is
/// what the document demonstrates: the bytes exist after the step and nothing in
/// the library asks the store to keep them.
///
/// Both steps use `import`, the demo's only tool, so the whole chain is local: the
/// scratch payload is seeded beside the media fixture rather than fetched. The
/// scratch step comes first so the media step stays the media's final step: a
/// reader evaluating the pipeline should see the kept capture end it, not a
/// capture the document has already said it will not keep.
#[expect(
    clippy::too_many_lines,
    reason = "this item intentionally keeps end-to-end control flow together so ordering invariants remain explicit during maintenance"
)]
fn configure_document_for_local_tool_chain(
    workspace_root: &Path,
    source_hash: &str,
    scratch_hash: &str,
) -> ExampleResult<(usize, usize)> {
    let mediapm_ncl = workspace_root.join("mediapm.ncl");
    let mut document = load_mediapm_document(&mediapm_ncl)?;

    document.tools = mediapm_utils::value::Raw::Stated(local_demo_tool_requirements());

    let steps = vec![
        MediaStep {
            tool: MediaStepTool::Import,
            input_variants: mediapm_utils::value::Raw::Stated(Vec::new()),
            output_variants: mediapm_utils::value::Raw::Stated(BTreeMap::from([(
                "scratch".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )])),
            options: mediapm_utils::value::Raw::Stated(BTreeMap::from([
                ("kind".to_string(), TransformInputValue::String(IMPORT_KIND_CAS_HASH.to_string())),
                ("hash".to_string(), TransformInputValue::String(scratch_hash.to_string())),
            ])),
        },
        MediaStep {
            tool: MediaStepTool::Import,
            input_variants: mediapm_utils::value::Raw::Stated(Vec::new()),
            output_variants: mediapm_utils::value::Raw::Stated(BTreeMap::from([(
                "video_untagged".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )])),
            options: mediapm_utils::value::Raw::Stated(BTreeMap::from([
                ("kind".to_string(), TransformInputValue::String(IMPORT_KIND_CAS_HASH.to_string())),
                ("hash".to_string(), TransformInputValue::String(source_hash.to_string())),
            ])),
        },
    ];

    let configured_step_count = steps.len();

    document.media = mediapm_utils::value::Raw::Stated(BTreeMap::from([(
        DEMO_MEDIA_ID.to_string(),
        MediaSourceSpec {
            identifiers: mediapm_utils::value::Raw::Stated(
                mediapm::config::MediaIdentifiers::default(),
            ),
            description: mediapm_utils::value::Raw::Stated(
                "Local demo pipeline exercising import".to_string(),
            ),
            title: mediapm_utils::value::Raw::Stated(DEMO_METADATA_TITLE.to_string()),
            artist: mediapm_utils::value::Raw::Stated(String::new()),
            metadata: mediapm_utils::value::Raw::Stated(BTreeMap::from([
                ("title".to_string(), MediaMetadataValue::Literal(DEMO_METADATA_TITLE.to_string())),
                (
                    "artist".to_string(),
                    MediaMetadataValue::Literal(DEMO_METADATA_ARTIST.to_string()),
                ),
                (
                    "video_id".to_string(),
                    MediaMetadataValue::Literal(DEMO_METADATA_VIDEO_ID.to_string()),
                ),
                (
                    "source".to_string(),
                    MediaMetadataValue::Literal(DEMO_METADATA_SOURCE_LITERAL.to_string()),
                ),
                ("video_ext_untagged".to_string(), MediaMetadataValue::Literal(".mp4".to_string())),
            ])),
            variant_hashes: mediapm_utils::value::Raw::Stated(BTreeMap::new()),
            steps: mediapm_utils::value::Raw::Stated(steps),
        },
    )]));

    let media_hierarchy_children = vec![HierarchyNode {
        path: mediapm_utils::value::Raw::Stated(HierarchyPath::from(DEMO_MEDIA_FOLDER_TEMPLATE)),
        kind: mediapm_utils::value::Raw::Stated(HierarchyNodeKind::Folder),
        id: mediapm_utils::Value::Raw::Stated(DEMO_MEDIA_FOLDER_HIERARCHY_ID.to_string()),
        media_id: mediapm_utils::Value::Raw::Missing,
        variant: mediapm_utils::Value::Raw::Missing,
        variants: mediapm_utils::value::Raw::Stated(Vec::new()),
        rename_files: mediapm_utils::value::Raw::Stated(Vec::new()),
        format: mediapm_utils::value::Raw::Stated(PlaylistFormat::M3u8),
        ids: mediapm_utils::value::Raw::Stated(Vec::new()),
        sanitize_names: mediapm_utils::value::Raw::Stated(SanitizeNamesConfig::Default),
        children: mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
            path: mediapm_utils::value::Raw::Stated(HierarchyPath::from(
                "${media.metadata.artist} - ${media.metadata.title} [${media.id}].untagged${media.metadata.video_ext_untagged}",
            )),
            kind: mediapm_utils::value::Raw::Stated(HierarchyNodeKind::Media),
            id: mediapm_utils::Value::Raw::Stated(DEMO_UNTAGGED_HIERARCHY_ID.to_string()),
            media_id: mediapm_utils::Value::Raw::Stated(DEMO_MEDIA_ID.to_string()),
            variant: mediapm_utils::Value::Raw::Stated("video_untagged".to_string()),
            variants: mediapm_utils::value::Raw::Stated(Vec::new()),
            rename_files: mediapm_utils::value::Raw::Stated(Vec::new()),
            format: mediapm_utils::value::Raw::Stated(PlaylistFormat::M3u8),
            ids: mediapm_utils::value::Raw::Stated(Vec::new()),
            sanitize_names: mediapm_utils::value::Raw::Stated(SanitizeNamesConfig::Default),
            children: mediapm_utils::value::Raw::Stated(Vec::new()),
        }]),
    }];

    document.hierarchy = mediapm_utils::Value::Raw::Stated(vec![
        HierarchyNode {
            path: mediapm_utils::value::Raw::Stated(HierarchyPath::from(DEMO_LIBRARY_ROOT)),
            kind: mediapm_utils::value::Raw::Stated(HierarchyNodeKind::Folder),
            id: mediapm_utils::Value::Raw::Missing,
            media_id: mediapm_utils::Value::Raw::Missing,
            variant: mediapm_utils::Value::Raw::Missing,
            variants: mediapm_utils::value::Raw::Stated(Vec::new()),
            rename_files: mediapm_utils::value::Raw::Stated(Vec::new()),
            format: mediapm_utils::value::Raw::Stated(PlaylistFormat::M3u8),
            ids: mediapm_utils::value::Raw::Stated(Vec::new()),
            sanitize_names: mediapm_utils::value::Raw::Stated(SanitizeNamesConfig::Default),
            children: mediapm_utils::value::Raw::Stated(media_hierarchy_children),
        },
        HierarchyNode {
            path: mediapm_utils::value::Raw::Stated(HierarchyPath::from("playlists")),
            kind: mediapm_utils::value::Raw::Stated(HierarchyNodeKind::Folder),
            id: mediapm_utils::Value::Raw::Missing,
            media_id: mediapm_utils::Value::Raw::Missing,
            variant: mediapm_utils::Value::Raw::Missing,
            variants: mediapm_utils::value::Raw::Stated(Vec::new()),
            rename_files: mediapm_utils::value::Raw::Stated(Vec::new()),
            format: mediapm_utils::value::Raw::Stated(PlaylistFormat::M3u8),
            ids: mediapm_utils::value::Raw::Stated(Vec::new()),
            sanitize_names: mediapm_utils::value::Raw::Stated(SanitizeNamesConfig::Default),
            children: mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
                path: mediapm_utils::value::Raw::Stated(HierarchyPath::from("local-demo.m3u8")),
                kind: mediapm_utils::value::Raw::Stated(HierarchyNodeKind::Playlist),
                id: mediapm_utils::Value::Raw::Missing,
                media_id: mediapm_utils::Value::Raw::Missing,
                variant: mediapm_utils::Value::Raw::Missing,
                variants: mediapm_utils::value::Raw::Stated(Vec::new()),
                rename_files: mediapm_utils::value::Raw::Stated(Vec::new()),
                format: mediapm_utils::value::Raw::Stated(PlaylistFormat::M3u8),
                ids: mediapm_utils::Value::Raw::Stated(vec![
                    // Shorthand: the id alone, rendered as a path relative to the
                    // playlist.
                    PlaylistItemRef::Shorthand(DEMO_UNTAGGED_HIERARCHY_ID.to_string()),
                    // Object form with the explicit absolute mode: the same id,
                    // rendered from the library root.
                    PlaylistItemRef::Object {
                        id: DEMO_UNTAGGED_HIERARCHY_ID.to_string(),
                        path: mediapm_utils::Value::Raw::Stated(PlaylistOutputMode::Absolute),
                    },
                    // Object form with the explicit relative mode: the same id
                    // again, spelled out rather than implied.
                    PlaylistItemRef::Object {
                        id: DEMO_UNTAGGED_HIERARCHY_ID.to_string(),
                        path: mediapm_utils::Value::Raw::Stated(PlaylistOutputMode::Relative),
                    },
                ]),
                sanitize_names: mediapm_utils::value::Raw::Stated(SanitizeNamesConfig::Default),
                children: mediapm_utils::value::Raw::Stated(Vec::new()),
            }]),
        },
    ]);

    // Expose all runtime-storage fields with explicit default values so the
    // written mediapm.ncl documents every runtime knob by default.
    // `runtime_boundary` spells the whole surface out; the deviations below are
    // the only knobs this demo moves away from it.
    document.runtime =
        mediapm_utils::value::Raw::Stated(runtime_boundary(RuntimeBoundaryDeviations {
            // Materialized hierarchy root directory.
            // Default: workspace root containing `mediapm.ncl`.
            hierarchy_root_dir: Some("media".to_string()),
            // Machine-managed mediapm state path relative to workspace root.
            // Default: `.mediapm/state.json` (JSON always-write).
            // Spelled out as explicitly unset so the written document demonstrates
            // the unset state rather than silently receiving the default.
            mediapm_state_config: None,
            // Write every platform so the document can be synced from any host.
            platform_inherited_env_vars: Some(all_platform_inherited_env_vars(&[])),
            ..RuntimeBoundaryDeviations::default()
        }));

    save_mediapm_document(&mediapm_ncl, &document)?;
    Ok((document.tools_map().len(), configured_step_count))
}

/// Tool requirements for the offline demo.
///
/// Only `import` is declared. The demo's defining property is that it needs no
/// network, and every other tool in the previous chain broke that: `ffmpeg`,
/// `sd`, and `rsgain` fetch real payloads, and `media-tagger` is classified
/// impure because it performs network lookups at run time (see
/// `tools/workflows/media_tagger.rs`).
fn local_demo_tool_requirements() -> BTreeMap<String, ToolRequirement> {
    BTreeMap::from([(
        "import".to_string(),
        ToolRequirement {
            version_spec: mediapm_utils::value::Raw::Stated(ConfigVersionSpec::Latest),
            dependencies: mediapm_utils::value::Raw::Stated(BTreeMap::new()),
            recheck_seconds: mediapm_utils::value::Raw::Stated(
                mediapm::config::ToolRecheck::Always,
            ),
            payload_staging: mediapm_utils::value::Raw::Stated(ConfigPayloadStaging::Inherit),
            ..ToolRequirement::default()
        },
    )])
}

fn configure_document_for_tools_only_precheck(workspace_root: &Path) -> ExampleResult<usize> {
    let mediapm_ncl = workspace_root.join("mediapm.ncl");
    let mut document = load_mediapm_document(&mediapm_ncl)?;
    document.tools = mediapm_utils::value::Raw::Stated(local_demo_tool_requirements());
    document.media_map_mut().clear();
    document.hierarchy_list_mut().clear();
    save_mediapm_document(&mediapm_ncl, &document)?;
    Ok(document.tools_map().len())
}

/// Pre-seeds GitHub metadata cache entries so tool-update precheck does not
/// depend on live API responses during hermetic demo test runs. Callers must
/// gate this behind [`example_isolation::uses_isolated_cache_root`]; the
/// hardcoded entries must never be written into an explicit run's cache.
async fn seed_tool_metadata_cache_for_demo_precheck(cache_root: &Path) -> ExampleResult<()> {
    use mediapm_conductor::cache::{Cache, CacheDomainConfig};
    use mediapm_conductor::cache_user_level::UserLevelCache;

    const METADATA_DOMAIN: &str = "tool_metadata";
    let metadata_domain = CacheDomainConfig {
        domain: METADATA_DOMAIN.to_string(),
        index_file_name: "tool_metadata.json".to_string(),
        entry_ttl_seconds: 24 * 60 * 60,
        index_schema_ref: None,
    };
    let cache = Cache::open(cache_root, &[metadata_domain])
        .await
        .map_err(|e| std::io::Error::other(format!("open tool metadata cache: {e}")))?;
    let cache = UserLevelCache::from_cache(cache);

    for (api_url, tag, hash) in [
        (
            "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest",
            "2025.07.15",
            "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
        ),
        (
            "https://api.github.com/repos/denoland/deno/releases/latest",
            "v2.2.12",
            "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
        ),
        (
            "https://api.github.com/repos/complexlogic/rsgain/releases/latest",
            "v3.7",
            "c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2",
        ),
        (
            "https://api.github.com/repos/chmln/sd/releases/latest",
            "v1.1.0",
            "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3",
        ),
    ] {
        cache.store_bytes(METADATA_DOMAIN, api_url, format!("{tag}\n{hash}").as_bytes()).await;
    }

    cache
        .store_bytes(
            METADATA_DOMAIN,
            "https://api.github.com/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10",
            b"autobuild-2025-07-15-12-00",
        )
        .await;
    cache
        .store_bytes(
            METADATA_DOMAIN,
            "https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
            b"1759500000_N-127260-g7bc3576910",
        )
        .await;

    // Stop the seed cache's maintenance loop before returning: the caller's
    // cache root outlives this call, and dropping the handle only requests
    // that stop, so a prune pass could otherwise write into the root after
    // it is removed.
    cache.shutdown().await;

    Ok(())
}

/// Runs the tools-update precheck: writes a tools-only document, syncs tools, and compares the
/// reported deployment count against the number of declared tools.
///
/// The demo declares only `import`, a builtin, and reconciles into a workspace with no recorded
/// tool entry, so the pass deploys it: `added_tools` equals the declared tool count and
/// `updated_tools` is zero. A builtin is deployed rather than updated here because no prior entry
/// exists to differ from, not because a higher version was found. Stale-version detection is
/// covered where it can run hermetically: `tests/int/tool_sync/composite.rs` carries stale
/// canonical version to needs-sync in the default suite through the ungated
/// `sync_logical_requires_sync_*` tests, and `tests/int/tool_sync/counters.rs` pins what each
/// counter means.
async fn run_tools_update_precheck(
    service: &mut MediaPmService<mediapm_cas::FileSystemCas>,
    workspace_root: &Path,
    roots: &ExampleRoots,
) -> ExampleResult<(usize, usize)> {
    // Seed hardcoded metadata only for hermetic test runs; explicit runs
    // (env unset) use their resolved cache and fetch live metadata.
    if example_isolation::uses_isolated_cache_root() {
        seed_tool_metadata_cache_for_demo_precheck(&roots.cache_root).await?;
    }

    let expected_declared_tools = configure_document_for_tools_only_precheck(workspace_root)?;
    // The document is re-read from disk rather than taken from the service:
    // the precheck only needs the written `mediapm.ncl` contents, and
    // `sync_tools_with_tag_update_checks` re-reads the document itself.
    let document = load_mediapm_document(&workspace_root.join("mediapm.ncl"))?;
    if !document.media_map().is_empty() || !document.hierarchy_list().is_empty() {
        return Err("tools-update precheck must start with empty media/hierarchy".into());
    }

    // The workspace records no tool entry, so every declared tool is deployed
    // and none can be an update. See this function's doc comment.
    let summary = service
        .sync_tools_with_tag_update_checks(None, false, mediapm::CacheTtls::default())
        .await?;
    if summary.added_tools != expected_declared_tools || summary.updated_tools != 0 {
        return Err(format!(
            "tools-update precheck expected {expected_declared_tools} added tools and no update but observed added={} updated={} (unchanged {:?}, warnings {:?})",
            summary.added_tools,
            summary.updated_tools,
            summary.unchanged_tools,
            summary.warnings,
        )
        .into());
    }

    Ok((summary.updated_tools, summary.added_tools))
}
/// Generates the demo workspace and, when `run_sync` is set, its materialized tree.
///
/// Each service-using phase opens a fresh `MediaPmService` and shuts it down
/// before the next phase, matching independent `mediapm sync` invocations.
#[allow(clippy::too_many_lines)]
async fn generate_demo_outputs(
    run_sync: bool,
    roots: &ExampleRoots,
) -> ExampleResult<DemoRunPaths> {
    let (root, _fallback_output) = reset_output_root(roots)?;
    let workspace_root = root.clone();

    let source_path = workspace_root.join("input").join("sample-av.mp4");
    let source_bytes = write_local_av_fixture(&source_path)?;

    let runtime_storage = example_runtime_storage(roots);

    // Setup phase: precheck (optional), seed CAS objects, add local source,
    // and write the demo document through public service/config APIs.
    let mut setup_service = MediaPmService::new_fs_at_with_runtime_storage_overrides(
        &workspace_root,
        runtime_storage.clone(),
    )
    .await?;
    let setup_result = async {
        let paths = setup_service.paths().clone();

        if run_sync {
            print_lines(&[format_rule("first sync")]);
        }

        let (_precheck_updated_tools, _precheck_added_tools) = if run_sync {
            run_tools_update_precheck(&mut setup_service, &workspace_root, roots).await?
        } else {
            (0, 0)
        };

        let source_path = workspace_root.join("input").join("sample-av.mp4");
        let (source_hash_text, scratch_hash_text) = {
            // Clone the service's CAS handle instead of reopening the same root:
            // `FileSystemCas::open` would re-acquire the directory lock and hit
            // `LockContention` because the service already holds it.
            let cas = setup_service.conductor().cas().clone();
            let source_hash = seed_object_into_cas(&cas, &source_bytes).await?;
            let scratch_hash = seed_object_into_cas(&cas, OFFLINE_DEMO_SCRATCH_PAYLOAD).await?;
            (source_hash.to_string(), scratch_hash.to_string())
        };

        let auto_added_media_id = setup_service
            .add_local_source(&source_path, "ffprobe", None, AddInsertPosition::End)
            .await?;
        let auto_added_document = load_mediapm_document(&paths.mediapm_ncl)?;
        let auto_added_source =
            auto_added_document.media_map().get(&auto_added_media_id).ok_or_else(|| {
                std::io::Error::other(format!(
                    "demo preflight add_local_source media '{auto_added_media_id}' missing from mediapm.ncl"
                ))
            })?;
        if auto_added_source.title_text().trim().is_empty() {
            return Err(std::io::Error::other(
                "demo preflight add_local_source produced empty title",
            )
            .into());
        }
        if auto_added_source.description_text().trim().is_empty() {
            return Err(std::io::Error::other(
                "demo preflight add_local_source produced empty description",
            )
            .into());
        }

        let (configured_tool_count, configured_step_count) =
            configure_document_for_local_tool_chain(
                &workspace_root,
                &source_hash_text,
                &scratch_hash_text,
            )?;
        Ok::<_, Box<dyn Error>>((configured_tool_count, configured_step_count))
    }
    .await;
    let setup_shutdown = setup_service.shutdown().await;
    drop(setup_service);
    let (configured_tool_count, configured_step_count) = match (setup_result, setup_shutdown) {
        (Ok(value), Ok(())) => value,
        (Ok(_), Err(error)) => return Err(error.into()),
        (Err(error), Ok(()) | Err(_)) => return Err(error),
    };

    let (executed_steps, cached_steps, materialized_paths, removed_paths, warning_count) =
        if run_sync {
            // First sync: fresh service.
            let mut first_service = MediaPmService::new_fs_at_with_runtime_storage_overrides(
                &workspace_root,
                runtime_storage.clone(),
            )
            .await?;
            let first_result = async {
                let effective_paths = first_service
                    .resolve_effective_paths()
                    .map_err(|e| std::io::Error::other(format!("resolve effective paths: {e}")))?;
                mediapm::output::print_auth_in_use(&effective_paths.auth_file)?;
                let diagnostic_sink =
                    std::sync::Arc::new(mediapm_utils::report::StderrDiagnosticSink);
                let options = mediapm::SyncLibraryOptions {
                    observer: Some(std::sync::Arc::new(mediapm::output::observer::CliSyncObserver)),
                    diagnostic_sink: Some(diagnostic_sink.clone()),
                    summary_sink: Some(std::sync::Arc::new(
                        mediapm_utils::report::StdoutSummarySink,
                    )),
                    ..Default::default()
                };
                let started = std::time::Instant::now();
                let summary = first_service.sync_library_with_options(options).await?;
                if cfg!(test) {
                    eprintln!(
                        "{}",
                        format_note_line(format!(
                            "demo sync timing: first sync took {:?}",
                            started.elapsed()
                        ))
                    );
                }
                Ok::<_, Box<dyn Error>>(summary)
            }
            .await;
            let first_shutdown = first_service.shutdown().await;
            drop(first_service);
            let summary = match (first_result, first_shutdown) {
                (Ok(value), Ok(())) => value,
                (Ok(_), Err(error)) => return Err(error.into()),
                (Err(error), Ok(()) | Err(_)) => return Err(error),
            };
            if summary.warnings.iter().any(|w| w.contains("failed step")) {
                return Err(
                    format!("sync_library workflow warnings: {:?}", summary.warnings).into()
                );
            }

            // Second sync: fresh service, independent invocation.
            print_lines(&[format_rule("second sync (idempotency)")]);
            let mut second_service = MediaPmService::new_fs_at_with_runtime_storage_overrides(
                &workspace_root,
                runtime_storage.clone(),
            )
            .await?;
            let second_result = async {
                let diagnostic_sink =
                    std::sync::Arc::new(mediapm_utils::report::StderrDiagnosticSink);
                let second_options = mediapm::SyncLibraryOptions {
                    observer: Some(std::sync::Arc::new(mediapm::output::observer::CliSyncObserver)),
                    diagnostic_sink: Some(diagnostic_sink.clone()),
                    summary_sink: Some(std::sync::Arc::new(
                        mediapm_utils::report::StdoutSummarySink,
                    )),
                    ..Default::default()
                };
                let started = std::time::Instant::now();
                let second = second_service.sync_library_with_options(second_options).await?;
                if cfg!(test) {
                    eprintln!(
                        "{}",
                        format_note_line(format!(
                            "demo sync timing: second sync took {:?}",
                            started.elapsed()
                        ))
                    );
                }
                Ok::<_, Box<dyn Error>>(second)
            }
            .await;
            let second_shutdown = second_service.shutdown().await;
            drop(second_service);
            let second = match (second_result, second_shutdown) {
                (Ok(value), Ok(())) => value,
                (Ok(_), Err(error)) => return Err(error.into()),
                (Err(error), Ok(()) | Err(_)) => return Err(error),
            };
            if second.workflow.executed != 0 {
                return Err(format!(
                    "idempotency re-run executed {} steps, want 0; warnings: {:?}",
                    second.workflow.executed, second.warnings
                )
                .into());
            }
            (
                summary.workflow.executed,
                summary.workflow.cached,
                summary.materialize.paths,
                summary.materialize.removed,
                summary.warnings.len(),
            )
        } else {
            (0, 0, 0, 0, 0)
        };

    // Verification reads persisted outputs after the independent runs.
    let effective_paths =
        mediapm::resolve_effective_paths_for_root(&workspace_root, &runtime_storage)?;
    let cas_root = effective_paths.runtime_root.join("store");
    let cas = FileSystemCas::open(&cas_root).await?;
    let store_size_stats = summarize_store_sizes(&cas, &cas_root).await?;

    let materialized = effective_paths
        .hierarchy_root_dir
        .join("music videos")
        .join(format!("{DEMO_METADATA_ARTIST} - {DEMO_METADATA_TITLE} [{DEMO_MEDIA_ID}]"))
        .join(format!(
            "{DEMO_METADATA_ARTIST} - {DEMO_METADATA_TITLE} [{DEMO_MEDIA_ID}].untagged.mp4"
        ));

    let lock = load_mediapm_state_document(&effective_paths.mediapm_state_json)?;
    if run_sync {
        let hierarchy_root = &effective_paths.hierarchy_root_dir;
        assert_materialized_output_hardlinked_to_cas(&cas, hierarchy_root, &lock, &materialized)
            .await?;
    }
    drop(cas);

    let manifest = DemoManifest {
        schema: "manifest.v1.schema.json".to_owned(),
        generated_unix_epoch_seconds: unix_timestamp_seconds(),
        configured_tool_count,
        configured_step_count,
        executed_steps,
        cached_steps,
        materialized_paths,
        removed_paths,
        warning_count,
        store_size_bytes: store_size_stats.with_delta_bytes,
        store_size_without_delta_bytes: store_size_stats.without_delta_bytes,
        store_size_with_delta_bytes: store_size_stats.with_delta_bytes,
        store_size_ratio_with_delta_over_without: store_size_stats.ratio_with_delta_over_without(),
        library_root: display_path(&effective_paths.hierarchy_root_dir),
    };

    let manifest_path = root.join("manifest.json");
    write_json_file(&manifest_path, &manifest)?;
    let manifest_schema = schemars::schema_for!(DemoManifest);
    let mut manifest_schema_value = serde_json::to_value(&manifest_schema)
        .map_err(|e| format!("serialize demo manifest schema: {e}"))?;
    if let Some(object) = manifest_schema_value.as_object_mut() {
        object.insert(
            "title".to_owned(),
            serde_json::Value::String("mediapm demo manifest".to_owned()),
        );
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Offline demo run manifest. Generated schema for manifest.json.".to_owned(),
            ),
        );
    }
    write_json_file(&root.join("manifest.v1.schema.json"), &manifest_schema_value)?;

    Ok(DemoRunPaths { output_root: root.clone() })
}

/// The opening block: identity and where this run puts its artifacts.
fn start_framing_lines(output_root: &Path) -> [String; 2] {
    [
        format_example_start(DEMO_EXAMPLE_NAME),
        format_example_section(
            "start",
            [format!("generated outputs root: {}", output_root.display())],
        ),
    ]
}

/// The closing block: result facts and the elapsed time for the whole run.
fn result_framing_lines(output_root: &Path, elapsed: std::time::Duration) -> [String; 2] {
    [
        format_example_section(
            "result",
            [
                format!("generated outputs root: {}", output_root.display()),
                format!("elapsed: {:.3} s", elapsed.as_secs_f64()),
            ],
        ),
        format_example_end(DEMO_EXAMPLE_NAME),
    ]
}

/// Prints whole lines, one per stdout line, recording them for the embedded
/// test that pins the framing sequence.
fn print_lines(lines: &[String]) {
    for line in lines {
        #[cfg(test)]
        FRAMING_LINES.with(|buffer| buffer.borrow_mut().push(line.clone()));
        println!("{line}");
    }
}

#[cfg(test)]
thread_local! {
    /// Framing lines in print order, read by `main_is_exercised`.
    static FRAMING_LINES: std::cell::RefCell<Vec<String>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn emit_demo_error(
    err: &(dyn std::error::Error + 'static),
    sink: &dyn mediapm_utils::report::DiagnosticSink,
) {
    use mediapm_utils::report::format_diagnostic_error_block;
    if let Some(mpm) = err.downcast_ref::<mediapm::MediaPmError>() {
        if let mediapm::MediaPmError::WorkflowFailureReported { diagnostics, .. } = mpm {
            // Conductor already emitted the workflow failure block.
            for diagnostic in diagnostics {
                match diagnostic.severity {
                    mediapm_utils::report::DiagnosticSeverity::Warning => {
                        sink.emit_warning(&diagnostic.render_warning_line());
                    }
                    mediapm_utils::report::DiagnosticSeverity::Error => {
                        sink.emit_error(&diagnostic.render_error_block());
                    }
                }
            }
            return;
        }
        sink.emit_error(&mediapm::diagnostics::render_error_block(mpm));
        return;
    }
    // Some demo errors are wrapped as strings/Box<dyn Error>.
    if let Some(mpm) = err.source().and_then(|e| e.downcast_ref::<mediapm::MediaPmError>()) {
        if let mediapm::MediaPmError::WorkflowFailureReported { diagnostics, .. } = mpm {
            // Conductor already emitted the workflow failure block.
            for diagnostic in diagnostics {
                match diagnostic.severity {
                    mediapm_utils::report::DiagnosticSeverity::Warning => {
                        sink.emit_warning(&diagnostic.render_warning_line());
                    }
                    mediapm_utils::report::DiagnosticSeverity::Error => {
                        sink.emit_error(&diagnostic.render_error_block());
                    }
                }
            }
            return;
        }
        sink.emit_error(&mediapm::diagnostics::render_error_block(mpm));
        return;
    }
    sink.emit_error(&format_diagnostic_error_block(format!("{err}"), &[]));
}

fn print_demo_error(err: &(dyn std::error::Error + 'static)) {
    emit_demo_error(err, &mediapm_utils::report::StderrDiagnosticSink);
}

async fn async_main() -> ExampleResult<()> {
    // Under `cargo test` argv belongs to the harness; the parser is tested
    // directly and the embedded test passes defaults through the env roots.
    let cli = if cfg!(test) { DemoCli::default() } else { DemoCli::parse() };
    let roots =
        ExampleRoots::resolve_without_auth(&cli.example, Path::new(env!("CARGO_MANIFEST_DIR")))?;
    let started = std::time::Instant::now();

    print_lines(&start_framing_lines(&roots.workspace_root));

    // A tool sync provisions the `mediapm` executable itself for every
    // platform, which an example never cross-builds: the host gets the binary
    // cargo built beside this example, the others marked shims under the cache
    // root. `--no-cross-build` and `MEDIAPM_SKIP_CROSS_BUILD` restore the
    // provisioner's own hard error instead. The env lock serializes the write
    // against other examples.
    {
        let _env_lock = mediapm::example_isolation::lock_process_env();
        platform_binaries::ensure_self_binaries(
            &roots.cache_root,
            PreflightOptions::from_flag(cli.no_cross_build),
        )?;
    }
    let paths = Box::pin(generate_demo_outputs(true, &roots)).await?;
    print_lines(&result_framing_lines(&paths.output_root, started.elapsed()));
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(err) = async_main().await {
        print_demo_error(err.as_ref());
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use bytes::Bytes;
    use clap::Parser;
    use mediapm::example_isolation::{self, IsolatedExampleRoots};
    use mediapm::{ManagedFileRecord, MediaPmState};
    use mediapm_cas::{CasApi, FileSystemCas};
    use mediapm_example_support::{ExampleArgs, ExampleRoots};

    use super::{
        DEMO_LIBRARY_ROOT, DEMO_MEDIA_ID, DEMO_METADATA_ARTIST, DEMO_METADATA_TITLE,
        SAMPLE_AV_MP4_BYTES, is_same_file,
    };

    /// Roots for a test: the env overrides installed by `IsolatedExampleRoots`
    /// are read by the shared resolver, so no test argv is parsed.
    fn test_roots() -> ExampleRoots {
        ExampleRoots::resolve_without_auth(
            &ExampleArgs::default(),
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )
        .expect("resolve test roots")
    }

    /// Strips styling so a framing assertion reads the grammar, not the terminal.
    fn plain(line: &str) -> String {
        console::strip_ansi_codes(line).into_owned()
    }

    /// A caller-supplied env root must keep files the demo did not generate:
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

    /// A workflow failure already reported by conductor renders only
    /// mediapm-owned secondary diagnostics (no duplicate workflow headline).
    #[test]
    fn workflow_failure_reported_renders_only_secondary_diagnostics() {
        use mediapm::diagnostics::{
            MediaPmDiagnostic, MediaPmDiagnosticContext, MediaPmDiagnosticSubject,
        };
        use mediapm_utils::report::{DiagnosticLine, DiagnosticSink};
        use std::sync::Mutex;

        #[derive(Default)]
        struct RecordingSink {
            warnings: Mutex<Vec<String>>,
            errors: Mutex<Vec<String>>,
        }

        impl DiagnosticSink for RecordingSink {
            fn emit_warning(&self, line: &str) {
                self.warnings.lock().expect("lock").push(line.to_owned());
            }

            fn emit_error(&self, block: &str) {
                self.errors.lock().expect("lock").push(block.to_owned());
            }
        }

        let err = mediapm::MediaPmError::WorkflowFailureReported {
            message: "workflow failed before materialization: 1 failed step(s), 0 blocked step(s)\n- step '1.1/import/primary/ingest' failed\n  command exited with code 2".to_owned(),
            diagnostics: vec![
                MediaPmDiagnostic::warning(
                    MediaPmDiagnosticSubject::ToolSync,
                    "stale tool payload could not be removed",
                    Vec::new(),
                )
                .with_context(MediaPmDiagnosticContext::AfterWorkflowFailure),
                MediaPmDiagnostic::error(
                    MediaPmDiagnosticSubject::StateSave,
                    "failed to save mediapm state after workflow failure: permission denied",
                    vec![DiagnosticLine::new(0, "path: /tmp/state.json".to_owned())],
                )
                .with_context(MediaPmDiagnosticContext::AfterWorkflowFailure),
            ],
        };

        let sink = RecordingSink::default();
        super::emit_demo_error(&err, &sink);

        let warnings = sink.warnings.lock().expect("lock").clone();
        let errors = sink.errors.lock().expect("lock").clone();
        assert_eq!(warnings.len(), 1, "one secondary warning: {warnings:?}");
        assert!(warnings[0].contains("stale tool payload could not be removed"));
        assert_eq!(errors.len(), 1, "one secondary error: {errors:?}");
        assert!(errors[0].contains("failed to save mediapm state after workflow failure"));
        assert!(errors[0].contains("path: /tmp/state.json"));
        assert!(
            !errors.iter().any(|block| block.contains("workflow error:")),
            "conductor headline/message must not be duplicated: {errors:?}"
        );
        assert!(
            !errors.iter().any(|block| block.contains("Error:")),
            "no raw debug Error output: {errors:?}"
        );
        assert!(
            !warnings.iter().any(|line| line.contains("workflow error:")),
            "no duplicate workflow headline in warnings: {warnings:?}"
        );
    }

    /// Executes the documented example entry point via `main()` in full-sync mode
    /// and pins the framing sequence: identity and start block, one rule per sync,
    /// then the result block and the closing identity.
    #[test]
    fn main_is_exercised() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let roots = test_roots();

        // `main` frames the root `reset_output_root` resolves, and a sharing
        // violation can make that an isolated fallback. Resolve it the same
        // way here instead of assuming the workspace root; the fallback stays
        // alive until the assertion.
        let (output_root, _fallback_output) =
            super::reset_output_root(&roots).expect("resolve the demo output root");

        super::FRAMING_LINES.with(|buffer| buffer.borrow_mut().clear());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_stack_size(32 * 1024 * 1024)
            .enable_all()
            .build()
            .expect("tokio runtime");
        runtime.block_on(super::async_main()).expect("example main should run to completion");

        let framing: Vec<String> = super::FRAMING_LINES
            .with(|buffer| buffer.borrow().iter().map(|line| plain(line)).collect());
        assert_eq!(framing.len(), 6, "start + 2 sync rules + result + end: {framing:?}");
        let start = super::start_framing_lines(&roots.workspace_root);
        assert_eq!(framing[0], plain(&start[0]), "start banner");
        assert_eq!(framing[1], plain(&start[1]), "start section names the workspace root");
        assert_eq!(framing[2], plain(&mediapm_utils::report::format_rule("first sync")));
        assert_eq!(
            framing[3],
            plain(&mediapm_utils::report::format_rule("second sync (idempotency)"))
        );
        let result = &framing[4];
        assert!(result.contains("── result ──"), "result section: {result}");
        assert!(
            result.contains(&format!("→ generated outputs root: {}", output_root.display())),
            "result names the output root: {result}"
        );
        let elapsed = result
            .lines()
            .find(|line| line.contains("→ elapsed:"))
            .expect("result section contains an elapsed line");
        assert!(
            elapsed.trim_end().ends_with(" s"),
            "elapsed is seconds with a space before the unit: {elapsed}"
        );
        let seconds: f64 = elapsed
            .split("elapsed:")
            .nth(1)
            .expect("elapsed value")
            .trim()
            .trim_end_matches(" s")
            .parse()
            .expect("elapsed seconds parse as f64");
        assert!(seconds >= 0.0, "elapsed is non-negative: {seconds}");
        let millis = elapsed
            .split("elapsed:")
            .nth(1)
            .expect("elapsed value")
            .trim()
            .trim_end_matches(" s")
            .split('.')
            .nth(1)
            .expect("decimal part");
        assert_eq!(millis.len(), 3, "elapsed renders with 3 decimals: {elapsed}");
        assert_eq!(
            framing[5],
            plain(&mediapm_utils::report::format_example_end(super::DEMO_EXAMPLE_NAME))
        );
    }

    /// Both demo entry points announce auth through the mediapm-owned printer
    /// before their first sync, so the banner text cannot drift from the CLI's.
    #[test]
    fn demos_announce_auth_through_the_shared_printer_before_syncing() {
        for (name, source) in [
            ("mediapm_demo.rs", include_str!("mediapm_demo.rs")),
            ("mediapm_demo_online.rs", include_str!("mediapm_demo_online.rs")),
        ] {
            let banner_at = source
                .find("mediapm::output::print_auth_in_use(")
                .unwrap_or_else(|| panic!("{name} must print the shared auth banner"));
            let sync_at = source
                .find(".sync_library_with_options(")
                .unwrap_or_else(|| panic!("{name} must run a library sync"));
            assert!(banner_at < sync_at, "the auth banner must precede the first sync in {name}");
        }
    }

    /// D10: a manifest is a summary of one run, so it must not restate what the
    /// workspace already holds.
    #[tokio::test]
    async fn offline_manifest_keeps_summary_and_one_anchor() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let roots = test_roots();
        let run = Box::pin(super::generate_demo_outputs(true, &roots))
            .await
            .expect("demo output generation");
        let manifest_text =
            std::fs::read_to_string(run.output_root.join("manifest.json")).expect("read manifest");
        let manifest: serde_json::Value =
            serde_json::from_str(&manifest_text).expect("manifest JSON");

        for absent in [
            "output_root",
            "workspace_root",
            "source_file_path",
            "mediapm_ncl_path",
            "conductor_user_ncl_path",
            "conductor_generated_ncl_path",
            "mediapm_state_json_path",
            "profile_path",
            "materialized_hardlinked_to_cas",
            "media_id",
            "source_hash",
            "materialization_preference_order",
        ] {
            assert!(
                manifest.get(absent).is_none(),
                "the manifest must not restate {absent}, which another file already holds"
            );
        }

        for present in [
            "configured_tool_count",
            "configured_step_count",
            "executed_steps",
            "cached_steps",
            "materialized_paths",
            "removed_paths",
            "warning_count",
            "store_size_bytes",
        ] {
            assert!(
                manifest.get(present).is_some(),
                "the manifest is the only record of {present} for this run"
            );
        }

        assert!(
            manifest["library_root"].is_string(),
            "the manifest needs one anchor so a reader can find the tree it describes"
        );
    }

    /// The demo writes inherited env vars for every platform so a configured
    /// document can be synced from any host, not only the host that wrote it.
    #[tokio::test]
    async fn mediapm_ncl_records_inherited_env_vars_for_all_platforms() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let roots = test_roots();
        let run = Box::pin(super::generate_demo_outputs(false, &roots))
            .await
            .expect("configure demo outputs");
        let doc = mediapm::load_mediapm_document(&run.output_root.join("mediapm.ncl"))
            .expect("load mediapm.ncl");
        let envs = &doc
            .runtime
            .as_stated()
            .expect("runtime")
            .conductor
            .as_stated()
            .expect("conductor")
            .environment
            .platform_inherited_env_vars;
        for platform in ["windows", "linux", "macos"] {
            let names = envs
                .value()
                .env_names_for(platform)
                .unwrap_or_else(|| panic!("mediapm.ncl missing platform {platform}"));
            let mut expected =
                mediapm_conductor::config::default_platform_inherited_env_var_names(platform)
                    .iter()
                    .map(|&name| name.to_owned())
                    .collect::<Vec<_>>();
            expected.sort();
            expected.dedup();
            let mut actual = names.clone();
            actual.sort();
            actual.dedup();
            assert_eq!(
                actual, expected,
                "platform {platform} should record exactly the conductor defaults"
            );
        }
    }

    /// Re-running demo on an already-synced workspace must not panic on service drop.
    #[tokio::test]
    async fn generate_demo_outputs_rerun_after_sync_returns_clean_error() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let _tracing = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::ERROR)
            .with_test_writer()
            .try_init();
        let roots = test_roots();
        Box::pin(super::generate_demo_outputs(true, &roots))
            .await
            .expect("initial demo output generation");
        let rerun = Box::pin(super::generate_demo_outputs(true, &roots)).await;
        assert!(
            rerun.is_err(),
            "rerun on an already-synced workspace should fail cleanly (precheck), not panic: {rerun:?}"
        );
    }

    /// Verifies demo output generation writes one complete import workflow manifest in full-sync mode.
    #[tokio::test]
    async fn generate_demo_outputs_writes_manifest_and_import_metadata() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let _tracing = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::ERROR)
            .with_test_writer()
            .try_init();
        let roots = test_roots();
        let run = Box::pin(super::generate_demo_outputs(true, &roots))
            .await
            .expect("demo output generation");

        assert!(run.output_root.join("manifest.json").exists(), "manifest should be written");

        let manifest_text =
            std::fs::read_to_string(run.output_root.join("manifest.json")).expect("read manifest");
        let manifest_json: serde_json::Value =
            serde_json::from_str(&manifest_text).expect("manifest JSON");

        assert_eq!(
            manifest_json.get("configured_tool_count").and_then(serde_json::Value::as_u64),
            Some(1),
            "demo should configure the import tool"
        );
        assert_eq!(
            manifest_json.get("configured_step_count").and_then(serde_json::Value::as_u64),
            Some(2),
            "demo should configure the kept import step and the unsaved scratch step"
        );
        let without_delta = manifest_json
            .get("store_size_without_delta_bytes")
            .and_then(serde_json::Value::as_u64)
            .expect("manifest should include store_size_without_delta_bytes");
        let with_delta = manifest_json
            .get("store_size_with_delta_bytes")
            .and_then(serde_json::Value::as_u64)
            .expect("manifest should include store_size_with_delta_bytes");
        let ratio = manifest_json
            .get("store_size_ratio_with_delta_over_without")
            .and_then(serde_json::Value::as_f64)
            .expect("manifest should include store_size_ratio_with_delta_over_without");
        let expected_ratio =
            if without_delta == 0 { 1.0 } else { with_delta as f64 / without_delta as f64 };
        assert!(
            (ratio - expected_ratio).abs() <= f64::EPSILON,
            "manifest ratio should match with/without store-size math"
        );
        for absent in ["media_id", "source_hash", "materialization_preference_order"] {
            assert!(
                manifest_json.get(absent).is_none(),
                "demo manifest should not restate {absent}"
            );
        }
        assert!(
            manifest_json
                .get("executed_steps")
                .and_then(serde_json::Value::as_u64)
                .is_some_and(|count| count > 0),
            "full-sync demo should execute managed workflow steps"
        );

        let demo_config_path = run.output_root.join("mediapm.ncl");
        let demo_config =
            std::fs::read_to_string(&demo_config_path).expect("read generated mediapm.ncl");

        assert!(
            demo_config.contains("tool = \"import\""),
            "demo should ingest source data via import"
        );
        assert!(
            !demo_config.contains("tool = \"yt-dlp\""),
            "demo should not route local sample ingest through yt-dlp"
        );
        assert!(
            demo_config.contains("strategy_order")
                && demo_config.contains("\"hardlink\"")
                && demo_config.contains("\"symlink\"")
                && demo_config.contains("\"reflink\"")
                && demo_config.contains("\"copy\""),
            "demo runtime config should explicitly include default materialization order"
        );
        assert!(
            demo_config.contains("music videos")
                && demo_config
                    .contains("${media.metadata.artist} - ${media.metadata.title} [${media.id}]")
                && demo_config.contains("${media.id}")
                && demo_config.contains("${media.metadata.video_ext_untagged}"),
            "demo hierarchy output should use Jellyfin-style media-id layout with metadata-driven extensions"
        );

        let playlist =
            std::fs::read_to_string(run.output_root.join("media/playlists/local-demo.m3u8"))
                .expect("read the demo playlist");
        let entries: Vec<&str> =
            playlist.lines().filter(|line| !line.starts_with('#') && !line.is_empty()).collect();
        assert_eq!(entries.len(), 3, "the playlist must carry all three forms: {playlist}");
        assert!(
            entries[0].starts_with("../"),
            "the shorthand entry is relative to the playlist directory: {playlist}"
        );
        assert!(
            !entries[1].starts_with("../"),
            "the absolute-mode entry starts at the library root: {playlist}"
        );
        assert!(
            entries[2].starts_with("../"),
            "the explicit relative entry matches the shorthand one: {playlist}"
        );
    }

    fn assert_no_legacy_demo_keys(value: &serde_json::Value) {
        assert_no_legacy_demo_keys_at(value, false);
    }

    /// Walks the document, allowing the one current `save` key: the field of
    /// the grouped `runtime.step_outputs` policy. Every other `save` is the
    /// legacy per-variant spelling this guard exists to keep out of the demo.
    fn assert_no_legacy_demo_keys_at(value: &serde_json::Value, in_step_outputs: bool) {
        match value {
            serde_json::Value::Object(map) => {
                for key in ["use_genres", "musicbrainz_identity"] {
                    assert!(
                        !map.contains_key(key),
                        "demo config must not contain legacy key '{key}'"
                    );
                }
                if !in_step_outputs {
                    assert!(
                        !map.contains_key("save"),
                        "demo config must not contain legacy key 'save'"
                    );
                }
                for (key, child) in map {
                    assert_no_legacy_demo_keys_at(child, key == "step_outputs");
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    assert_no_legacy_demo_keys_at(item, false);
                }
            }
            _ => {}
        }
    }

    /// Proves the offline demo states the save policy its own hierarchy asks
    /// for, and shows both decisions: the variant the library links keeps its
    /// bytes whole, and the scratch variant nothing links is not kept at all.
    ///
    /// The check reads `mediapm.ncl` back from disk, so a variant that omits
    /// `save` comes back as `Auto` and fails: the point is that a reader of the
    /// demo sees what it keeps without tracing the resolver through the
    /// hierarchy. The counts are pinned too, so a step that stops declaring its
    /// output, or a demo that drops its unsaved variant, fails here instead of
    /// passing a walk that proves less than it claims.
    #[test]
    fn the_offline_demo_saves_what_the_hierarchy_materializes() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let roots = test_roots();
        let workspace_root = roots.workspace_root.clone();
        std::fs::create_dir_all(&workspace_root).expect("create demo output root");
        super::save_mediapm_document(
            &workspace_root.join("mediapm.ncl"),
            &mediapm::MediaPmDocument::default(),
        )
        .expect("seed the demo document");

        let source_hash = mediapm_cas::Hash::from_content(super::SAMPLE_AV_MP4_BYTES).to_string();
        let scratch_hash =
            mediapm_cas::Hash::from_content(super::OFFLINE_DEMO_SCRATCH_PAYLOAD).to_string();
        super::configure_document_for_local_tool_chain(
            &workspace_root,
            &source_hash,
            &scratch_hash,
        )
        .expect("configure the offline demo document");

        let document = mediapm::load_mediapm_document(&workspace_root.join("mediapm.ncl"))
            .expect("reload the offline demo document");
        let document_json =
            serde_json::to_value(&document).expect("serialize offline demo document as JSON");
        assert_no_legacy_demo_keys(&document_json);
        let counts =
            mediapm::demo_hierarchy_spec::assert_demo_saves_what_the_hierarchy_materializes(
                &document,
            )
            .expect("the offline demo states what it saves");

        assert_eq!(
            counts,
            mediapm::demo_hierarchy_spec::DemoSavePolicyCounts { variants: 2, full: 1, unsaved: 1 },
            "the offline demo declares the kept import output and one scratch output nothing keeps"
        );
    }

    /// Counts the conductor run directories under one outputs root.
    ///
    /// A missing root is zero: no run wrote anything yet. Any other read error
    /// panics rather than reading as "no outputs".
    fn run_output_dir_count(outputs_root: &std::path::Path) -> usize {
        match std::fs::read_dir(outputs_root) {
            Ok(entries) => entries.filter_map(Result::ok).filter(|e| e.path().is_dir()).count(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => panic!("reading {}: {error}", outputs_root.display()),
        }
    }

    /// Proves the offline demo is idempotent: an immediate second sync does
    /// no workflow work, rewrites no library paths, writes no new step-output
    /// run folder, and churns no tool state.
    ///
    /// The demo's own contract is that re-running it against an unchanged
    /// workspace is a no-op a user can watch: every conductor instance is
    /// served from the content-derived instance cache (task 3 removed the
    /// wall-clock term from impure keys), every materialized path is already
    /// recorded at the hash the run resolved, and every configured tool is
    /// already deployed at its canonical version. Failure here means the
    /// second run paid for work the first run already paid for, which is the
    /// bug class `force_rerun` exists to opt into rather than suffer.
    #[tokio::test]
    async fn an_immediate_second_demo_sync_is_fully_cached() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let _tracing = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::ERROR)
            .with_test_writer()
            .try_init();

        let roots = test_roots();
        let run =
            Box::pin(super::generate_demo_outputs(true, &roots)).await.expect("first demo sync");

        let manifest_text =
            std::fs::read_to_string(run.output_root.join("manifest.json")).expect("read manifest");
        let manifest_json: serde_json::Value =
            serde_json::from_str(&manifest_text).expect("manifest JSON");
        let first_executed = manifest_json
            .get("executed_steps")
            .and_then(serde_json::Value::as_u64)
            .expect("first-run executed_steps");
        let first_materialized = manifest_json
            .get("materialized_paths")
            .and_then(serde_json::Value::as_u64)
            .expect("first-run materialized_paths");
        assert!(first_executed > 0, "first sync must execute steps");
        assert!(first_materialized > 0, "first sync must materialize paths");

        // Reopen the same workspace the first sync left behind; the service's
        // CAS lock is released when `generate_demo_outputs` returns, so the
        // second open does not hit store-lock contention.
        let mut second_service = mediapm::MediaPmService::new_fs_at_with_runtime_storage_overrides(
            &run.output_root,
            super::example_runtime_storage(&test_roots()),
        )
        .await
        .expect("reopen demo workspace");

        // The generated conductor document is the artifact manifest: the
        // dual-write policy rewrites it only when tool payloads change, so
        // identical bytes after the second sync are the strongest form of
        // "no tool churn" available.
        let generated_ncl = run.output_root.join("mediapm.conductor.generated.ncl");
        let generated_before = std::fs::read(&generated_ncl).expect("read generated doc");
        let state_json = run.output_root.join(".mediapm").join("state.json");
        let state_before: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&state_json).expect("read state.json"))
                .expect("state.json parses");

        // The step-output run folders are conductor-owned: the re-run prepares
        // its own empty folder even when every step is cached.
        let outputs_root = second_service.paths().runtime_root.join("outputs");
        let run_dirs_before = run_output_dir_count(&outputs_root);
        let second = second_service
            .sync_library_with_options(mediapm::SyncLibraryOptions {
                no_progress: true,
                ..Default::default()
            })
            .await
            .expect("second demo sync");
        assert_eq!(
            run_output_dir_count(&outputs_root),
            run_dirs_before + 1,
            "an all-cached second sync still creates the prepared empty run folder"
        );

        assert_eq!(
            second.workflow.executed, 0,
            "second sync must serve every conductor instance from cache; warnings: {:?}",
            second.warnings
        );
        assert_eq!(
            second.workflow.cached, first_executed as usize,
            "second sync must cache exactly the steps the first run executed"
        );
        assert_eq!(second.materialize.paths, 0, "second sync must rewrite no library path");
        assert_eq!(
            second.materialize.skipped, first_materialized as usize,
            "second sync must report every first-run path as skipped"
        );
        assert_eq!(second.materialize.removed, 0, "second sync must remove no path");
        assert_eq!(second.materialize.missing, 0, "second sync must leave no path missing");
        assert!(
            second.warnings.is_empty(),
            "second sync must be warning-free; warnings: {:?}",
            second.warnings
        );
        assert_eq!(second.workflow.failed, 0, "second sync must fail no step");
        assert_eq!(second.tools.added, 0, "second sync must register no new tool");
        // No update: the `import` builtin re-registers on every sync because
        // the skip check requires a non-empty content-map hash and a no-payload
        // builtin has none, so its provision — a local no-op that fetches
        // nothing — reconciles to the entry already recorded. Counting by
        // identity keeps the claim strong: a payload tool that started
        // churning would raise this and fail here.
        assert_eq!(
            second.tools.updated, 0,
            "second sync must report no change to the import builtin; warnings: {:?}",
            second.warnings
        );
        assert_eq!(second.tools.pruned, 0, "second sync must prune no tool");
        assert_eq!(second.tools.removed, 0, "second sync must remove no tool");
        // The re-registration lands in the skip counter instead: the builtin's
        // canonical version and its empty content-map hash both match the
        // recorded entry, so the pass deployed nothing new for it.
        assert_eq!(
            second.tools.unchanged, 1,
            "second sync must count the re-registered import builtin as skipped"
        );
        // The report's three step lines all read as no-change on the re-run,
        // the same glyph rule the sync summary unit tests pin. The prepared run
        // folder carries only the always-written manifest and is never repeated
        // as a `Step outputs:` line after the report.
        assert_eq!(
            second.step_outputs_dirs.len(),
            1,
            "the all-cached second sync reports its prepared run folder: {second:?}"
        );
        let mut entries: Vec<String> = std::fs::read_dir(&second.step_outputs_dirs[0])
            .expect("read the prepared run folder")
            .map(|entry| entry.expect("dir entry").file_name().to_string_lossy().into_owned())
            .collect();
        entries.sort();
        assert!(
            entries.iter().any(|entry| entry == "manifest.json"),
            "an all-cached second sync always writes manifest.json: {entries:?}"
        );
        let report_lines = [
            mediapm::output::render_sync_step_line(mediapm::SyncStep::Tools, &second),
            mediapm::output::render_sync_step_line(mediapm::SyncStep::Workflow, &second),
            mediapm::output::render_sync_step_line(mediapm::SyncStep::Materialize, &second),
        ];
        assert_eq!(report_lines.len(), 3, "three step lines and no path line");
        for line in &report_lines {
            assert!(
                line.contains('\u{2013}'),
                "the second demo sync must be a no-change line: {line}"
            );
        }

        let generated_after = std::fs::read(&generated_ncl).expect("re-read generated doc");
        assert_eq!(
            generated_before, generated_after,
            "second sync must leave the generated conductor document byte-identical"
        );
        let state_after: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&state_json).expect("re-read state.json"))
                .expect("state.json parses");
        // state.json is the always-write audit trail, so its bytes legitimately
        // change (deploy timestamps); the tool registry must not grow.
        assert_eq!(
            state_before["managed_tools"].as_array().map(Vec::len),
            state_after["managed_tools"].as_array().map(Vec::len),
            "second sync must add no managed_tools entry"
        );

        // S1's canonical proof: the re-run re-publishes `materialization.json`
        // with what *it* verified, and an idempotency run verifies by standing
        // still - so both demo records (the untagged leaf and the playlist)
        // must still be in the file the second run's flush wrote, not dropped
        // by a flush that treated "nothing rewritten" as "nothing proven".
        // Keyed rather than counted: a future third record must not be able to
        // mask one of these two going missing, so each record is named by the
        // hierarchy-relative path its own setup materializes.
        let materialization_json =
            second_service.paths().workspace_mediapm_cache_dir().join("materialization.json");
        let materialization_text =
            std::fs::read_to_string(&materialization_json).expect("read materialization.json");
        let materialization: serde_json::Value =
            serde_json::from_str(&materialization_text).expect("materialization.json parses");
        let outputs = materialization["outputs"]
            .as_object()
            .expect("materialization.json holds an outputs object");
        let media_folder =
            format!("{DEMO_METADATA_ARTIST} - {DEMO_METADATA_TITLE} [{DEMO_MEDIA_ID}]");
        let untagged_leaf_key =
            format!("{DEMO_LIBRARY_ROOT}/{media_folder}/{media_folder}.untagged.mp4");
        assert!(
            outputs.contains_key(&untagged_leaf_key),
            "the second sync must leave the untagged leaf's record ({untagged_leaf_key}) in the \
             cache file it just re-published: {materialization_text}"
        );
        assert!(
            outputs.contains_key("playlists/local-demo.m3u8"),
            "the second sync must leave the playlist's record (playlists/local-demo.m3u8) in the \
             cache file it just re-published: {materialization_text}"
        );

        // Quiesce before the isolated root goes away: this service started a
        // background maintenance pass, and a pass still in flight would write
        // the conductor state file back into the removed directory.
        second_service.shutdown().await.expect("shutdown second service");
        drop(second_service);
    }

    /// Pins the demo's own hardlink verification against the single
    /// interleaving that makes
    /// `generate_demo_outputs_writes_manifest_and_import_metadata`
    /// intermittent.
    ///
    /// [`super::assert_materialized_output_hardlinked_to_cas`] can only fail when
    /// the store's background WAL consumer applies the `Put` that created the
    /// blob *after* the materializer hardlinked it: the write-tmp-then-rename
    /// commit installs a new inode and silently detaches the link. Whether that
    /// drain lands inside the window between `ensure_blob_materialized` and the
    /// verification is a scheduling accident, so the end-to-end test above
    /// observes it only intermittently and cannot be relied on to catch a
    /// regression.
    ///
    /// This test forces the window instead of waiting for it: the blob is
    /// materialized and hardlinked first, the drain is then invoked
    /// explicitly, and the demo's own verifier must still accept the result.
    /// A CAS object is content-addressed and therefore immutable, so
    /// re-applying the `Put` must not replace the blob's inode.
    #[tokio::test]
    async fn demo_hardlink_check_survives_a_later_wal_drain_of_the_same_blob() {
        let _env_lock = example_isolation::lock_process_env();
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let cas = FileSystemCas::open(&root.path().join("store")).await.expect("open demo cas");

        let hash = cas.put(Bytes::from_static(SAMPLE_AV_MP4_BYTES)).await.expect("put fixture");
        assert!(
            !cas.object_path_for_hash(hash).is_some_and(|path| path.is_file()),
            "small puts stay WAL-only until a consumer materializes them, which is what lets the \
             drain land after the hardlink instead of before it"
        );

        // Materialize and hardlink exactly as the demo's materialization does.
        let hierarchy_root = root.path().join("media");
        let entry_name =
            format!("{DEMO_METADATA_ARTIST} - {DEMO_METADATA_TITLE} [{DEMO_MEDIA_ID}]");
        let output_path = hierarchy_root
            .join(DEMO_LIBRARY_ROOT)
            .join(&entry_name)
            .join(format!("{entry_name}.untagged.mp4"));
        std::fs::create_dir_all(output_path.parent().expect("output parent"))
            .expect("create hierarchy dir");
        cas.ensure_blob_materialized(hash).await.expect("ensure blob materialized");
        let blob = cas.object_path_for_hash(hash).expect("cas object path");
        std::fs::hard_link(&blob, &output_path).expect("hardlink output from blob");
        assert!(is_same_file(&blob, &output_path).expect("hardlink setup"), "hardlink setup");

        let relative_path = super::managed_relative_path(&hierarchy_root, &output_path)
            .expect("managed relative path");
        let mut lock = MediaPmState::default();
        lock.managed_files.insert(
            relative_path.clone(),
            ManagedFileRecord {
                media_id: DEMO_MEDIA_ID.to_string(),
                variant: "video_untagged".to_string(),
                hash: hash.to_string(),
            },
        );

        // Force the drain the store would otherwise perform on its own schedule,
        // while the hardlink above is all that points at the blob's inode.
        cas.bg_engine().run_wal_consumer().await.expect("drain wal");

        super::assert_materialized_output_hardlinked_to_cas(
            &cas,
            &hierarchy_root,
            &lock,
            &output_path,
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "the demo's own hardlink check must accept a blob whose Put was re-applied by a \
                 later WAL drain: {error}"
            )
        });
    }

    /// Explicit roots must bypass env lookup and land on the flags' paths.
    #[test]
    fn shared_flags_direct_the_workspace_and_cache_roots() {
        let args = ExampleArgs {
            workspace_root: Some(PathBuf::from("/tmp/demo-workspace")),
            cache_root: Some(PathBuf::from("/tmp/demo-cache")),
            keep: false,
            auth_file: None,
        };
        let roots =
            ExampleRoots::resolve_without_auth(&args, Path::new(env!("CARGO_MANIFEST_DIR")))
                .expect("resolve explicit roots");
        let expected_workspace =
            std::path::absolute(Path::new("/tmp/demo-workspace")).expect("absolute fixture");
        let expected_cache =
            std::path::absolute(Path::new("/tmp/demo-cache")).expect("absolute fixture");
        assert_eq!(roots.workspace_root, expected_workspace);
        assert_eq!(roots.cache_root, expected_cache);
    }

    /// Ensures cleanup retries can remove readonly-marked demo output trees
    /// created by prior sync runs on Windows hosts.
    #[test]
    fn remove_dir_all_with_retry_handles_readonly_tree() {
        let temp = mediapm_utils::temp::output_dir().expect("tempdir");
        let tree_root = temp.path().join("readonly-tree");
        std::fs::create_dir_all(&tree_root).expect("create tree root");

        let nested = tree_root.join("nested").join("tool.bin");
        std::fs::create_dir_all(nested.parent().expect("parent")).expect("create nested parent");
        std::fs::write(&nested, b"demo").expect("write nested file");

        let mut file_permissions = std::fs::metadata(&nested).expect("metadata").permissions();
        file_permissions.set_readonly(true);
        std::fs::set_permissions(&nested, file_permissions).expect("set readonly on file");

        example_isolation::remove_dir_all_with_retry(&tree_root)
            .expect("retrying remove should succeed");
        assert!(!tree_root.exists());
    }

    /// The retry helper wraps the OS error, so a sharing violation is only
    /// visible on the source chain; the predicate must walk it instead of
    /// reading the outermost error.
    #[test]
    fn share_violation_is_detected_through_the_retry_wrapper() {
        #[derive(Debug)]
        struct Wrapper(std::io::Error);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "retry failed: {}", self.0)
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        // `io::Error::other` delegates `source` to the wrapped error's own
        // source, exactly like `RemovalFailed` does, so the OS error is one
        // level below the outermost error.
        let wrapped = std::io::Error::other(Wrapper(std::io::Error::from(
            std::io::ErrorKind::PermissionDenied,
        )));
        assert!(super::is_share_violation_remove_error(&wrapped));
        assert!(super::is_share_violation_remove_error(&std::io::Error::from(
            std::io::ErrorKind::PermissionDenied
        )));
        assert!(!super::is_share_violation_remove_error(&std::io::Error::from(
            std::io::ErrorKind::NotFound
        )));
        assert!(!super::is_share_violation_remove_error(&std::io::Error::other("unrelated")));
    }

    /// Ensures ratio rendering stays neutral for empty/objectless stores.
    #[test]
    fn store_size_ratio_uses_neutral_value_for_zero_denominator() {
        let stats = super::StoreSizeStats { without_delta_bytes: 0, with_delta_bytes: 0 };
        assert_eq!(stats.ratio_with_delta_over_without(), 1.0);
    }

    /// The shared flags must be parsed by this example's own clap parser, in
    /// any order, so the roots helper can see them.
    #[test]
    fn example_parser_reads_shared_flags() {
        let args = super::DemoCli::try_parse_from([
            "mediapm_demo",
            "--keep",
            "--workspace-root",
            "/tmp/demo-workspace",
            "--cache-root",
            "/tmp/demo-cache",
            "--auth-file",
            "/tmp/demo-auth.json",
            "--no-cross-build",
        ])
        .expect("shared flags must parse");
        assert!(args.example.keep, "--keep must reach the roots helper");
        assert!(args.no_cross_build, "--no-cross-build must reach the preflight");
        assert_eq!(
            args.example.workspace_root,
            Some(std::path::PathBuf::from("/tmp/demo-workspace"))
        );
        assert_eq!(args.example.cache_root, Some(std::path::PathBuf::from("/tmp/demo-cache")));
        assert_eq!(args.example.auth_file, Some(std::path::PathBuf::from("/tmp/demo-auth.json")));
    }
}

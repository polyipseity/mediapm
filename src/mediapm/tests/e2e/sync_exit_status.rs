//! What `mediapm sync` returns to the shell.
//!
//! `sync_exit_status` is unit-tested against counters the test wrote by hand.
//! No test ran the binary against a workspace whose sync failed, so the path
//! from a real run to a process status rested on a predicate plus a library
//! test. A predicate cannot notice the process never calling it, a status
//! leaving by another route, or the summary an operator reads disagreeing with
//! the number a script sees.
//!
//! Every test here spawns the built binary and reads the status the operating
//! system gives it. The workspaces carry one document and differ in what the
//! entry asks for: a variant whose bytes the CAS holds, a variant whose hash no
//! blob answers for, or a variant nothing produces at all. That is what
//! separates status `0` from `1` and from `4`, so a run that got there some
//! other way fails one of the three.
//!
//! | status | meaning |
//! | --- | --- |
//! | 0 | the run left the library the way it was asked to, a normal skip included |
//! | 3 | the run finished and warned |
//! | 4 | the run finished and left the library short of what the config asked for |
//! | 1 | the run failed without a summary, a lost CAS object included |
//!
//! Nothing in this file needs a tool download to reach its status, status 3
//! included. A finished run warns when it carried a notice, and the tool phase's
//! prune sweep reports every entry directory under `paths.tools_dir` it can
//! neither claim nor remove — an entry directory with no `lock` file is exactly
//! that. Planting one in the workspace's tools directory before the run is what
//! makes the warning band reachable offline, so it is pinned here in process and
//! not only by the unit test `sync_exits_three_when_the_run_only_warned`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::subprocess::run_sync;
use crate::common::{seed_cas, service_at};
use bytes::Bytes;
use mediapm::{
    HierarchyNode, HierarchyNodeKind, HierarchyPath, MediaPmDocument, MediaPmPaths, MediaPmService,
    MediaRuntimeStorage, MediaSourceSpec, MediaStep, MediaStepTool, OutputVariantValue,
    PlaylistFormat, SanitizeNamesConfig, TransformInputValue, YtDlpOutputVariantConfig,
    media_id_from_uri, save_mediapm_document,
};
use url::Url;

/// Bytes stored in the CAS and then materialized.
const PAYLOAD: &[u8] = b"mediapm exit-status subprocess payload\n";

/// Media id of the single source, and the directory its id materializes as.
const MEDIA_ID: &str = "exit-status-media";

/// The variant the single blob is published under.
const VARIANT: &str = "default";

/// Path template that puts the media id itself in the materialized path, so the
/// entry's output is observable on disk after each run.
const HIERARCHY_PATH: &str = "${media.id}/track.bin";

/// Hash naming content the library does not hold.
///
/// Sixty-four zeros in the canonical `blake3:<hex>` form. The document declares
/// it, so the variant has resolved to a hash and the store cannot answer for it,
/// which is the lost-object failure: nothing on disk is edited and no record is
/// corrupted to reach it.
const UNRESOLVABLE_HASH: &str =
    "blake3:0000000000000000000000000000000000000000000000000000000000000000";

/// Step-line prefixes of the three-line post-sync report.
///
/// Each marker is a field unique to that phase's report line, so a different
/// phase line cannot stand in for it. All three appearing proves the run reached
/// the report rather than stopping inside a phase.
const SYNC_REPORT_STEP_MARKERS: [&str; 3] = [" added=", " executed=", " written="];

/// Reads the integer printed after `name` on `step`'s report line.
///
/// The report prints every bucket even at zero, so a field's presence no
/// longer says its count is nonzero; a caller that cares has to read the
/// value. The step is named because a bucket such as `unchanged` appears on
/// more than one line, and reading the first match would answer for another
/// phase.
fn report_counter(stdout: &str, step: &str, name: &str) -> Option<usize> {
    let line = stdout.lines().find(|line| line.contains(step))?;
    let start = line.find(name)? + name.len();
    line[start..].split_whitespace().next()?.parse().ok()
}

/// Glyph `print_warning` leads every warning line with.
const WARNING_GLYPH: char = '\u{0394}';

/// Entry directory under the workspace's tools directory that the prune sweep
/// reports instead of removing.
///
/// The sweep takes an entry's `lock` file before it removes the entry, so a
/// directory carrying no lock file is one it can neither claim nor reclaim: it
/// answers a warning naming the path. That makes the notice reachable with no
/// network and no tool download, which is what lets the warning band be pinned
/// by a run of the binary.
const STALE_TOOL_PAYLOAD_DIR: &str = "stale-tool-payload";

/// Builds the document whose single entry declares no step.
///
/// Every workspace here shares this document, so the statuses come out of one
/// code path rather than out of workspaces that happen to end differently. The
/// kind, the hashes and the selector are the conditions that decide the status,
/// and each workspace builder below states the one it asks for.
///
/// The selector is a condition rather than a fixed field: a media node's
/// selector naming a variant the source does not declare fails the plan build
/// before materialization, so the workspace whose entry asks for a variant
/// nothing produces takes the folder kind, whose empty selector list means every
/// available variant.
fn document_naming(
    kind: HierarchyNodeKind,
    variant_hashes: BTreeMap<String, String>,
    variant: Option<String>,
) -> MediaPmDocument {
    MediaPmDocument {
        media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            MEDIA_ID.to_string(),
            MediaSourceSpec {
                identifiers: mediapm_utils::value::Raw::Stated(
                    mediapm::config::MediaIdentifiers::default(),
                ),
                variant_hashes: mediapm_utils::Value::Raw::Stated(variant_hashes),
                ..MediaSourceSpec::default()
            },
        )])),
        hierarchy: mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
            path: mediapm_utils::Value::Raw::Stated(HierarchyPath::from(HIERARCHY_PATH)),
            kind: mediapm_utils::Value::Raw::Stated(kind),
            id: mediapm_utils::Value::Raw::Missing,
            media_id: mediapm_utils::Value::Raw::Stated(MEDIA_ID.to_string()),
            variant: variant
                .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated),
            variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
            rename_files: mediapm_utils::Value::Raw::Stated(Vec::new()),
            format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
            ids: mediapm_utils::Value::Raw::Stated(Vec::new()),
            sanitize_names: mediapm_utils::Value::Raw::Stated(SanitizeNamesConfig::Default),
            children: mediapm_utils::Value::Raw::Stated(Vec::new()),
        }]),
        ..MediaPmDocument::default()
    }
}

/// The document naming one variant at `variant_hash`.
fn document_naming_one_hash(variant_hash: &str) -> MediaPmDocument {
    document_naming(
        HierarchyNodeKind::Media,
        BTreeMap::from([(VARIANT.to_string(), variant_hash.to_string())]),
        Some(VARIANT.to_string()),
    )
}

/// The document whose entry asks for every variant its source has, and whose
/// source has none.
///
/// A media node cannot express this, for the reason given on [`document_naming`]:
/// it names exactly one variant, and that name has to be one the source declares.
/// A folder asks for every available variant, so a source that declares neither a
/// hash nor a step gives it nothing to write while still asking for the entry.
fn document_naming_no_variant() -> MediaPmDocument {
    document_naming(HierarchyNodeKind::MediaFolder, BTreeMap::new(), None)
}

/// Stores `payload` in the workspace CAS and returns its canonical hash string.
///
/// No CLI command ingests a host file into the workspace CAS. The `import`
/// builtin takes a hash that is already stored, so no run of the binary could
/// put this payload there, and the blob is written through [`MediaPmService`]
/// instead. Both syncs under test are still real processes.
///
/// The service drops before this returns. The filesystem CAS holds an exclusive
/// lock on the store, and a second open while the first is alive fails with a
/// store-locked error rather than running the sync.
async fn seed_payload(workspace: &Path, payload: Bytes) -> String {
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let runtime = MediaRuntimeStorage {
        user_cache_dir_override: Some(cache_root.path().to_path_buf()),
        user_config_dir_override: Some(cache_root.path().join("user-config")),
        ..MediaRuntimeStorage::default()
    };
    let service = MediaPmService::new_fs_at_with_runtime_storage_overrides(workspace, runtime)
        .await
        .expect("the workspace CAS opens for seeding");

    let hash = seed_cas(&service, payload, "the exit-status payload")
        .await
        .expect("the payload is stored");
    // The materializer's first method is a hardlink, which needs the blob on
    // disk as a file rather than as a packed object.
    service
        .conductor()
        .cas()
        .ensure_blob_materialized(hash)
        .await
        .expect("the payload is materialized as a file");

    let hash = hash.to_string();
    service.shutdown().await.expect("service shutdown");
    drop(service);
    hash
}

/// Creates a workspace whose library holds the blob its document names.
async fn workspace_holding_payload() -> mediapm_utils::temp::ManagedTempDir {
    let workspace = mediapm_utils::temp::output_dir().expect("artifact dir");
    let hash = seed_payload(workspace.path(), Bytes::from_static(PAYLOAD)).await;
    save_mediapm_document(&workspace.path().join("mediapm.ncl"), &document_naming_one_hash(&hash))
        .expect("the document is written into the workspace");
    workspace
}

/// Creates a workspace whose document names a blob the library does not hold.
///
/// Nothing is seeded, so the two workspaces differ only in whether the named
/// blob is readable out of the CAS.
fn workspace_missing_content() -> mediapm_utils::temp::ManagedTempDir {
    let workspace = mediapm_utils::temp::output_dir().expect("artifact dir");
    save_mediapm_document(
        &workspace.path().join("mediapm.ncl"),
        &document_naming_one_hash(UNRESOLVABLE_HASH),
    )
    .expect("the document is written into the workspace");
    workspace
}

/// Creates a workspace whose one media entry selects a declared, unproduced variant.
///
/// The step declares `primary` as an output but fails before it supplies bytes,
/// so the hierarchy still has a media entry to materialize and the variant
/// resolves to no hash. That is the arm which needs to name the media and the
/// variant in the summary.
fn workspace_with_unproduced_variant() -> mediapm_utils::temp::ManagedTempDir {
    let workspace = mediapm_utils::temp::output_dir().expect("artifact dir");
    let mut document =
        document_naming(HierarchyNodeKind::Media, BTreeMap::new(), Some("primary".to_string()));
    let source =
        document.media_map_mut().get_mut(MEDIA_ID).expect("the single media source is present");
    source.steps.as_stated_mut().expect("steps are present").push(MediaStep {
        tool: MediaStepTool::Import,
        input_variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
        output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            "primary".to_string(),
            OutputVariantValue::YtDlp(YtDlpOutputVariantConfig::default()),
        )])),
        options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
            ("kind".to_string(), TransformInputValue::String("cas_hash".to_string())),
            ("hash".to_string(), TransformInputValue::String("x".to_string())),
        ])),
    });
    save_mediapm_document(&workspace.path().join("mediapm.ncl"), &document)
        .expect("the document is written into the workspace");
    workspace
}

/// Creates a workspace whose config asks for variants nothing produces.
///
/// Nothing is seeded and the document declares no hash and no step, so the entry
/// resolves to no variant at all: it is a path the config asked for and no
/// workflow has written, which the run reports as a miss rather than as a
/// failure.
fn workspace_without_content() -> mediapm_utils::temp::ManagedTempDir {
    let workspace = mediapm_utils::temp::output_dir().expect("artifact dir");
    save_mediapm_document(&workspace.path().join("mediapm.ncl"), &document_naming_no_variant())
        .expect("the document is written into the workspace");
    workspace
}

/// Creates a workspace whose entry lands and whose run carries one notice from
/// the tool phase.
///
/// Built on [`workspace_holding_payload`], so the only way this workspace
/// differs from the clean one is the planted directory: the run has its content
/// and writes it, and the notice is the whole difference in how the run ends.
async fn workspace_with_one_tool_phase_notice() -> mediapm_utils::temp::ManagedTempDir {
    let workspace = workspace_holding_payload().await;
    let stale = MediaPmPaths::from_root(workspace.path()).tools_dir.join(STALE_TOOL_PAYLOAD_DIR);
    std::fs::create_dir_all(&stale).expect("an entry directory without its lock file");
    workspace
}

/// Creates a workspace whose one import step fails on an invalid CAS hash.
///
/// The source is saved through the service, so the child process reaches the
/// same workflow the in-process sync tests use. No tool download or network is
/// involved: the import builtin rejects the hash before it reads the store.
async fn workspace_with_failed_import_step() -> mediapm_utils::temp::ManagedTempDir {
    let workspace = mediapm_utils::temp::output_dir().expect("artifact dir");
    let mut service = service_at(workspace.path(), None).await.expect("service opens");
    let uri = Url::parse("local:failed-import-step").expect("a local media uri");
    let media_id = media_id_from_uri(&uri);
    let source = MediaSourceSpec {
        identifiers: mediapm_utils::value::Raw::Stated(mediapm::config::MediaIdentifiers::default()),
        steps: mediapm_utils::Value::Raw::Stated(vec![MediaStep {
            tool: MediaStepTool::Import,
            input_variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "primary".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig::default()),
            )])),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
                ("kind".to_string(), TransformInputValue::String("cas_hash".to_string())),
                ("hash".to_string(), TransformInputValue::String("x".to_string())),
            ])),
        }]),
        ..MediaSourceSpec::default()
    };
    service
        .add_media_source(&source, media_id, &uri, None, None)
        .expect("the failing source is saved");
    service.shutdown().await.expect("service shutdown");
    drop(service);
    workspace
}

/// Absolute path the single entry materializes to.
fn materialized(workspace: &Path) -> PathBuf {
    workspace.join(MEDIA_ID).join("track.bin")
}

/// Runs a sync over `workspace` with progress suppressed, so the captured
/// streams carry summary lines and nothing else.
fn sync(workspace: &Path, cache_home: &Path) -> std::process::Output {
    run_sync(workspace, cache_home, true)
}

/// Renders an [`std::process::Output`] as a diagnostic naming both streams and
/// the status.
fn describe(what: &str, output: &std::process::Output) -> String {
    format!(
        "{what}\nstatus: {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    )
}

/// Counts the warning lines in `stderr`.
///
/// [`mediapm_utils::report::print_warning`] writes one line per notice, led by
/// the `Δ` glyph. Color is off on a pipe, so the glyph is the whole marker, and
/// nothing else this run prints carries it.
fn warning_line_count(stderr: &str) -> usize {
    stderr.lines().filter(|line| line.trim_start().starts_with(WARNING_GLYPH)).count()
}

/// A run that lands every entry the config asked for exits zero.
///
/// The control the other tests read against. A rule that turned every sync red
/// fails here first, so the rest of this file cannot pass on a scheme that
/// simply refuses to report success.
#[tokio::test]
async fn sync_exits_zero_when_every_entry_landed() {
    let workspace = workspace_holding_payload().await;
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());

    assert_eq!(output.status.code(), Some(0), "{}", describe("a clean sync must exit 0", &output));
    assert_eq!(
        std::fs::read(materialized(workspace.path())).ok(),
        Some(PAYLOAD.to_vec()),
        "the run has to land the entry, or the exit status is reporting success over an empty \
         library"
    );
}

/// The child's tool cache lands inside the directory the test named.
///
/// `dirs::cache_dir()` reads the platform's known folder, so the cache cannot
/// be redirected through process-environment isolation; naming the root on the
/// command line is the only lever that reaches it. Without this the assertion
/// would pass on a host where the ambient cache happened to be writable, which
/// is exactly how the Windows run collided with its own lock.
#[tokio::test]
async fn sync_puts_the_tool_cache_under_the_named_root() {
    let workspace = workspace_holding_payload().await;
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());

    assert_eq!(output.status.code(), Some(0), "{}", describe("a clean sync must exit 0", &output));
    assert!(
        cache_home.path().join("store").is_dir(),
        "the child must open its CAS store under the named cache root: {}",
        cache_home.path().display()
    );
}

/// A second run over a library nothing changed exits zero, and leaves the entry
/// where the first run put it.
///
/// This is the direction a wrong fix breaks. The second run resolves the hash the
/// first one wrote, finds the target already holding it, and declines the entry.
/// A scheme reading a declined entry as damage turns a good re-sync red, and only
/// a real process over a real re-sync catches that.
///
/// The nonzero `unchanged=` counter keeps this from passing for the wrong
/// reason. Exit zero over a workspace that still had work to do is the same
/// number, and every bucket is printed even at zero, so the test reads the
/// value instead of the field's presence.
#[tokio::test]
async fn sync_exits_zero_when_every_entry_was_already_correct() {
    let workspace = workspace_holding_payload().await;
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");
    let target = materialized(workspace.path());

    let first = sync(workspace.path(), cache_home.path());
    assert_eq!(first.status.code(), Some(0), "{}", describe("the first run must exit 0", &first));
    let landed = std::fs::read(&target).expect("the first run must land the entry");

    let second = sync(workspace.path(), cache_home.path());
    let stdout = String::from_utf8_lossy(&second.stdout);

    assert_eq!(
        second.status.code(),
        Some(0),
        "{}",
        describe(
            "a re-sync over an unchanged library is the best outcome available, not a \
                  damage report",
            &second
        )
    );
    assert!(
        SYNC_REPORT_STEP_MARKERS.iter().all(|marker| stdout.contains(marker)),
        "the second run must reach its three-line report; stdout:\n{stdout}"
    );
    assert!(
        report_counter(&stdout, "materialize", "unchanged=").is_some_and(|unchanged| unchanged > 0),
        "the second run must report at least one already-correct entry, so exit zero reads as a \
         skip and not as a run that never reached the library; stdout:\n{stdout}"
    );
    assert_eq!(
        std::fs::read(&target).ok(),
        Some(landed),
        "the declined entry must still hold the bytes the first run put there"
    );
}

/// A run that only warned finishes on the warning status.
///
/// Every entry the config asked for lands here, so the status cannot come from
/// the incomplete band: the run's one notice is the whole reason it ends `3`.
/// The notice is planted rather than downloaded — see
/// [`workspace_with_one_tool_phase_notice`] — which is what makes this band
/// reachable in a test that has no network.
#[tokio::test]
async fn sync_exits_three_when_a_tool_phase_warned() {
    let workspace = workspace_with_one_tool_phase_notice().await;
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert_eq!(
        output.status.code(),
        Some(3),
        "{}",
        describe(
            "a finished run that only warned is the warning band, not a failure and not a clean \
             run",
            &output
        )
    );
    assert_eq!(
        warning_line_count(&stderr),
        1,
        "the run has to have reported the notice, or the status is the only evidence it warned; \
         stderr:\n{stderr}"
    );
    assert!(
        SYNC_REPORT_STEP_MARKERS.iter().all(|marker| stdout.contains(marker)),
        "the status belongs to a run that reached its report, not to one that stopped earlier; \
         stdout:\n{stdout}"
    );
    assert_eq!(
        std::fs::read(materialized(workspace.path())).ok(),
        Some(PAYLOAD.to_vec()),
        "the notice must not have cost the run its entry, or a warned run and a short library \
         would be the same status"
    );
}

/// A warning-bearing run prints that warning once.
///
/// The tool phase reports its notices in `ToolsSyncSummary::warnings`, and the
/// same list reaches `SyncSummary::warnings`, which the whole-run summary
/// prints. Two print sites would show a reader one notice twice, so the count is
/// the assertion: the phase line carries counts, and the summary is the one
/// surface that writes the `Δ` lines.
#[tokio::test]
async fn sync_prints_a_tool_phase_warning_once() {
    let workspace = workspace_with_one_tool_phase_notice().await;
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(
        warning_line_count(&stderr),
        1,
        "one notice is one Δ line; a second line means the tool phase's warning was printed by \
         its phase line and again by the summary. stderr:\n{stderr}"
    );
    assert!(
        stderr.contains(STALE_TOOL_PAYLOAD_DIR),
        "the one line has to be the planted notice, or the count is measuring something else; \
         stderr:\n{stderr}"
    );
}

/// The materialization phase prints the reason when a folder resolves to no
/// variants. The result is empty rather than incomplete, so the run exits on
/// the warning status and the summary carries the same notice.
///
/// The count is the point: the phase observer used to print the same notice
/// the summary prints, so one run showed a reader two identical lines.
#[test]
fn sync_binary_prints_materialization_phase_notice() {
    let workspace = workspace_without_content();
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());
    let stderr = String::from_utf8_lossy(&output.stderr);
    let notice = format!(
        "{WARNING_GLYPH} media '{MEDIA_ID}' resolved to no variants, so nothing was written"
    );

    assert_eq!(
        output.status.code(),
        Some(3),
        "{}",
        describe("an empty result is a warning, not a failed run", &output)
    );
    assert_eq!(
        stderr.lines().filter(|line| line.contains(&notice)).count(),
        1,
        "the summary is the one surface that carries the notice; a second line means the phase \
         observer printed it too. stderr:\n{stderr}"
    );
}

/// Every bucket the report carries is printed by one line per step.
///
/// The phase observer used to render the same counters as the whole-run
/// summary, so one sync showed each count twice. `--no-progress` keeps the
/// progress frames out of the capture, which leaves the text lines as the whole
/// output: a counter on more lines than the report's own step lines is a second
/// print site.
#[tokio::test]
async fn sync_prints_each_counter_once() {
    let workspace = workspace_holding_payload().await;
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());
    let stdout = String::from_utf8_lossy(&output.stdout);

    // `removed` and `unchanged` are the buckets both the tools and the
    // materialize line carry, so their expected line count is two; every other
    // bucket has one. The raw detail counters (`pruned`, `blocked`, `paths`,
    // `skipped`, `missing`, `removed_empty`) are not on a line at all.
    for (counter, expected_lines) in [
        ("added=", 1),
        ("updated=", 1),
        ("removed=", 2),
        ("unchanged=", 2),
        ("executed=", 1),
        ("cached=", 1),
        ("failed=", 1),
        ("written=", 1),
    ] {
        let lines = stdout.lines().filter(|line| line.contains(counter)).count();
        assert_eq!(
            lines, expected_lines,
            "counter {counter:?} must be printed by the summary alone; stdout:\n{stdout}"
        );
    }

    // The raw detail counters never reach a line. Counting the displayed
    // buckets alone would not catch a leaked detail line, because a detail
    // name is no bucket name: this is the other half of the claim.
    for raw in ["pruned=", "blocked=", "paths=", "skipped=", "missing=", "removed_empty="] {
        assert!(
            !stdout.contains(raw),
            "raw detail counter {raw:?} is not a display bucket; stdout:\n{stdout}"
        );
    }
}

/// A variant whose declared hash names a blob the library never received ends
/// the command on the failure status.
///
/// The declaration and the store disagree, and no later run repairs that by
/// itself: the workflow recorded the hash as its output, so a path it "has not
/// written yet" is the wrong reading. The message is asserted alongside the
/// status because a status alone cannot say which failure produced it, and the
/// hash it names is what a reader needs to find the record that promised it.
#[test]
fn sync_exits_one_when_a_variant_names_bytes_the_store_lost() {
    let workspace = workspace_missing_content();
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");
    let target = materialized(workspace.path());

    let output = sync(workspace.path(), cache_home.path());
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        describe(
            "a variant whose bytes the store lost fails the run, so it must not report a finished \
                  sync",
            &output
        )
    );
    for expected in [UNRESOLVABLE_HASH, MEDIA_ID, VARIANT] {
        assert!(
            stderr.contains(expected),
            "the failure has to name '{expected}', or a reader cannot tell which record promised \
             the bytes; stderr:\n{stderr}"
        );
    }
    assert!(
        !target.exists(),
        "nothing can be materialized from an absent blob, so the target must not exist: {}",
        target.display()
    );
}

/// An entry nothing produces finishes the command on the warning status.
///
/// The document asks for variants no hash and no step supplies, so the folder
/// is empty. That is a notice rather than a missing path: the run finished and
/// wrote everything it resolved. A lost object stays a separate failure in
/// this file.
#[test]
fn sync_exits_three_when_no_variant_has_a_producer() {
    let workspace = workspace_without_content();
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");
    let target = materialized(workspace.path());

    let output = sync(workspace.path(), cache_home.path());
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(
        output.status.code(),
        Some(3),
        "{}",
        describe(
            "a variant nothing produces is an empty result, so the run finishes with a notice",
            &output
        )
    );
    assert!(
        stderr.contains(&format!(
            "{WARNING_GLYPH} media '{MEDIA_ID}' resolved to no variants, so nothing was written"
        )),
        "the summary has to carry the notice behind the warning status; stderr:\n{stderr}"
    );
    // A folder entry creates its directory even when it writes nothing, so the
    // claim is about files rather than about the path: a missing variant must
    // leave the folder empty rather than absent.
    let written = std::fs::read_dir(&target).map_or(0, std::iter::Iterator::count);
    assert_eq!(
        written,
        0,
        "no variant resolved, so the folder must hold no file: {}",
        target.display()
    );
}

/// A failed workflow aborts the binary before materialization and prints the
/// failed step detail (R53). The run exits 1 and must not fall through
/// to a materialization symptom.
#[tokio::test]
async fn sync_binary_prints_failed_step_detail_and_exits_one() {
    let workspace = workspace_with_failed_import_step().await;
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());
    let stderr = String::from_utf8_lossy(&output.stderr);

    // R53: workflow failure aborts sync before materialization and returns
    // Err(MediaPmError::Workflow), so the binary exits 1 (error path) rather
    // than the old exit-4 "completed summary with failures" path.
    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        describe("a failed workflow aborts before materialization (R53)", &output)
    );
    assert!(
        stderr.contains("before materialization"),
        "the error must make the R53 abort-before-materialization explicit: {stderr}"
    );
    assert!(
        stderr.contains("workflow 'mediapm.media.failed-import-step'"),
        "the error must name the workflow: {stderr}"
    );
    assert!(
        stderr.contains("step '1.1/import/primary/ingest' failed"),
        "the error must name the failed step: {stderr}"
    );
    assert!(
        stderr.contains("import kind='cas_hash' invalid hash 'x'"),
        "the error must print the step error detail: {stderr}"
    );
    assert!(
        !stderr.contains("workflow error:"),
        "the conductor-emitted failure must not be wrapped in a duplicate workflow error chain: {stderr}"
    );
    assert!(
        !stderr.contains("Error:"),
        "no raw debug Error output must leak into human output: {stderr}"
    );
    assert_eq!(
        stderr.matches("step '1.1/import/primary/ingest' failed").count(),
        1,
        "the failed step detail must appear once (one conductor failure block): {stderr}"
    );
    assert!(
        !stderr.contains("no content hash, so its output cannot be written"),
        "the root-cause step failure must not be displaced by a materialization symptom: {stderr}"
    );
}

/// A failed workflow aborts before materialization, so the root step failure
/// is reported instead of a downstream "no content hash" symptom (R53).
#[test]
fn sync_binary_prints_materialization_reason_for_unproduced_variant() {
    let workspace = workspace_with_unproduced_variant();
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        describe("a failed workflow is an error", &output)
    );
    assert!(
        stderr.contains("before materialization"),
        "the error must make the R53 abort-before-materialization explicit: {stderr}"
    );
    assert!(
        stderr.contains("workflow 'mediapm.media.exit-status-media'"),
        "{}",
        describe("the workflow must be named in the error", &output)
    );
    assert!(
        stderr.contains("step '1.1/import/primary/ingest' failed"),
        "{}",
        describe("the root-cause step failure must be named in the error", &output)
    );
    assert!(
        !stderr.contains("workflow error:"),
        "the conductor-emitted failure must not be wrapped in a duplicate workflow error chain: {stderr}"
    );
    assert!(
        !stderr.contains("Error:"),
        "no raw debug Error output must leak into human output: {stderr}"
    );
    assert_eq!(
        stderr.matches("step '1.1/import/primary/ingest' failed").count(),
        1,
        "the failed step detail must appear once (one conductor failure block): {stderr}"
    );
    assert!(
        !stderr.contains("has no content hash, so its output cannot be written"),
        "R53 must not fall through to the materialization symptom: {stderr}"
    );
    assert!(
        !materialized(workspace.path()).exists(),
        "aborting before materialization must leave no target file behind: {}",
        materialized(workspace.path()).display()
    );
}

/// A failed step's tracing line names the workflow as well as the step.
///
/// The summary line already carries all three parts. The log written while the
/// step fails is the other place a reader looks, and it should not leave them
/// guessing which workflow the step belonged to.
#[test]
fn sync_tracing_names_the_workflow_of_a_failed_step() {
    let workspace = workspace_with_unproduced_variant();
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(
        stdout.contains(
            "workflow 'mediapm.media.exit-status-media' step \
             '1.1/import/primary/ingest' failed"
        ),
        "{}",
        describe("the failed-step log has to name its workflow", &output)
    );
}

/// A workspace the binary refuses to sync exits 1, which no sync outcome uses.
///
/// The missing-`cli`-feature arm in `main.rs` writes that status as a literal
/// and cannot be spawned: the `mediapm` bin target declares
/// `required-features = ["cli"]`, so no build produces a binary without the
/// feature and the arm has no process to run in. This reaches the status from
/// the other side, by handing the real binary a document it cannot load. The run
/// never reaches a sync outcome, which is the band status 1 is reserved for, so
/// a script reading the number can tell a binary that did not sync from one that
/// synced and found the library short.
#[test]
fn sync_exits_one_when_the_workspace_never_reached_a_sync() {
    let workspace = mediapm_utils::temp::output_dir().expect("artifact dir");
    std::fs::write(workspace.path().join("mediapm.ncl"), "this is not a Nickel document")
        .expect("the unreadable document is written");
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = sync(workspace.path(), cache_home.path());
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        describe("a run that never reached a sync outcome must stay off 3 and 4", &output)
    );
    assert!(
        output.stdout.is_empty(),
        "a failed run writes no report to stdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(stderr.starts_with('\u{2717}'), "the failure line is the shared error class: {stderr}");
    assert!(
        !stderr.contains("Error:"),
        "Rust's default error rendering must not reach stderr: {stderr}"
    );
}

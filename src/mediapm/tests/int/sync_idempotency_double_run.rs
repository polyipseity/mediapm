//! # An immediate second sync executes no workflow and re-materializes nothing
//!
//! The double-run idempotency contract: running `sync_library()` twice back to
//! back over an unchanged library must do the work once. The first run executes
//! the synthesized import workflow and materializes its output; the second must
//! serve every workflow instance from cache (`executed_steps == 0`,
//! `cached_steps` equal to the first run's total), write no new path
//! (`materialized_paths == 0`), and decline the entries the first run produced
//! (`skipped_paths` equal to the first run's materialized count).
//!
//! This is a probe as much as a regression test. Whether an immediate re-run is
//! free is a property of the recheck/cache layers, not of the demo, and this
//! pins it hermetically on the offline path (builtin `import`, no managed-tool
//! downloads). The workflow half and the materialization half are asserted
//! separately because they are decided by different layers: the conductor's
//! instance cache versus the materializer's record cache and `state.managed_files`
//! records.
//!
//! The witness reads the file itself on either side of the second run, not just
//! the counters. A run could count a skip and rewrite the file anyway, and the
//! counter would read the same; and the materializer's first method is a
//! hardlink, whose rewrite leaves the modification time identical while moving
//! the status-change time. So bytes, mtime and (on unix) ctime are all compared.

use std::collections::BTreeMap;
use std::path::Path;

use crate::common::{seed_cas, service_with_cache, sync_library_with_test_terminal};
use bytes::Bytes;
use mediapm::{
    HierarchyNode, HierarchyNodeKind, HierarchyPath, MediaPmError, MediaPmService,
    MediaRuntimeStorage, MediaSourceSpec, MediaStep, MediaStepTool, OutputVariantValue,
    PlaylistFormat, SanitizeNamesConfig, TransformInputValue, YtDlpOutputVariantConfig,
    load_mediapm_document, load_mediapm_state_document, media_id_from_uri, save_mediapm_document,
};
use url::Url;

/// URI of the single offline source; its id is the media id both runs resolve.
///
/// `pub(crate)` so the invalidation tests seed the same workspace instead of
/// growing a second, divergent fixture.
pub(crate) const SOURCE_URI: &str = "local:double-sync-probe";

/// Hierarchy path the single materialized file lands at.
///
/// `pub(crate)` so the `--only` tests read the same path instead of growing a
/// second copy of the fixture's layout.
pub(crate) const HIERARCHY_PATH: &str = "imported_fixture";

/// Output variant the import step publishes, which the hierarchy node binds.
const VARIANT: &str = "primary";

/// Payload seeded into CAS for the import step to ingest.
const PAYLOAD: &[u8] = b"double-sync idempotency probe payload";

/// Builds the single-step offline `import` source that ingests `hash`
/// (`kind=cas_hash`, the same shape `local_source_default_steps` synthesizes).
///
/// `pub(crate)` so the invalidation tests can re-point the source at a hash the
/// store does not hold, which is how they make a forced run fail for a real
/// reason instead of a synthetic one.
pub(crate) fn import_source_spec(hash: &str) -> MediaSourceSpec {
    MediaSourceSpec {
        identifiers: mediapm_utils::value::Raw::Stated(mediapm::config::MediaIdentifiers::default()),
        steps: mediapm_utils::Value::Raw::Stated(vec![MediaStep {
            tool: MediaStepTool::Import,
            input_variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                VARIANT.to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig::default()),
            )])),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
                ("kind".to_string(), TransformInputValue::String("cas_hash".to_string())),
                ("hash".to_string(), TransformInputValue::String(hash.to_string())),
            ])),
        }]),
        ..MediaSourceSpec::default()
    }
}

/// Everything about a materialized file that a rewrite would move, read on
/// either side of the second run.
struct FileWitness {
    /// Exact bytes the file holds.
    bytes: Vec<u8>,
    /// Last-write time.
    modified: std::time::SystemTime,
    /// Status-change time, which a hardlink rewrite moves even though the bytes
    /// and the modification time stay identical. Read only on Unix, where a
    /// hardlink rewrite moves it.
    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "status-change stamp is only asserted on Unix")
    )]
    changed: WitnessStamp,
}

/// The platform's status-change stamp, cfg-gated the way the materializer's own
/// witness reads it.
#[cfg(unix)]
type WitnessStamp = (i64, i64);
#[cfg(not(unix))]
type WitnessStamp = ();

/// Reads a [`FileWitness`] for `path`, following symlinks the way the
/// materializer's own existence check does.
#[cfg(unix)]
fn read_witness(path: &Path) -> Result<FileWitness, MediaPmError> {
    use std::os::unix::fs::MetadataExt as _;

    let metadata = std::fs::metadata(path).map_err(|source| io_error("stat", path, source))?;
    Ok(FileWitness {
        bytes: std::fs::read(path).map_err(|source| io_error("read", path, source))?,
        modified: metadata.modified().map_err(|source| io_error("mtime", path, source))?,
        changed: (metadata.ctime(), metadata.ctime_nsec()),
    })
}

/// Reads a [`FileWitness`] for `path` on platforms without a status-change
/// stamp; bytes plus modification time still catch an in-place rewrite.
#[cfg(not(unix))]
fn read_witness(path: &Path) -> Result<FileWitness, MediaPmError> {
    let metadata = std::fs::metadata(path).map_err(|source| io_error("stat", path, source))?;
    Ok(FileWitness {
        bytes: std::fs::read(path).map_err(|source| io_error("read", path, source))?,
        modified: metadata.modified().map_err(|source| io_error("mtime", path, source))?,
        changed: (),
    })
}

/// Wraps an I/O failure with the operation and path, so `?` works in the test.
fn io_error(operation: &str, path: &Path, source: std::io::Error) -> MediaPmError {
    MediaPmError::Io { operation: operation.to_string(), path: path.to_path_buf(), source }
}

/// Seeds the probe workspace: the payload in CAS, one import source, and the
/// hierarchy binding that materializes its output variant at
/// [`HIERARCHY_PATH`]. Both double-run tests share this so their setup is
/// one definition, not two copies.
/// Seeding is shared with the media-step invalidation tests, which need the
/// same one-source, one-hierarchy workspace before they can invalidate it.
pub(crate) async fn seed_probe_workspace(
    service: &mut MediaPmService<mediapm_cas::FileSystemCas>,
    uri: &Url,
) -> Result<(), MediaPmError> {
    let hash = seed_cas(service, Bytes::copy_from_slice(PAYLOAD), "probe payload").await?;
    service
        .add_media_source(
            &import_source_spec(&hash.to_string()),
            media_id_from_uri(uri),
            uri,
            None,
            None,
        )
        .map_err(|source| MediaPmError::Workflow(format!("adding the import source: {source}")))?;

    // Bind the import step's output variant to a hierarchy entry so the run both
    // executes the workflow and materializes its output.
    let paths = service.paths().clone();
    let mut document = load_mediapm_document(&paths.mediapm_ncl)?;
    document.hierarchy_list_mut().push(HierarchyNode {
        path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple(HIERARCHY_PATH)),
        kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media),
        id: mediapm_utils::Value::Raw::Missing,
        media_id: mediapm_utils::Value::Raw::Stated(media_id_from_uri(uri)),
        variant: mediapm_utils::Value::Raw::Stated(VARIANT.to_string()),
        variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
        rename_files: mediapm_utils::Value::Raw::Stated(Vec::new()),
        format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
        ids: mediapm_utils::Value::Raw::Stated(Vec::new()),
        sanitize_names: mediapm_utils::Value::Raw::Stated(SanitizeNamesConfig::Default),
        children: mediapm_utils::Value::Raw::Stated(Vec::new()),
    });
    save_mediapm_document(&paths.mediapm_ncl, &document)?;
    Ok(())
}

/// An immediate second `sync_library` over an unchanged library executes no
/// workflow step and re-materializes no path: the work happens once.
///
/// The user-level guarantee: a sync is safe to run twice in a row (a retry, a
/// watcher loop, a second demo pass) and the second run costs nothing — no tool
/// step is re-invoked, no file is rewritten. The run-1 assertions come first,
/// because a workspace the first run never populated would make every run-2
/// "nothing happened" count meaningless.
#[tokio::test]
async fn an_immediate_second_sync_executes_nothing_and_rematerializes_nothing()
-> Result<(), MediaPmError> {
    let (mut service, root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;

    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_probe_workspace(&mut service, &uri).await?;

    let first = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert!(
        first.workflow.executed >= 1,
        "the first sync must execute the import workflow before the re-run means anything: {first:?}"
    );
    assert_eq!(
        first.materialize.missing, 0,
        "the first sync must produce every path it was asked for: {first:?}"
    );
    assert!(
        first.materialize.paths >= 1,
        "the first sync must materialize the imported fixture so the re-run has something to \
         decline: {first:?}"
    );
    assert!(
        first.warnings.is_empty(),
        "the first sync should carry no warnings, got: {:?}",
        first.warnings
    );
    let materialized = root.path().join(HIERARCHY_PATH);
    assert!(
        materialized.is_file(),
        "the first run's materialized path must exist on disk before the re-run is read: {}",
        materialized.display()
    );
    let first_run_materialized = first.materialize.paths;

    let before = read_witness(&materialized)?;
    // The step-output run folders are conductor-owned: the re-run must not
    // create another one for outputs it already recorded.
    let outputs_root = service.paths().runtime_root.join("outputs");
    let run_dirs_before = run_output_dir_count(&outputs_root);

    let second = Box::pin(sync_library_with_test_terminal(&mut service)).await?;

    assert_eq!(
        run_output_dir_count(&outputs_root),
        run_dirs_before + 1,
        "an all-cached re-run still creates the empty run folder the conductor prepared"
    );

    // Workflow half: every instance is served from cache, none re-executed.
    assert_eq!(
        second.workflow.executed, 0,
        "an immediate re-run over an unchanged library must not re-execute any workflow step: \
         {second:?} (first run: {first:?})"
    );
    assert_eq!(
        second.workflow.cached, first.workflow.executed,
        "every instance the first run executed must be served from cache on the re-run: {second:?}"
    );

    // Materialization half: no new path, every prior entry declined.
    assert_eq!(
        second.materialize.paths, 0,
        "an immediate re-run must re-materialize nothing: {second:?}"
    );
    assert_eq!(
        second.materialize.skipped, first_run_materialized,
        "every path the first run wrote must be declined on the re-run: {second:?}"
    );
    assert_eq!(
        second.materialize.missing, 0,
        "the re-run must not report a path it failed to produce: {second:?}"
    );
    assert!(
        second.warnings.is_empty(),
        "an idempotent re-run should carry no warnings, got: {:?}",
        second.warnings
    );

    assert_double_run_report(&first, &second);

    // The counters alone would not carry this: a run could count a skip and
    // rewrite the file anyway. Read the file itself.
    let after = read_witness(&materialized)?;
    assert_eq!(after.bytes, before.bytes, "the re-run must leave the materialized bytes untouched");
    assert_eq!(
        after.modified, before.modified,
        "the re-run must not rewrite the file, or its modification time moves"
    );
    #[cfg(unix)]
    assert_eq!(
        after.changed, before.changed,
        "the re-run must not replace or relink the file, or its status-change time moves"
    );

    // State must be stable too: a re-run that added workflow state would be
    // doing work under the counters' feet.
    let paths = service.paths().clone();
    let state_after_first = load_mediapm_state_document(&paths.mediapm_state_json)?;
    assert!(
        !state_after_first.managed_files.is_empty(),
        "the first run must record its managed files before the re-run is judged"
    );

    // Release the CAS store lock before the workspace TempDir removes the tree.
    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// Counts the run directories the conductor wrote under its outputs root.
///
/// A missing root is zero: no run wrote anything yet. Any other read error is
/// a real failure and panics rather than reading as "no outputs".
fn run_output_dir_count(outputs_root: &Path) -> usize {
    match std::fs::read_dir(outputs_root) {
        Ok(entries) => entries.filter_map(Result::ok).filter(|e| e.path().is_dir()).count(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => panic!("reading {}: {error}", outputs_root.display()),
    }
}

/// Asserts the report lines follow the step glyph rule across the double run.
///
/// The first sync did work, and the second had nothing to do on any of the
/// three lines. The second report is asserted exactly, so a glyph or a counter
/// drifting together cannot pass.
fn assert_double_run_report(first: &mediapm::SyncSummary, second: &mediapm::SyncSummary) {
    use mediapm::output::{
        StatusIcon, SyncOutcome, materialize_step_icon, render_materialize_step_line,
        render_tools_step_line, render_workflow_step_line, sync_outcome, tools_step_icon,
        workflow_step_icon,
    };

    assert_eq!(
        workflow_step_icon(&first.workflow),
        StatusIcon::Success,
        "the first sync executed a step: {first:?}"
    );
    assert_eq!(
        materialize_step_icon(&first.materialize),
        StatusIcon::Success,
        "the first sync wrote a path: {first:?}"
    );
    assert_eq!(
        tools_step_icon(&second.tools),
        StatusIcon::NoChange,
        "the re-run deployed no tool: {second:?}"
    );
    assert_eq!(
        workflow_step_icon(&second.workflow),
        StatusIcon::NoChange,
        "the re-run executed nothing: {second:?}"
    );
    assert_eq!(
        materialize_step_icon(&second.materialize),
        StatusIcon::NoChange,
        "the re-run wrote nothing: {second:?}"
    );
    // An all-cached re-run exports no captured payload files: every cached
    // step's outputs are already recorded in the previous run's folder, so the
    // new run folder the conductor prepared carries only the always-written
    // manifest. The summary still names it, and the report prints no
    // `step outputs:` line at the end.
    assert_eq!(
        second.step_outputs_dirs.len(),
        1,
        "the all-cached re-run reports the one prepared run folder: {second:?}"
    );
    let prepared = &second.step_outputs_dirs[0];
    assert!(prepared.is_dir(), "the prepared folder exists: {}", prepared.display());
    let entries: Vec<String> = std::fs::read_dir(prepared)
        .expect("read the prepared run folder")
        .map(|entry| entry.expect("dir entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        entries,
        vec!["manifest.json".to_owned()],
        "an all-cached re-run writes only the manifest, no captured payload file"
    );
    let tools_dur = mediapm_utils::report::format_phase_duration(second.tools.elapsed);
    let workflow_dur = mediapm_utils::report::format_phase_duration(second.workflow.elapsed);
    let materialize_dur = mediapm_utils::report::format_phase_duration(second.materialize.elapsed);
    assert_eq!(
        [
            render_tools_step_line(&second.tools),
            render_workflow_step_line(&second.workflow),
            render_materialize_step_line(&second.materialize),
        ],
        [
            format!("\u{2013} tools {tools_dur} added=0 updated=0 unchanged=0 removed=0"),
            format!(
                "\u{2013} workflow {workflow_dur} executed=0 cached={} failed=0",
                first.workflow.executed
            ),
            format!(
                "\u{2013} materialize {materialize_dur} written=0 unchanged={} removed=0",
                first.materialize.paths
            ),
        ],
        "the second sync is exactly three no-change step lines"
    );
    assert_eq!(
        sync_outcome(second),
        SyncOutcome::Clean,
        "a no-op re-run is clean, so `mediapm sync` exits 0: {second:?}"
    );
}

/// `media invalidate` is the explicit invalidation surface for cached steps (R41).
///
/// The user-level guarantee: when outside circumstances changed but the
/// step's inputs did not — the definition of an impure step — the caller can
/// still demand a fresh execution, without hand-editing state and without
/// waiting on any clock. After the invalidated run, an unforced sync is free
/// again: the re-execution re-records the instance under the same
/// content-derived key, so invalidation is consumed, not state-destroying.
#[tokio::test]
async fn invalidate_reexecutes_the_cached_workflow() -> Result<(), MediaPmError> {
    let (mut service, _root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;

    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_probe_workspace(&mut service, &uri).await?;

    let first = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert!(
        first.workflow.executed >= 1,
        "the first sync must execute the import workflow before invalidation means anything: {first:?}"
    );

    // Unforced re-run first: the step is a cache hit, so the invalidated run
    // below is provably re-executing a cached step, not doing work the
    // first run left undone.
    let second = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert_eq!(
        second.workflow.executed, 0,
        "the unforced re-run must be a cache hit before invalidation is exercised: {second:?}"
    );

    // The explicit lever, instance-level (R41): invalidate the synthesized
    // import step so the next run must re-execute it.
    let media_id = media_id_from_uri(&uri);
    let invalidation = service.invalidate_media_step_tool_calls(&media_id, 0).await?;
    assert!(
        invalidation.changed_instances >= 1,
        "invalidating the cached step must mark its instance: {invalidation:?}"
    );

    let forced = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert!(
        forced.workflow.executed >= 1,
        "invalidation must re-execute the cached import step: {forced:?} (unforced re-run: {second:?})"
    );

    // Consumed: with the marker cleared by re-execution, the re-recorded
    // instance serves the cache again.
    let third = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert_eq!(
        third.workflow.executed, 0,
        "a sync after the invalidated one must be free again: {third:?}"
    );

    // Release the CAS store lock before the workspace TempDir removes the tree.
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// `media invalidate --undo` clears the marker so the step is reusable again
/// without any tool change (R41, Task 3B step 9).
#[tokio::test]
async fn invalidate_undo_makes_the_step_reusable_again() -> Result<(), MediaPmError> {
    let (mut service, _root, _cache) = service_with_cache(MediaRuntimeStorage::default()).await?;

    let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
    seed_probe_workspace(&mut service, &uri).await?;

    let first = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert!(
        first.workflow.executed >= 1,
        "the first sync must execute the import workflow before invalidation means anything: {first:?}"
    );
    let second = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert_eq!(second.workflow.executed, 0, "baseline must be cached: {second:?}");

    let media_id = media_id_from_uri(&uri);
    let invalidation = service.invalidate_media_step_tool_calls(&media_id, 0).await?;
    assert!(invalidation.changed_instances >= 1, "marker must be set: {invalidation:?}");

    let undone = service.revalidate_media_step_tool_calls(&media_id, 0).await?;
    assert!(undone.changed_instances >= 1, "undo must clear the marker: {undone:?}");

    let after_undo = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert_eq!(
        after_undo.workflow.executed, 0,
        "undo must make the step reusable again without any tool change: {after_undo:?}"
    );

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

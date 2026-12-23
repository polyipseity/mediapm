//! Top-level materialization orchestration: hierarchy sync.
//!
//! Coordinates concurrent materialization of hierarchy entries from CAS
//! content to the filesystem hierarchy root.

pub(crate) mod commit;
pub(crate) mod file_ops;
mod metadata;
mod outputs;
pub(crate) mod playlist;
pub(crate) mod progress_labels;
mod resolve;
// Named `zip_reader` rather than `zip` because a child module shadows the
// `zip` extern crate in the type namespace from edition 2018 on, and the
// tests below this one write a ZIP archive.
mod zip_reader;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mediapm_cas::{CasApi, FileSystemCas, Hash};
use tokio::sync::Semaphore;
use tracing::{info, warn};

use self::progress_labels::{MaterializationBarLabel, OVERALL_LABEL, split_entry_path};
use crate::conductor_bridge::sync::ToolDeployments;
use crate::config::hierarchy_types::{
    FlattenedHierarchyEntry, HierarchyEntryKind, PlaylistItemRef, PlaylistOutputMode,
    ValidatedHierarchyEntry, collect_playlist_media_index, expand_variant_selectors,
    flatten_hierarchy_nodes_for_runtime,
};
use crate::config::source_types::MediaSourceSpec;
use crate::config::{ManagedFileRecord, MaterializationMethod, MediaPmDocument, MediaPmState};
use crate::error::MediaPmError;
use crate::metadata_cache::MetadataCache;
use crate::output::progress::{ProgressBarApi, ProgressBarHandle, ProgressScreenApi};
use crate::path_component::{SanitizePolicy, render_relative_path};
use crate::paths::MediaPmPaths;
use crate::sync_report::PhaseDeadline;
use crate::tools::workflows::{
    resolve_ffmpeg_slot_limits, resolve_media_variant_output_binding_with_limits,
};
use mediapm_conductor::{ConductorState, NickelDocument};
pub(crate) use resolve::backfill_source_variant_hashes_from_workflow_outputs;

use self::metadata::{
    MaterializationLookupContext, StepOutputHashes, resolve_interpolated_folder_rename_rules,
};
use self::outputs::OutputCache;
use self::playlist::{
    PlaylistEntryPathMode, RenderedPlaylistEntry, generate_playlist_bytes,
    resolve_playlist_target_relative_path,
};
use self::resolve::{
    VariantResolveFailure, resolve_hierarchy_source, resolve_variant_hash,
    resolve_variant_source_bytes,
};
use self::zip_reader::extract_zip_member_bytes;

/// Per-workflow required step output names (`step_id -> output_name[]`).
pub(super) type RequiredStepOutputNames = BTreeMap<String, BTreeSet<String>>;

/// Per-step expected inputs used to match runtime workflow instances.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ExpectedStepInputs {
    /// Deterministically resolved input hashes.
    pub(super) resolved_hashes: BTreeMap<String, Hash>,
    /// Input names this pass could not turn into a hash.
    ///
    /// Two failures land here, and both keep the name out of the key material:
    /// the store could not read the object the binding names, and the binding's
    /// own template did not resolve. A key derived without such a term is not the
    /// step's key, so a non-empty set keeps every instance out of the strict
    /// match.
    pub(super) unresolved_input_names: BTreeSet<String>,
}

/// One input-binding hash resolution result.
///
/// The two materialized-output variants differ in what a reader has to do about
/// them: one names an object the store could not read, the other names a member
/// the object it holds does not yield. Each carries the failing operation's own
/// words, because the hash and the member alone do not say what went wrong.
pub(super) enum InputBindingHashResolution {
    /// Fully reconstructed deterministic input hash.
    Resolved(Hash),
    /// Referenced prior step output is unavailable in the current traversal order.
    MissingPriorStepOutput,
    /// The store could not read the object the binding names, whether it is
    /// absent, corrupt or unreadable.
    MissingMaterializedObject {
        /// The failing read, in the words the store produced it under.
        detail: String,
    },
    /// The object the binding names holds no member it selects, or cannot be read
    /// as an archive at all.
    MissingMaterializedArchiveMember {
        /// The failing extraction, in the words the extractor produced it under.
        detail: String,
    },
}

/// Resolved variant payload for materialization.
pub(super) struct VariantSourceBytes {
    /// Materialized file bytes.
    pub(super) bytes: Vec<u8>,
    /// Optional non-fatal fallback notice.
    pub(super) notice: Option<String>,
    /// Source CAS hash when bytes map directly to one stored object.
    pub(super) source_hash: Option<Hash>,
}
use self::zip_reader::{
    CompiledFolderRenameRule, compile_hierarchy_folder_rename_rules,
    extract_zip_folder_variant_bytes,
};

/// Summary of one `sync_hierarchy` invocation.
///
/// Every counter here counts managed files, not hierarchy entries: a folder
/// entry is one path that writes as many files as its variants hold, and a
/// playlist entry is one path that writes one file. The counts are disjoint
/// and mean different things, which is why they are separate counters rather
/// than one counter and an interpretation. [`Self::skipped_paths`] is a clean
/// outcome: the library matched what this run resolved, so the run wrote
/// nothing. How much that match was proved depends on the method that
/// produced each output, which [`Self::skipped_paths`] describes.
/// [`Self::missing_paths`] is reserved and stays zero: an entry whose content
/// is unavailable now raises an error.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MaterializeReport {
    /// Number of managed files materialized (new or updated).
    pub materialized_paths: usize,
    /// Number of managed files the run left untouched because each already
    /// matched the resolved content. A hardlinked or symlinked output is
    /// checked against the CAS object it links to, and a reflinked or copied
    /// one is checked by length and then by hash; the materializer's
    /// `target_already_holds` says what each of those establishes.
    pub skipped_paths: usize,
    /// Reserved count of managed files the run left unwritten because it
    /// could not produce their output. Such an entry now raises an error, so
    /// the materializer reports zero here.
    pub missing_paths: usize,
    /// Number of stale managed files removed.
    pub removed_paths: usize,
    /// Number of empty parent directories removed after stale path cleanup.
    pub removed_empty_dirs: usize,
    /// Non-fatal notices collected during materialization.
    pub notices: Vec<String>,
}

/// What one hierarchy entry's worker did with it.
///
/// A bool could carry two of these and lose the third, which is exactly the
/// confusion these counters exist to remove: a variant that resolved no
/// content hash and a variant already on disk both wrote nothing, and only one
/// of them leaves the library short an entry.
///
/// The outcome classifies the entry, while the counters count the files its
/// `managed_files` names: an entry that wrote some members and refused others
/// is a [`Self::Notice`], and the members it did write still count as
/// materialized files.
enum EntryOutcome {
    /// The entry's outputs were written.
    Materialized,
    /// Every output of the entry already matched the resolved content and was
    /// left alone. How much that match proved depends on the method that
    /// produced the output, and on the store being intact for the two link
    /// methods.
    AlreadyCorrect,
    /// The entry resolved to no output, or an output it resolved could not be
    /// written, and its notice is in the report. Nothing failed, so this is
    /// not a missing path.
    Notice,
}

/// The result of preparing one flattened hierarchy entry.
struct PreparedHierarchyEntryResult {
    /// What the worker did with the entry.
    outcome: EntryOutcome,
    /// Managed file records keyed by hierarchy-relative path.
    managed_files: BTreeMap<String, ManagedFileRecord>,
}

/// Shared state passed to each hierarchy entry worker.
struct SyncSharedState {
    /// Resolved library root path.
    hierarchy_root: PathBuf,
    /// CAS store reference.
    cas: FileSystemCas,
    /// Flattened hierarchy for stale-path scanning, in validated form.
    ///
    /// Only the validated shape is stored, so the playlist index built from it
    /// cannot yield an unvalidated component either.
    flattened: Vec<ValidatedHierarchyEntry>,
    /// Whether to CAS-verify materialized outputs after writing.
    verify_materialization: bool,
    /// Order this run attempts materialization methods in, as the document
    /// asked for it.
    ///
    /// The order is a document decision, not a property of the materializer:
    /// a library whose outputs must survive the store being pruned wants a
    /// copy, and a library on one filesystem can afford a hardlink. Attempting
    /// a literal order here would silently ignore what the document said.
    materialization_order: Vec<MaterializationMethod>,
    /// Notices the entry workers produced, collected for the report.
    ///
    /// A fallback is not an error and not silence: the run succeeded with a
    /// method further down the order than the document preferred, and the
    /// report is where that reaches the user. Workers push here because an
    /// entry worker has no report of its own; [`sync_hierarchy_until`] drains
    /// this into [`MaterializeReport::notices`] once the entries are done.
    notices: std::sync::Mutex<Vec<String>>,
    /// The hash [`crate::config::ManagedFileRecord`] recorded for each managed
    /// output path when this sync started, copied out of
    /// `state.managed_files` before any worker runs.
    ///
    /// Copying is what makes the comparison mean "what the previous run
    /// wrote". Reading the map through the worker would judge an entry against
    /// whatever this same run happened to have written first, so a duplicate
    /// entry could skip on the strength of the other one's work.
    recorded_hashes: BTreeMap<String, String>,
    /// What earlier runs proved about the outputs that share no inode with
    /// their CAS object, so a run that finds a library unchanged does not read
    /// it to learn that. Consulted and recorded by [`Self::separate_output_holds`]
    /// and by the write path, and written out once by [`sync_hierarchy_until`].
    outputs: OutputCache,
    /// File accounting for the overall row, shared by every entry worker.
    tally: FileTally,
}

/// Returns the number of concurrent hierarchy-worker tasks.
fn hierarchy_worker_count() -> usize {
    let count = std::thread::available_parallelism().map_or(4, std::num::NonZero::get);
    count.clamp(1, 1024)
}

/// Unbounded hierarchy sync: the shape the materializer's own tests call.
///
/// Production goes through the deadline-aware variant, so this wrapper is
/// compiled only for tests.
///
/// # Fast-path
///
/// If the document content hash matches the hash stored during a previous
/// sync cycle (tracked in-memory), the entire sync is skipped.
///
/// # Concurrency
///
/// Hierarchy entries are processed concurrently using a bounded worker pool
/// sized to the number of available CPU cores (capped at 1024).
#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "test wrapper mirrors sync_hierarchy_until's signature minus the deadline"
)]
pub async fn sync_hierarchy(
    paths: &MediaPmPaths,
    document: &MediaPmDocument,
    state: &mut MediaPmState,
    cas: &FileSystemCas,
    verify_materialization: bool,
    conductor_state: &ConductorState,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
    progress_group: Option<Arc<dyn ProgressScreenApi + Send + Sync>>,
    overall_bar: Option<Arc<dyn ProgressBarApi>>,
    metadata_cache: Option<Arc<MetadataCache>>,
    inherited_env_pairs: Vec<(String, String)>,
) -> Result<MaterializeReport, MediaPmError> {
    sync_hierarchy_until(
        paths,
        document,
        state,
        cas,
        verify_materialization,
        conductor_state,
        generated_doc,
        deployments,
        progress_group,
        overall_bar,
        metadata_cache,
        inherited_env_pairs,
        None,
    )
    .await
}

/// Synchronises all hierarchy entries from CAS content to the filesystem
/// hierarchy root, bounded by an optional phase deadline.
///
/// The deadline is checked before entry paths are resolved, before each entry
/// is dispatched, and by each worker before it touches the library. Once it has
/// passed no new entry starts, the workers already running are joined, and the
/// run returns [`MediaPmError::PhaseTimeout`] before stale-path cleanup or the
/// output-cache flush: a run that saw only part of the hierarchy must not decide
/// that the paths it never visited are stale. Joining the workers is what makes
/// that promise hold for writes too: none is still in flight when this returns.
#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "sync_hierarchy orchestrates the full materialization pipeline in one place"
)]
pub(crate) async fn sync_hierarchy_until(
    paths: &MediaPmPaths,
    document: &MediaPmDocument,
    state: &mut MediaPmState,
    cas: &FileSystemCas,
    verify_materialization: bool,
    conductor_state: &ConductorState,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
    progress_group: Option<Arc<dyn ProgressScreenApi + Send + Sync>>,
    overall_bar: Option<Arc<dyn ProgressBarApi>>,
    metadata_cache: Option<Arc<MetadataCache>>,
    inherited_env_pairs: Vec<(String, String)>,
    deadline: Option<PhaseDeadline>,
) -> Result<MaterializeReport, MediaPmError> {
    let hierarchy_root = &paths.hierarchy_root_dir;

    // Nothing below is worth starting once the budget is gone: resolution
    // alone reads every entry, and the run could only write what it can. An
    // empty hierarchy is no exception: an expired budget is reported even
    // when there would have been nothing to do.
    if let Some(deadline) = deadline
        && deadline.expired()
    {
        // The caller's overall row is already on screen: an aborted run is red,
        // never left active forever.
        if let Some(bar) = overall_bar.as_ref() {
            bar.finish_error();
        }
        return Err(phase_timeout(deadline));
    }

    let mut flattened = flatten_hierarchy_nodes_for_runtime(
        &document.hierarchy,
        &crate::config::versions::resolve_path_sanitization(&document.runtime),
    )?;
    if flattened.is_empty() {
        info!("hierarchy is empty, nothing to materialize");
        // No phase bar is ever created on this path, but the caller's overall
        // row is already on screen: a successful empty run finishes it green
        // instead of leaving it Active forever. This matches the tool and
        // workflow overalls, which finish in the same situation. Its total is
        // cleared first: an empty hierarchy writes no file, so the caller's
        // placeholder would otherwise sit above a zero position on a green row.
        if let Some(bar) = overall_bar.as_ref() {
            bar.set_total(0);
            bar.finish_success();
        }
        return Ok(MaterializeReport::default());
    }

    let ffmpeg_slot_limits = resolve_ffmpeg_slot_limits(document);
    let lookup_context = MaterializationLookupContext::new(
        cas.clone(),
        Some(conductor_state.clone()),
        generated_doc.clone(),
        deployments.clone(),
        ffmpeg_slot_limits,
        metadata_cache,
        inherited_env_pairs,
    );
    metadata::resolve_flattened_entry_paths(&mut flattened, document, &lookup_context).await?;
    let validated = sanitize_and_validate_hierarchy_paths(flattened)?;
    let materialization_order =
        crate::config::versions::resolve_materialization_preference_order(&document.runtime);

    // The phase's bars belong to the caller's screen, which the sync derives
    // from its single terminal: this function never builds a screen or a
    // terminal of its own, because a phase with its own draw target is the
    // defect the one-terminal-per-sync contract removes.
    let pb: Arc<dyn ProgressBarApi> = if let Some(bar) = overall_bar {
        // Caller owns the overall bar. Its total is a placeholder: the file
        // total is only known as entries resolve, so the tally below grows it
        // rather than this replacing it with an entry count.
        bar.set_truncation(Arc::new(MaterializationBarLabel {
            entry_name: OVERALL_LABEL.to_string(),
            ..Default::default()
        }));
        bar
    } else if let Some(ref pg) = progress_group {
        // Zero is indeterminate until the first row declares its files: the
        // entries have not resolved yet, so any number here would be a guess
        // the tally then contradicts.
        let bar = pg.add_bar(0, OVERALL_LABEL);
        bar.set_truncation(Arc::new(MaterializationBarLabel {
            entry_name: OVERALL_LABEL.to_string(),
            ..Default::default()
        }));
        bar
    } else {
        // Neither a screen nor an overall handle: the caller asked for no
        // progress output. This handle has no render slot to draw into — it is
        // never attached to a screen — so the phase stays callable without
        // progress while adding no draw target of its own.
        Arc::new(ProgressBarHandle::disabled())
    };
    // The phase runs live work from entry (Task 6); `pb`'s finish parks it.
    pb.set_animating(true);

    let shared = Arc::new(SyncSharedState {
        hierarchy_root: hierarchy_root.clone(),
        cas: cas.clone(),
        flattened: validated.clone(),
        verify_materialization,
        materialization_order,
        notices: std::sync::Mutex::new(Vec::new()),
        recorded_hashes: state
            .managed_files
            .iter()
            .map(|(path, record)| (path.clone(), record.hash.clone()))
            .collect(),
        outputs: OutputCache::open(paths),
        tally: FileTally::new(Some(pb.clone())),
    });

    let worker_count = hierarchy_worker_count();
    let semaphore = Arc::new(Semaphore::new(worker_count));

    let mut join_set = tokio::task::JoinSet::new();
    let document_arc = Arc::new(document.clone());
    let mut deadline_skipped = false;

    for entry in &validated {
        // Every entry is a file's worth of work; stopping at the boundary
        // rather than starting one past the deadline is what keeps the
        // timeout from writing more than it can report.
        if let Some(deadline) = deadline
            && deadline.expired()
        {
            deadline_skipped = true;
            break;
        }
        let entry = entry.clone();
        let document = document_arc.clone();
        let shared = shared.clone();
        let lookup_context = lookup_context.clone();
        let semaphore = semaphore.clone();
        let progress_group = progress_group.clone();

        join_set.spawn(async move {
            let _permit = semaphore.acquire().await.unwrap();
            // A worker queued behind the slot pool may only start after the
            // deadline: it stands down before opening a row or writing.
            if let Some(deadline) = deadline
                && deadline.expired()
            {
                return Err(phase_timeout(deadline));
            }
            prepare_hierarchy_entry(
                &entry,
                document.as_ref(),
                &shared,
                &lookup_context,
                progress_group,
            )
            .await
        });
    }

    let mut report = MaterializeReport::default();
    let mut desired_managed_paths = BTreeSet::new();
    let (materialize_error, worker_deadline_skipped) =
        drain_entry_results(join_set, state, &mut report, &mut desired_managed_paths).await;

    // Whatever the entries reported about how they wrote, whether or not one
    // failed: a notice describes work that already finished.
    // Entry workers finish in whatever order the filesystem and the slot pool
    // give them, so the drained vector is completion-ordered; sorting makes
    // the printed lines a property of the library rather than of the schedule.
    report.notices = shared.drain_notices();
    report.notices.sort();

    // A deadline that stopped any entry ends the run here. The hierarchy was
    // only partly examined, so the stale-path sweep below would call every
    // unvisited path stale and remove managed files the document still wants.
    // The workers were joined above, so no write is still in flight.
    // A real failure wins over the deadline: the deadline may have expired
    // just after an entry failed for a reason of its own, and replacing that
    // error with a timeout would hide it. The error path below returns before
    // the flush and the stale sweep either way.
    if materialize_error.is_none()
        && let Some(deadline) = deadline
        && deadline_stopped_the_run(deadline, deadline_skipped, worker_deadline_skipped)
    {
        pb.finish_error();
        return Err(phase_timeout(deadline));
    }

    // A path left unwritten ends the row as an error, not as a neutral
    // success: its content was unavailable, so the library is not the shape
    // the document asked for. A path that already matched its recorded hash
    // and length does not, because writing it again would have produced the
    // library the run already has. `missing_paths` is reserved and currently
    // zero, so the failure comes from `materialize_error`.
    //
    // The `Err` below stays reserved for a real `materialize_error`. Returning
    // one here would discard the report, and the caller still needs it to say
    // how many paths materialized. A run that materialized most of its entries
    // has a real result to report even when one entry did not land.
    if let Some(error) = materialize_error {
        pb.finish_error();
        return Err(error);
    }

    // Nothing measured is left: the cache flush and the stale-path sweep are
    // cleanup, so the bar only enters finalizing here and is finished after
    // the sweep, never green while that work still runs.
    //
    // Every row has finished by now, so the tally holds the final counts: a
    // caller's placeholder total is replaced when nothing ever declared a
    // file, and a successful run never ends below its total.
    shared.tally.settle();
    pb.begin_finalizing();

    // The records are written once, here, rather than from the workers. A run
    // that dies inside the loop leaves the previous run's file whole, and a
    // partial set would be safe anyway: an entry that is absent costs one
    // re-read, which is what a missing cache costs.
    if let Err(error) = shared.outputs.flush() {
        warn!("the materialization cache was not written: {error}");
    }

    let stale_managed_paths: Vec<String> = state
        .managed_files
        .keys()
        .filter(|path| !desired_managed_paths.contains(path.as_str()))
        .cloned()
        .collect();
    for stale in stale_managed_paths {
        state.managed_files.remove(&stale);
    }

    let (removed_paths, removed_empty_dirs) = finish_overall_after_sweep(
        pb.as_ref(),
        remove_stale_paths(hierarchy_root, &validated, &desired_managed_paths),
        report.missing_paths,
    )?;
    report.removed_paths = removed_paths;
    report.removed_empty_dirs = removed_empty_dirs;

    info!(
        "materialization complete: {} materialized, {} already correct, {} missing, \
         {} removed, {} empty dirs removed",
        report.materialized_paths,
        report.skipped_paths,
        report.missing_paths,
        report.removed_paths,
        report.removed_empty_dirs,
    );

    Ok(report)
}

/// Ends the overall bar after the stale sweep, returning the sweep's counts.
///
/// A cleanup that failed is not a clean run: the bar is red and the error is
/// returned, never green after a failed sweep. The success branch defers to
/// [`finish_overall_after_cleanup`] so a missing path cannot read as clean.
fn finish_overall_after_sweep(
    bar: &dyn ProgressBarApi,
    sweep: Result<(usize, usize), MediaPmError>,
    missing_paths: usize,
) -> Result<(usize, usize), MediaPmError> {
    match sweep {
        Ok(result) => {
            finish_overall_after_cleanup(bar, missing_paths);
            Ok(result)
        }
        Err(error) => {
            bar.finish_error();
            Err(error)
        }
    }
}

/// Ends the overall bar after the flush and the stale sweep.
///
/// A run that left a path unwritten is red even though it has a report to
/// return: the library is not the shape the document asked for. Only a run
/// with nothing missing is green. `missing_paths` is reserved and currently
/// zero, so this split exists to keep an unwritten path from ever reading as a
/// clean run.
fn finish_overall_after_cleanup(bar: &dyn ProgressBarApi, missing_paths: usize) {
    if missing_paths > 0 {
        bar.finish_error();
    } else {
        bar.finish_success();
    }
}

/// Collects every worker result before returning the first error.
///
/// A worker already writing when another fails still has to finish. Returning
/// first lets its write recreate a tree that teardown already removed. The
/// second value reports whether any worker stood down for the phase deadline,
/// which its caller must treat as an incomplete run rather than a finished one.
async fn drain_entry_results(
    mut join_set: tokio::task::JoinSet<Result<PreparedHierarchyEntryResult, MediaPmError>>,
    state: &mut MediaPmState,
    report: &mut MaterializeReport,
    desired_managed_paths: &mut BTreeSet<String>,
) -> (Option<MediaPmError>, bool) {
    let mut first_error = None;
    let mut deadline_skipped = false;
    while let Some(result) = join_set.join_next().await {
        match result {
            Ok(Ok(entry_result)) => {
                let files = entry_result.managed_files.len();
                match entry_result.outcome {
                    EntryOutcome::AlreadyCorrect => report.skipped_paths += files,
                    // A notice names what could not be written; the files that
                    // did land are still written files, and dropping them would
                    // report a library holding fewer files than it does.
                    EntryOutcome::Materialized | EntryOutcome::Notice => {
                        report.materialized_paths += files;
                    }
                }
                desired_managed_paths.extend(entry_result.managed_files.keys().cloned());
                for (path, record) in entry_result.managed_files {
                    state.managed_files.insert(path, record);
                }
            }
            Ok(Err(error)) => {
                if matches!(error, MediaPmError::PhaseTimeout { .. }) {
                    deadline_skipped = true;
                }
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(MediaPmError::Workflow(format!(
                        "hierarchy materialization task panicked: {error}"
                    )));
                }
            }
        }
    }
    (first_error, deadline_skipped)
}

/// Whether a materialization run must report a timeout once its workers were
/// joined.
///
/// The expiry check after the drain is what covers a phase whose entries all
/// started before the deadline and finished after it: no entry was skipped,
/// but the phase still overran and must not be reported as success.
fn deadline_stopped_the_run(
    deadline: PhaseDeadline,
    deadline_skipped: bool,
    worker_deadline_skipped: bool,
) -> bool {
    deadline.expired() || deadline_skipped || worker_deadline_skipped
}

/// The typed error a materialization deadline produces.
fn phase_timeout(deadline: PhaseDeadline) -> MediaPmError {
    MediaPmError::PhaseTimeout {
        phase: crate::SyncStep::Materialize,
        budget_secs: deadline.budget_secs,
    }
}

/// Sanitizes and validates every flattened hierarchy entry's path components,
/// returning the entries in their validated form.
///
/// This is the production entry point of the chain in [`commit`]: NFD
/// normalization, reserved-character sanitization (when the entry's effective
/// [`SanitizeNamesConfig`](crate::config::SanitizeNamesConfig) enables it),
/// then strict validation. It runs *after* [`metadata::resolve_flattened_entry_paths`],
/// because that step interpolates `${media.id}` and
/// `${media.metadata.<key>}` into components — the first point at which
/// externally sourced text (tag metadata, ffprobe output, ZIP `info.json`)
/// can reach a filesystem path — and *before* any worker starts, so a
/// rejected entry never reaches staging, verification, or commit and no
/// partially-validated path is ever written.
///
/// Consuming the flattened entries and returning
/// [`ValidatedHierarchyEntry`]s is what enforces this. The unvalidated text
/// has no way to reach a read site: the workers, the stale scan, and the
/// playlist index are all typed on the returned value, and that value's path
/// components cannot be built except through
/// [`crate::path_component::PathComponent::parse`]. Writing the parsed
/// components back into the flattened entries instead would leave every read
/// site reading a field that may or may not hold parsed text, which is the
/// guess this function exists to remove.
///
/// Every entry goes through the parser, whether or not it holds a
/// placeholder: the config-level reserved-character check in
/// `config::hierarchy_types` does not reject `.` or `..`, so a statically
/// declared `..` component would otherwise commit outside the library root.
///
/// # Errors
///
/// Returns the first [`MediaPmError::Workflow`] from
/// [`commit::sanitize_and_validate_components`], naming the offending
/// component. Failing the whole sync is intentional: a hierarchy that cannot
/// produce a safe path has no correct partial materialization.
fn sanitize_and_validate_hierarchy_paths(
    flattened: Vec<FlattenedHierarchyEntry>,
) -> Result<Vec<ValidatedHierarchyEntry>, MediaPmError> {
    let default_replacements = commit::default_sanitize_replacements();
    flattened
        .into_iter()
        .map(|flattened_entry| {
            let path = commit::sanitize_and_validate_components(
                &flattened_entry.path_components,
                &flattened_entry.entry.sanitize_names,
                &default_replacements,
            )?;
            Ok(ValidatedHierarchyEntry::new(
                path,
                flattened_entry.hierarchy_id,
                flattened_entry.entry,
            ))
        })
        .collect()
}

/// File accounting for the overall row, shared by every entry worker.
///
/// The overall row counts managed files, not hierarchy entries: a folder is
/// one path that writes as many files as its variants hold. The total is
/// best-effort and grows as rows declare what they will write, because
/// resolving every folder up front would read every archive before the screen
/// could draw. A row declares before it writes and completes as each file
/// lands; a declaration whose file never lands is given back, so the shown
/// position never passes the shown total and a successful run ends full.
///
/// The total starts indeterminate rather than at the caller's placeholder:
/// nothing is known before the first row declares, and a run with no files to
/// write must not finish below a number nobody measured.
struct FileTally {
    /// Overall bar, absent when the caller asked for no progress output.
    overall: Option<Arc<dyn ProgressBarApi>>,
    /// Declared and completed files.
    ///
    /// Guarded so declarations publish in the order they were added. The
    /// atomic alternative cannot order two `set_total` calls: the thread that
    /// wins the counter race may still lose the scheduler race and write an
    /// older, smaller total last.
    state: std::sync::Mutex<TallyState>,
}

/// Running counts behind [`FileTally`].
#[derive(Default)]
struct TallyState {
    /// Files rows declared and have not given back.
    declared: u64,
    /// Files rows completed.
    completed: u64,
    /// Total last published, or `None` before the tally published any.
    published: Option<u64>,
}

impl FileTally {
    /// A tally publishing to `overall`.
    fn new(overall: Option<Arc<dyn ProgressBarApi>>) -> Self {
        Self { overall, state: std::sync::Mutex::new(TallyState::default()) }
    }

    /// Locks the counts, recovering from a poisoned lock.
    fn lock(&self) -> std::sync::MutexGuard<'_, TallyState> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Adds `files` to the overall total and publishes the new total.
    ///
    /// Called once per row, before the row writes anything, with the files
    /// that row resolved to. A file row declares one, and an already-correct
    /// folder declares every member it skipped in a single call.
    fn declare(&self, files: u64) {
        if files == 0 {
            return;
        }
        let Some(ref overall) = self.overall else {
            return;
        };
        let mut state = self.lock();
        state.declared += files;
        Self::publish(overall, &mut state);
    }

    /// Gives back `files` this tally declared for work that ended without
    /// them.
    ///
    /// A row that fails, is blocked, or stops early completes nothing more,
    /// so its declaration would leave the total above the position forever.
    /// The counts never go below what already completed: a file that landed
    /// stays counted whatever its row reports afterwards.
    fn retract(&self, files: u64) {
        if files == 0 {
            return;
        }
        let Some(ref overall) = self.overall else {
            return;
        };
        let mut state = self.lock();
        state.declared = state.declared.saturating_sub(files).max(state.completed);
        Self::publish(overall, &mut state);
    }

    /// Counts `files` finished files on the overall row.
    fn complete(&self, files: u64) {
        if files == 0 {
            return;
        }
        let Some(ref overall) = self.overall else {
            return;
        };
        let mut state = self.lock();
        state.completed += files;
        // The total is published before the position moves, so a renderer
        // reading the two atomics separately never sees a position past its
        // total. The guard is dropped first: it orders declarations, and the
        // position move needs no lock.
        Self::publish(overall, &mut state);
        drop(state);
        overall.advance(files);
    }

    /// Publishes the final total, replacing a caller's placeholder when no row
    /// ever declared a file.
    ///
    /// The caller opens the overall row with a guess; a run that writes nothing
    /// (an empty hierarchy, a folder resolving to no variants) would otherwise
    /// finish green with the guess above its position. Only an unpublished
    /// tally writes here, so a run that did declare keeps its exact op
    /// sequence.
    fn settle(&self) {
        let Some(ref overall) = self.overall else {
            return;
        };
        let mut state = self.lock();
        if state.published.is_none() {
            state.published = Some(0);
            overall.set_total(0);
        }
    }

    /// Writes the current total when it changed, keeping the bar's total at
    /// least its position.
    fn publish(overall: &Arc<dyn ProgressBarApi>, state: &mut TallyState) {
        let total = state.declared.max(state.completed);
        if state.published == Some(total) {
            return;
        }
        state.published = Some(total);
        overall.set_total(total);
    }
}

/// Drives one hierarchy row: its label, its identity, and the files it has
/// written out of the files it totals.
///
/// The child label puts the status, media id and effective variant on the
/// left and the basename on the right. No phase tag or timing rides on it;
/// the fraction and the outcome colour say what the row is doing. The row is
/// one managed file: a media or playlist entry opens one, and a folder opens
/// one per file it writes from inside the write, a plain variant's file or
/// each extracted ZIP member.
struct EntryRowBar<'a> {
    /// The bar, absent when the caller asked for no progress output. Every
    /// method is a no-op without it, so an arm never re-checks for progress.
    handle: Option<Arc<dyn ProgressBarApi>>,
    /// Overall-row accounting this row declares its files to and completes
    /// them on. Present even when the row has no bar of its own, because the
    /// overall row is the caller's and outlives this one.
    tally: &'a FileTally,
    /// Identity the row is materializing for: the entry's media id, or its
    /// hierarchy id when it is a playlist entry that has no media id.
    media_id: &'a str,
    /// Effective variant this row writes, never empty: a media row's resolved
    /// selector, a folder member's variant, or the playlist marker.
    variant: String,
    /// Basename half of the hierarchy-relative path.
    entry_name: &'a str,
    /// Files this row declared on the tally and has not completed or given
    /// back. A row that ends without them hands them back, so the overall
    /// total never stays above its position.
    outstanding: Cell<u64>,
    /// Whether a terminal method already ran. The drop guard finishes an
    /// abandoned row as an error, and this keeps a finished row from being
    /// finished twice.
    finished: Cell<bool>,
}

impl<'a> EntryRowBar<'a> {
    /// Split `relative_path`, take `media_id` as the row's identity slot, and
    /// open a bar totalling `total` files. Holds nothing when `progress_group`
    /// is `None`.
    ///
    /// `variant` seeds the bar, so a row names the variant it writes from its
    /// first frame; the identity label is installed immediately after.
    fn create(
        progress_group: Option<Arc<dyn ProgressScreenApi + Send + Sync>>,
        tally: &'a FileTally,
        relative_path: &'a str,
        media_id: &'a str,
        variant: &str,
        total: u64,
    ) -> EntryRowBar<'a> {
        debug_assert!(!variant.is_empty(), "a file row always names the variant it writes");
        let (_, entry_name) = split_entry_path(relative_path);
        // The overall row learns about these files whether or not this row can
        // draw: a caller may pass an overall handle without a screen.
        tally.declare(total);
        let handle = progress_group.map(|pg| {
            // The total is the files this row writes, one for every row now:
            // a media or playlist entry's file, a folder variant's file, or
            // one extracted ZIP member. The writer advances once per file
            // written, so a finished row reads full exactly when the file
            // landed.
            let bar = pg.add_bar(total, variant);
            // Live write work (Task 6); the arm's finish parks the row.
            bar.set_animating(true);
            bar.set_truncation(Arc::new(MaterializationBarLabel {
                media_id: media_id.to_string(),
                variant: variant.to_string(),
                entry_name: entry_name.to_string(),
                ..Default::default()
            }));
            bar
        });
        EntryRowBar {
            handle,
            tally,
            media_id,
            variant: variant.to_string(),
            entry_name,
            outstanding: Cell::new(total),
            finished: Cell::new(false),
        }
    }

    /// Advance the row by `files` written files, or do nothing without a screen.
    ///
    /// The overall row is advanced whether or not this row draws, so the two
    /// rows agree about how many files the run has finished.
    fn advance(&self, files: u64) {
        self.outstanding.set(self.outstanding.get().saturating_sub(files));
        self.tally.complete(files);
        if let Some(ref bar) = self.handle {
            bar.advance(files);
        }
    }

    /// Hand back the files this row declared but never completed.
    ///
    /// Every terminal call runs it, so a row that ends blocked, refused, or
    /// abandoned cannot leave the overall total above the files it finished.
    fn release_unfinished(&self) {
        let outstanding = self.outstanding.replace(0);
        self.tally.retract(outstanding);
    }

    /// Finish the row as a success, or do nothing without a screen.
    fn finish_success(&self) {
        self.release_unfinished();
        self.finished.set(true);
        if let Some(ref bar) = self.handle {
            bar.finish_success();
        }
    }

    /// Finish the row as a warning, or do nothing without a screen.
    fn finish_warning(&self) {
        self.release_unfinished();
        self.finished.set(true);
        if let Some(ref bar) = self.handle {
            bar.finish_warning();
        }
    }

    /// Finish the row as an error, or do nothing without a screen.
    fn finish_error(&self) {
        self.release_unfinished();
        self.finished.set(true);
        if let Some(ref bar) = self.handle {
            bar.finish_error();
        }
    }

    /// Re-install the row's identity label with a terminal-state marker.
    ///
    /// `finish_warning` and `finish_error` change a bar's colour and nothing
    /// else, so the text of a finished row never said what happened. The
    /// marker is the caller's, because it is the finish that decides between
    /// them: a skipped media entry warns and a rejected playlist errors.
    fn finish(&self, status_marker: &str) {
        self.label(status_marker);
    }

    /// Install `status_marker` on the row's current identity, the one place a
    /// row's label text is built.
    fn label(&self, status_marker: &str) {
        let Some(ref bar) = self.handle else {
            return;
        };
        bar.set_truncation(Arc::new(MaterializationBarLabel {
            media_id: self.media_id.to_string(),
            variant: self.variant.clone(),
            entry_name: self.entry_name.to_string(),
            status_marker: status_marker.to_string(),
        }));
    }
}

impl Drop for EntryRowBar<'_> {
    /// Every error path that returns from an arm after its row opened leaves
    /// the row animating, and the screen join would then discard it without a
    /// terminal state. Finishing it red here makes the row report the failure
    /// the run is already propagating, on every path rather than only the ones
    /// that remember to call a finish. A row that already finished is left
    /// alone, so the success and warning paths keep their own ending.
    fn drop(&mut self) {
        if self.finished.get() {
            return;
        }
        self.finish("F");
        self.finish_error();
    }
}

/// Builds the state record for one materialized media output.
///
/// Both the write path and the already-correct path name the record the same
/// way, because the record states what this run resolved for the output rather
/// than what a past run left behind. A short circuit that replayed the stored
/// record would carry a stale `media_id` or `variant` into the state the
/// moment the document renamed either.
fn record_for(media_id: &str, variant: &str, hash: &Hash) -> ManagedFileRecord {
    ManagedFileRecord {
        media_id: media_id.to_string(),
        variant: variant.to_string(),
        hash: hash.to_string(),
    }
}

/// Variant marker a playlist's managed-file record carries.
///
/// A playlist has no output variant; the marker says the file is the rendered
/// playlist and keeps its record from reading like an ordinary media variant.
/// It is bare, like every other record variant, and the row's label adds the
/// brackets.
const PLAYLIST_VARIANT: &str = "playlist";

/// Materialises one flattened hierarchy entry from CAS content to the
/// filesystem hierarchy root.
///
/// Handles all three entry kinds:
/// - `Media`: single-file variant materialization.
/// - `MediaFolder`: multi-variant or ZIP-folder materialization.
/// - `Playlist`: playlist file generation.
#[expect(
    clippy::too_many_lines,
    reason = "hierarchy dispatch consolidates variant-specific staging and progress tracking"
)]
async fn prepare_hierarchy_entry(
    entry: &ValidatedHierarchyEntry,
    document: &MediaPmDocument,
    shared: &SyncSharedState,
    lookup: &MaterializationLookupContext,
    progress_group: Option<Arc<dyn ProgressScreenApi + Send + Sync>>,
) -> Result<PreparedHierarchyEntryResult, MediaPmError> {
    let relative_path = entry.relative_path_text();
    // The join takes the parsed components, not the rendered string above, so
    // there is no `&str` here for a caller to hand unvalidated text to.
    let target_path = shared.hierarchy_root.join(commit::join_path_components(&entry.path));

    // Media and playlist entries open one row of their own, owned by
    // mediapm (not the conductor). Its label carries the entry's identity —
    // media id, effective variant, basename — and its fraction is the files
    // the row has written out of the files the entry produces.
    //
    // A playlist entry carries no media id, so its row names itself by the
    // hierarchy id instead; an entry with neither still renders its mandatory
    // variant beside the basename. A folder entry opens no row here: each file
    // it writes opens a row of its own from inside the write.
    let media_slot = if entry.entry.media_id.is_empty() {
        entry.hierarchy_id.as_deref().unwrap_or("")
    } else {
        entry.entry.media_id.as_str()
    };

    match entry.entry.kind {
        HierarchyEntryKind::Media => {
            // Resolve the source spec (playlist entries carry no media id).
            let source = resolve_hierarchy_source(document, &entry.entry)?;
            let media_id = &entry.entry.media_id;

            // Single-file materialization.
            let variant_name =
                entry.entry.variants.first().cloned().unwrap_or_else(|| "default".to_string());

            let variant_selector =
                expand_variant_selectors(&entry.entry.variants, &source.available_variants())
                    .map_err(|e| {
                        MediaPmError::Workflow(format!(
                            "media '{media_id}': variant selector expansion failed: {e}"
                        ))
                    })?;

            let effective_variant = variant_selector.first().cloned().unwrap_or(variant_name);

            // The selector resolves before the row opens, so the row names the
            // variant it writes from its first frame rather than re-installing
            // its label once the arm learns it.
            let entry_bar = EntryRowBar::create(
                progress_group.clone(),
                &shared.tally,
                &relative_path,
                media_slot,
                &effective_variant,
                1,
            );
            let hash = resolve_variant_hash(media_id, &effective_variant, source, lookup)
                .await
                .map_err(|error| with_library_target(error, &relative_path))?;

            refuse_occupied_directory(
                &target_path,
                format!("media '{media_id}' variant '{effective_variant}'"),
            )
            .await?;

            if let Some(hash) = hash {
                // A variant bound to a ZIP member writes one member extracted
                // out of the pack `hash` names, so the bytes the target has to
                // hold are not the object's. Resolving the binding before the
                // skip check is what lets a single extraction answer both
                // questions: whether the target already holds the member, and
                // what to write when it does not. The cost is paid on every run
                // of such a variant, skipped or not — the pack is read from the
                // store and inflated before the decision — and it is the price
                // of the decision being right: the member's own hash and length
                // are what a skip has to compare, and neither is knowable from
                // the pack's hash.
                let binding = resolve_media_variant_output_binding_with_limits(
                    source,
                    &effective_variant,
                    lookup.ffmpeg_slot_limits.max_input_slots,
                    lookup.ffmpeg_slot_limits.max_output_slots,
                )?;
                let zip_member = binding.as_ref().and_then(|binding| binding.zip_member.as_deref());
                // A record an earlier run wrote names the pack and member it
                // came from. When both are unchanged the member's bytes cannot
                // differ, so the target is judged against the recorded hash,
                // length and time without reading the pack at all. A filesystem
                // that reports no modification time has no record to trust and
                // falls through to extraction.
                let target_metadata = tokio::fs::metadata(&target_path).await.ok();
                let recorded_member_hash = match (zip_member, &target_metadata) {
                    (Some(zip_member), Some(metadata)) if metadata.is_file() => {
                        let len = metadata.len();
                        let mtime_nanos = outputs::mtime_nanos(metadata);
                        let source = format!("{hash}:{zip_member}");
                        let hit = shared.outputs.current_zip_member(
                            &relative_path,
                            &source,
                            len,
                            mtime_nanos,
                        );
                        if let Some(member_hash) = hit {
                            // Re-confirm the record the hit answered from, as
                            // the non-member skip path does: the flush drops
                            // paths this run never confirmed.
                            shared.outputs.confirm(&relative_path, &member_hash, len, mtime_nanos);
                        }
                        hit
                    }
                    _ => None,
                };
                let extracted_bytes = if recorded_member_hash.is_some() {
                    None
                } else {
                    match zip_member {
                        Some(zip_member) => {
                            let zip_bytes = shared.cas.get(hash).await.map_err(|source| {
                                MediaPmError::Workflow(format!(
                                    "reading ZIP variant '{hash}' for media '{media_id}' \
                                     variant '{effective_variant}' member extraction: {source}"
                                ))
                            })?;
                            Some(extract_zip_member_bytes(&zip_bytes, zip_member).map_err(
                                |error| {
                                    MediaPmError::Workflow(format!(
                                        "extracting ZIP member '{zip_member}' for media \
                                             '{media_id}' variant '{effective_variant}': {error}"
                                    ))
                                },
                            )?)
                        }
                        None => None,
                    }
                };
                // The hash and length the target must hold: the recorded
                // member's for a proven-unchanged zip-member variant, the
                // member's for a fresh extraction, the store object's
                // otherwise.
                let expected_hash = match (&recorded_member_hash, extracted_bytes.as_deref()) {
                    (Some(member_hash), _) => *member_hash,
                    (None, Some(bytes)) => Hash::from_content(bytes),
                    (None, None) => hash,
                };

                let already_correct = if recorded_member_hash.is_some() {
                    true
                } else {
                    match extracted_bytes.as_deref() {
                        Some(bytes) => {
                            shared
                                .target_already_holds_with_len(
                                    &relative_path,
                                    &expected_hash,
                                    &target_path,
                                    bytes.len() as u64,
                                )
                                .await
                        }
                        None => {
                            shared.target_already_holds(&relative_path, &hash, &target_path).await
                        }
                    }
                };

                if already_correct {
                    // Nothing is written on this path, so the row finishes
                    // full: it measured the target against the resolved
                    // content and had nothing to commit.
                    entry_bar.advance(1);
                    entry_bar.finish_success();
                    return Ok(PreparedHierarchyEntryResult {
                        outcome: EntryOutcome::AlreadyCorrect,
                        managed_files: BTreeMap::from([(
                            relative_path.clone(),
                            record_for(media_id, &effective_variant, &expected_hash),
                        )]),
                    });
                }

                let materialized_hash = if let Some(extracted_bytes) = extracted_bytes {
                    if let Some(parent) = target_path.parent() {
                        tokio::fs::create_dir_all(parent).await.map_err(|source| {
                            MediaPmError::Io {
                                operation: "creating parent directory for extracted variant"
                                    .to_string(),
                                path: parent.to_path_buf(),
                                source,
                            }
                        })?;
                    }
                    // An output this library already wrote is read-only, so the
                    // member replaces it the way a store object does: remove
                    // first, then write.
                    file_ops::remove_existing_destination_path(&target_path).await?;
                    tokio::fs::write(&target_path, &extracted_bytes).await.map_err(|source| {
                        MediaPmError::Io {
                            operation: "writing extracted ZIP member".to_string(),
                            path: target_path.clone(),
                            source,
                        }
                    })?;
                    crate::materializer::commit::ensure_managed_path_readonly(&target_path)?;
                    shared
                        .confirm_zip_member(
                            &relative_path,
                            &target_path,
                            &expected_hash,
                            &hash,
                            zip_member,
                        )
                        .await;
                    expected_hash
                } else {
                    materialize_file_entry(&target_path, &relative_path, &hash, shared).await?;
                    hash
                };

                let record = record_for(media_id, &effective_variant, &materialized_hash);
                entry_bar.advance(1);
                entry_bar.finish_success();
                Ok(PreparedHierarchyEntryResult {
                    outcome: EntryOutcome::Materialized,
                    managed_files: BTreeMap::from([(relative_path.clone(), record)]),
                })
            } else {
                // The document declared an output and nothing resolved to
                // write it. A rerun cannot supply the hash, so this is an
                // error rather than a missing path the caller can ignore.
                let error = with_library_target(
                    MediaPmError::Workflow(format!(
                        "media '{media_id}' variant '{effective_variant}' has no content hash, so \
                         its output cannot be written"
                    )),
                    &relative_path,
                );
                // No advance: the file never landed, and the row's finish
                // hands its declaration back so the overall tally does not
                // end at its total on a failure.
                entry_bar.finish("F");
                entry_bar.finish_error();
                Err(error)
            }
        }
        HierarchyEntryKind::MediaFolder => {
            // Resolve the source spec (playlist entries carry no media id).
            let source = resolve_hierarchy_source(document, &entry.entry)?;
            let media_id = &entry.entry.media_id;

            // Multi-variant materialization (directory output). A folder is
            // not a row of its own: every file it writes gets a row from
            // inside the write, so the screen counts files rather than one
            // folder that stands for many of them. A folder that turns out to
            // be already correct opens no row and accounts for its files
            // through the tally instead.
            materialize_media_folder_entry(
                entry,
                source,
                media_id,
                &target_path,
                &relative_path,
                shared,
                lookup,
                progress_group,
            )
            .await
        }
        HierarchyEntryKind::Playlist => {
            // Playlist generation. A playlist renders to one file, so its row
            // totals one and finishes when the arm's work returns. The variant
            // is the synthetic `playlist` marker: a playlist has no output
            // variant, and an empty segment would leave the row naming only
            // its path.
            let entry_bar = EntryRowBar::create(
                progress_group.clone(),
                &shared.tally,
                &relative_path,
                media_slot,
                PLAYLIST_VARIANT,
                1,
            );
            let result =
                materialize_playlist_entry(entry, document, &target_path, &relative_path, shared)
                    .await;
            finish_entry_row(&result, &entry_bar);
            result
        }
    }
}

/// Advances and finishes one entry row from what its arm returned.
///
/// The row reports what the entry did, not only whether it raised. An entry
/// that resolved to no output warns, because the report carries the reason;
/// one that raised errors. This is the one place that says which finish an
/// [`EntryOutcome::Notice`] gets.
///
/// The folder arm no longer reaches here: it opens one row per file from
/// inside its write, and a folder that was already correct opens none.
fn finish_entry_row(
    result: &Result<PreparedHierarchyEntryResult, MediaPmError>,
    row: &EntryRowBar<'_>,
) {
    row.advance(1);
    match result {
        Ok(prepared) if matches!(prepared.outcome, EntryOutcome::Notice) => {
            row.finish("W");
            row.finish_warning();
        }
        Ok(_) => row.finish_success(),
        Err(_) => {
            row.finish("F");
            row.finish_error();
        }
    }
}

/// Names the library path an entry was writing when a variant failed to
/// resolve.
///
/// The resolver reports what it knows — the hash, the media and the variant —
/// and the entry knows the one path in the library those bytes were headed for.
/// Appending it keeps the failure about a file the reader can go and look at
/// without teaching the resolver presentation data it does not otherwise use.
/// Resolution failures are workflow messages, so any other error already names
/// its own subject and passes through untouched.
fn with_library_target(error: MediaPmError, relative_path: &str) -> MediaPmError {
    match error {
        MediaPmError::Workflow(detail) => {
            MediaPmError::Workflow(format!("{detail}; library target '{relative_path}'"))
        }
        other => other,
    }
}

/// Refuses an output path a directory already occupies.
///
/// Removing that directory would delete a tree this run did not create, and
/// rerunning the sync cannot make the name available. This is an error at
/// every path the document declares: a media file, a folder variant, a ZIP
/// member, and a playlist.
async fn refuse_occupied_directory(path: &Path, detail: String) -> Result<(), MediaPmError> {
    if tokio::fs::metadata(path).await.is_ok_and(|metadata| metadata.is_dir()) {
        return Err(MediaPmError::Workflow(format!(
            "{detail}: '{}' is already a directory",
            path.display()
        )));
    }
    Ok(())
}

/// Materialises one file entry from CAS directly to the target path.
///
/// The method order comes from the document through [`SyncSharedState`], and a
/// method that falls through to a later one is recorded as a notice there, so
/// the run can report which method actually wrote the file.
async fn materialize_file_entry(
    target_path: &Path,
    relative_path: &str,
    hash: &Hash,
    shared: &SyncSharedState,
) -> Result<(), MediaPmError> {
    use crate::materializer::file_ops::materialize_file_from_cas_with_order;

    // Ensure parent directory exists.
    if let Some(parent) = target_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|source| MediaPmError::Io {
            operation: "creating parent directory for materialized output".to_string(),
            path: parent.to_path_buf(),
            source,
        })?;
    }

    let mut notices = Vec::new();
    materialize_file_from_cas_with_order(
        &shared.cas,
        *hash,
        target_path,
        relative_path,
        &shared.materialization_order,
        &mut notices,
    )
    .await?;
    shared.record_notices(notices);

    // Verify materialized content matches the expected CAS hash.
    if shared.verify_materialization {
        let data = tokio::fs::read(target_path).await.map_err(|source| MediaPmError::Io {
            operation: "reading materialized file for verification".to_string(),
            path: target_path.to_path_buf(),
            source,
        })?;
        verify_materialized_hash(relative_path, hash, &data)?;
    }

    // Mark output as read-only.
    crate::materializer::commit::ensure_managed_path_readonly(target_path)?;
    shared.confirm(relative_path, target_path, hash).await;

    Ok(())
}

/// Fails when the bytes read back from a written entry name another object.
///
/// The comparison is its own function so it can be driven with two hashes. The
/// check runs immediately after the write, from the same CAS object it hashed,
/// so a mismatch needs something between the two — which a test cannot stage
/// without a seam. Lifting the comparison keeps the failure path tested without
/// one, and the read and the write stay where they belong.
fn verify_materialized_hash(
    relative_path: &str,
    expected: &Hash,
    bytes: &[u8],
) -> Result<(), MediaPmError> {
    let actual_hash = Hash::from_content(bytes);
    if actual_hash != *expected {
        return Err(MediaPmError::Workflow(format!(
            "materialized file '{relative_path}' verification failed: \
             expected {expected}, got {actual_hash}"
        )));
    }
    Ok(())
}

/// One file an entry's document resolves to.
///
/// The folder arm and the playlist arm both build these from the document and
/// never from a directory listing, because a listing cannot tell a file the
/// document still asks for from one it stopped asking for. That difference is
/// the whole reason the set is derived rather than read: an output removed from
/// the document has to leave the expected set, and a listing would have kept
/// it.
///
/// Both arms record their files: a folder records each member in
/// `state.managed_files` and a playlist records its rendered body, so an
/// absent `record` is no longer a way for an arm to say it stores none. The
/// field stays optional because a caller may check a file it has no record for,
/// and then the bytes are the only statement there is.
#[derive(Debug, Clone)]
struct ExpectedOutput {
    /// Key this entry's records carry for the file, which is the hierarchy
    /// path joined with the path below the folder, or the entry's own path.
    relative: String,
    /// Record the entry stores for the file once it has written it, or `None`
    /// for an entry that stores none. Carried on the output rather than looked
    /// up so a declined entry returns the records the write path would have
    /// built, and so the check knows whether there is a recorded statement to
    /// consult at all.
    record: Option<ManagedFileRecord>,
    /// Where the file sits in the library.
    target: PathBuf,
    /// Hash of the bytes this run resolved for it.
    hash: Hash,
    /// Length of those bytes, which settles the common case in one stat.
    len: u64,
}

/// One selected folder variant's resolved payload.
///
/// The arm resolves every variant before it decides anything, because a folder
/// is only correct if all of its variants are, and a decision made after the
/// first variant was written could not be taken back. Holding the payloads to
/// the end of the entry is what lets the write pass reuse the resolve instead
/// of reading every archive twice and repeating the notices a fallback
/// resolution produced.
#[derive(Debug)]
struct ResolvedFolderVariant {
    /// Variant name as the document spells it, which is the record key for a
    /// variant that is not an archive.
    name: String,
    /// Variant path parsed into components and joined under the folder. Used
    /// only for a variant whose payload is not a ZIP archive, and kept beside
    /// the name because the record key is the name the document spells while
    /// the path on disk is that name parsed.
    variant_path: PathBuf,
    /// Archive bytes, or the plain file's bytes.
    data: Vec<u8>,
    /// Hash of the archive in the store when the resolver found one. A plain
    /// variant records it, an extracted member records the hash of the bytes
    /// the extraction produced instead.
    source_hash: Option<Hash>,
}

/// The files `resolved_variants` resolve to, with an error for a member that
/// cannot be turned into a safe member set.
///
/// This is where a folder's expected shape comes from. It reads the document's
/// variants and the store, applies the archive-shape normalizer and the folder
/// rename rules the write pass applies, and never reads the library
/// directory. That is the difference between checking a folder and reading it
/// back: a member the document dropped is missing here, whereas a listing
/// would have found the file it used to write and called the folder correct.
///
/// An undecodable member, or one that escapes the folder, raises here: the
/// archive cannot yield the expected shape and rerunning cannot repair it. An
/// archive with no extractable file returns no members, which declines the skip
/// so the write pass can report the notice once.
///
/// The archive is read twice on the path that rewrites: once here to learn
/// what it holds, and once in the write pass to get the bytes back. Only the
/// content is dropped between the two, never the payloads, which are held on
/// [`ResolvedFolderVariant`] so a fallback notice is emitted once however many
/// passes run.
fn expected_folder_members(
    variants: &[ResolvedFolderVariant],
    target_path: &Path,
    relative_path: &str,
    media_id: &str,
    rename_rules: &[CompiledFolderRenameRule],
) -> Result<Vec<ExpectedOutput>, MediaPmError> {
    let mut members = Vec::new();
    for variant in variants {
        if !is_zip_content(&variant.data) {
            let hash = variant.source_hash.unwrap_or_else(|| Hash::from_content(&variant.data));
            members.push(ExpectedOutput {
                relative: format!("{relative_path}/{variant_name}", variant_name = variant.name),
                record: Some(ManagedFileRecord {
                    media_id: media_id.to_string(),
                    variant: variant.name.clone(),
                    hash: hash.to_string(),
                }),
                target: variant.variant_path.clone(),
                hash,
                len: variant.data.len() as u64,
            });
            continue;
        }
        let extracted = extract_zip_folder_variant_bytes(&variant.data, rename_rules)?;
        if extracted.is_empty() {
            return Ok(Vec::new());
        }
        for (file_rel_path, content) in extracted {
            let file_rel_path =
                resolve_extracted_member_path(&file_rel_path, media_id, &variant.name)?;
            let target = target_path.join(&file_rel_path);
            let content = rewrite_extracted_member_content(&target, content);
            let hash = Hash::from_content(&content);
            members.push(ExpectedOutput {
                relative: extracted_member_relative(relative_path, &file_rel_path),
                record: Some(ManagedFileRecord {
                    media_id: media_id.to_string(),
                    variant: variant.name.clone(),
                    hash: hash.to_string(),
                }),
                target,
                hash,
                len: content.len() as u64,
            });
        }
    }
    Ok(members)
}

/// Writes one file from bytes this run resolved rather than from the store,
/// replacing whatever is already at `target`.
///
/// A folder member and a playlist body are both written this way, and both are
/// marked read-only once the write lands, so neither arm can open the file for
/// writing again. The single-file arm clears the way through `file_ops` before
/// each method it tries; this is the same step for the two arms that write
/// resolved bytes, and it is what lets a folder whose member drifted, or a
/// playlist whose body changed, be written at all.
///
/// It clears whatever is in the way, a directory among it. Every caller whose
/// path the document declares refuses an occupied directory before it reaches
/// here, because clearing one would delete something the run does not own, and
/// so does the ZIP member loop, one level below the folder arm.
async fn write_generated_file(target: &Path, content: &[u8]) -> Result<(), MediaPmError> {
    if tokio::fs::symlink_metadata(target).await.is_ok() {
        commit::remove_path(target)?;
    }
    tokio::fs::write(target, content).await.map_err(|source| MediaPmError::Io {
        operation: "writing a resolved entry file".to_string(),
        path: target.to_path_buf(),
        source,
    })
}

/// Record key for an extracted member, which the folder's own hierarchy path
/// prefixed onto the member's path below it.
fn extracted_member_relative(folder_relative: &str, member_path: &Path) -> String {
    format!("{folder_relative}/{}", member_path.to_string_lossy().replace('\\', "/"))
}

/// The records of the resolved members that carry one, keyed by their path.
///
/// The progress tally and the returned `managed_files` both derive from this
/// one set, so a member that holds its output but has no record cannot make
/// progress claim a file the report and the state do not hold.
fn recorded_outputs(members: &[ExpectedOutput]) -> BTreeMap<String, ManagedFileRecord> {
    members
        .iter()
        .filter_map(|member| Some((member.relative.clone(), member.record.clone()?)))
        .collect()
}

/// Normalises and parses one extracted ZIP member's path.
///
/// The member name is untrusted archive data, and the join it reaches is what
/// writes it to disk. Parsing it through `PathComponent` is the same contract
/// the hierarchy path uses, so a traversal component cannot reach the join even
/// if the archive-shape normalizer is later loosened.
fn resolve_extracted_member_path(
    file_rel_path: &Path,
    media_id: &str,
    variant_name: &str,
) -> Result<PathBuf, MediaPmError> {
    let normalized = normalize_yt_dlp_sandbox_zip_member_path(file_rel_path);
    let components = commit::parse_relative_path_components(&normalized, &SanitizePolicy::disabled())
        .map_err(|error| {
            MediaPmError::Workflow(format!(
                "media '{media_id}' variant '{variant_name}': refusing extracted ZIP member '{}': {error}",
                normalized.to_string_lossy()
            ))
        })?;
    Ok(commit::join_path_components(&components))
}

/// Rewrites the yt-dlp artifacts a `.desktop` link file carries, leaving every
/// other member alone.
fn rewrite_extracted_member_content(target: &Path, content: Vec<u8>) -> Vec<u8> {
    if target.extension().is_some_and(|extension| extension.eq_ignore_ascii_case("desktop")) {
        return rewrite_desktop_link_content(std::str::from_utf8(&content).unwrap_or_default())
            .into_bytes();
    }
    content
}

/// Writes one variant whose payload is a ZIP archive, extracting every member
/// under `target_path`. Answers whether the variant produced a file.
///
/// One row is opened per extracted member, totalling one, and advanced when
/// that member lands: a member is a managed file, so the screen counts files
/// rather than showing one variant row that stands for all of them. An
/// archive holding no extractable file leaves the variant unwritten, because
/// the folder is then short of what the document resolved it to.
///
/// A member whose path is a directory raises, because clearing it would
/// delete a tree this run does not own. A member whose directory cannot be
/// made because a file sits where it belongs is recorded as a notice and the
/// other members are still written; a failure neither case explains raises,
/// so a library that cannot be written does not pass for a member that
/// declined.
#[expect(
    clippy::too_many_arguments,
    reason = "the extracted-member loop needs the folder's naming context and the two writers it feeds"
)]
async fn write_zip_folder_variant(
    variant: &ResolvedFolderVariant,
    target_path: &Path,
    relative_path: &str,
    media_id: &str,
    rename_rules: &[CompiledFolderRenameRule],
    shared: &SyncSharedState,
    progress_group: Option<&Arc<dyn ProgressScreenApi + Send + Sync>>,
    managed_files: &mut BTreeMap<String, ManagedFileRecord>,
) -> Result<bool, MediaPmError> {
    let extracted = extract_zip_folder_variant_bytes(&variant.data, rename_rules)?;
    if extracted.is_empty() {
        shared.missing_reason(format!(
            "media '{media_id}' variant '{}': ZIP archive contained zero extractable files",
            variant.name
        ));
        return Ok(false);
    }
    let mut wrote_member = true;
    for (file_rel_path, content) in extracted {
        let file_rel_path = resolve_extracted_member_path(&file_rel_path, media_id, &variant.name)?;
        let file_target = target_path.join(&file_rel_path);
        let content = rewrite_extracted_member_content(&file_target, content);
        let member_relative = extracted_member_relative(relative_path, &file_rel_path);
        let member_bar = EntryRowBar::create(
            progress_group.cloned(),
            &shared.tally,
            &member_relative,
            media_id,
            &variant.name,
            1,
        );
        // The same refusal `write_plain_folder_variant` makes, one level down.
        // The member name is archive data rather than a path the document
        // declared, so the arm has no claim on what is already there, and the
        // shared writer clearing a directory would delete something the run
        // does not own.
        refuse_occupied_directory(
            &file_target,
            format!("media '{media_id}' variant '{}'", variant.name),
        )
        .await?;
        if let Some(parent) = file_target.parent()
            && let Err(source) = tokio::fs::create_dir_all(parent).await
        {
            // The forward order of the collision: an earlier member wrote a
            // file where this one needs a directory. `create_dir_all` reports
            // it like any other I/O failure, so the ancestors are read first:
            // a file in the way becomes the refusal the other order already
            // gets, and any other failure still stops the run, because a
            // library that cannot be written must not read as a member that
            // declined.
            let Some(blocking) = existing_non_directory_ancestor(parent).await else {
                return Err(MediaPmError::Io {
                    operation: "creating extracted-file parent directory".to_string(),
                    path: parent.to_path_buf(),
                    source,
                });
            };
            shared.missing_reason(format!(
                "media '{media_id}' variant '{}': not writing '{}' because '{}' is a file",
                variant.name,
                file_target.display(),
                blocking.display()
            ));
            member_bar.finish("W");
            member_bar.finish_warning();
            wrote_member = false;
            continue;
        }
        write_generated_file(&file_target, &content).await?;
        commit::ensure_managed_path_readonly(&file_target)?;
        let member_hash = Hash::from_content(&content);
        shared.confirm(&member_relative, &file_target, &member_hash).await;
        managed_files.insert(
            member_relative.clone(),
            ManagedFileRecord {
                media_id: media_id.to_string(),
                variant: variant.name.clone(),
                hash: member_hash.to_string(),
            },
        );
        member_bar.advance(1);
        member_bar.finish_success();
    }
    Ok(wrote_member)
}

/// The first existing path at or above `path` that is not a directory, or
/// `None` when every path that answers is one.
///
/// Only a caller already holding a `create_dir_all` failure reads this, to
/// tell a file sitting in the way from a failure the disk reported for its
/// own reasons. The walk stops at the first path that answers, so a
/// permission problem or a full disk finds directories and stays an error for
/// the caller to raise.
async fn existing_non_directory_ancestor(path: &Path) -> Option<PathBuf> {
    let mut probe = Some(path);
    while let Some(candidate) = probe {
        match tokio::fs::metadata(candidate).await {
            Ok(metadata) if !metadata.is_dir() => return Some(candidate.to_path_buf()),
            Ok(_) => return None,
            Err(_) => probe = candidate.parent(),
        }
    }
    None
}

/// Writes one variant whose payload is not an archive, as one file at the
/// variant's own path. Answers whether the variant produced a file.
///
/// The variant is one managed file, so it opens one row totalling one and
/// advances it when the file lands. A directory already sitting on that path
/// is an error: a managed output is materialized from the store, and clearing
/// the directory would remove a tree this run does not own. Counting the
/// variant as written would also hide the conflict from the caller.
async fn write_plain_folder_variant(
    variant: &ResolvedFolderVariant,
    relative_path: &str,
    media_id: &str,
    shared: &SyncSharedState,
    progress_group: Option<&Arc<dyn ProgressScreenApi + Send + Sync>>,
    managed_files: &mut BTreeMap<String, ManagedFileRecord>,
) -> Result<bool, MediaPmError> {
    let member_relative = format!("{relative_path}/{variant_name}", variant_name = variant.name);
    let member_bar = EntryRowBar::create(
        progress_group.cloned(),
        &shared.tally,
        &member_relative,
        media_id,
        &variant.name,
        1,
    );
    refuse_occupied_directory(
        &variant.variant_path,
        format!("media '{media_id}' variant '{}'", variant.name),
    )
    .await?;
    write_generated_file(&variant.variant_path, &variant.data).await?;
    commit::ensure_managed_path_readonly(&variant.variant_path)?;
    let hash = variant.source_hash.unwrap_or_else(|| Hash::from_content(&variant.data));
    shared.confirm(&member_relative, &variant.variant_path, &hash).await;
    managed_files.insert(
        member_relative.clone(),
        ManagedFileRecord {
            media_id: media_id.to_string(),
            variant: variant.name.clone(),
            hash: hash.to_string(),
        },
    );
    member_bar.advance(1);
    member_bar.finish_success();
    Ok(true)
}

/// Materialises a media-folder (multi-variant or ZIP-folder) entry.
#[expect(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "media-folder materialization handles folder variants and rename rules inline"
)]
async fn materialize_media_folder_entry(
    entry: &ValidatedHierarchyEntry,
    source: &MediaSourceSpec,
    media_id: &str,
    target_path: &Path,
    relative_path: &str,
    shared: &SyncSharedState,
    lookup: &MaterializationLookupContext,
    progress_group: Option<Arc<dyn ProgressScreenApi + Send + Sync>>,
) -> Result<PreparedHierarchyEntryResult, MediaPmError> {
    // Resolve variant selectors.
    let available = source.available_variants();
    let selected_variants = if entry.entry.variants.is_empty() {
        // No selectors means every available variant.
        available.iter().cloned().collect::<Vec<_>>()
    } else {
        expand_variant_selectors(&entry.entry.variants, &available).map_err(|e| {
            MediaPmError::Workflow(format!(
                "media '{media_id}': variant selector expansion failed: {e}"
            ))
        })?
    };

    // The variant name is a second untrusted join on this path: it reaches
    // `target_path.join(...)` and then a write, and it can carry a separator
    // or `..` because it is a free-form key in the source's `variant_hashes`
    // map rather than a validated hierarchy component. Parsing it through
    // `PathComponent` closes the same class of write-outside-the-target-folder
    // bug the ZIP member path had. Whether the name parses does not depend on
    // the payload, so it is settled before the arm reads a byte.
    let mut parsed_variants = Vec::with_capacity(selected_variants.len());
    for variant_name in &selected_variants {
        let components = commit::parse_relative_path_components(
            Path::new(variant_name),
            &SanitizePolicy::disabled(),
        )
        .map_err(|error| {
            MediaPmError::Workflow(format!(
                "media '{media_id}': refusing unsafe variant name '{variant_name}': {error}"
            ))
        })?;
        parsed_variants.push(target_path.join(commit::join_path_components(&components)));
    }

    let interpolated_rename_rules = resolve_interpolated_folder_rename_rules(
        &entry.entry.rename_files,
        media_id,
        source,
        lookup,
    )
    .await?;
    let rename_rules = compile_hierarchy_folder_rename_rules(&interpolated_rename_rules)?;

    // Whether any variant ended the run without a file. The counters count
    // managed files, and a folder is one entry writing many, so one blocked
    // variant leaves the library short a file: the entry's outcome stays a
    // notice rather than materialized, because reporting it as written would
    // claim a library the document did not ask for. The files the other
    // variants did write are recorded in `managed_files` either way.
    //
    // An entry with no variants starts out unwritten, because the loop below
    // runs zero times and reaches none of the arms that set this. That is the
    // one shape in which the loop leaves the flag false without having
    // written anything.
    let mut unwritten_variant = parsed_variants.is_empty();
    if parsed_variants.is_empty() {
        shared.missing_reason(format!(
            "media '{media_id}' resolved to no variants, so nothing was written"
        ));
    }

    // Resolve every variant before deciding anything, so a folder is never
    // declared correct on the strength of the variants that happened to
    // resolve. A variant that cannot be resolved sets the flag above and is
    // absent from the list, which is what keeps a folder short a file out of
    // the skipped counter.
    let mut resolved_variants: Vec<ResolvedFolderVariant> =
        Vec::with_capacity(parsed_variants.len());
    for (variant_name, variant_path) in selected_variants.iter().zip(parsed_variants) {
        let payload = match resolve_variant_source_bytes(
            lookup,
            media_id,
            source,
            variant_name,
            true,
        )
        .await
        {
            Ok(payload) => payload,
            // The folder declared this variant and nothing named bytes for
            // it. Leaving it out would still be a library the document did
            // not ask for, so the arm fails instead of counting a miss.
            // Bytes the store lost are not something a later run repairs by
            // itself, and the recording already promised them.
            Err(
                VariantResolveFailure::NotProduced(error) | VariantResolveFailure::Fatal(error),
            ) => {
                return Err(with_library_target(error, relative_path));
            }
        };
        if let Some(notice) = payload.notice {
            shared.missing_reason(notice);
        }
        resolved_variants.push(ResolvedFolderVariant {
            name: variant_name.clone(),
            variant_path,
            data: payload.bytes,
            source_hash: payload.source_hash,
        });
    }

    // Where the expected members come from: the document and the store, read
    // through the same two rules the write pass applies. Nothing here looks at
    // the library directory, so a member the document dropped is absent from
    // the set rather than confirmed by the file it used to write.
    let expected_members = expected_folder_members(
        &resolved_variants,
        target_path,
        relative_path,
        media_id,
        &rename_rules,
    )?;

    if !unwritten_variant
        && !expected_members.is_empty()
        && shared.every_output_holds(&expected_members).await
    {
        // Nothing was written, so no file row was opened; the folder matched
        // what the document resolves and has nothing to commit, the way the
        // media arm declines an entry without advancing a row. The overall row
        // still has to count these files: a skip is a file the run resolved
        // and did not have to write, and leaving it out would make the total
        // disagree with the library. One set feeds both the tally and the
        // records: a member without a record is not a managed file, and
        // counting it would put the total above the report and the state.
        let recorded_members = recorded_outputs(&expected_members);
        shared.tally.declare(recorded_members.len() as u64);
        shared.tally.complete(recorded_members.len() as u64);
        return Ok(PreparedHierarchyEntryResult {
            outcome: EntryOutcome::AlreadyCorrect,
            managed_files: recorded_members,
        });
    }

    tokio::fs::create_dir_all(target_path).await.map_err(|source| MediaPmError::Io {
        operation: "creating media-folder directory".to_string(),
        path: target_path.to_path_buf(),
        source,
    })?;

    let mut managed_files = BTreeMap::new();
    for variant in &resolved_variants {
        let wrote_variant = if is_zip_content(&variant.data) {
            write_zip_folder_variant(
                variant,
                target_path,
                relative_path,
                media_id,
                &rename_rules,
                shared,
                progress_group.as_ref(),
                &mut managed_files,
            )
            .await?
        } else {
            write_plain_folder_variant(
                variant,
                relative_path,
                media_id,
                shared,
                progress_group.as_ref(),
                &mut managed_files,
            )
            .await?
        };
        unwritten_variant |= !wrote_variant;
    }

    Ok(PreparedHierarchyEntryResult {
        outcome: if unwritten_variant { EntryOutcome::Notice } else { EntryOutcome::Materialized },
        managed_files,
    })
}

/// Generates a playlist file from the media entries referenced by a playlist
/// hierarchy node.
async fn materialize_playlist_entry(
    entry: &ValidatedHierarchyEntry,
    _document: &MediaPmDocument,
    target_path: &Path,
    relative_path: &str,
    shared: &SyncSharedState,
) -> Result<PreparedHierarchyEntryResult, MediaPmError> {
    // Build playlist entries from the media ids referenced by this playlist
    // node. The references are carried on `entry.entry.ids` as
    // `PlaylistItemRef` values whose `id` is a hierarchy id; the media index
    // maps each hierarchy id to its flattened path components.
    let media_index = collect_playlist_media_index(&shared.flattened).map_err(|e| {
        MediaPmError::Workflow(format!("collecting playlist media index failed: {e}"))
    })?;

    let mut rendered_entries = Vec::new();

    for item_ref in &entry.entry.ids {
        // Resolve the referenced hierarchy id to its flattened path.
        let (hierarchy_id, path_mode) = match item_ref {
            PlaylistItemRef::Shorthand(id) => (id.as_str(), PlaylistEntryPathMode::Relative),
            PlaylistItemRef::Object { id, path } => {
                let mode = match path {
                    Some(PlaylistOutputMode::Absolute) => PlaylistEntryPathMode::Absolute,
                    Some(PlaylistOutputMode::Relative) | None => PlaylistEntryPathMode::Relative,
                };
                (id.as_str(), mode)
            }
        };

        let Some(path_components) = media_index.get(hierarchy_id) else {
            return Err(MediaPmError::Workflow(format!(
                "playlist references unknown hierarchy id '{hierarchy_id}'"
            )));
        };

        let media_relative_path = render_relative_path(path_components);
        let resolved =
            resolve_playlist_target_relative_path(relative_path, &media_relative_path, path_mode);
        rendered_entries
            .push(RenderedPlaylistEntry { id: hierarchy_id.to_string(), path: resolved });
    }

    // Where the expected body comes from: the document's references rendered
    // into the format it asks for. Nothing here reads the library directory,
    // so the file on disk can never confirm itself, and a playlist whose
    // references dropped is measured against the shorter body this run renders
    // rather than against the longer one it used to write.
    //
    // The set has one member because a playlist renders to one file. That is
    // not a weaker check than a folder's. It is the same check with one fewer
    // question: the member is the rendered body, and its record states the same
    // bytes so a later run can rule out an unchanged playlist before reading
    // them.
    let bytes = generate_playlist_bytes(&rendered_entries, entry.entry.format);
    let hash = Hash::from_content(&bytes);
    // A playlist has no media source, so its record names the hierarchy id it
    // declares; a node without one falls back to its own path, which is the
    // only identity the file has. The variant is the synthetic marker rather
    // than an empty string, because an empty variant is what an unrecorded
    // file looks like and this one is recorded.
    let playlist_identity = entry
        .hierarchy_id
        .as_deref()
        .filter(|hierarchy_id| !hierarchy_id.is_empty())
        .unwrap_or(relative_path);
    let record = ManagedFileRecord {
        media_id: playlist_identity.to_string(),
        variant: PLAYLIST_VARIANT.to_string(),
        hash: hash.to_string(),
    };
    let body = ExpectedOutput {
        relative: relative_path.to_string(),
        record: Some(record.clone()),
        target: target_path.to_path_buf(),
        hash,
        len: bytes.len() as u64,
    };
    if shared.every_output_holds(&[body]).await {
        // Nothing to commit: the row rendered the body and matched what was
        // already on disk, so the entry is already correct and no file changed
        return Ok(PreparedHierarchyEntryResult {
            outcome: EntryOutcome::AlreadyCorrect,
            managed_files: BTreeMap::from([(relative_path.to_string(), record)]),
        });
    }

    // Ensure parent directory exists.
    if let Some(parent) = target_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|source| MediaPmError::Io {
            operation: "creating playlist parent directory".to_string(),
            path: parent.to_path_buf(),
            source,
        })?;
    }

    // A directory already sitting on this path is refused rather than cleared.
    // The shared writer removes whatever is in the way so a body this run
    // marked read-only can be replaced, and here what is in the way is the
    // entry's own declared path, so removing it would delete a directory
    // something else put there. A folder makes the same refusal for a variant
    // whose path is occupied.
    refuse_occupied_directory(target_path, format!("playlist '{relative_path}'")).await?;
    write_generated_file(target_path, &bytes).await?;

    crate::materializer::commit::ensure_managed_path_readonly(target_path)?;
    shared.confirm(relative_path, target_path, &hash).await;

    Ok(PreparedHierarchyEntryResult {
        outcome: EntryOutcome::Materialized,
        managed_files: BTreeMap::from([(relative_path.to_string(), record)]),
    })
}

/// Workspace-root entries that must survive stale hierarchy scans when
/// `hierarchy_root_dir` defaults to the mediapm config directory.
const HIERARCHY_ROOT_RESERVED_NAMES: &[&str] =
    &["mediapm.ncl", "mediapm.conductor.ncl", "mediapm.conductor.generated.ncl", "tool-cache"];

/// Returns true when a hierarchy-root scan entry must not be removed or
/// descended into (hidden paths and workspace config artifacts).
fn is_stale_scan_excluded(name: &str, relative_prefix: &str) -> bool {
    name.starts_with('.')
        || (relative_prefix.is_empty() && HIERARCHY_ROOT_RESERVED_NAMES.contains(&name))
}

/// Returns true when `relative_path` is declared by the flattened hierarchy or
/// materialized as a managed descendant of one declared directory path.
#[must_use]
fn is_protected_hierarchy_path(
    relative_path: &str,
    current_paths: &BTreeSet<String>,
    managed_paths: &BTreeSet<String>,
) -> bool {
    if current_paths.contains(relative_path) || managed_paths.contains(relative_path) {
        return true;
    }

    current_paths.iter().any(|current| is_relative_path_under_prefix(relative_path, current))
        || managed_paths.iter().any(|managed| is_relative_path_under_prefix(relative_path, managed))
}

#[must_use]
fn is_relative_path_under_prefix(relative_path: &str, prefix: &str) -> bool {
    if relative_path.len() <= prefix.len() {
        return false;
    }

    let boundary = relative_path.as_bytes().get(prefix.len());
    relative_path.starts_with(prefix) && matches!(boundary, Some(b'/'))
}

/// Removes filesystem paths that are no longer present in the flattened
/// hierarchy, plus any empty parent directories left behind.
///
/// Returns `(removed_paths, removed_empty_dirs)`.
fn remove_stale_paths(
    hierarchy_root: &Path,
    current_entries: &[ValidatedHierarchyEntry],
    managed_paths: &BTreeSet<String>,
) -> Result<(usize, usize), MediaPmError> {
    let current_paths: BTreeSet<String> =
        current_entries.iter().map(ValidatedHierarchyEntry::relative_path_text).collect();

    let mut removed_paths = 0usize;
    let mut removed_empty_dirs = 0usize;

    // Scan the hierarchy root directory for stale paths.
    if hierarchy_root.exists() {
        remove_stale_recursive(
            hierarchy_root,
            hierarchy_root,
            "",
            &current_paths,
            managed_paths,
            &mut removed_paths,
            &mut removed_empty_dirs,
        )?;
    }

    Ok((removed_paths, removed_empty_dirs))
}

/// Recursively scans for stale paths relative to the current hierarchy.
#[expect(
    clippy::only_used_in_recursion,
    reason = "recursive stale-path scan with a single external entry point"
)]
fn remove_stale_recursive(
    absolute_root: &Path,
    absolute_dir: &Path,
    relative_prefix: &str,
    current_paths: &BTreeSet<String>,
    managed_paths: &BTreeSet<String>,
    removed_paths: &mut usize,
    removed_empty_dirs: &mut usize,
) -> Result<(), MediaPmError> {
    use crate::materializer::commit::remove_path;

    let Ok(mut dir) = std::fs::read_dir(absolute_dir) else {
        return Ok(());
    };

    while let Some(entry) = dir.next().transpose().map_err(|source| MediaPmError::Io {
        operation: "reading directory entry during stale-path scan".to_string(),
        path: absolute_dir.to_path_buf(),
        source,
    })? {
        let name = entry.file_name();
        let name_str = name.to_string_lossy().to_string();
        if is_stale_scan_excluded(&name_str, relative_prefix) {
            continue;
        }
        let relative_path = if relative_prefix.is_empty() {
            name_str.clone()
        } else {
            format!("{relative_prefix}/{name_str}")
        };
        let absolute_path = entry.path();

        if entry
            .file_type()
            .map_err(|source| MediaPmError::Io {
                operation: "reading file type during stale-path scan".to_string(),
                path: absolute_path.clone(),
                source,
            })?
            .is_dir()
        {
            // Recurse into subdirectory.
            remove_stale_recursive(
                absolute_root,
                &absolute_path,
                &relative_path,
                current_paths,
                managed_paths,
                removed_paths,
                removed_empty_dirs,
            )?;

            // After recursion, remove directory if empty and not in current hierarchy.
            if !is_protected_hierarchy_path(&relative_path, current_paths, managed_paths)
                && is_directory_empty(&absolute_path)?
            {
                remove_path(&absolute_path)?;
                *removed_empty_dirs += 1;
            }
        } else if !is_protected_hierarchy_path(&relative_path, current_paths, managed_paths) {
            // Remove stale file.
            remove_path(&absolute_path)?;
            *removed_paths += 1;
        }
    }

    Ok(())
}

/// Returns `true` if a directory is empty or contains only `.DS_Store`.
fn is_directory_empty(path: &Path) -> Result<bool, MediaPmError> {
    let mut dir = std::fs::read_dir(path).map_err(|source| MediaPmError::Io {
        operation: "reading directory to check emptiness".to_string(),
        path: path.to_path_buf(),
        source,
    })?;

    while let Some(entry) = dir.next().transpose().map_err(|source| MediaPmError::Io {
        operation: "reading directory entry during emptiness check".to_string(),
        path: path.to_path_buf(),
        source,
    })? {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str != ".DS_Store" {
            return Ok(false);
        }
    }

    Ok(true)
}

/// Checks if a byte slice is a ZIP archive (local file header or EOCD signature).
fn is_zip_content(data: &[u8]) -> bool {
    data.len() >= 2 && data[0] == 0x50 && data[1] == 0x4B
}

/// yt-dlp sandbox disambiguation marker in captured filenames (must not appear in hierarchy).
const YT_DLP_MEDIAPM_SANDBOX_MARKER: &str = "__mediapm__";

/// Strips yt-dlp sandbox `downloads/` prefix from one ZIP member path.
fn strip_yt_dlp_sandbox_downloads_prefix(path: &Path) -> PathBuf {
    let normalized = path.to_string_lossy().replace('\\', "/");
    let stripped = normalized.strip_prefix("downloads/").unwrap_or(normalized.as_ref());
    PathBuf::from(stripped)
}

/// Strips yt-dlp sandbox `__mediapm__` disambiguation marker from one path component.
#[must_use]
fn strip_yt_dlp_mediapm_marker_from_path_component(name: &str) -> String {
    name.replace(YT_DLP_MEDIAPM_SANDBOX_MARKER, "")
}

/// Rewrites the content of a `.desktop` link file produced by yt-dlp.
///
/// yt-dlp's output template embeds the `downloads/` prefix and `__mediapm__`
/// marker in the `Name=` field, and escapes spaces as `\s`. This helper
/// strips both artifacts and unescapes spaces so the displayed name is clean.
#[must_use]
fn rewrite_desktop_link_content(content: &str) -> String {
    content
        .lines()
        .map(|line| {
            if let Some(rest) = line.strip_prefix("Name=") {
                let cleaned = rest
                    .trim_start_matches("downloads/")
                    .replace(YT_DLP_MEDIAPM_SANDBOX_MARKER, "")
                    .replace("\\s", " ");
                format!("Name={cleaned}")
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Normalizes one yt-dlp ZIP member path for hierarchy materialization.
#[must_use]
fn normalize_yt_dlp_sandbox_zip_member_path(path: &Path) -> PathBuf {
    let without_downloads = strip_yt_dlp_sandbox_downloads_prefix(path);
    let normalized = without_downloads.to_string_lossy().replace('\\', "/");
    if normalized.is_empty() {
        return PathBuf::new();
    }
    let stripped = normalized
        .split('/')
        .map(strip_yt_dlp_mediapm_marker_from_path_component)
        .collect::<Vec<_>>()
        .join("/");
    PathBuf::from(stripped)
}

impl SyncSharedState {
    /// Records notices the write path produced for one entry.
    ///
    /// A poisoned mutex means an entry worker panicked while it held the lock.
    /// The notices already collected stay readable through
    /// [`std::sync::PoisonError::into_inner`], and the join loop turns such a
    /// panic into a run error anyway, so discarding them here would lose
    /// information without protecting anything.
    fn record_notices(&self, notices: Vec<String>) {
        if notices.is_empty() {
            return;
        }
        let mut sink = self.notices.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        sink.extend(notices);
    }

    /// Takes every notice recorded so far, leaving the sink empty.
    ///
    /// Recovery from a poisoned lock matches [`Self::record_notices`].
    fn drain_notices(&self) -> Vec<String> {
        std::mem::take(&mut *self.notices.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    /// Records why an arm of the run left a path unwritten.
    ///
    /// The warning keeps the existing tracing output. The notice puts the same
    /// text in `MaterializeReport.notices`, so the summary can name the media,
    /// variant and cause instead of only counting the missing path.
    fn missing_reason(&self, message: impl Into<String>) {
        let message = message.into();
        warn!("{message}");
        self.record_notices(vec![message]);
    }

    /// Whether `target_path` still holds what `hash` names, closely enough
    /// that writing it again would reproduce the file the run already has.
    ///
    /// A recorded hash answers "what did an earlier run put here". It says
    /// nothing about what the file holds now, and a managed library is a
    /// directory something else can write into. A user editing a file in place,
    /// a tool writing through the library, and a restore from backup all leave
    /// the record untouched while the bytes change, so the record has to name
    /// this hash and the file's own content has to be established separately.
    ///
    /// How the content gets established depends on the relationship between
    /// the output and the CAS object, because two of the four methods leave a
    /// relationship that answers the question outright.
    ///
    /// - A hardlink and the object are one inode. Comparing device and inode
    ///   is the whole check: two stat calls, no bytes read, and nothing that
    ///   can be wrong about what the output holds.
    /// - A symlink names the object's path. Reading the link and comparing it
    ///   to that path is the whole check: one syscall, no bytes read. A link
    ///   naming anywhere else is wrong whatever it resolves to, because a
    ///   managed output is materialized from the store.
    /// - A reflink and a copy are separate inodes by construction, and the
    ///   blocks a reflink shares say nothing about the bytes in the file. The
    ///   length decides first, and a matching length is followed by hashing
    ///   the target, so an edit that kept the number of bytes is caught at
    ///   the cost of reading the outputs this run declined to write.
    ///
    /// The check reads which relationship is present rather than being told
    /// which method ran, because no record of that survives to the next run:
    /// the write path tries the four methods in order and falls back whenever
    /// one fails, and nothing persisted says which one succeeded. Probing for
    /// the relationship reports what is on disk whichever method put it there.
    ///
    /// # What each branch assumes
    ///
    /// Both link branches assume the store is intact, and detecting a store
    /// that is not is the store's job. A hardlink's content is the object's
    /// content by construction, so an edit written through the library path
    /// edits the object with it. That is a corrupted store rather than a stale
    /// library, and rehashing the object here would answer a question this
    /// layer has no standing to answer.
    ///
    /// A path no record names, a path that is not a regular file, and a CAS
    /// that cannot answer for the hash all decline the skip. Declining costs a
    /// rewrite that reproduces the file the target should have held.
    ///
    /// This asks the store for the object's length, so it is the wrong question
    /// for a variant bound to a ZIP member: the target holds the extracted
    /// member, not the archive. Those variants go through
    /// [`Self::target_already_holds_with_len`] with the member's own hash and
    /// length.
    async fn target_already_holds(
        &self,
        relative_path: &str,
        hash: &Hash,
        target_path: &Path,
    ) -> bool {
        let Ok(expected) = self.cas.stat(*hash).await else {
            // A CAS that cannot answer for this hash holds nothing this run
            // could write either, so declining the skip costs one failed
            // write and reports the cause with the path it failed on.
            return false;
        };
        self.target_already_holds_with_len(relative_path, hash, target_path, expected.len).await
    }

    /// Whether `relative_path` is recorded as, and still holds, `hash` over
    /// `expected_len` bytes.
    ///
    /// The length is the caller's because not every managed file is a store
    /// object: a variant bound to a ZIP member writes bytes derived from the
    /// archive, so `cas.stat` cannot answer for it, and the caller that
    /// extracted the member is the only one holding its length.
    async fn target_already_holds_with_len(
        &self,
        relative_path: &str,
        hash: &Hash,
        target_path: &Path,
        expected_len: u64,
    ) -> bool {
        self.record_matches(relative_path, hash)
            && self.output_holds(relative_path, target_path, hash, expected_len).await
    }

    /// Whether `state.managed_files` records `hash` under `relative_path`.
    ///
    /// Cheap, and it is the only statement about a target that survives
    /// between runs, so every check consults it before it reads a byte. An
    /// entry that records nothing for a file has no such statement to consult
    /// and skips this step, which is what an absent `ExpectedOutput::record`
    /// says.
    fn record_matches(&self, relative_path: &str, hash: &Hash) -> bool {
        self.recorded_hashes.get(relative_path) == Some(&hash.to_string())
    }

    /// Whether the file at `target_path` holds `hash` over `expected_len`
    /// bytes.
    ///
    /// The file-level half of what [`Self::target_already_holds`] documents,
    /// shared with the arms that resolve their content from the document rather
    /// than from a single store object. A folder member and a playlist body are
    /// both written from resolved bytes and so share no inode with any object,
    /// which puts both on the content branch.
    async fn output_holds(
        &self,
        relative_path: &str,
        target_path: &Path,
        hash: &Hash,
        expected_len: u64,
    ) -> bool {
        // A blob the store holds as a WAL entry or as a delta is not a file on
        // disk, so no link can point at it and the content branch answers on
        // its own.
        if let Some(object_path) =
            self.cas.object_path_for_hash(*hash).filter(|path| path.is_file())
        {
            match file_ops::output_relationship(target_path, &object_path).await {
                file_ops::OutputRelationship::Linked => {
                    // The output is the object for the expected hash - one
                    // inode, or a symlink naming it - which is a per-path
                    // proof of these bytes standing at this path (R-28-04).
                    // The run verified it, so the record reaches the file the
                    // flush publishes: without it, a hardlink entry (the
                    // demo's dominant path) loses its record on every re-run
                    // that confirms any other path. A target whose metadata
                    // cannot be read answers true without a record, exactly
                    // as the write path declines to stamp what it cannot read.
                    if let Ok(metadata) = tokio::fs::metadata(target_path).await {
                        let mtime_nanos = outputs::mtime_nanos(&metadata);
                        self.outputs.confirm(relative_path, hash, metadata.len(), mtime_nanos);
                    }
                    return true;
                }
                // A mislink proves the output does NOT hold the object, so
                // there is nothing to record: this run rewrites it.
                file_ops::OutputRelationship::Mislinked => return false,
                file_ops::OutputRelationship::Separate => {}
            }
        }
        self.separate_output_holds(relative_path, target_path, hash, expected_len).await
    }

    /// Whether the bytes at `target_path` are `hash` over `expected_len` bytes,
    /// asking a record an earlier run left before reading anything.
    ///
    /// This is the branch a reflink and a copy land in, and the branch every
    /// output an arm resolved from the document lands in, since a folder member
    /// and a playlist body share no inode with any object. It is the only
    /// branch that can consult a record at all. A hardlink and a symlink answer
    /// from the relationship above, and they have to: a hardlink rewrite
    /// relinks the same inode with the same bytes and the same modification
    /// time, so a modification time cannot tell one from a no-op and a stamp
    /// read there would be decoration. The linked arm still *records* its
    /// proof for the file's truthfulness (the run verified those bytes at that
    /// path), it just never decides from it.
    ///
    /// The length decides before anything else, because one stat settles the
    /// common case of a file something else replaced, and only a file that
    /// survives it reaches the record.
    ///
    /// A miss reads the target and, when the bytes hash to `hash`, confirms a
    /// fresh record from that same read. A hit re-confirms the record it
    /// matched, so the proof this run just made reaches the file the flush
    /// publishes. Confirming a miss rather than only a hit is what keeps a
    /// library restored from a backup, or written by a build without this
    /// cache, from paying for two consecutive runs.
    async fn separate_output_holds(
        &self,
        relative_path: &str,
        target_path: &Path,
        hash: &Hash,
        expected_len: u64,
    ) -> bool {
        // Metadata follows symlinks, so a link whose target is gone reads as
        // absent and gets rewritten instead of standing in for the file it
        // once named.
        let Ok(metadata) = tokio::fs::metadata(target_path).await else {
            return false;
        };
        if !metadata.is_file() || metadata.len() != expected_len {
            return false;
        }
        let mtime_nanos = outputs::mtime_nanos(&metadata);
        if self.outputs.is_current(relative_path, hash, expected_len, mtime_nanos) {
            // The run just proved the record still describes the file, so the
            // proof is recorded like any other confirmation. Re-confirming
            // with the same numbers `is_current` matched keeps the published
            // record identical to the one the hit answered from, and it is
            // what stops a mixed run (one path rewritten, the rest standing
            // still) from dropping the standing-still paths at the flush.
            self.outputs.confirm(relative_path, hash, expected_len, mtime_nanos);
            return true;
        }
        if !file_ops::file_content_matches_hash(target_path, hash).await {
            return false;
        }
        self.confirm(relative_path, target_path, hash).await;
        true
    }

    /// Record that `target_path` was just written from, or just read as, the
    /// bytes `hash` names.
    ///
    /// The write path knows what the file holds without reading it, which is
    /// what makes a stamp here sound rather than a guess. The modification time
    /// is read here, after the write landed and after the read-only bit was
    /// set, because that is the time the next run will stat; setting the
    /// permission moves the change time and not the modification time, so the
    /// two orders give the same number.
    ///
    /// A file whose metadata cannot be read is not stamped. The alternative, a
    /// stamp comparing equal against anything, would turn a filesystem that
    /// reports no modification time into a library that is never checked again.
    async fn confirm(&self, relative_path: &str, target_path: &Path, hash: &Hash) {
        let Ok(metadata) = tokio::fs::metadata(target_path).await else {
            return;
        };
        let mtime_nanos = outputs::mtime_nanos(&metadata);
        self.outputs.confirm(relative_path, hash, metadata.len(), mtime_nanos);
    }

    /// Record that `target_path` was just written from `zip_member` of the pack
    /// `pack_hash` names, or from `hash` directly when `zip_member` is `None`.
    ///
    /// The provenance is what a later run needs to decide the target without
    /// inflating the pack, so it is recorded here rather than left to a caller.
    /// Metadata is read after the write landed, for the reason
    /// [`Self::confirm`] gives.
    async fn confirm_zip_member(
        &self,
        relative_path: &str,
        target_path: &Path,
        hash: &Hash,
        pack_hash: &Hash,
        zip_member: Option<&str>,
    ) {
        let Ok(metadata) = tokio::fs::metadata(target_path).await else {
            return;
        };
        let mtime_nanos = outputs::mtime_nanos(&metadata);
        match zip_member {
            Some(zip_member) => self.outputs.confirm_zip_member(
                relative_path,
                hash,
                metadata.len(),
                mtime_nanos,
                &format!("{pack_hash}:{zip_member}"),
            ),
            None => self.outputs.confirm(relative_path, hash, metadata.len(), mtime_nanos),
        }
    }

    /// Whether every file an entry resolves to is already on disk holding what
    /// this run resolved.
    ///
    /// "Every" is the whole of `outputs`, which the caller derived from the
    /// document rather than from a directory listing, and every one of them has
    /// to answer `true`. A check that looked at the outputs it could and
    /// declined the entry on those would pass a folder holding a drifted
    /// member, which is the error `31c9ee5e` removed one level up. An entry
    /// that produced nothing at all is not here to be checked, so the caller
    /// keeps it out of the skipped counter on its own flag.
    ///
    /// # What this does not establish
    ///
    /// It says nothing about files in the directory that `outputs` does not
    /// name. Nothing mediapm writes sits beside an entry's output without
    /// being one of its outputs, and where the stale scan protects every path
    /// under a declared folder path, a file a user or another tool put there
    /// survives. Counting one as drift would make such an entry rewrite for
    /// ever, since neither arm nor the stale scan removes it.
    async fn every_output_holds(&self, outputs: &[ExpectedOutput]) -> bool {
        // An empty set is an entry nothing resolved to rather than an entry
        // with nothing in it, and the caller keeps such an entry out of the
        // skipped counter on its own flag.
        if outputs.is_empty() {
            return false;
        }
        for output in outputs {
            if output.record.is_some() && !self.record_matches(&output.relative, &output.hash) {
                return false;
            }
            if !self.output_holds(&output.relative, &output.target, &output.hash, output.len).await
            {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests_common;
#[cfg(test)]
mod tests_content_outputs;
#[cfg(test)]
mod tests_entry_row_total;
#[cfg(test)]
mod tests_entry_rows;
#[cfg(test)]
mod tests_folder_members;
#[cfg(test)]
mod tests_link_strategy;
#[cfg(test)]
mod tests_lost_objects;
#[cfg(test)]
mod tests_materialization_severity;
#[cfg(test)]
mod tests_overall_row_finish;
#[cfg(test)]
mod tests_path_validation;
#[cfg(test)]
mod tests_phase_deadline;
#[cfg(test)]
mod tests_phase_sequence;
#[cfg(test)]
mod tests_playlist_members;
#[cfg(test)]
mod tests_progress_ops;
#[cfg(test)]
mod tests_reserved_names;
#[cfg(test)]
mod tests_unchanged_targets;
#[cfg(test)]
mod tests_verification;
#[cfg(test)]
mod tests_worker_drain;
#[cfg(test)]
mod tests_yt_dlp_sandbox_paths;
#[cfg(test)]
mod tests_zip_members;

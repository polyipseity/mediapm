//! Conductor-owned step-output export and retention.
//!
//! A successful workflow run that captured outputs writes them under
//! `outputs/<unix_ms>/` in the conductor directory: readable text files for
//! small UTF-8 payloads plus a `manifest.json` naming every captured output
//! (binary and oversized payloads stay in the CAS and appear by hash only).
//! Every run also prunes run directories older than the configured retention,
//! so the directory is bounded without a separate maintenance command.
//!
//! Nothing here fails a workflow. A write or prune problem becomes a warning
//! on the run summary, and one output that cannot be written does not stop the
//! rest: the manifest stays valid and records the failed row without a file.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use mediapm_cas::{CasApi, Hash};
use serde::{Deserialize, Serialize};

use crate::api::RunSummary;
use crate::config::StepOutputPolicy;
use crate::error::ConductorError;
use crate::state::ConductorState;

/// Subdirectory of the conductor directory that holds run output folders.
pub(crate) const STEP_OUTPUTS_DIR_NAME: &str = "outputs";

/// Root directory holding every run output folder when the runtime states
/// none: `<conductor_dir>/outputs`.
///
/// The single derivation of the omitted default, shared by the facade
/// accessor callers announce it with. It creates nothing;
/// [`prepare_step_outputs_run`] allocates a run folder under the resolved
/// root.
pub(crate) fn step_outputs_root(conductor_dir: &Path) -> PathBuf {
    conductor_dir.join(STEP_OUTPUTS_DIR_NAME)
}

/// Resolves the step-outputs root a runtime setting selects.
///
/// An empty setting is the omitted sentinel and keeps `default_root`. An
/// absolute setting is kept, and a relative one resolves against
/// `config_dir`, the directory holding the outermost config document.
#[must_use]
pub fn resolve_step_outputs_root(
    stated: &Path,
    config_dir: &Path,
    default_root: PathBuf,
) -> PathBuf {
    if stated.as_os_str().is_empty() {
        default_root
    } else if stated.is_absolute() {
        stated.to_path_buf()
    } else {
        config_dir.join(stated)
    }
}

/// Renders the line announcing the run directory step outputs go to.
///
/// The conductor allocates the directory before a workflow runs, so both the
/// conductor CLI and the mediapm sync can name the exact folder up front. The
/// shared wording keeps the two binaries from drifting; the caller adds the
/// `→` note marker through [`mediapm_utils::report::format_note_line`].
#[must_use]
pub fn step_outputs_line(run_dir: &Path) -> String {
    format!("step outputs: {}", run_dir.display())
}

/// Renders a step-output allocation failure as the run summary's warning.
///
/// Shared by the run's own allocation failure and by a caller-supplied
/// [`StepOutputsRequest::Failed`](crate::StepOutputsRequest::Failed) message,
/// so both reach the summary, or the caller's error path, in one wording.
#[must_use]
pub fn step_outputs_warning(message: impl std::fmt::Display) -> String {
    format!("step outputs: {message}")
}

/// A run output directory allocated before its workflow runs.
///
/// The conductor owns both the millisecond name and the directory creation, so
/// two runs, even in one millisecond, never share a folder and a caller never
/// invents a path. [`Self::dir`] is the directory the export fills; allocation
/// already placed a valid `manifest.json` there, so the directory is never
/// empty even when the run materializes nothing.
#[derive(Debug, PartialEq, Eq)]
pub struct PreparedStepOutputsRun {
    /// The created `<outputs root>/<unix_ms>` directory.
    dir: PathBuf,
    /// Allocation clock in Unix milliseconds, used for retention.
    now_ms: u64,
    /// Relative `$schema` ref written into the run manifest.
    manifest_schema_ref: Option<String>,
}

impl PreparedStepOutputsRun {
    /// The created run directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Relative `$schema` ref used by this run's manifest.
    #[must_use]
    pub(crate) fn manifest_schema_ref(&self) -> Option<&str> {
        self.manifest_schema_ref.as_deref()
    }
}

/// Allocates this run's output directory under `outputs_root` and writes its
/// initial manifest.
///
/// Creates `<outputs_root>/<unix_ms>`, stepping the millisecond forward while
/// a candidate is taken, so two allocations in one millisecond cannot
/// collide. The initial `manifest.json` is written before the workflow starts,
/// so every allocated run directory is never empty and "nothing materialized"
/// is distinguishable from a missing manifest. When a schema file is supplied,
/// the manifest carries a `$schema` reference relative to the manifest file.
pub(crate) fn prepare_step_outputs_run(
    outputs_root: &Path,
    manifest_schema_file: Option<&Path>,
) -> Result<PreparedStepOutputsRun, ConductorError> {
    let now_ms = unix_now_ms();
    let dir = create_unique_run_dir(outputs_root, now_ms)?;
    let manifest_schema_ref = manifest_schema_file.map(|schema_file| {
        mediapm_utils::path::relative_json_ref(&dir.join(STEP_OUTPUT_MANIFEST_FILE), schema_file)
    });
    let manifest = StepOutputManifest {
        schema: manifest_schema_ref.clone(),
        version: STEP_OUTPUT_MANIFEST_VERSION,
        outputs: Vec::new(),
    };
    if let Err(error) = write_manifest_file(&dir, &manifest) {
        if let Err(cleanup) = std::fs::remove_dir_all(&dir) {
            tracing::warn!(
                "step outputs: removing incomplete '{}' after manifest write failure failed: {cleanup}",
                dir.display()
            );
        }
        return Err(match error {
            StepOutputError::Io { operation, path, source } => {
                ConductorError::io(operation, path, source)
            }
            StepOutputError::Cas { hash, source } => ConductorError::Internal(format!(
                "unexpected CAS error writing manifest {hash}: {source}"
            )),
        });
    }
    Ok(PreparedStepOutputsRun { dir, now_ms, manifest_schema_ref })
}

/// How many millisecond names a colliding run directory may try before giving up.
const MAX_RUN_DIR_COLLISION_STEPS: u64 = 10_000;

/// Largest captured output copied into a run directory, in bytes.
///
/// The directory is for reading what a step said, not for duplicating its
/// artifacts: a larger payload stays in the CAS and the manifest names it by
/// hash. The cap also bounds what the export reads into memory.
const STEP_OUTPUT_TEXT_LIMIT_BYTES: u64 = 1024 * 1024;

/// File name of the manifest that indexes one run directory.
const STEP_OUTPUT_MANIFEST_FILE: &str = "manifest.json";

/// Path to the exported step-output manifest schema (v1) inside a conductor
/// schema directory.
#[must_use]
pub(crate) fn step_output_manifest_schema_file(schema_dir: &Path) -> PathBuf {
    schema_dir.join("step-output-manifest").join("v1.schema.json")
}

/// JSON Schema for the step-output run manifest (v1).
#[must_use]
pub(crate) fn step_output_manifest_json_schema_value() -> serde_json::Value {
    let mut schema = serde_json::to_value(schemars::schema_for!(StepOutputManifest))
        .expect("step output manifest schema serializes");
    if let Some(obj) = schema.as_object_mut() {
        obj.insert(
            "$schema".to_owned(),
            serde_json::Value::String("https://json-schema.org/draft/2020-12/schema".to_owned()),
        );
    }
    schema
}

/// Shape version of the step-output manifest.
const STEP_OUTPUT_MANIFEST_VERSION: u32 = 1;

/// Windows device names that cannot name a file or directory component.
const WINDOWS_RESERVED_COMPONENT_NAMES: [&str; 22] = [
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

/// What one export attempt produced.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct StepOutputOutcome {
    /// Run directory prepared for this run, when one was.
    pub(crate) dir: Option<PathBuf>,
    /// Non-fatal problems, already phrased for the run summary.
    pub(crate) warnings: Vec<String>,
}

/// One captured output to export, named by the step that produced it.
struct CapturedStepOutput {
    /// Managed workflow the step belongs to.
    workflow: String,
    /// Step id inside that workflow.
    step: String,
    /// Output name the step declared.
    name: String,
    /// Capture selector token (for example `stdout` or `file:output/report.json`).
    capture: String,
    /// CAS content hash, or `None` when an allowed-empty capture matched nothing.
    hash: Option<Hash>,
    /// Whether the bytes are retained as a saved fact.
    saved: bool,
}

/// What makes one manifest row the record of one captured output.
///
/// Excludes the exported file path: a row is written even when the payload
/// could not be exported, and the identity is about what was captured, not
/// where a copy landed.
type RecordedOutput = (String, String, String, String, Option<String>, bool);

impl CapturedStepOutput {
    /// This output's [`RecordedOutput`] identity, spelled as the manifest.
    fn identity(&self) -> RecordedOutput {
        (
            self.workflow.clone(),
            self.step.clone(),
            self.name.clone(),
            self.capture.clone(),
            self.hash.map(|hash| hash.to_string()),
            self.saved,
        )
    }
}

/// One manifest row: what was captured, where it came from, and where it landed.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
struct StepOutputManifestEntry {
    /// Managed workflow the step belongs to.
    workflow: String,
    /// Step id inside that workflow.
    step: String,
    /// Output name the step declared.
    name: String,
    /// Capture selector token.
    capture: String,
    /// CAS content hash in its canonical `blake3:<hex>` spelling, or `null`.
    cas_hash: Option<String>,
    /// Whether the bytes are retained as a saved fact.
    saved: bool,
    /// Exported file relative to the run directory, or `null` when only the
    /// hash is available (binary or oversized payload, or a failed write).
    file: Option<String>,
}

impl StepOutputManifestEntry {
    /// This row's [`RecordedOutput`] identity.
    fn identity(self) -> RecordedOutput {
        (self.workflow, self.step, self.name, self.capture, self.cas_hash, self.saved)
    }
}

/// The manifest written into every run directory.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(
    title = "mediapm conductor step output manifest v1",
    description = "Conductor step-output run manifest (version 1). Generated schema; this file is machine-managed."
)]
pub(crate) struct StepOutputManifest {
    /// JSON Schema reference (relative path). Accepted and emitted by conductor.
    #[serde(default, rename = "$schema", skip_serializing_if = "Option::is_none")]
    #[schemars(rename = "$schema")]
    schema: Option<String>,
    /// Shape version of this manifest.
    version: u32,
    /// Every captured output the run exported, sorted by workflow, step, name.
    outputs: Vec<StepOutputManifestEntry>,
}

/// Why writing one output or the manifest stopped.
#[derive(Debug)]
enum StepOutputError {
    /// A filesystem operation failed.
    Io {
        /// What was being done.
        operation: &'static str,
        /// The path involved.
        path: PathBuf,
        /// The underlying error.
        source: std::io::Error,
    },
    /// A captured output could not be read back from the CAS.
    Cas {
        /// Content hash that was read.
        hash: Hash,
        /// The underlying CAS error.
        source: mediapm_cas::CasError,
    },
}

impl std::fmt::Display for StepOutputError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io { operation, path, source } => {
                write!(f, "{operation} at '{}': {source}", path.display())
            }
            Self::Cas { hash, source } => write!(f, "read captured output {hash}: {source}"),
        }
    }
}

/// The current time in Unix milliseconds.
#[expect(
    clippy::cast_possible_truncation,
    reason = "milliseconds since 1970 fit in u64 for any representable system time"
)]
pub(crate) fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

/// What the finished workflow run leaves the step-output export.
///
/// The three are exclusive, and [`Self::AllCached`] is a candidate rather than
/// a final verdict: [`export_step_outputs`] narrows it to a write when the
/// newest run directory does not record every captured output. Every outcome
/// prunes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExportWork {
    /// At least one step executed, so captured outputs may be new.
    Executed,
    /// Every step was served from the cache.
    ///
    /// The newest run directory usually already records their captured
    /// outputs, so rewriting them would repeat byte-identical work. It may not:
    /// the previous run had `save = false`, its export failed, or retention
    /// pruned the folder. Those runs export, because a live output with no
    /// recorded row is exactly what the directory exists to prevent.
    AllCached,
    /// Steps failed or were blocked, so the run's outputs are incomplete.
    FailedOrBlocked,
}

impl ExportWork {
    /// Classifies a finished run: a failed or blocked run first (its outputs
    /// are incomplete), then a run that executed nothing.
    pub(crate) fn of_run(summary: &RunSummary) -> Self {
        if summary.failed_steps + summary.blocked_steps > 0 {
            Self::FailedOrBlocked
        } else if summary.executed_steps == 0 {
            // Every step was cached; whether their outputs are already
            // recorded is answered against the newest run directory.
            Self::AllCached
        } else {
            Self::Executed
        }
    }
}

/// Narrows an [`ExportWork::AllCached`] verdict against what the newest run
/// directory records.
///
/// A cached run captured nothing new, so it writes nothing only when the
/// newest directory's manifest holds every captured output. Otherwise it
/// exports: no directory (a first run with `save = false`, a failed export, or
/// retention expiry) leaves the captured outputs unrecorded, and writing them
/// once is cheaper than losing the record. A manifest that exists but cannot be
/// read is a warning, not a failure; the export that follows repairs it.
fn resolve_export_work(
    work: ExportWork,
    policy: StepOutputPolicy,
    outputs_root: &Path,
    captured: &[CapturedStepOutput],
    exclude_dir: Option<&Path>,
    warnings: &mut Vec<String>,
) -> ExportWork {
    if work != ExportWork::AllCached || !*policy.enabled.value() || captured.is_empty() {
        return work;
    }
    match newest_recorded_outputs(outputs_root, exclude_dir, warnings) {
        Some(recorded) if captured.iter().all(|output| recorded.contains(&output.identity())) => {
            ExportWork::AllCached
        }
        _ => ExportWork::Executed,
    }
}

/// Every output the newest run directory with a manifest records.
///
/// Empty run directories are ordinary: the conductor prepares one before every
/// run, and an all-cached or failed run leaves it empty, so a directory without
/// a manifest is skipped rather than read as "nothing recorded yet". The
/// current run directory is excluded so a pre-written empty manifest cannot
/// make the run treat itself as already recorded. Returns `None` when no
/// readable manifest exists, which the caller treats as "nothing recorded". Any
/// other read or parse failure is a warning.
fn newest_recorded_outputs(
    outputs_root: &Path,
    exclude_dir: Option<&Path>,
    warnings: &mut Vec<String>,
) -> Option<BTreeSet<RecordedOutput>> {
    let entries = match std::fs::read_dir(outputs_root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => {
            warnings.push(format!(
                "step outputs: reading '{}' for the cached-run check failed: {error}",
                outputs_root.display()
            ));
            return None;
        }
    };
    let mut directories = Vec::new();
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                warnings.push(format!(
                    "step outputs: reading an entry of '{}' for the cached-run check failed: {error}",
                    outputs_root.display()
                ));
                continue;
            }
        };
        let path = entry.path();
        if exclude_dir == Some(path.as_path()) {
            continue;
        }
        if !matches!(entry.file_type(), Ok(kind) if kind.is_dir()) {
            continue;
        }
        let Some(stamp) = entry.file_name().to_str().and_then(|name| name.parse::<u64>().ok())
        else {
            continue;
        };
        directories.push((stamp, path));
    }
    // Newest first: the first directory carrying a manifest is the newest run
    // record, and the empty prepared directories above it say nothing.
    directories.sort_by_key(|(stamp, _)| std::cmp::Reverse(*stamp));
    for (_, directory) in directories {
        let manifest_path = directory.join(STEP_OUTPUT_MANIFEST_FILE);
        let bytes = match std::fs::read(&manifest_path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                warnings.push(format!(
                    "step outputs: reading '{}' for the cached-run check failed: {error}",
                    manifest_path.display()
                ));
                return None;
            }
        };
        let manifest: StepOutputManifest = match serde_json::from_slice(&bytes) {
            Ok(manifest) => manifest,
            Err(error) => {
                warnings.push(format!(
                    "step outputs: '{}' is not a readable manifest, exporting again: {error}",
                    manifest_path.display()
                ));
                return None;
            }
        };
        if manifest.version != STEP_OUTPUT_MANIFEST_VERSION {
            warnings.push(format!(
                "step outputs: '{}' has manifest version {}, expected {}; exporting again",
                manifest_path.display(),
                manifest.version,
                STEP_OUTPUT_MANIFEST_VERSION
            ));
            return None;
        }
        return Some(manifest.outputs.into_iter().map(StepOutputManifestEntry::identity).collect());
    }
    None
}

/// Writes this run's captured outputs and prunes expired run directories.
///
/// `outputs_root` is `<conductor_dir>/outputs`. [`ExportWork`] says what the
/// run leaves to export: an executing run writes into the prepared run
/// directory, a cached run writes only when the newest recorded manifest does
/// not already record its captured outputs, and every outcome prunes. `run` is
/// the directory [`prepare_step_outputs_run`] allocated; `None` is an
/// allocation that failed before the run, which still prunes but writes
/// nothing.
pub(crate) async fn export_step_outputs<Cas: CasApi + ?Sized>(
    cas: &Cas,
    outputs_root: &Path,
    state: &ConductorState,
    workflow_names: &[String],
    work: ExportWork,
    policy: StepOutputPolicy,
    run: Option<&PreparedStepOutputsRun>,
) -> StepOutputOutcome {
    let mut outcome =
        StepOutputOutcome { dir: run.map(|run| run.dir.clone()), warnings: Vec::new() };
    let captured = collect_captured_outputs(state, workflow_names);
    let work = resolve_export_work(
        work,
        policy.clone(),
        outputs_root,
        &captured,
        run.map(|run| run.dir.as_path()),
        &mut outcome.warnings,
    );

    if work == ExportWork::Executed
        && *policy.enabled.value()
        && !captured.is_empty()
        && let Some(run) = run
        && let Err(error) = write_run_outputs(
            cas,
            &run.dir,
            &captured,
            run.manifest_schema_ref(),
            &mut outcome.warnings,
        )
        .await
    {
        // A directory is only useful with its manifest, so a failed manifest
        // write removes it and the summary reports no run dir.
        outcome.dir = None;
        outcome
            .warnings
            .push(format!("step outputs: writing '{}' failed: {error}", run.dir.display()));
    }

    if let Some(retention_seconds) = *policy.retention_seconds.value() {
        prune_run_dirs(
            outputs_root,
            // The prepared directory carries the allocation clock; the
            // fallback only times retention when nothing was allocated.
            run.map_or_else(unix_now_ms, |run| run.now_ms),
            retention_seconds,
            run.map(|run| run.dir.as_path()),
            &mut outcome.warnings,
        );
    }

    outcome
}

/// Collects the captured outputs of every step in `workflow_names`.
///
/// Reads the conductor state's step pointers, so a cached step contributes the
/// outputs its instance recorded and a step with no instance contributes
/// nothing. Sorted by workflow, step, and output name, which makes the manifest
/// deterministic.
fn collect_captured_outputs(
    state: &ConductorState,
    workflow_names: &[String],
) -> Vec<CapturedStepOutput> {
    let mut collected = Vec::new();
    for workflow in workflow_names {
        let Some(steps) = state.step_instances.get(workflow) else {
            continue;
        };
        for (step, instance_key) in steps {
            let Some(instance) = state.tool_call_instances.get(instance_key) else {
                continue;
            };
            for (name, output) in &instance.outputs {
                collected.push(CapturedStepOutput {
                    workflow: workflow.clone(),
                    step: step.clone(),
                    name: name.clone(),
                    capture: output.capture.clone(),
                    hash: output.hash_nk,
                    saved: output.saved_nk,
                });
            }
        }
    }
    collected.sort_by(|left, right| {
        (&left.workflow, &left.step, &left.name).cmp(&(&right.workflow, &right.step, &right.name))
    });
    collected
}

/// Creates `outputs/<epoch_ms>/`, stepping the millisecond forward on collision.
///
/// A second run in the same millisecond must not share a directory, and the
/// name stays a bare Unix-millisecond number so retention can read it back.
fn create_unique_run_dir(outputs_root: &Path, now_ms: u64) -> Result<PathBuf, ConductorError> {
    std::fs::create_dir_all(outputs_root).map_err(|source| {
        ConductorError::io("create the step-output root", outputs_root, source)
    })?;
    // Collisions are rare and each retry consumes the next millisecond; the
    // bound keeps a pathological filesystem from spinning forever.
    for offset in 0..MAX_RUN_DIR_COLLISION_STEPS {
        let candidate = outputs_root.join(now_ms.saturating_add(offset).to_string());
        match std::fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(source) => {
                return Err(ConductorError::io(
                    "create a step-output run directory",
                    candidate,
                    source,
                ));
            }
        }
    }
    Err(ConductorError::io(
        "create a unique step-output run directory",
        outputs_root,
        std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "every candidate millisecond name is taken",
        ),
    ))
}

/// Writes every captured output into `directory`, then its manifest.
///
/// One output that cannot be read or written records a warning and a manifest
/// row without a file, and the loop continues: a single bad payload must not
/// cost the run the rest of its readable outputs. Only a manifest write
/// failure stops the whole directory.
async fn write_run_outputs<Cas: CasApi + ?Sized>(
    cas: &Cas,
    directory: &Path,
    outputs: &[CapturedStepOutput],
    schema_ref: Option<&str>,
    warnings: &mut Vec<String>,
) -> Result<(), StepOutputError> {
    let mut entries = Vec::with_capacity(outputs.len());
    let mut used_paths = BTreeSet::new();
    for output in outputs {
        let mut file = None;
        if let Some(hash) = output.hash {
            match write_one_output(cas, directory, output, hash, &mut used_paths).await {
                Ok(path) => file = path,
                Err(error) => warnings.push(format!(
                    "step outputs: output '{}/{}/{}' failed: {error}",
                    output.workflow, output.step, output.name
                )),
            }
        }
        entries.push(StepOutputManifestEntry {
            workflow: output.workflow.clone(),
            step: output.step.clone(),
            name: output.name.clone(),
            capture: output.capture.clone(),
            cas_hash: output.hash.map(|hash| hash.to_string()),
            saved: output.saved,
            file,
        });
    }

    let manifest = StepOutputManifest {
        schema: schema_ref.map(str::to_owned),
        version: STEP_OUTPUT_MANIFEST_VERSION,
        outputs: entries,
    };
    if let Err(error) = write_manifest_file(directory, &manifest) {
        // The directory is only useful with its manifest: remove what this run
        // wrote rather than leave an unindexed folder for retention to age out.
        if let Err(cleanup) = std::fs::remove_dir_all(directory) {
            warnings.push(format!(
                "step outputs: removing incomplete '{}' failed: {cleanup}",
                directory.display()
            ));
        }
        return Err(error);
    }
    Ok(())
}

fn write_manifest_file(
    directory: &Path,
    manifest: &StepOutputManifest,
) -> Result<(), StepOutputError> {
    let manifest_path = directory.join(STEP_OUTPUT_MANIFEST_FILE);
    let mut encoded =
        serde_json::to_vec_pretty(manifest).map_err(|source| StepOutputError::Io {
            operation: "encode the step-output manifest",
            path: manifest_path.clone(),
            source: std::io::Error::other(source),
        })?;
    encoded.push(b'\n');
    mediapm_utils::fs::write_bytes_if_changed(&manifest_path, &encoded).map_err(|source| {
        StepOutputError::Io {
            operation: "write the step-output manifest",
            path: manifest_path,
            source,
        }
    })
}

/// Writes one captured output when it is small UTF-8 text.
///
/// Returns the manifest spelling of the written file, or `None` when the
/// payload is binary or over the text limit (the manifest keeps its hash).
async fn write_one_output<Cas: CasApi + ?Sized>(
    cas: &Cas,
    directory: &Path,
    output: &CapturedStepOutput,
    hash: Hash,
    used_paths: &mut BTreeSet<String>,
) -> Result<Option<String>, StepOutputError> {
    let metadata = cas.stat(hash).await.map_err(|source| StepOutputError::Cas { hash, source })?;
    if metadata.len > STEP_OUTPUT_TEXT_LIMIT_BYTES {
        return Ok(None);
    }
    let bytes = cas.get(hash).await.map_err(|source| StepOutputError::Cas { hash, source })?;
    // A payload that is not UTF-8 text is an artifact, not something a reader
    // opens: the manifest keeps its hash.
    let Ok(text) = std::str::from_utf8(&bytes) else {
        return Ok(None);
    };
    let relative = unique_step_output_path(step_output_relative_path(output), used_paths);
    let path = directory.join(&relative);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|source| StepOutputError::Io {
            operation: "create a step-output subdirectory",
            path: parent.to_path_buf(),
            source,
        })?;
    }
    mediapm_utils::fs::write_bytes_if_changed(&path, text.as_bytes()).map_err(|source| {
        StepOutputError::Io { operation: "write a step output", path: path.clone(), source }
    })?;
    Ok(Some(path_to_manifest_name(&relative)))
}

/// Removes numeric run directories older than `retention_seconds`.
///
/// Only directories whose whole name is a Unix-millisecond number are
/// candidates: a user's own file or an unrelated directory under `outputs/` is
/// never deleted. The run just written is kept even if its clock is odd, and a
/// folder stamped in the future is not "old" (the subtraction saturates).
///
/// A missing root is the ordinary state of a first run, but any other failure
/// to read, inspect, or remove an entry is a warning: retention that silently
/// stops working would let the directory grow without bound.
fn prune_run_dirs(
    outputs_root: &Path,
    now_ms: u64,
    retention_seconds: u64,
    current_run: Option<&Path>,
    warnings: &mut Vec<String>,
) {
    let entries = match std::fs::read_dir(outputs_root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            warnings.push(format!(
                "step outputs: reading '{}' for pruning failed: {error}",
                outputs_root.display()
            ));
            return;
        }
    };
    let retention_ms = retention_seconds.saturating_mul(1000);
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                warnings.push(format!(
                    "step outputs: reading an entry of '{}' for pruning failed: {error}",
                    outputs_root.display()
                ));
                continue;
            }
        };
        let path = entry.path();
        if current_run == Some(path.as_path()) {
            continue;
        }
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => {}
            Ok(_) => continue,
            Err(error) => {
                warnings.push(format!(
                    "step outputs: inspecting '{}' for pruning failed: {error}",
                    path.display()
                ));
                continue;
            }
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let Ok(folder_ms) = name.parse::<u64>() else {
            continue;
        };
        if now_ms.saturating_sub(folder_ms) > retention_ms
            && let Err(error) = std::fs::remove_dir_all(&path)
        {
            warnings.push(format!("step outputs: pruning '{}' failed: {error}", path.display()));
        }
    }
}

/// Path of one exported output inside a run directory.
fn step_output_relative_path(output: &CapturedStepOutput) -> PathBuf {
    Path::new(&step_output_component(&output.workflow))
        .join(step_output_component(&output.step))
        .join(format!(
            "{}{}",
            step_output_component(&output.name),
            step_output_extension(&output.capture)
        ))
}

/// Slash-separated manifest spelling of a relative path, host-independent.
fn path_to_manifest_name(relative: &Path) -> String {
    relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// One safe path component for an exported file name.
///
/// Workflow names, step ids, and output names come from documents; keeping
/// only ASCII alphanumerics, `-`, `_`, and `.` makes a name a single component
/// that no separator or `..` can escape. Trailing dots are dropped because
/// Windows does not keep them, and a reserved device name is prefixed with `_`
/// (with or without an extension) because Windows cannot create it. A name
/// that cleans to nothing becomes `_`.
fn step_output_component(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' })
        .collect();
    let cleaned = cleaned.trim_end_matches('.');
    if cleaned.is_empty() {
        return "_".to_string();
    }
    let stem = cleaned.split_once('.').map_or(cleaned, |(stem, _)| stem);
    if WINDOWS_RESERVED_COMPONENT_NAMES.iter().any(|reserved| stem.eq_ignore_ascii_case(reserved)) {
        format!("_{cleaned}")
    } else {
        cleaned.to_string()
    }
}

/// A relative path no earlier output in the same run already used.
///
/// Sanitizing can fold two distinct names onto one file (`a/b` and `a_b`), and
/// a manifest listing two rows with the same `file` would lie about what was
/// written. Case-only differences collide too: `Report.stdout.txt` and
/// `report.stdout.txt` are one file on APFS and NTFS. `used` holds the
/// case-folded keys ([`step_output_collision_key`]) while the returned path
/// keeps its original spelling, and every component is ASCII, so the fold is
/// exact on those filesystems. Outputs arrive sorted, so a numeric suffix in
/// arrival order is deterministic.
fn unique_step_output_path(relative: PathBuf, used: &mut BTreeSet<String>) -> PathBuf {
    if used.insert(step_output_collision_key(&relative)) {
        return relative;
    }
    let parent = relative.parent().map_or_else(PathBuf::new, Path::to_path_buf);
    let name =
        relative.file_name().map_or_else(String::new, |name| name.to_string_lossy().into_owned());
    let (stem, extension) = match name.split_once('.') {
        Some((stem, extension)) => (stem.to_string(), format!(".{extension}")),
        None => (name, String::new()),
    };
    let mut suffix = 2usize;
    loop {
        let candidate = parent.join(format!("{stem}-{suffix}{extension}"));
        if used.insert(step_output_collision_key(&candidate)) {
            return candidate;
        }
        suffix += 1;
    }
}

/// Identity of an exported file for collision detection.
///
/// Case-insensitive filesystems treat names differing only in ASCII case as
/// one file, so the key folds case and joins the components with `/`. The
/// components [`step_output_component`] produces are ASCII, which makes the
/// fold exact on APFS and NTFS; the manifest still records the original
/// spelling of the path that was written.
fn step_output_collision_key(relative: &Path) -> String {
    relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy().to_ascii_lowercase())
        .collect::<Vec<_>>()
        .join("/")
}

/// File-name extension for one capture, so a reader sees what kind of text it is.
fn step_output_extension(capture: &str) -> String {
    match capture {
        "stdout" => ".stdout.txt".to_string(),
        "stderr" => ".stderr.txt".to_string(),
        "process_code" => ".code.txt".to_string(),
        other => match other.strip_prefix("file:") {
            Some(path) => match Path::new(path).extension().and_then(|ext| ext.to_str()) {
                Some(ext) if !ext.is_empty() && ext.chars().all(|c| c.is_ascii_alphanumeric()) => {
                    format!(".{ext}")
                }
                _ => ".out".to_string(),
            },
            None => ".list.txt".to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mediapm_cas::{CasApi, Hash, InMemoryCas};

    use super::*;
    use crate::derived_hash::DerivedHash;
    use crate::state::{CapturedOutput, ConductorState, ToolCallInstance};

    /// A conductor state with one managed workflow whose one step produced
    /// `outputs`.
    fn state_with_outputs(
        workflow: &str,
        step: &str,
        outputs: impl IntoIterator<Item = (&'static str, &'static str, Option<Hash>, bool)>,
    ) -> ConductorState {
        let instance_key = DerivedHash::from(Hash::from_content(workflow.as_bytes()));
        let instance = ToolCallInstance {
            key_version: 1,
            attempted_key_version_nk: 1,
            tool_call_id: "tool".to_string(),
            command_args: Vec::new(),
            env_vars_ck: BTreeMap::new(),
            materialized_inputs: BTreeMap::new(),
            outputs: outputs
                .into_iter()
                .map(|(name, capture, hash, saved)| {
                    (
                        name.to_string(),
                        CapturedOutput {
                            capture: capture.to_string(),
                            hash_nk: hash,
                            saved_nk: saved,
                        },
                    )
                })
                .collect(),
            impure_nk: false,
            invalidated_at_nk: None,
            executed_at_nk: mediapm_utils::Timestamp::default(),
            last_referenced_at_nk: mediapm_utils::Timestamp::default(),
            step_ids_nk: std::collections::BTreeSet::new(),
        };
        let mut state = ConductorState::new_empty();
        state.tool_call_instances.insert(instance_key, instance);
        state
            .step_instances
            .insert(workflow.to_string(), BTreeMap::from([(step.to_string(), instance_key)]));
        state
    }

    fn default_policy() -> StepOutputPolicy {
        StepOutputPolicy::default()
    }

    fn names(workflow: &str) -> Vec<String> {
        vec![workflow.to_string()]
    }

    /// A prepared run directory at a fixed clock, so tests keep deterministic
    /// folder names without driving the wall clock.
    fn prepared(outputs_root: &Path, now_ms: u64) -> PreparedStepOutputsRun {
        let dir = create_unique_run_dir(outputs_root, now_ms).expect("create prepared run dir");
        PreparedStepOutputsRun { dir, now_ms, manifest_schema_ref: None }
    }

    /// The runtime's `paths.step_outputs` selects the root: an omitted value
    /// keeps the derived default, a relative one resolves against the
    /// outermost config directory, and an absolute one is kept.
    #[test]
    fn resolve_step_outputs_root_honors_the_runtime_setting() {
        let config_dir = Path::new("/workspace/config");
        let default_root = PathBuf::from("/workspace/.mediapm/outputs");

        assert_eq!(
            resolve_step_outputs_root(Path::new(""), config_dir, default_root.clone()),
            default_root,
            "an omitted setting keeps the derived root"
        );
        assert_eq!(
            resolve_step_outputs_root(
                Path::new("custom/outputs"),
                config_dir,
                default_root.clone()
            ),
            PathBuf::from("/workspace/config/custom/outputs"),
            "a relative setting resolves against the config directory"
        );
        assert_eq!(
            resolve_step_outputs_root(Path::new("/absolute/outputs"), config_dir, default_root),
            PathBuf::from("/absolute/outputs"),
            "an absolute setting is kept"
        );
    }

    /// The shared wording names the run directory, without the note marker the
    /// CLI formatter adds.
    #[test]
    fn step_outputs_line_names_the_run_directory() {
        assert_eq!(
            step_outputs_line(Path::new("/tmp/mediapm/outputs/1000")),
            "step outputs: /tmp/mediapm/outputs/1000"
        );
    }

    fn manifest(dir: &Path) -> serde_json::Value {
        serde_json::from_slice(
            &std::fs::read(dir.join(STEP_OUTPUT_MANIFEST_FILE)).expect("read manifest"),
        )
        .expect("manifest is JSON")
    }

    /// Text outputs become readable files while a binary payload is only named
    /// by hash, and the manifest lists both.
    #[tokio::test]
    async fn writes_text_and_hashes_the_rest() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let cas = InMemoryCas::new();
        let stdout = cas.put(bytes::Bytes::from_static(b"hello\n")).await.expect("store stdout");
        let media =
            cas.put(bytes::Bytes::from_static(&[0x00, 0x9f, 0x92])).await.expect("store media");
        let state = state_with_outputs(
            "mediapm.media.demo",
            "tag-edit",
            [
                ("stdout", "stdout", Some(stdout), true),
                ("media", "file:out.bin", Some(media), true),
                ("empty", "stdout", None, true),
            ],
        );

        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &state,
            &names("mediapm.media.demo"),
            ExportWork::Executed,
            default_policy(),
            Some(&prepared(&outputs_root, 1_000)),
        )
        .await;

        let dir = outcome.dir.expect("a run with captured outputs reports its directory");
        assert_eq!(dir, outputs_root.join("1000"));
        assert_eq!(outcome.warnings.len(), 0, "{:?}", outcome.warnings);
        let written = dir.join("mediapm.media.demo").join("tag-edit").join("stdout.stdout.txt");
        assert_eq!(std::fs::read_to_string(written).expect("read text"), "hello\n");

        let manifest = manifest(&dir);
        assert_eq!(manifest["version"], 1);
        let rows = manifest["outputs"].as_array().expect("rows");
        assert_eq!(rows.len(), 3);
        let row = |name: &str| rows.iter().find(|row| row["name"] == name).expect("row");
        assert_eq!(row("stdout")["file"], "mediapm.media.demo/tag-edit/stdout.stdout.txt");
        assert_eq!(row("stdout")["capture"], "stdout");
        assert_eq!(row("stdout")["saved"], true);
        assert_eq!(row("stdout")["cas_hash"], stdout.to_string());
        assert_eq!(row("media")["file"], serde_json::Value::Null, "binary stays in the CAS");
        assert_eq!(row("media")["cas_hash"], media.to_string());
        assert_eq!(row("empty")["cas_hash"], serde_json::Value::Null);
    }

    /// Two allocations in one millisecond get distinct numeric directories.
    #[test]
    fn same_millisecond_allocations_do_not_share_a_directory() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");

        let first = create_unique_run_dir(&outputs_root, 42).expect("first allocation");
        let second = create_unique_run_dir(&outputs_root, 42).expect("second allocation");

        assert_eq!(first, outputs_root.join("42"));
        assert_eq!(
            second,
            outputs_root.join("43"),
            "the taken millisecond is bumped, never shared"
        );
    }

    /// Two output names that sanitize onto one file get distinct files.
    #[tokio::test]
    async fn colliding_output_names_get_a_numeric_suffix() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let cas = InMemoryCas::new();
        let first = cas.put(bytes::Bytes::from_static(b"one")).await.expect("store");
        let second = cas.put(bytes::Bytes::from_static(b"two")).await.expect("store");
        let state = state_with_outputs(
            "w",
            "s",
            [("a/b", "stdout", Some(first), true), ("a_b", "stdout", Some(second), true)],
        );

        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &state,
            &names("w"),
            ExportWork::Executed,
            default_policy(),
            Some(&prepared(&outputs_root, 7)),
        )
        .await;

        let dir = outcome.dir.expect("dir");
        let manifest = manifest(&dir);
        let rows = manifest["outputs"].as_array().expect("rows");
        assert_eq!(rows[0]["file"], "w/s/a_b.stdout.txt");
        assert_eq!(rows[1]["file"], "w/s/a_b-2.stdout.txt");
        assert_eq!(std::fs::read_to_string(dir.join("w/s/a_b-2.stdout.txt")).expect("read"), "two");
    }

    /// A failed or blocked run writes no files, but leaves the prepared
    /// directory and still prunes.
    #[tokio::test]
    async fn failed_workflow_writes_no_files_but_prunes() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let stale = outputs_root.join("100");
        std::fs::create_dir_all(&stale).expect("stale dir");
        let cas = InMemoryCas::new();
        let hash = cas.put(bytes::Bytes::from_static(b"x")).await.expect("store");
        let run_state = state_with_outputs("w", "s", [("o", "stdout", Some(hash), true)]);

        let run = prepared(&outputs_root, 10_000);
        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &run_state,
            &names("w"),
            ExportWork::FailedOrBlocked,
            StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(true),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(1)),
            },
            Some(&run),
        )
        .await;

        assert_eq!(
            outcome.dir.as_deref(),
            Some(run.dir()),
            "the prepared directory is reported even though the run wrote no files"
        );
        assert!(!stale.exists(), "pruning still runs on a failed run");
        assert_eq!(
            std::fs::read_dir(run.dir()).expect("run dir").count(),
            0,
            "a failed run writes no files"
        );
    }

    /// `save = false` and an empty capture both write no files.
    #[tokio::test]
    async fn save_false_and_empty_capture_write_no_files() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let cas = InMemoryCas::new();
        let hash = cas.put(bytes::Bytes::from_static(b"x")).await.expect("store");
        let captured_state = state_with_outputs("w", "s", [("o", "stdout", Some(hash), true)]);
        let empty = ConductorState::new_empty();
        let stale = outputs_root.join("100");
        std::fs::create_dir_all(&stale).expect("stale dir");

        let unsaved_run = prepared(&outputs_root, 10_000);
        let unsaved = export_step_outputs(
            &cas,
            &outputs_root,
            &captured_state,
            &names("w"),
            ExportWork::Executed,
            StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(false),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(1)),
            },
            Some(&unsaved_run),
        )
        .await;
        assert_eq!(unsaved.dir.as_deref(), Some(unsaved_run.dir()));
        assert_eq!(std::fs::read_dir(unsaved_run.dir()).expect("run dir").count(), 0);
        assert!(!stale.exists(), "retention prunes even when save is false");

        let empty_run = prepared(&outputs_root, 10_001);
        let nothing = export_step_outputs(
            &cas,
            &outputs_root,
            &empty,
            &names("w"),
            ExportWork::Executed,
            default_policy(),
            Some(&empty_run),
        )
        .await;
        assert_eq!(nothing.dir.as_deref(), Some(empty_run.dir()));
        assert_eq!(std::fs::read_dir(empty_run.dir()).expect("run dir").count(), 0);
    }

    /// A run that executed nothing writes no files when the newest recorded
    /// directory already records its captured outputs, but its prepared
    /// directory exists and retention still prunes.
    #[tokio::test]
    async fn an_all_cached_run_creates_the_prepared_dir_writes_no_files_but_prunes() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let cas = InMemoryCas::new();
        let hash = cas.put(bytes::Bytes::from_static(b"x")).await.expect("store");
        // The state still points at the cached step's captured output.
        let cached_state = state_with_outputs("w", "s", [("o", "stdout", Some(hash), true)]);

        // The previous run wrote the same output, so its manifest is the record.
        let previous_run = prepared(&outputs_root, 100);
        let previous = export_step_outputs(
            &cas,
            &outputs_root,
            &cached_state,
            &names("w"),
            ExportWork::Executed,
            default_policy(),
            Some(&previous_run),
        )
        .await
        .dir
        .expect("the previous run reports its directory");

        let cached_run = prepared(&outputs_root, 10_000);
        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &cached_state,
            &names("w"),
            ExportWork::AllCached,
            default_policy(),
            Some(&cached_run),
        )
        .await;

        assert_eq!(
            outcome.dir.as_deref(),
            Some(cached_run.dir()),
            "the prepared directory is reported even when the run writes no files"
        );
        assert_eq!(
            std::fs::read_dir(cached_run.dir()).expect("run dir").count(),
            0,
            "an all-cached run writes no files into its prepared directory"
        );
        assert_eq!(
            std::fs::read_dir(&outputs_root).expect("root").count(),
            2,
            "the previous run directory stays and the empty prepared one appears"
        );

        export_step_outputs(
            &cas,
            &outputs_root,
            &cached_state,
            &names("w"),
            ExportWork::AllCached,
            StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(true),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(1)),
            },
            Some(&cached_run),
        )
        .await;
        assert!(!previous.exists(), "retention still ages out an expired directory");
        assert!(cached_run.dir().exists(), "retention keeps the run it is exporting");
    }

    /// A cached run exports when the newest directory does not record its
    /// captured outputs: no directory at all, a manifest from another run, or
    /// an unreadable manifest.
    #[tokio::test]
    async fn an_all_cached_run_exports_what_the_newest_directory_does_not_record() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let cas = InMemoryCas::new();
        let hash = cas.put(bytes::Bytes::from_static(b"x")).await.expect("store");
        let cached_state = state_with_outputs("w", "s", [("o", "stdout", Some(hash), true)]);

        // No directory: a previous run with `save = false`, a failed export, or
        // retention expiry leaves the cached output unrecorded.
        let first_run = prepared(&outputs_root, 100);
        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &cached_state,
            &names("w"),
            ExportWork::AllCached,
            default_policy(),
            Some(&first_run),
        )
        .await;
        assert_eq!(
            outcome.dir.as_deref(),
            Some(first_run.dir()),
            "an unrecorded cached output is exported instead of lost"
        );

        // The newest recorded directory records a different output of the same
        // step.
        let other_state = state_with_outputs("w", "s", [("other", "stdout", Some(hash), true)]);
        let other_run = prepared(&outputs_root, 200);
        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &other_state,
            &names("w"),
            ExportWork::AllCached,
            default_policy(),
            Some(&other_run),
        )
        .await;
        assert_eq!(outcome.dir.as_deref(), Some(other_run.dir()));

        // An unreadable manifest is a warning, and the run exports rather than
        // trusting a record it cannot read.
        let broken = outputs_root.join("300");
        std::fs::create_dir_all(&broken).expect("broken run dir");
        std::fs::write(broken.join(STEP_OUTPUT_MANIFEST_FILE), b"not json").expect("write");
        let broken_run = prepared(&outputs_root, 400);
        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &cached_state,
            &names("w"),
            ExportWork::AllCached,
            default_policy(),
            Some(&broken_run),
        )
        .await;
        assert_eq!(outcome.dir.as_deref(), Some(broken_run.dir()));
        assert!(
            outcome.warnings.iter().any(|warning| warning.contains("not a readable manifest")),
            "a corrupt manifest is reported: {:?}",
            outcome.warnings
        );
    }

    /// A manifest write failure removes the run directory it had created.
    ///
    /// A directory named like the manifest blocks the atomic manifest write;
    /// the half-written run must not survive as an unindexed folder.
    #[tokio::test]
    async fn manifest_write_failure_removes_the_incomplete_run_dir() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let directory = root.path().join("run");
        std::fs::create_dir_all(directory.join(STEP_OUTPUT_MANIFEST_FILE))
            .expect("block the manifest path with a directory");
        let cas = InMemoryCas::new();
        let mut warnings = Vec::new();

        let result = write_run_outputs(&cas, &directory, &[], None, &mut warnings).await;

        assert!(result.is_err(), "a blocked manifest path must fail the write");
        assert!(!directory.exists(), "the incomplete run directory must be removed");
    }

    /// Retention keeps a directory exactly at the boundary and removes one
    /// millisecond past it; `null` keeps everything.
    #[tokio::test]
    async fn retention_boundary_is_strict_and_null_never_prunes() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let at_boundary = outputs_root.join("1000");
        let past_boundary = outputs_root.join("999");
        std::fs::create_dir_all(&at_boundary).expect("at boundary");
        std::fs::create_dir_all(&past_boundary).expect("past boundary");
        let cas = InMemoryCas::new();
        let empty = ConductorState::new_empty();

        let kept = export_step_outputs(
            &cas,
            &outputs_root,
            &empty,
            &names("w"),
            ExportWork::Executed,
            StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(true),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
            },
            Some(&prepared(&outputs_root, 500_000)),
        )
        .await;
        assert_eq!(kept.warnings.len(), 0);
        assert!(at_boundary.exists() && past_boundary.exists(), "null retention prunes nothing");

        export_step_outputs(
            &cas,
            &outputs_root,
            &empty,
            &names("w"),
            ExportWork::Executed,
            StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(true),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(1)),
            },
            Some(&prepared(&outputs_root, 2_000)),
        )
        .await;
        assert!(at_boundary.exists(), "exactly at the boundary is kept");
        assert!(!past_boundary.exists(), "one millisecond past it is removed");
    }

    /// Only whole-number directory names are retention candidates.
    #[tokio::test]
    async fn non_numeric_directories_survive_pruning() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let user_dir = outputs_root.join("notes");
        let prefixed = outputs_root.join("100-backup");
        std::fs::create_dir_all(&user_dir).expect("user dir");
        std::fs::create_dir_all(&prefixed).expect("prefixed dir");
        std::fs::write(outputs_root.join("1234"), b"a file, not a dir").expect("file");
        let cas = InMemoryCas::new();

        export_step_outputs(
            &cas,
            &outputs_root,
            &ConductorState::new_empty(),
            &names("w"),
            ExportWork::Executed,
            StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(true),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(1)),
            },
            Some(&prepared(&outputs_root, 10_000)),
        )
        .await;

        assert!(user_dir.exists());
        assert!(prefixed.exists());
        assert!(outputs_root.join("1234").is_file());
    }

    /// One output that cannot be read from the CAS is a warning and a hash-only
    /// row; the other outputs are still written and the manifest stays valid.
    #[tokio::test]
    async fn one_failed_output_does_not_abort_the_rest() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let cas = InMemoryCas::new();
        let good = cas.put(bytes::Bytes::from_static(b"good")).await.expect("store");
        let missing = Hash::from_content(b"never stored");
        let state = state_with_outputs(
            "w",
            "s",
            [("bad", "stdout", Some(missing), true), ("good", "stdout", Some(good), true)],
        );

        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &state,
            &names("w"),
            ExportWork::Executed,
            default_policy(),
            Some(&prepared(&outputs_root, 5)),
        )
        .await;

        let dir = outcome.dir.expect("the manifest is still written");
        assert_eq!(outcome.warnings.len(), 1);
        assert!(outcome.warnings[0].contains("bad"), "{:?}", outcome.warnings);
        let manifest = manifest(&dir);
        let rows = manifest["outputs"].as_array().expect("rows");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["name"], "bad");
        assert_eq!(rows[0]["file"], serde_json::Value::Null);
        assert_eq!(rows[1]["file"], "w/s/good.stdout.txt");
        assert_eq!(std::fs::read_to_string(dir.join("w/s/good.stdout.txt")).expect("read"), "good");
    }

    /// A prune that cannot remove an expired directory becomes a warning, not a
    /// silent skip.
    #[cfg(unix)]
    #[tokio::test]
    async fn removal_failure_becomes_a_warning() {
        use std::os::unix::fs::PermissionsExt;

        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let expired = outputs_root.join("1");
        std::fs::create_dir_all(&expired).expect("expired dir");
        let run = prepared(&outputs_root, 10_000);
        std::fs::set_permissions(&outputs_root, std::fs::Permissions::from_mode(0o500))
            .expect("make root read-only");
        let cas = InMemoryCas::new();

        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &ConductorState::new_empty(),
            &names("w"),
            ExportWork::Executed,
            StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(true),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(1)),
            },
            Some(&run),
        )
        .await;

        // Restore before asserting so a failure still leaves a removable tree
        // for the temp-dir guard.
        std::fs::set_permissions(&outputs_root, std::fs::Permissions::from_mode(0o755))
            .expect("restore permissions");
        assert_eq!(outcome.warnings.len(), 1);
        assert!(outcome.warnings[0].contains("pruning"), "{:?}", outcome.warnings);
        assert!(expired.exists());
    }

    /// A root that cannot be read for pruning is a warning, not a silent no-op:
    /// retention that quietly stopped working would let the directory grow.
    #[tokio::test]
    async fn an_unreadable_outputs_root_for_pruning_becomes_a_warning() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        std::fs::write(&outputs_root, b"a file where the root should be").expect("block root");
        let cas = InMemoryCas::new();

        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &ConductorState::new_empty(),
            &names("w"),
            ExportWork::Executed,
            StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(true),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(1)),
            },
            None,
        )
        .await;

        assert_eq!(outcome.dir, None);
        assert_eq!(outcome.warnings.len(), 1, "{:?}", outcome.warnings);
        assert!(outcome.warnings[0].contains("pruning"), "{:?}", outcome.warnings);
    }

    /// Every capture selector keeps the extension a reader expects, and JSON
    /// content is written as readable text rather than only hashed.
    #[tokio::test]
    async fn capture_kinds_map_to_readable_file_extensions() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let cas = InMemoryCas::new();
        let text = cas.put(bytes::Bytes::from_static(b"text")).await.expect("store text");
        let report =
            cas.put(bytes::Bytes::from_static(br#"{"written":2}"#)).await.expect("store report");
        let state = state_with_outputs(
            "w",
            "s",
            [
                ("stdout", "stdout", Some(text), true),
                ("stderr", "stderr", Some(text), true),
                ("code", "process_code", Some(text), true),
                ("regex", "file_regex:output/.*", Some(text), true),
                ("folder", "folder:output/dir", Some(text), true),
                ("flat", "folder_flat:output/dir", Some(text), true),
                ("report", "file:output/report.json", Some(report), true),
                ("plain", "file:output/notes", Some(text), true),
            ],
        );

        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &state,
            &names("w"),
            ExportWork::Executed,
            default_policy(),
            Some(&prepared(&outputs_root, 3)),
        )
        .await;

        let dir = outcome.dir.expect("dir");
        assert_eq!(outcome.warnings.len(), 0, "{:?}", outcome.warnings);
        let base = dir.join("w").join("s");
        for (name, extension) in [
            ("stdout", "stdout.txt"),
            ("stderr", "stderr.txt"),
            ("code", "code.txt"),
            ("regex", "list.txt"),
            ("folder", "list.txt"),
            ("flat", "list.txt"),
            ("report", "json"),
            ("plain", "out"),
        ] {
            let path = base.join(format!("{name}.{extension}"));
            assert!(path.is_file(), "{name} must be written as {}", path.display());
        }
        assert_eq!(
            std::fs::read_to_string(base.join("report.json")).expect("report file"),
            r#"{"written":2}"#,
            "JSON content is readable text, not only a hash"
        );
    }

    /// Two output names differing only in case are written to distinct files.
    ///
    /// `Report.stdout.txt` and `report.stdout.txt` are one file on APFS and
    /// NTFS, so the manifest would list two rows for one written file and the
    /// second write would silently replace the first. The case-folded key makes
    /// the collision visible on every platform, and the first path keeps its
    /// original spelling.
    #[tokio::test]
    async fn case_differing_names_get_distinct_files() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let cas = InMemoryCas::new();
        let upper = cas.put(bytes::Bytes::from_static(b"upper")).await.expect("store");
        let lower = cas.put(bytes::Bytes::from_static(b"lower")).await.expect("store");
        let state = state_with_outputs(
            "w",
            "s",
            [("Report", "stdout", Some(upper), true), ("report", "stdout", Some(lower), true)],
        );

        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &state,
            &names("w"),
            ExportWork::Executed,
            default_policy(),
            Some(&prepared(&outputs_root, 4)),
        )
        .await;

        let dir = outcome.dir.expect("dir");
        let manifest = manifest(&dir);
        let rows = manifest["outputs"].as_array().expect("rows");
        let files: Vec<&str> = rows.iter().filter_map(|row| row["file"].as_str()).collect();
        assert_eq!(files.len(), 2, "both outputs are written");
        assert_eq!(files[0], "w/s/Report.stdout.txt", "the first path keeps its spelling");
        assert_ne!(
            files[0].to_ascii_lowercase(),
            files[1].to_ascii_lowercase(),
            "the two rows must not name one case-insensitive file: {files:?}"
        );
        assert_eq!(std::fs::read_to_string(dir.join(files[0])).expect("first"), "upper");
        assert_eq!(std::fs::read_to_string(dir.join(files[1])).expect("second"), "lower");
    }

    /// Components stay inside one path segment and stay creatable on Windows.
    #[test]
    fn components_are_safe_and_windows_portable() {
        assert_eq!(step_output_component("../a"), ".._a", "a separator becomes one character");
        assert_eq!(step_output_component("a/b"), "a_b");
        assert_eq!(step_output_component("..."), "_");
        assert_eq!(step_output_component("name."), "name", "Windows drops a trailing dot");
        assert_eq!(step_output_component("CON"), "_CON", "a device name is reserved");
        assert_eq!(step_output_component("con.txt"), "_con.txt");
    }

    /// The text limit is inclusive: exactly 1 MiB is written, one byte more is
    /// left in the CAS and named by hash only.
    #[tokio::test]
    async fn text_limit_boundary_is_inclusive() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let outputs_root = root.path().join("outputs");
        let cas = InMemoryCas::new();
        let limit = usize::try_from(STEP_OUTPUT_TEXT_LIMIT_BYTES).expect("limit fits usize");
        let at_limit = cas.put(bytes::Bytes::from(vec![b'a'; limit])).await.expect("store");
        let over_limit = cas.put(bytes::Bytes::from(vec![b'b'; limit + 1])).await.expect("store");
        let state = state_with_outputs(
            "w",
            "s",
            [("at", "stdout", Some(at_limit), true), ("over", "stdout", Some(over_limit), true)],
        );

        let outcome = export_step_outputs(
            &cas,
            &outputs_root,
            &state,
            &names("w"),
            ExportWork::Executed,
            default_policy(),
            Some(&prepared(&outputs_root, 6)),
        )
        .await;

        let dir = outcome.dir.expect("dir");
        let written = dir.join("w/s/at.stdout.txt");
        assert_eq!(
            std::fs::metadata(&written).expect("at-limit file").len(),
            STEP_OUTPUT_TEXT_LIMIT_BYTES,
            "exactly at the limit is written"
        );
        let manifest = manifest(&dir);
        let rows = manifest["outputs"].as_array().expect("rows");
        let over = rows.iter().find(|row| row["name"] == "over").expect("over row");
        assert_eq!(over["file"], serde_json::Value::Null, "one byte over stays in the CAS");
        assert_eq!(over["cas_hash"], over_limit.to_string());
    }
}

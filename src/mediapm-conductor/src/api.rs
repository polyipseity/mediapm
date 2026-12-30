//! Public API for the conductor crate.
//!
//! [`RuntimeStoragePaths`] centralizes file-system path resolution for a
//! conductor runtime root.  [`ConductorApi`] is the main public trait,
//! implemented by [`Conductor`](crate::conductor_impl::Conductor).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mediapm_cas::{CasApi, Hash};
use serde::{Deserialize, Serialize};

#[cfg(feature = "progress")]
use mediapm_utils::progress::{ProgressBarApi, ProgressScreenApi};

use crate::config::ToolContentMap;
use crate::defaults;
use crate::error::ConductorError;
use crate::outputs::PreparedStepOutputsRun;
use crate::provision::ProvisionCache;
use crate::tools::HostBuiltins;

/// Resolved filesystem paths for one conductor runtime directory.
///
/// Derived from a `conductor_dir` root with a consistent subdirectory layout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeStoragePaths {
    /// Root runtime directory (e.g. `~/.conductor/`).
    pub conductor_dir: PathBuf,
    /// CAS content store subdirectory.
    pub cas_store_dir: PathBuf,
    /// Temporary files subdirectory.
    pub conductor_tmp_dir: PathBuf,
    /// Schema export subdirectory.
    pub conductor_schemas_dir: PathBuf,
    /// Tool materialization subdirectory.
    pub conductor_tools_dir: PathBuf,
    /// Explicit ranked config-document sources in the order given. Empty
    /// means standalone discovery (parent `conductor.ncl` + `.ncl` fragments
    /// in `conductor_dir`). The merge itself orders by rank and is
    /// independent of this order; the first source only names the outermost
    /// document directory.
    #[serde(default)]
    pub config_doc_paths: Vec<crate::config::source::ConfigSource>,
    /// Conductor state file path (pretty JSON of the current state schema).
    #[serde(default)]
    pub state_file_path: PathBuf,
}

impl RuntimeStoragePaths {
    /// Creates storage paths rooted at `conductor_dir` with default subdirectory names.
    #[must_use]
    pub fn new(conductor_dir: &Path) -> Self {
        Self {
            conductor_dir: conductor_dir.to_path_buf(),
            cas_store_dir: conductor_dir.join(defaults::DEFAULT_CAS_STORE_DIR_NAME),
            conductor_tmp_dir: conductor_dir.join(defaults::DEFAULT_CONDUCTOR_TMP_DIR_NAME),
            conductor_schemas_dir: conductor_dir.join(defaults::DEFAULT_CONDUCTOR_SCHEMAS_DIR_NAME),
            conductor_tools_dir: conductor_dir.join(defaults::DEFAULT_CONDUCTOR_TOOLS_DIR_NAME),
            config_doc_paths: Vec::new(),
            state_file_path: conductor_dir.join(defaults::DEFAULT_CONDUCTOR_STATE_FILE_NAME),
        }
    }

    /// Creates storage paths from a `conductor_dir` root and optional overrides.
    ///
    /// Override paths that are relative are resolved relative to `conductor_dir`.
    /// Absolute override paths are used as-is.
    #[must_use]
    pub fn resolve_for(conductor_dir: &Path, overrides: &PathOverrides) -> Self {
        let resolve = |base: &Path, override_val: &Option<PathBuf>, subdir: &str| -> PathBuf {
            match override_val {
                Some(p) if p.is_absolute() => p.clone(),
                Some(p) => base.join(p),
                None => base.join(subdir),
            }
        };
        Self {
            conductor_dir: conductor_dir.to_path_buf(),
            cas_store_dir: resolve(
                conductor_dir,
                &overrides.store,
                defaults::DEFAULT_CAS_STORE_DIR_NAME,
            ),
            conductor_tmp_dir: resolve(
                conductor_dir,
                &overrides.tmp,
                defaults::DEFAULT_CONDUCTOR_TMP_DIR_NAME,
            ),
            conductor_schemas_dir: resolve(
                conductor_dir,
                &overrides.schemas,
                defaults::DEFAULT_CONDUCTOR_SCHEMAS_DIR_NAME,
            ),
            conductor_tools_dir: resolve(
                conductor_dir,
                &overrides.tools,
                defaults::DEFAULT_CONDUCTOR_TOOLS_DIR_NAME,
            ),
            config_doc_paths: overrides.config_docs.clone().unwrap_or_default(),
            state_file_path: overrides
                .state_file
                .clone()
                .unwrap_or_else(|| conductor_dir.join(defaults::DEFAULT_CONDUCTOR_STATE_FILE_NAME)),
        }
    }
}

/// Optional overrides for runtime storage paths.
///
/// All paths are resolved relative to `conductor_dir` unless absolute.
#[derive(Debug, Clone, Default)]
pub struct PathOverrides {
    /// Override for CAS store path.
    pub store: Option<PathBuf>,
    /// Override for temp directory.
    pub tmp: Option<PathBuf>,
    /// Override for schemas directory.
    pub schemas: Option<PathBuf>,
    /// Override for tools directory.
    pub tools: Option<PathBuf>,
    /// Explicit ranked config-document sources (standalone discovery when
    /// `None`).
    pub config_docs: Option<Vec<crate::config::source::ConfigSource>>,
    /// Override for the conductor state file path.
    pub state_file: Option<PathBuf>,
}

/// Structured detail of why a step failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StepFailureDetail {
    /// An executable process exited with a non-accepted exit code.
    ProcessExited {
        /// Command that was executed.
        command: String,
        /// Exit code reported by the process.
        exit_code: i32,
        /// Captured stderr (lossily decoded at capture time).
        stderr: String,
    },
    /// A non-process failure message.
    Message(String),
}

impl std::fmt::Display for StepFailureDetail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ProcessExited { command, exit_code, stderr } => {
                write!(f, "executable process '{command}' exited with code {exit_code}: {stderr}")
            }
            Self::Message(message) => f.write_str(message),
        }
    }
}

/// One step that failed after its last allowed attempt.
///
/// The coordinator keeps a record per terminal failure, including failures
/// that arrived as RPC errors rather than step execution errors. Callers use
/// these records to name the work that broke instead of reporting only a count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedStepDetail {
    /// Workflow whose step failed.
    pub workflow_name: String,
    /// Id of the step that failed.
    pub step_id: String,
    /// Structured failure detail from the final attempt.
    pub failure: StepFailureDetail,
}

impl std::fmt::Display for FailedStepDetail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "workflow '{}' step '{}' failed: {}",
            self.workflow_name, self.step_id, self.failure
        )
    }
}

/// One step that never ran because an ancestor failed.
///
/// A blocked step is not a failure and not a choice to skip: it was ready in
/// dependency order terms only until its ancestor's terminal failure made
/// dispatch impossible. `blocked_by` names the failed ancestor that blocked it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockedStepDetail {
    /// Id of the step that was blocked.
    pub step_id: String,
    /// Id of the failed ancestor that caused the block.
    pub blocked_by: String,
}

impl std::fmt::Display for BlockedStepDetail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "step '{}' blocked: ancestor '{}' failed", self.step_id, self.blocked_by)
    }
}

/// Renders the workflow summary line for one finished run.
///
/// The line is step-owned by conductor and uses the shared summary-step shape:
/// icon, `workflow`, elapsed duration, then `executed/cached/failed` counters.
#[must_use]
pub fn render_workflow_run_summary_line(summary: &RunSummary) -> String {
    let failed = summary.failed_steps.saturating_add(summary.blocked_steps);
    let icon = if failed > 0 {
        mediapm_utils::report::StatusIcon::Error
    } else if summary.executed_steps > 0 {
        mediapm_utils::report::StatusIcon::Success
    } else {
        mediapm_utils::report::StatusIcon::NoChange
    };
    mediapm_utils::report::format_summary_step_line(
        icon,
        "workflow",
        summary.elapsed,
        &[
            ("executed", summary.executed_steps),
            ("cached", summary.cached_steps),
            ("failed", failed),
        ],
    )
}

/// Emits the workflow summary line for one finished run when a sink is present.
pub fn emit_workflow_run_summary_line(
    summary_sink: Option<&Arc<dyn mediapm_utils::report::SummarySink + Send + Sync>>,
    summary: &RunSummary,
) {
    if let Some(sink) = summary_sink {
        sink.emit_line(&render_workflow_run_summary_line(summary));
    }
}

/// Aggregated counters for one workflow run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RunSummary {
    /// Total number of steps in the workflow.
    pub total_steps: usize,
    /// Number of steps that actually executed (not cache-hits).
    pub executed_steps: usize,
    /// Number of steps that were cache-hit reuse.
    pub cached_steps: usize,
    /// Number of steps that failed.
    pub failed_steps: usize,
    /// Number of steps that were blocked because an ancestor failed.
    #[serde(default)]
    pub blocked_steps: usize,
    /// Number of steps that succeeded only after one or more retries.
    pub retried_steps: usize,
    /// Terminal failures, one per step that exhausted its attempts.
    pub failed_step_details: Vec<FailedStepDetail>,
    /// Steps that never ran because an ancestor failed.
    #[serde(default)]
    pub blocked_step_details: Vec<BlockedStepDetail>,
    /// Run output directory prepared for this run, when one could be.
    ///
    /// The conductor allocates the folder before the workflow runs, so a
    /// successful run reports it even when it wrote no files: an all-cached
    /// rerun, a failed or blocked run, and an unsaved run all leave the folder
    /// empty. It is `None` when no folder could be allocated or kept, and each
    /// cause is reported in [`Self::warnings`] rather than failing the run:
    ///
    /// - allocation failed, both for the caller before the run and for the
    ///   run's own retry at its start;
    /// - writing the manifest failed, so the incomplete folder was removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_outputs_dir: Option<PathBuf>,
    /// Non-fatal problems from writing or pruning step outputs.
    ///
    /// These never fail a run: the workflow's own result stands, and a caller
    /// that reports warnings prints these instead of swallowing them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Wall-clock time the workflow run took.
    #[serde(default)]
    pub elapsed: std::time::Duration,
}

/// Counts of recorded instances one marker request touched.
///
/// The two fields partition the instances that served the requested steps, so a
/// caller can tell "there was nothing recorded yet" (`changed == 0` and
/// `unchanged == 0`) from "every instance already carried this marker"
/// (`unchanged > 0`) without a second query. Neither is an error: the commands
/// that produce these counts report what they found and succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct InstanceMarkerCounts {
    /// Instances whose marker this request set or cleared.
    pub changed: usize,
    /// Instances that already carried the requested marker state.
    ///
    /// A repeated mark keeps the timestamp the first one recorded, which is why
    /// these are counted rather than re-stamped silently.
    pub unchanged: usize,
}

/// Scheduler + worker diagnostics snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct RuntimeDiagnostics {
    /// Number of pending (queued) steps.
    pub pending_steps: usize,
    /// Number of steps currently being executed.
    pub executing_steps: usize,
    /// Number of completed steps.
    pub completed_steps: usize,
    /// Number of failed steps.
    pub failed_steps: usize,
}

/// Public API surface for the conductor runtime.
pub trait ConductorApi<C: CasApi>: Send + Sync {
    /// Runs a workflow by name with the given options.
    fn run_workflow_with_options(
        &self,
        workflow_name: &str,
        options: RunWorkflowOptions,
    ) -> impl std::future::Future<Output = Result<RunSummary, ConductorError>> + Send;

    /// Runs a workflow by name with default options.
    fn run_workflow(
        &self,
        workflow_name: &str,
    ) -> impl std::future::Future<Output = Result<RunSummary, ConductorError>> + Send {
        let wf = workflow_name.to_owned();
        async move { self.run_workflow_with_options(&wf, RunWorkflowOptions::default()).await }
    }

    /// Returns a snapshot of runtime diagnostics.
    fn get_runtime_diagnostics(
        &self,
    ) -> impl std::future::Future<Output = Result<RuntimeDiagnostics, ConductorError>> + Send;
}

/// One config document a caller already holds decoded, with the path it came
/// from, so a run can merge it without reading and evaluating that file again.
#[derive(Debug, Clone)]
pub struct DecodedConfigDocument {
    /// Path of the file this document was decoded from.
    pub path: PathBuf,
    /// The decoded document; must be the file's current content.
    pub document: crate::config::NickelDocument,
}

/// Conductor config resolved once for one or more workflow runs.
///
/// Carries the merged unified config, the discovered source paths, their
/// freshness fingerprints, and the outermost config directory. A caller that
/// already holds the decoded generated document resolves this once and reuses
/// it across [`RunWorkflowOptions::resolved_config`] and
/// [`Conductor::prepare_step_outputs_run_for_config`](crate::Conductor::prepare_step_outputs_run_for_config)
/// so a multi-workflow sync does not re-read or re-merge config for every
/// workflow.
#[derive(Debug, Clone)]
pub struct ResolvedWorkflowConfig {
    pub(crate) unified: crate::orchestration::protocol::UnifiedNickelDocument,
    pub(crate) config_fingerprints: Vec<(PathBuf, Option<blake3::Hash>)>,
    pub(crate) outermost_dir: PathBuf,
}

/// A caller's step-output directory request for one run.
///
/// Three states, because an absent request and a failed one are different
/// facts: the run may allocate a folder the caller never announced, but it must
/// not retry after the caller's own allocation failed, since that folder would
/// be exported into without ever being announced. [`Default`] is
/// [`Self::NotRequested`].
#[derive(Debug, Default)]
pub enum StepOutputsRequest {
    /// The caller did not allocate a folder; the run allocates its own at start
    /// and warns if that fails.
    #[default]
    NotRequested,
    /// The caller allocated this run folder and announced it; the run exports
    /// into it instead of allocating a second one.
    Prepared(Box<PreparedStepOutputsRun>),
    /// The caller's allocation failed; the run attempts no allocation and the
    /// summary carries this message as a warning. A failed run returns no
    /// summary, so the caller renders [`Self::failure_warning`] on its error
    /// path instead.
    Failed(String),
}

impl StepOutputsRequest {
    /// The warning a failed request contributes, in the run summary's wording.
    ///
    /// The summary renders it after a successful run. A run that fails returns
    /// no summary, so a caller holding this request renders the warning on its
    /// error path instead of letting the message vanish with the error.
    #[must_use]
    pub fn failure_warning(&self) -> Option<String> {
        match self {
            Self::Failed(message) => Some(crate::outputs::step_outputs_warning(message)),
            Self::NotRequested | Self::Prepared(_) => None,
        }
    }
}

/// Options for a single workflow run.
#[derive(Default)]
pub struct RunWorkflowOptions {
    /// Explicit invalidation for this run: skip the per-step instance-cache
    /// probe so every step executes fresh, even when its instance was just
    /// recorded.
    ///
    /// Instances are never invalidated by the passage of time — an impure
    /// step's recorded timestamp is provenance, not an expiry — so this flag
    /// (or changed key material) is the only way to re-execute a cached
    /// step. Whole-run scope: per-step force granularity does not exist.
    pub force_rerun: bool,
    /// Optional tool selector override (managed tool id).
    pub tool_selector: Option<String>,
    /// Builtin runners the host program supplies for this run.
    ///
    /// A step whose tool declares no command parts executes in-process: the
    /// conductor runs the builtin its `builtin_id` names when this build ships
    /// one, and otherwise the runner registered here under that id. Empty by
    /// default, which runs the builtins this build ships and nothing else. An
    /// id no runner supplies fails the run before its first step (see
    /// [`HostBuiltins`]).
    pub host_builtins: HostBuiltins,
    /// Instant this run must finish by, enforced inside the coordinator.
    ///
    /// Unlike the run-level RPC budget (captured once when the actor client is
    /// built), this bound travels with the run: a step dispatched after it fails
    /// before doing any work, in-process builtins are stopped at it, running
    /// step children are killed and reaped, the run drains, and it answers with
    /// [`ConductorError::RunDeadlineExceeded`] when no step failed for a reason
    /// of its own, so the caller is not left waiting on a run it already
    /// abandoned; when a step also failed for a real reason, the summary carries
    /// that failure instead. `None` leaves the run unbounded by this field.
    ///
    /// The run-level RPC budget is widened to the remaining deadline plus a
    /// drain grace while a run is draining, so the once-captured RPC timeout
    /// does not abandon a run the actor is still stopping; the per-child
    /// executable watchdog still applies to every process.
    pub deadline: Option<std::time::Instant>,
    /// Step-output directory request for this run.
    ///
    /// A caller that wants to announce the exact folder before the run calls
    /// [`Conductor::prepare_step_outputs_run`](crate::Conductor::prepare_step_outputs_run)
    /// and passes [`StepOutputsRequest::Prepared`].
    /// [`StepOutputsRequest::NotRequested`] allocates one at run start, so a
    /// successful run always reports a directory in
    /// [`RunSummary::step_outputs_dir`]. A caller whose own allocation failed
    /// passes [`StepOutputsRequest::Failed`]: the run does not retry, and the
    /// summary reports no directory plus that failure as a warning. The
    /// prepared value is boxed so the run options stay small inside the actor
    /// message enum.
    pub step_outputs_request: StepOutputsRequest,
    /// Config document the caller already holds decoded, with its path.
    ///
    /// The run prelude merges the conductor documents from disk. A caller that
    /// has just written one of them can pass the value it saved, so the prelude
    /// does not evaluate the same document again. The value must be the file's
    /// content: `encode_document` renders exactly this boundary envelope, so a
    /// stale value would run a document the disk does not hold.
    pub decoded_config_document: Option<Box<DecodedConfigDocument>>,
    /// Pre-resolved conductor config for this run.
    ///
    /// When present, the run prelude reuses this config instead of discovering
    /// and merging config sources again. The caller resolved it once from the
    /// same decoded generated document, so a multi-workflow sync performs one
    /// config resolution total. When absent, the run loads config from disk as
    /// before.
    pub resolved_config: Option<Box<ResolvedWorkflowConfig>>,
    /// Optional progress group the conductor composes its own workflow
    /// progress screen into (one overall bar + one child bar per step).
    /// When `None`, the conductor runs silently with no progress output.
    /// Feature-gated so the conductor library compiles without the
    /// `progress` feature (e.g. `mediapm-cas` uses `default-features = false`).
    #[cfg(feature = "progress")]
    pub progress_group: Option<Arc<dyn ProgressScreenApi + Send + Sync>>,
    /// Pinned overall bar for the workflow progress screen.
    ///
    /// The caller creates this via `ProgressTerminal::builder()` plus
    /// `terminal.screen().with_overall()` and passes it here. The coordinator
    /// uses it directly instead of creating a child bar, so the overall bar
    /// stays in the bottom slot.
    /// When `None`, the conductor does not display a workflow progress screen.
    #[cfg(feature = "progress")]
    pub overall_bar: Option<Arc<dyn ProgressBarApi>>,
    /// Optional sink receiving rendered diagnostics owned by the conductor.
    pub diagnostic_sink: Option<Arc<dyn mediapm_utils::report::DiagnosticSink + Send + Sync>>,
    /// Optional sink receiving rendered summary lines owned by the conductor.
    pub summary_sink: Option<Arc<dyn mediapm_utils::report::SummarySink + Send + Sync>>,
    /// Optional workflow-failure context rendered into diagnostics.
    pub failure_context: Option<crate::diagnostics::WorkflowFailureContext>,
}

impl std::fmt::Debug for RunWorkflowOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut dbg = f.debug_struct("RunWorkflowOptions");
        let step_outputs = match &self.step_outputs_request {
            StepOutputsRequest::NotRequested => "not requested".to_owned(),
            StepOutputsRequest::Prepared(run) => run.dir().display().to_string(),
            StepOutputsRequest::Failed(message) => format!("failed: {message}"),
        };
        dbg.field("force_rerun", &self.force_rerun)
            .field("tool_selector", &self.tool_selector)
            .field("host_builtins", &self.host_builtins)
            .field("deadline", &self.deadline)
            .field("step_outputs_request", &step_outputs)
            .field("decoded_config_document", &self.decoded_config_document.as_ref().map(|_| "…"))
            .field("resolved_config", &self.resolved_config.as_ref().map(|_| "…"));
        #[cfg(feature = "progress")]
        {
            dbg.field("progress_group", &self.progress_group.as_ref().map(|_| "…"));
            dbg.field("overall_bar", &self.overall_bar.as_ref().map(|_| "…"));
        }
        dbg.field("diagnostic_sink", &self.diagnostic_sink.as_ref().map(|_| "…"))
            .field("summary_sink", &self.summary_sink.as_ref().map(|_| "…"))
            .field("failure_context", &self.failure_context);
        dbg.finish()
    }
}

/// Result of resolving a managed tool's executable from the filesystem CAS.
#[derive(Debug)]
pub struct ManagedToolExecutableResolution {
    /// Absolute path to the resolved executable.
    pub executable_path: PathBuf,
    /// The tool's content map hash that was resolved.
    pub content_hash: mediapm_cas::Hash,
    /// RAII guard holding a shared advisory lock on the provisioned entry.
    /// Keeps the entry alive (prevents pruning) until the caller drops this struct.
    pub(crate) _guard: Option<crate::provision::ProvisionedTool>,
}

/// Resolves a managed tool's executable path from a `FilesystemCas`.
///
/// This is used by the mediapm integration layer to resolve managed tool
/// binaries without going through the full conductor workflow execution path.
///
/// `content_map` is the tool's content map as the generated conductor document
/// declares it (`tools.<tool id>.runtime.content_map`). The resolver is
/// self-sufficient from it: it materializes the payload on demand through
/// [`ProvisionCache::materialize`], so a tools root that sync never extracted
/// (there is no proactive extraction loop) resolves on its first call. The
/// entry's metadata is not read here; `materialize` already serves a populated
/// entry from its metadata fast path. Values that are not CAS hashes (inline
/// descriptions) name no bytes and are skipped, exactly as step-time
/// materialization skips them.
///
/// # Tool id contract
///
/// The `tool_id` parameter is the **mediapm conductor tool id** — the map key
/// of the tool in the conductor document's `tools` map (for example
/// `yt-dlp@blake3:abc`), never the bare mediapm tool id (`yt-dlp`). This is
/// the same id the `ProvisionCache` keys on: the entry directory is
/// `<conductor_tools_dir>/<sanitize_tool_id(tool_id)>/` with its payload at
/// `<conductor_tools_dir>/<sanitize_tool_id(tool_id)>/payload/` (see the
/// "Tool-Content Cache (`ProvisionCache`)" section in `AGENTS.md`).
///
/// # Errors
///
/// Returns [`ConductorError::Workflow`] if the tool is not managed or has no
/// content map, or [`ConductorError::Io`] on filesystem errors.
pub async fn resolve_managed_tool_executable_with_filesystem_cas(
    tool_id: &str,
    content_map: &ToolContentMap,
    conductor_tools_dir: &Path,
    cas: &mediapm_cas::FileSystemCas,
) -> Result<ManagedToolExecutableResolution, ConductorError> {
    let cache = ProvisionCache::new(conductor_tools_dir.to_path_buf(), Arc::new(cas.clone()), None);

    // Only hash-valued entries name bytes in the store; inline descriptions
    // are skipped the same way the step-time materialization skips them.
    let hashed_content_map: BTreeMap<String, Hash> = content_map
        .iter()
        .filter_map(|(key, value)| value.parse::<Hash>().ok().map(|hash| (key.clone(), hash)))
        .collect();
    let Some(content_hash) = hashed_content_map.values().next().copied() else {
        return Err(ConductorError::Workflow(format!(
            "tool '{tool_id}' has no CAS-backed content map entries",
        )));
    };

    // Materialize on demand: this both extracts a fresh tools root and serves
    // an already-populated entry through the cache's metadata fast path.
    let guard = cache.materialize(tool_id, &hashed_content_map).await?;

    // Find the first executable file in the payload dir, skipping foreign
    // platform dirs.
    let executable_path = find_executable_in_payload(guard.as_ref()).ok_or_else(|| {
        ConductorError::Workflow(format!("tool '{tool_id}' has no executable in payload directory"))
    })?;

    Ok(ManagedToolExecutableResolution { executable_path, content_hash, _guard: Some(guard) })
}

/// Finds an executable file in the provisioned payload directory, skipping
/// foreign-platform directories.
fn find_executable_in_payload(payload_dir: &Path) -> Option<PathBuf> {
    use crate::provision::FOREIGN_PLATFORM_DIRS;
    use crate::tools::PAYLOAD_README_FILE_NAME;

    let entries = std::fs::read_dir(payload_dir).ok()?;
    for entry in entries {
        let entry = entry.ok()?;
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            if FOREIGN_PLATFORM_DIRS.contains(&name.as_ref()) {
                continue;
            }
            // Search inside this directory for an executable.
            if let Some(found) = find_first_file_in_dir(&entry.path()) {
                return Some(found);
            }
        } else if entry.file_type().is_ok_and(|t| t.is_file()) {
            // The payload README sits at the root beside the OS assets; it is
            // documentation, never an executable.
            if name == PAYLOAD_README_FILE_NAME {
                continue;
            }
            return Some(entry.path());
        }
    }
    None
}

/// Finds the first regular file in a directory.
fn find_first_file_in_dir(dir: &Path) -> Option<PathBuf> {
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries {
        let entry = entry.ok()?;
        if entry.file_type().is_ok_and(|t| t.is_file()) {
            return Some(entry.path());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only a failed request carries a warning, in the summary's exact
    /// wording; a prepared or absent one contributes nothing.
    #[test]
    fn only_a_failed_step_outputs_request_carries_a_warning() {
        assert_eq!(
            StepOutputsRequest::Failed("permission denied".to_owned()).failure_warning(),
            Some("step outputs: permission denied".to_owned())
        );
        assert_eq!(StepOutputsRequest::NotRequested.failure_warning(), None);
        let root = mediapm_utils::temp::output_dir().expect("temp root");
        let prepared =
            crate::outputs::prepare_step_outputs_run(root.path(), None).expect("run dir");
        assert_eq!(StepOutputsRequest::Prepared(Box::new(prepared)).failure_warning(), None);
    }

    #[test]
    fn runtime_storage_paths_default() {
        let paths = RuntimeStoragePaths::new(Path::new("/tmp/conductor"));
        assert_eq!(paths.conductor_dir, Path::new("/tmp/conductor"));
        assert_eq!(paths.cas_store_dir, Path::new("/tmp/conductor/store"));
        assert_eq!(paths.conductor_tmp_dir, Path::new("/tmp/conductor/tmp"));
        assert_eq!(paths.conductor_schemas_dir, Path::new("/tmp/conductor/schemas"));
        assert_eq!(paths.conductor_tools_dir, Path::new("/tmp/conductor/tools"));
    }

    #[test]
    fn runtime_storage_paths_with_overrides() {
        let paths = RuntimeStoragePaths::resolve_for(
            Path::new("/tmp/conductor"),
            &PathOverrides {
                store: Some(PathBuf::from("custom-store")),
                tools: Some(PathBuf::from("/absolute/tools")),
                ..PathOverrides::default()
            },
        );
        assert_eq!(paths.cas_store_dir, Path::new("/tmp/conductor/custom-store"));
        assert_eq!(paths.conductor_tools_dir, Path::new("/absolute/tools"));
    }

    /// Host platform payload directory, matching the names the provisioner
    /// writes (see `FOREIGN_PLATFORM_DIRS`).
    fn host_platform_dir_name() -> &'static str {
        if cfg!(target_os = "macos") {
            "macos"
        } else if cfg!(target_os = "linux") {
            "linux"
        } else {
            "windows"
        }
    }

    /// Writes `files` (payload-relative path, bytes) under a fresh payload root.
    fn payload_root(files: &[(&str, &[u8])]) -> mediapm_utils::temp::ManagedTempDir {
        let root = mediapm_utils::temp::output_dir().expect("temp root");
        for (relative, bytes) in files {
            let path = root.path().join(relative);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).expect("create payload parent");
            }
            std::fs::write(&path, bytes).expect("write payload file");
        }
        root
    }

    /// A payload root holding only the README resolves no executable: the
    /// README is documentation, and `read_dir` order must not decide.
    #[test]
    fn payload_root_with_only_the_readme_resolves_no_executable() {
        let root = payload_root(&[(crate::tools::PAYLOAD_README_FILE_NAME, b"readme")]);
        assert_eq!(find_executable_in_payload(root.path()), None);
    }

    /// A fresh tools root resolves from the content map alone: no sync ran,
    /// and no `metadata.json` exists before the call.
    #[tokio::test]
    async fn resolve_materializes_a_fresh_tools_root_from_the_content_map() {
        let root = mediapm_utils::temp::output_dir().expect("temp root");
        let cas =
            mediapm_cas::FileSystemCas::open(&root.path().join("cas")).await.expect("open cas");
        let binary = bytes::Bytes::from_static(b"tool binary");
        let hash = cas.put(binary).await.expect("put the tool binary");
        let tools_dir = root.path().join("tools");
        let tool_key = format!("{}/tool", host_platform_dir_name());
        let content_map = BTreeMap::from([
            (tool_key, hash.to_hex()),
            (
                format!("{}/description.txt", host_platform_dir_name()),
                "inline description".to_string(),
            ),
        ]);

        let resolved = resolve_managed_tool_executable_with_filesystem_cas(
            "tool@blake3:abc",
            &content_map,
            &tools_dir,
            &cas,
        )
        .await
        .expect("resolve from a fresh tools root");

        assert_eq!(resolved.content_hash, hash);
        assert!(resolved.executable_path.starts_with(&tools_dir));
        assert_eq!(
            std::fs::read(&resolved.executable_path).expect("read the resolved executable"),
            b"tool binary"
        );
    }

    /// A content map with no hash-valued entry names nothing to extract, so
    /// the resolver refuses it instead of creating an empty entry.
    #[tokio::test]
    async fn resolve_refuses_a_content_map_with_no_cas_entries() {
        let root = mediapm_utils::temp::output_dir().expect("temp root");
        let cas =
            mediapm_cas::FileSystemCas::open(&root.path().join("cas")).await.expect("open cas");
        let tools_dir = root.path().join("tools");
        let content_map =
            BTreeMap::from([("linux/tool".to_string(), "inline description".to_string())]);

        let error = resolve_managed_tool_executable_with_filesystem_cas(
            "tool",
            &content_map,
            &tools_dir,
            &cas,
        )
        .await
        .expect_err("a content map with no CAS entries must not resolve");

        assert!(
            matches!(&error, ConductorError::Workflow(message) if message.contains("no CAS-backed")),
            "unexpected error: {error:?}"
        );
        assert!(!tools_dir.exists(), "the refusal must not create a tools entry");
    }

    /// A root-level executable beside the README still resolves.
    #[test]
    fn payload_root_readme_does_not_shadow_a_root_executable() {
        let root = payload_root(&[
            (crate::tools::PAYLOAD_README_FILE_NAME, b"readme"),
            ("tool", b"binary"),
        ]);
        assert_eq!(find_executable_in_payload(root.path()), Some(root.path().join("tool")));
    }

    /// OS-subdir layout: every platform directory carries an executable and
    /// the lookup returns the host platform's one, never the README.
    #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
    #[test]
    fn payload_root_readme_does_not_shadow_an_os_dir_executable() {
        let root = payload_root(&[
            (crate::tools::PAYLOAD_README_FILE_NAME, b"readme"),
            ("macos/tool", b"binary"),
            ("linux/tool", b"binary"),
            ("windows/tool", b"binary"),
        ]);
        let resolved = find_executable_in_payload(root.path()).expect("host executable");
        assert_eq!(resolved, root.path().join(host_platform_dir_name()).join("tool"));
    }

    #[test]
    fn failed_step_detail_display_preserves_workflow_and_step() {
        let detail = FailedStepDetail {
            workflow_name: "wf".to_owned(),
            step_id: "s1".to_owned(),
            failure: StepFailureDetail::ProcessExited {
                command: "tool".to_owned(),
                exit_code: 2,
                stderr: "bad".to_owned(),
            },
        };
        assert_eq!(
            detail.to_string(),
            "workflow 'wf' step 's1' failed: executable process 'tool' exited with code 2: bad"
        );
    }

    #[test]
    fn step_failure_detail_message_display_is_the_message() {
        let detail = StepFailureDetail::Message("boom".to_owned());
        assert_eq!(detail.to_string(), "boom");
    }
}

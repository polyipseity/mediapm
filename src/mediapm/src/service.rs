//! High-level orchestration service for mediapm.
//!
//! [`MediaPmService`] composes CAS + Conductor into the media-facing API.
//! Callers create a service instance bound to a workspace root, then call
//! methods to add/remove sources, sync tools, sync the library, and
//! invalidate cached steps.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use mediapm_cas::{CasApi, CasMaintenanceApi, ConstraintApi, FileSystemCas, InMemoryCas};
use mediapm_conductor::cache_user_level::TOOL_METADATA_DOMAIN;
use mediapm_conductor::conductor_impl::boot_secret_mode;
use mediapm_conductor::instance_key_secret::InstanceKeySecretPolicy;
use mediapm_conductor::keyed_hash::KeyedHash;
use mediapm_conductor::runtime_env::extend_runtime_gitignore;
use mediapm_conductor::state::versions::decode_state_json_with_cas;
use mediapm_conductor::tools::provider::{ConfigVersionSpec, VersionSpec};
use mediapm_conductor::{
    Conductor, ConductorState, NickelDocument, PathOverrides, RuntimeStoragePaths, StepRef,
    encode_state_json,
};
use url::Url;

use crate::conductor_bridge::documents::{
    conductor_config_sources, load_conductor_generated_document, load_conductor_user_document,
};
use crate::conductor_bridge::sync::{
    MediapmSecretPolicy, ToolDeployments, apply_resolved_field_backfills,
    mirror_runtime_into_generated_document, open_workspace_cas_store,
    reconcile_desired_tools_until,
};
use crate::config::ToolRecheck;
use crate::config::versions;
use crate::config::{
    MediaPmDocument, MediaPmState, MediaRuntimeStorage, MediaSourceSpec, RuntimeBasePaths,
    ToolRequirement, load_mediapm_document, load_mediapm_state_document, save_mediapm_document,
    save_mediapm_state_document,
};
use crate::error::MediaPmError;
use crate::global::CacheTtls;
use crate::hierarchy::{
    insert_hierarchy_preset_node, remove_hierarchy_nodes_by_id, remove_hierarchy_nodes_by_media_id,
};
use crate::materializer;
use crate::metadata_cache::MetadataCache;
use crate::output::{ProgressBarApi, ProgressScreenApi, ProgressTerminal};
use crate::paths::{MediaPmPathOverrides, MediaPmPaths, MediapmSchemasDirOverride};
pub(crate) use crate::service_standalone::*;
use crate::source_metadata::{fetch_local_source_metadata, resolve_conductor_cas_root};
use crate::sync_report::PhaseDeadline;
use crate::tools::downloader::ToolDownloadCache;
use crate::tools::preset::is_known_tool_id;
use crate::tools::workflows::{MANAGED_WORKFLOW_PREFIX, ReuseEvidence, reconcile_media_workflows};

use crate::{
    AddInsertPosition, MaterializeStep, MediaHierarchyPreset, MediaPackage,
    MediaStepInvalidationSummary, SYNC_REPORT_VERSION, SyncProgressOverrides, SyncStep,
    SyncSummary, ToolsStep, ToolsSyncSummary, WorkflowStep, conductor_run_workflow_options,
    export_config_contracts, load_runtime_dotenv, local_source_default_steps,
    media_id_from_local_path, media_id_from_uri, merge_runtime_storage, normalize_source_uri,
    validate_source_uri,
};

/// Selects the single terminal a sync's phases share.
///
/// One sync owns exactly one terminal (spec S1): every phase derives its screen
/// from the returned terminal, so no phase can believe it owns the cursor and no
/// phase draws through a target the sync does not own. A phase that built its
/// own terminal is the defect this contract removes — and it is why the
/// `--no-progress` flag has to reach *here* instead of being handled per phase.
///
/// An injected terminal wins unconditionally, including when it is inert: the
/// caller (and therefore a test) owns that choice. Otherwise `no_progress` —
/// either the options flag or the override's — selects an inert terminal rather
/// than a live one the sync would then have to ignore.
fn sync_progress_terminal(overrides: SyncProgressOverrides, no_progress: bool) -> ProgressTerminal {
    match overrides.terminal {
        Some(terminal) => terminal,
        None if overrides.no_progress || no_progress => ProgressTerminal::disabled(),
        None => ProgressTerminal::builder().dynamic_height(true).build(),
    }
}

/// Fingerprints a configuration file's bytes so a later phase can tell whether
/// it still holds what an earlier evaluation read.
///
/// `None` means the file is absent. A Nickel document load treats an absent file
/// as a default document, so absence is a real state to compare, not an error;
/// a read failure is propagated because regenerating over an unreadable file
/// would hide it.
///
/// # Errors
///
/// Returns [`MediaPmError::Io`] when the path exists but cannot be read.
fn configuration_file_fingerprint(path: &Path) -> Result<Option<blake3::Hash>, MediaPmError> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(blake3::hash(&bytes))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(MediaPmError::Io {
            operation: "reading configuration document for freshness check".to_string(),
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// Returns the already-evaluated document when the file still holds the
/// fingerprinted bytes, and a fresh load otherwise.
///
/// A phase that runs after code which may rewrite a document (the workflow
/// phase can write `mediapm.ncl`) uses this to keep one evaluation for the
/// common unchanged case without ever serving stale content: the decision is
/// the bytes on disk, not the phase order.
///
/// # Errors
///
/// Returns [`MediaPmError::Io`] when the path cannot be read, or the load error
/// when the changed file cannot be evaluated.
fn document_if_unchanged(
    path: &Path,
    evaluated: &MediaPmDocument,
    fingerprint: Option<blake3::Hash>,
) -> Result<MediaPmDocument, MediaPmError> {
    if configuration_file_fingerprint(path)? == fingerprint {
        Ok(evaluated.clone())
    } else {
        let loaded = load_mediapm_document(path)?;
        #[cfg(test)]
        materialize_document_reloads::record_mediapm_ncl(&loaded);
        Ok(loaded)
    }
}

/// Returns the carried generated conductor document when the file still holds
/// the fingerprinted bytes, and a fresh load otherwise.
///
/// Symmetric with [`document_if_unchanged`]: a workflow step process can
/// rewrite `mediapm.conductor.generated.ncl` too, so materialization decides
/// on the file's bytes rather than on the assumption that no phase writes it.
/// `evaluated` is `None` when no earlier phase decoded the document; the file
/// is then the only source and is loaded.
///
/// # Errors
///
/// Returns [`MediaPmError::Io`] when the path exists but cannot be read, or the
/// load error when the changed file cannot be decoded.
fn generated_document_if_unchanged(
    paths: &MediaPmPaths,
    evaluated: Option<NickelDocument>,
    fingerprint: Option<blake3::Hash>,
) -> Result<NickelDocument, MediaPmError> {
    if let Some(evaluated) = evaluated
        && configuration_file_fingerprint(&paths.conductor_generated_ncl)? == fingerprint
    {
        return Ok(evaluated);
    }
    let loaded = load_conductor_generated_document(paths)?;
    #[cfg(test)]
    materialize_document_reloads::record_generated(&loaded);
    Ok(loaded)
}

/// Mediapm-specific entries appended to the conductor-managed `.gitignore`
/// at service construction time. Keeps generated, machine-managed, and
/// local credential files out of version control.
const MEDIAPM_EXTRA_GITIGNORE: &str = concat!(
    "/.env.example\n",
    "/auth.json\n",
    "/cache/\n",
    "/instance-key-secret.hex\n",
    "/outputs/\n",
    "/tools/\n"
);

/// The operator policy used by library callers that do not name one: keyed
/// mode with the generated-format check on and no forced transition.
#[must_use]
pub(crate) fn default_secret_policy() -> InstanceKeySecretPolicy {
    InstanceKeySecretPolicy {
        use_secret: true,
        require_generated_format: true,
        force_generate: false,
        force_disable: false,
    }
}

/// Narrows an operator policy with the two booleans `mediapm.ncl` owns.
///
/// A false on either side wins. Force flags are not config fields, so they
/// pass through unchanged.
#[must_use]
pub(crate) fn restrict_secret_policy(
    operator: InstanceKeySecretPolicy,
    config: MediapmSecretPolicy,
) -> InstanceKeySecretPolicy {
    InstanceKeySecretPolicy {
        use_secret: operator.use_secret && config.use_secret,
        require_generated_format: operator.require_generated_format
            && config.require_generated_format,
        force_generate: operator.force_generate,
        force_disable: operator.force_disable,
    }
}

/// Records the boot's non-secret verifier in the conductor state file.
///
/// An existing state keeps its recorded instances; only the verifier is
/// replaced. A fresh state is created with that verifier so the first later
/// save cannot silently drop it. Older state versions need the CAS-aware
/// decoder; the direct JSON reader rejects V1 by design.
///
/// # Errors
///
/// Returns an I/O or decode error when the state file cannot be read or
/// written, or a conductor error when its bytes cannot be encoded or migrated.
async fn persist_boot_verifier<C: CasApi>(
    path: &std::path::Path,
    cas: &C,
    verifier: Option<KeyedHash>,
    conductor_schemas_dir: &std::path::Path,
) -> Result<(), MediaPmError> {
    let mut state = match std::fs::read(path) {
        Ok(bytes) => {
            decode_state_json_with_cas(cas, &bytes).await.map_err(MediaPmError::Conductor)?
        }
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => ConductorState::new_empty(),
        Err(source) => {
            return Err(MediaPmError::Io {
                operation: "reading conductor state at boot".to_string(),
                path: path.to_path_buf(),
                source,
            });
        }
    };
    state.instance_key_secret_verifier = verifier;
    let schema_file = conductor_schemas_dir.join("conductor-state").join("v7.schema.json");
    let schema_ref = mediapm_utils::path::relative_json_ref(path, &schema_file);
    let bytes = encode_state_json(&state, Some(schema_ref)).map_err(MediaPmError::Conductor)?;
    mediapm_utils::fs::write_bytes_if_changed(path, &bytes).map_err(|source| MediaPmError::Io {
        operation: "persisting the boot verifier".to_string(),
        path: path.to_path_buf(),
        source,
    })
}

/// Exports process env consumed by payload-tool step inputs.
///
/// `MEDIAPM_TAGGER_CACHE_DIR` and `MEDIAPM_AUTH_FILE` are bound in synthesis as
/// `${env.*}` references (never instance-key material). The conductor resolves
/// `${env.*}` from the host process environment, so export both before any
/// conductor load or run. The auth path is absolutized so a `--root .` run
/// still hands the payload an unambiguous host path (R51).
fn export_payload_env(effective_paths: &MediaPmPaths) -> Result<(), MediaPmError> {
    let auth_file =
        std::path::absolute(&effective_paths.auth_file).map_err(|source| MediaPmError::Io {
            operation: "absolutizing the auth-file path for payload env export".to_string(),
            path: effective_paths.auth_file.clone(),
            source,
        })?;
    let cache_index_schema_file = effective_paths.schema_export_dir.as_ref().map(|schema_dir| {
        schema_dir.join("cache-media-tagger-network-index").join("v1.schema.json")
    });
    // SAFETY: single deterministic process-global values; callers needing
    // isolation hold the process-env lock.
    unsafe {
        std::env::set_var(
            "MEDIAPM_TAGGER_CACHE_DIR",
            effective_paths.workspace_media_tagger_cache_dir(),
        );
        std::env::set_var("MEDIAPM_AUTH_FILE", auth_file);
        if let Some(cache_index_schema_file) = cache_index_schema_file {
            std::env::set_var("MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE", cache_index_schema_file);
        } else {
            std::env::remove_var("MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE");
        }
    }
    Ok(())
}

/// Resolves the workspace CAS store used for tool payload import and materialization.
pub(crate) trait WorkspaceProvisioningCas:
    CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + Sized + 'static
{
    async fn workspace_provisioning_cas(
        conductor: &Conductor<Self>,
        effective_paths: &MediaPmPaths,
    ) -> Result<Arc<FileSystemCas>, MediaPmError>;
}

impl WorkspaceProvisioningCas for FileSystemCas {
    fn workspace_provisioning_cas(
        conductor: &Conductor<Self>,
        _effective_paths: &MediaPmPaths,
    ) -> impl std::future::Future<Output = Result<Arc<FileSystemCas>, MediaPmError>> {
        std::future::ready(Ok(Arc::clone(conductor.cas())))
    }
}

impl WorkspaceProvisioningCas for InMemoryCas {
    async fn workspace_provisioning_cas(
        _conductor: &Conductor<Self>,
        effective_paths: &MediaPmPaths,
    ) -> Result<Arc<FileSystemCas>, MediaPmError> {
        open_workspace_cas_store(effective_paths).await
    }
}

/// Tracks whether an awaited [`MediaPmService::shutdown`] has completed.
#[derive(Debug, Default)]
struct ServiceShutdownState {
    /// Set only after the conductor shutdown future resolves successfully.
    complete: AtomicBool,
}

impl ServiceShutdownState {
    /// Returns true when shutdown has completed successfully.
    fn is_complete(&self) -> bool {
        self.complete.load(Ordering::Acquire)
    }

    /// Records successful shutdown completion.
    fn mark_complete(&self) {
        self.complete.store(true, Ordering::Release);
    }
}

/// Composes CAS + Conductor into the media-facing API and CLI scaffold.
///
/// Type parameter `Cas` selects the content-addressed store backend.
/// Generic code uses [`MediaPmService<Cas>`]; concrete filesystem and
/// in-memory variants have convenience constructors.
///
/// # Type parameters
///
/// * `Cas` — The CAS backend. Must implement [`CasApi`] + [`CasMaintenanceApi`] + [`ConstraintApi`] + `Send + Sync + 'static`.
pub struct MediaPmService<Cas: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static> {
    /// Conductor instance bound to this service's workspace.
    conductor: Conductor<Cas>,
    /// Resolved filesystem paths for this workspace.
    paths: MediaPmPaths,
    /// Runtime storage overrides passed at construction.
    runtime_storage_overrides: MediaRuntimeStorage,
    /// Persistent local-source metadata cache (`<runtime>/cache/mediapm`).
    ///
    /// Shared as one handle across the service's lifetime: the materializer
    /// probes through it during sync, and two instances over one file would
    /// each rewrite the file from their own map, so the last flush would drop
    /// the other's entries.
    metadata_cache: Arc<MetadataCache>,
    /// Records whether the awaited shutdown has completed.
    shutdown_state: ServiceShutdownState,
}

/// Converts a resolved path into an explicit override path, if any.
fn pathbuf_to_opt(p: mediapm_utils::Value::Resolved<PathBuf>) -> Option<PathBuf> {
    if p.is_explicit() { Some(p.into_value()) } else { None }
}

/// Turns a caller-supplied phase budget into a deadline.
///
/// A budget no instant can represent is a caller error, reported rather than
/// clamped to a shorter deadline or panicked on.
fn phase_deadline(budget: std::time::Duration) -> Result<PhaseDeadline, MediaPmError> {
    PhaseDeadline::new(budget).ok_or_else(|| {
        MediaPmError::Workflow(format!(
            "sync phase budget {budget:?} is too large to represent as a deadline"
        ))
    })
}

/// One managed workflow's progress screen and overall bar.
///
/// Opened fresh for every workflow and joined after its run: a terminal allows
/// exactly one live screen, and a bar reused across runs would carry the
/// previous run's finished status and position into the next.
struct WorkflowScreen {
    /// The screen the conductor's workflow and worker rows draw into.
    group: Option<Arc<dyn ProgressScreenApi + Send + Sync>>,
    /// The overall aggregate row at the screen's bottom slot.
    overall: Option<Arc<dyn ProgressBarApi>>,
}

impl WorkflowScreen {
    /// Opens a workflow screen and its overall bar on `terminal`.
    ///
    /// The overall bar starts Active at zero with the placeholder total the
    /// conductor replaces by the run's step count, so it shares nothing with
    /// an earlier workflow's bar.
    ///
    /// # Panics
    ///
    /// Panics when another screen is already live on `terminal`; the previous
    /// workflow's screen must be [closed](Self::close) first.
    fn open(terminal: &ProgressTerminal) -> Self {
        let (group, overall) = terminal.screen().with_overall("running workflows", 1).build();
        Self { group: Some(Arc::new(group)), overall: Some(Arc::new(overall)) }
    }

    /// The screen, handed to the conductor's run options.
    fn group(&self) -> Option<Arc<dyn ProgressScreenApi + Send + Sync>> {
        self.group.clone()
    }

    /// The overall bar, handed to the conductor's run options.
    fn overall(&self) -> Option<Arc<dyn ProgressBarApi>> {
        self.overall.clone()
    }

    /// Finishes the overall bar red after a failed run, then joins the screen.
    ///
    /// The facade finishes the bar after its state save on a run that reached
    /// it: green for a clean run, red when steps failed. This covers only a
    /// failure before that point, and only when the bar is still unfinished, so
    /// exactly one owner finishes it. Joining after the finish keeps a live
    /// draw target from outliving the run.
    fn close(&self, run_failed: bool) {
        if run_failed
            && let Some(ref bar) = self.overall
            && !bar.is_finished()
        {
            bar.finish_error();
        }
        if let Some(ref group) = self.group {
            group.join();
        }
    }
}

/// Joins a phase's progress screen and propagates its result.
///
/// A phase can return an error with its overall row still live (an error before
/// the row's owner finished it). Finishing it red here first keeps the joined
/// screen from showing an abandoned row, and the guard leaves a row the phase
/// already finished with its own terminal status. The join runs before the `?`
/// at every call site, so an error path releases the draw target instead of
/// leaking a live screen.
fn join_phase_screen<T, S: ProgressScreenApi + ?Sized>(
    result: Result<T, MediaPmError>,
    overall: Option<&dyn ProgressBarApi>,
    screen: Option<&S>,
) -> Result<T, MediaPmError> {
    if result.is_err()
        && let Some(bar) = overall
        && !bar.is_finished()
    {
        bar.finish_error();
    }
    if let Some(screen) = screen {
        screen.join();
    }
    result
}

/// What one tool phase answers: its summary and the generated conductor
/// document it finished with.
///
/// The document is the file's content, so the workflow phase that follows can
/// run from it instead of reading and evaluating the file again.
struct ToolsPhaseOutcome {
    /// Counts and notices the phase reports to the caller.
    summary: ToolsSyncSummary,
    /// Generated document as the phase last saved it.
    generated_doc: NickelDocument,
}

fn metadata_cache_schema_ref(paths: &MediaPmPaths) -> Option<String> {
    paths.schema_export_dir.as_ref().map(|d| {
        mediapm_utils::path::relative_json_ref(
            &paths.workspace_mediapm_cache_dir().join("metadata.json"),
            &d.join("cache-workspace-metadata").join("v2.schema.json"),
        )
    })
}

#[expect(
    private_bounds,
    reason = "WorkspaceProvisioningCas is an internal workspace-provisioning seam and widening its visibility is outside this cleanup"
)]
impl<Cas: WorkspaceProvisioningCas + CasApi + CasMaintenanceApi + Send + Sync + Sized + 'static>
    MediaPmService<Cas>
{
    /// Creates a new service instance with the given conductor and paths.
    ///
    /// Runtime storage overrides default to [`MediaRuntimeStorage::default()`].
    #[must_use]
    pub fn new(conductor: Conductor<Cas>, paths: MediaPmPaths) -> Self {
        let metadata_cache = Arc::new(MetadataCache::open_with_ttl_and_schema(
            &paths.workspace_mediapm_cache_dir(),
            crate::metadata_cache::METADATA_CACHE_ENTRY_TTL_SECONDS,
            metadata_cache_schema_ref(&paths),
        ));
        Self {
            conductor,
            paths,
            runtime_storage_overrides: MediaRuntimeStorage::default(),
            metadata_cache,
            shutdown_state: ServiceShutdownState::default(),
        }
    }

    /// Creates a new service instance with explicit runtime storage overrides.
    #[must_use]
    pub fn new_with_runtime_storage_overrides(
        conductor: Conductor<Cas>,
        paths: MediaPmPaths,
        runtime_storage_overrides: MediaRuntimeStorage,
    ) -> Self {
        let metadata_ttl = *runtime_storage_overrides.mediapm.metadata_cache_ttl_seconds.value();
        Self::new_with_runtime_storage_overrides_and_metadata_ttl(
            conductor,
            paths,
            runtime_storage_overrides,
            metadata_ttl,
        )
    }

    /// Creates a service whose metadata cache expires after `metadata_ttl_seconds`.
    ///
    /// The boot that resolved the document passes its merged
    /// `mediapm.metadata_cache_ttl_seconds` here, so the cache's
    /// expiry is the document's policy rather than the built-in default.
    #[must_use]
    fn new_with_runtime_storage_overrides_and_metadata_ttl(
        conductor: Conductor<Cas>,
        paths: MediaPmPaths,
        runtime_storage_overrides: MediaRuntimeStorage,
        metadata_ttl_seconds: u64,
    ) -> Self {
        let metadata_cache = Arc::new(MetadataCache::open_with_ttl_and_schema(
            &paths.workspace_mediapm_cache_dir(),
            metadata_ttl_seconds,
            metadata_cache_schema_ref(&paths),
        ));
        Self {
            conductor,
            paths,
            runtime_storage_overrides,
            metadata_cache,
            shutdown_state: ServiceShutdownState::default(),
        }
    }

    /// Returns a shared reference to the paths layout.
    #[must_use]
    pub fn paths(&self) -> &MediaPmPaths {
        &self.paths
    }

    /// Returns a shared reference to the conductor.
    #[must_use]
    pub fn conductor(&self) -> &Conductor<Cas> {
        &self.conductor
    }

    /// Quiesces the conductor owned by this service.
    ///
    /// This method is idempotent after a successful shutdown. A failed
    /// shutdown does not mark completion, so the caller can retry.
    ///
    /// # Errors
    ///
    /// Returns the conductor shutdown error unchanged.
    pub async fn shutdown(&self) -> Result<(), MediaPmError> {
        if self.shutdown_state.is_complete() {
            return Ok(());
        }
        self.conductor.shutdown().await?;
        self.shutdown_state.mark_complete();
        Ok(())
    }

    /// Returns a shared reference to the runtime storage overrides.
    #[must_use]
    pub fn runtime_storage_overrides(&self) -> &MediaRuntimeStorage {
        &self.runtime_storage_overrides
    }

    /// Resolves effective paths by applying runtime storage overrides on top
    /// of the base paths.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Io`] if the document cannot be read, or
    /// [`MediaPmError::Serialization`] if it cannot be parsed.
    pub fn resolve_effective_paths(&self) -> Result<MediaPmPaths, MediaPmError> {
        let merged = self.resolve_effective_runtime_storage()?;
        Ok(self.resolve_effective_paths_from(&merged))
    }

    /// Applies already-resolved runtime storage to the base paths.
    ///
    /// The half of [`Self::resolve_effective_paths`] that needs no document
    /// evaluation, for callers that already hold the merged storage: a sync
    /// resolves the document once and derives both the storage and the paths
    /// from it instead of re-evaluating `mediapm.ncl` per derivation.
    #[must_use]
    fn resolve_effective_paths_from(&self, merged: &MediaRuntimeStorage) -> MediaPmPaths {
        let p = &merged.paths;
        let overrides = MediaPmPathOverrides {
            mediapm_dir: pathbuf_to_opt(p.mediapm_dir.clone()),
            mediapm_hierarchy_root_dir: pathbuf_to_opt(p.mediapm_hierarchy_root_dir.clone()),
            mediapm_state_config_file: pathbuf_to_opt(p.mediapm_state_config_file.clone()),
            mediapm_schemas_dir: pathbuf_to_opt(p.mediapm_schemas_dir.clone())
                .map_or(MediapmSchemasDirOverride::Default, MediapmSchemasDirOverride::Path),
            mediapm_env_generated_file: pathbuf_to_opt(p.mediapm_env_generated_file.clone()),
            mediapm_generated_conductor_config_file: pathbuf_to_opt(
                p.mediapm_generated_conductor_config_file.clone(),
            ),
            mediapm_auth_file: pathbuf_to_opt(merged.auth.file.clone()),
            mediapm_cache_dir: pathbuf_to_opt(p.mediapm_cache_dir.clone()),
            conductor_config_file: pathbuf_to_opt(p.conductor_config_file.clone()),
            conductor_schemas_dir: pathbuf_to_opt(p.conductor_schemas_dir.clone()),
            conductor_state_config_file: pathbuf_to_opt(p.conductor_state_config_file.clone()),
            conductor_env_file: pathbuf_to_opt(p.conductor_env_file.clone()),
            conductor_env_example_file: pathbuf_to_opt(p.conductor_env_example_file.clone()),
            conductor_gitignore_file: pathbuf_to_opt(p.conductor_gitignore_file.clone()),
            conductor_step_outputs_dir: pathbuf_to_opt(p.conductor_step_outputs_dir.clone()),
            conductor_provisioned_tools_dir: pathbuf_to_opt(
                p.conductor_provisioned_tools_dir.clone(),
            ),
            conductor_cache_dir: pathbuf_to_opt(p.conductor_cache_dir.clone()),
            cas_store_dir: pathbuf_to_opt(p.cas_store_dir.clone()),
        };
        self.paths.with_overrides(&overrides)
    }

    /// Resolves effective runtime storage by merging config-declared values
    /// with service-level overrides.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Io`] if the document cannot be read, or
    /// [`MediaPmError::Serialization`] if it cannot be parsed.
    pub fn resolve_effective_runtime_storage(&self) -> Result<MediaRuntimeStorage, MediaPmError> {
        let effective_paths = MediaPmPaths::from_root(&self.paths.root_dir);
        // A resolver must not create the document it reads: the runtime root it
        // would write into is a default this call exists to override. A missing
        // document has the default meaning, and the constructor is the one place
        // that bootstraps the file.
        let doc = if effective_paths.mediapm_ncl.exists() {
            load_mediapm_document(&effective_paths.mediapm_ncl)?
        } else {
            MediaPmDocument::default()
        };
        Ok(self.resolve_effective_runtime_storage_from(&doc))
    }

    /// Merges one already-loaded document's runtime storage with the service
    /// overrides.
    ///
    /// The half of [`Self::resolve_effective_runtime_storage`] that needs no
    /// document evaluation. The document is a value here, so a caller that
    /// loaded it once can derive storage and paths repeatedly without paying
    /// for another Nickel evaluation.
    fn resolve_effective_runtime_storage_from(&self, doc: &MediaPmDocument) -> MediaRuntimeStorage {
        let effective_paths = MediaPmPaths::from_root(&self.paths.root_dir);
        // Tools now live at the document level (not inside runtime).
        // Populate runtime.tools so merge_runtime_storage sees them.
        let mut runtime = doc.runtime_value();
        runtime.tools = doc.tools_map().clone();
        // doc.runtime is the boundary (grouped, Raw) representation;
        // resolve it into the typed MediaRuntimeStorage before merging.
        let base_paths = RuntimeBasePaths {
            workspace_root: self.paths.root_dir.clone(),
            mediapm_dir: effective_paths.runtime_root.clone(),
        };
        let resolved_doc_runtime = versions::resolve_runtime_storage(&runtime, &base_paths);
        merge_runtime_storage(&resolved_doc_runtime, &self.runtime_storage_overrides)
    }

    /// Checks whether a logical tool for the given media id requires a sync.
    ///
    /// Returns `true` if the tool is missing from the state's managed tool
    /// registry or its canonical version does not match the provider-resolved
    /// version.
    ///
    /// A recorded canonical version that matches is still not enough for a
    /// fetched tool: an empty content map there means the payload never landed,
    /// so the tool is asked to sync again. The conductor's `import` builtin has
    /// no payload by design, so its empty map never triggers a sync on its own.
    ///
    /// A cache root another handle still holds open, and a provider lookup that
    /// fails, both answer `true` as well: the question is a point-in-time one,
    /// and "could not tell" leans towards syncing rather than failing the
    /// caller's sync. A cache root that cannot be located at all is the
    /// different case: nothing is contending to explain it, so it is reported
    /// as an error.
    ///
    /// The document is resolved before the registry check, so a document that
    /// cannot be read is reported even for a tool with no recorded entry: that
    /// case used to answer `true` without ever reading it. Reporting the broken
    /// document is deliberate, the same way the cache-root case above reports
    /// what it cannot determine instead of guessing.
    ///
    /// # Panics
    ///
    /// Panics on an internal invariant violation: a `tool_id` declared in
    /// `effective.tools` at the `is_none()` guard must still be present at
    /// the later `unwrap()`.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError`] when effective runtime storage resolution or
    /// verify-on-read validation fails, or when no cache root is configured
    /// and the platform default tool cache root cannot be determined.
    pub async fn logical_tool_requires_sync(
        &self,
        tool_id: &str,
        state: &MediaPmState,
        cache_ttls: CacheTtls,
    ) -> Result<bool, MediaPmError> {
        let effective = self.resolve_effective_runtime_storage()?;
        let auth_file = self.resolve_effective_paths_from(&effective).auth_file;
        self.logical_tool_requires_sync_with(tool_id, state, &effective, &auth_file, cache_ttls)
            .await
    }

    /// Checks one logical tool against already-resolved storage and paths.
    ///
    /// The half of [`Self::logical_tool_requires_sync`] that needs no document
    /// evaluation, so a caller checking every tool resolves the document once
    /// rather than once per tool.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError`] when verify-on-read validation fails or when
    /// no cache root is configured and the platform default cannot be
    /// determined.
    async fn logical_tool_requires_sync_with(
        &self,
        tool_id: &str,
        state: &MediaPmState,
        effective: &MediaRuntimeStorage,
        auth_file: &Path,
        cache_ttls: CacheTtls,
    ) -> Result<bool, MediaPmError> {
        // Pick the latest-deployed entry for this tool, not merely the last in
        // array order, because the recorded order is not a deployment-order
        // guarantee.
        if let Some(existing) = state
            .managed_tools
            .iter()
            .filter(|e| e.tool_id == tool_id)
            .max_by_key(|e| e.deployed_at)
        {
            let desired = effective.tools.get(tool_id);
            // If no desired requirement is declared, the tool is considered
            // up-to-date when present in state.
            if desired.is_none() {
                return Ok(false);
            }
            // Authenticate the provider lookup with the stored GitHub
            // credential, exactly as the sync path does. A malformed auth
            // file is an error, never a silent anonymous request.
            let github_token = crate::auth::github::credentials(auth_file)
                .map_err(|error| {
                    MediaPmError::Workflow(format!(
                        "reading the GitHub credential from {}: {error}",
                        auth_file.display()
                    ))
                })?
                .map(|credential| credential.token);
            // A point-in-time check has no report to warn into, so it discards
            // the rejection record: a rejected token falls back to anonymous,
            // exactly as the sync path does.
            let github_auth = github_token.as_deref().map(crate::tools::provider::GitHubAuth::new);
            // Resolve the canonical version from the provider and compare
            // against the recorded canonical_version in state. Use the SAME
            // cache root the sync path uses so the resolved canonical_version
            // matches what was recorded during sync (a divergent default
            // cache would produce a spurious mismatch warning).
            let global_paths = crate::global::ensure_global_directory_layout_with_overrides(
                effective.user_cache_dir_override.as_deref(),
                effective.user_config_dir_override.as_deref(),
            )
            .map_err(|e| MediaPmError::Workflow(e.to_string()))?;
            let cache_root = global_paths.user_cache_dir;
            // A warning check is a point-in-time read: it resolves metadata and
            // returns, so the 24-hour background prune loop a normal open
            // starts would only hold the store's lock past this call. Opening
            // without that background loop means the cache's drop releases the
            // lock immediately, which lets the next check in the same process
            // open the same store without contending with a lingering task.
            let cache = match crate::global::open_user_tool_cache(
                &cache_root,
                cache_ttls,
                effective,
            )
            .await
            {
                Ok(cache) => ToolDownloadCache::from_cache(cache),
                Err(error) => {
                    // The store's directory lock refuses a second open, so this
                    // is what a sibling handle on the same cache root looks
                    // like: transient, and not the caller's failure. The
                    // provider arm below already answers this point-in-time
                    // question with "requires sync" when it cannot resolve, so
                    // an unopenable cache answers the same way and still names
                    // the tool in the log.
                    tracing::warn!(
                        "the tool download cache for '{tool_id}' could not be opened, so the tool is reported as requiring sync: {error}"
                    );
                    return Ok(true);
                }
            };
            // Resolve with the tool's own version target so a tag-pinned
            // tool's canonical version is compared against the pinned
            // release, not against whatever is currently latest.
            match crate::tools::provider::resolve_tool_fetch(
                tool_id,
                &VersionSpec::from(&desired.unwrap().version_spec_value()),
                Some((&cache, TOOL_METADATA_DOMAIN)),
                github_auth.as_ref(),
            )
            .await
            {
                Ok((_, metadata)) => {
                    let resolved_canonical_version = metadata.canonical_version;
                    // Build live_state from managed tools and compute composite
                    // canonical_version for apples-to-apples comparison. The
                    // dep segments come from the stored live state (the deps'
                    // last-synced versions), mirroring the gate-published
                    // versions the pool used when the composite was recorded.
                    let live_state =
                        crate::conductor_bridge::sync::index_managed_tools(&state.managed_tools);
                    let dep_segments = crate::conductor_bridge::sync::dep_segments_from_live_state(
                        tool_id,
                        desired.unwrap(),
                        &live_state,
                    );
                    let expected_composite =
                        crate::conductor_bridge::sync::compute_composite_canonical_version(
                            &resolved_canonical_version,
                            tool_id,
                            desired.unwrap(),
                            &dep_segments,
                        );
                    // An empty content map means two different things: a
                    // builtin has no payload to map, so its record stays empty
                    // by design, while a fetched tool with no map has not
                    // fetched its bytes yet.
                    Ok(existing.canonical_version != expected_composite
                        || (existing.content_map_hash.is_empty()
                            && !tool_id.eq_ignore_ascii_case("import")))
                }
                Err(_) => {
                    // Conservatively recommend sync on provider resolution failure.
                    Ok(true)
                }
            }
        } else {
            Ok(true) // missing from state's managed tool registry → requires sync
        }
    }

    /// Collects tool ids that require a sync based on state comparison.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError`] when effective runtime storage resolution or
    /// an individual tool sync check fails.
    pub async fn collect_tools_requiring_sync(
        &self,
        state: &MediaPmState,
        cache_ttls: CacheTtls,
    ) -> Result<Vec<String>, MediaPmError> {
        let effective = self.resolve_effective_runtime_storage()?;
        let auth_file = self.resolve_effective_paths_from(&effective).auth_file;
        self.collect_tools_requiring_sync_with(state, &effective, &auth_file, cache_ttls).await
    }

    /// Collects tool ids that require a sync against already-resolved storage.
    ///
    /// The half of [`Self::collect_tools_requiring_sync`] that needs no
    /// document evaluation, for a caller that resolved the document once.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError`] when an individual tool sync check fails.
    async fn collect_tools_requiring_sync_with(
        &self,
        state: &MediaPmState,
        effective: &MediaRuntimeStorage,
        auth_file: &Path,
        cache_ttls: CacheTtls,
    ) -> Result<Vec<String>, MediaPmError> {
        let mut needing_sync = Vec::new();
        for tool_id in effective.tools.keys() {
            #[cfg(test)]
            hint_resolutions::record();
            if self
                .logical_tool_requires_sync_with(tool_id, state, effective, auth_file, cache_ttls)
                .await?
            {
                needing_sync.push(tool_id.clone());
            }
        }
        Ok(needing_sync)
    }

    /// Appends a warning message when tools require syncing.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Io`] if the document cannot be read, or
    /// [`MediaPmError::Serialization`] if it cannot be parsed.
    pub async fn append_tool_sync_hint_warning(
        &self,
        warnings: &mut Vec<String>,
        state: &MediaPmState,
        cache_ttls: CacheTtls,
    ) -> Result<(), MediaPmError> {
        let effective = self.resolve_effective_runtime_storage()?;
        let auth_file = self.resolve_effective_paths_from(&effective).auth_file;
        self.append_tool_sync_hint_warning_with(warnings, state, &effective, &auth_file, cache_ttls)
            .await
    }

    /// Whether a completed tool phase leaves the sync hint anything to check.
    ///
    /// The phase reconciles every declared tool: it deploys what changed and
    /// records the resolved identity of what it skipped. A phase that deployed
    /// nothing new therefore leaves no tool behind that requires sync, and
    /// re-resolving each one would only reopen the download cache to reach the
    /// answer the phase already recorded.
    fn tool_phase_leaves_sync_hint_work(report: &ToolsSyncSummary) -> bool {
        report.added_tools + report.updated_tools + report.failed_tools > 0
    }

    /// Appends the tool-sync hint against already-resolved storage and paths.
    ///
    /// The half of [`Self::append_tool_sync_hint_warning`] that needs no
    /// document evaluation, for a sync that already holds both.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError`] when an individual tool sync check fails.
    async fn append_tool_sync_hint_warning_with(
        &self,
        warnings: &mut Vec<String>,
        state: &MediaPmState,
        effective: &MediaRuntimeStorage,
        auth_file: &Path,
        cache_ttls: CacheTtls,
    ) -> Result<(), MediaPmError> {
        let needing_sync =
            self.collect_tools_requiring_sync_with(state, effective, auth_file, cache_ttls).await?;
        if !needing_sync.is_empty() {
            warnings.push(format!(
                "tools require sync before library sync: {}",
                needing_sync.join(", ")
            ));
        }
        Ok(())
    }

    /// Adds one online media source and saves the document.
    ///
    /// This is a convenience wrapper around
    /// [`add_media_source_with_position`](Self::add_media_source_with_position)
    /// that inserts at the end.
    ///
    /// # Errors
    ///
    /// Delegates to [`add_media_source_with_position`](Self::add_media_source_with_position).
    pub fn add_media_source(
        &mut self,
        media_source: &MediaSourceSpec,
        media_id: String,
        uri: &Url,
        title: Option<&str>,
        description: Option<&str>,
    ) -> Result<(), MediaPmError> {
        self.add_media_source_with_position(
            media_source,
            media_id,
            uri,
            title,
            description,
            AddInsertPosition::End,
            false,
        )
    }

    /// Adds one online media source with caller-supplied metadata and saves
    /// the document.
    ///
    /// All metadata is caller-supplied: the non-empty `title` and
    /// `description` overrides are applied to a clone of `media_source`, and
    /// the entry is then inserted into the document's `media` map under
    /// `media_id` and saved. This function reads neither the filesystem nor
    /// the network, and it does not touch the hierarchy.
    ///
    /// The `uri` is validated against the supported source schemes before
    /// anything is written; `position` exists for interface symmetry with
    /// [`add_local_source_with_position`](Self::add_local_source_with_position)
    /// and is not read here. A caller derives `media_id` from the URI before
    /// calling (see `media_id_from_uri`), and the entry's order in the
    /// document follows its `media_id` key rather than the requested
    /// position.
    ///
    /// When `media_id` is already present, `overwrite` replaces the existing
    /// entry and drops its hierarchy nodes; otherwise the call fails.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::InvalidSource`] when `uri`'s scheme is
    /// unsupported, [`MediaPmError::Workflow`] if `media_id` already exists
    /// and `overwrite` is unset, or if the document cannot be saved.
    #[expect(
        clippy::too_many_arguments,
        clippy::needless_pass_by_value,
        reason = "public API entrypoint with CLI-parity parameter surface; underscore-prefixed args are accepted for interface symmetry"
    )]
    pub fn add_media_source_with_position(
        &mut self,
        media_source: &MediaSourceSpec,
        media_id: String,
        uri: &Url,
        title: Option<&str>,
        description: Option<&str>,
        _position: AddInsertPosition,
        overwrite: bool,
    ) -> Result<(), MediaPmError> {
        validate_source_uri(uri)?;
        let effective_paths = self.resolve_effective_paths()?;
        let mut document =
            crate::service_standalone::ensure_and_load_mediapm_document(&effective_paths)?;

        if document.media_map().contains_key(&media_id) {
            if overwrite {
                document.media_map_mut().remove(&media_id);
                let _ =
                    remove_hierarchy_nodes_by_media_id(document.hierarchy_list_mut(), &media_id);
            } else {
                return Err(MediaPmError::Workflow(format!(
                    "media source '{media_id}' already exists in config",
                )));
            }
        }

        // Build the source spec from the provided template and metadata.
        let mut source = media_source.clone();
        if let Some(t) = title.filter(|s| !s.is_empty()) {
            source.title = mediapm_utils::Value::Raw::Stated(t.to_string());
        }
        if let Some(d) = description.filter(|s| !s.is_empty()) {
            source.description = mediapm_utils::Value::Raw::Stated(d.to_string());
        }
        source.validate_identifier_intents().map_err(MediaPmError::Workflow)?;

        document.media_map_mut().insert(media_id.clone(), source);

        // Save the document.
        save_mediapm_document(&effective_paths.mediapm_ncl, &document)?;

        Ok(())
    }

    /// Adds one local media source, auto-resolving metadata, and saves the
    /// document.
    ///
    /// This is a convenience wrapper around
    /// [`add_local_source_with_position`](Self::add_local_source_with_position)
    /// that inserts at the end.
    ///
    /// # Errors
    ///
    /// Delegates to [`add_local_source_with_position`](Self::add_local_source_with_position).
    pub async fn add_local_source(
        &mut self,
        path: &Path,
        ffprobe_command: &str,
        media_id: Option<String>,
        position: AddInsertPosition,
    ) -> Result<String, MediaPmError> {
        self.add_local_source_with_position(
            path,
            ffprobe_command,
            media_id,
            position,
            false,
            crate::config::MediaIdentifiers::default(),
        )
        .await
    }

    /// Adds one local media source at the given position, auto-resolving
    /// metadata via ffprobe, and saves the document.
    ///
    /// Stages the file's bytes in the store and names the hash they resolve
    /// to, then builds default media steps and metadata entries. The staging
    /// happens in the same call as the naming because a name whose bytes are
    /// absent is a source that fails at its first sync, and the hash comes
    /// from the store's own write so the name and the bytes cannot diverge.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Io`] if the file cannot be read,
    /// [`MediaPmError::Workflow`] if the bytes cannot be stored or the media
    /// id already exists, and the metadata probe's error when ffprobe fails.
    pub async fn add_local_source_with_position(
        &mut self,
        path: &Path,
        ffprobe_command: &str,
        media_id: Option<String>,
        _position: AddInsertPosition,
        overwrite: bool,
        identifiers: crate::config::MediaIdentifiers,
    ) -> Result<String, MediaPmError> {
        let effective_paths = self.resolve_effective_paths()?;
        let mut document =
            crate::service_standalone::ensure_and_load_mediapm_document(&effective_paths)?;

        let bytes = std::fs::read(path).map_err(|e| MediaPmError::Io {
            operation: "reading local file for media add".to_string(),
            path: path.to_path_buf(),
            source: e,
        })?;
        let hash = self.conductor.cas().put(bytes.into()).await.map_err(|error| {
            MediaPmError::Workflow(format!("storing a local media source: {error}"))
        })?;
        let resolved_media_id =
            media_id.filter(|s| !s.is_empty()).unwrap_or_else(|| media_id_from_local_path(&hash));

        if document.media_map().contains_key(&resolved_media_id) {
            if overwrite {
                document.media_map_mut().remove(&resolved_media_id);
                let _ = remove_hierarchy_nodes_by_media_id(
                    document.hierarchy_list_mut(),
                    &resolved_media_id,
                );
            } else {
                return Err(MediaPmError::Workflow(format!(
                    "media source '{resolved_media_id}' already exists in config",
                )));
            }
        }

        // Fetch metadata via ffprobe (cache hit skips the probe).
        let effective = self.resolve_effective_runtime_storage()?;
        let env_pairs = crate::child_env::host_inherited_env_pairs(
            effective.conductor.environment.platform_inherited_env_vars.value(),
        );
        let metadata = fetch_local_source_metadata(
            path,
            ffprobe_command,
            Some(self.metadata_cache.as_ref()),
            &env_pairs,
        )?;
        let title = Some(metadata.title.as_str());
        let description = Some(metadata.description.as_str());

        // Build default steps.
        let hash_text = hash.to_hex();
        let steps = local_source_default_steps(&hash_text);

        let source = MediaSourceSpec {
            title: mediapm_utils::Value::Raw::Stated(
                title.filter(|s| !s.is_empty()).map(str::to_string).unwrap_or_default(),
            ),
            description: mediapm_utils::Value::Raw::Stated(
                description.filter(|s| !s.is_empty()).map(str::to_string).unwrap_or_default(),
            ),
            artist: mediapm_utils::Value::Raw::Stated(String::new()),
            identifiers: mediapm_utils::Value::Raw::Stated(identifiers),
            metadata: mediapm_utils::Value::Raw::Missing,
            variant_hashes: mediapm_utils::Value::Raw::Missing,
            steps: mediapm_utils::Value::Raw::Stated(steps),
        };
        source.validate_identifier_intents().map_err(MediaPmError::Workflow)?;

        document.media_map_mut().insert(resolved_media_id.clone(), source);

        // Also insert a hierarchy preset node for this source.
        if let Some(preset_node) = document.hierarchy_list_mut().first_mut() {
            // Append the media folder node to the first root folder.
            let media_node = crate::hierarchy::local_hierarchy_media_children();
            match preset_node.children.as_stated_mut() {
                Some(children) => children.extend(media_node),
                None => {
                    preset_node.children = mediapm_utils::Value::Raw::Stated(media_node);
                }
            }
        }

        save_mediapm_document(&effective_paths.mediapm_ncl, &document)?;

        Ok(resolved_media_id)
    }

    /// Adds a hierarchy preset node at the given position and saves the
    /// document.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Workflow`] if the preset node id already
    /// exists.
    pub fn add_media_hierarchy_preset_with_position(
        &mut self,
        preset: MediaHierarchyPreset,
        position: AddInsertPosition,
    ) -> Result<(), MediaPmError> {
        let effective_paths = self.resolve_effective_paths()?;
        let mut document =
            crate::service_standalone::ensure_and_load_mediapm_document(&effective_paths)?;

        insert_hierarchy_preset_node(document.hierarchy_list_mut(), preset, position)?;

        save_mediapm_document(&effective_paths.mediapm_ncl, &document)?;
        Ok(())
    }

    /// Adds a hierarchy preset node at the end and saves the document.
    ///
    /// # Errors
    ///
    /// Delegates to
    /// [`add_media_hierarchy_preset_with_position`](Self::add_media_hierarchy_preset_with_position).
    pub fn add_media_hierarchy_preset(
        &mut self,
        preset: MediaHierarchyPreset,
    ) -> Result<(), MediaPmError> {
        self.add_media_hierarchy_preset_with_position(preset, AddInsertPosition::End)
    }

    /// Removes one media source by id and saves the document.
    ///
    /// Also removes any hierarchy nodes referencing this media id.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Workflow`] if the media id does not exist.
    pub fn remove_media_source(&mut self, media_id: &str) -> Result<(), MediaPmError> {
        let effective_paths = self.resolve_effective_paths()?;
        let mut document =
            crate::service_standalone::ensure_and_load_mediapm_document(&effective_paths)?;

        if document.media_map_mut().remove(media_id).is_none() {
            return Err(MediaPmError::Workflow(format!("media source '{media_id}' not found")));
        }

        // Remove hierarchy nodes that reference this media id.
        let _ = remove_hierarchy_nodes_by_media_id(document.hierarchy_list_mut(), media_id);

        save_mediapm_document(&effective_paths.mediapm_ncl, &document)?;

        Ok(())
    }

    /// Removes one hierarchy preset node by id and saves the document.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Workflow`] if the node id is not found.
    pub fn remove_media_hierarchy_preset(&mut self, node_id: &str) -> Result<(), MediaPmError> {
        let effective_paths = self.resolve_effective_paths()?;
        let mut document =
            crate::service_standalone::ensure_and_load_mediapm_document(&effective_paths)?;

        let removed = remove_hierarchy_nodes_by_id(document.hierarchy_list_mut(), node_id);
        if removed == 0 {
            return Err(MediaPmError::Workflow(format!("hierarchy node '{node_id}' not found")));
        }

        save_mediapm_document(&effective_paths.mediapm_ncl, &document)?;
        Ok(())
    }

    /// Removes hierarchy nodes referencing the given media id and saves the
    /// document.
    ///
    /// Returns the number of removed nodes.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Io`] if saving fails.
    pub fn remove_media_hierarchy_preset_by_media_id(
        &mut self,
        media_id: &str,
    ) -> Result<usize, MediaPmError> {
        let effective_paths = self.resolve_effective_paths()?;
        let mut document =
            crate::service_standalone::ensure_and_load_mediapm_document(&effective_paths)?;

        let removed = remove_hierarchy_nodes_by_media_id(document.hierarchy_list_mut(), media_id);

        save_mediapm_document(&effective_paths.mediapm_ncl, &document)?;
        Ok(removed)
    }

    /// Adds one tool requirement to the document and saves it.
    ///
    /// Only updates the user-facing document; does not trigger a sync. Call
    /// [`sync_tools`](Self::sync_tools) afterwards to materialize the tool.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Workflow`] if the tool id is empty.
    pub fn add_tool_requirement(
        &mut self,
        tool_id: &str,
        version_spec: Option<ConfigVersionSpec>,
    ) -> Result<(), MediaPmError> {
        if tool_id.is_empty() {
            return Err(MediaPmError::Workflow("tool id must not be empty".to_string()));
        }
        if !is_known_tool_id(tool_id) {
            return Err(MediaPmError::Workflow(format!(
                "tool '{tool_id}' is not in the built-in tool registry"
            )));
        }

        let effective_paths = self.resolve_effective_paths()?;
        let mut document =
            crate::service_standalone::ensure_and_load_mediapm_document(&effective_paths)?;

        let requirement = ToolRequirement {
            version_spec: mediapm_utils::Value::Raw::Stated(
                version_spec.unwrap_or(ConfigVersionSpec::Latest),
            ),
            ..ToolRequirement::default()
        };

        document.tools_map_mut().insert(tool_id.to_string(), requirement);

        save_mediapm_document(&effective_paths.mediapm_ncl, &document)?;
        Ok(())
    }

    /// Removes one tool requirement from the document and saves it.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Workflow`] if the tool id is not present.
    pub fn remove_tool_requirement(&mut self, tool_id: &str) -> Result<(), MediaPmError> {
        let effective_paths = self.resolve_effective_paths()?;
        let mut document =
            crate::service_standalone::ensure_and_load_mediapm_document(&effective_paths)?;

        if document.tools_map_mut().remove(tool_id).is_none() {
            return Err(MediaPmError::Workflow(format!("tool requirement '{tool_id}' not found")));
        }

        save_mediapm_document(&effective_paths.mediapm_ncl, &document)?;
        Ok(())
    }

    /// Marks every recorded instance that served a media step, so the next sync
    /// re-executes it.
    ///
    /// The step index is the mediapm config's numbering; the step ids are the
    /// ones the generated conductor document assigned, which is also what the
    /// recorded instances carry. Resolving one to the other is this method's
    /// whole job, and it writes no mediapm state: the marker lives on the
    /// conductor's [`mediapm_conductor::ToolCallInstance`], and the probe that
    /// decides reuse consults it before serving recorded work.
    ///
    /// The marker reaches the instances whose recorded provenance names this
    /// media's step of this media's workflow, not every instance carrying that
    /// step id. Step ids carry no media identity — mediapm synthesizes
    /// `1.1/import/<variant>/ingest` for every medium of that shape — so selecting by id
    /// alone would discard the work of every other media the operator never
    /// asked about. Two media that ask for exactly the same work still share one
    /// instance record, and a marker on it stops both from reusing it; that is
    /// the record's identity doing its job, not a step-id collision.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Workflow`] when the media id is not in the
    /// document, when no workflow has been generated for it yet, or when the
    /// workflow has no step at `step_index`; and [`MediaPmError::Conductor`] when
    /// the marker cannot be persisted.
    pub async fn invalidate_media_step_tool_calls(
        &self,
        media_id: &str,
        step_index: usize,
    ) -> Result<MediaStepInvalidationSummary, MediaPmError> {
        let (workflow_id, targeted_step_ids) = self.resolve_media_step_ids(media_id, step_index)?;
        let targeted_steps: std::collections::BTreeSet<StepRef> = targeted_step_ids
            .iter()
            .map(|step_id| StepRef { workflow_id: workflow_id.clone(), step_id: step_id.clone() })
            .collect();
        let counts = self
            .conductor
            .invalidate_instances_for_steps(&targeted_steps)
            .await
            .map_err(MediaPmError::Conductor)?;
        Ok(MediaStepInvalidationSummary {
            workflow_id,
            targeted_step_ids: targeted_step_ids.into_iter().collect(),
            changed_instances: counts.changed,
            unchanged_instances: counts.unchanged,
        })
    }

    /// Clears the invalidation markers of a media step, so the recorded work is
    /// reusable again.
    ///
    /// The undo of [`Self::invalidate_media_step_tool_calls`], resolving the step
    /// the same way. Clearing a marker that is not there is reported, not an
    /// error: the caller asked for a state the record is already in.
    ///
    /// # Errors
    ///
    /// Returns the same errors as
    /// [`Self::invalidate_media_step_tool_calls`].
    pub async fn revalidate_media_step_tool_calls(
        &self,
        media_id: &str,
        step_index: usize,
    ) -> Result<MediaStepInvalidationSummary, MediaPmError> {
        let (workflow_id, targeted_step_ids) = self.resolve_media_step_ids(media_id, step_index)?;
        let targeted_steps: std::collections::BTreeSet<StepRef> = targeted_step_ids
            .iter()
            .map(|step_id| StepRef { workflow_id: workflow_id.clone(), step_id: step_id.clone() })
            .collect();
        let counts = self
            .conductor
            .revalidate_instances_for_steps(&targeted_steps)
            .await
            .map_err(MediaPmError::Conductor)?;
        Ok(MediaStepInvalidationSummary {
            workflow_id,
            targeted_step_ids: targeted_step_ids.into_iter().collect(),
            changed_instances: counts.changed,
            unchanged_instances: counts.unchanged,
        })
    }

    /// Resolves a media step index to the workflow that owns it and the step ids
    /// the generated document assigned to it.
    ///
    /// One media step can synthesize several conductor steps (one per mapping),
    /// and an aggregated ffmpeg step is one conductor step, so the index is
    /// parsed back out of the id rather than compared to an ordinal. Both
    /// mistakes this can report are silent no-ops otherwise: a typo in the media
    /// id and an index the workflow does not have would each leave every
    /// instance unmarked while the command exited successfully.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Workflow`] when the media is not in the document,
    /// when no workflow has been generated for it, or when no step carries the
    /// index.
    fn resolve_media_step_ids(
        &self,
        media_id: &str,
        step_index: usize,
    ) -> Result<(String, Vec<String>), MediaPmError> {
        let effective_paths = self.resolve_effective_paths()?;
        let document = load_mediapm_document(&effective_paths.mediapm_ncl)?;
        if !document.media_map().contains_key(media_id) {
            return Err(MediaPmError::Workflow(format!(
                "media source '{media_id}' not found in the document",
            )));
        }

        let workflow_id = crate::tools::workflows::managed_workflow_name(media_id);
        let generated_doc = load_conductor_generated_document(&effective_paths)?;
        let workflow = generated_doc
            .workflows
            .value()
            .iter()
            .find(|workflow| workflow.name == workflow_id)
            .ok_or_else(|| {
                MediaPmError::Workflow(format!(
                    "workflow '{workflow_id}' is not in the generated conductor document; run \
                     'mediapm sync' so its steps exist before invalidating them",
                ))
            })?;

        let targeted_step_ids = crate::tools::workflows::step_ids_for_index(
            workflow.steps.value().iter().map(|step| step.id.clone()),
            step_index,
        );
        if targeted_step_ids.is_empty() {
            return Err(MediaPmError::Workflow(format!(
                "workflow '{workflow_id}' has no step at index {step_index}",
            )));
        }
        Ok((workflow_id, targeted_step_ids))
    }

    /// Refreshes the runtime configuration by loading dotenv files, creating
    /// runtime env files, and exporting the contract sources.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Conductor`] if env file creation fails, or
    /// [`MediaPmError::Io`] if a contract source cannot be written.
    pub fn refresh_runtime_configuration(&self) -> Result<(), MediaPmError> {
        let effective_paths = self.resolve_effective_paths()?;
        Self::refresh_runtime_configuration_for(&effective_paths)
    }

    /// Refreshes the runtime configuration for already-resolved paths.
    ///
    /// The half of [`Self::refresh_runtime_configuration`] that needs no
    /// document evaluation, for a caller that resolved the paths once already.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Conductor`] if env file creation fails, or
    /// [`MediaPmError::Io`] if a contract source cannot be written.
    fn refresh_runtime_configuration_for(
        effective_paths: &MediaPmPaths,
    ) -> Result<(), MediaPmError> {
        // Load dotenv files.
        load_runtime_dotenv(&effective_paths.env_file, &effective_paths.env_generated_file);

        // Ensure conductor runtime env files exist.
        let env_example = effective_paths
            .env_file
            .parent()
            .unwrap_or(&effective_paths.runtime_root)
            .join(".env.example");
        mediapm_conductor::runtime_env::ensure_runtime_env_files_at(
            &effective_paths.env_file,
            &effective_paths.env_generated_file,
            &env_example,
            &crate::env_registry::composed_env_registry(),
        )
        .map_err(MediaPmError::Conductor)?;
        let gitignore_root =
            effective_paths.env_file.parent().unwrap_or(&effective_paths.runtime_root);
        extend_runtime_gitignore(gitignore_root, MEDIAPM_EXTRA_GITIGNORE)?;

        // Export the contract sources this document is validated against.
        export_config_contracts(
            effective_paths.schema_export_dir.as_deref(),
            Some(&effective_paths.conductor_schemas_dir),
        )?;

        Ok(())
    }

    /// Runs a full tool sync using the document's desired tools.
    ///
    /// # Errors
    ///
    /// Delegates to
    /// [`sync_tools_with_progress_overrides`](Self::sync_tools_with_progress_overrides).
    pub async fn sync_tools(&mut self) -> Result<ToolsSyncSummary, MediaPmError> {
        self.sync_tools_with_progress_overrides(None, false, SyncProgressOverrides::default()).await
    }

    /// Runs a full tool sync with an optional CLI recheck override.
    ///
    /// # Errors
    ///
    /// Delegates to
    /// [`sync_tools_with_progress_overrides`](Self::sync_tools_with_progress_overrides).
    pub async fn sync_tools_with_tag_update_checks(
        &mut self,
        recheck_override: Option<ToolRecheck>,
        no_progress: bool,
        cache_ttls: CacheTtls,
    ) -> Result<ToolsSyncSummary, MediaPmError> {
        self.sync_tools_phase(
            recheck_override,
            no_progress,
            SyncProgressOverrides::default(),
            cache_ttls,
        )
        .await
    }

    /// Runs a full tool sync through one caller-visible progress terminal.
    ///
    /// This is the tool-sync counterpart of
    /// [`sync_library_with_progress_overrides`](Self::sync_library_with_progress_overrides)
    /// and the only tool-sync entry point that accepts a
    /// [`SyncProgressOverrides`]. That seam exists because `indicatif` is a
    /// dev-dependency of this crate: production code cannot construct a
    /// `MultiProgress`, so injecting a terminal is the only way a test can
    /// observe the frames a tool sync draws instead of letting them reach the
    /// real stderr. The default-overrides path — a
    /// [`SyncProgressOverrides::default()`] caller such as
    /// [`sync_tools`](Self::sync_tools) — is production behaviour and is
    /// unchanged by this seam. The `overrides` parameter is the test/injection
    /// seam itself: a test passes it to draw tool-sync progress into an
    /// in-memory terminal, while every production caller arrives here with
    /// the default overrides.
    ///
    /// `no_progress` is expressed the same way as in the library sync: the
    /// single terminal this method builds is inert, so a run that asked for no
    /// progress opens no live terminal at all. An injected terminal takes
    /// precedence over both `no_progress` and
    /// [`SyncProgressOverrides::no_progress`]; see
    /// `sync_progress_terminal`.
    ///
    /// # Errors
    ///
    /// Delegates to `Self::sync_tools_from_document`.
    pub async fn sync_tools_with_progress_overrides(
        &mut self,
        recheck_override: Option<ToolRecheck>,
        no_progress: bool,
        overrides: SyncProgressOverrides,
    ) -> Result<ToolsSyncSummary, MediaPmError> {
        self.sync_tools_phase(recheck_override, no_progress, overrides, CacheTtls::default()).await
    }

    /// [`Self::sync_tools_with_progress_overrides`] carrying an explicit
    /// user-wide cache TTL policy.
    ///
    /// Kept private so the many test callers of the public entry point keep
    /// their signature while the CLI-resolved policy still reaches the open
    /// site unchanged.
    async fn sync_tools_phase(
        &mut self,
        recheck_override: Option<ToolRecheck>,
        no_progress: bool,
        overrides: SyncProgressOverrides,
        cache_ttls: CacheTtls,
    ) -> Result<ToolsSyncSummary, MediaPmError> {
        let document =
            ensure_and_load_mediapm_document(&MediaPmPaths::from_root(&self.paths.root_dir))?;
        let merged = self.resolve_effective_runtime_storage_from(&document);
        let effective_paths = self.resolve_effective_paths_from(&merged);

        // This entry point owns its own sync, so it owns its own terminal.
        // Under `--no-progress` that terminal is inert: no live terminal is
        // opened for a run that asked for no progress output.
        let terminal = sync_progress_terminal(overrides, no_progress);

        // This entry point runs the tool phase and nothing after it, so no step
        // ever executes from a payload this phase materialized.
        self.sync_tools_from_document(
            &effective_paths,
            &merged,
            &document,
            recheck_override,
            &terminal,
            false,
            None,
            cache_ttls,
        )
        .await
        .map(|outcome| outcome.summary)
    }

    /// Internal tool-sync implementation that reconciles desired tools from
    /// the resolved runtime storage.
    ///
    /// `terminal` is the sync's single terminal, borrowed rather than owned:
    /// the caller keeps it alive across all three phases and this phase only
    /// derives its screen from it. The screen is built and joined inside this
    /// function so the phase's `[prn]` prune bar — registered after the
    /// provisioning loop — is covered by its lifetime.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Io`] if document loading fails, or
    /// [`MediaPmError::Conductor`] if reconciliation fails.
    ///
    /// Answers the summary. Payloads are materialized on demand when a step
    /// resolves a tool, so the phase hands no guards to its caller.
    #[expect(
        clippy::too_many_arguments,
        reason = "the sync phase takes the run's already-resolved inputs separately; bundling them would hide which phase reads which value"
    )]
    async fn sync_tools_from_document(
        &mut self,
        effective_paths: &MediaPmPaths,
        runtime_storage: &MediaRuntimeStorage,
        document: &MediaPmDocument,
        recheck_override: Option<ToolRecheck>,
        terminal: &ProgressTerminal,
        repin_tools: bool,
        deadline: Option<PhaseDeadline>,
        cache_ttls: CacheTtls,
    ) -> Result<ToolsPhaseOutcome, MediaPmError> {
        // R48/R51: export payload-tool env (cache dir + host auth path) before
        // conductor load so ${env.*} step-input references resolve.
        export_payload_env(effective_paths)?;

        // Build the desired tools map from runtime storage.
        let desired_tools: BTreeMap<String, serde_json::Value> = runtime_storage
            .tools
            .iter()
            .map(|(id, req)| {
                let value = serde_json::to_value(req.clone()).unwrap_or_else(|e| {
                    panic!("ToolRequirement serialization should not fail: {e}")
                });
                (id.clone(), value)
            })
            .collect();

        // Run the reconciliation.
        // Load current state before reconciliation (needed for skip logic).
        let mut state = load_mediapm_state_document(&effective_paths.mediapm_state_json)?;

        // The tool phase renders through the sync's terminal — never through a
        // terminal of its own. The pinned `"syncing tools"` overall bar is the
        // phase's own progress bar; its total is the tool count the phase
        // computes, so the phase sets it rather than this call guessing. On an
        // inert terminal both handles are no-ops, which is how `--no-progress`
        // reaches this phase without a flag of its own. The screen is built
        // after the fallible workspace CAS open: a screen ends Active when it
        // is joined by Drop, and an early error must not commit a live row.
        let workspace_cas =
            Cas::workspace_provisioning_cas(self.conductor(), effective_paths).await?;
        let (tool_screen, tool_overall) =
            terminal.screen().with_overall("syncing tools", 1).build();

        // The merged runtime is the single authority for every conductor-owned
        // setting; handing it in avoids rereading `mediapm.ncl` inside the
        // phase.
        let tool_overall: Arc<dyn ProgressBarApi> = Arc::new(tool_overall);
        let outcome_result = reconcile_desired_tools_until(
            workspace_cas,
            effective_paths,
            runtime_storage,
            &desired_tools,
            recheck_override,
            &state,
            runtime_storage.user_cache_dir_override.as_deref(),
            &tool_screen,
            Some(Arc::clone(&tool_overall)),
            deadline,
            cache_ttls,
        )
        .await;
        // The phase's screen is kept live through its `[prn]` prune bar, which
        // it registers only after the provisioning loop, so the join belongs
        // here on the error path too, after the phase has returned.
        let outcome =
            join_phase_screen(outcome_result, Some(tool_overall.as_ref()), Some(&tool_screen))?;
        let report = outcome.report;
        // The pass rewrote and saved the generated document itself; its final
        // value is the file's content, so the media reconcile below works on it
        // directly instead of re-reading and re-evaluating the file.
        let mut generated_doc = outcome.generated_doc;

        // Merge deployment records from the provisioning pipeline into the
        // persisted managed-tool registry and save.
        // Old version records are preserved — the dedup in
        // `dedup_managed_tools` collapses exact `(tool_id, canonical_version)`
        // pairs on serialization.
        for record in &report.tool_records {
            state.managed_tools.push(record.clone());
        }
        // Apply skip-path resolved-field backfills in place: fill `None`
        // resolved fields from fresh provider metadata for skipped tools.
        // Identity fields are preserved, existing `Some` values are never
        // overwritten, and it is a no-op when nothing differs (keeps re-sync
        // state.json byte-identical).
        apply_resolved_field_backfills(&mut state.managed_tools, &report.resolved_field_backfills);
        let state_schema_ref = effective_paths.schema_export_dir.as_ref().map(|d| {
            crate::materializer::outputs::relative_json_ref(
                &effective_paths.mediapm_state_json,
                &d.join("mediapm-state").join("v5.schema.json"),
            )
        });
        save_mediapm_state_document(&effective_paths.mediapm_state_json, &state, state_schema_ref)?;

        // Synthesize managed media workflows into the conductor generated
        // doc, which `reconcile_desired_tools_until` has already loaded,
        // rewritten, and saved: `generated_doc` is that saved value. The
        // user document is still read here because the tool pass only
        // validated it. The mediapm document is the caller's already-loaded
        // value: nothing in this phase writes it, so it cannot be stale.
        let user_doc = load_conductor_user_document(effective_paths)?;
        let deployments = ToolDeployments::from_records(&state.managed_tools);
        let (invalidated_steps, reuse_evidence) = {
            // The conductor keeps state in memory; a freshly constructed service
            // may not have loaded the persisted state file yet. Load it before
            // building reuse evidence so sync-time pinning sees existing
            // instances (R39 keeps old tool id when reuse is provable).
            self.conductor.ensure_persisted_state_loaded().await?;
            let conductor_state = self.conductor.get_state()?;
            let invalidated_steps = conductor_state
                .tool_call_instances
                .values()
                .filter(|instance| instance.invalidated_at_nk.is_some())
                .flat_map(|instance| {
                    instance
                        .step_ids_nk
                        .iter()
                        .map(|step| (step.workflow_id.clone(), step.step_id.clone()))
                })
                .collect::<std::collections::BTreeSet<(String, String)>>();
            let reuse_evidence = ReuseEvidence::from_state(&conductor_state);
            (invalidated_steps, reuse_evidence)
        };
        reconcile_media_workflows(
            effective_paths,
            document,
            &mut generated_doc,
            user_doc.as_ref(),
            &deployments,
            repin_tools,
            &invalidated_steps,
            &reuse_evidence,
            &runtime_storage.conductor.step_outputs,
        )?;

        Ok(ToolsPhaseOutcome {
            summary: ToolsSyncSummary {
                added_tools: report.tools_added,
                updated_tools: report.tools_updated,
                pruned_tools: report.pruned_tools,
                removed_tools: report.tools_removed,
                unchanged_tools: report.tools_skipped,
                failed_tools: report.tools_failed,
                notices: report.notices,
                warnings: report.warnings,
                elapsed: std::time::Duration::default(),
            },
            generated_doc,
        })
    }

    /// Validates and normalizes a source URI, returning a [`MediaPackage`].
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::InvalidSource`] if the URI scheme is
    /// unsupported.
    pub fn process_source(&self, uri: &Url) -> Result<MediaPackage, MediaPmError> {
        let normalized = normalize_source_uri(uri);
        validate_source_uri(&normalized)?;
        let media_id = media_id_from_uri(&normalized);

        Ok(MediaPackage { media_id, source_uri: normalized, permanent: false })
    }
}

impl MediaPmService<FileSystemCas> {
    /// Creates a new filesystem-backed service at the given workspace root.
    ///
    /// Opens the filesystem CAS at the computed runtime root, creates a
    /// `Conductor`, and initializes all paths.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Io`] if the CAS cannot be created or the
    /// conductor fails to initialise.
    pub async fn new_fs_at(root_dir: impl Into<std::path::PathBuf>) -> Result<Self, MediaPmError> {
        Self::new_fs_at_with_runtime_storage_overrides(root_dir, MediaRuntimeStorage::default())
            .await
    }

    /// Opens a filesystem service with an explicit operator secret policy.
    ///
    /// This is the internal constructor used by parity tests that need to
    /// drive the CLI's five switches through the same boot path as the
    /// binary. The policy is still narrowed by `mediapm.ncl` and by the
    /// conductor documents before the mode is resolved.
    ///
    /// # Errors
    ///
    /// Returns the same errors as
    /// [`Self::new_fs_at_with_runtime_storage_overrides_and_policy`].
    pub async fn open_with_policy(
        paths: &MediaPmPaths,
        policy: &InstanceKeySecretPolicy,
    ) -> Result<Self, MediaPmError> {
        Self::new_fs_at_with_runtime_storage_overrides_and_policy(
            paths.root_dir.clone(),
            MediaRuntimeStorage::default(),
            policy,
        )
        .await
    }

    /// Creates a new filesystem-backed service at the given workspace root
    /// with explicit runtime storage overrides.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Io`] if the CAS cannot be created or the
    /// conductor fails to initialise.
    pub async fn new_fs_at_with_runtime_storage_overrides(
        root_dir: impl Into<std::path::PathBuf>,
        runtime_storage_overrides: MediaRuntimeStorage,
    ) -> Result<Self, MediaPmError> {
        Self::new_fs_at_with_runtime_storage_overrides_and_policy(
            root_dir,
            runtime_storage_overrides,
            &default_secret_policy(),
        )
        .await
    }

    /// Creates a filesystem-backed service with the operator's secret policy.
    ///
    /// The CLI passes the policy it parsed before clap built the service, so
    /// the flag, env, config, and force decisions resolve in one place.
    ///
    /// # Errors
    ///
    /// Returns an I/O error when the CAS or state cannot be prepared, a
    /// config-validation error when verify-on-read is invalid, or a conductor
    /// error when the policy cannot be satisfied.
    pub async fn new_fs_at_with_runtime_storage_overrides_and_policy(
        root_dir: impl Into<std::path::PathBuf>,
        runtime_storage_overrides: MediaRuntimeStorage,
        operator_policy: &InstanceKeySecretPolicy,
    ) -> Result<Self, MediaPmError> {
        let root_dir = root_dir.into();
        let effective_paths =
            resolve_effective_paths_for_root(&root_dir, &runtime_storage_overrides)?;

        // Ensure parent directory exists.
        std::fs::create_dir_all(&effective_paths.runtime_root).map_err(|e| MediaPmError::Io {
            operation: "create runtime root directory".to_string(),
            path: effective_paths.runtime_root.clone(),
            source: e,
        })?;
        let env_example = effective_paths
            .env_file
            .parent()
            .unwrap_or(&effective_paths.runtime_root)
            .join(".env.example");
        mediapm_conductor::runtime_env::ensure_runtime_env_files_at(
            &effective_paths.env_file,
            &effective_paths.env_generated_file,
            &env_example,
            &crate::env_registry::composed_env_registry(),
        )
        .map_err(MediaPmError::Conductor)?;
        let gitignore_root =
            effective_paths.env_file.parent().unwrap_or(&effective_paths.runtime_root);
        extend_runtime_gitignore(gitignore_root, MEDIAPM_EXTRA_GITIGNORE)?;

        // Bootstrap the mediapm document so a fresh workspace has an explicit
        // default `mediapm.ncl` on disk. Reconstructed workspaces keep their
        // existing document untouched. This one load is also the document the
        // facade consumes below: `ensure_and_load_mediapm_document` returns
        // exactly what it wrote, so loading twice would only re-evaluate it.
        let document = ensure_and_load_mediapm_document(&effective_paths)?;
        // Tools now live at the document level (not inside runtime).
        // Populate runtime.tools so merge_runtime_storage sees them.
        let mut runtime = document.runtime_value();
        runtime.tools = document.tools_map().clone();
        let base_paths = RuntimeBasePaths {
            workspace_root: effective_paths.root_dir.clone(),
            mediapm_dir: effective_paths.runtime_root.clone(),
        };
        let resolved_doc_runtime = versions::resolve_runtime_storage(&runtime, &base_paths);
        let merged_runtime =
            merge_runtime_storage(&resolved_doc_runtime, &runtime_storage_overrides);

        // The generated conductor document is machine-owned and optional until
        // sync applies it. Refresh both mirrored policies from the merged runtime
        // storage only when the file exists, so a stale generated value cannot
        // outrank either the user document or a library override. Boot never
        // creates the document: the first sync's write is the creation path, and
        // it stamps these same resolved policies before saving (see
        // `reconcile_desired_tools_until` and `reconcile_media_workflows`), so a
        // fresh workspace cannot run the conductor on its defaults. Boot uses
        // those merged values too, which keeps provisioning and the running
        // conductor on one policy.
        let config_policy = MediapmSecretPolicy {
            use_secret: *merged_runtime.conductor.instance_key_secret.use_secret.value(),
            require_generated_format: *merged_runtime
                .conductor
                .instance_key_secret
                .require_generated_format
                .value(),
        };
        if effective_paths.conductor_generated_ncl.exists() {
            mirror_runtime_into_generated_document(&effective_paths, &merged_runtime)?;
        }
        let policy = restrict_secret_policy(*operator_policy, config_policy);

        // Open the filesystem CAS.
        let conductor_cas_root = resolve_conductor_cas_root(&effective_paths);
        std::fs::create_dir_all(&conductor_cas_root).map_err(|e| MediaPmError::Io {
            operation: "create conductor CAS root directory".to_string(),
            path: conductor_cas_root.clone(),
            source: e,
        })?;
        let mut cas_options = merged_runtime.cas_open_options();
        cas_options.maintenance_cursor_schema_file = Some(
            effective_paths.conductor_schemas_dir.join("cas-maintenance").join("v1.schema.json"),
        );
        // CAS metadata snapshots omit `$schema` by design (conductor exports the
        // CAS-owned schema; CAS remains the semantic owner of the format).
        let cas = FileSystemCas::open_with_options(&conductor_cas_root, &cas_options)
            .await
            .map_err(|e| MediaPmError::Workflow(format!("failed to open filesystem CAS: {e}")))?;
        // The conductor hands CAS maintenance to the store's own loop; keep a
        // handle to trigger it after a conductor pass releases `state_gate`.
        let cas_maintenance = cas.clone();

        // Build the conductor. Wire the mediapm-managed conductor documents
        // (user + generated) and the volatile state file so `run_workflow`
        // loads the merged config and persists state across syncs. Host wiring
        // uses the CLI-equivalent path overrides (no bespoke setter).
        let runtime_storage = RuntimeStoragePaths::resolve_for(
            &effective_paths.runtime_root,
            &PathOverrides {
                tmp: Some(effective_paths.conductor_tmp_dir.clone()),
                schemas: Some(effective_paths.conductor_schemas_dir.clone()),
                config_docs: Some(conductor_config_sources(&effective_paths)),
                state_file: Some(effective_paths.conductor_state_config.clone()),
                ..PathOverrides::default()
            },
        );
        // The conductor's own discovery skips missing optional user docs, so
        // the boot does the same here instead of failing a fresh workspace.
        let config_paths = conductor_config_sources(&effective_paths)
            .into_iter()
            .filter(|config_source| config_source.path().exists())
            .collect::<Vec<_>>();
        let boot = boot_secret_mode(&config_paths, &runtime_storage, &cas, policy).await?;
        persist_boot_verifier(
            &runtime_storage.state_file_path,
            &cas,
            boot.verifier,
            &effective_paths.conductor_schemas_dir,
        )
        .await?;
        // Lifecycle, provisioned-tool TTL, and step-outputs root are read by the
        // conductor from the merged runtime config document (stamped above), so no
        // programmatic transport duplicates them here.
        let conductor = Conductor::new(runtime_storage, cas, boot.mode, boot.verifier)
            .with_cas_maintenance_handoff(move || cas_maintenance.request_maintenance());

        Ok(Self::new_with_runtime_storage_overrides_and_metadata_ttl(
            conductor,
            effective_paths,
            runtime_storage_overrides,
            *merged_runtime.mediapm.metadata_cache_ttl_seconds.value(),
        ))
    }

    /// Runs a full library sync (tools + materialization).
    ///
    /// # Errors
    ///
    /// Delegates to
    /// [`sync_library_with_tag_update_checks`](Self::sync_library_with_tag_update_checks).
    pub async fn sync_library(&mut self) -> Result<SyncSummary, MediaPmError> {
        Box::pin(self.sync_library_with_tag_update_checks(None, false)).await
    }

    /// Runs a full library sync with options and an optional phase observer.
    ///
    /// When an observer is provided,
    /// [`SyncPhaseReport`](crate::SyncPhaseReport)s are delivered after each
    /// progress screen finishes.
    ///
    /// # Errors
    ///
    /// Delegates to
    /// [`sync_library_with_progress_overrides`](Self::sync_library_with_progress_overrides).
    pub async fn sync_library_with_options(
        &mut self,
        options: crate::SyncLibraryOptions,
    ) -> Result<SyncSummary, MediaPmError> {
        Box::pin(
            self.sync_library_with_progress_overrides(options, SyncProgressOverrides::default()),
        )
        .await
    }

    /// Runs a full library sync with an optional CLI recheck override.
    ///
    /// # Errors
    ///
    /// Delegates to
    /// [`sync_library_with_progress_overrides`](Self::sync_library_with_progress_overrides).
    pub async fn sync_library_with_tag_update_checks(
        &mut self,
        recheck_override: Option<ToolRecheck>,
        no_progress: bool,
    ) -> Result<SyncSummary, MediaPmError> {
        Box::pin(self.sync_library_with_progress_overrides(
            crate::SyncLibraryOptions {
                recheck_override,
                no_progress,
                observer: None,
                repin_tools: false,
                steps: Vec::new(),
                phase_timeouts: crate::SyncPhaseTimeouts::default(),
                cache_ttls: CacheTtls::default(),
                diagnostic_sink: None,
                summary_sink: None,
            },
            SyncProgressOverrides::default(),
        ))
        .await
    }

    /// Runs a full library sync with an optional CLI recheck override and phase observer.
    ///
    /// # Errors
    ///
    /// Delegates to
    /// [`sync_library_with_progress_overrides`](Self::sync_library_with_progress_overrides).
    pub async fn sync_library_with_tag_update_checks_and_observer(
        &mut self,
        recheck_override: Option<ToolRecheck>,
        no_progress: bool,
        observer: Option<std::sync::Arc<dyn crate::SyncPhaseObserver + Send + Sync>>,
    ) -> Result<SyncSummary, MediaPmError> {
        Box::pin(self.sync_library_with_progress_overrides(
            crate::SyncLibraryOptions {
                recheck_override,
                no_progress,
                observer,
                repin_tools: false,
                steps: Vec::new(),
                phase_timeouts: crate::SyncPhaseTimeouts::default(),
                cache_ttls: CacheTtls::default(),
                diagnostic_sink: None,
                summary_sink: None,
            },
            SyncProgressOverrides::default(),
        ))
        .await
    }

    /// Runs a full library sync through one caller-visible progress terminal.
    ///
    /// This is the primary sync entrypoint and the one every other library-sync
    /// method delegates to:
    /// 1. Ensures runtime env files and schemas are up-to-date.
    /// 2. Syncs tools.
    /// 3. Executes synthesized managed workflows through the conductor.
    /// 4. Loads the mediapm document and state.
    /// 5. Opens the filesystem CAS for materialization.
    /// 6. Runs the materializer.
    ///
    /// It is also the only entry point that accepts a [`SyncProgressOverrides`].
    /// That seam exists because `indicatif` is a dev-dependency of this crate:
    /// production code cannot construct a `MultiProgress`, so injecting a
    /// terminal is the only way a test can observe the frames a sync draws.
    ///
    /// # Progress ownership
    ///
    /// One sync owns exactly one terminal (spec S1). Every phase — tool sync,
    /// workflow execution, materialization — renders through a screen derived
    /// from that terminal, so no phase can believe it owns the cursor and no
    /// phase draws through a target the sync does not own. The screens are
    /// strictly sequential: each phase joins its screen before the next one is
    /// built, which is also what makes a second live screen impossible.
    ///
    /// `--no-progress` is expressed by that terminal being inert, so a run that
    /// asked for no progress opens no live terminal at all. Both
    /// [`SyncLibraryOptions::no_progress`](crate::SyncLibraryOptions::no_progress)
    /// and [`SyncProgressOverrides::no_progress`] suppress; an injected terminal
    /// takes precedence over both.
    ///
    /// # Output ownership
    ///
    /// The service never prints. Result lines, including the per-run
    /// `step outputs:` note line, are rendered by the
    /// [`SyncPhaseObserver`](crate::SyncPhaseObserver) the caller supplies:
    /// a library caller that passes no observer gets the summaries but no
    /// rendered line, and nothing is written to stdout unconditionally. A
    /// failed run has no summary to render, so the caller's failed
    /// step-outputs allocation is emitted by conductor through the diagnostic
    /// sink when one is configured.
    ///
    /// # Errors
    ///
    /// Returns the first critical error encountered; non-fatal issues are
    /// collected as warnings.
    #[expect(
        clippy::too_many_lines,
        reason = "orchestrates tool sync, workflow execution, and materialization in one entrypoint"
    )]
    pub async fn sync_library_with_progress_overrides(
        &mut self,
        options: crate::SyncLibraryOptions,
        overrides: SyncProgressOverrides,
    ) -> Result<SyncSummary, MediaPmError> {
        use std::fmt::Write as _;
        let crate::SyncLibraryOptions {
            recheck_override,
            no_progress,
            observer,
            repin_tools,
            steps,
            phase_timeouts,
            cache_ttls,
            diagnostic_sink,
            summary_sink,
        } = options;
        let crate::SyncPhaseTimeouts {
            tools: tools_timeout,
            workflow: workflow_timeout,
            materialize: materialize_timeout,
        } = phase_timeouts;
        // An empty selection is the no-`--only` default: every step.
        let run_tools = SyncStep::Tools.is_selected(&steps);
        let run_workflow = SyncStep::Workflow.is_selected(&steps);
        let run_materialize = SyncStep::Materialize.is_selected(&steps);

        // Judged here rather than in the binary: the binary is one caller, and
        // an API caller passing the same options has to get the same refusal.
        // A repin request without the tools step has nothing to repin, and
        // silently doing nothing is worse than refusing the combination.
        if repin_tools && !run_tools {
            let selected =
                steps.iter().copied().map(SyncStep::as_str).collect::<Vec<_>>().join(", ");
            return Err(MediaPmError::Workflow(format!(
                "--repin-tools requires the tools step, but --only selected: {selected}"
            )));
        }

        // One terminal per sync (spec S1): every phase renders through this
        // single draw target, and `--no-progress` is expressed by it being
        // inert. No phase builds a terminal of its own.
        let terminal = sync_progress_terminal(overrides, no_progress);

        // One document evaluation feeds every pre-workflow phase: paths,
        // merged storage, the refresh, and tool reconciliation all read the
        // same `mediapm.ncl`, and nothing before the workflow phase writes it.
        // The materialization phase reloads it after the workflows run,
        // because a step could have changed it.
        let document =
            ensure_and_load_mediapm_document(&MediaPmPaths::from_root(&self.paths.root_dir))?;
        let merged = self.resolve_effective_runtime_storage_from(&document);
        let effective_paths = self.resolve_effective_paths_from(&merged);
        // A workflow step may write `mediapm.ncl`, so the materialization phase
        // can only reuse this evaluation if the file still holds these bytes.
        // The fingerprint makes that reuse a content decision instead of a
        // phase-order assumption. Only materialization consumes it, so a run
        // that does not select that step does not read the file for it.
        let mediapm_ncl_fingerprint = if run_materialize {
            configuration_file_fingerprint(&effective_paths.mediapm_ncl)?
        } else {
            None
        };
        // R48/R51: export payload-tool env (cache dir + host auth path) before
        // any conductor load or run so ${env.*} step-input references resolve.
        export_payload_env(&effective_paths)?;

        let mut warnings: Vec<String> = Vec::new();

        // 1. Refresh runtime configuration.
        Self::refresh_runtime_configuration_for(&effective_paths)?;

        // 2. Sync tools, when selected. The phase derives its screen from the
        // sync's terminal, so the user's `--no-progress` flag reaches it through
        // the terminal rather than through a separate flag.
        let tools_outcome = if run_tools {
            let tools_deadline = tools_timeout.map(phase_deadline).transpose()?;
            // The deadline is enforced inside the phase, around the provisioning
            // pool, so the download cache the phase opens is always shut down
            // before a timeout returns. Cancelling the phase from outside would
            // drop an open loop-starting cache, whose `Drop` panics.
            let tools_started = std::time::Instant::now();
            let mut outcome = self
                .sync_tools_from_document(
                    &effective_paths,
                    &merged,
                    &document,
                    recheck_override,
                    &terminal,
                    repin_tools,
                    tools_deadline,
                    cache_ttls,
                )
                .await?;
            outcome.summary.elapsed = tools_started.elapsed();
            Some(outcome)
        } else {
            None
        };
        // The generated document the tool phase finished with, if it ran. It is
        // the workflow phase's input: the file it was saved to holds exactly
        // this content, so re-reading it would only re-evaluate the same
        // document.
        let (tools_report, mut carried_generated_doc) = tools_outcome
            .map_or((None, None), |outcome| (Some(outcome.summary), Some(outcome.generated_doc)));
        if let Some(tools_report) = &tools_report {
            // Tool-phase notices lead the list: that phase runs first, so the
            // summary reads in run order.
            warnings.extend(tools_report.warnings.iter().cloned());
            if let Some(ref sink) = summary_sink {
                sink.emit_line(&crate::output::render_tools_sync_step_line(tools_report));
            }
            for notice in &tools_report.notices {
                eprintln!("{}", mediapm_utils::report::format_note_line(notice));
            }
            for warning in &tools_report.warnings {
                let line = mediapm_utils::report::format_diagnostic_warning_line(warning);
                if let Some(ref sink) = diagnostic_sink {
                    sink.emit_warning(&line);
                } else {
                    eprintln!("{line}");
                }
            }

            // Notify observer: tool sync phase complete.
            if let Some(ref obs) = observer {
                obs.on_phase(crate::SyncPhaseReport::Tools(tools_report.clone()));
            }
        } else if !run_tools && let Some(ref sink) = summary_sink {
            sink.emit_line(&crate::output::render_skipped_step_line("tools"));
        }

        // Tool sync rewrites `.env.generated`; reload dotenv so workflow
        // unified-config env inheritance captures fresh tool paths.
        if run_tools {
            load_runtime_dotenv(&effective_paths.env_file, &effective_paths.env_generated_file);
        }

        // The generated document's bytes as the workflow phase receives them:
        // a step is a separate process and can rewrite the file, so
        // materialization may only reuse the decoded value while the file
        // still holds this content. Captured here, after the tool phase's last
        // write, and only when materialization runs, its only consumer.
        let generated_doc_fingerprint = if run_materialize {
            configuration_file_fingerprint(&effective_paths.conductor_generated_ncl)?
        } else {
            None
        };

        // 3. Execute synthesized managed workflows through the conductor,
        // when selected. The generated doc is fully machine-managed; iterate
        // its managed `mediapm.media.*` workflows only (run_workflow resolves
        // each against the merged user + generated config).
        let mut executed_steps: usize = 0;
        let mut cached_steps: usize = 0;
        let mut workflow_failed_steps: usize = 0;
        let mut workflow_blocked_steps: usize = 0;
        let mut workflow_elapsed = std::time::Duration::default();
        let mut workflow_failed_step_details = Vec::new();
        let mut workflow_blocked_step_details = Vec::new();
        // Conductor-prepared output directories, one per managed workflow.
        // Each run folder is announced before its workflow, never repeated at
        // the end of the summary; the list stays for JSON and library
        // consumers.
        let mut step_outputs_dirs: Vec<PathBuf> = Vec::new();
        let mut conductor_warnings: Vec<String> = Vec::new();
        // Loaded *after* tool sync because that phase rewrites the managed-tool
        // registry and saves it. Loading earlier would leave this handle with a
        // `managed_tools` list that predates the run, and a later save would
        // then drop the tools this sync just provisioned — one read-modify-write
        // cycle has to start from the newest document.
        let mut state = load_mediapm_state_document(&effective_paths.mediapm_state_json)?;
        self.conductor
            .ensure_persisted_state_loaded()
            .await
            .map_err(|e| MediaPmError::Workflow(format!("failed to load conductor state: {e}")))?;

        if run_workflow {
            let workflow_started = std::time::Instant::now();
            // One deadline for the whole phase, not one per workflow: the
            // budget the caller set bounds the phase, and every managed
            // workflow runs inside it.
            let workflow_deadline = workflow_timeout.map(phase_deadline).transpose()?;
            // The tool pass already produced this document, media workflows
            // included; reuse it instead of re-reading and re-evaluating the
            // file. When the tools step did not run, the file is the only
            // source. The value is put back afterwards so materialization can
            // reuse it too: no phase after this one writes the generated file.
            let generated_doc = match carried_generated_doc.take() {
                Some(generated_doc) => generated_doc,
                None => load_conductor_generated_document(&effective_paths)?,
            };
            let workflow_names: Vec<String> = generated_doc
                .workflows
                .value()
                .iter()
                .filter(|workflow| workflow.name.starts_with(MANAGED_WORKFLOW_PREFIX))
                .map(|workflow| workflow.name.clone())
                .collect();
            // Resolve conductor config once for the whole workflow phase: the
            // prelude, step-output allocation, and actor startup all reuse this
            // merged config instead of reloading it per workflow.
            let resolved_workflow_config = if workflow_names.is_empty() {
                None
            } else {
                Some(
                    self.conductor
                        .resolve_workflow_config(Some(
                            &mediapm_conductor::api::DecodedConfigDocument {
                                path: effective_paths.conductor_generated_ncl.clone(),
                                document: generated_doc.clone(),
                            },
                        ))
                        .map_err(|e| {
                            MediaPmError::Workflow(format!(
                                "failed to resolve conductor config: {e}"
                            ))
                        })?,
                )
            };

            // The conductor allocates each run folder before its workflow
            // starts, so the exact directory is known up front and announced
            // once per managed workflow, ahead of the workflow screen. Only
            // the CLI observer renders it, so a library caller gets no
            // unconditional stdout write.
            // Surface the conductor-owned workflow progress screen during sync.
            // Each managed workflow gets a fresh workflow screen and overall
            // bar, joined before the next one starts: a terminal allows exactly
            // one live screen at a time, and a reused handle would carry the
            // previous run's finished status and position into the next. The
            // screen is derived from the sync's terminal, so it shares the one
            // draw target every other phase draws into. On an inert terminal
            // these handles are no-ops, which is how `--no-progress` reaches
            // this phase without a flag of its own.
            //
            // With no managed workflow names the loop body never runs, so no
            // screen is created or joined.
            let mut workflow_warnings = Vec::new();
            let mut workflow_errors = Vec::new();
            for workflow_name in &workflow_names {
                // The conductor owns the run folder's name and creation. A
                // failed allocation is handed to the run as a request it must
                // not retry, so it never exports into an unannounced folder;
                // the run summary carries the warning instead of the sync
                // failing. The observer only hears about a folder that exists.
                let step_outputs_request = match &resolved_workflow_config {
                    Some(resolved) => self.conductor.prepare_step_outputs_run_for_config(resolved),
                    None => self.conductor.prepare_step_outputs_run(),
                };
                let step_outputs_request = match step_outputs_request {
                    Ok(run) => {
                        if let Some(observer) = &observer {
                            observer.on_workflow_run_start(run.dir());
                        }
                        mediapm_conductor::StepOutputsRequest::Prepared(Box::new(run))
                    }
                    Err(error) => mediapm_conductor::StepOutputsRequest::Failed(error.to_string()),
                };
                let _step_outputs_warning = step_outputs_request.failure_warning();
                let workflow_screen = WorkflowScreen::open(&terminal);
                // The generated document is handed to the run decoded: it is
                // exactly the file content the tool phase saved, so the run
                // prelude merges it without evaluating the file again.
                let run_options = conductor_run_workflow_options(
                    workflow_screen.group(),
                    workflow_screen.overall(),
                    workflow_deadline.map(|deadline| deadline.at),
                    step_outputs_request,
                    Some(Box::new(mediapm_conductor::api::DecodedConfigDocument {
                        path: effective_paths.conductor_generated_ncl.clone(),
                        document: generated_doc.clone(),
                    })),
                    resolved_workflow_config.clone().map(Box::new),
                    diagnostic_sink.clone(),
                    summary_sink.clone(),
                    Some(mediapm_conductor::diagnostics::WorkflowFailureContext::BeforeMaterialization),
                );
                // `repin_tools` (R40) repins workflow step tool ids during
                // reconciliation/pinning so repinned steps derive new instance keys;
                // it is not a blanket re-execution of every step. Per-step
                // invalidation remains instance-level (R41).
                let run_result = self.conductor.run_workflow(workflow_name, run_options).await;
                workflow_screen.close(run_result.is_err());
                let summary = match run_result {
                    Ok(summary) => summary,
                    Err(error) => {
                        // Conductor emits step-output allocation warnings via the
                        // diagnostic sink when configured; no observer warning path.
                        return Err(match (error, workflow_deadline) {
                            (
                                mediapm_conductor::ConductorError::RunDeadlineExceeded,
                                Some(deadline),
                            ) => MediaPmError::PhaseTimeout {
                                phase: SyncStep::Workflow,
                                budget_secs: deadline.budget_secs,
                            },
                            (error, _) => error.into(),
                        });
                    }
                };
                // Counted from the run summary directly: a step's instance key is
                // content-derived, so a forced re-execution of unchanged material
                // re-lands on its existing key — counting "new keys in state"
                // would report that run as cached. Executed = steps that actually
                // ran this run; cached = steps served from the instance cache.
                if let Some(directory) = &summary.step_outputs_dir {
                    step_outputs_dirs.push(directory.clone());
                }
                // The conductor reports output-write and retention failures as
                // warnings and emits them through the diagnostic sink. Retain them
                // for library/JSON consumers without rendering them as mediapm-owned.
                for warning in &summary.warnings {
                    conductor_warnings.push(warning.clone());
                    workflow_warnings.push(warning.clone());
                }
                executed_steps += summary.executed_steps;
                cached_steps += summary.cached_steps;
                workflow_blocked_steps += summary.blocked_steps;
                workflow_blocked_step_details.extend(summary.blocked_step_details.iter().cloned());
                if summary.failed_steps > 0 {
                    workflow_failed_steps += summary.failed_steps;
                    workflow_failed_step_details
                        .extend(summary.failed_step_details.iter().cloned());
                    if summary.failed_step_details.is_empty() {
                        let warning = format!(
                            "workflow '{workflow_name}' had {} failed step(s)",
                            summary.failed_steps
                        );
                        conductor_warnings.push(warning.clone());
                        workflow_warnings.push(warning.clone());
                        workflow_errors.push(warning);
                    } else {
                        for detail in &summary.failed_step_details {
                            workflow_errors.push(detail.to_string());
                        }
                    }
                }
            }

            workflow_elapsed = workflow_started.elapsed();
            if workflow_names.is_empty()
                && let Some(ref sink) = summary_sink
            {
                sink.emit_line(&mediapm_utils::report::format_summary_step_line(
                    mediapm_utils::report::StatusIcon::NoChange,
                    "workflow",
                    workflow_elapsed,
                    &[("executed", 0), ("cached", 0), ("failed", 0)],
                ));
            }

            // Notify observer: workflow phase complete.
            if let Some(ref obs) = observer {
                obs.on_phase(crate::SyncPhaseReport::Workflow(crate::WorkflowSyncSummary {
                    executed_steps,
                    cached_steps,
                    failed_steps: workflow_failed_steps,
                    blocked_steps: workflow_blocked_steps,
                    warnings: workflow_warnings.clone(),
                    errors: workflow_errors.clone(),
                    elapsed: workflow_elapsed,
                }));
            }
            // Materialization reuses this carried value only after a byte check
            // against the file, because a workflow step can rewrite the generated
            // document; on a mismatch it reloads instead.
            carried_generated_doc = Some(generated_doc);
        } else if let Some(ref sink) = summary_sink {
            sink.emit_line(&mediapm_utils::report::format_skipped_summary_step_line("workflow"));
        }

        // 4. Run the tool-sync hint and, when the workflow failed, abort before
        // any materialization load. The hint and state save must still happen on
        // the abort path (R53 / plan Task 7), but neither may mask the workflow
        // failure. Secondary mediapm-owned diagnostics are collected and returned
        // as WorkflowFailureReported. Materialization-only loads stay after the
        // abort so they cannot hide the root cause.
        // The hint is about the tool phase's outcome, so a run that did not
        // sync tools does not ask it. It is judged against the resolution that
        // phase ran with, not a fresh read: a workflow step that changed
        // `mediapm.ncl` could not change what the tools this run reconciled
        // require. The materialization phase below takes its own post-workflow
        // view, reloading the document only when a step changed it.
        //
        // A phase that deployed nothing new already answered the question: it
        // reconciled every declared tool against this same storage and cache
        // root, so re-resolving each tool serially would reopen the download
        // cache only to re-derive its recorded composite.
        let mut hint_warnings: Vec<String> = Vec::new();
        let tool_sync_hint_result = match &tools_report {
            Some(report) if Self::tool_phase_leaves_sync_hint_work(report) => {
                self.append_tool_sync_hint_warning_with(
                    &mut hint_warnings,
                    &state,
                    &merged,
                    &effective_paths.auth_file,
                    cache_ttls,
                )
                .await
            }
            Some(_) | None => Ok(()),
        };

        if workflow_failed_steps > 0 {
            let state_schema_ref = effective_paths.schema_export_dir.as_ref().map(|d| {
                crate::materializer::outputs::relative_json_ref(
                    &effective_paths.mediapm_state_json,
                    &d.join("mediapm-state").join("v5.schema.json"),
                )
            });
            let save_result = save_mediapm_state_document(
                &effective_paths.mediapm_state_json,
                &state,
                state_schema_ref,
            );

            let mut secondary_diagnostics: Vec<crate::diagnostics::MediaPmDiagnostic> = Vec::new();
            // Tool-sync phase warnings were already emitted at the tool phase point.
            // Emit hint warnings now (their owning point) and do not duplicate them
            // in the returned diagnostics that main.rs will render.
            for warning in &hint_warnings {
                if let Some(ref sink) = diagnostic_sink {
                    sink.emit_warning(&mediapm_utils::report::format_diagnostic_warning_line(
                        warning,
                    ));
                }
            }
            if let Err(err) = &tool_sync_hint_result {
                secondary_diagnostics.push(
                    crate::diagnostics::MediaPmDiagnostic::error(
                        crate::diagnostics::MediaPmDiagnosticSubject::ToolSyncHint,
                        format!("tool-sync hint failed after workflow failure: {err}"),
                        Vec::new(),
                    )
                    .with_context(
                        crate::diagnostics::MediaPmDiagnosticContext::AfterWorkflowFailure,
                    ),
                );
            }
            if let Err(err) = save_result {
                secondary_diagnostics.push(
                    crate::diagnostics::MediaPmDiagnostic::error(
                        crate::diagnostics::MediaPmDiagnosticSubject::StateSave,
                        format!("failed to save mediapm state after workflow failure: {err}"),
                        Vec::new(),
                    )
                    .with_context(
                        crate::diagnostics::MediaPmDiagnosticContext::AfterWorkflowFailure,
                    ),
                );
            }

            // Library-facing chain preserves failed/blocked detail.
            let mut message = format!(
                "workflow failed before materialization: {workflow_failed_steps} failed step(s), {workflow_blocked_steps} blocked step(s)"
            );
            if workflow_failed_step_details.is_empty() {
                let _ = write!(
                    message,
                    "\n- {workflow_failed_steps} workflow step(s) failed (no step details reported)"
                );
            } else {
                for detail in &workflow_failed_step_details {
                    let _ = write!(message, "\n- {detail}");
                }
            }
            for detail in &workflow_blocked_step_details {
                let _ = write!(message, "\n- {detail}");
            }
            for diagnostic in &secondary_diagnostics {
                let _ = write!(message, "\n- {}", diagnostic.headline);
            }
            if let Some(report) = &tools_report {
                for warning in &report.warnings {
                    let _ = write!(message, "\n- tool-sync warning: {warning}");
                }
            }
            for warning in &hint_warnings {
                let _ = write!(message, "\n- tool-sync warning: {warning}");
            }
            return Err(MediaPmError::WorkflowFailureReported {
                message,
                diagnostics: secondary_diagnostics,
            });
        }
        for warning in &hint_warnings {
            if let Some(ref sink) = diagnostic_sink {
                sink.emit_warning(&mediapm_utils::report::format_diagnostic_warning_line(warning));
            }
        }
        warnings.extend(hint_warnings);
        tool_sync_hint_result?;

        let mut materialize_step = MaterializeStep::default();
        if run_materialize {
            let materialize_started = std::time::Instant::now();
            // `mediapm.ncl` is reloaded only when a workflow step changed it:
            // the fingerprint compares the bytes on disk with the ones this
            // sync evaluated, so an untouched file reuses the parsed document
            // and a rewritten one is read fresh.
            let mut document = document_if_unchanged(
                &effective_paths.mediapm_ncl,
                &document,
                mediapm_ncl_fingerprint,
            )?;
            // The generated document is the value the tool phase saved and the
            // workflows ran against; a reload here would evaluate the same
            // bytes again. A workflow step process can still rewrite the file,
            // so the reuse is decided on the bytes: the carried value is kept
            // only while the file holds the content it was decoded from.
            let generated_doc = generated_document_if_unchanged(
                &effective_paths,
                carried_generated_doc,
                generated_doc_fingerprint,
            )?;
            let conductor_state = self.conductor.get_state()?;

            let deployments = ToolDeployments::from_records(&state.managed_tools);
            materializer::backfill_source_variant_hashes_from_workflow_outputs(
                &mut document,
                &generated_doc,
                &deployments,
                &conductor_state,
                self.conductor.cas(),
            )
            .await?;

            // 6 – 7. Reuse the service's CAS and run the materializer. Opening a
            // second `FileSystemCas` at the same store root would fail with
            // `LockContention`, since the service constructor already holds the
            // directory lock for its lifetime.
            //
            // The materialization screen is derived from the same sync terminal as
            // the workflow screen — the one-terminal rule, not one draw target per
            // screen. It is built only after the workflow screen has been joined,
            // and after the fallible lookups below: a screen ends Active when it is
            // joined by Drop, so an early error must not commit a live row.
            let materialize_env_pairs = crate::child_env::host_inherited_env_pairs(
                self.resolve_effective_runtime_storage_from(&document)
                    .conductor
                    .environment
                    .platform_inherited_env_vars
                    .value(),
            );
            let materialize_deadline = materialize_timeout.map(phase_deadline).transpose()?;
            let (materialize_group, materialize_overall_handle) =
                terminal.screen().with_overall("materializing", 1).build();
            let materialize_pg: Option<Arc<dyn ProgressScreenApi + Send + Sync>> =
                Some(Arc::new(materialize_group));
            let materialize_overall: Option<Arc<dyn ProgressBarApi>> =
                Some(Arc::new(materialize_overall_handle));
            let materialize_result = materializer::sync_hierarchy_until(
                &effective_paths,
                &document,
                &mut state,
                self.conductor.cas(),
                &conductor_state,
                &generated_doc,
                &deployments,
                materialize_pg.clone(),
                materialize_overall.clone(),
                Some(Arc::clone(&self.metadata_cache)),
                materialize_env_pairs,
                materialize_deadline,
            )
            .await;
            // The overall bar finishes red on the error paths the materializer
            // owns, but an error raised before it creates the bar (path
            // resolution, validation) leaves it unfinished: the join helper
            // finishes it red so the joined screen never shows a live bar, and
            // joins before `?` releases the draw target.
            let materialize_report = join_phase_screen(
                materialize_result,
                materialize_overall.as_deref(),
                materialize_pg.as_deref(),
            )?;

            // Notify observer: materialization phase complete.
            let materialize_elapsed = materialize_started.elapsed();
            if let Some(ref obs) = observer {
                obs.on_phase(crate::SyncPhaseReport::Materialization(
                    crate::MaterializationSyncSummary {
                        materialized_paths: materialize_report.materialized_paths,
                        skipped_paths: materialize_report.skipped_paths,
                        missing_paths: materialize_report.missing_paths,
                        removed_paths: materialize_report.removed_paths,
                        removed_empty_dirs: materialize_report.removed_empty_dirs,
                        warnings: materialize_report.notices.clone(),
                        errors: if materialize_report.missing_paths > 0 {
                            vec![format!(
                                "materialization left {} path(s) missing",
                                materialize_report.missing_paths
                            )]
                        } else {
                            Vec::new()
                        },
                        elapsed: materialize_elapsed,
                    },
                ));
            }

            let state_schema_ref = effective_paths.schema_export_dir.as_ref().map(|d| {
                crate::materializer::outputs::relative_json_ref(
                    &effective_paths.mediapm_state_json,
                    &d.join("mediapm-state").join("v5.schema.json"),
                )
            });
            save_mediapm_state_document(
                &effective_paths.mediapm_state_json,
                &state,
                state_schema_ref,
            )?;

            // 8. Gather warnings from materializer.
            warnings.extend(materialize_report.notices.iter().cloned());
            if let Some(ref sink) = diagnostic_sink {
                for warning in &materialize_report.notices {
                    sink.emit_warning(&mediapm_utils::report::format_diagnostic_warning_line(
                        warning,
                    ));
                }
            }
            materialize_step = MaterializeStep {
                paths: materialize_report.materialized_paths,
                skipped: materialize_report.skipped_paths,
                removed: materialize_report.removed_paths,
                missing: materialize_report.missing_paths,
                removed_empty: materialize_report.removed_empty_dirs,
                elapsed: materialize_elapsed,
            };
            if let Some(ref sink) = summary_sink {
                sink.emit_line(&crate::output::render_materialize_step_line(&materialize_step));
            }
        } else if let Some(ref sink) = summary_sink {
            sink.emit_line(&crate::output::render_skipped_step_line("materialize"));
        }

        let tools_step =
            tools_report.as_ref().map_or_else(ToolsStep::default, |report| ToolsStep {
                added: report.added_tools,
                updated: report.updated_tools,
                pruned: report.pruned_tools,
                removed: report.removed_tools,
                unchanged: report.unchanged_tools,
                failed: report.failed_tools,
                elapsed: report.elapsed,
            });

        Ok(SyncSummary {
            version: SYNC_REPORT_VERSION,
            steps,
            tools: tools_step,
            workflow: WorkflowStep {
                executed: executed_steps,
                cached: cached_steps,
                failed: workflow_failed_steps,
                blocked: workflow_blocked_steps,
                elapsed: workflow_elapsed,
            },
            materialize: materialize_step,
            step_outputs_dirs,
            warnings,
            conductor_warnings,
        })
    }
}

impl MediaPmService<InMemoryCas> {
    /// Creates a new in-memory service at a temporary root.
    ///
    /// Useful for testing and short-lived operations. The boot resolves the
    /// same default policy as a fresh `mediapm.ncl`, through the conductor's
    /// public helper, so both service constructors agree on keyed mode.
    ///
    /// # Errors
    ///
    /// Returns an I/O error when the runtime root cannot be prepared, or a
    /// conductor error when the default policy cannot be satisfied.
    pub async fn new_in_memory() -> Result<Self, MediaPmError> {
        let root_dir = mediapm_utils::temp::runtime_dir_for_workspace(Path::new("in-memory"));
        let paths = MediaPmPaths::from_root(&root_dir);
        std::fs::create_dir_all(&paths.runtime_root).map_err(|source| MediaPmError::Io {
            operation: "create in-memory runtime root".to_string(),
            path: paths.runtime_root.clone(),
            source,
        })?;
        let default_secret = mediapm_conductor::config::InstanceKeySecretConfig::default();
        let config_policy = MediapmSecretPolicy {
            use_secret: *default_secret.use_secret.value(),
            require_generated_format: *default_secret.require_generated_format.value(),
        };
        // This constructor loads no document and takes no overrides, so the
        // built-in runtime defaults are the policy its conductor runs with; an
        // existing generated document is refreshed to exactly those values, the
        // same way the filesystem boot refreshes from its merged document. The
        // branch is parity-only: the constructor's fresh temp root never holds a
        // generated document, so no test reaches it and nothing here can change
        // a real run's policy.
        if paths.conductor_generated_ncl.exists() {
            mirror_runtime_into_generated_document(&paths, &MediaRuntimeStorage::default())?;
        }
        let policy = restrict_secret_policy(default_secret_policy(), config_policy);

        let cas = InMemoryCas::new();
        let config_paths = conductor_config_sources(&paths)
            .into_iter()
            .filter(|config_source| config_source.path().exists())
            .collect::<Vec<_>>();
        let runtime_storage = RuntimeStoragePaths::resolve_for(
            &paths.runtime_root,
            &PathOverrides {
                tmp: Some(paths.conductor_tmp_dir.clone()),
                schemas: Some(paths.conductor_schemas_dir.clone()),
                config_docs: Some(config_paths.clone()),
                state_file: Some(paths.conductor_state_config.clone()),
                ..PathOverrides::default()
            },
        );
        let boot = boot_secret_mode(&config_paths, &runtime_storage, &cas, policy).await?;
        persist_boot_verifier(
            &runtime_storage.state_file_path,
            &cas,
            boot.verifier,
            &paths.conductor_schemas_dir,
        )
        .await?;

        // Lifecycle/provisioned TTL come from the merged runtime config (defaults
        // when no document exists).
        let conductor = Conductor::new(runtime_storage, cas, boot.mode, boot.verifier);
        Ok(Self::new(conductor, paths))
    }
}

/// Reports a service dropped without an awaited shutdown.
///
/// The conductor's background pass can still write into a workspace that the
/// owner is about to remove, so skipping shutdown is misuse: outside unwinding
/// it is a panic, and during unwinding it is logged without masking the panic
/// already in flight. A completed shutdown stays idempotent.
impl<Cas: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static> Drop
    for MediaPmService<Cas>
{
    fn drop(&mut self) {
        const MISUSE: &str =
            "MediaPmService dropped without completed shutdown; call shutdown().await before drop";
        if self.shutdown_state.is_complete() {
            return;
        }
        if std::thread::panicking() {
            tracing::error!("{MISUSE}");
        } else {
            panic!("{MISUSE}");
        }
    }
}

/// Counts tool-sync-hint resolutions on the current thread.
///
/// A regression guard for the sync call site: the hint reopens the download
/// cache and re-resolves every declared tool, so it must run only when the
/// tool phase left work. Thread-local because lib tests run in parallel, and
/// the sync path it guards is synchronous on the caller's thread.
#[cfg(test)]
mod hint_resolutions {
    use std::cell::Cell;

    thread_local! {
        static COUNT: Cell<usize> = const { Cell::new(0) };
    }

    /// Records one tool resolution attempted by the hint.
    pub(super) fn record() {
        COUNT.with(|count| count.set(count.get() + 1));
    }

    /// Returns the resolutions recorded since the last call and resets to zero.
    pub(super) fn take() -> usize {
        COUNT.with(|count| count.replace(0))
    }
}

/// Counts materialization-phase document reloads on the current thread, and
/// remembers what the last reload of each document carried.
///
/// A regression guard for the sync handoff: the tools/reconcile phases already
/// decoded both documents, so materialization must reuse them and re-read the
/// file only when its bytes changed. The remembered content lets a wiring test
/// assert materialization saw the rewritten document, not merely that it read
/// something. Thread-local because lib tests run in parallel, and the sync path
/// it guards is synchronous on the caller's thread.
#[cfg(test)]
mod materialize_document_reloads {
    use std::cell::{Cell, RefCell};

    use super::{MediaPmDocument, NickelDocument};

    thread_local! {
        static MEDIAPM_NCL: Cell<usize> = const { Cell::new(0) };
        static GENERATED: Cell<usize> = const { Cell::new(0) };
        static LAST_MEDIAPM_TOOLS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
        static LAST_GENERATED_WORKFLOWS: RefCell<Vec<String>> =
            const { RefCell::new(Vec::new()) };
    }

    /// Records one reload of `mediapm.ncl` in the materialization phase and the
    /// tool names the reloaded document carried.
    pub(super) fn record_mediapm_ncl(document: &MediaPmDocument) {
        MEDIAPM_NCL.with(|count| count.set(count.get() + 1));
        LAST_MEDIAPM_TOOLS
            .with(|tools| *tools.borrow_mut() = document.tools_map().keys().cloned().collect());
    }

    /// Records one reload of the generated conductor document in the
    /// materialization phase and the workflow names it carried.
    pub(super) fn record_generated(document: &NickelDocument) {
        GENERATED.with(|count| count.set(count.get() + 1));
        LAST_GENERATED_WORKFLOWS.with(|workflows| {
            *workflows.borrow_mut() =
                document.workflows.value().iter().map(|workflow| workflow.name.clone()).collect();
        });
    }

    /// Returns `(mediapm.ncl, generated)` reloads since the last call and
    /// resets both to zero.
    pub(super) fn take() -> (usize, usize) {
        (MEDIAPM_NCL.with(|count| count.replace(0)), GENERATED.with(|count| count.replace(0)))
    }

    /// Tool names of the last reloaded `mediapm.ncl`.
    pub(super) fn last_mediapm_tools() -> Vec<String> {
        LAST_MEDIAPM_TOOLS.with(|tools| tools.borrow().clone())
    }

    /// Workflow names of the last reloaded generated document.
    pub(super) fn last_generated_workflows() -> Vec<String> {
        LAST_GENERATED_WORKFLOWS.with(|workflows| workflows.borrow().clone())
    }
}

#[cfg(test)]
mod tests {
    use indicatif::InMemoryTerm;
    #[cfg(feature = "media-tagger")]
    use mediapm_conductor::cache::Cache;
    use mediapm_conductor::decode_state_json;
    use mediapm_conductor::instance_key_secret::InstanceKeySecretPolicy;
    use mediapm_utils::progress::{TestDimensionSource, TrackStatus};

    use super::*;
    #[cfg(feature = "media-tagger")]
    use crate::config::ToolRegistryEntry;
    #[cfg(feature = "media-tagger")]
    use mediapm_conductor::cache::CacheDomainConfig;

    /// The document's metadata-cache TTL is the one the service's cache
    /// applies, so `runtime.mediapm.metadata_cache_ttl_seconds` is a
    /// live setting and not a documented-but-unread field.
    #[tokio::test]
    async fn metadata_cache_ttl_comes_from_the_runtime_document() {
        let root = mediapm_utils::temp::output_dir().expect("workspace tempdir");
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache tempdir");
        let mut document = MediaPmDocument::default();
        document.runtime_mut().mediapm_mut().metadata_cache_ttl_seconds =
            mediapm_utils::Value::Raw::Stated(7);
        save_mediapm_document(&root.path().join("mediapm.ncl"), &document)
            .expect("write the mediapm document");
        // Only the cache root is an override; the TTL has to travel from the
        // document through the merge.
        let runtime = MediaRuntimeStorage {
            user_cache_dir_override: Some(cache_root.path().to_path_buf()),
            user_config_dir_override: Some(cache_root.path().join("user-config")),
            ..MediaRuntimeStorage::default()
        };
        let service =
            MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime)
                .await
                .expect("service opens on a temp root");
        assert_eq!(
            service.metadata_cache.ttl_seconds(),
            7,
            "the opened cache must use the merged document TTL, not the one-day default"
        );
        service.shutdown().await.expect("service shuts down");
    }

    /// A false on either side narrows the policy; force switches remain an
    /// operator decision and a config document cannot turn them on.
    #[test]
    fn secret_policy_merge_is_restrictive_for_both_booleans() {
        let operator = InstanceKeySecretPolicy {
            use_secret: false,
            require_generated_format: true,
            force_generate: true,
            force_disable: false,
        };
        let config = MediapmSecretPolicy { use_secret: true, require_generated_format: false };
        assert_eq!(
            restrict_secret_policy(operator, config),
            InstanceKeySecretPolicy {
                use_secret: false,
                require_generated_format: false,
                force_generate: true,
                force_disable: false,
            }
        );
    }

    /// A V1 state envelope reaches the verifier write without being rejected
    /// by the direct JSON decoder. The CAS-aware migration is the only reader
    /// that understands version 1.
    #[tokio::test]
    async fn persist_boot_verifier_migrates_v1_state() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("conductor-state.json");
        std::fs::write(&path, r#"{"version":1,"instances":{},"aux":{}}"#)
            .expect("write V1 state envelope");
        let verifier: KeyedHash =
            format!("blake3-keyed:{}", "0".repeat(64)).parse().expect("verifier");

        let cas = InMemoryCas::new();
        let conductor_schemas_dir = dir.path().join("schemas").join("conductor");
        persist_boot_verifier(&path, &cas, Some(verifier), &conductor_schemas_dir)
            .await
            .expect("the boot verifier write must migrate V1 state");
        let bytes = std::fs::read(&path).expect("read state");
        let value: serde_json::Value = serde_json::from_slice(&bytes).expect("state is json");
        let schema_ref = value["$schema"].as_str().expect("$schema is a string");
        assert_eq!(schema_ref, "schemas/conductor/conductor-state/v7.schema.json");
        assert!(
            !schema_ref.contains("config/conductor"),
            "schema ref must not use legacy config/conductor path: {schema_ref}"
        );
        assert_eq!(
            decode_state_json(&bytes).expect("decode migrated state").instance_key_secret_verifier,
            Some(verifier)
        );
    }

    /// A no-op sync evaluates `mediapm.ncl` exactly once and re-reads neither
    /// document at the materialization boundary.
    ///
    /// The counts are the guard, not a stopwatch: paths, merged storage, the
    /// runtime refresh, tool reconciliation, and the tool-sync hint all read the
    /// same document, and the materialization phase reuses that evaluation when
    /// the file's bytes are unchanged. One is the floor: a per-phase or
    /// per-tool reload raises this immediately and deterministically, where a
    /// wall-clock bound would only flake. The generated conductor document is
    /// carried from the tool phase through the workflow phase into
    /// materialization, so its reload counter must stay zero too.
    ///
    /// The second sync also has to stay a no-op: no executed step and no
    /// written library path. A tool is declared so the recorded import entry
    /// exists and the hint's per-tool path is really exercised. The hint's own
    /// resolutions are counted as well: the first sync must resolve the tool
    /// (the phase deployed it), and the second must resolve none, which fails
    /// if the call site starts running the hint after a phase that left no
    /// work.
    ///
    /// The counters are thread-local, so this assumes the sync runs on the
    /// test's own thread: `#[tokio::test]` uses a current-thread runtime, and
    /// every document load in the sync path is synchronous on the polling
    /// thread. A load moved to a blocking-pool thread would escape the count,
    /// which is why the lower bound is asserted too.
    #[tokio::test]
    async fn a_no_op_sync_evaluates_the_document_once() {
        let root = mediapm_utils::temp::output_dir().expect("workspace tempdir");
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache tempdir");
        let runtime = MediaRuntimeStorage {
            user_cache_dir_override: Some(cache_root.path().to_path_buf()),
            user_config_dir_override: Some(cache_root.path().join("user-config")),
            tools: BTreeMap::from([(
                "import".to_string(),
                ToolRequirement {
                    recheck_seconds: mediapm_utils::Value::Raw::Stated(
                        crate::config::ToolRecheck::Never,
                    ),
                    ..ToolRequirement::default()
                },
            )]),
            ..MediaRuntimeStorage::default()
        };
        let mut service =
            MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime)
                .await
                .expect("service opens on a temp root");
        let options = || crate::SyncLibraryOptions { no_progress: true, ..Default::default() };

        Box::pin(service.sync_library_with_options(options())).await.expect("first sync");
        let _ = crate::config::nickel_io::document_evaluations::take();
        let _ = materialize_document_reloads::take();
        let first_hint_resolutions = hint_resolutions::take();
        assert!(
            first_hint_resolutions > 0,
            "the first sync deploys the declared tool, so the hint must resolve it: \
             {first_hint_resolutions}"
        );

        let second =
            Box::pin(service.sync_library_with_options(options())).await.expect("second sync");
        let evaluations = crate::config::nickel_io::document_evaluations::take();
        let (mediapm_ncl_reloads, generated_reloads) = materialize_document_reloads::take();
        let second_hint_resolutions = hint_resolutions::take();

        assert_eq!(
            second_hint_resolutions, 0,
            "a tool phase that deployed nothing new leaves the hint no tool to resolve; \
             a non-zero count means the hint ran anyway"
        );

        assert_eq!(
            evaluations, 1,
            "a no-op sync must evaluate mediapm.ncl exactly once, evaluated {evaluations}: \
             zero means the guard is not observing the sync, more than one means a phase \
             re-read an unchanged document"
        );
        assert_eq!(
            (mediapm_ncl_reloads, generated_reloads),
            (0, 0),
            "materialization must reuse the documents the earlier phases decoded"
        );
        assert_eq!(second.workflow.executed, 0, "second sync must execute no step");
        assert_eq!(second.materialize.paths, 0, "second sync must write no library path");
        service.shutdown().await.expect("service shutdown");
    }

    /// A second no-op sync reports zero work and keeps durable state files
    /// byte-identical.
    ///
    /// This pins the observable T10/D4 no-op contract: zero workflow
    /// executions, no managed outputs written, and no durable state-content
    /// change. The summary counters are the public proof; the file snapshots
    /// prove mediapm state, conductor state, and auth state stayed
    /// byte-identical.
    #[tokio::test]
    async fn a_second_sync_reports_zero_work_and_preserves_state_files() {
        #[derive(Debug, Clone, PartialEq, Eq)]
        struct FileSnapshot {
            bytes: Vec<u8>,
            len: u64,
            modified: Option<std::time::SystemTime>,
        }

        fn snapshot(path: &std::path::Path) -> Option<FileSnapshot> {
            let bytes = std::fs::read(path).ok()?;
            let metadata = std::fs::metadata(path).ok()?;
            Some(FileSnapshot { len: metadata.len(), modified: metadata.modified().ok(), bytes })
        }

        let root = mediapm_utils::temp::output_dir().expect("workspace tempdir");
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache tempdir");
        let runtime = MediaRuntimeStorage {
            user_cache_dir_override: Some(cache_root.path().to_path_buf()),
            user_config_dir_override: Some(cache_root.path().join("user-config")),
            tools: BTreeMap::from([(
                "import".to_string(),
                ToolRequirement {
                    recheck_seconds: mediapm_utils::Value::Raw::Stated(
                        crate::config::ToolRecheck::Never,
                    ),
                    ..ToolRequirement::default()
                },
            )]),
            ..MediaRuntimeStorage::default()
        };
        let mut service =
            MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime)
                .await
                .expect("service opens on a temp root");
        let options = || crate::SyncLibraryOptions { no_progress: true, ..Default::default() };

        let first =
            Box::pin(service.sync_library_with_options(options())).await.expect("first sync");
        assert_eq!(first.workflow.failed, 0, "first sync must not fail workflow steps");
        assert_eq!(first.workflow.blocked, 0, "first sync must not block workflow steps");

        let observed_paths = [
            service.paths().mediapm_state_json.clone(),
            service.paths().conductor_state_config.clone(),
            service.paths().auth_file.clone(),
        ];
        let before: Vec<(std::path::PathBuf, Option<FileSnapshot>)> =
            observed_paths.iter().map(|path| (path.clone(), snapshot(path))).collect();

        let _ = crate::config::nickel_io::document_evaluations::take();
        let _ = materialize_document_reloads::take();
        let _ = hint_resolutions::take();

        let second =
            Box::pin(service.sync_library_with_options(options())).await.expect("second sync");

        let evaluations = crate::config::nickel_io::document_evaluations::take();
        let (mediapm_ncl_reloads, generated_reloads) = materialize_document_reloads::take();
        let second_hint_resolutions = hint_resolutions::take();

        assert_eq!(second.workflow.executed, 0, "second sync must execute no workflow step");
        assert_eq!(second.workflow.cached, 0, "second sync has no managed workflow to cache");
        assert_eq!(second.workflow.failed, 0, "second sync must not fail workflow steps");
        assert_eq!(second.workflow.blocked, 0, "second sync must not block workflow steps");
        assert_eq!(second.materialize.paths, 0, "second sync must write no managed output path");
        assert_eq!(second.materialize.removed, 0, "second sync must remove no managed output path");
        assert_eq!(second.materialize.missing, 0, "second sync must report no missing output");
        assert_eq!(
            second_hint_resolutions, 0,
            "a no-op second sync must not resolve tool-sync hints"
        );
        assert_eq!(
            evaluations, 1,
            "a no-op second sync must evaluate mediapm.ncl once, got {evaluations}"
        );
        assert_eq!(
            (mediapm_ncl_reloads, generated_reloads),
            (0, 0),
            "a no-op second sync must not reload materialization documents"
        );

        for (path, before_snapshot) in &before {
            let after_snapshot = snapshot(path);
            assert_eq!(
                after_snapshot.as_ref().map(|s| s.bytes.as_slice()),
                before_snapshot.as_ref().map(|s| s.bytes.as_slice()),
                "second sync must keep durable state file bytes identical: {}",
                path.display()
            );
        }

        service.shutdown().await.expect("service shutdown");
    }

    /// An awaited shutdown is safe to repeat: the second call observes the
    /// completion recorded by the first instead of quiescing the conductor
    /// again.
    #[tokio::test]
    async fn service_shutdown_is_idempotent() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let service = MediaPmService::new_fs_at(dir.path()).await.expect("service opens");

        service.shutdown().await.expect("first shutdown");
        service.shutdown().await.expect("second shutdown");
        assert!(service.shutdown_state.is_complete());
    }

    /// The conductor's sandbox tmp root is the workspace's OS-temp runtime
    /// dir that `MediaPmPaths` owns, not a `tmp/` inside the runtime root: the
    /// janitor only sweeps `mediapm-*` roots under the OS temp dir.
    #[tokio::test]
    async fn service_hands_the_conductor_the_workspace_tmp_dir() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let service = MediaPmService::new_fs_at(dir.path()).await.expect("service opens");

        let storage = service.conductor().storage_paths();
        assert_eq!(
            storage.conductor_tmp_dir,
            mediapm_utils::temp::runtime_dir_for_workspace(dir.path())
        );
        assert_ne!(
            storage.conductor_tmp_dir,
            service.paths().runtime_root.join("tmp"),
            "the runtime root's tmp/ is not the sandbox root the janitor sweeps"
        );

        service.shutdown().await.expect("shutdown");
    }

    /// A struct literal bypasses the validating deserializer, so the service
    /// entry point re-checks the identifier intents it is handed.
    ///
    /// D5: `MediaSourceSpec`'s `Deserialize` impl rejects a `required` intent on
    /// an identifier no resolution rung can produce, but a caller can build the
    /// same invalid value field by field. The invariant has to hold for that
    /// value too, which is why this constructs the spec directly instead of
    /// decoding it.
    #[tokio::test]
    async fn add_media_source_with_position_rejects_a_d5_invalid_struct_literal_source() {
        use crate::config::{IdentifierIntent, MediaIdentifiers};

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let mut service = MediaPmService::new_fs_at(dir.path()).await.expect("service opens");
        let source = MediaSourceSpec {
            identifiers: mediapm_utils::Value::Raw::Stated(MediaIdentifiers {
                isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
                ..MediaIdentifiers::default()
            }),
            ..MediaSourceSpec::default()
        };
        let uri = Url::parse("https://example.invalid/media").expect("a valid media uri");

        let error = service
            .add_media_source_with_position(
                &source,
                "media".to_string(),
                &uri,
                None,
                None,
                AddInsertPosition::End,
                false,
            )
            .expect_err("a required non-producible identifier must be rejected");
        match error {
            MediaPmError::Workflow(message) => assert!(
                message.contains("isrc"),
                "the rejection must name the invalid identifier: {message}"
            ),
            other => panic!("expected a workflow validation error, got {other:?}"),
        }

        service.shutdown().await.expect("service shutdown");
    }

    /// Dropping an unquieted service reports the missing awaited shutdown.
    ///
    /// The panic is caught here so the assertion can name the remedy the
    /// contract owes its callers instead of relying on a test harness panic.
    #[test]
    fn service_drop_without_shutdown_reports_misuse() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let runtime = tokio::runtime::Runtime::new().expect("runtime");
            let service = runtime.block_on(MediaPmService::new_fs_at(dir.path())).expect("service");
            drop(service);
        }));
        let panic = result.expect_err("drop must report a skipped shutdown");
        let message = panic.downcast_ref::<String>().expect("string panic payload");
        assert!(message.contains("call shutdown().await before drop"), "{message}");
    }

    /// `--no-progress` selects an inert terminal instead of a live one.
    ///
    /// The observable is the terminal's own liveness contract: a live terminal
    /// hands the screen the overall handle it asked for, while
    /// [`ProgressTerminal::disabled`] returns no-op handles that report no total
    /// at all. A run that opened a live terminal and then ignored it — the shape
    /// of the `--no-progress` defect — reports a driven total here.
    #[test]
    fn no_progress_selects_an_inert_terminal() {
        let inert = sync_progress_terminal(SyncProgressOverrides::default(), true);
        let (inert_screen, inert_overall) = inert.screen().with_overall("syncing tools", 1).build();
        assert_eq!(
            inert_overall.total(),
            0,
            "a suppressed sync must not open a live terminal with a driven overall bar"
        );
        inert_screen.join();
    }

    /// A caller-supplied terminal is used as given, even when suppression is
    /// requested — and that supplies the control this file's other assertion
    /// needs.
    ///
    /// Without it, `no_progress_selects_an_inert_terminal` would also pass if
    /// the selection helper returned an inert terminal unconditionally, which
    /// would silently suppress every sync.
    #[test]
    fn injected_terminal_is_used_as_given() {
        // A live but silent terminal: its frames go to an in-memory grid
        // paired with the gate (`with_term_like`) and its pre-roll to a
        // capture, so the test never writes to fd 2.
        let injected = ProgressTerminal::builder()
            .with_term_like(Box::new(InMemoryTerm::new(4, 80)))
            .with_ticker_enabled(false)
            .with_pre_roll_capture(Box::new(InMemoryTerm::new(1, 1)))
            .build();
        let selected = sync_progress_terminal(
            SyncProgressOverrides { terminal: Some(injected), no_progress: true },
            true,
        );
        let (selected_screen, selected_overall) =
            selected.screen().with_overall("syncing tools", 1).build();
        assert_eq!(
            selected_overall.total(),
            1,
            "an injected terminal must be used as given, not replaced by an inert one"
        );
        selected_screen.join();
    }

    /// The tag and commit the `yt-dlp` provider resolves a `latest` requirement
    /// to, seeded into the cache the check reads.
    #[cfg(feature = "media-tagger")]
    const YT_DLP_SEEDED_TAG: &str = "2025.07.15";
    /// The commit `yt-dlp`'s seeded `latest` tag resolves to.
    #[cfg(feature = "media-tagger")]
    const YT_DLP_SEEDED_COMMIT: &str = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0";

    /// Seeds the override cache's `tool_metadata` domain with the fields the
    /// `yt-dlp` provider resolves a `latest` requirement to, so the resolve
    /// behind [`MediaPmService::logical_tool_requires_sync`] reaches no network.
    ///
    /// The key is built from [`crate::tools::provider::github_api_base`], the
    /// same base the provider builds it from, so a redirected seam still finds
    /// this seed. The `Cache` is stopped with [`Cache::shutdown`] before
    /// return: dropping the handle only requests that stop, and the
    /// service's own open contends with the store lock the background task
    /// still holds, while a prune pass it had in flight would write into a
    /// root the caller later removes.
    #[cfg(feature = "media-tagger")]
    async fn seed_yt_dlp_latest_metadata(cache_root: &Path) {
        let domain = CacheDomainConfig {
            domain: "tool_metadata".to_string(),
            index_file_name: "tool_metadata.json".to_string(),
            entry_ttl_seconds: 24 * 60 * 60,
            index_schema_ref: None,
        };
        let cache = Cache::open(cache_root, &[domain]).await.expect("seed cache opens");
        let api_key = format!(
            "{}/repos/yt-dlp/yt-dlp/releases/latest",
            crate::tools::provider::github_api_base()
        );
        cache
            .store_bytes(
                "tool_metadata",
                &api_key,
                format!("{YT_DLP_SEEDED_TAG}\n{YT_DLP_SEEDED_COMMIT}").as_bytes(),
            )
            .await;
        cache.shutdown().await;
    }

    /// Builds the registry record a completed sync writes for one tool.
    ///
    /// The content-map hash is a parameter because that field is the whole
    /// subject: a record with no content-map hash and a fetched tool whose
    /// bytes never landed differ in nothing else.
    #[cfg(feature = "media-tagger")]
    fn recorded_tool(
        tool_id: &str,
        canonical_version: &str,
        content_map_hash: &str,
    ) -> ToolRegistryEntry {
        ToolRegistryEntry {
            tool_id: tool_id.to_string(),
            version: format!("{}+{}", env!("CARGO_PKG_VERSION"), crate::global::MEDIAPM_GIT_HASH),
            canonical_version: canonical_version.to_string(),
            content_map_hash: content_map_hash.to_string(),
            deployed_at: mediapm_utils::Timestamp::default(),
            resolved_tag: None,
            resolved_version: None,
            resolved_vcs_hash: None,
        }
    }

    /// A managed tool record with an empty content-map hash still needs sync
    /// when its payload is missing.
    ///
    /// Both records here carry the canonical version the provider resolves, so
    /// the version clause answers "unchanged" and the content-map clause decides
    /// alone. `media-tagger` is a payload tool (the self-binary payload is
    /// provisioned for it), so an empty content map means its payload is missing
    /// and a sync is owed, just like a fetched tool. `yt-dlp` is fetched, so the
    /// same empty map means its payload is missing and a sync is owed.
    #[cfg(feature = "media-tagger")]
    #[tokio::test]
    async fn payload_tool_builtin_needs_sync_when_payload_is_missing() {
        let root = mediapm_utils::temp::output_dir().expect("workspace tempdir");
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache tempdir");
        seed_yt_dlp_latest_metadata(cache_root.path()).await;

        let builtin_id = crate::tools::workflows::media_tagger::MEDIA_TAGGER_TOOL_ID;
        let runtime = MediaRuntimeStorage {
            user_cache_dir_override: Some(cache_root.path().to_path_buf()),
            user_config_dir_override: Some(cache_root.path().join("user-config")),
            tools: BTreeMap::from([
                (builtin_id.to_string(), ToolRequirement::default()),
                ("yt-dlp".to_string(), ToolRequirement::default()),
            ]),
            ..MediaRuntimeStorage::default()
        };
        let service =
            MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime)
                .await
                .expect("service opens on a temp root");

        let mut state = MediaPmState::default();
        state.managed_tools.push(recorded_tool(builtin_id, crate::global::MEDIAPM_GIT_HASH, ""));
        state.managed_tools.push(recorded_tool("yt-dlp", YT_DLP_SEEDED_COMMIT, ""));

        assert!(
            service
                .logical_tool_requires_sync(builtin_id, &state, CacheTtls::default())
                .await
                .expect("media-tagger sync check"),
            "a recorded media-tagger payload tool with an empty content map needs sync: \
             the self-binary payload must be provisioned"
        );
        assert!(
            service
                .logical_tool_requires_sync("yt-dlp", &state, CacheTtls::default())
                .await
                .expect("fetched tool sync check"),
            "a fetched tool whose record has an empty content map still needs a sync"
        );
        service.shutdown().await.expect("service shutdown");
    }

    /// The tool check's download-cache open applies the resolved runtime
    /// policy: the non-default reconstructed-bytes TTL reaches the opened
    /// cache, so an open that silently kept the CAS default fails here.
    #[cfg(feature = "media-tagger")]
    #[tokio::test]
    async fn logical_tool_requires_sync_opens_with_the_runtime_policy() {
        let root = mediapm_utils::temp::output_dir().expect("workspace tempdir");
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache tempdir");
        seed_yt_dlp_latest_metadata(cache_root.path()).await;

        let runtime = MediaRuntimeStorage {
            user_cache_dir_override: Some(cache_root.path().to_path_buf()),
            user_config_dir_override: Some(cache_root.path().join("user-config")),
            tools: BTreeMap::from([("yt-dlp".to_string(), ToolRequirement::default())]),
            cas: mediapm_conductor::config::RuntimeCasConfig {
                verify_on_read: mediapm_utils::Value::Resolved::Explicit(
                    mediapm_conductor::config::VerifyOnReadConfig {
                        always: mediapm_utils::Value::Resolved::Explicit(true),
                        ..mediapm_conductor::config::VerifyOnReadConfig::default()
                    },
                ),
                maintenance_interval_seconds: mediapm_utils::Value::Resolved::Explicit(
                    mediapm_conductor::defaults::DEFAULT_CAS_MAINTENANCE_INTERVAL_SECONDS,
                ),
                reconstructed_cache_ttl_seconds: mediapm_utils::Value::Resolved::Explicit(123),
            },
            ..MediaRuntimeStorage::default()
        };
        let service =
            MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime)
                .await
                .expect("service opens on a temp root");

        let mut state = MediaPmState::default();
        state.managed_tools.push(recorded_tool("yt-dlp", YT_DLP_SEEDED_COMMIT, ""));

        let _ = crate::global::opened_cache_policy::take();
        assert!(
            service
                .logical_tool_requires_sync("yt-dlp", &state, CacheTtls::default())
                .await
                .expect("fetched tool sync check"),
            "a fetched tool whose record has an empty content map still needs a sync"
        );
        assert_eq!(
            crate::global::opened_cache_policy::take(),
            Some(123),
            "the runtime's reconstructed-bytes cache TTL reaches the tool check's download cache",
        );
        service.shutdown().await.expect("service shutdown");
    }

    /// A tool phase that deployed nothing new leaves the sync hint no work.
    ///
    /// The hint exists to catch a tool left behind by a run that did not
    /// reconcile it; a phase that reconciled every tool and deployed nothing
    /// new cannot leave one, so re-resolving each tool is pure repetition.
    #[test]
    fn tool_phase_without_changes_leaves_no_sync_hint_work() {
        let summary =
            |added: usize, updated: usize, failed: usize, unchanged: usize| ToolsSyncSummary {
                added_tools: added,
                updated_tools: updated,
                pruned_tools: 1,
                removed_tools: 1,
                unchanged_tools: unchanged,
                failed_tools: failed,
                notices: Vec::new(),
                warnings: Vec::new(),
                elapsed: std::time::Duration::default(),
            };
        assert!(
            !MediaPmService::<FileSystemCas>::tool_phase_leaves_sync_hint_work(&summary(
                0, 0, 0, 3
            )),
            "a phase with no deployment change leaves nothing to re-resolve"
        );
        for changed in [summary(1, 0, 0, 0), summary(0, 1, 0, 0), summary(0, 0, 1, 0)] {
            assert!(
                MediaPmService::<FileSystemCas>::tool_phase_leaves_sync_hint_work(&changed),
                "a phase that changed or failed a tool keeps the hint: {changed:?}"
            );
        }
    }

    /// Checks the registry-owned example shape: no credential name is
    /// documented, and no live line assigns a value. Commented `# NAME=value`
    /// lines are the writer's reference format, so only non-comment lines are
    /// held to the empty-value rule.
    fn assert_credential_names_are_absent_from_example(example: &str) {
        for name in
            ["ACOUSTID_API_KEY", "MUSICBRAINZ_OAUTH_CLIENT_ID", "MUSICBRAINZ_OAUTH_CLIENT_SECRET"]
        {
            assert!(!example.contains(name), "the example must not list {name}: {example}");
        }
        for line in example.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            assert!(
                line.split_once('=').is_some_and(|(_, value)| value.trim().is_empty()),
                "the example must never carry a live value: {line}\n{example}"
            );
        }
    }

    /// The registry writer must omit credential names and carry no credential
    /// values into the reference file.
    #[test]
    fn the_composed_env_registry_writes_no_credential_names_or_values() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        mediapm_conductor::runtime_env::ensure_runtime_env_files(
            dir.path(),
            &crate::env_registry::composed_env_registry(),
        )
        .expect("write the runtime env pair");

        let example = std::fs::read_to_string(dir.path().join(".env.example"))
            .expect("read the registry-written example");
        assert_credential_names_are_absent_from_example(&example);
    }

    /// Service construction must publish the registry-owned example before
    /// any refresh: a fresh workspace has no other writer to supply it.
    #[tokio::test]
    async fn construction_writes_the_registry_owned_env_example() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let service = MediaPmService::new_fs_at(dir.path()).await.expect("service opens");

        let example = std::fs::read_to_string(dir.path().join(".mediapm").join(".env.example"))
            .expect("read the construction-written example");
        assert_credential_names_are_absent_from_example(&example);
        service.shutdown().await.expect("service shutdown");
    }

    /// Re-ensuring after an external edit repairs the example to exactly the
    /// bytes the registry rendered on the first call.
    #[test]
    fn the_composed_env_registry_repairs_a_tampered_example() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let registry = crate::env_registry::composed_env_registry();
        mediapm_conductor::runtime_env::ensure_runtime_env_files(dir.path(), &registry)
            .expect("write the runtime env pair");
        let path = dir.path().join(".env.example");
        let rendered = std::fs::read(&path).expect("read the rendered example");

        std::fs::write(&path, "# tampered\n").expect("tamper the example");
        mediapm_conductor::runtime_env::ensure_runtime_env_files(dir.path(), &registry)
            .expect("re-ensure the runtime env pair");

        let restored = std::fs::read(&path).expect("read the restored example");
        assert_eq!(restored, rendered, "a repaired example must match the rendered bytes");
        assert!(!restored.starts_with(b"# tampered"), "the tampered line survived");
    }

    /// A refresh must leave the registry's rendered example in place: the
    /// service itself must not publish a second, hand-maintained copy.
    #[tokio::test]
    async fn refresh_keeps_the_registry_owned_env_example() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let service = MediaPmService::new_fs_at(dir.path()).await.expect("service opens");
        service.refresh_runtime_configuration().expect("refresh runtime configuration");

        let example = std::fs::read_to_string(dir.path().join(".mediapm").join(".env.example"))
            .expect("read the refreshed example");
        assert!(
            example.starts_with(mediapm_utils::generated::GENERATED_FILE_BANNER),
            "the registry-owned example must start with the shared generated banner:\n{example}"
        );
        service.shutdown().await.expect("service shutdown");
    }

    /// The runtime .gitignore must hold the conductor defaults plus mediapm's
    /// entries exactly once, in alphabetical order, including the auth token
    /// file and the conductor-owned outputs directory.
    #[test]
    fn mediapm_runtime_gitignore_covers_env_and_auth_paths() {
        let expected = concat!(
            "/.env\n",
            "/.env.example\n",
            "/.env.generated\n",
            "/auth.json\n",
            "/cache/\n",
            "/instance-key-secret.hex\n",
            "/outputs/\n",
            "/tools/\n",
        );

        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let runtime_root = dir.path().join(".mediapm");
        std::fs::create_dir_all(&runtime_root).expect("create runtime root");
        mediapm_conductor::runtime_env::ensure_runtime_gitignore(&runtime_root)
            .expect("ensure conductor .gitignore");
        mediapm_conductor::runtime_env::extend_runtime_gitignore(
            &runtime_root,
            MEDIAPM_EXTRA_GITIGNORE,
        )
        .expect("extend runtime gitignore");

        let content =
            std::fs::read_to_string(runtime_root.join(".gitignore")).expect("read .gitignore");
        assert_eq!(content, expected, "merged runtime .gitignore is sorted and deduped");

        mediapm_conductor::runtime_env::extend_runtime_gitignore(
            &runtime_root,
            MEDIAPM_EXTRA_GITIGNORE,
        )
        .expect("re-extend runtime gitignore");
        assert_eq!(
            std::fs::read_to_string(runtime_root.join(".gitignore")).expect("re-read .gitignore"),
            expected,
            "a repeated extend is byte-identical"
        );
    }

    /// A terminal whose frames land in an in-memory grid, so the workflow
    /// screen lifecycle can be driven without writing to the test log.
    fn in_memory_terminal() -> ProgressTerminal {
        ProgressTerminal::builder()
            .with_term_like(Box::new(InMemoryTerm::new(24, 80)))
            .with_dim_source(Arc::new(TestDimensionSource::new((24, 80))))
            .with_pre_roll_capture(Box::new(InMemoryTerm::new(1, 1)))
            .with_ticker_enabled(false)
            .capacity(24)
            .build()
    }

    /// The second workflow's overall bar starts Active at zero with its own
    /// total: it never inherits the first run's Success or position.
    ///
    /// The second [`WorkflowScreen::open`] succeeding is itself the proof that
    /// the first screen was joined: a terminal allows exactly one live screen.
    #[test]
    fn a_workflow_screen_is_fresh_after_the_previous_one_closes() {
        let terminal = in_memory_terminal();

        let first = WorkflowScreen::open(&terminal);
        let first_bar = first.overall().expect("overall bar");
        assert_eq!(first_bar.snapshot().position, 0);
        assert_eq!(first_bar.snapshot().total, 1);
        assert_eq!(first_bar.snapshot().status, TrackStatus::Active);
        assert!(!first_bar.is_finished());
        // What a run does to the first bar, then the facade's clean finish.
        first_bar.advance(1);
        first_bar.finish_success();
        first.close(false);
        assert_eq!(first_bar.snapshot().status, TrackStatus::Success);

        let second = WorkflowScreen::open(&terminal);
        let second_bar = second.overall().expect("overall bar");
        assert_eq!(
            second_bar.snapshot().position,
            0,
            "the second bar must not inherit the first run's position"
        );
        assert_eq!(second_bar.snapshot().total, 1, "the second bar must carry its own total");
        assert_eq!(
            second_bar.snapshot().status,
            TrackStatus::Active,
            "the second bar must not inherit the first run's Success"
        );
        assert!(!second_bar.is_finished());
        second.close(false);
    }

    /// A failed workflow finishes its overall bar red and joins the screen, so
    /// the terminal is free for the next workflow.
    #[test]
    fn a_failed_workflow_screen_finishes_red_and_joins() {
        let terminal = in_memory_terminal();
        let screen = WorkflowScreen::open(&terminal);
        let bar = screen.overall().expect("overall bar");

        screen.close(true);

        assert_eq!(bar.snapshot().status, TrackStatus::Failed);
        assert!(bar.is_finished());
        // The screen was joined: the next workflow can open its own.
        WorkflowScreen::open(&terminal).close(false);
    }

    /// A phase error finishes a live overall row red and joins the screen
    /// before the error propagates.
    ///
    /// Both the tool and the materialization phase hand their result to
    /// [`join_phase_screen`]. The joined screen is proved by opening the next
    /// one: a terminal allows exactly one live screen, so the second open
    /// succeeds only if the first was joined.
    #[test]
    fn a_phase_error_finishes_its_overall_row_red_and_joins_the_screen() {
        for label in ["syncing tools", "materializing"] {
            let terminal = in_memory_terminal();
            let (screen, overall) = terminal.screen().with_overall(label, 1).build();

            let error = join_phase_screen::<(), _>(
                Err(MediaPmError::Workflow(format!("{label} failed"))),
                Some(&overall),
                Some(&screen),
            )
            .expect_err("the phase error is propagated");
            assert!(error.to_string().contains(label), "the phase error survives, got {error}");
            assert_eq!(
                overall.snapshot().status,
                TrackStatus::Failed,
                "an abandoned overall row must be red, not left active: {label}"
            );
            assert!(overall.is_finished(), "the row must be finished before the screen joins");

            terminal.screen().with_overall("next phase", 1).build().0.join();
        }
    }

    /// A row the phase already finished keeps its own status: the helper is a
    /// fallback finisher, not a second owner.
    #[test]
    fn a_finished_overall_row_is_not_finished_again() {
        let terminal = in_memory_terminal();
        let (screen, overall) = terminal.screen().with_overall("syncing tools", 1).build();
        overall.finish_success();

        join_phase_screen::<_, _>(Ok(()), Some(&overall), Some(&screen))
            .expect("the result passes");

        assert_eq!(
            overall.snapshot().status,
            TrackStatus::Success,
            "a finished row keeps its status instead of being finished red again"
        );
    }

    /// The materialization freshness decision is the file's bytes, not the
    /// phase order: an unchanged file reuses the evaluated document, and a
    /// rewritten one is loaded again and reflects the rewrite.
    #[tokio::test]
    async fn document_if_unchanged_reuses_until_the_file_is_rewritten() {
        let root = mediapm_utils::temp::output_dir().expect("workspace tempdir");
        let paths = MediaPmPaths::from_root(root.path());
        let document = crate::service_standalone::ensure_and_load_mediapm_document(&paths)
            .expect("default document");
        let fingerprint = configuration_file_fingerprint(&paths.mediapm_ncl)
            .expect("fingerprint the default document");
        let _ = materialize_document_reloads::take();

        let reused = document_if_unchanged(&paths.mediapm_ncl, &document, fingerprint)
            .expect("unchanged file reuses the evaluation");
        assert_eq!(reused.tools, document.tools);
        assert_eq!(materialize_document_reloads::take(), (0, 0));

        let mut rewritten = document.clone();
        rewritten.tools_map_mut().insert("import".to_string(), ToolRequirement::default());
        save_mediapm_document(&paths.mediapm_ncl, &rewritten).expect("rewrite mediapm.ncl");
        let reloaded = document_if_unchanged(&paths.mediapm_ncl, &document, fingerprint)
            .expect("rewritten file is loaded again");
        assert!(
            reloaded.tools_map().contains_key("import"),
            "the reload must see the rewritten document, not the evaluation the sync started with"
        );
        assert!(!document.tools_map().contains_key("import"));
        assert_eq!(materialize_document_reloads::take().0, 1);
    }

    /// A workflow step process that rewrites the configuration documents is
    /// seen by materialization.
    ///
    /// Each step is a separate process, so it can write `mediapm.ncl` or
    /// `mediapm.conductor.generated.ncl` while the workflow phase runs. The
    /// handoff therefore re-checks both files' bytes instead of assuming no
    /// later phase writes them: this rewrites both from the workflow phase's
    /// observer callback and asserts materialization reloaded exactly those
    /// documents, carrying the rewritten content.
    #[tokio::test]
    async fn a_workflow_phase_rewrite_is_reloaded_before_materialization() {
        use crate::SyncPhaseObserver;
        use crate::SyncPhaseReport;
        use crate::conductor_bridge::documents::save_conductor_generated_document;

        /// Rewrites both documents when the workflow phase completes.
        struct RewritingObserver {
            paths: MediaPmPaths,
        }

        impl SyncPhaseObserver for RewritingObserver {
            fn on_phase(&self, report: SyncPhaseReport) {
                if !matches!(report, SyncPhaseReport::Workflow(_)) {
                    return;
                }
                let mut document =
                    load_mediapm_document(&self.paths.mediapm_ncl).expect("read mediapm.ncl");
                document.tools_map_mut().insert("sd".to_string(), ToolRequirement::default());
                save_mediapm_document(&self.paths.mediapm_ncl, &document)
                    .expect("rewrite mediapm.ncl");
                let mut generated = load_conductor_generated_document(&self.paths)
                    .expect("read the generated document");
                generated.workflows.value_mut().push(mediapm_conductor::WorkflowSpec {
                    name: "mediapm.media.rewrite_probe".to_string(),
                    ..mediapm_conductor::WorkflowSpec::default()
                });
                save_conductor_generated_document(&self.paths, &mut generated)
                    .expect("rewrite the generated document");
            }
        }

        let root = mediapm_utils::temp::output_dir().expect("workspace tempdir");
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache tempdir");
        let runtime = MediaRuntimeStorage {
            user_cache_dir_override: Some(cache_root.path().to_path_buf()),
            user_config_dir_override: Some(cache_root.path().join("user-config")),
            tools: BTreeMap::from([(
                "import".to_string(),
                ToolRequirement {
                    recheck_seconds: mediapm_utils::Value::Raw::Stated(
                        crate::config::ToolRecheck::Never,
                    ),
                    ..ToolRequirement::default()
                },
            )]),
            ..MediaRuntimeStorage::default()
        };
        let mut service =
            MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime)
                .await
                .expect("service opens on a temp root");
        Box::pin(service.sync_library_with_options(crate::SyncLibraryOptions {
            no_progress: true,
            ..Default::default()
        }))
        .await
        .expect("first sync");
        let _ = materialize_document_reloads::take();
        let paths = service.paths().clone();

        Box::pin(service.sync_library_with_options(crate::SyncLibraryOptions {
            no_progress: true,
            observer: Some(Arc::new(RewritingObserver { paths })),
            ..Default::default()
        }))
        .await
        .expect("second sync");

        let (mediapm_ncl_reloads, generated_reloads) = materialize_document_reloads::take();
        assert_eq!(
            (mediapm_ncl_reloads, generated_reloads),
            (1, 1),
            "materialization must reload each document a workflow step rewrote"
        );
        assert!(
            materialize_document_reloads::last_mediapm_tools().contains(&"sd".to_string()),
            "materialization must carry the rewritten mediapm.ncl, not the sync-start evaluation"
        );
        assert!(
            materialize_document_reloads::last_generated_workflows()
                .contains(&"mediapm.media.rewrite_probe".to_string()),
            "materialization must carry the rewritten generated document"
        );
        service.shutdown().await.expect("service shutdown");
    }
}

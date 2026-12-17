//! High-level orchestration service for mediapm.
//!
//! [`MediaPmService`] composes CAS + Conductor into the media-facing API.
//! Callers create a service instance bound to a workspace root, then call
//! methods to add/remove sources, sync tools, sync the library, and
//! invalidate cached steps.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use mediapm_cas::{CasApi, CasMaintenanceApi, ConstraintApi, FileSystemCas, Hash, InMemoryCas};
use mediapm_conductor::cache::{Cache, CacheDomainConfig, ENTRY_TTL_SECONDS};
use mediapm_conductor::cache_user_level::default_mediapm_user_download_cache_root;
use mediapm_conductor::conductor_impl::boot_secret_mode;
use mediapm_conductor::instance_key_secret::InstanceKeySecretPolicy;
use mediapm_conductor::keyed_hash::KeyedHash;
use mediapm_conductor::provision::ProvisionedTool;
use mediapm_conductor::runtime_env::{ensure_runtime_env_files, extend_runtime_gitignore};
use mediapm_conductor::state::versions::decode_state_json_with_cas;
use mediapm_conductor::tools::provider::{ConfigVersionSpec, VersionSpec};
use mediapm_conductor::{
    Conductor, ConductorState, RuntimeStoragePaths, StepRef, encode_state_json,
};
use serde::Serialize;
use url::Url;

use crate::conductor_bridge::documents::{
    load_conductor_generated_document, load_conductor_user_document,
};
use crate::conductor_bridge::sync::{
    MediapmSecretPolicy, ToolDeployments, apply_resolved_field_backfills,
    mirror_secret_policy_into_generated_document, open_workspace_cas_store,
    reconcile_desired_tools_until,
};
use crate::config::ToolRecheck;
use crate::config::versions;
use crate::config::{
    MediaPmState, MediaRuntimeStorage, MediaSourceSpec, RuntimeBasePaths, ToolRequirement,
    load_mediapm_document, load_mediapm_state_document, save_mediapm_document,
    save_mediapm_state_document,
};
use crate::error::MediaPmError;
use crate::hierarchy::{
    insert_hierarchy_preset_node, remove_hierarchy_nodes_by_id, remove_hierarchy_nodes_by_media_id,
};
use crate::materializer;
use crate::metadata_cache::MetadataCache;
use crate::output::{ProgressBarApi, ProgressScreenApi, ProgressTerminal};
use crate::paths::{MediaPmPathOverrides, MediaPmPaths};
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

/// Mediapm-specific entries appended to the conductor-managed `.gitignore`
/// at service construction time. Keeps generated, machine-managed, and
/// local credential files out of version control.
const MEDIAPM_EXTRA_GITIGNORE: &str = concat!(
    "/cache/\n",
    "/tools/\n",
    "/step-output/\n",
    "/.env.example\n",
    "/auth.json\n",
    "/instance-key-secret.hex\n"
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
    let bytes = encode_state_json(&state).map_err(MediaPmError::Conductor)?;
    mediapm_utils::fs::write_bytes_atomically(path, &bytes).map_err(|source| MediaPmError::Io {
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
    // SAFETY: single deterministic process-global values; callers needing
    // isolation hold the process-env lock.
    unsafe {
        std::env::set_var(
            "MEDIAPM_TAGGER_CACHE_DIR",
            effective_paths.workspace_media_tagger_cache_dir(),
        );
        std::env::set_var("MEDIAPM_AUTH_FILE", auth_file);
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

/// Converts a `PathBuf` into an `Option`, treating empty buffers as `None`
/// (unset path override).
fn pathbuf_to_opt(p: PathBuf) -> Option<PathBuf> {
    if p.as_os_str().is_empty() { None } else { Some(p) }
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
        let metadata_cache = Arc::new(MetadataCache::open(&paths.workspace_mediapm_cache_dir()));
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
        let metadata_cache = Arc::new(MetadataCache::open(&paths.workspace_mediapm_cache_dir()));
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
        let overrides = MediaPmPathOverrides {
            mediapm_dir: pathbuf_to_opt(merged.paths.mediapm_dir.clone()),
            hierarchy_root_dir: pathbuf_to_opt(merged.paths.hierarchy_root_dir.clone()),
            conductor_config: pathbuf_to_opt(merged.paths.conductor_config.clone()),
            conductor_generated_config: pathbuf_to_opt(
                merged.paths.conductor_generated_config.clone(),
            ),
            conductor_state_config: pathbuf_to_opt(merged.paths.conductor_state_config.clone()),
            conductor_schema_dir: pathbuf_to_opt(merged.paths.conductor_schema_dir.clone()),
            media_state_config: pathbuf_to_opt(merged.paths.mediapm_state_config.clone()),
            env_file: pathbuf_to_opt(merged.paths.env_file.clone()),
            env_generated_file: pathbuf_to_opt(merged.paths.env_generated_file.clone()),
            auth_file: pathbuf_to_opt(merged.auth.file.clone()),
            mediapm_schema_dir: pathbuf_to_opt(merged.paths.mediapm_schema_dir.clone()).map(Some),
        };
        Ok(self.paths.with_overrides(&overrides))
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
        let mut doc = ensure_and_load_mediapm_document(&effective_paths)?;
        // Tools now live at the document level (not inside runtime).
        // Populate runtime.tools so merge_runtime_storage sees them.
        doc.runtime.tools = doc.tools;
        // doc.runtime is the boundary (grouped, Option) representation;
        // resolve it into the typed MediaRuntimeStorage before merging.
        let base_paths = RuntimeBasePaths {
            workspace_root: self.paths.root_dir.clone(),
            mediapm_dir: effective_paths.runtime_root.clone(),
        };
        let resolved_doc_runtime =
            versions::resolve_runtime_storage(&doc.runtime, &doc.auth, &base_paths);
        Ok(merge_runtime_storage(&resolved_doc_runtime, &self.runtime_storage_overrides))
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
            let effective = self.resolve_effective_runtime_storage()?;
            let desired = effective.tools.get(tool_id);
            // If no desired requirement is declared, the tool is considered
            // up-to-date when present in state.
            if desired.is_none() {
                return Ok(false);
            }
            // Authenticate the provider lookup with the stored GitHub
            // credential, exactly as the sync path does. A malformed auth
            // file is an error, never a silent anonymous request.
            let auth_file = self.resolve_effective_paths()?.auth_file;
            let github_token = crate::auth::github::credentials(&auth_file)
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
            let cache_root = match effective.cache_root_override.as_deref() {
                Some(root) => root.to_path_buf(),
                None => default_mediapm_user_download_cache_root().ok_or_else(|| {
                    MediaPmError::Workflow(
                        "could not determine default tool cache root".to_string(),
                    )
                })?,
            };
            let content_domain = CacheDomainConfig {
                domain: "tools".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: ENTRY_TTL_SECONDS,
            };
            let metadata_domain = CacheDomainConfig {
                domain: "tool_metadata".to_string(),
                index_file_name: "tool_metadata.json".to_string(),
                entry_ttl_seconds: 24 * 60 * 60,
            };
            // A warning check is a point-in-time read: it resolves metadata and
            // returns, so the 24-hour background prune loop a normal open
            // starts would only hold the store's lock past this call. Opening
            // without that background loop means the cache's drop releases the
            // lock immediately, which lets the next check in the same process
            // open the same store without contending with a lingering task.
            let cache = match Cache::open_without_background_with_strategies(
                &cache_root,
                &[content_domain, metadata_domain],
                effective.to_verify_strategies()?,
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
                &VersionSpec::from(&desired.unwrap().version_spec),
                Some((&cache, "tool_metadata")),
                crate::tools::provider::CacheBypass::default(),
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
    ) -> Result<Vec<String>, MediaPmError> {
        let effective = self.resolve_effective_runtime_storage()?;
        let mut needing_sync = Vec::new();
        for tool_id in effective.tools.keys() {
            if self.logical_tool_requires_sync(tool_id, state).await? {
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
    ) -> Result<(), MediaPmError> {
        let needing_sync = self.collect_tools_requiring_sync(state).await?;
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

        if document.media.contains_key(&media_id) {
            if overwrite {
                document.media.remove(&media_id);
                let _ = remove_hierarchy_nodes_by_media_id(&mut document.hierarchy, &media_id);
            } else {
                return Err(MediaPmError::Workflow(format!(
                    "media source '{media_id}' already exists in config",
                )));
            }
        }

        // Build the source spec from the provided template and metadata.
        let mut source = media_source.clone();
        if let Some(t) = title.filter(|s| !s.is_empty()) {
            source.title = t.to_string();
        }
        if let Some(d) = description.filter(|s| !s.is_empty()) {
            source.description = d.to_string();
        }
        source.validate_identifier_intents().map_err(MediaPmError::Workflow)?;

        document.media.insert(media_id.clone(), source);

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

        if document.media.contains_key(&resolved_media_id) {
            if overwrite {
                document.media.remove(&resolved_media_id);
                let _ =
                    remove_hierarchy_nodes_by_media_id(&mut document.hierarchy, &resolved_media_id);
            } else {
                return Err(MediaPmError::Workflow(format!(
                    "media source '{resolved_media_id}' already exists in config",
                )));
            }
        }

        // Fetch metadata via ffprobe (cache hit skips the probe).
        let effective = self.resolve_effective_runtime_storage()?;
        let env_pairs =
            crate::child_env::host_inherited_env_pairs(&effective.environment.inherited_env_vars);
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
            title: title.filter(|s| !s.is_empty()).map(str::to_string).unwrap_or_default(),
            description: description
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_default(),
            artist: String::new(),
            identifiers,
            metadata: BTreeMap::new(),
            variant_hashes: BTreeMap::new(),
            steps,
        };
        source.validate_identifier_intents().map_err(MediaPmError::Workflow)?;

        document.media.insert(resolved_media_id.clone(), source);

        // Also insert a hierarchy preset node for this source.
        if let Some(preset_node) = document.hierarchy.first_mut() {
            // Append the media folder node to the first root folder.
            let media_node = crate::hierarchy::local_hierarchy_media_children();
            preset_node.children.extend(media_node);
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

        insert_hierarchy_preset_node(&mut document.hierarchy, preset, position)?;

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

        if document.media.remove(media_id).is_none() {
            return Err(MediaPmError::Workflow(format!("media source '{media_id}' not found")));
        }

        // Remove hierarchy nodes that reference this media id.
        let _ = remove_hierarchy_nodes_by_media_id(&mut document.hierarchy, media_id);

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

        let removed = remove_hierarchy_nodes_by_id(&mut document.hierarchy, node_id);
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

        let removed = remove_hierarchy_nodes_by_media_id(&mut document.hierarchy, media_id);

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
            version_spec: version_spec.unwrap_or(ConfigVersionSpec::Latest),
            ..ToolRequirement::default()
        };

        document.tools.insert(tool_id.to_string(), requirement);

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

        if document.tools.remove(tool_id).is_none() {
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
    /// `step-0-0-import-…` for every medium of that shape — so selecting by id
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
        if !document.media.contains_key(media_id) {
            return Err(MediaPmError::Workflow(format!(
                "media source '{media_id}' not found in the document",
            )));
        }

        let workflow_id = crate::tools::workflows::managed_workflow_name(media_id);
        let generated_doc = load_conductor_generated_document(&effective_paths)?;
        let workflow = generated_doc
            .workflows
            .iter()
            .find(|workflow| workflow.name == workflow_id)
            .ok_or_else(|| {
                MediaPmError::Workflow(format!(
                    "workflow '{workflow_id}' is not in the generated conductor document; run \
                     'mediapm sync' so its steps exist before invalidating them",
                ))
            })?;

        let targeted_step_ids = crate::tools::workflows::step_ids_for_index(
            workflow.steps.iter().map(|step| step.id.clone()),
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

        // Load dotenv files.
        load_runtime_dotenv(&effective_paths.env_file, &effective_paths.env_generated_file);

        // Ensure conductor runtime env files exist.
        ensure_runtime_env_files(
            &effective_paths.runtime_root,
            &crate::env_registry::composed_env_registry(),
        )
        .map_err(MediaPmError::Conductor)?;
        extend_runtime_gitignore(&effective_paths.runtime_root, MEDIAPM_EXTRA_GITIGNORE)?;

        // Export the contract sources this document is validated against.
        export_config_contracts(
            effective_paths.schema_export_dir.as_deref(),
            &effective_paths.conductor_schema_dir,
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
    ) -> Result<ToolsSyncSummary, MediaPmError> {
        self.sync_tools_with_progress_overrides(
            recheck_override,
            no_progress,
            SyncProgressOverrides::default(),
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
        let effective_paths = self.resolve_effective_paths()?;
        let merged = self.resolve_effective_runtime_storage()?;

        // This entry point owns its own sync, so it owns its own terminal.
        // Under `--no-progress` that terminal is inert: no live terminal is
        // opened for a run that asked for no progress output.
        let terminal = sync_progress_terminal(overrides, no_progress);

        // This entry point runs the tool phase and nothing after it, so no step
        // ever executes from the payloads the phase materialized and the guards
        // end with it.
        self.sync_tools_from_document(
            &effective_paths,
            &merged,
            recheck_override,
            &terminal,
            false,
            None,
        )
        .await
        .map(|(summary, _payload_guards)| summary)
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
    /// Answers the summary together with the provision guards for the payloads
    /// this phase materialized. A caller that runs no later phase taking a
    /// payload drops them; a caller that does keeps them until that phase
    /// returns.
    async fn sync_tools_from_document(
        &mut self,
        effective_paths: &MediaPmPaths,
        runtime_storage: &MediaRuntimeStorage,
        recheck_override: Option<ToolRecheck>,
        terminal: &ProgressTerminal,
        repin_tools: bool,
        deadline: Option<PhaseDeadline>,
    ) -> Result<(ToolsSyncSummary, Vec<ProvisionedTool>), MediaPmError> {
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

        let inherited_env_vars = runtime_storage.environment.inherited_env_vars.clone();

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

        // The merged document is the single authority for these two booleans;
        // handing them in avoids rereading `mediapm.ncl` inside the phase.
        let secret_policy = MediapmSecretPolicy {
            use_secret: runtime_storage.instance_key_secret.use_secret,
            require_generated_format: runtime_storage.instance_key_secret.require_generated_format,
        };
        let tool_overall: Arc<dyn ProgressBarApi> = Arc::new(tool_overall);
        let outcome_result = reconcile_desired_tools_until(
            workspace_cas,
            effective_paths,
            secret_policy,
            &desired_tools,
            &inherited_env_vars,
            runtime_storage.materialization.payload_staging,
            recheck_override,
            &state,
            runtime_storage.cache_root_override.as_deref(),
            runtime_storage.self_binary_dir_override.as_deref(),
            &tool_screen,
            Some(Arc::clone(&tool_overall)),
            deadline,
        )
        .await;
        // The phase's screen is kept live through its `[prn]` prune bar, which
        // it registers only after the provisioning loop, so the join belongs
        // here on the error path too, after the phase has returned.
        let outcome =
            join_phase_screen(outcome_result, Some(tool_overall.as_ref()), Some(&tool_screen))?;
        let report = outcome.report;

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
        save_mediapm_state_document(&effective_paths.mediapm_state_json, &state)?;

        // Synthesize managed media workflows into the conductor generated
        // doc. Tool reconciliation (reconcile_desired_tools_until) loads, mutates,
        // and saves the generated doc internally, so reload both conductor
        // docs fresh here; the mediapm document is reloaded to stay aligned
        // with the persisted state.
        let user_doc = load_conductor_user_document(effective_paths)?;
        let mut generated_doc = load_conductor_generated_document(effective_paths)?;
        let document = ensure_and_load_mediapm_document(effective_paths)?;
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
            &document,
            &mut generated_doc,
            user_doc.as_ref(),
            &deployments,
            repin_tools,
            &invalidated_steps,
            &reuse_evidence,
        )?;

        Ok((
            ToolsSyncSummary {
                added_tools: report.tools_added,
                updated_tools: report.tools_updated,
                pruned_tools: report.pruned_tools,
                removed_tools: report.tools_removed,
                unchanged_tools: report.tools_skipped,
                failed_tools: report.tools_failed,
                github_account: report.github_account,
                warnings: report.warnings,
            },
            outcome.payload_guards,
        ))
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
            resolve_effective_paths_for_root(&root_dir, &runtime_storage_overrides);

        // Ensure parent directory exists.
        std::fs::create_dir_all(&effective_paths.runtime_root).map_err(|e| MediaPmError::Io {
            operation: "create runtime root directory".to_string(),
            path: effective_paths.runtime_root.clone(),
            source: e,
        })?;
        ensure_runtime_env_files(
            &effective_paths.runtime_root,
            &crate::env_registry::composed_env_registry(),
        )
        .map_err(MediaPmError::Conductor)?;
        extend_runtime_gitignore(&effective_paths.runtime_root, MEDIAPM_EXTRA_GITIGNORE)?;

        // Bootstrap the mediapm document so a fresh workspace has a default
        // `mediapm.ncl` on disk. Reconstructed workspaces keep their existing
        // document untouched.
        if !effective_paths.mediapm_ncl.exists() {
            let document = ensure_and_load_mediapm_document(&effective_paths)?;
            if let Some(parent) = effective_paths.mediapm_ncl.parent() {
                std::fs::create_dir_all(parent).map_err(|e| MediaPmError::Io {
                    operation: "create mediapm document directory".to_string(),
                    path: parent.to_path_buf(),
                    source: e,
                })?;
            }
            save_mediapm_document(&effective_paths.mediapm_ncl, &document)?;
        }

        // The document is the user-facing lifecycle knob; load it unconditionally
        // (the scaffold above only covers the first run), populate tools exactly as
        // `resolve_effective_runtime_storage` does, and merge with the service
        // overrides — the facade consumes `lifecycle.*` from that merged result.
        let mut document = ensure_and_load_mediapm_document(&effective_paths)?;
        // Tools now live at the document level (not inside runtime).
        // Populate runtime.tools so merge_runtime_storage sees them.
        document.runtime.tools = document.tools;
        let base_paths = RuntimeBasePaths {
            workspace_root: effective_paths.root_dir.clone(),
            mediapm_dir: effective_paths.runtime_root.clone(),
        };
        let resolved_doc_runtime =
            versions::resolve_runtime_storage(&document.runtime, &document.auth, &base_paths);
        let merged_runtime =
            merge_runtime_storage(&resolved_doc_runtime, &runtime_storage_overrides);

        // The generated conductor document is machine-owned and optional until
        // sync applies it. Refresh its two policy booleans from the merged
        // runtime storage only when the file exists, so a stale generated false
        // cannot outrank either the user document or a library override. Boot
        // uses those same merged booleans, which keeps provisioning and the
        // running conductor on one policy.
        let config_policy = MediapmSecretPolicy {
            use_secret: merged_runtime.instance_key_secret.use_secret,
            require_generated_format: merged_runtime.instance_key_secret.require_generated_format,
        };
        if effective_paths.conductor_generated_ncl.exists() {
            mirror_secret_policy_into_generated_document(&effective_paths, config_policy)?;
        }
        let policy = restrict_secret_policy(*operator_policy, config_policy);

        // Open the filesystem CAS.
        let conductor_cas_root = resolve_conductor_cas_root(&effective_paths);
        std::fs::create_dir_all(&conductor_cas_root).map_err(|e| MediaPmError::Io {
            operation: "create conductor CAS root directory".to_string(),
            path: conductor_cas_root.clone(),
            source: e,
        })?;
        let strategies = runtime_storage_overrides.to_verify_strategies()?;
        let cas = FileSystemCas::open_with_strategies(&conductor_cas_root, strategies)
            .await
            .map_err(|e| MediaPmError::Workflow(format!("failed to open filesystem CAS: {e}")))?;

        // Build the conductor. Wire the mediapm-managed conductor documents
        // (user + generated) and the volatile state file so `run_workflow`
        // loads the merged config and persists state across syncs.
        let runtime_storage = RuntimeStoragePaths {
            // The sandbox tmp root is the workspace's OS-temp runtime dir, not
            // a `tmp/` under the runtime root: the janitor sweeps `mediapm-*`
            // roots under the OS temp dir, and `MediaPmPaths` is the one
            // source of that path.
            conductor_tmp_dir: effective_paths.conductor_tmp_dir.clone(),
            ..RuntimeStoragePaths::new(&effective_paths.runtime_root).with_config_paths(
                vec![
                    effective_paths.conductor_user_ncl.clone(),
                    effective_paths.conductor_generated_ncl.clone(),
                ],
                effective_paths.conductor_state_config.clone(),
            )
        };
        // The conductor's own discovery skips missing optional user docs, so
        // the boot does the same here instead of failing a fresh workspace.
        let config_paths = [
            effective_paths.conductor_user_ncl.clone(),
            effective_paths.conductor_generated_ncl.clone(),
        ]
        .into_iter()
        .filter(|path| path.exists())
        .collect::<Vec<_>>();
        let boot = boot_secret_mode(&config_paths, &runtime_storage, &cas, policy).await?;
        persist_boot_verifier(&runtime_storage.state_file_path, &cas, boot.verifier).await?;
        let conductor = Conductor::new(runtime_storage, cas, boot.mode, boot.verifier)
            .with_gc_settings(
                merged_runtime.lifecycle.instance_ttl_seconds,
                merged_runtime.lifecycle.background_gc_interval_seconds,
            );

        Ok(Self::new_with_runtime_storage_overrides(
            conductor,
            effective_paths,
            runtime_storage_overrides,
        ))
    }

    /// Runs a full library sync (tools + materialization).
    ///
    /// # Errors
    ///
    /// Delegates to
    /// [`sync_library_with_tag_update_checks`](Self::sync_library_with_tag_update_checks).
    pub async fn sync_library(
        &mut self,
        verify_materialization: bool,
    ) -> Result<SyncSummary, MediaPmError> {
        self.sync_library_with_tag_update_checks(verify_materialization, None, false).await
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
        self.sync_library_with_progress_overrides(options, SyncProgressOverrides::default()).await
    }

    /// Runs a full library sync with an optional CLI recheck override.
    ///
    /// # Errors
    ///
    /// Delegates to
    /// [`sync_library_with_progress_overrides`](Self::sync_library_with_progress_overrides).
    pub async fn sync_library_with_tag_update_checks(
        &mut self,
        verify_materialization: bool,
        recheck_override: Option<ToolRecheck>,
        no_progress: bool,
    ) -> Result<SyncSummary, MediaPmError> {
        self.sync_library_with_progress_overrides(
            crate::SyncLibraryOptions {
                verify_materialization,
                recheck_override,
                no_progress,
                observer: None,
                repin_tools: false,
                steps: Vec::new(),
                phase_timeouts: crate::SyncPhaseTimeouts::default(),
            },
            SyncProgressOverrides::default(),
        )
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
        verify_materialization: bool,
        recheck_override: Option<ToolRecheck>,
        no_progress: bool,
        observer: Option<std::sync::Arc<dyn crate::SyncPhaseObserver + Send + Sync>>,
    ) -> Result<SyncSummary, MediaPmError> {
        self.sync_library_with_progress_overrides(
            crate::SyncLibraryOptions {
                verify_materialization,
                recheck_override,
                no_progress,
                observer,
                repin_tools: false,
                steps: Vec::new(),
                phase_timeouts: crate::SyncPhaseTimeouts::default(),
            },
            SyncProgressOverrides::default(),
        )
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
            verify_materialization,
            recheck_override,
            no_progress,
            observer,
            repin_tools,
            steps,
            phase_timeouts,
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

        let effective_paths = self.resolve_effective_paths()?;
        let merged = self.resolve_effective_runtime_storage()?;
        // R48/R51: export payload-tool env (cache dir + host auth path) before
        // any conductor load or run so ${env.*} step-input references resolve.
        export_payload_env(&effective_paths)?;

        let mut warnings: Vec<String> = Vec::new();

        // 1. Refresh runtime configuration.
        self.refresh_runtime_configuration()?;

        // 2. Sync tools, when selected. The phase derives its screen from the
        // sync's terminal, so the user's `--no-progress` flag reaches it through
        // the terminal rather than through a separate flag.
        let mut payload_guards = Vec::new();
        let tools_report = if run_tools {
            let tools_deadline = tools_timeout.map(phase_deadline).transpose()?;
            // The deadline is enforced inside the phase, around the provisioning
            // pool, so the download cache the phase opens is always shut down
            // before a timeout returns. Cancelling the phase from outside would
            // drop an open loop-starting cache, whose `Drop` panics.
            let (report, guards) = self
                .sync_tools_from_document(
                    &effective_paths,
                    &merged,
                    recheck_override,
                    &terminal,
                    repin_tools,
                    tools_deadline,
                )
                .await?;
            payload_guards = guards;
            Some(report)
        } else {
            None
        };
        // The guards hold every provisioned payload for the rest of this run:
        // the workflow phase executes managed tools and the materializer writes
        // their outputs, and `in_place` runs a step out of the very directory a
        // guard holds. Binding them here — not inside the tool phase, which has
        // already returned — is what keeps a prune or an expiry sweep from
        // removing a payload a live step is executing out of.
        let _payload_guards = payload_guards;

        if let Some(tools_report) = &tools_report {
            // Tool-phase notices lead the list: that phase runs first, so the
            // summary reads in run order.
            warnings.extend(tools_report.warnings.iter().cloned());

            // Notify observer: tool sync phase complete.
            if let Some(ref obs) = observer {
                obs.on_phase(crate::SyncPhaseReport::Tools(tools_report.clone()));
            }
        }

        // Tool sync rewrites `.env.generated`; reload dotenv so workflow
        // unified-config env inheritance captures fresh tool paths.
        load_runtime_dotenv(&effective_paths.env_file, &effective_paths.env_generated_file);

        // 3. Execute synthesized managed workflows through the conductor,
        // when selected. The generated doc is fully machine-managed; iterate
        // its managed `mediapm.media.*` workflows only (run_workflow resolves
        // each against the merged user + generated config).
        let mut executed_steps: usize = 0;
        let mut cached_steps: usize = 0;
        let mut workflow_failed_steps: usize = 0;
        let mut workflow_blocked_steps: usize = 0;
        let mut workflow_failed_step_details = Vec::new();
        let mut workflow_blocked_step_details = Vec::new();
        // Set when the workflow phase exported captured outputs; the final
        // summary prints it once. `None` is both "no outputs captured" and
        // "the export failed", which the warnings list disambiguates.
        let mut step_outputs_dir: Option<PathBuf> = None;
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
            // One deadline for the whole phase, not one per workflow: the
            // budget the caller set bounds the phase, and every managed
            // workflow runs inside it.
            let workflow_deadline = workflow_timeout.map(phase_deadline).transpose()?;
            let generated_doc = load_conductor_generated_document(&effective_paths)?;
            let workflow_names: Vec<String> = generated_doc
                .workflows
                .iter()
                .filter(|workflow| workflow.name.starts_with(MANAGED_WORKFLOW_PREFIX))
                .map(|workflow| workflow.name.clone())
                .collect();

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
                let workflow_screen = WorkflowScreen::open(&terminal);
                let run_options = conductor_run_workflow_options(
                    workflow_screen.group(),
                    workflow_screen.overall(),
                    workflow_deadline.map(|deadline| deadline.at),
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
                        warnings.push(warning.clone());
                        workflow_warnings.push(warning);
                    } else {
                        for detail in &summary.failed_step_details {
                            let detail = detail.to_string();
                            warnings.push(detail.clone());
                            workflow_errors.push(detail);
                        }
                    }
                }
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
                }));
            }

            // Export what the steps captured. The workflow screen is already
            // joined, so nothing here can print over a live bar; the one
            // directory line is the final summary's job. A failed export is a
            // Δ note, never a failed sync: the directory is a reading aid, and
            // the library is the product. The export code itself never panics;
            // `get_state()` panics on a poisoned lock rather than returning
            // `Err`, so the `Err` arm below is defensive only.
            match self.conductor.get_state() {
                Ok(conductor_state) => {
                    let directory = effective_paths.step_output_dir();
                    match export_step_outputs(
                        self.conductor.cas().as_ref(),
                        &directory,
                        &conductor_state,
                        &workflow_names,
                        workflow_failed_steps,
                    )
                    .await
                    {
                        Ok(exported) => step_outputs_dir = exported,
                        Err(error) => {
                            warnings.push(format!("step outputs were not written: {error}"));
                        }
                    }
                }
                Err(error) => warnings.push(format!(
                    "step outputs were not written: failed to read conductor state: {error}"
                )),
            }
        }

        // 4. Run the tool-sync hint and, when the workflow failed, abort before
        // any materialization load. The hint and state save must still happen on
        // the abort path (R53 / plan Task 7), but neither may mask the workflow
        // failure; secondary errors are appended to the workflow error instead.
        // Materialization-only loads stay after the abort so they cannot hide the
        // root cause.
        // The hint is about the tool phase's outcome, so a run that did not
        // sync tools does not ask it.
        let tool_sync_hint_result = if run_tools {
            self.append_tool_sync_hint_warning(&mut warnings, &state).await
        } else {
            Ok(())
        };

        if workflow_failed_steps > 0 {
            let save_result =
                save_mediapm_state_document(&effective_paths.mediapm_state_json, &state);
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
            if let Err(err) = &tool_sync_hint_result {
                let _ = write!(message, "\n- tool-sync hint failed after workflow failure: {err}");
            }
            if let Err(err) = save_result {
                let _ = write!(
                    message,
                    "\n- failed to save mediapm state after workflow failure: {err}"
                );
            }
            // The summary is the Ok path's only renderer, and this path returns
            // before it. Without carrying the notices into the error, a
            // tool-phase warning vanishes exactly when a later step fails. The
            // failed-step details were written above and are also in the notice
            // list, so their copies are skipped and each line appears once.
            for warning in &warnings {
                if message.contains(warning.as_str()) {
                    continue;
                }
                let _ = write!(message, "\n- {warning}");
            }
            return Err(MediaPmError::Workflow(message));
        }
        tool_sync_hint_result?;

        let mut materialize_step = MaterializeStep::default();
        if run_materialize {
            let mut document = load_mediapm_document(&effective_paths.mediapm_ncl)?;
            let generated_doc = load_conductor_generated_document(&effective_paths)?;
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
                &self.resolve_effective_runtime_storage()?.environment.inherited_env_vars,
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
                verify_materialization,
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
                    },
                ));
            }

            save_mediapm_state_document(&effective_paths.mediapm_state_json, &state)?;

            // 8. Gather warnings from materializer.
            warnings.extend(materialize_report.notices);
            materialize_step = MaterializeStep {
                paths: materialize_report.materialized_paths,
                skipped: materialize_report.skipped_paths,
                removed: materialize_report.removed_paths,
                missing: materialize_report.missing_paths,
                removed_empty: materialize_report.removed_empty_dirs,
            };
        }

        let tools_step =
            tools_report.as_ref().map_or_else(ToolsStep::default, |report| ToolsStep {
                added: report.added_tools,
                updated: report.updated_tools,
                pruned: report.pruned_tools,
                removed: report.removed_tools,
                unchanged: report.unchanged_tools,
                failed: report.failed_tools,
            });
        // The tools phase is the only phase that speaks to GitHub, so it owns
        // the account line: a pass that authenticated no request names nobody.
        let github_account = tools_report.as_ref().and_then(|report| report.github_account.clone());

        Ok(SyncSummary {
            version: SYNC_REPORT_VERSION,
            steps,
            tools: tools_step,
            workflow: WorkflowStep {
                executed: executed_steps,
                cached: cached_steps,
                failed: workflow_failed_steps,
                blocked: workflow_blocked_steps,
            },
            materialize: materialize_step,
            github_account,
            step_outputs_dir,
            warnings,
        })
    }
}

/// Largest captured output copied into the step-output directory, in bytes.
///
/// The directory is for reading what a step said, not for duplicating its
/// artifacts: a larger payload (a media file, an archive) stays in the CAS and
/// the manifest names it by hash. The cap also bounds what the export reads
/// into memory.
const STEP_OUTPUT_TEXT_LIMIT_BYTES: u64 = 1024 * 1024;

/// File name of the manifest that indexes an exported step-output directory.
const STEP_OUTPUT_MANIFEST_FILE: &str = "manifest.json";

/// Shape version of the step-output manifest.
const STEP_OUTPUT_MANIFEST_VERSION: u32 = 1;

/// Windows device names that cannot name a file or directory component.
const WINDOWS_RESERVED_COMPONENT_NAMES: [&str; 22] = [
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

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

/// One manifest row: what was captured, where it came from, and where it landed.
#[derive(Debug, Serialize)]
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
    /// Exported file relative to the directory, or `null` when only the hash
    /// is available (binary or oversized payload).
    file: Option<String>,
}

/// The manifest written into every exported step-output directory.
#[derive(Debug, Serialize)]
struct StepOutputManifest {
    /// Shape version of this manifest.
    version: u32,
    /// Every captured output the run exported, sorted by workflow, step, name.
    outputs: Vec<StepOutputManifestEntry>,
}

/// Why a step-output export stopped.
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

/// Collects the current captured outputs of every step in `workflow_names`.
///
/// Reads the conductor state's step pointers, so a step served from the cache
/// contributes the outputs its instance recorded, and a step with no instance
/// contributes nothing. Entries come out sorted by workflow, step, and output
/// name, which makes the manifest deterministic.
fn collected_step_outputs(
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

/// Exports the captured outputs of `workflow_names`, if there are any.
///
/// Returns the directory it wrote when at least one output was captured. With
/// nothing captured it clears whatever a previous run left there and returns
/// `None`, so a rerun never mixes with stale files. A run with
/// `workflow_failed_steps > 0` exports nothing: the coordinator keeps the
/// previous run's seed on a failed run while successful steps insert new
/// entries, so the state mixes two runs and an export would write that mix.
/// This is the whole decision the sync makes: the summary prints the returned
/// path, and an error becomes a warning instead of a failed sync.
async fn export_step_outputs<Cas: CasApi + ?Sized>(
    cas: &Cas,
    directory: &Path,
    conductor_state: &ConductorState,
    workflow_names: &[String],
    workflow_failed_steps: usize,
) -> Result<Option<PathBuf>, StepOutputError> {
    if workflow_failed_steps > 0 {
        return Ok(None);
    }
    let captured = collected_step_outputs(conductor_state, workflow_names);
    if captured.is_empty() {
        if directory.exists() {
            std::fs::remove_dir_all(directory).map_err(|source| StepOutputError::Io {
                operation: "clear a stale step-output directory",
                path: directory.to_path_buf(),
                source,
            })?;
        }
        return Ok(None);
    }
    write_step_outputs(cas, directory, &captured).await?;
    Ok(Some(directory.to_path_buf()))
}

/// Writes `outputs` under `directory`, replacing what a previous run left.
///
/// Text outputs at or under [`STEP_OUTPUT_TEXT_LIMIT_BYTES`] become readable
/// files at `<workflow>/<step>/<output><ext>`; binary or larger payloads are
/// listed in the manifest by CAS hash only, so the directory never duplicates a
/// media artifact. The manifest lists every captured output either way. The
/// directory is removed and recreated first, so a rerun replaces instead of
/// mixing with stale files.
async fn write_step_outputs<Cas: CasApi + ?Sized>(
    cas: &Cas,
    directory: &Path,
    outputs: &[CapturedStepOutput],
) -> Result<(), StepOutputError> {
    if directory.exists() {
        std::fs::remove_dir_all(directory).map_err(|source| StepOutputError::Io {
            operation: "clear the previous step-output directory",
            path: directory.to_path_buf(),
            source,
        })?;
    }
    std::fs::create_dir_all(directory).map_err(|source| StepOutputError::Io {
        operation: "create the step-output directory",
        path: directory.to_path_buf(),
        source,
    })?;

    let mut entries = Vec::with_capacity(outputs.len());
    let mut used_paths = BTreeSet::new();
    for output in outputs {
        let mut file = None;
        if let Some(hash) = output.hash {
            let metadata =
                cas.stat(hash).await.map_err(|source| StepOutputError::Cas { hash, source })?;
            if metadata.len <= STEP_OUTPUT_TEXT_LIMIT_BYTES {
                let bytes =
                    cas.get(hash).await.map_err(|source| StepOutputError::Cas { hash, source })?;
                // A payload that is not UTF-8 text is an artifact, not
                // something a reader opens: the manifest keeps its hash.
                if let Ok(text) = std::str::from_utf8(&bytes) {
                    let relative =
                        unique_step_output_path(step_output_relative_path(output), &mut used_paths);
                    let path = directory.join(&relative);
                    if let Some(parent) = path.parent() {
                        std::fs::create_dir_all(parent).map_err(|source| StepOutputError::Io {
                            operation: "create a step-output subdirectory",
                            path: parent.to_path_buf(),
                            source,
                        })?;
                    }
                    std::fs::write(&path, text).map_err(|source| StepOutputError::Io {
                        operation: "write a step output",
                        path: path.clone(),
                        source,
                    })?;
                    file = Some(path_to_manifest_name(&relative));
                }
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

    let manifest = StepOutputManifest { version: STEP_OUTPUT_MANIFEST_VERSION, outputs: entries };
    let manifest_path = directory.join(STEP_OUTPUT_MANIFEST_FILE);
    let mut encoded =
        serde_json::to_vec_pretty(&manifest).map_err(|source| StepOutputError::Io {
            operation: "encode the step-output manifest",
            path: manifest_path.clone(),
            source: std::io::Error::other(source),
        })?;
    encoded.push(b'\n');
    std::fs::write(&manifest_path, encoded).map_err(|source| StepOutputError::Io {
        operation: "write the step-output manifest",
        path: manifest_path,
        source,
    })?;
    Ok(())
}

/// Path of one exported output inside the step-output directory.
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
/// (with or without an extension) because Windows cannot create it. A name that
/// cleans to nothing becomes `_`.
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
/// Sanitizing can fold two distinct names onto one file (`a/b` and `a_b`), and a
/// manifest listing two rows with the same `file` would lie about what was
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
        let config_policy = MediapmSecretPolicy {
            use_secret: crate::config::defaults::default_instance_key_secret_use(),
            require_generated_format:
                crate::config::defaults::default_instance_key_secret_require_generated_format(),
        };
        if paths.conductor_generated_ncl.exists() {
            mirror_secret_policy_into_generated_document(&paths, config_policy)?;
        }
        let policy = restrict_secret_policy(default_secret_policy(), config_policy);

        let cas = InMemoryCas::new();
        let config_paths =
            [paths.conductor_user_ncl.clone(), paths.conductor_generated_ncl.clone()]
                .into_iter()
                .filter(|path| path.exists())
                .collect::<Vec<_>>();
        let runtime_storage = RuntimeStoragePaths::new(&paths.runtime_root)
            .with_config_paths(config_paths.clone(), paths.conductor_state_config.clone());
        let boot = boot_secret_mode(&config_paths, &runtime_storage, &cas, policy).await?;
        persist_boot_verifier(&runtime_storage.state_file_path, &cas, boot.verifier).await?;

        // No document exists at this root, so the built-in lifecycle defaults
        // are the only input for the sweep.
        let lifecycle = MediaRuntimeStorage::default().lifecycle;
        let conductor = Conductor::new(runtime_storage, cas, boot.mode, boot.verifier)
            .with_gc_settings(
                lifecycle.instance_ttl_seconds,
                lifecycle.background_gc_interval_seconds,
            );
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

#[cfg(test)]
mod tests {
    use indicatif::InMemoryTerm;
    use mediapm_conductor::decode_state_json;
    use mediapm_conductor::instance_key_secret::InstanceKeySecretPolicy;
    use mediapm_utils::progress::{TestDimensionSource, TrackStatus};

    use super::*;
    #[cfg(feature = "media-tagger")]
    use crate::config::ToolRegistryEntry;

    /// A conductor state with one managed workflow whose one step produced
    /// `outputs`.
    ///
    /// The instance key is content-derived from the workflow name, so two
    /// calls with the same workflow name name the same instance.
    fn conductor_state_with_step_outputs(
        workflow: &str,
        step: &str,
        outputs: impl IntoIterator<Item = (&'static str, &'static str, Option<Hash>, bool)>,
    ) -> ConductorState {
        use mediapm_conductor::{CapturedOutput, DerivedHash, ToolCallInstance};

        let instance_key = DerivedHash::from(Hash::from_content(workflow.as_bytes()));
        let instance = ToolCallInstance {
            key_version: 1,
            attempted_key_version_nk: 1,
            tool_call_id: "media-tag-edit".to_string(),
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

    /// A text output and a JSON content output are written as readable files,
    /// while a binary payload is only named by hash in the manifest.
    #[tokio::test]
    async fn step_outputs_export_writes_text_and_hashes_the_rest() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let directory = root.path().join("step-output");
        let cas = InMemoryCas::new();
        let stdout = cas.put(bytes::Bytes::from_static(b"hello\n")).await.expect("store stdout");
        let report =
            cas.put(bytes::Bytes::from_static(br#"{"written":2}"#)).await.expect("store report");
        let media =
            cas.put(bytes::Bytes::from_static(&[0x00, 0x9f, 0x92])).await.expect("store media");
        let state = conductor_state_with_step_outputs(
            "mediapm.media.demo",
            "tag-edit",
            [
                ("stdout", "stdout", Some(stdout), true),
                ("stderr", "stderr", Some(stdout), true),
                ("code", "process_code", Some(stdout), true),
                ("regex", "file_regex:output/.*", Some(stdout), true),
                ("folder", "folder:output/dir", Some(stdout), true),
                ("flat", "folder_flat:output/dir", Some(stdout), true),
                ("report", "file:output/report.json", Some(report), true),
                ("content", "file:output/tagged", Some(media), true),
                ("absent", "stderr", None, false),
            ],
        );

        let exported =
            export_step_outputs(&cas, &directory, &state, &["mediapm.media.demo".to_string()], 0)
                .await
                .expect("the export writes");

        assert_eq!(exported.as_deref(), Some(directory.as_path()), "the run reports its directory");
        let base = directory.join("mediapm.media.demo").join("tag-edit");
        assert_eq!(
            std::fs::read_to_string(base.join("stdout.stdout.txt")).expect("stdout file"),
            "hello\n"
        );
        assert_eq!(
            std::fs::read_to_string(base.join("report.json")).expect("report file"),
            r#"{"written":2}"#,
            "a JSON content output is readable, not only hashed"
        );
        assert!(!base.join("content.out").exists(), "a binary payload is not copied");
        for (name, extension) in [
            ("stderr", "stderr.txt"),
            ("code", "code.txt"),
            ("regex", "list.txt"),
            ("folder", "list.txt"),
            ("flat", "list.txt"),
        ] {
            assert!(
                base.join(format!("{name}.{extension}")).is_file(),
                "{name} must be written as {name}.{extension}"
            );
        }

        let manifest: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(directory.join("manifest.json")).expect("manifest"),
        )
        .expect("the manifest is JSON");
        assert_eq!(manifest["version"], 1);
        let rows = manifest["outputs"].as_array().expect("manifest rows");
        assert_eq!(rows.len(), 9, "every captured output is listed, written or not");
        let absent = rows.iter().find(|row| row["name"] == "absent").expect("absent row");
        assert_eq!(absent["cas_hash"], serde_json::Value::Null);
        assert_eq!(absent["file"], serde_json::Value::Null);
        for (name, capture) in [
            ("stdout", "stdout"),
            ("stderr", "stderr"),
            ("code", "process_code"),
            ("regex", "file_regex:output/.*"),
            ("folder", "folder:output/dir"),
            ("flat", "folder_flat:output/dir"),
            ("report", "file:output/report.json"),
        ] {
            let row = rows.iter().find(|row| row["name"] == name).expect("capture row");
            assert_eq!(row["capture"], capture, "the manifest records the capture selector");
            assert!(row["file"].is_string(), "{name} was written, so it names its file");
        }
        let content = rows.iter().find(|row| row["name"] == "content").expect("content row");
        assert_eq!(content["cas_hash"], media.to_string());
        assert_eq!(content["file"], serde_json::Value::Null, "only the hash is recorded");
        assert_eq!(content["saved"], true);
    }

    /// A rerun replaces the previous export instead of mixing with it.
    #[tokio::test]
    async fn a_second_step_output_export_replaces_the_first() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let directory = root.path().join("step-output");
        let cas = InMemoryCas::new();
        let first = cas.put(bytes::Bytes::from_static(b"first")).await.expect("store first");
        let second = cas.put(bytes::Bytes::from_static(b"second")).await.expect("store second");
        let first_state = conductor_state_with_step_outputs(
            "mediapm.media.demo",
            "old-step",
            [("stdout", "stdout", Some(first), true)],
        );
        let second_state = conductor_state_with_step_outputs(
            "mediapm.media.demo",
            "new-step",
            [("stdout", "stdout", Some(second), true)],
        );

        export_step_outputs(&cas, &directory, &first_state, &["mediapm.media.demo".to_string()], 0)
            .await
            .expect("first export");
        export_step_outputs(
            &cas,
            &directory,
            &second_state,
            &["mediapm.media.demo".to_string()],
            0,
        )
        .await
        .expect("second export");

        let base = directory.join("mediapm.media.demo");
        assert!(!base.join("old-step").exists(), "the previous run's files are gone");
        assert_eq!(
            std::fs::read_to_string(base.join("new-step").join("stdout.stdout.txt"))
                .expect("second run's file"),
            "second"
        );
    }

    /// A run that captured nothing clears a previous export and prints no line.
    #[tokio::test]
    async fn a_run_without_captured_outputs_writes_nothing() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let directory = root.path().join("step-output");
        std::fs::create_dir_all(directory.join("old-run"))
            .expect("seed a previous run's directory");
        let cas = InMemoryCas::new();

        let exported = export_step_outputs(
            &cas,
            &directory,
            &ConductorState::new_empty(),
            &["mediapm.media.demo".to_string()],
            0,
        )
        .await
        .expect("nothing to export is not a failure");

        assert_eq!(exported, None, "no directory means no summary line");
        assert!(!directory.exists(), "an empty run leaves no stale files behind");
    }

    /// A failed workflow exports nothing.
    ///
    /// The coordinator keeps the previous run's seed when a workflow fails
    /// while successful steps insert new entries, so the conductor state mixes
    /// two runs; writing it would present that mix as one run's outputs.
    #[tokio::test]
    async fn a_failed_workflow_exports_no_step_outputs() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let directory = root.path().join("step-output");
        let cas = InMemoryCas::new();
        let hash = cas.put(bytes::Bytes::from_static(b"captured")).await.expect("store");
        let state = conductor_state_with_step_outputs(
            "mediapm.media.demo",
            "step",
            [("stdout", "stdout", Some(hash), true)],
        );

        let exported =
            export_step_outputs(&cas, &directory, &state, &["mediapm.media.demo".to_string()], 1)
                .await
                .expect("a failed workflow is not an export error");

        assert_eq!(exported, None, "a failed run reports no directory");
        assert!(!directory.exists(), "the mixed state is never written");
    }

    /// A captured output whose bytes the CAS cannot read is reported by name.
    #[tokio::test]
    async fn an_unreadable_captured_output_is_reported() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let directory = root.path().join("step-output");
        let cas = InMemoryCas::new();
        let missing = Hash::from_content(b"never stored");
        let state = conductor_state_with_step_outputs(
            "mediapm.media.demo",
            "step",
            [("stdout", "stdout", Some(missing), true)],
        );

        let error =
            export_step_outputs(&cas, &directory, &state, &["mediapm.media.demo".to_string()], 0)
                .await
                .expect_err("a CAS read failure fails the export");

        assert!(
            error.to_string().contains("read captured output"),
            "the failure names the CAS read: {error}"
        );
    }

    /// Two names that sanitize to one file are written to distinct files, so
    /// the manifest never lists the same `file` twice.
    #[tokio::test]
    async fn colliding_sanitized_names_get_distinct_files() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let directory = root.path().join("step-output");
        let cas = InMemoryCas::new();
        let hash = cas.put(bytes::Bytes::from_static(b"same")).await.expect("store");
        let state = conductor_state_with_step_outputs(
            "mediapm.media.demo",
            "step",
            [("a/b", "stdout", Some(hash), true), ("a_b", "stdout", Some(hash), true)],
        );

        export_step_outputs(&cas, &directory, &state, &["mediapm.media.demo".to_string()], 0)
            .await
            .expect("the export writes both");

        let manifest: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(directory.join("manifest.json")).expect("manifest"),
        )
        .expect("the manifest is JSON");
        let files: Vec<&str> = manifest["outputs"]
            .as_array()
            .expect("manifest rows")
            .iter()
            .filter_map(|row| row["file"].as_str())
            .collect();
        assert_eq!(files.len(), 2, "both outputs are written");
        assert_ne!(files[0], files[1], "the two rows must not name one file: {files:?}");
    }

    /// Two names differing only in case are written to distinct files.
    ///
    /// `Report.stdout.txt` and `report.stdout.txt` are one file on APFS and
    /// NTFS, so the manifest would list two rows for one written file and the
    /// second write would silently replace the first. The case-folded key makes
    /// the collision visible on every platform, and the first path keeps its
    /// original spelling.
    #[tokio::test]
    async fn case_differing_names_get_distinct_files() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let directory = root.path().join("step-output");
        let cas = InMemoryCas::new();
        let upper = cas.put(bytes::Bytes::from_static(b"upper")).await.expect("store");
        let lower = cas.put(bytes::Bytes::from_static(b"lower")).await.expect("store");
        let state = conductor_state_with_step_outputs(
            "mediapm.media.demo",
            "step",
            [("Report", "stdout", Some(upper), true), ("report", "stdout", Some(lower), true)],
        );

        export_step_outputs(&cas, &directory, &state, &["mediapm.media.demo".to_string()], 0)
            .await
            .expect("the export writes both");

        let manifest: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(directory.join("manifest.json")).expect("manifest"),
        )
        .expect("the manifest is JSON");
        let files: Vec<&str> = manifest["outputs"]
            .as_array()
            .expect("manifest rows")
            .iter()
            .filter_map(|row| row["file"].as_str())
            .collect();
        assert_eq!(files.len(), 2, "both outputs are written");
        assert_eq!(
            files[0], "mediapm.media.demo/step/Report.stdout.txt",
            "the first path keeps its spelling"
        );
        assert_ne!(
            files[0].to_ascii_lowercase(),
            files[1].to_ascii_lowercase(),
            "the two rows must not name one case-insensitive file: {files:?}"
        );
        assert_eq!(std::fs::read_to_string(directory.join(files[0])).expect("first file"), "upper");
        assert_eq!(
            std::fs::read_to_string(directory.join(files[1])).expect("second file"),
            "lower"
        );
    }

    /// Components stay inside one path segment and stay creatable on Windows.
    #[test]
    fn step_output_components_are_safe_and_windows_portable() {
        assert_eq!(step_output_component("../a"), ".._a", "a separator becomes one character");
        assert_eq!(step_output_component("a/b"), "a_b");
        assert_eq!(step_output_component("..."), "_");
        assert_eq!(step_output_component("name."), "name", "Windows drops a trailing dot");
        assert_eq!(step_output_component("CON"), "_CON", "a device name is reserved");
        assert_eq!(step_output_component("con.txt"), "_con.txt");
    }

    /// A path that cannot hold the directory is reported, not panicked on, so
    /// the sync can turn it into a warning.
    #[tokio::test]
    async fn a_step_output_write_failure_is_reported() {
        let root = mediapm_utils::temp::output_dir().expect("temp output root");
        let blocked = root.path().join("blocked");
        std::fs::write(&blocked, b"not a directory").expect("create the blocking file");
        let cas = InMemoryCas::new();
        let hash = cas.put(bytes::Bytes::from_static(b"text")).await.expect("store");
        let state = conductor_state_with_step_outputs(
            "mediapm.media.demo",
            "step",
            [("stdout", "stdout", Some(hash), true)],
        );

        let error =
            export_step_outputs(&cas, &blocked, &state, &["mediapm.media.demo".to_string()], 0)
                .await
                .expect_err("a file at the directory path fails the export");

        assert!(
            error.to_string().contains("clear the previous step-output directory"),
            "the failure names the operation: {error}"
        );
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
        persist_boot_verifier(&path, &cas, Some(verifier))
            .await
            .expect("the boot verifier write must migrate V1 state");
        let bytes = std::fs::read(&path).expect("read state");
        assert_eq!(
            decode_state_json(&bytes).expect("decode migrated state").instance_key_secret_verifier,
            Some(verifier)
        );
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
            identifiers: MediaIdentifiers {
                isrc: IdentifierIntent::Required,
                ..MediaIdentifiers::default()
            },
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
            cache_root_override: Some(cache_root.path().to_path_buf()),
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
                .logical_tool_requires_sync(builtin_id, &state)
                .await
                .expect("media-tagger sync check"),
            "a recorded media-tagger payload tool with an empty content map needs sync: \
             the self-binary payload must be provisioned"
        );
        assert!(
            service
                .logical_tool_requires_sync("yt-dlp", &state)
                .await
                .expect("fetched tool sync check"),
            "a fetched tool whose record has an empty content map still needs a sync"
        );
        service.shutdown().await.expect("service shutdown");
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
            example
                .contains("# Do not edit this file; it is regenerated on every runtime refresh."),
            "the registry-owned example was replaced by a service copy:\n{example}"
        );
        service.shutdown().await.expect("service shutdown");
    }

    /// The runtime .gitignore must keep local credentials and generated env
    /// files out of version control, including the auth token file.
    #[test]
    fn mediapm_runtime_gitignore_covers_env_and_auth_paths() {
        for required in [
            "/.env",
            "/.env.generated",
            "/.env.example",
            "/auth.json",
            "/instance-key-secret.hex",
            "/step-output/",
        ] {
            assert!(
                MEDIAPM_EXTRA_GITIGNORE.contains(required)
                    || mediapm_conductor::runtime_env::CONDUCTOR_GITIGNORE_CONTENT
                        .contains(required),
                "runtime gitignore must contain {required}"
            );
        }

        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let runtime_root = dir.path().join(".mediapm");
        std::fs::create_dir_all(&runtime_root).expect("create runtime root");
        mediapm_conductor::runtime_env::extend_runtime_gitignore(
            &runtime_root,
            MEDIAPM_EXTRA_GITIGNORE,
        )
        .expect("extend runtime gitignore");

        let content =
            std::fs::read_to_string(runtime_root.join(".gitignore")).expect("read .gitignore");
        for required in [
            "/.env",
            "/.env.generated",
            "/.env.example",
            "/auth.json",
            "/instance-key-secret.hex",
            "/step-output/",
        ] {
            assert!(
                content.contains(required),
                "written runtime .gitignore must contain {required}\ncontent:\n{content}"
            );
        }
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
}

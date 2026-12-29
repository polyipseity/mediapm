//! `mediapm` media orchestration facade.
//!
//! This crate composes:
//! - CAS (`mediapm-cas`) for content identity/storage,
//! - Conductor (`mediapm-conductor`) for declarative workflow execution,
//! - `mediapm` policy/lock/materialization logic specialized for media libraries.
//!
//! State contract:
//! - desired state: `mediapm.ncl`,
//! - conductor runtime docs: `mediapm.conductor.ncl`,
//!   `mediapm.conductor.generated.ncl` (both configurable),
//! - realized state: `.mediapm/state.json` by default (configurable).

pub mod auth;
pub mod builtins;
// The seam between the extracted CLI definition and this library. See the
// module docs for why the two conversions cannot live with the definition.
// Crate-visible only: the items are `From` impls, which apply wherever both
// types are nameable, so no caller has to name this module to reach them.
pub mod child_env;
#[cfg(feature = "cli")]
pub(crate) mod cli;
pub(crate) mod conductor_bridge;
pub mod config;
/// Golden demo hierarchy layout contract (examples + tests).
#[doc(hidden)]
pub mod demo_hierarchy_spec;
/// Typed mediapm-owned diagnostics.
pub mod diagnostics;
pub mod env_registry;
mod error;
/// Example and test temp isolation (`MEDIAPM_EXAMPLE_*` env overrides, fallback roots, cleanup).
///
/// See `.agents/instructions/temp-and-paths.instructions.md` for the full temp-directory model.
pub mod example_isolation;
mod user_cache_schema;
/// Harness-facing view of the self-binary platform matrix (examples + tests).
///
/// A tool sync provisions the `mediapm` binary itself for every supported
/// platform, so a harness that runs a sync needs a stand-in for each
/// release-layout sibling. [`mediapm_platforms`] stays the single source of
/// truth for which platforms those are; this module only re-shapes it for
/// callers outside the crate.
#[doc(hidden)]
pub mod self_binary_spec {
    /// The supported platforms, in matrix order.
    ///
    /// Each entry is `(os, arch, release-layout sibling name)`: the conductor
    /// OS label (`linux`/`macos`/`windows`), the architecture label the
    /// sibling name carries, and the sibling name itself
    /// (`mediapm-<os>-<arch>[.exe]`).
    #[must_use]
    pub fn platforms() -> Vec<(&'static str, &'static str, String)> {
        mediapm_platforms::PLATFORMS
            .into_iter()
            .map(|platform| (platform.os, platform.arch, platform.release_name()))
            .collect()
    }
}
pub(crate) mod global;
pub(crate) mod hierarchy;
pub(crate) mod materializer;
pub(crate) mod metadata_cache;
pub mod output;
pub(crate) mod path_component;
pub(crate) mod paths;
pub(crate) mod service;
pub(crate) mod service_standalone;
pub(crate) mod source_metadata;
pub mod state;
pub mod sync_report;
pub(crate) mod tools;
pub(crate) mod util;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use url::Url;

pub use conductor_bridge::sync::{
    ToolDeployments, content_map_hash, find_active_tool_spec, managed_tool_logical_id,
};
pub use config::ToolRecheck;
pub use config::versions::{
    apply_v1_contract, apply_v2_contract, apply_v3_contract, apply_v4_contract, apply_v5_contract,
    apply_v6_contract, apply_v7_contract, apply_v8_contract, evaluate_mod_ncl_expression,
    validate_v1_document, validate_v2_document, validate_v3_document, validate_v4_document,
    validate_v5_document, validate_v6_document, validate_v7_document, validate_v8_document,
};
pub use config::{
    ConfigPayloadStaging, DiscId, GenericOutputVariantConfig, HierarchyEntry, HierarchyEntryKind,
    HierarchyFolderRenameRule, HierarchyNode, HierarchyNodeKind, HierarchyPath, IdentifierIntent,
    Isrc, Iswc, ManagedFileRecord, MaterializationMethod, Mbid, MediaIdentifiers,
    MediaMetadataRegexTransform, MediaMetadataValue, MediaMetadataValueCandidate,
    MediaMetadataVariantBinding, MediaPmDocument, MediaPmState, MediaRuntimeStorage,
    MediaSourceSpec, MediaStep, MediaStepTool, OutputCaptureKind, OutputSaveConfig,
    OutputVariantValue, PayloadStaging, PlatformInheritedEnvVars, PlaylistFormat, PlaylistItemRef,
    PlaylistOutputMode, ReleaseChoice, SanitizeNamesConfig, ToolRegistryEntry, ToolRequirement,
    TransformInputValue, YtDlpOutputKind, YtDlpOutputVariantConfig, flatten_hierarchy_value,
    load_mediapm_document, load_mediapm_state_document, nest_hierarchy_value,
    regex_variant_selector, save_mediapm_document, save_mediapm_state_document,
};
pub use error::MediaPmError;
pub use global::{
    CacheTtls, GlobalToolCachePruneSummary, GlobalToolCacheStatus, MEDIAPM_GIT_HASH,
    MediaPmGlobalPaths, ensure_global_directory_layout_with_overrides, global_tool_cache_clear,
    global_tool_cache_prune_expired, global_tool_cache_status,
};
pub use materializer::MaterializeReport;
pub use materializer::progress_labels::{MaterializationBarLabel, split_entry_path};
pub use mediapm_conductor::tools::provider::{ConfigVersionSpec, VersionSpec};
pub use paths::MediaPmPaths;
pub use service::MediaPmService;
pub use service_standalone::{
    registered_builtin_ids, resolve_effective_paths_for_root,
    resolve_effective_runtime_storage_for_root,
};
pub use sync_report::{
    SyncLibraryOptions, SyncPhaseObserver, SyncPhaseReport, SyncPhaseTimeouts,
    SyncProgressOverrides, SyncStep,
};

/// Media package descriptor returned by source processing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaPackage {
    /// Stable media id in `mediapm.ncl`.
    pub media_id: String,
    /// Canonical source URI that produced this package.
    pub source_uri: Url,
    /// Whether permanent transcode mode was requested.
    pub permanent: bool,
}

/// Version of the namespaced sync report shape.
///
/// A report is a persisted artifact, so its shape carries an integer version
/// beside its counters. Bumping this is how a reader tells a report with the
/// current namespaces and counters from an older one; the version moves only
/// when a namespace, a counter, or a field is added, removed, or renamed, or
/// when a counter's meaning changes. Version 8 is the file-count meaning of the
/// materialization counters: they used to count hierarchy entries, and a
/// folder entry is one entry that writes many files. Version 9 adds measured
/// per-phase elapsed time to the report and phase summaries. Version 10
/// separates conductor-owned workflow warnings from mediapm-owned warnings.
pub const SYNC_REPORT_VERSION: u32 = 10;

/// Tool provisioning counters in a [`SyncSummary`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolsStep {
    /// Number of tools the recorded registry held no entry for, so the pass
    /// deployed them into conductor machine config.
    pub added: usize,
    /// Number of tools whose canonical version or content-map hash differs from
    /// the newest recorded entry, so the pass deployed a different artifact.
    pub updated: usize,
    /// Number of tool entries pruned from the generated conductor document.
    pub pruned: usize,
    /// Number of tools removed entirely.
    pub removed: usize,
    /// Number of tools the pass deployed nothing new for: their canonical
    /// version was already provisioned, or the reconciled identity matched the
    /// newest recorded entry. Renamed from the old skip count: the tool was not
    /// left out, its recorded entry was already right.
    pub unchanged: usize,
    /// Number of tools that failed to provision.
    ///
    /// Fail-fast aborts a sync on the first provisioning failure, so a summary
    /// that reaches a caller carries zero. The field exists so the step's `✗`
    /// glyph reads a count of shortfall instead of inferring one from warnings.
    pub failed: usize,
    /// Wall-clock time the tool phase took.
    pub elapsed: Duration,
}

/// Managed-workflow counters in a [`SyncSummary`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkflowStep {
    /// Workflow steps that ran during sync. A step whose instance the cache
    /// served did not run, so cached work is excluded.
    pub executed: usize,
    /// Workflow steps served from the instance cache instead of running (not
    /// tool-call instances). Counted from the run summary's cached steps,
    /// which the conductor keeps per step.
    pub cached: usize,
    /// Steps that failed after exhausting retries across all workflows. Any
    /// count above zero makes the run an error: the media a failed step was to
    /// produce is not on disk.
    pub failed: usize,
    /// Steps that never ran because an ancestor failed.
    pub blocked: usize,
    /// Wall-clock time the workflow phase took.
    pub elapsed: Duration,
}

/// Materialization counters in a [`SyncSummary`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MaterializeStep {
    /// Number of managed files materialized to the resolved library root.
    pub paths: usize,
    /// Number of managed files the run left untouched because a record named
    /// the resolved hash and the target still matched what that hash names.
    /// A hardlink or symlink is compared through the object it names; a copy
    /// or reflink falls back to length and then a streamed hash, so a
    /// same-length edit is not a skip.
    pub skipped: usize,
    /// Number of stale managed files removed.
    pub removed: usize,
    /// Reserved count of managed files the run left unwritten. Unavailable
    /// content raises an error, so the materializer reports zero; any nonzero
    /// value still makes the run an error.
    pub missing: usize,
    /// Number of empty parent directories removed after stale-path cleanup.
    ///
    /// A cleanup detail rather than a library path: it counts directories the
    /// removed paths left empty, so it can be nonzero while `removed` is zero
    /// only when an earlier run removed the files.
    pub removed_empty: usize,
    /// Wall-clock time the materialization phase took.
    pub elapsed: Duration,
}

/// Summary of one complete `mediapm sync` execution.
///
/// One namespace per phase, each carrying the counters that phase produced,
/// plus the run's warnings. Every raw counter is present even when it is zero,
/// so a reader never has to guess whether an absent field was zero or not
/// collected; the display renders the outcome buckets [`crate::output`] maps
/// them into. [`version`](Self::version) is [`SYNC_REPORT_VERSION`] and fixes
/// the shape a reader is looking at.
///
/// `materialize.skipped` counts a clean outcome: the run wrote nothing because
/// a record already named the resolved hash and the target still holds it. A
/// hardlink or symlink is compared through the object it names; a copy or
/// reflink is checked by length and then by hash, so a same-length edit is not
/// a skip. Every materialization counter counts managed files, not hierarchy
/// entries: a folder entry is one entry that writes as many files as its
/// variants hold. `materialize.missing` is a reserved count of files left
/// unwritten: content the run cannot produce now raises an error, so the
/// materializer keeps the count at zero. The field still feeds the summary and
/// exit rules, where any nonzero value remains an error.
///
/// How the counters become an icon and an exit status is one rule, in
/// [`crate::output::sync_outcome`], with a short version: a missing path or a
/// failed workflow step is an error, a run that only warned is a warning, and
/// everything else is clean. No rule reads `materialize.skipped`, so a skip can
/// neither raise nor lower an outcome.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncSummary {
    /// Shape version of this report; [`SYNC_REPORT_VERSION`] at assembly.
    pub version: u32,
    /// Tool provisioning counters.
    pub tools: ToolsStep,
    /// Managed-workflow counters.
    pub workflow: WorkflowStep,
    /// Materialization counters.
    pub materialize: MaterializeStep,
    /// Steps this sync was asked to run, in the order the caller named them.
    ///
    /// Empty means every step: the no-`--only` default. A step absent from a
    /// non-empty list did not run, and the report renders its line as skipped
    /// instead of as a row of zero counters. See [`SyncStep::is_selected`].
    pub steps: Vec<SyncStep>,
    /// Conductor-prepared step-output directories, one per managed workflow.
    ///
    /// Each run folder is announced before its workflow through the CLI
    /// observer's `→ step outputs: <dir>` note line, never repeated at the end
    /// of the report; this list stays for JSON and library consumers. An
    /// all-cached re-run keeps its prepared empty folder, because the previous
    /// folder already records the cached steps' outputs. Each directory holds
    /// one readable file per text output plus a manifest that names every
    /// captured output by CAS hash.
    pub step_outputs_dirs: Vec<PathBuf>,
    /// Mediapm-owned warnings surfaced during sync, one `Δ` line each. A run
    /// that carries warnings and nothing worse is a warning, not an error.
    pub warnings: Vec<String>,
    /// Conductor-owned workflow warnings retained for library/JSON consumers.
    ///
    /// These are emitted once through the conductor diagnostic sink during the
    /// run and are not rendered again by mediapm summary rendering.
    pub conductor_warnings: Vec<String>,
}

/// Aggregate result of the managed-workflow phase.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkflowSyncSummary {
    /// Workflow steps that ran in this sync. A step whose instance the cache
    /// served did not run, so cached work is excluded.
    pub executed_steps: usize,
    /// Workflow steps served from the instance cache instead of running (not
    /// tool-call instances). Counted from the run summary's `cached_steps`,
    /// which the conductor keeps per step.
    pub cached_steps: usize,
    /// Steps that failed after exhausting retries across all workflows.
    pub failed_steps: usize,
    /// Steps that never ran because an ancestor failed.
    pub blocked_steps: usize,
    /// Non-fatal workflow findings, one `Δ` line each at the phase printer.
    pub warnings: Vec<String>,
    /// Terminal step failures, one `✗` line each at the phase printer. On a
    /// workflow failure these details are preserved in the phase report and in
    /// [`MediaPmError::WorkflowFailureReported`]'s library-chain message.
    pub errors: Vec<String>,
    /// Wall-clock time the workflow phase took.
    pub elapsed: Duration,
}

/// Aggregate result of the materialization phase.
///
/// Every counter counts managed files, not hierarchy entries: one folder entry
/// writes as many files as its variants hold, and one playlist entry writes
/// one rendered file. A `missing_paths` count above zero would make both the
/// screen's overall row and the phase's summary line report an error. The
/// materializer keeps it at zero because content the run cannot produce raises
/// instead. A `skipped_paths` count is clean and is not asked about anywhere.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MaterializationSyncSummary {
    /// Managed files materialized (new or updated).
    pub materialized_paths: usize,
    /// Managed files the run left untouched because a record named the
    /// resolved hash and the target still matched what that hash names. A
    /// hardlink or symlink is compared through the object it names; a copy or
    /// reflink falls back to length and then a streamed hash, so a same-length
    /// edit is not a skip.
    pub skipped_paths: usize,
    /// Reserved count of managed files the run left unwritten; currently zero
    /// because content the run cannot produce raises instead.
    pub missing_paths: usize,
    /// Stale managed files removed.
    pub removed_paths: usize,
    /// Empty parent directories removed after stale-path cleanup.
    pub removed_empty_dirs: usize,
    /// Findings from the write path, one `Δ` line each at the phase printer.
    pub warnings: Vec<String>,
    /// Files the phase could not write, one `✗` line at the phase printer.
    pub errors: Vec<String>,
    /// Wall-clock time the materialization phase took.
    pub elapsed: Duration,
}

/// Summary of tool sync operations.
///
/// [`failed_tools`](Self::failed_tools) is the shortfall count and
/// [`warnings`](Self::warnings) the notices; [`crate::output::tool_sync_outcome`]
/// reads the count first and the CLI turns its answer into the exit status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolsSyncSummary {
    /// Number of tools the recorded registry held no entry for.
    pub added_tools: usize,
    /// Number of tools whose canonical version or content-map hash differs from
    /// the newest recorded entry.
    pub updated_tools: usize,
    /// Number of managed-tool entries whose `content_map` was cleared in the
    /// generated conductor config because a newer version superseded them.
    pub pruned_tools: usize,
    /// Number of tools removed entirely.
    pub removed_tools: usize,
    /// Number of tools the pass deployed nothing new for: their canonical
    /// version was already provisioned, or the reconciled identity matched the
    /// newest recorded entry. Not a skip in the left-out sense: the recorded
    /// entry was already right.
    pub unchanged_tools: usize,
    /// Number of tools that failed to provision.
    ///
    /// Fail-fast aborts a tool sync on the first provisioning failure, so a
    /// completed summary carries zero. [`crate::output::tool_sync_outcome`]
    /// reads it before the warnings so a counted failure is never reported as a
    /// mere notice.
    pub failed_tools: usize,
    /// Tool-specific warnings, one per notice the pass reported.
    ///
    /// Non-empty means [`crate::output::tool_sync_outcome`] answers
    /// [`ToolSyncOutcome::Warning`](crate::output::ToolSyncOutcome::Warning)
    /// unless a tool failed, in which case the failed count outranks them.
    pub warnings: Vec<String>,
    /// Wall-clock time the tool phase took.
    pub elapsed: Duration,
}

/// Summary of one media step marker request.
///
/// The counts describe the recorded conductor instances the targeted steps
/// resolved to, which is the only place the request has an effect: invalidating
/// work a mediapm-side record could express was the destructive half this
/// replaces, and it no longer writes mediapm state at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaStepInvalidationSummary {
    /// The mediapm workflow that owns the targeted step.
    pub workflow_id: String,
    /// Step ids in that workflow that the requested index resolves to.
    ///
    /// One media step can synthesize several conductor steps, so this is a list
    /// even when the caller named one index.
    pub targeted_step_ids: Vec<String>,
    /// Recorded instances whose marker this request set or cleared.
    pub changed_instances: usize,
    /// Recorded instances that already carried the requested marker state.
    ///
    /// Together with [`Self::changed_instances`] this distinguishes "nothing has
    /// served those step ids yet" (both zero) from "the request was already
    /// satisfied" (`changed` zero, `unchanged` not). Neither is an error: a
    /// retried request reports what it found.
    pub unchanged_instances: usize,
}

/// Describes where to insert a new item relative to existing items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddInsertPosition {
    /// Insert in sorted (alphabetical) position.
    Sorted,
    /// Insert at the beginning of the list.
    Beginning,
    /// Insert at the end of the list.
    End,
}

/// Predefined media hierarchy presets for `mediapm hierarchy add`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaHierarchyPreset {
    /// Local-file library (flat `Artists/Album/` sort).
    Local,
    /// `yt-dlp` channel-based library (channel → playlist → media).
    YtDlpChannel,
}

/// Loads runtime dotenv files for a resolved set of mediapm paths.
///
/// Reads `env_file` first (user-provided) then `env_generated_file` second
/// (machine-generated), so generated values can override user values.
/// Missing files are silently skipped.
pub fn load_runtime_dotenv(env_file: &Path, env_generated_file: &Path) {
    let _ = dotenvy::from_path_override(env_file);
    let _ = dotenvy::from_path_override(env_generated_file);
}

/// Writes the Nickel contract sources each document is validated against into
/// the directories a reader opens.
///
/// Each root exports a flat config contract tree: internal source keys
/// `config/mod.ncl` and self-contained `config/v1.ncl` ... `config/vN.ncl`
/// are exported as `mediapm-config/` (mediapm root) or `conductor-config/`
/// (conductor root). `mod.ncl` is the only composer and imports version files
/// by relative name.
///
/// The bytes written are the ones the runtime evaluates, embedded at compile
/// time, so an exported contract cannot describe a rule the process does not
/// enforce. Each exported text file carries the shared generated-file banner.
///
/// Either side may be `None` to skip that export. This keeps partial export
/// explicit: callers that only have one target (or intentionally disable one)
/// export that target without creating or mutating the other directory.
///
/// Also exports JSON Schemas (2020-12, via schemars) for non-Nickel JSON data
/// files into the same roots. Mediapm exports mediapm-owned schemas, including
/// the user config schema (`user-config`) and user-cache index schemas
/// (`user-cache-tools`, `user-cache-tool-metadata`). Conductor-owned and
/// CAS-owned schemas are exported by the conductor exporter (the closest
/// config-bearing layer; CAS remains the semantic owner of its metadata format).
///
/// # Errors
///
/// Returns [`MediaPmError::Io`] when a directory or file cannot be written.
pub fn export_config_contracts(
    schema_export_dir: Option<&Path>,
    conductor_schemas_dir: Option<&Path>,
) -> Result<(), MediaPmError> {
    if let Some(export_dir) = schema_export_dir {
        write_contract_schema_tree(export_dir, crate::config::versions::CONTRACT_SOURCES)?;
        export_mediapm_json_schemas(export_dir)?;
        cleanup_legacy_workspace_schema_root(export_dir, "mediapm")?;
    }
    if let Some(export_dir) = conductor_schemas_dir {
        mediapm_conductor::schema_export::export_config_contracts(export_dir)
            .map_err(MediaPmError::Conductor)?;
        cleanup_legacy_workspace_schema_root(export_dir, "conductor")?;
    }
    Ok(())
}

/// Removes known generated schema files from the legacy workspace schema root.
///
/// When the new schema dir is `<runtime_root>/schemas/<name>`, the legacy root is
/// `<runtime_root>/config/<name>`. Only known generated files (`mod.ncl`,
/// `v*.ncl`, `v*.schema.json`) are removed; unknown files are preserved. Empty
/// legacy directories are removed.
fn cleanup_legacy_workspace_schema_root(new_dir: &Path, name: &str) -> Result<(), MediaPmError> {
    let Some(parent) = new_dir.parent() else {
        return Ok(());
    };
    if parent.file_name().and_then(|n| n.to_str()) != Some("schemas") {
        return Ok(());
    }
    if new_dir.file_name().and_then(|n| n.to_str()) != Some(name) {
        return Ok(());
    }
    let Some(runtime_root) = parent.parent() else {
        return Ok(());
    };
    let legacy = runtime_root.join("config").join(name);
    cleanup_legacy_schema_root(&legacy)
}

fn cleanup_legacy_schema_root(legacy: &Path) -> Result<(), MediaPmError> {
    let entries = match std::fs::read_dir(legacy) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(MediaPmError::Io {
                operation: "read legacy schema export dir".to_string(),
                path: legacy.to_path_buf(),
                source,
            });
        }
    };
    for entry in entries {
        let entry = entry.map_err(|source| MediaPmError::Io {
            operation: "read legacy schema export dir entry".to_string(),
            path: legacy.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let file_type = entry.file_type().map_err(|source| MediaPmError::Io {
            operation: "read legacy schema export entry type".to_string(),
            path: path.clone(),
            source,
        })?;
        let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if file_type.is_file() {
            if is_generated_ncl_schema_name(file_name) || is_generated_json_schema_name(file_name) {
                remove_stale_schema_file(&path)?;
            }
            continue;
        }
        if file_type.is_dir() {
            // Remove only known generated schema files inside known/unknown subdirs; preserve unknown files.
            remove_stale_generated_schema_files_in_dir(&path, &std::collections::BTreeSet::new())?;
            if let Ok(children) = std::fs::read_dir(&path) {
                for child in children.flatten() {
                    let child_path = child.path();
                    if child.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                        remove_stale_generated_schema_files_in_dir(
                            &child_path,
                            &std::collections::BTreeSet::new(),
                        )?;
                        remove_empty_dir_if_present(&child_path)?;
                    }
                }
            }
            remove_empty_dir_if_present(&path)?;
        }
    }
    remove_empty_dir_if_present(legacy)?;
    // also remove parent config dir if now empty
    if let Some(config_dir) = legacy.parent() {
        remove_empty_dir_if_present(config_dir)?;
    }
    Ok(())
}

fn export_mediapm_json_schemas(dir: &Path) -> Result<(), MediaPmError> {
    let mut files: Vec<(PathBuf, serde_json::Value)> = Vec::new();
    for (version, schema) in crate::state::ser::json_schema_values() {
        files.push((dir.join("mediapm-state").join(format!("v{version}.schema.json")), schema));
    }
    for (version, schema) in crate::auth::json_schema_values() {
        files.push((dir.join("auth").join(format!("v{version}.schema.json")), schema));
    }
    for (version, schema) in crate::materializer::outputs::json_schema_values() {
        files.push((
            dir.join("cache-workspace-materialization").join(format!("v{version}.schema.json")),
            schema,
        ));
    }
    for (version, schema) in crate::metadata_cache::json_schema_values() {
        files.push((
            dir.join("cache-workspace-metadata").join(format!("v{version}.schema.json")),
            schema,
        ));
    }
    for (version, schema) in crate::config::user_config::json_schema_values() {
        files.push((dir.join("user-config").join(format!("v{version}.schema.json")), schema));
    }
    for (version, schema) in crate::user_cache_schema::json_schema_values(
        crate::user_cache_schema::UserCacheDomain::Tools,
    ) {
        files.push((dir.join("user-cache-tools").join(format!("v{version}.schema.json")), schema));
    }
    for (version, schema) in crate::user_cache_schema::json_schema_values(
        crate::user_cache_schema::UserCacheDomain::ToolMetadata,
    ) {
        files.push((
            dir.join("user-cache-tool-metadata").join(format!("v{version}.schema.json")),
            schema,
        ));
    }
    for (version, schema) in crate::builtins::media_tagger::cover_art::json_schema_values() {
        files.push((
            dir.join("cache-media-tagger-network-index").join(format!("v{version}.schema.json")),
            schema,
        ));
    }
    for (path, value) in &files {
        write_json_schema_file(path, value)?;
    }
    remove_stale_mediapm_json_schema_paths(dir, &files)?;
    Ok(())
}

fn is_generated_ncl_schema_name(name: &str) -> bool {
    if name == "mod.ncl" {
        return true;
    }
    let has_ncl_ext =
        std::path::Path::new(name).extension().is_some_and(|ext| ext.eq_ignore_ascii_case("ncl"));
    name.starts_with('v')
        && has_ncl_ext
        && name.len() > "v.ncl".len()
        && name[1..name.len() - 4].chars().all(|ch| ch.is_ascii_digit())
}

fn is_generated_json_schema_name(name: &str) -> bool {
    name.starts_with('v')
        && name.ends_with(".schema.json")
        && name[1..name.len() - ".schema.json".len()].chars().all(|ch| ch.is_ascii_digit())
        && name.len() > "v.schema.json".len()
}

fn remove_stale_schema_file(path: &Path) -> Result<(), MediaPmError> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(MediaPmError::Io {
            operation: "remove stale json schema".to_string(),
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn remove_empty_dir_if_present(path: &Path) -> Result<(), MediaPmError> {
    match std::fs::remove_dir(path) {
        Ok(()) => Ok(()),
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                || error.kind() == std::io::ErrorKind::DirectoryNotEmpty
                || error.kind() == std::io::ErrorKind::AlreadyExists =>
        {
            Ok(())
        }
        Err(source) => Err(MediaPmError::Io {
            operation: "remove empty stale json schema dir".to_string(),
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn remove_stale_generated_schema_files_in_dir(
    dir: &Path,
    written: &std::collections::BTreeSet<PathBuf>,
) -> Result<(), MediaPmError> {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries {
            let entry = entry.map_err(|source| MediaPmError::Io {
                operation: "read stale json schema dir".to_string(),
                path: dir.to_path_buf(),
                source,
            })?;
            let path = entry.path();
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            if is_generated_json_schema_name(name) && !written.contains(&path) {
                remove_stale_schema_file(&path)?;
            }
        }
    }
    Ok(())
}

fn cleanup_nested_schema_dir(
    parent: &Path,
    name: &str,
    written: &std::collections::BTreeSet<PathBuf>,
) -> Result<(), MediaPmError> {
    let nested = parent.join(name);
    remove_stale_generated_schema_files_in_dir(&nested, written)?;
    remove_empty_dir_if_present(&nested)?;
    Ok(())
}

fn remove_stale_mediapm_json_schema_paths(
    dir: &Path,
    written_files: &[(PathBuf, serde_json::Value)],
) -> Result<(), MediaPmError> {
    let written: std::collections::BTreeSet<PathBuf> =
        written_files.iter().map(|(p, _)| p.clone()).collect();
    // Old nested layout: cache/materialization/vN.schema.json and cas/metadata/vN.schema.json.
    cleanup_nested_schema_dir(&dir.join("cache"), "materialization", &written)?;
    remove_empty_dir_if_present(&dir.join("cache"))?;
    cleanup_nested_schema_dir(&dir.join("cas"), "metadata", &written)?;
    remove_empty_dir_if_present(&dir.join("cas"))?;

    // Obsolete/stale exported schema dirs from older naming/layouts.
    for type_dir in [
        "cache-materialization",
        "cache-metadata",
        "cache-media-tagger-index",
        "cache-media-tagger-http-index",
        "tools-index",
        "tool-metadata-index",
        "cas-metadata",
        "state",
    ] {
        remove_stale_generated_schema_files_in_dir(&dir.join(type_dir), &written)?;
        remove_empty_dir_if_present(&dir.join(type_dir))?;
    }

    // User config JSON schema moved from config/v*.schema.json to
    // user-config/v*.schema.json. Only remove generated JSON schema files from
    // config/ (never the Nickel contract .ncl files). The old `config/` dir
    // also held contract NCL exports before the mediapm-config/ rename; NCL
    // cleanup is handled by write_contract_schema_tree, then prune if empty.
    remove_stale_generated_schema_files_in_dir(&dir.join("config"), &written)?;
    remove_empty_dir_if_present(&dir.join("config"))?;

    // Remove stale generated version files in current flat type dirs (keep unknown files).
    for type_dir in [
        "mediapm-state",
        "auth",
        "user-config",
        "cache-workspace-materialization",
        "cache-workspace-metadata",
        "cache-media-tagger-network-index",
        "user-cache-tools",
        "user-cache-tool-metadata",
    ] {
        remove_stale_generated_schema_files_in_dir(&dir.join(type_dir), &written)?;
    }
    Ok(())
}

fn write_json_schema_file(path: &Path, value: &serde_json::Value) -> Result<(), MediaPmError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| MediaPmError::Io {
            operation: "create json schema export dir".to_string(),
            path: parent.to_path_buf(),
            source: error,
        })?;
    }
    let mut bytes = serde_json::to_vec_pretty(value).map_err(|error| {
        MediaPmError::Workflow(format!("failed to encode JSON schema: {error}"))
    })?;
    bytes.push(b'\n');
    mediapm_utils::fs::write_bytes_if_changed(path, &bytes).map_err(|error| MediaPmError::Io {
        operation: "write json schema".to_string(),
        path: path.to_path_buf(),
        source: error,
    })
}

/// Writes one contract-source set as a flat `mediapm-config/` schema tree.
///
/// The tree layout is encoded in the source names: internal keys `config/mod.ncl`
/// and `config/vN.ncl` are mapped to `mediapm-config/mod.ncl` and
/// `mediapm-config/vN.ncl` at export time. Every file is stamped with the shared
/// generated banner and is written atomically; a file whose bytes are already
/// identical is left untouched.
///
/// Stale NCL files from previous exporter layouts are removed when they match a
/// known-old generated path; unknown files are preserved.
fn write_contract_schema_tree(
    dir: &Path,
    sources: &[(&'static str, &'static str)],
) -> Result<(), MediaPmError> {
    std::fs::create_dir_all(dir).map_err(|error| MediaPmError::Io {
        operation: "create contract export dir".to_string(),
        path: dir.to_path_buf(),
        source: error,
    })?;

    let mut written: std::collections::BTreeSet<std::path::PathBuf> =
        std::collections::BTreeSet::new();
    for (name, source) in sources {
        let dest_name = name.replacen("config/", "mediapm-config/", 1);
        let path = dir.join(&dest_name);
        write_contract_file(&path, source)?;
        written.insert(path);
    }

    remove_stale_root_contract_files(dir, &written)?;
    remove_stale_contract_subdirs(dir)?;
    // Old `config/` dir held contract NCL files before the mediapm-config/ rename.
    remove_stale_generated_ncl_files_in_dir(&dir.join("config"))?;
    Ok(())
}

fn is_generated_contract_ncl_name(name: &str) -> bool {
    if name == "mod.ncl" {
        return true;
    }
    let has_ncl_ext =
        std::path::Path::new(name).extension().is_some_and(|ext| ext.eq_ignore_ascii_case("ncl"));
    name.starts_with('v')
        && has_ncl_ext
        && name.len() > "v.ncl".len()
        && name[1..name.len() - 4].chars().all(|ch| ch.is_ascii_digit())
}

fn remove_stale_contract_file(path: &Path) -> Result<(), MediaPmError> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source_err) => {
            return Err(MediaPmError::Io {
                operation: "remove stale contract export".to_string(),
                path: path.to_path_buf(),
                source: source_err,
            });
        }
    }
    Ok(())
}

fn prune_empty_contract_dir(path: &Path) -> Result<(), MediaPmError> {
    match std::fs::remove_dir(path) {
        Ok(()) => {}
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                || error.kind() == std::io::ErrorKind::DirectoryNotEmpty => {}
        Err(source_err) => {
            return Err(MediaPmError::Io {
                operation: "remove stale contract export dir".to_string(),
                path: path.to_path_buf(),
                source: source_err,
            });
        }
    }
    Ok(())
}

fn remove_stale_root_contract_files(
    dir: &Path,
    written: &std::collections::BTreeSet<std::path::PathBuf>,
) -> Result<(), MediaPmError> {
    for entry in std::fs::read_dir(dir).map_err(|error| MediaPmError::Io {
        operation: "read contract export dir".to_string(),
        path: dir.to_path_buf(),
        source: error,
    })? {
        let entry = entry.map_err(|error| MediaPmError::Io {
            operation: "read contract export dir entry".to_string(),
            path: dir.to_path_buf(),
            source: error,
        })?;
        let path = entry.path();
        if written.contains(&path) {
            continue;
        }
        let file_type = entry.file_type().map_err(|error| MediaPmError::Io {
            operation: "read contract export dir entry type".to_string(),
            path: path.clone(),
            source: error,
        })?;
        if !file_type.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if is_generated_contract_ncl_name(name) {
            remove_stale_contract_file(&path)?;
        }
    }
    Ok(())
}

fn remove_stale_contract_subdirs(dir: &Path) -> Result<(), MediaPmError> {
    for old_dir_name in [
        "versions",
        "shared",
        "document",
        "runtime",
        "hierarchy",
        "auth",
        "media",
        "tools",
        "workflows",
    ] {
        let old_dir = dir.join(old_dir_name);
        match std::fs::read_dir(&old_dir) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry.map_err(|error| MediaPmError::Io {
                        operation: "read stale contract export dir entry".to_string(),
                        path: old_dir.clone(),
                        source: error,
                    })?;
                    let path = entry.path();
                    let file_type = entry.file_type().map_err(|error| MediaPmError::Io {
                        operation: "read stale contract export dir entry type".to_string(),
                        path: path.clone(),
                        source: error,
                    })?;
                    if !file_type.is_file() {
                        continue;
                    }
                    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                        continue;
                    };
                    if is_generated_contract_ncl_name(name) {
                        remove_stale_contract_file(&path)?;
                    }
                }
                prune_empty_contract_dir(&old_dir)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(source_err) => {
                return Err(MediaPmError::Io {
                    operation: "read stale contract export dir".to_string(),
                    path: old_dir,
                    source: source_err,
                });
            }
        }
    }
    Ok(())
}

fn remove_stale_generated_ncl_files_in_dir(dir: &Path) -> Result<(), MediaPmError> {
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry.map_err(|error| MediaPmError::Io {
                    operation: "read stale contract export dir entry".to_string(),
                    path: dir.to_path_buf(),
                    source: error,
                })?;
                let path = entry.path();
                let file_type = entry.file_type().map_err(|error| MediaPmError::Io {
                    operation: "read stale contract export dir entry type".to_string(),
                    path: path.clone(),
                    source: error,
                })?;
                if !file_type.is_file() {
                    continue;
                }
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if is_generated_contract_ncl_name(name) {
                    remove_stale_contract_file(&path)?;
                }
            }
            prune_empty_contract_dir(dir)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source_err) => {
            return Err(MediaPmError::Io {
                operation: "read stale contract export dir".to_string(),
                path: dir.to_path_buf(),
                source: source_err,
            });
        }
    }
    Ok(())
}

/// Writes one exported contract source with the shared generated banner.
///
/// The file is left untouched when it already holds exactly the banner-stamped
/// bytes. A reader that lists the directory while a refresh runs never sees
/// half a contract because the write is atomic.
fn write_contract_file(path: &Path, source: &str) -> Result<(), MediaPmError> {
    let bytes = mediapm_utils::generated::prepend_banner(source.as_bytes());
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| MediaPmError::Io {
            operation: "create contract export dir".to_string(),
            path: parent.to_path_buf(),
            source: error,
        })?;
    }
    mediapm_utils::fs::write_bytes_if_changed(path, &bytes).map_err(|error| MediaPmError::Io {
        operation: "write contract source".to_string(),
        path: path.to_path_buf(),
        source: error,
    })
}

/// Normalizes a media source URI for stable identity.
///
/// Expands short `YouTube` links (`youtu.be/...`) to the canonical
/// `www.youtube.com/watch?v=...` form. Other URIs are returned unchanged.
#[must_use]
pub fn normalize_source_uri(uri: &Url) -> Url {
    let Some(host) = uri.host_str() else {
        return uri.clone();
    };

    if host.eq_ignore_ascii_case("youtu.be")
        && let Some(v) = uri.path().strip_prefix('/')
        && let Ok(mut normalized) = Url::parse("https://www.youtube.com/watch")
    {
        normalized.query_pairs_mut().append_pair("v", v);
        // Preserve timestamp query param
        for (key, value) in uri.query_pairs() {
            if key == "t" {
                normalized.query_pairs_mut().append_pair(&key, &value);
            }
        }
        return normalized;
    }

    uri.clone()
}

/// Validates a media source URI against supported scheme policies.
///
/// Supported schemes: `https`, `http`, `local`.
///
/// # Errors
///
/// Returns [`MediaPmError::InvalidSource`] when the scheme is unsupported.
pub fn validate_source_uri(uri: &Url) -> Result<(), MediaPmError> {
    let scheme = uri.scheme();
    match scheme {
        "https" | "http" | "local" => Ok(()),
        _ => Err(MediaPmError::InvalidSource(format!(
            "unsupported URI scheme '{scheme}'; expected 'https', 'http', or 'local'"
        ))),
    }
}

/// Derives a deterministic media id from a source URI.
///
/// For `https` URIs, uses the host slug plus 12 hex chars of the content hash.
/// For `local` URIs, uses the URI path as the media id.
#[must_use]
pub fn media_id_from_uri(uri: &Url) -> String {
    if uri.scheme() == "local" {
        // Strip `local:` prefix and use the path portion.
        uri.path().to_string()
    } else {
        let host = uri.host_str().unwrap_or("unknown");
        let host_slug = host.trim_start_matches("www.").replace('.', "-");
        let hash = mediapm_cas::Hash::from_content(uri.as_str().as_bytes()).to_hex();
        format!("{host_slug}.{}", &hash[..12])
    }
}

/// Derives a deterministic local media id from a CAS content hash.
///
/// Uses the first 12 hex characters of the CAS blake3 hash so the identifier
/// remains stable across repeated imports of the same file content.
/// The `local.` prefix makes the id preset visible in config files.
#[must_use]
pub fn media_id_from_local_path(hash: &mediapm_cas::Hash) -> String {
    format!("local.{}", &hash.to_hex()[..12])
}

/// Merges config-declared runtime storage with service-level overrides.
///
/// Precedence order is: service override > `mediapm.ncl` value > built-in default.
/// Most scalar and whole-value knobs read the override through a
/// default-sentinel picker (`pick_lifecycle` for integers,
/// `pick_unless_default` for any `PartialEq` value): an override equal to the
/// built-in default carries no intent, so the `mediapm.ncl` value applies.
/// The one expression this cannot make is forcing exactly the built-in
/// default over a document that states something else.
/// `provisioned_tool_ttl_seconds` is the exception: it reads the explicit
/// `provisioned_tool_ttl_override`, so an explicit value always wins.
///
/// The `instance_key_secret` booleans are the exception to override precedence.
/// They combine with AND, so a false on either side turns that flag off. An
/// override can narrow the policy but cannot turn a disabled flag back on.
#[must_use]
#[expect(
    clippy::too_many_lines,
    reason = "one field-by-field table mapping each resolved runtime field onto its merged value; splitting it would scatter one merge rule across helpers"
)]
pub fn merge_runtime_storage(
    config_value: &MediaRuntimeStorage,
    override_value: &MediaRuntimeStorage,
) -> MediaRuntimeStorage {
    let merged_platform_inherited_env_vars = merge_platform_inherited_env_vars(
        &config_value.conductor.environment.platform_inherited_env_vars,
        &override_value.conductor.environment.platform_inherited_env_vars,
    );

    MediaRuntimeStorage {
        paths: config::RuntimePathsConfig {
            cas_store_dir: pick_path(
                &override_value.paths.cas_store_dir,
                &config_value.paths.cas_store_dir,
            ),
            conductor_cache_dir: pick_path(
                &override_value.paths.conductor_cache_dir,
                &config_value.paths.conductor_cache_dir,
            ),
            conductor_config_file: pick_path(
                &override_value.paths.conductor_config_file,
                &config_value.paths.conductor_config_file,
            ),
            conductor_env_example_file: pick_path(
                &override_value.paths.conductor_env_example_file,
                &config_value.paths.conductor_env_example_file,
            ),
            conductor_env_file: pick_path(
                &override_value.paths.conductor_env_file,
                &config_value.paths.conductor_env_file,
            ),
            conductor_gitignore_file: pick_path(
                &override_value.paths.conductor_gitignore_file,
                &config_value.paths.conductor_gitignore_file,
            ),
            conductor_provisioned_tools_dir: pick_path(
                &override_value.paths.conductor_provisioned_tools_dir,
                &config_value.paths.conductor_provisioned_tools_dir,
            ),
            conductor_schemas_dir: pick_path(
                &override_value.paths.conductor_schemas_dir,
                &config_value.paths.conductor_schemas_dir,
            ),
            conductor_state_config_file: pick_path(
                &override_value.paths.conductor_state_config_file,
                &config_value.paths.conductor_state_config_file,
            ),
            conductor_step_outputs_dir: pick_path(
                &override_value.paths.conductor_step_outputs_dir,
                &config_value.paths.conductor_step_outputs_dir,
            ),
            mediapm_cache_dir: pick_path(
                &override_value.paths.mediapm_cache_dir,
                &config_value.paths.mediapm_cache_dir,
            ),
            mediapm_dir: pick_path(
                &override_value.paths.mediapm_dir,
                &config_value.paths.mediapm_dir,
            ),
            mediapm_env_generated_file: pick_path(
                &override_value.paths.mediapm_env_generated_file,
                &config_value.paths.mediapm_env_generated_file,
            ),
            mediapm_generated_conductor_config_file: pick_path(
                &override_value.paths.mediapm_generated_conductor_config_file,
                &config_value.paths.mediapm_generated_conductor_config_file,
            ),
            mediapm_hierarchy_root_dir: pick_path(
                &override_value.paths.mediapm_hierarchy_root_dir,
                &config_value.paths.mediapm_hierarchy_root_dir,
            ),
            mediapm_schemas_dir: pick_path(
                &override_value.paths.mediapm_schemas_dir,
                &config_value.paths.mediapm_schemas_dir,
            ),
            mediapm_state_config_file: pick_path(
                &override_value.paths.mediapm_state_config_file,
                &config_value.paths.mediapm_state_config_file,
            ),
        },
        materialization: config::RuntimeMaterializationConfig {
            strategy_order: pick_unless_default(
                override_value.materialization.strategy_order.clone(),
                config_value.materialization.strategy_order.clone(),
                &config::defaults::default_strategy_order(),
            ),
            sanitize_paths: if override_value.materialization.sanitize_paths
                == config::defaults::default_sanitize_paths()
            {
                config_value.materialization.sanitize_paths.clone()
            } else {
                override_value.materialization.sanitize_paths.clone()
            },
        },
        mediapm: config::RuntimeMediapmConfig {
            metadata_cache_ttl_seconds: pick_lifecycle(
                override_value.mediapm.metadata_cache_ttl_seconds,
                config_value.mediapm.metadata_cache_ttl_seconds,
                config::defaults::default_mediapm_metadata_cache_ttl_seconds(),
            ),
        },
        auth: config::AuthConfig {
            file: pick_path(&override_value.auth.file, &config_value.auth.file),
            refresh_expired_login: pick_unless_default(
                override_value.auth.refresh_expired_login,
                config_value.auth.refresh_expired_login,
                &config::defaults::default_auth_refresh_expired_login(),
            ),
            cache_ttl_seconds: pick_lifecycle(
                override_value.auth.cache_ttl_seconds,
                config_value.auth.cache_ttl_seconds,
                config::defaults::default_auth_cache_ttl_seconds(),
            ),
        },
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            environment: mediapm_conductor::config::RuntimePlatformEnvConfig {
                platform_inherited_env_vars: merged_platform_inherited_env_vars,
            },
            instance_key_secret: mediapm_conductor::config::InstanceKeySecretConfig {
                use_secret: config_value.conductor.instance_key_secret.use_secret
                    && override_value.conductor.instance_key_secret.use_secret,
                require_generated_format: config_value
                    .conductor
                    .instance_key_secret
                    .require_generated_format
                    && override_value.conductor.instance_key_secret.require_generated_format,
            },
            instance_ttl_seconds: pick_lifecycle(
                override_value.conductor.instance_ttl_seconds,
                config_value.conductor.instance_ttl_seconds,
                mediapm_conductor::defaults::default_instance_ttl_seconds(),
            ),
            maintenance_interval_seconds: pick_lifecycle(
                override_value.conductor.maintenance_interval_seconds,
                config_value.conductor.maintenance_interval_seconds,
                mediapm_conductor::defaults::default_conductor_maintenance_interval_seconds(),
            ),
            provisioned_tools: mediapm_conductor::config::RuntimeConductorProvisionedToolsConfig {
                payload_staging_strategy: pick_unless_default(
                    override_value.conductor.provisioned_tools.payload_staging_strategy,
                    config_value.conductor.provisioned_tools.payload_staging_strategy,
                    &mediapm_conductor::PayloadStaging::InPlace,
                ),
                ttl_seconds: override_value
                    .provisioned_tool_ttl_override
                    .or(config_value.provisioned_tool_ttl_override)
                    .unwrap_or_else(|| {
                        pick_lifecycle(
                            override_value.conductor.provisioned_tools.ttl_seconds,
                            config_value.conductor.provisioned_tools.ttl_seconds,
                            mediapm_conductor::defaults::default_provisioned_tool_ttl_seconds(),
                        )
                    }),
            },
            step_outputs: mediapm_conductor::config::StepOutputPolicy {
                enabled: pick_unless_default(
                    override_value.conductor.step_outputs.enabled,
                    config_value.conductor.step_outputs.enabled,
                    &mediapm_conductor::defaults::default_step_outputs_enabled(),
                ),
                retention_seconds: pick_unless_default(
                    override_value.conductor.step_outputs.retention_seconds,
                    config_value.conductor.step_outputs.retention_seconds,
                    &mediapm_conductor::defaults::default_step_output_retention_seconds(),
                ),
            },
        },
        cas: if override_value.cas == mediapm_conductor::config::RuntimeCasConfig::default() {
            config_value.cas
        } else {
            override_value.cas
        },
        tools: merge_tool_requirements(&config_value.tools, &override_value.tools),
        user_cache_dir_override: override_value.user_cache_dir_override.clone(),
        user_config_dir_override: override_value.user_config_dir_override.clone(),
        provisioned_tool_ttl_override: override_value
            .provisioned_tool_ttl_override
            .or(config_value.provisioned_tool_ttl_override),
        self_binary_dir_override: override_value
            .self_binary_dir_override
            .clone()
            .or_else(|| config_value.self_binary_dir_override.clone()),
    }
}

/// Merges the two tool requirement maps, the override winning per tool id.
#[must_use]
fn merge_tool_requirements(
    config: &BTreeMap<String, ToolRequirement>,
    override_value: &BTreeMap<String, ToolRequirement>,
) -> BTreeMap<String, ToolRequirement> {
    let mut merged = config.clone();
    merged.extend(override_value.clone());
    merged
}

/// Picks the override path when it is set, otherwise falls back to the
/// config path.
///
/// `MediaRuntimeStorage` path fields are `PathBuf` (not `Option`), so an empty
/// buffer is the "unset" sentinel: the override wins only when non-empty.
#[must_use]
fn pick_path(override_value: &Path, config_value: &Path) -> PathBuf {
    if override_value.as_os_str().is_empty() {
        config_value.to_path_buf()
    } else {
        override_value.to_path_buf()
    }
}

/// Picks the service override for a lifecycle scalar unless it equals the
/// built-in default, in which case the `mediapm.ncl` value applies.
///
/// The default is the "not stated" sentinel, mirroring `pick_path`'s empty
/// buffer: every production override source constructs lifecycle through
/// `RuntimeLifecycleConfig::default()`, so an override equal to the default
/// carries no intent. The one expression this cannot make is forcing exactly
/// the built-in default over a document that states something else; no
/// caller does, and the resolved model may not grow an `Option` here.
#[must_use]
fn pick_lifecycle(override_value: u64, config_value: u64, default_value: u64) -> u64 {
    if override_value == default_value { config_value } else { override_value }
}

/// Picks the service override for a knob unless it equals the built-in
/// default, in which case the `mediapm.ncl` value applies.
///
/// Same "default means not stated" rule as [`pick_lifecycle`]: every override
/// source constructs these groups through their `Default`, so an override
/// equal to the default carries no intent. Used for step outputs, staging,
/// verify-materialization, the preference order, and auth auto-refresh. The
/// one expression it cannot make is forcing exactly the built-in default over
/// a document that states something else; no caller does.
#[must_use]
fn pick_unless_default<T: PartialEq>(override_value: T, config_value: T, default_value: &T) -> T {
    if override_value == *default_value { config_value } else { override_value }
}

/// Merges two platform-grouped inherited env-var configurations.
///
/// The conductor's model has no per-platform "not stated" state once resolved:
/// an absent platform already reads as its default list. So the override is
/// taken only when it differs from the default group, the same
/// default-means-unstated sentinel `pick_lifecycle` uses; otherwise the
/// document's group applies.
#[must_use]
pub fn merge_platform_inherited_env_vars(
    config_value: &mediapm_conductor::config::PlatformInheritedEnvVars,
    override_value: &mediapm_conductor::config::PlatformInheritedEnvVars,
) -> mediapm_conductor::config::PlatformInheritedEnvVars {
    if *override_value == mediapm_conductor::config::PlatformInheritedEnvVars::default() {
        config_value.clone()
    } else {
        override_value.clone()
    }
}

/// Builds the conductor runtime options every mediapm run starts with.
///
/// The options carry the progress wiring the run reports through, the phase
/// deadline when the caller set one, the step-outputs request for the run
/// folder a caller allocated ahead of it, and the pre-resolved config when the
/// caller already merged the generated document: the conductor enforces the
/// deadline, fills a prepared folder instead of allocating a second one, and
/// reuses the resolved config instead of re-reading it.
#[expect(
    clippy::too_many_arguments,
    reason = "forwards distinct optional runtime wiring channels into RunWorkflowOptions"
)]
pub(crate) fn conductor_run_workflow_options(
    progress_group: Option<Arc<dyn mediapm_utils::progress::ProgressScreenApi + Send + Sync>>,
    overall_bar: Option<Arc<dyn mediapm_utils::progress::ProgressBarApi>>,
    deadline: Option<std::time::Instant>,
    step_outputs_request: mediapm_conductor::StepOutputsRequest,
    decoded_config_document: Option<Box<mediapm_conductor::api::DecodedConfigDocument>>,
    resolved_config: Option<Box<mediapm_conductor::api::ResolvedWorkflowConfig>>,
    diagnostic_sink: Option<Arc<dyn mediapm_utils::report::DiagnosticSink + Send + Sync>>,
    summary_sink: Option<Arc<dyn mediapm_utils::report::SummarySink + Send + Sync>>,
    failure_context: Option<mediapm_conductor::diagnostics::WorkflowFailureContext>,
) -> mediapm_conductor::RunWorkflowOptions {
    mediapm_conductor::RunWorkflowOptions {
        deadline,
        step_outputs_request,
        decoded_config_document,
        resolved_config,
        progress_group,
        overall_bar,
        host_builtins: mediapm_conductor::tools::HostBuiltins::default(),
        diagnostic_sink,
        summary_sink,
        failure_context,
        ..mediapm_conductor::RunWorkflowOptions::default()
    }
}

/// Builds default managed transform chain for one local-source CAS hash.
pub(crate) fn local_source_default_steps(hash_text: &str) -> Vec<MediaStep> {
    vec![
        MediaStep {
            tool: MediaStepTool::Import,
            input_variants: Vec::new(),
            output_variants: BTreeMap::from([(
                "media".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )]),
            options: BTreeMap::from([
                ("kind".to_string(), TransformInputValue::String("cas_hash".to_string())),
                ("hash".to_string(), TransformInputValue::String(hash_text.to_string())),
            ]),
        },
        MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: vec!["media".to_string()],
            output_variants: BTreeMap::from([(
                "media".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )]),
            options: BTreeMap::new(),
        },
        MediaStep {
            tool: MediaStepTool::Rsgain,
            input_variants: vec!["media".to_string()],
            output_variants: BTreeMap::from([(
                "media".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )]),
            options: BTreeMap::new(),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A repeated contract export rewrites nothing.
    ///
    /// The embedded sources change only with the binary, so an unchanged sync
    /// must not pay a temporary, a rename, and a directory sync per contract.
    /// Content alone cannot show that (a rewrite reproduces the same bytes), so
    /// on Unix the file's inode is the evidence: the atomic publish renames a
    /// fresh temporary over the target, which replaces it. The content check
    /// runs everywhere and pins what the skip must preserve.
    #[test]
    fn a_repeated_contract_export_rewrites_no_file() {
        let dir = mediapm_utils::temp::output_dir().expect("contract dir");
        let sources: &[(&str, &str)] =
            &[("config/mod.ncl", "{ }"), ("config/v1.ncl", "{ version = 1 }")];

        write_contract_schema_tree(dir.path(), sources).expect("first export");

        #[cfg(unix)]
        let expected_files = ["mediapm-config/mod.ncl", "mediapm-config/v1.ncl"];
        #[cfg(unix)]
        let inodes: Vec<u64> = expected_files
            .iter()
            .map(|name| {
                use std::os::unix::fs::MetadataExt as _;
                std::fs::metadata(dir.path().join(name)).expect("exported contract").ino()
            })
            .collect();

        write_contract_schema_tree(dir.path(), sources).expect("second export");

        for (name, source) in sources {
            let dest = dir.path().join(name.replacen("config/", "mediapm-config/", 1));
            let bytes = std::fs::read(&dest).expect("read contract");
            let text = std::str::from_utf8(&bytes).expect("utf8 contract");
            assert!(
                text.starts_with(mediapm_utils::generated::GENERATED_FILE_BANNER),
                "{name} must carry the generated banner"
            );
            assert!(text.ends_with(source), "{name} must keep its source after the banner");
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            let after: Vec<u64> = expected_files
                .iter()
                .map(|name| {
                    std::fs::metadata(dir.path().join(name)).expect("exported contract").ino()
                })
                .collect();
            assert_eq!(after, inodes, "an unchanged export must not replace the contract files");
        }
    }

    /// Exported config contracts are flat, self-contained version files.
    #[test]
    fn exported_config_contracts_are_self_contained_version_files() {
        let dir = mediapm_utils::temp::output_dir().expect("contract dir");
        let mediapm_dir = dir.path().join("mediapm");
        let conductor_dir = dir.path().join("conductor");
        export_config_contracts(Some(&mediapm_dir), Some(&conductor_dir)).expect("export");

        let mediapm_sources: std::collections::BTreeMap<&str, &str> =
            crate::config::versions::CONTRACT_SOURCES.iter().copied().collect();
        let mut mediapm_expected: Vec<String> =
            mediapm_sources.keys().map(|n| (*n).to_string()).collect();
        mediapm_expected.sort();
        for name in &mediapm_expected {
            let dest = mediapm_dir.join(name.replacen("config/", "mediapm-config/", 1));
            let bytes = std::fs::read(&dest).unwrap_or_else(|e| panic!("mediapm {name}: {e}"));
            let text = std::str::from_utf8(&bytes).expect("utf8");
            assert!(text.starts_with(mediapm_utils::generated::GENERATED_FILE_BANNER));
            let body =
                text.strip_prefix(mediapm_utils::generated::GENERATED_FILE_BANNER).expect("banner");
            assert_eq!(body, *mediapm_sources.get(name.as_str()).expect("source"), "{name}");
            if name != "config/mod.ncl" {
                assert!(!body.contains("import \""), "{name} must be self-contained: {body}");
            }
        }
        let mod_body =
            std::fs::read_to_string(mediapm_dir.join("mediapm-config/mod.ncl")).expect("mod");
        let mod_body =
            mod_body.strip_prefix(mediapm_utils::generated::GENERATED_FILE_BANNER).expect("banner");
        for version in 1..=16 {
            assert!(
                mod_body.contains(&format!("import \"v{version}.ncl\"")),
                "mod.ncl must import v{version}.ncl by relative name"
            );
        }
        assert!(!mod_body.contains("import \"versions/"));
        assert!(!mediapm_dir.join("mod.ncl").exists());
        assert!(!mediapm_dir.join("versions").exists());
        assert!(!mediapm_dir.join("shared").exists());

        let conductor_sources: std::collections::BTreeMap<&str, &str> =
            mediapm_conductor::config::versions::contract_sources().iter().copied().collect();
        let mut conductor_expected: Vec<String> =
            conductor_sources.keys().map(|n| (*n).to_string()).collect();
        conductor_expected.sort();
        for name in &conductor_expected {
            let dest = conductor_dir.join(name.replacen("config/", "conductor-config/", 1));
            let bytes = std::fs::read(&dest).unwrap_or_else(|e| panic!("conductor {name}: {e}"));
            let text = std::str::from_utf8(&bytes).expect("utf8");
            let body =
                text.strip_prefix(mediapm_utils::generated::GENERATED_FILE_BANNER).expect("banner");
            assert_eq!(body, *conductor_sources.get(name.as_str()).expect("source"), "{name}");
            if name != "config/mod.ncl" {
                assert!(!body.contains("import \""), "{name} must be self-contained");
            }
        }
        let cmod =
            std::fs::read_to_string(conductor_dir.join("conductor-config/mod.ncl")).expect("mod");
        let cmod =
            cmod.strip_prefix(mediapm_utils::generated::GENERATED_FILE_BANNER).expect("banner");
        for version in 1..=13 {
            assert!(cmod.contains(&format!("import \"v{version}.ncl\"")));
        }
        assert!(!cmod.contains("import \"versions/"));
        assert!(!conductor_dir.join("mod.ncl").exists());
        assert!(!conductor_dir.join("versions").exists());
    }

    /// The real export writes the flat config layout with banners, cleans stale
    /// old-layout files, preserves unknown files, and is idempotent.
    #[test]
    fn export_config_contracts_writes_flat_config_layout_with_banner() {
        let dir = mediapm_utils::temp::output_dir().expect("contract dir");
        let mediapm_dir = dir.path().join("mediapm");
        let conductor_dir = dir.path().join("conductor");

        // Old-layout stale files plus unknown files that must be preserved.
        std::fs::create_dir_all(mediapm_dir.join("versions")).unwrap();
        std::fs::create_dir_all(mediapm_dir.join("shared")).unwrap();
        std::fs::create_dir_all(mediapm_dir.join("document")).unwrap();
        std::fs::create_dir_all(mediapm_dir.join("runtime")).unwrap();
        std::fs::create_dir_all(mediapm_dir.join("hierarchy")).unwrap();
        std::fs::create_dir_all(mediapm_dir.join("auth")).unwrap();
        std::fs::create_dir_all(mediapm_dir.join("media")).unwrap();
        std::fs::write(mediapm_dir.join("mod.ncl"), "old").unwrap();
        std::fs::write(mediapm_dir.join("v16.ncl"), "old flat").unwrap();
        std::fs::write(mediapm_dir.join("versions/v16.ncl"), "old").unwrap();
        std::fs::write(mediapm_dir.join("shared/v16.ncl"), "old").unwrap();
        std::fs::write(mediapm_dir.join("document/v16.ncl"), "old").unwrap();
        std::fs::write(mediapm_dir.join("runtime/v16.ncl"), "old").unwrap();
        std::fs::write(mediapm_dir.join("hierarchy/v16.ncl"), "old").unwrap();
        std::fs::write(mediapm_dir.join("auth/v16.ncl"), "old").unwrap();
        std::fs::write(mediapm_dir.join("media/v16.ncl"), "old").unwrap();
        std::fs::write(mediapm_dir.join("versions/keep.txt"), "keep").unwrap();
        std::fs::write(mediapm_dir.join("notes.txt"), "keep").unwrap();

        std::fs::create_dir_all(conductor_dir.join("versions")).unwrap();
        std::fs::create_dir_all(conductor_dir.join("tools")).unwrap();
        std::fs::write(conductor_dir.join("mod.ncl"), "old").unwrap();
        std::fs::write(conductor_dir.join("versions/v13.ncl"), "old").unwrap();
        std::fs::write(conductor_dir.join("tools/v13.ncl"), "old").unwrap();
        std::fs::write(conductor_dir.join("versions/keep.txt"), "keep").unwrap();

        export_config_contracts(Some(&mediapm_dir), Some(&conductor_dir)).expect("export");

        for name in ["mediapm-config/mod.ncl", "mediapm-config/v1.ncl", "mediapm-config/v16.ncl"] {
            let bytes = std::fs::read(mediapm_dir.join(name))
                .unwrap_or_else(|e| panic!("mediapm {name}: {e}"));
            let text = std::str::from_utf8(&bytes).expect("utf8");
            assert!(
                text.starts_with(mediapm_utils::generated::GENERATED_FILE_BANNER),
                "mediapm {name} missing banner"
            );
        }
        for name in
            ["conductor-config/mod.ncl", "conductor-config/v1.ncl", "conductor-config/v13.ncl"]
        {
            let bytes = std::fs::read(conductor_dir.join(name))
                .unwrap_or_else(|e| panic!("conductor {name}: {e}"));
            let text = std::str::from_utf8(&bytes).expect("utf8");
            assert!(
                text.starts_with(mediapm_utils::generated::GENERATED_FILE_BANNER),
                "conductor {name} missing banner"
            );
        }

        // Stale old-layout NCL files removed.
        assert!(!mediapm_dir.join("mod.ncl").exists());
        assert!(!mediapm_dir.join("v16.ncl").exists());
        assert!(!mediapm_dir.join("versions/v16.ncl").exists());
        assert!(!mediapm_dir.join("shared/v16.ncl").exists());
        assert!(!mediapm_dir.join("document/v16.ncl").exists());
        assert!(!mediapm_dir.join("runtime/v16.ncl").exists());
        assert!(!mediapm_dir.join("hierarchy/v16.ncl").exists());
        assert!(!mediapm_dir.join("auth/v16.ncl").exists());
        assert!(!mediapm_dir.join("media/v16.ncl").exists());
        assert!(!conductor_dir.join("mod.ncl").exists());
        assert!(!conductor_dir.join("versions/v13.ncl").exists());
        assert!(!conductor_dir.join("tools/v13.ncl").exists());

        // Unknown files preserved; non-empty old dirs preserved.
        assert_eq!(std::fs::read_to_string(mediapm_dir.join("notes.txt")).unwrap(), "keep");
        assert_eq!(std::fs::read_to_string(mediapm_dir.join("versions/keep.txt")).unwrap(), "keep");
        assert_eq!(
            std::fs::read_to_string(conductor_dir.join("versions/keep.txt")).unwrap(),
            "keep"
        );
        assert!(mediapm_dir.join("versions").is_dir(), "non-empty old dir preserved");
        // Stale old-layout NCL files removed even when dir has other generated files.
        assert!(!mediapm_dir.join("auth/v16.ncl").exists());
        assert!(mediapm_dir.join("auth").is_dir(), "auth dir kept (json schema lives here)");
        // Empty old dirs pruned.
        for d in ["shared", "document", "runtime", "hierarchy", "media"] {
            let p = mediapm_dir.join(d);
            if p.exists() {
                let kids: Vec<_> =
                    std::fs::read_dir(&p).unwrap().map(|e| e.unwrap().path()).collect();
                panic!("{d} still exists with {kids:?}");
            }
        }
        assert!(!conductor_dir.join("tools").exists());

        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt as _;
            std::fs::metadata(mediapm_dir.join("mediapm-config/v16.ncl")).expect("meta").ino()
        };
        export_config_contracts(Some(&mediapm_dir), Some(&conductor_dir)).expect("second export");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            let inode2 =
                std::fs::metadata(mediapm_dir.join("mediapm-config/v16.ncl")).expect("meta").ino();
            assert_eq!(inode2, inode, "unchanged export must not rewrite");
        }
    }

    fn collect_schema_json_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(path) = stack.pop() {
            let mut entries: Vec<_> = std::fs::read_dir(&path)
                .unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
                .map(|entry| entry.expect("dir entry").path())
                .collect();
            entries.sort();
            for child in entries {
                if child.is_dir() {
                    stack.push(child);
                } else if child
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".schema.json"))
                {
                    out.push(child);
                }
            }
        }
        out.sort();
        out
    }

    fn assert_flat_schema_layout(
        root: &std::path::Path,
        files: &[std::path::PathBuf],
        allowed: &[&str],
    ) {
        for path in files {
            let Ok(rel) = path.strip_prefix(root) else {
                continue;
            };
            let parts: Vec<String> =
                rel.components().map(|c| c.as_os_str().to_string_lossy().to_string()).collect();
            assert_eq!(
                parts.len(),
                2,
                "flat schema path expected <type>/vN.schema.json: {}",
                rel.display()
            );
            assert!(
                allowed.contains(&parts[0].as_str()),
                "unexpected type dir {} in {}",
                parts[0],
                rel.display()
            );
            let name = &parts[1];
            assert!(
                name.starts_with('v') && name.ends_with(".schema.json"),
                "unexpected schema name: {}",
                rel.display()
            );
            let n = &name[1..name.len() - ".schema.json".len()];
            assert!(
                !n.is_empty() && n.chars().all(|c| c.is_ascii_digit()),
                "non-numeric version in {}",
                rel.display()
            );
        }
    }

    fn assert_schema_provenance_and_shape(files: &[std::path::PathBuf], root_name: &str) {
        let mut titles: std::collections::BTreeMap<String, (serde_json::Value, String)> =
            std::collections::BTreeMap::new();
        for path in files {
            let bytes = std::fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            let value: serde_json::Value =
                serde_json::from_slice(&bytes).expect("json schema parses");
            assert_eq!(
                value.get("$schema").and_then(|v| v.as_str()),
                Some("https://json-schema.org/draft/2020-12/schema"),
                "meta-schema: {}",
                path.display()
            );
            let type_dir = path
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|n| n.to_str())
                .unwrap_or_default()
                .to_string();
            let title = value.get("title").and_then(|v| v.as_str()).unwrap_or_default().to_string();
            let description =
                value.get("description").and_then(|v| v.as_str()).unwrap_or_default().to_string();
            assert!(!title.is_empty(), "missing title {}", path.display());
            assert!(!description.is_empty(), "missing description {}", path.display());
            if let Some((previous, previous_type_dir)) = titles.get(&title) {
                assert_eq!(
                    previous, &value,
                    "duplicate schema title in {root_name} root with different content: {title} ({previous_type_dir} vs {type_dir})"
                );
            } else {
                titles.insert(title.clone(), (value.clone(), type_dir));
            }
            assert_eq!(
                value.get("type").and_then(|v| v.as_str()),
                Some("object"),
                "{}",
                path.display()
            );
            assert!(
                value.get("properties").is_some() || value.get("anyOf").is_some(),
                "schema shape missing: {}",
                path.display()
            );
        }
    }

    fn assert_schema_version_specific_properties(mediapm_dir: &std::path::Path) {
        let read = |p: &std::path::Path| -> serde_json::Value {
            serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap()
        };
        let cache_v1 = read(&mediapm_dir.join("cache-workspace-materialization/v1.schema.json"));
        let cache_v2 = read(&mediapm_dir.join("cache-workspace-materialization/v2.schema.json"));
        assert_eq!(cache_v1.pointer("/properties/version/const"), Some(&serde_json::json!(1)));
        assert_eq!(cache_v2.pointer("/properties/version/const"), Some(&serde_json::json!(2)));
        let record_props =
            |root: &serde_json::Value| -> serde_json::Map<String, serde_json::Value> {
                let ap = root
                    .pointer("/properties/outputs/additionalProperties")
                    .expect("outputs.additionalProperties");
                let schema = if let Some(r) = ap.get("$ref").and_then(|s| s.as_str()) {
                    let name = r.rsplit('/').next().expect("$ref name");
                    root.pointer(&format!("/$defs/{name}"))
                        .unwrap_or_else(|| panic!("missing $defs/{name}"))
                } else {
                    ap
                };
                schema
                    .get("properties")
                    .and_then(|v| v.as_object())
                    .expect("record properties")
                    .clone()
            };
        let v1_rec = record_props(&cache_v1);
        let v2_rec = record_props(&cache_v2);
        assert!(
            !v1_rec.contains_key("zip_member_source"),
            "cache v1 must not have zip_member_source"
        );
        assert!(v2_rec.contains_key("zip_member_source"), "cache v2 must have zip_member_source");

        let state_v1 = read(&mediapm_dir.join("mediapm-state/v1.schema.json"));
        let any_of = state_v1.get("anyOf").and_then(|v| v.as_array()).expect("state v1 anyOf");
        assert!(
            any_of.iter().any(|v| v.pointer("/properties/state").is_some()),
            "state v1 wrapper form described"
        );
        assert!(
            any_of
                .iter()
                .any(|v| v.pointer("/properties/managed_files/type").and_then(|t| t.as_str())
                    == Some("object")),
            "state v1 flat-map form described"
        );
        assert!(
            any_of
                .iter()
                .any(|v| v.pointer("/properties/managed_files/type").and_then(|t| t.as_str())
                    == Some("array")),
            "state v1 flat-set form described"
        );
    }

    #[expect(
        clippy::too_many_lines,
        reason = "stale-layout cleanup matrix is clearer as one linear fixture/assertion block"
    )]
    fn assert_stale_nested_schema_cleanup(
        mediapm_dir: &std::path::Path,
        conductor_dir: &std::path::Path,
    ) {
        let stale_nested = mediapm_dir.join("cache/materialization/v2.schema.json");
        let stale_nested_dir = mediapm_dir.join("cache/materialization");
        std::fs::create_dir_all(&stale_nested_dir).unwrap();
        std::fs::write(&stale_nested, "{}\n").unwrap();
        std::fs::write(stale_nested_dir.join("keep.txt"), "keep").unwrap();
        let stale_cas = mediapm_dir.join("cas/metadata/v3.schema.json");
        std::fs::create_dir_all(stale_cas.parent().unwrap()).unwrap();
        std::fs::write(&stale_cas, "{}\n").unwrap();

        // Old renamed dirs: generated files removed, unknown files preserved.
        std::fs::create_dir_all(mediapm_dir.join("config")).unwrap();
        let old_config_schema = mediapm_dir.join("config/v1.schema.json");
        std::fs::write(&old_config_schema, "{}\n").unwrap();
        let old_config_ncl = mediapm_dir.join("config/mod.ncl");
        std::fs::write(&old_config_ncl, "# old\n").unwrap();
        let old_config_v_ncl = mediapm_dir.join("config/v1.ncl");
        std::fs::write(&old_config_v_ncl, "# old\n").unwrap();
        std::fs::write(mediapm_dir.join("config/keep.txt"), "keep").unwrap();
        let old_state_dir = mediapm_dir.join("state");
        std::fs::create_dir_all(&old_state_dir).unwrap();
        std::fs::write(old_state_dir.join("v5.schema.json"), "{}\n").unwrap();
        std::fs::write(old_state_dir.join("keep.txt"), "keep").unwrap();
        let old_http_index = mediapm_dir.join("cache-media-tagger-http-index");
        std::fs::create_dir_all(&old_http_index).unwrap();
        std::fs::write(old_http_index.join("v1.schema.json"), "{}\n").unwrap();
        std::fs::write(old_http_index.join("keep.txt"), "keep").unwrap();
        let old_tools_index = mediapm_dir.join("tools-index");
        std::fs::create_dir_all(&old_tools_index).unwrap();
        std::fs::write(old_tools_index.join("v1.schema.json"), "{}\n").unwrap();
        std::fs::write(old_tools_index.join("keep.txt"), "keep").unwrap();
        let old_conductor_config_ncl = conductor_dir.join("config/mod.ncl");
        std::fs::create_dir_all(conductor_dir.join("config")).unwrap();
        std::fs::write(&old_conductor_config_ncl, "# old\n").unwrap();
        std::fs::write(conductor_dir.join("config/v1.ncl"), "# old\n").unwrap();
        std::fs::write(conductor_dir.join("config/keep.txt"), "keep").unwrap();
        let old_conductor_state = conductor_dir.join("state");
        std::fs::create_dir_all(&old_conductor_state).unwrap();
        std::fs::write(old_conductor_state.join("v7.schema.json"), "{}\n").unwrap();
        std::fs::write(old_conductor_state.join("keep.txt"), "keep").unwrap();
        let old_conductor_maintenance = conductor_dir.join("maintenance");
        std::fs::create_dir_all(&old_conductor_maintenance).unwrap();
        std::fs::write(old_conductor_maintenance.join("v1.schema.json"), "{}\n").unwrap();
        std::fs::write(old_conductor_maintenance.join("keep.txt"), "keep").unwrap();
        let old_maintenance_cursor = conductor_dir.join("maintenance-cursor");
        std::fs::create_dir_all(&old_maintenance_cursor).unwrap();
        std::fs::write(old_maintenance_cursor.join("v1.schema.json"), "{}\n").unwrap();
        std::fs::write(old_maintenance_cursor.join("keep.txt"), "keep").unwrap();

        export_config_contracts(Some(mediapm_dir), Some(conductor_dir))
            .expect("re-export with stale nested");
        assert!(!stale_nested.exists(), "stale nested cache schema removed");
        assert!(!stale_cas.exists(), "stale nested cas schema removed");
        assert_eq!(std::fs::read_to_string(stale_nested_dir.join("keep.txt")).unwrap(), "keep");
        assert!(
            mediapm_dir.join("cache/materialization").exists(),
            "non-empty nested cache/materialization preserved"
        );
        assert!(mediapm_dir.join("cache").exists(), "non-empty nested cache parent preserved");
        assert!(!mediapm_dir.join("cas/metadata").exists(), "emptied nested cas/metadata pruned");
        assert!(!mediapm_dir.join("cas").exists(), "emptied nested cas pruned");

        assert!(!old_config_schema.exists(), "stale config/v1.schema.json removed");
        assert!(!old_config_ncl.exists(), "stale config/mod.ncl removed");
        assert!(!old_config_v_ncl.exists(), "stale config/v1.ncl removed");
        assert_eq!(
            std::fs::read_to_string(mediapm_dir.join("config/keep.txt")).unwrap(),
            "keep",
            "unknown file preserved in old config dir"
        );
        assert!(
            !old_state_dir.join("v5.schema.json").exists(),
            "stale mediapm state schema removed"
        );
        assert_eq!(
            std::fs::read_to_string(old_state_dir.join("keep.txt")).unwrap(),
            "keep",
            "unknown file preserved in old mediapm state dir"
        );
        assert!(
            !old_http_index.join("v1.schema.json").exists(),
            "stale media-tagger http-index schema removed"
        );
        assert_eq!(
            std::fs::read_to_string(old_http_index.join("keep.txt")).unwrap(),
            "keep",
            "unknown file preserved in old media-tagger http-index dir"
        );
        assert!(
            !old_tools_index.join("v1.schema.json").exists(),
            "stale tools-index schema removed"
        );
        assert_eq!(
            std::fs::read_to_string(old_tools_index.join("keep.txt")).unwrap(),
            "keep",
            "unknown file preserved in old tools-index dir"
        );
        assert!(!old_conductor_config_ncl.exists(), "stale conductor config/mod.ncl removed");
        assert!(
            !conductor_dir.join("config/v1.ncl").exists(),
            "stale conductor config/v1.ncl removed"
        );
        assert_eq!(
            std::fs::read_to_string(conductor_dir.join("config/keep.txt")).unwrap(),
            "keep",
            "unknown file preserved in old conductor config dir"
        );
        assert!(
            !old_conductor_state.join("v7.schema.json").exists(),
            "stale conductor state schema removed"
        );
        assert_eq!(
            std::fs::read_to_string(old_conductor_state.join("keep.txt")).unwrap(),
            "keep",
            "unknown file preserved in old conductor state dir"
        );
        assert!(
            !old_conductor_maintenance.join("v1.schema.json").exists(),
            "stale conductor maintenance schema removed"
        );
        assert_eq!(
            std::fs::read_to_string(old_conductor_maintenance.join("keep.txt")).unwrap(),
            "keep",
            "unknown file preserved in old maintenance dir"
        );
        assert!(
            !old_maintenance_cursor.join("v1.schema.json").exists(),
            "stale maintenance-cursor schema removed"
        );
        assert_eq!(
            std::fs::read_to_string(old_maintenance_cursor.join("keep.txt")).unwrap(),
            "keep",
            "unknown file preserved in old maintenance-cursor dir"
        );
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "export tree/idempotency assertions are linear and easier to audit in one place"
    )]
    fn export_json_schemas_writes_expected_files_idempotently() {
        let dir = mediapm_utils::temp::output_dir().expect("schema dir");
        let mediapm_dir = dir.path().join("mediapm");
        let conductor_dir = dir.path().join("conductor");
        export_config_contracts(Some(&mediapm_dir), Some(&conductor_dir)).expect("export");

        let mut expected_mediapm: Vec<std::path::PathBuf> = Vec::new();
        for (name, versions) in [
            ("mediapm-state", 5u32),
            ("auth", 6u32),
            ("cache-workspace-materialization", 2u32),
            ("cache-workspace-metadata", 2u32),
            ("user-config", 1u32),
            ("user-cache-tools", 2u32),
            ("user-cache-tool-metadata", 2u32),
            ("cache-media-tagger-network-index", 1u32),
        ] {
            for v in 1..=versions {
                expected_mediapm.push(mediapm_dir.join(name).join(format!("v{v}.schema.json")));
            }
        }
        expected_mediapm.sort();
        let mut expected_conductor: Vec<std::path::PathBuf> = Vec::new();
        for (name, versions) in [
            ("conductor-state", 7u32),
            ("cas-metadata", 3u32),
            ("cas-maintenance", 1u32),
            ("conductor-maintenance", 1u32),
            ("provisioned-tool-metadata", 2u32),
            ("step-output-manifest", 1u32),
        ] {
            for v in 1..=versions {
                expected_conductor.push(conductor_dir.join(name).join(format!("v{v}.schema.json")));
            }
        }
        expected_conductor.sort();

        let actual_mediapm = collect_schema_json_files(&mediapm_dir);
        let actual_conductor = collect_schema_json_files(&conductor_dir);
        assert_eq!(actual_mediapm, expected_mediapm, "mediapm JSON schema tree");
        assert_eq!(actual_conductor, expected_conductor, "conductor JSON schema tree");
        assert_flat_schema_layout(
            &mediapm_dir,
            &actual_mediapm,
            &[
                "mediapm-state",
                "auth",
                "cache-workspace-materialization",
                "cache-workspace-metadata",
                "user-config",
                "user-cache-tools",
                "user-cache-tool-metadata",
                "cache-media-tagger-network-index",
            ],
        );
        assert_flat_schema_layout(
            &conductor_dir,
            &actual_conductor,
            &[
                "conductor-state",
                "cas-metadata",
                "cas-maintenance",
                "conductor-maintenance",
                "provisioned-tool-metadata",
                "step-output-manifest",
            ],
        );
        assert!(
            !mediapm_dir.join("cas-metadata").exists(),
            "mediapm export must not own CAS metadata schemas (conductor owns them)"
        );
        for stale in [
            "config/v1.schema.json",
            "state",
            "cache-materialization",
            "cache-metadata",
            "cache-media-tagger-index",
            "cache-media-tagger-http-index",
            "tools-index",
            "tool-metadata-index",
        ] {
            assert!(
                !mediapm_dir.join(stale).exists(),
                "stale mediapm schema path removed: {stale}"
            );
        }
        for stale in [
            "maintenance",
            "maintenance-cursor",
            "tools-index",
            "tool-metadata-index",
            "step-outputs",
        ] {
            assert!(
                !conductor_dir.join(stale).exists(),
                "stale conductor schema path removed: {stale}"
            );
        }

        assert_schema_provenance_and_shape(&actual_mediapm, "mediapm");
        assert_schema_provenance_and_shape(&actual_conductor, "conductor");
        assert_schema_version_specific_properties(&mediapm_dir);
        assert_stale_nested_schema_cleanup(&mediapm_dir, &conductor_dir);

        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt as _;
            std::fs::metadata(mediapm_dir.join("mediapm-state/v5.schema.json")).expect("meta").ino()
        };
        export_config_contracts(Some(&mediapm_dir), Some(&conductor_dir)).expect("second export");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            let inode2 = std::fs::metadata(mediapm_dir.join("mediapm-state/v5.schema.json"))
                .expect("meta")
                .ino();
            assert_eq!(inode2, inode, "unchanged json schema export must not rewrite");
        }
    }

    #[test]
    fn exported_json_schemas_validate_sample_documents_round_trip() {
        let dir = mediapm_utils::temp::output_dir().expect("schema dir");
        let mediapm_dir = dir.path().join("mediapm");
        let conductor_dir = dir.path().join("conductor");
        export_config_contracts(Some(&mediapm_dir), Some(&conductor_dir)).expect("export");

        let schema_cases = [
            mediapm_dir.join("mediapm-state/v5.schema.json"),
            mediapm_dir.join("auth/v6.schema.json"),
            mediapm_dir.join("cache-workspace-materialization/v2.schema.json"),
            mediapm_dir.join("cache-workspace-metadata/v2.schema.json"),
            mediapm_dir.join("user-config/v1.schema.json"),
            mediapm_dir.join("user-cache-tools/v2.schema.json"),
            mediapm_dir.join("user-cache-tool-metadata/v2.schema.json"),
            mediapm_dir.join("cache-media-tagger-network-index/v1.schema.json"),
            conductor_dir.join("conductor-state/v7.schema.json"),
            conductor_dir.join("cas-metadata/v3.schema.json"),
            conductor_dir.join("cas-maintenance/v1.schema.json"),
            conductor_dir.join("conductor-maintenance/v1.schema.json"),
            conductor_dir.join("provisioned-tool-metadata/v2.schema.json"),
            conductor_dir.join("step-output-manifest/v1.schema.json"),
        ];
        for path in &schema_cases {
            let schema: serde_json::Value =
                serde_json::from_slice(&std::fs::read(path).expect("read schema"))
                    .expect("schema parses");
            assert_eq!(
                schema.get("$schema").and_then(|v| v.as_str()),
                Some("https://json-schema.org/draft/2020-12/schema"),
                "2020-12 meta-schema: {}",
                path.display()
            );
            assert_eq!(schema.get("type").and_then(|v| v.as_str()), Some("object"));
            assert!(schema.get("title").and_then(|v| v.as_str()).is_some());
            assert!(schema.get("description").and_then(|v| v.as_str()).is_some());
            assert!(
                schema.get("properties").is_some() || schema.get("anyOf").is_some(),
                "shape: {}",
                path.display()
            );
        }

        // mediapm state sample round-trip + $schema
        let state = crate::config::MediaPmState {
            version: crate::config::defaults::MEDIAPM_STATE_VERSION,
            managed_files: std::collections::BTreeMap::new(),
            managed_tools: vec![],
        };
        let value = crate::state::ser::to_json_value_with_schema(
            &state,
            Some("schemas/mediapm/mediapm-state/v5.schema.json".to_owned()),
        )
        .expect("state to json");
        assert_eq!(value["$schema"], "schemas/mediapm/mediapm-state/v5.schema.json");
        let decoded = crate::state::ser::from_json_value(value).expect("state round trip");
        assert_eq!(decoded.version, crate::config::defaults::MEDIAPM_STATE_VERSION);

        // auth sample round-trip + $schema
        let auth_dir = mediapm_utils::temp::output_dir().expect("auth dir");
        let auth_path = auth_dir.path().join("auth.json");
        crate::auth::store::save_auth_file(&auth_path, &crate::auth::store::AuthFile::default())
            .expect("save auth");
        let auth_json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&auth_path).expect("read auth"))
                .expect("auth json");
        assert!(auth_json.get("$schema").and_then(|v| v.as_str()).is_some());
        let loaded =
            crate::auth::store::load_auth_file(&auth_path).expect("load auth").expect("present");
        assert_eq!(loaded, crate::auth::store::AuthFile::default());

        // conductor state sample round-trip + $schema
        let cstate = mediapm_conductor::state::ConductorState::new_empty();
        let bytes = mediapm_conductor::state::versions::encode_state_json(
            &cstate,
            Some("schemas/conductor/conductor-state/v7.schema.json".to_owned()),
        )
        .expect("encode conductor state");
        let cjson: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(cjson["$schema"], "schemas/conductor/conductor-state/v7.schema.json");
        let decoded = mediapm_conductor::state::versions::decode_state_json(&bytes)
            .expect("decode conductor state");
        assert_eq!(decoded.version, cstate.version);
    }

    /// Every exported JSON schema carries the 2020-12 meta-schema pointer and
    /// descriptive provenance metadata (`title`, `description`). The walk covers
    /// both export roots so a new schema file cannot land without this check.
    #[test]
    fn every_exported_json_schema_carries_provenance() {
        let dir = mediapm_utils::temp::output_dir().expect("schema dir");
        let mediapm_dir = dir.path().join("mediapm");
        let conductor_dir = dir.path().join("conductor");
        export_config_contracts(Some(&mediapm_dir), Some(&conductor_dir)).expect("export");

        let mut schema_paths = Vec::new();
        for root in [&mediapm_dir, &conductor_dir] {
            let mut stack = vec![root.clone()];
            while let Some(path) = stack.pop() {
                let mut entries: Vec<_> = std::fs::read_dir(&path)
                    .unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
                    .map(|entry| entry.expect("dir entry").path())
                    .collect();
                entries.sort();
                for child in entries {
                    if child.is_dir() {
                        stack.push(child);
                    } else if child
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.ends_with(".schema.json"))
                    {
                        schema_paths.push(child);
                    }
                }
            }
        }
        schema_paths.sort();
        schema_paths.dedup();
        assert!(!schema_paths.is_empty(), "expected exported JSON schemas in both roots");

        let mut expected = Vec::new();
        for (name, versions) in [
            ("mediapm-state", 5u32),
            ("auth", 6u32),
            ("cache-workspace-materialization", 2u32),
            ("cache-workspace-metadata", 2u32),
            ("user-config", 1u32),
            ("user-cache-tools", 2u32),
            ("user-cache-tool-metadata", 2u32),
            ("cache-media-tagger-network-index", 1u32),
        ] {
            for v in 1..=versions {
                expected.push(mediapm_dir.join(name).join(format!("v{v}.schema.json")));
            }
        }
        for (name, versions) in [
            ("conductor-state", 7u32),
            ("cas-metadata", 3u32),
            ("cas-maintenance", 1u32),
            ("conductor-maintenance", 1u32),
            ("provisioned-tool-metadata", 2u32),
            ("step-output-manifest", 1u32),
        ] {
            for v in 1..=versions {
                expected.push(conductor_dir.join(name).join(format!("v{v}.schema.json")));
            }
        }
        for path in &expected {
            assert!(
                schema_paths.contains(path),
                "expected exported schema missing from walk: {}",
                path.display()
            );
        }

        for path in &schema_paths {
            let bytes = std::fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            let schema: serde_json::Value = serde_json::from_slice(&bytes)
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            assert_eq!(
                schema.get("$schema").and_then(|v| v.as_str()),
                Some("https://json-schema.org/draft/2020-12/schema"),
                "provenance: 2020-12 $schema meta-schema: {}",
                path.display()
            );
            assert!(
                schema.get("title").and_then(|v| v.as_str()).is_some_and(|s| !s.is_empty()),
                "provenance: non-empty title: {}",
                path.display()
            );
            assert!(
                schema.get("description").and_then(|v| v.as_str()).is_some_and(|s| !s.is_empty()),
                "provenance: non-empty description: {}",
                path.display()
            );
            assert_eq!(
                schema.get("type").and_then(|v| v.as_str()),
                Some("object"),
                "provenance: top-level object type: {}",
                path.display()
            );
            assert!(
                schema.get("properties").is_some() || schema.get("anyOf").is_some(),
                "provenance: schema shape present: {}",
                path.display()
            );
        }
    }

    /// The sync report version moves only on purpose.
    ///
    /// A report is a persisted artifact read by machines, so the number is
    /// pinned rather than compared to itself: a counter whose meaning changes
    /// without a bump would let an old report parse as a current one. Version 10
    /// separates conductor-owned workflow warnings from mediapm-owned warnings.
    #[test]
    fn sync_report_version_is_pinned() {
        assert_eq!(
            SYNC_REPORT_VERSION, 10,
            "bump this pin with the version when the report shape or a counter's meaning changes"
        );
    }
}

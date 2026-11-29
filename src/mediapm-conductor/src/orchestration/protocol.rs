//! Shared internal orchestration contracts.
//!
//! These types are the wire format between the coordinator, scheduler, step
//! workers, and state-store actor.  They are intentionally kept within the
//! orchestration module so the actor-backed runtime can exchange rich
//! execution data without leaking implementation details into the crate's
//! public API.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use mediapm_cas::Hash;
use mediapm_utils::Timestamp;
use mediapm_utils::dir_gate::DirGate;
use serde::Serialize;

use crate::config::{
    OutputCaptureSpec, PayloadStaging, ToolInputSpec, WorkflowSpec, WorkflowStepSpec,
};
use crate::derived_hash::DerivedHash;
use crate::instance_key_secret::ResolvedSecretMode;
pub(super) use crate::state::{ConductorState, ToolCallInstance};

/// Finds a tool catalog entry by its `name` field (not by map key).
///
/// When multiple document keys share the same `name` (for example a pruned
/// stale `{name}@{hash}` entry and the active provisioned tool), prefers the
/// spec whose `tool_content_map` is non-empty, or a builtin registration.
#[must_use]
pub(crate) fn find_tool_entry_by_name<'a>(
    tools: &'a BTreeMap<String, UnifiedToolSpec>,
    name: &str,
) -> Option<(&'a String, &'a UnifiedToolSpec)> {
    let mut fallback_content: Option<(&'a String, &'a UnifiedToolSpec)> = None;
    let mut fallback_any: Option<(&'a String, &'a UnifiedToolSpec)> = None;
    for (key, spec) in tools {
        if spec.name != name {
            continue;
        }
        if spec.builtin_id.is_some() {
            return Some((key, spec));
        }
        if !spec.tool_content_map.is_empty() {
            fallback_content = Some((key, spec));
        } else if fallback_any.is_none() {
            fallback_any = Some((key, spec));
        }
    }
    fallback_content.or(fallback_any)
}

/// Finds a tool spec by its name field (not by map key).
///
/// Delegates to [`find_tool_entry_by_name`].
#[must_use]
pub(crate) fn find_tool_by_name<'a>(
    tools: &'a BTreeMap<String, UnifiedToolSpec>,
    name: &str,
) -> Option<&'a UnifiedToolSpec> {
    find_tool_entry_by_name(tools, name).map(|(_, spec)| spec)
}

/// Collected output hash slots keyed by producing step id and declared output name.
pub(super) type StepOutputs = BTreeMap<String, BTreeMap<String, Hash>>;

/// One tool definition after document unification.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct UnifiedToolSpec {
    /// Tool name (e.g. "ffmpeg").
    pub name: String,
    /// Human-readable tool version, absent when the document makes no claim.
    ///
    /// Progress rows read this field and render nothing when it is `None`.
    pub version: Option<String>,
    /// Whether the tool is impure. Impurity records provenance and forces a
    /// fresh instance per call; retries are bounded by `max_retries`.
    pub is_impure: bool,
    /// Maximum concurrent calls allowed for this tool.
    ///
    /// `None` means unlimited.
    pub max_concurrent_calls: Option<usize>,
    /// Maximum retry count after the initial failed call.
    pub max_retries: usize,
    /// Declared input contract keyed by input name.
    pub inputs: BTreeMap<String, ToolInputSpec>,
    /// Per-tool default input values contributed by merged tool config.
    pub default_inputs: BTreeMap<String, crate::config::InputBinding>,
    /// The command to execute split into parts (exe + args).
    /// Empty for builtin-only tools.
    pub command_parts: Vec<String>,
    /// Expected success exit codes for executable tools.
    pub success_codes: Vec<i32>,
    /// Execution environment variables for executable tools.
    ///
    /// Builtin tools always carry an empty map here.
    pub execution_env_vars: BTreeMap<String, String>,
    /// Non-empty `env_vars` the document fixed for this tool: name to value.
    ///
    /// Only a non-empty declaration enters this map: an empty value means the
    /// name is inherited (platform or host), which reaches
    /// `execution_env_vars` but is never keyed. Key derivation reads this map
    /// while template resolution reads `execution_env_vars`, so a literal edit
    /// moves the key and the host's value cannot.
    pub literal_env_vars: BTreeMap<String, String>,
    /// Declared output capture specs keyed by output name.
    pub outputs: BTreeMap<String, OutputCaptureSpec>,
    /// Per-tool content-map entries to materialize into the execution sandbox.
    pub tool_content_map: BTreeMap<String, String>,
    /// Directory the document says the tool payload lives in, or empty when it
    /// names none.
    ///
    /// `in_place` and `hard_link` read the payload from here; `copy` needs no
    /// root because it writes the content map into the sandbox instead.
    pub payload_root: String,
    /// How a step obtains the payload this tool declares.
    ///
    /// The strategy is the document's decision, carried through unchanged, so a
    /// step stages exactly what its tool declared rather than what the executor
    /// would have guessed.
    pub payload_staging: PayloadStaging,
    /// The versioned builtin identifier (e.g. `"echo@v1"`) for builtin tools,
    /// or `None` for executable tools.
    pub builtin_id: Option<String>,
}

/// The runtime view of the merged conductor documents.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct UnifiedNickelDocument {
    /// Unified tool catalog keyed by immutable tool name.
    pub tools: BTreeMap<String, UnifiedToolSpec>,
    /// Unified workflow catalog keyed by workflow name.
    pub workflows: BTreeMap<String, WorkflowSpec>,
    /// Every tool-content hash referenced anywhere in the merged config.
    pub tool_content_hashes: BTreeSet<Hash>,
    /// External data save policies keyed by CAS hash.
    pub external_data_policies: BTreeMap<Hash, crate::state::OutputSaveMode>,
    /// Conductor-level runtime configuration.
    pub runtime: crate::config::ConductorRuntimeConfig,
}

/// One step execution request sent from the coordinator to a worker actor.
#[derive(Debug, Clone)]
pub(crate) struct StepExecutionRequest {
    /// Unified configuration snapshot shared across one workflow run.
    pub unified: Arc<UnifiedNickelDocument>,
    /// Workflow this step belongs to, as the run was asked to execute it.
    ///
    /// Settled onto the instance's step refs so an invalidation can name one
    /// workflow's step without reaching a same-named step of another; a step id
    /// is unique only inside its workflow.
    pub workflow_id: String,
    /// Step definition to execute.
    pub step: WorkflowStepSpec,
    /// Impure timestamp captured before the level starts, when required.
    pub impure_timestamp: Option<Timestamp>,
    /// State snapshot used for cache-key and rematerialization checks.
    ///
    /// Dependency-scoped: the run-entry state plus exactly the tool-call
    /// instances (and aux records) this step's transitive dependencies
    /// contributed during this run. Instances from unrelated or in-flight
    /// steps are never visible, so a cache probe depends only on the step's
    /// own dependency closure — not on dispatch timing.
    pub state_snapshot: Arc<ConductorState>,
    /// Directory that directly contains the outermost conductor configuration
    /// file used for this run. Absolute whenever `std::path::absolute` resolves
    /// it; an empty root is handed on empty.
    ///
    /// Builtins resolve relative path values against this directory.
    pub outermost_config_dir: PathBuf,
    /// Root path for per-step temporary directories.
    pub conductor_tmp_dir: PathBuf,
    /// Facade's runtime gate, leased by sandbox and content creators.
    pub(crate) runtime_gate: Arc<DirGate>,
    /// Builtin runners the host supplies for this run, shared by every step.
    ///
    /// The coordinator hands each request the run's one registry, so the
    /// run-start check and a step's dispatch cannot disagree about what the
    /// host registered. Empty for a run that supplies none.
    pub host_builtins: Arc<crate::tools::HostBuiltins>,
    /// Output hashes already produced by this step's transitive dependencies
    /// in this run.
    ///
    /// Dependency-scoped at dispatch: an entry is present iff the producing
    /// step is a transitive `depends_on` ancestor of this step, so
    /// `$step_output.<id>.<name>` resolution succeeds for ancestors and
    /// deterministically fails for unrelated steps regardless of what
    /// settled earlier in the run.
    pub step_outputs: Arc<StepOutputs>,
    /// Output names a probe hit must find recorded: the names this step's
    /// dependents reference plus the names the step declares for itself.
    ///
    /// Each name is required under the spec the step's *producible* set gives it
    /// — the merged tool-plus-step declarations plus the implicit streams every
    /// execution records. A name recorded another way, or recorded without a spec
    /// by the v2 migration, is a miss. A name outside the producible set is
    /// dropped before the probe rather than required, since no instance of this
    /// work holds it. Outputs nothing binds and the step does not declare never
    /// force a rerun.
    pub required_output_names: BTreeSet<String>,
    /// Run-scoped explicit invalidation: skip the per-step instance-cache
    /// probe so every step executes fresh.
    ///
    /// Instances are never invalidated by the passage of time (an impure
    /// step's recorded `executed_at` is provenance); changed key material or
    /// this flag re-executes a step. Set from
    /// [`crate::RunWorkflowOptions::force_rerun`].
    pub force_rerun: bool,
    /// Digest mode resolved at boot and shared by every step of the run, so
    /// workers derive the same keyed or non-keyed keys the facade recorded.
    pub instance_key_mode: ResolvedSecretMode,
}

/// Result of one worker step execution.
#[derive(Debug)]
pub(crate) struct StepExecutionBundle {
    /// Final tool call instance snapshot to merge into orchestration state,
    /// including the capture spec recorded beside every fresh output.
    ///
    /// On a cache hit this is the stored instance the probe returned, which
    /// produced nothing during this run: the settlement may record the reusing
    /// step, but it must not present the recorded outputs as its own.
    pub instance: ToolCallInstance,
    /// Key the bundle's instance is filed under.
    ///
    /// Carried beside the record because the record no longer carries it: the
    /// map key is the identity, and a consumer that needs the key to name a
    /// sandbox or to file the settlement has to be handed it rather than read a
    /// second copy off the record.
    ///
    /// The key is versioned: v7/v8 are migration-only, while v9 adds keyed or
    /// non-keyed digest modes over output-spec and staged-input terms.
    /// Derivation is selected by key version, not inferred from outputs. A
    /// keyed key is never a CAS content hash.
    pub instance_key: DerivedHash,
    /// Previous key this instance was filed under before a migration re-key.
    ///
    /// When a hit migrates to a new key, settlement must remove the old entry
    /// from `tool_call_instances`, store the instance under `instance_key`, and
    /// move `step_instances` to `instance_key` in the same write.
    pub rekeyed_from: Option<DerivedHash>,
    /// Instance mutations produced by lookup maintenance that are not the
    /// settled instance itself (for example, `attempted_key_version_nk = LATEST`
    /// recorded on a different-content miss's mapped instance). Settlement
    /// upserts each entry after storing the settled instance.
    pub lookup_side_effects: BTreeMap<DerivedHash, ToolCallInstance>,
    /// A lookup-maintenance re-key that must be preserved when the lookup hit
    /// cannot be reused and the step falls back to execution (for example, a
    /// migrated hit rejected solely for missing blobs).
    ///
    /// Settlement removes `old_key`, expects the migrated instance at `new_key`
    /// in [`Self::lookup_side_effects`], and moves `step_instances` to
    /// `new_key` if necessary so the map never names a key that is not stored.
    /// The settled step result's pointer may supersede this move in the same
    /// settlement.
    pub maintenance_rekey: Option<(DerivedHash, DerivedHash)>,
    /// Whether this result came from a cache hit (vs. fresh execution).
    pub cache_hit: bool,
    /// The names this execution declared it could produce, each under the spec
    /// this run gives it.
    ///
    /// The merged tool-plus-step declarations plus the implicit stream
    /// captures — the same set the probe filters its requirement through. It is
    /// what lets settlement tell "produced nothing" (`file:` captures record
    /// nothing on a zero match) apart from "recorded by another step" (a name
    /// this execution never declared), so a stored entry that outlived its
    /// artifact is dropped instead of being served to a dependent.
    ///
    /// Empty on a cache hit, which is a faithful report rather than a guard: a
    /// hit produced nothing, so it declares nothing to drop and nothing to
    /// claim. What enforces that is the settlement's `cache_hit` branch, which
    /// keeps the stored outputs whole and never calls the union, so a hit cannot
    /// present a sibling's record as its own even if this map were non-empty.
    pub producible_outputs: BTreeMap<String, OutputCaptureSpec>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds a tools catalog holding one MANAGED tool spec: the map key and
    /// `spec.name` both carry the prefixed conductor tool id
    /// (`mediapm.tools.{name}@{hash}`, T7), never a bare logical id.
    fn managed_tools_map() -> BTreeMap<String, UnifiedToolSpec> {
        BTreeMap::from([(
            "mediapm.tools.yt-dlp@somehash".to_string(),
            UnifiedToolSpec {
                name: "mediapm.tools.yt-dlp@somehash".to_string(),
                version: None,
                is_impure: false,
                max_concurrent_calls: None,
                max_retries: 0,
                inputs: BTreeMap::new(),
                default_inputs: BTreeMap::new(),
                command_parts: Vec::new(),
                success_codes: Vec::new(),
                execution_env_vars: BTreeMap::new(),
                literal_env_vars: BTreeMap::new(),
                outputs: BTreeMap::new(),
                tool_content_map: BTreeMap::new(),
                payload_root: String::new(),
                payload_staging: PayloadStaging::Copy,
                builtin_id: None,
            },
        )])
    }

    /// `find_tool_by_name` recognizes ONLY PREFIXED MANAGED NAMES (fact 28(5),
    /// Q-D): managed specs carry the prefixed conductor tool id as their name,
    /// so a `mediapm.tools.*`-prefixed query matches the managed spec while a
    /// BARE logical id and the versioned-key form both return `None`. Bare
    /// `step.tool` references resolve via map-key lookup, never this lookup.
    #[test]
    fn find_tool_by_name_recognizes_only_prefixed_managed_names() {
        let tools = managed_tools_map();
        assert!(find_tool_by_name(&tools, "echo").is_none());
        assert!(find_tool_by_name(&tools, "echo@v1").is_none());
        assert_eq!(
            find_tool_by_name(&tools, "mediapm.tools.yt-dlp@somehash")
                .map(|spec| spec.name.as_str()),
            Some("mediapm.tools.yt-dlp@somehash")
        );
    }

    #[test]
    fn find_tool_by_name_prefers_active_content_map_over_pruned_stale() {
        let base = || UnifiedToolSpec {
            name: "ffmpeg".to_string(),
            version: None,
            is_impure: false,
            max_concurrent_calls: None,
            max_retries: 0,
            inputs: BTreeMap::new(),
            default_inputs: BTreeMap::new(),
            command_parts: Vec::new(),
            success_codes: vec![0],
            execution_env_vars: BTreeMap::new(),
            literal_env_vars: BTreeMap::new(),
            outputs: BTreeMap::new(),
            tool_content_map: BTreeMap::new(),
            payload_root: String::new(),
            payload_staging: PayloadStaging::Copy,
            builtin_id: None,
        };
        let stale = {
            let mut spec = base();
            spec.command_parts = vec!["./legacy/ffmpeg/tool.bin".to_string()];
            spec
        };
        let active = {
            let mut spec = base();
            spec.command_parts = vec!["./bin/ffmpeg".to_string()];
            spec.tool_content_map =
                BTreeMap::from([("bin/ffmpeg".to_string(), "blake3:abc".to_string())]);
            spec
        };
        let tools = BTreeMap::from([
            ("ffmpeg@stale".to_string(), stale),
            ("ffmpeg@fresh".to_string(), active),
        ]);
        let (key, resolved) =
            find_tool_entry_by_name(&tools, "ffmpeg").expect("active ffmpeg spec");
        assert_eq!(key, "ffmpeg@fresh");
        assert!(!resolved.tool_content_map.is_empty());
        assert_eq!(resolved.command_parts[0], "./bin/ffmpeg");
    }
}

//! Presence-preserving merge of multiple configuration documents.
//!
//! Merging operates on the raw latest-schema wire envelope
//! ([`super::v_latest::NickelEnvelopeLatest`]) so that explicit values never
//! lose to implicit serde defaults: this module must live inside `versions/`
//! because its input type is a versioned boundary type that no caller outside
//! `versions/` may name. [`super::merge_document_sources`] is the sole
//! unversioned entry point; it loads and merges in one step so callers never
//! construct a [`SourceDocument`] themselves.
//!
//! Human-readable fields (`external_data` descriptions, workflow
//! `display_name`/`description`) are never merged or compared across
//! documents.
//!
//! The `instance_key_secret` policy merges restrictively: each boolean is the
//! logical AND of the stated values, with an absent field meaning the default
//! `true`. An explicit `false` in any document therefore wins, while an
//! explicit `true` is indistinguishable from the default and never conflicts.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - This file is envelope-shaped by necessity, not by convenience: merging
//!   runs on the presence-preserving wire envelope, so it lives inside
//!   `versions/` where that type is nameable. No unversioned struct is
//!   declared here.
//! - `super::merge_document_sources` is the only way in from outside
//!   `versions/`; a caller outside must never reach `SourceDocument`,
//!   `MergeState`, or `merge_documents` directly.
//! - Do not re-export anything from this file. A re-export would move a
//!   versioned symbol back out of the boundary these entry points protect.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::config::NickelDocument;
use crate::config::source::ConfigSource;
use crate::error::ConductorError;

use super::v_latest::{
    ConductorRuntimeConfigLatest, InstanceKeySecretConfigLatest, NICKEL_VERSION_LATEST,
    NickelEnvelopeLatest, SaveModeLatest, StepOutputPolicyLatest, ToolSpecLatest,
    WorkflowSpecLatest,
};

/// A step-output policy compared by its resolved value.
///
/// Two documents can state one effective policy in different wire shapes
/// (`{ save }` versus `{ save, retention_seconds = 604800 }`), so the merge
/// compares this wrapper instead of the wire form.
#[derive(Clone)]
struct ResolvedStepOutput(StepOutputPolicyLatest);

impl PartialEq for ResolvedStepOutput {
    fn eq(&self, other: &Self) -> bool {
        let left = self.0.clone().resolve();
        let right = other.0.clone().resolve();
        left.enabled.value() == right.enabled.value()
            && left.retention_seconds.value() == right.retention_seconds.value()
    }
}

/// Reads and evaluates one `.ncl` file into a presence-preserving source
/// document.
///
/// The envelope keeps boundary defaults UNAPPLIED so a later merge can tell an
/// explicitly written field from an implicitly defaulted one. The document is
/// migrated to the current schema version here, so every source a merge sees
/// carries the same version and a document written against an older contract
/// compares by its migrated value rather than by its original shape.
///
/// # Errors
///
/// Returns [`ConductorError::Io`] when the file cannot be read, and
/// [`ConductorError::Serialization`] when the bytes are not UTF-8 or the
/// Nickel evaluation/migration pipeline fails.
pub(super) fn load_source(source: &ConfigSource) -> Result<SourceDocument, ConductorError> {
    let path = source.path();
    let bytes = std::fs::read(path).map_err(|error| ConductorError::Io {
        operation: "reading config document".to_string(),
        path: path.to_path_buf(),
        source: error,
    })?;
    let (source_version, envelope) = super::decode_document_envelope(&bytes)?;
    Ok(SourceDocument { source: source.clone(), envelope, source_version })
}

/// Copies human-readable fields from the old wire envelope onto the outgoing
/// document for entries that already exist there; fresh entries keep `None`.
///
/// Only fills fields that are currently `None` — an explicit value in the
/// outgoing document always wins (explicit beats implicit).
///
/// Mutable access is taken only when a matching entry is actually updated, so
/// an untouched default `external_data`/`workflows` container keeps its origin.
pub(super) fn preserve_readable_fields(outgoing: &mut NickelDocument, old: &NickelEnvelopeLatest) {
    if let Some(old_external_data) = old.external_data.as_stated() {
        for (hash, old_entry) in old_external_data {
            let Some(old_desc) = old_entry.description.as_stated().cloned() else {
                continue;
            };
            let needs_copy = outgoing
                .external_data
                .value()
                .get(hash)
                .is_some_and(|entry| entry.description.value().is_none());
            if needs_copy && let Some(entry) = outgoing.external_data.value_mut().get_mut(hash) {
                entry.description = mediapm_utils::Value::Resolved::Explicit(Some(old_desc));
            }
        }
    }
    if let Some(old_workflows) = old.workflows.as_stated() {
        for old_workflow in old_workflows {
            let has_old_name = old_workflow.display_name.as_stated().is_some();
            let has_old_desc = old_workflow.description.as_stated().is_some();
            if !has_old_name && !has_old_desc {
                continue;
            }
            let update = {
                let outgoing_workflows = outgoing.workflows.value();
                let Some(idx) = outgoing_workflows
                    .iter()
                    .position(|workflow| workflow.name == old_workflow.name)
                else {
                    continue;
                };
                let workflow = &outgoing_workflows[idx];
                let set_name = workflow.display_name.value().is_none() && has_old_name;
                let set_desc = workflow.description.value().is_none() && has_old_desc;
                (set_name || set_desc).then_some((idx, set_name, set_desc))
            };
            let Some((idx, set_name, set_desc)) = update else {
                continue;
            };
            let workflow = &mut outgoing.workflows.value_mut()[idx];
            if set_name && let Some(old_name) = old_workflow.display_name.as_stated().cloned() {
                workflow.display_name = mediapm_utils::Value::Resolved::Explicit(Some(old_name));
            }
            if set_desc && let Some(old_desc) = old_workflow.description.as_stated().cloned() {
                workflow.description = mediapm_utils::Value::Resolved::Explicit(Some(old_desc));
            }
        }
    }
}

/// A wire envelope paired with the source it was loaded from.
///
/// Used during configuration loading to track which file each document
/// originated from and what priority it carries — critical for error
/// reporting on merge conflicts and for deciding which declaration wins.
/// The envelope is the presence-preserving wire form (boundary defaults NOT
/// yet applied) so merging can distinguish explicit from implicit values.
#[derive(Debug, Clone)]
pub(super) struct SourceDocument {
    /// The ranked source this document was loaded from.
    pub source: ConfigSource,
    /// The parsed latest-schema wire envelope.
    pub envelope: NickelEnvelopeLatest,
    /// Schema version the source document was written in.
    ///
    /// Kept so the v6->v7 Rust-side migration can run after merging, when a
    /// tool declaration and a step binding from different documents are
    /// visible together.
    pub source_version: u32,
}

impl SourceDocument {
    /// Path of the source document.
    fn path(&self) -> &Path {
        self.source.path()
    }

    /// Priority rank; a lower number is a higher priority.
    fn rank(&self) -> u32 {
        self.source.rank()
    }
}

/// A conflict between two source documents during merge.
#[derive(Debug, Clone)]
pub(super) enum MergeConflict {
    /// Two documents of equal rank declare the same tool name with different
    /// specs.
    DuplicateTool { name: String, first_path: PathBuf, second_path: PathBuf },
    /// Two documents of equal rank declare the same workflow name with
    /// CONFLICTING definitions. Identical re-declarations (ignoring the
    /// human-readable `display_name`/`description`) merge cleanly instead.
    DuplicateWorkflow { name: String, first_path: PathBuf, second_path: PathBuf },
    /// Two documents of equal rank explicitly set different `save` policies
    /// for the same external-data hash.
    ConflictingExternalDataSave {
        hash: mediapm_cas::Hash,
        first_path: PathBuf,
        second_path: PathBuf,
    },
    /// Two documents of equal rank explicitly set the same runtime field to
    /// conflicting values.
    ConflictingRuntime { field: &'static str, first_path: PathBuf, second_path: PathBuf },
}

/// One declaration folded under the weak total order.
///
/// The rank decides: a lower rank replaces the stored declaration, a higher
/// rank is ignored, and an equal rank with a different value is a conflict.
struct Ranked<T> {
    rank: u32,
    path: PathBuf,
    value: T,
}

impl<T: PartialEq> Ranked<T> {
    /// Folds one declaration into this slot.
    ///
    /// Returns the two paths when an equal rank states a different value;
    /// `conflicts` details are the caller's to name.
    fn fold(&mut self, rank: u32, path: &Path, value: T) -> Option<(PathBuf, PathBuf)> {
        match rank.cmp(&self.rank) {
            Ordering::Less => {
                self.rank = rank;
                self.path = path.to_path_buf();
                self.value = value;
                None
            }
            Ordering::Greater => None,
            Ordering::Equal if self.value == value => None,
            Ordering::Equal => Some((self.path.clone(), path.to_path_buf())),
        }
    }
}

/// Folds one optional runtime field under the weak total order.
fn fold_runtime<T: PartialEq>(
    slot: &mut Option<Ranked<T>>,
    field: &'static str,
    rank: u32,
    path: &Path,
    value: T,
    conflicts: &mut Vec<MergeConflict>,
) {
    match slot {
        Some(existing) => {
            if let Some((first_path, second_path)) = existing.fold(rank, path, value) {
                conflicts.push(MergeConflict::ConflictingRuntime {
                    field,
                    first_path,
                    second_path,
                });
            }
        }
        None => *slot = Some(Ranked { rank, path: path.to_path_buf(), value }),
    }
}

/// Returns the value of one optional runtime slot, if any source stated it.
fn runtime_value<T>(slot: Option<Ranked<T>>) -> Option<T> {
    slot.map(|ranked| ranked.value)
}

fn raw_from_slot<T>(slot: Option<Ranked<T>>) -> mediapm_utils::Value::Raw<T> {
    runtime_value(slot)
        .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated)
}

/// Merges multiple source documents into one unified document.
///
/// Sources merge under a weak total order: **a lower rank number is a higher
/// priority**. Generated documents use rank 1 and user documents rank 0, so a
/// user declaration beats a generated one, and any other rank orders the same
/// way. The merge is symmetric and order-independent:
///
/// - **Tools** — keyed by name. A declaration from a lower rank replaces one
///   from a higher rank; identical declarations at the same rank merge
///   cleanly; two different declarations at the same rank error
///   ([`MergeConflict::DuplicateTool`]).
/// - **Workflows** — keyed by name, with the same rank rule. Definitions are
///   compared ignoring the human-readable `display_name`/`description`, which
///   are never compared or merged: a conflicting duplicate errors
///   ([`MergeConflict::DuplicateWorkflow`]).
/// - **External data** — unioned by CAS hash. The `save` policy follows the
///   rank rule: a lower rank wins, an equal rank stating identical explicit
///   values merges, and an equal rank stating two different explicit values
///   errors ([`MergeConflict::ConflictingExternalDataSave`]). An absent `save`
///   is implicit `Saved` and never beats an explicit value, whatever its rank;
///   two absent values stay absent and the boundary default applies at the
///   end. Descriptions are never merged and always stay `None` in the merged
///   result.
/// - **Runtime** — per-field, with the same rank rule: a lower rank wins, an
///   equal rank with different values errors
///   ([`MergeConflict::ConflictingRuntime`]), and a higher rank's differing
///   value is ignored. `step_outputs` policies compare resolved, so `{ enabled }`
///   and `{ save, retention_seconds = <default> }` agree. The
///   `instance_key_secret` booleans combine by logical AND instead, so any
///   document's `false` restricts the policy and `true` never conflicts with
///   the default.
///
/// Every source arrives migrated to the current schema version, so the
/// version marker never participates in priority or conflict: two documents
/// written against different contracts that state the same effective value
/// merge cleanly.
///
/// Boundary defaults (`save_mode = Saved`, `payload_staging = in_place`) are
/// applied once at the end, so the returned document is definite for all
/// merge-relevant fields.
///
/// # Errors
///
/// Returns `ConductorError::Workflow` containing all merge conflicts found. A
/// `builtin` spec's id is carried through unjudged: a host program names ids
/// this build cannot know, so a run answers which ids it can dispatch when it
/// starts, against this build's builtins plus the host's runners.
pub(super) fn merge_documents(docs: &[SourceDocument]) -> Result<NickelDocument, ConductorError> {
    let mut state = MergeState::new();
    for source in docs {
        state.merge_source(source);
    }
    // A v6 document may declare a tool's input kind while another v6 document
    // binds it, so the kind-driven migration runs once on the merged envelope.
    if docs.iter().any(|source| source.source_version == 6) {
        super::apply_v6_to_v7_migration_pass(&mut state.merged)?;
    }
    state.finish()
}

/// Accumulated state while folding [`SourceDocument`]s under their ranks.
struct MergeState {
    /// Merged presence-preserving envelope (defaults applied at the end).
    merged: NickelEnvelopeLatest,
    /// Winning declaration per tool name.
    tool_sources: BTreeMap<String, Ranked<ToolSpecLatest>>,
    /// Winning declaration per workflow name, as an index into `merged.workflows`.
    workflow_sources: BTreeMap<String, Ranked<usize>>,
    /// Winning declaration per external-data hash.
    external_data_sources:
        BTreeMap<mediapm_cas::Hash, Ranked<mediapm_utils::Value::Raw<SaveModeLatest>>>,

    /// Winning declaration of the platform env-var map.
    runtime_platform: Option<Ranked<super::v_latest::PlatformInheritedEnvVarsLatest>>,
    /// Winning declaration of the provisioned-tool payload staging default.
    runtime_provisioned_tool_payload_staging: Option<Ranked<super::v_latest::PayloadStagingLatest>>,
    /// Winning declaration of provisioned-tool TTL.
    runtime_provisioned_tool_ttl: Option<Ranked<u64>>,
    /// Winning declaration of the step-output policy, compared resolved.
    runtime_step_output: Option<Ranked<ResolvedStepOutput>>,
    /// Winning declaration of instance-key secret policy.
    runtime_instance_key_secret: Option<Ranked<InstanceKeySecretConfigLatest>>,
    /// Winning declaration of instance TTL.
    runtime_instance_ttl: Option<Ranked<u64>>,
    /// Winning declaration of conductor maintenance interval.
    runtime_conductor_maintenance_interval: Option<Ranked<u64>>,
    /// Winning declaration of CAS maintenance interval.
    runtime_cas_maintenance_interval: Option<Ranked<u64>>,
    /// Winning declaration of reconstructed-cache TTL.
    runtime_cas_reconstructed_cache_ttl: Option<Ranked<u64>>,
    /// Winning declaration of verify-on-read policy.
    runtime_verify_on_read: Option<Ranked<crate::config::VerifyOnReadConfig>>,

    runtime_path_cas_store_dir: Option<Ranked<String>>,
    runtime_path_conductor_cache_dir: Option<Ranked<String>>,
    runtime_path_conductor_config_file: Option<Ranked<String>>,
    runtime_path_conductor_dir: Option<Ranked<String>>,
    runtime_path_conductor_env_example_file: Option<Ranked<String>>,
    runtime_path_conductor_env_file: Option<Ranked<String>>,
    runtime_path_conductor_gitignore_file: Option<Ranked<String>>,
    runtime_path_conductor_provisioned_tools_dir: Option<Ranked<String>>,
    runtime_path_conductor_schemas_dir: Option<Ranked<String>>,
    runtime_path_conductor_state_config_file: Option<Ranked<String>>,
    runtime_path_conductor_step_outputs_dir: Option<Ranked<String>>,

    /// Conflicts accumulated while merging.
    conflicts: Vec<MergeConflict>,
}

impl MergeState {
    fn new() -> Self {
        Self {
            merged: NickelEnvelopeLatest {
                version: NICKEL_VERSION_LATEST,
                tools: mediapm_utils::Value::Raw::Missing,
                workflows: mediapm_utils::Value::Raw::Missing,
                external_data: mediapm_utils::Value::Raw::Missing,
                runtime: mediapm_utils::Value::Raw::Missing,
            },
            tool_sources: BTreeMap::new(),
            workflow_sources: BTreeMap::new(),
            external_data_sources: BTreeMap::new(),

            runtime_platform: None,
            runtime_provisioned_tool_payload_staging: None,
            runtime_provisioned_tool_ttl: None,
            runtime_step_output: None,
            runtime_instance_key_secret: None,
            runtime_instance_ttl: None,
            runtime_conductor_maintenance_interval: None,
            runtime_cas_maintenance_interval: None,
            runtime_cas_reconstructed_cache_ttl: None,
            runtime_verify_on_read: None,

            runtime_path_cas_store_dir: None,
            runtime_path_conductor_cache_dir: None,
            runtime_path_conductor_config_file: None,
            runtime_path_conductor_dir: None,
            runtime_path_conductor_env_example_file: None,
            runtime_path_conductor_env_file: None,
            runtime_path_conductor_gitignore_file: None,
            runtime_path_conductor_provisioned_tools_dir: None,
            runtime_path_conductor_schemas_dir: None,
            runtime_path_conductor_state_config_file: None,
            runtime_path_conductor_step_outputs_dir: None,

            conflicts: Vec::new(),
        }
    }

    /// Folds one source document into the accumulated merge state.
    fn merge_source(&mut self, source: &SourceDocument) {
        self.merge_tools(source);
        self.merge_workflows(source);
        self.merge_external_data(source);
        self.merge_runtime(source);
    }

    fn merge_tools(&mut self, source: &SourceDocument) {
        let Some(tools) = source.envelope.tools.as_stated() else {
            return;
        };
        if self.merged.tools.is_missing() {
            self.merged.tools = mediapm_utils::Value::Raw::Stated(BTreeMap::new());
        }
        for (tool_name, tool_spec) in tools {
            if let Some(existing) = self.tool_sources.get_mut(tool_name) {
                if let Some((first_path, second_path)) =
                    existing.fold(source.rank(), source.path(), tool_spec.clone())
                {
                    self.conflicts.push(MergeConflict::DuplicateTool {
                        name: tool_name.clone(),
                        first_path,
                        second_path,
                    });
                } else {
                    // Either a lower rank replaced it or a higher rank was
                    // ignored; the map always carries the winning value.
                    self.merged
                        .tools
                        .as_stated_mut()
                        .expect("tools initialized")
                        .insert(tool_name.clone(), existing.value.clone());
                }
            } else {
                self.tool_sources.insert(
                    tool_name.clone(),
                    Ranked {
                        rank: source.rank(),
                        path: source.path().to_path_buf(),
                        value: tool_spec.clone(),
                    },
                );
                self.merged
                    .tools
                    .as_stated_mut()
                    .expect("tools initialized")
                    .insert(tool_name.clone(), tool_spec.clone());
            }
        }
    }

    fn merge_workflows(&mut self, source: &SourceDocument) {
        let Some(workflows) = source.envelope.workflows.as_stated() else {
            return;
        };
        if self.merged.workflows.is_missing() {
            self.merged.workflows = mediapm_utils::Value::Raw::Stated(Vec::new());
        }
        for workflow in workflows {
            if let Some(existing) = self.workflow_sources.get_mut(&workflow.name) {
                let previous = &self.merged.workflows.as_stated().expect("workflows initialized")
                    [existing.value];
                if existing.rank == source.rank() && workflow_conflicts(previous, workflow) {
                    self.conflicts.push(MergeConflict::DuplicateWorkflow {
                        name: workflow.name.clone(),
                        first_path: existing.path.clone(),
                        second_path: source.path().to_path_buf(),
                    });
                } else if source.rank() < existing.rank {
                    // Lower rank replaces the definition; human-readable
                    // fields are never merged, so the replacement carries
                    // none either.
                    let mut replacement = workflow.clone();
                    replacement.display_name = mediapm_utils::Value::Raw::Missing;
                    replacement.description = mediapm_utils::Value::Raw::Missing;
                    self.merged.workflows.as_stated_mut().expect("workflows initialized")
                        [existing.value] = replacement;
                    existing.rank = source.rank();
                    existing.path = source.path().to_path_buf();
                }
            } else {
                let index = self.merged.workflows.as_stated().expect("workflows initialized").len();
                // Human-readable fields are never merged: the merged
                // definition carries none (rule 1).
                let mut merged_workflow = workflow.clone();
                merged_workflow.display_name = mediapm_utils::Value::Raw::Missing;
                merged_workflow.description = mediapm_utils::Value::Raw::Missing;
                self.merged
                    .workflows
                    .as_stated_mut()
                    .expect("workflows initialized")
                    .push(merged_workflow);
                self.workflow_sources.insert(
                    workflow.name.clone(),
                    Ranked { rank: source.rank(), path: source.path().to_path_buf(), value: index },
                );
            }
        }
    }

    fn merge_external_data(&mut self, source: &SourceDocument) {
        // Union by hash; the save policy follows the rank rule, so an equal
        // rank that states two different explicit values is a conflict rather
        // than a silent union. Descriptions never merge.
        let Some(external_data) = source.envelope.external_data.as_stated() else {
            return;
        };
        if self.merged.external_data.is_missing() {
            self.merged.external_data = mediapm_utils::Value::Raw::Stated(BTreeMap::new());
        }
        for (hash, entry) in external_data {
            if let Some(existing) = self.external_data_sources.get_mut(hash) {
                if let Some(new_save) = entry.save_mode.as_stated().copied() {
                    if let Some(current) = existing.value.as_stated().copied() {
                        match source.rank().cmp(&existing.rank) {
                            Ordering::Less => {
                                existing.value = mediapm_utils::Value::Raw::Stated(new_save);
                                existing.rank = source.rank();
                                existing.path = source.path().to_path_buf();
                            }
                            Ordering::Equal if current != new_save => {
                                self.conflicts.push(MergeConflict::ConflictingExternalDataSave {
                                    hash: *hash,
                                    first_path: existing.path.clone(),
                                    second_path: source.path().to_path_buf(),
                                });
                            }
                            // Identical explicit values agree; a higher rank
                            // is ignored.
                            Ordering::Equal | Ordering::Greater => {}
                        }
                    } else {
                        // An explicit value always beats an implicit one,
                        // whatever the ranks: the implicit document stated
                        // nothing to prefer.
                        existing.value = mediapm_utils::Value::Raw::Stated(new_save);
                        existing.rank = source.rank();
                        existing.path = source.path().to_path_buf();
                    }
                }
                if let Some(merged_entry) = self
                    .merged
                    .external_data
                    .as_stated_mut()
                    .expect("external_data initialized")
                    .get_mut(hash)
                {
                    merged_entry.save_mode = existing.value;
                }
            } else {
                let mut merged_entry = entry.clone();
                merged_entry.description = mediapm_utils::Value::Raw::Missing;
                self.merged
                    .external_data
                    .as_stated_mut()
                    .expect("external_data initialized")
                    .insert(*hash, merged_entry);
                self.external_data_sources.insert(
                    *hash,
                    Ranked {
                        rank: source.rank(),
                        path: source.path().to_path_buf(),
                        value: entry.save_mode,
                    },
                );
            }
        }
    }

    fn merge_runtime(&mut self, source: &SourceDocument) {
        if source.envelope.runtime.is_missing() {
            return;
        }
        if self.merged.runtime.is_missing() {
            self.merged.runtime =
                mediapm_utils::Value::Raw::Stated(ConductorRuntimeConfigLatest::default());
        }
        self.merge_runtime_conductor(source);
        self.merge_runtime_cas(source);
        self.merge_runtime_path_fields(source);
    }

    fn merge_runtime_conductor(&mut self, source: &SourceDocument) {
        let rank = source.rank();
        let path = source.path();
        let rt = source.envelope.runtime.as_stated().expect("runtime presence checked");
        if let Some(platform_env) =
            rt.conductor.environment.platform_inherited_env_vars.as_stated().cloned()
        {
            fold_runtime(
                &mut self.runtime_platform,
                "conductor.environment.platform_inherited_env_vars",
                rank,
                path,
                platform_env.clone(),
                &mut self.conflicts,
            );
        }
        if let Some(value) =
            rt.conductor.provisioned_tools.payload_staging_strategy.as_stated().copied()
        {
            fold_runtime(
                &mut self.runtime_provisioned_tool_payload_staging,
                "conductor.provisioned_tools.payload_staging_strategy",
                rank,
                path,
                value,
                &mut self.conflicts,
            );
        }
        if let Some(value) = rt.conductor.provisioned_tools.ttl_seconds.as_stated().copied() {
            fold_runtime(
                &mut self.runtime_provisioned_tool_ttl,
                "conductor.provisioned_tools.ttl_seconds",
                rank,
                path,
                value,
                &mut self.conflicts,
            );
        }
        if let Some(value) = rt.conductor.instance_ttl_seconds.as_stated().copied() {
            fold_runtime(
                &mut self.runtime_instance_ttl,
                "conductor.instance_ttl_seconds",
                rank,
                path,
                value,
                &mut self.conflicts,
            );
        }
        if let Some(value) = rt.conductor.maintenance_interval_seconds.as_stated().copied() {
            fold_runtime(
                &mut self.runtime_conductor_maintenance_interval,
                "conductor.maintenance_interval_seconds",
                rank,
                path,
                value,
                &mut self.conflicts,
            );
        }
        if let Some(value) = rt.conductor.step_outputs.as_stated().cloned() {
            fold_runtime(
                &mut self.runtime_step_output,
                "conductor.step_outputs",
                rank,
                path,
                ResolvedStepOutput(value),
                &mut self.conflicts,
            );
        }
        if let Some(stated) = rt.conductor.instance_key_secret.as_stated().copied() {
            let current = self
                .runtime_instance_key_secret
                .as_ref()
                .map_or_else(InstanceKeySecretConfigLatest::default, |r| r.value);
            let current = current.resolve();
            let stated = stated.resolve();
            let merged_secret = InstanceKeySecretConfigLatest {
                use_secret: mediapm_utils::Value::Raw::Stated(
                    *current.use_secret.value() && *stated.use_secret.value(),
                ),
                require_generated_format: mediapm_utils::Value::Raw::Stated(
                    *current.require_generated_format.value()
                        && *stated.require_generated_format.value(),
                ),
            };
            self.runtime_instance_key_secret =
                Some(Ranked { rank, path: path.to_path_buf(), value: merged_secret });
        }
    }

    fn merge_runtime_cas(&mut self, source: &SourceDocument) {
        let rank = source.rank();
        let path = source.path();
        let rt = source.envelope.runtime.as_stated().expect("runtime presence checked");
        if let Some(value) = rt.cas.maintenance_interval_seconds.as_stated().copied() {
            fold_runtime(
                &mut self.runtime_cas_maintenance_interval,
                "cas.maintenance_interval_seconds",
                rank,
                path,
                value,
                &mut self.conflicts,
            );
        }
        if let Some(value) = rt.cas.reconstructed_cache_ttl_seconds.as_stated().copied() {
            fold_runtime(
                &mut self.runtime_cas_reconstructed_cache_ttl,
                "cas.reconstructed_cache_ttl_seconds",
                rank,
                path,
                value,
                &mut self.conflicts,
            );
        }
        if let Some(value) = rt.cas.verify_on_read.as_stated().copied() {
            fold_runtime(
                &mut self.runtime_verify_on_read,
                "cas.verify_on_read",
                rank,
                path,
                value,
                &mut self.conflicts,
            );
        }
    }

    #[allow(clippy::type_complexity)]
    fn merge_runtime_path_fields(&mut self, source: &SourceDocument) {
        let rank = source.rank();
        let path = source.path();
        let rt = source.envelope.runtime.as_stated().expect("runtime presence checked");
        let path_fields: Vec<(
            &str,
            &mut Option<Ranked<String>>,
            mediapm_utils::Value::Raw<String>,
        )> = vec![
            (
                "paths.cas_store_dir",
                &mut self.runtime_path_cas_store_dir,
                rt.paths.cas_store_dir.clone(),
            ),
            (
                "paths.conductor_cache_dir",
                &mut self.runtime_path_conductor_cache_dir,
                rt.paths.conductor_cache_dir.clone(),
            ),
            (
                "paths.conductor_config_file",
                &mut self.runtime_path_conductor_config_file,
                rt.paths.conductor_config_file.clone(),
            ),
            (
                "paths.conductor_dir",
                &mut self.runtime_path_conductor_dir,
                rt.paths.conductor_dir.clone(),
            ),
            (
                "paths.conductor_env_example_file",
                &mut self.runtime_path_conductor_env_example_file,
                rt.paths.conductor_env_example_file.clone(),
            ),
            (
                "paths.conductor_env_file",
                &mut self.runtime_path_conductor_env_file,
                rt.paths.conductor_env_file.clone(),
            ),
            (
                "paths.conductor_gitignore_file",
                &mut self.runtime_path_conductor_gitignore_file,
                rt.paths.conductor_gitignore_file.clone(),
            ),
            (
                "paths.conductor_provisioned_tools_dir",
                &mut self.runtime_path_conductor_provisioned_tools_dir,
                rt.paths.conductor_provisioned_tools_dir.clone(),
            ),
            (
                "paths.conductor_schemas_dir",
                &mut self.runtime_path_conductor_schemas_dir,
                rt.paths.conductor_schemas_dir.clone(),
            ),
            (
                "paths.conductor_state_config_file",
                &mut self.runtime_path_conductor_state_config_file,
                rt.paths.conductor_state_config_file.clone(),
            ),
            (
                "paths.conductor_step_outputs_dir",
                &mut self.runtime_path_conductor_step_outputs_dir,
                rt.paths.conductor_step_outputs_dir.clone(),
            ),
        ];
        for (field, slot, value) in path_fields {
            if let Some(v) = value.into_stated() {
                fold_runtime(slot, field, rank, path, v, &mut self.conflicts);
            }
        }
    }

    /// Applies boundary defaults once and returns the merged live document.
    #[allow(clippy::too_many_lines)]
    fn finish(mut self) -> Result<NickelDocument, ConductorError> {
        // Workflows are the one merged collection that is a sequence, so the
        // order sources were folded in would otherwise decide their order in
        // the result. Sorting by name makes the merged document a function of
        // the source set alone, which is what lets two load orders serialize
        // byte for byte.
        if let Some(workflows) = self.merged.workflows.as_stated_mut() {
            workflows.sort_by(|a, b| a.name.cmp(&b.name));
        }
        if !self.conflicts.is_empty() {
            let detail: Vec<String> = self
                .conflicts
                .iter()
                .map(|c| match c {
                    MergeConflict::DuplicateTool { name, first_path, second_path } => format!(
                        "tool '{name}' defined in '{}' and '{}'",
                        first_path.display(),
                        second_path.display()
                    ),
                    MergeConflict::DuplicateWorkflow { name, first_path, second_path } => format!(
                        "workflow '{name}' defined in '{}' and '{}'",
                        first_path.display(),
                        second_path.display()
                    ),
                    MergeConflict::ConflictingExternalDataSave { hash, first_path, second_path } => {
                        format!(
                            "field 'external_data.save' for '{hash}' set to conflicting values in '{}' and '{}'",
                            first_path.display(),
                            second_path.display()
                        )
                    }
                    MergeConflict::ConflictingRuntime { field, first_path, second_path } => {
                        format!(
                            "runtime field '{field}' set to conflicting values in '{}' and '{}'",
                            first_path.display(),
                            second_path.display()
                        )
                    }
                })
                .collect();
            return Err(ConductorError::Workflow(format!(
                "merge conflicts in config documents: {}",
                detail.join("; ")
            )));
        }
        // Publish the winning runtime declarations into the merged envelope.
        let runtime_stated = self.merged.runtime.is_stated()
            || self.runtime_platform.is_some()
            || self.runtime_provisioned_tool_payload_staging.is_some()
            || self.runtime_provisioned_tool_ttl.is_some()
            || self.runtime_step_output.is_some()
            || self.runtime_instance_key_secret.is_some()
            || self.runtime_instance_ttl.is_some()
            || self.runtime_conductor_maintenance_interval.is_some()
            || self.runtime_cas_maintenance_interval.is_some()
            || self.runtime_cas_reconstructed_cache_ttl.is_some()
            || self.runtime_verify_on_read.is_some()
            || self.runtime_path_cas_store_dir.is_some()
            || self.runtime_path_conductor_cache_dir.is_some()
            || self.runtime_path_conductor_config_file.is_some()
            || self.runtime_path_conductor_dir.is_some()
            || self.runtime_path_conductor_env_example_file.is_some()
            || self.runtime_path_conductor_env_file.is_some()
            || self.runtime_path_conductor_gitignore_file.is_some()
            || self.runtime_path_conductor_provisioned_tools_dir.is_some()
            || self.runtime_path_conductor_schemas_dir.is_some()
            || self.runtime_path_conductor_state_config_file.is_some()
            || self.runtime_path_conductor_step_outputs_dir.is_some();
        if runtime_stated && self.merged.runtime.is_missing() {
            self.merged.runtime =
                mediapm_utils::Value::Raw::Stated(ConductorRuntimeConfigLatest::default());
        }
        if let Some(runtime) = self.merged.runtime.as_stated_mut() {
            if let Some(ranked) = self.runtime_platform {
                runtime.conductor.environment.platform_inherited_env_vars =
                    mediapm_utils::Value::Raw::Stated(ranked.value);
            }
            runtime.conductor.provisioned_tools.payload_staging_strategy =
                raw_from_slot(self.runtime_provisioned_tool_payload_staging);
            runtime.conductor.provisioned_tools.ttl_seconds =
                raw_from_slot(self.runtime_provisioned_tool_ttl);
            runtime.conductor.instance_ttl_seconds = raw_from_slot(self.runtime_instance_ttl);
            runtime.conductor.maintenance_interval_seconds =
                raw_from_slot(self.runtime_conductor_maintenance_interval);
            runtime.conductor.step_outputs =
                raw_from_slot(self.runtime_step_output.map(|r| Ranked {
                    rank: r.rank,
                    path: r.path,
                    value: r.value.0,
                }));
            if let Some(ranked) = self.runtime_instance_key_secret {
                runtime.conductor.instance_key_secret =
                    mediapm_utils::Value::Raw::Stated(ranked.value);
            }

            runtime.cas.verify_on_read = raw_from_slot(self.runtime_verify_on_read);
            runtime.cas.maintenance_interval_seconds =
                raw_from_slot(self.runtime_cas_maintenance_interval);
            runtime.cas.reconstructed_cache_ttl_seconds =
                raw_from_slot(self.runtime_cas_reconstructed_cache_ttl);

            runtime.paths.cas_store_dir = raw_from_slot(self.runtime_path_cas_store_dir);
            runtime.paths.conductor_cache_dir =
                raw_from_slot(self.runtime_path_conductor_cache_dir);
            runtime.paths.conductor_config_file =
                raw_from_slot(self.runtime_path_conductor_config_file);
            runtime.paths.conductor_dir = raw_from_slot(self.runtime_path_conductor_dir);
            runtime.paths.conductor_env_example_file =
                raw_from_slot(self.runtime_path_conductor_env_example_file);
            runtime.paths.conductor_env_file = raw_from_slot(self.runtime_path_conductor_env_file);
            runtime.paths.conductor_gitignore_file =
                raw_from_slot(self.runtime_path_conductor_gitignore_file);
            runtime.paths.conductor_provisioned_tools_dir =
                raw_from_slot(self.runtime_path_conductor_provisioned_tools_dir);
            runtime.paths.conductor_schemas_dir =
                raw_from_slot(self.runtime_path_conductor_schemas_dir);
            runtime.paths.conductor_state_config_file =
                raw_from_slot(self.runtime_path_conductor_state_config_file);
            runtime.paths.conductor_step_outputs_dir =
                raw_from_slot(self.runtime_path_conductor_step_outputs_dir);
        }

        // Defaults applied once at the end: the merged document is definite
        // for all merge-relevant fields (save_mode and the staging default).
        let doc = NickelDocument::try_from(self.merged)?;
        doc.validate_external_data_invariant()?;
        doc.validate_payload_staging_invariant()?;
        doc.validate_step_input_bindings()?;
        doc.validate_template_syntax()?;
        Ok(doc)
    }
}

/// Two workflow definitions conflict when any field EXCEPT the human-readable
/// `display_name`/`description` differs (those are never compared, rule 1).
fn workflow_conflicts(a: &WorkflowSpecLatest, b: &WorkflowSpecLatest) -> bool {
    a.name != b.name || a.steps != b.steps
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mediapm_cas::Hash;

    use super::*;
    use crate::config::InstanceKeySecretConfig;
    use crate::config::PayloadStaging;
    use crate::config::ToolKindSpec;
    use crate::config::VerifyOnReadConfig;
    use crate::config::versions::v_latest::{
        ConductorRuntimeConfigLatest, ExternalDataEntryLatest, InstanceKeySecretConfigLatest,
        NICKEL_VERSION_LATEST, NickelEnvelopeLatest, PayloadStagingLatest,
        PlatformInheritedEnvVarsLatest, RuntimeConductorConfigLatest,
        RuntimePlatformEnvConfigLatest, SaveModeLatest, ToolKindLatest, ToolRuntimeLatest,
        ToolSpecLatest, WorkflowSpecLatest, WorkflowStepSpecLatest,
    };

    /// Verifies `merge_documents` with an empty list returns a default document.
    #[test]
    fn merge_documents_empty_list() {
        let doc = merge_documents(&[]).unwrap();
        assert!(doc.tools.value().is_empty());
        assert_eq!(doc.workflows.value().len(), 0, "merging no documents yields no workflows");
    }

    /// Documents that grouped-field merge across two documents keeps the
    /// nested platform env-var config and the document-level staging default
    /// when different documents set them.
    #[test]
    fn merge_runtime_merges_grouped_fields() {
        let env_staging = NickelEnvelopeLatest {
            version: NICKEL_VERSION_LATEST,
            tools: mediapm_utils::value::Raw::Stated(BTreeMap::new()),
            workflows: mediapm_utils::value::Raw::Stated(Vec::new()),
            external_data: mediapm_utils::value::Raw::Stated(BTreeMap::new()),
            runtime: mediapm_utils::value::Raw::Stated(ConductorRuntimeConfigLatest {
                conductor: RuntimeConductorConfigLatest {
                    provisioned_tools:
                        crate::config::versions::v_latest::RuntimeConductorProvisionedToolsConfigLatest {
                            payload_staging_strategy: mediapm_utils::Value::Raw::Stated(
                                PayloadStagingLatest::HardLink,
                            ),
                            ..Default::default()
                        },
                    ..Default::default()
                },
                ..Default::default()
            }),
        };
        let mut env_platform = env_staging.clone();
        env_platform.runtime = mediapm_utils::value::Raw::Stated(ConductorRuntimeConfigLatest {
            conductor: RuntimeConductorConfigLatest {
                environment: RuntimePlatformEnvConfigLatest {
                    platform_inherited_env_vars: mediapm_utils::Value::Raw::Stated(
                        PlatformInheritedEnvVarsLatest {
                            windows: mediapm_utils::Value::Raw::Missing,
                            linux: mediapm_utils::Value::Raw::Missing,
                            macos: mediapm_utils::Value::Raw::Stated(vec!["PATH".to_string()]),
                        },
                    ),
                },
                ..Default::default()
            },
            ..Default::default()
        });

        let doc = merge_documents(&[source("a.ncl", env_staging), source("b.ncl", env_platform)])
            .expect("merge succeeds");

        assert_eq!(
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
            crate::config::PayloadStaging::HardLink
        );
        assert!(
            doc.runtime
                .value()
                .conductor
                .environment
                .platform_inherited_env_vars
                .value()
                .macos
                .value()
                .contains(&"PATH".to_string()),
            "platform env vars must survive merge"
        );
    }

    /// Two documents that each disable a different secret-policy boolean
    /// merge to both restrictions; reversing their order cannot restore a
    /// default that either document overrode.
    #[test]
    fn merge_instance_key_secret_keeps_a_false_from_each_document() {
        let mut disables_use = envelope();
        disables_use.runtime.as_stated_mut().unwrap().conductor.instance_key_secret =
            mediapm_utils::Value::Raw::Stated(InstanceKeySecretConfigLatest {
                use_secret: mediapm_utils::Value::Raw::Stated(false),
                require_generated_format: mediapm_utils::Value::Raw::Stated(true),
            });
        let mut disables_generated = envelope();
        disables_generated.runtime.as_stated_mut().unwrap().conductor.instance_key_secret =
            mediapm_utils::Value::Raw::Stated(InstanceKeySecretConfigLatest {
                use_secret: mediapm_utils::Value::Raw::Stated(true),
                require_generated_format: mediapm_utils::Value::Raw::Stated(false),
            });

        let expected = InstanceKeySecretConfig {
            use_secret: mediapm_utils::Value::Resolved::Explicit(false),
            require_generated_format: mediapm_utils::Value::Resolved::Explicit(false),
        };
        let forward = merge_documents(&[
            source("use.ncl", disables_use.clone()),
            source("generated.ncl", disables_generated.clone()),
        ])
        .expect("restrictive values merge");
        assert_eq!(forward.runtime.value().conductor.instance_key_secret, expected);

        let reverse = merge_documents(&[
            source("generated.ncl", disables_generated),
            source("use.ncl", disables_use),
        ])
        .expect("merge is order-independent");
        assert_eq!(reverse.runtime.value().conductor.instance_key_secret, expected);
    }

    /// Documents that the document-level staging default merges field-wise: a
    /// document that states one wins over one that states none, and two
    /// documents stating different defaults conflict rather than the first
    /// silently standing.
    ///
    /// Both halves matter. Without the first, a user document could never set
    /// the default its library needs; without the second, two libraries naming
    /// different strategies would merge into one that stages the other's way.
    #[test]
    fn merge_runtime_staging_default_is_explicit_over_implicit_and_conflicts_on_a_difference() {
        let staged = |staging: PayloadStagingLatest| {
            let mut document = envelope();
            document
                .runtime
                .as_stated_mut()
                .unwrap()
                .conductor
                .provisioned_tools
                .payload_staging_strategy = mediapm_utils::Value::Raw::Stated(staging);
            document
        };

        let merged = merge_documents(&[
            source("implicit.ncl", envelope()),
            source("explicit.ncl", staged(PayloadStagingLatest::HardLink)),
        ])
        .expect("an explicit default next to an absent one merges");
        assert_eq!(
            *merged.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
            PayloadStaging::HardLink,
            "the document that states a default must beat the one that states none",
        );

        let err = merge_documents(&[
            source("copy.ncl", staged(PayloadStagingLatest::Copy)),
            source("hard.ncl", staged(PayloadStagingLatest::HardLink)),
        ])
        .expect_err("two different defaults must conflict");
        let message = format!("{err}");
        assert!(
            message.contains("payload_staging_strategy")
                && message.contains("copy.ncl")
                && message.contains("hard.ncl"),
            "the conflict must name the field and both documents: {message}",
        );
    }

    /// Two documents stating the same effective step-output policy in
    /// different wire shapes merge cleanly, while a real difference conflicts.
    ///
    /// An absent retention means the default, so `{ save = true }` and
    /// `{ save = true, retention_seconds = 604800 }` are one policy; comparing
    /// the raw wire values would reject a perfectly consistent pair.
    #[test]
    fn merge_runtime_step_output_compares_resolved_policies() {
        use crate::config::versions::v_latest::StepOutputPolicyLatest;

        let stated = |policy: StepOutputPolicyLatest| {
            let mut document = envelope();
            document.runtime.as_stated_mut().unwrap().conductor.step_outputs =
                mediapm_utils::Value::Raw::Stated(policy);
            document
        };
        let implicit_retention = StepOutputPolicyLatest {
            enabled: mediapm_utils::Value::Raw::Stated(true),
            retention_seconds: mediapm_utils::Value::Raw::Missing,
        };
        let explicit_default = StepOutputPolicyLatest {
            enabled: mediapm_utils::Value::Raw::Stated(true),
            retention_seconds: mediapm_utils::Value::Raw::Stated(Some(
                crate::defaults::DEFAULT_STEP_OUTPUT_RETENTION_SECONDS,
            )),
        };

        let merged = merge_documents(&[
            source("implicit.ncl", stated(implicit_retention)),
            source("explicit.ncl", stated(explicit_default.clone())),
        ])
        .expect("the same effective policy in two wire shapes must merge");
        assert_eq!(
            *merged.runtime.value().conductor.step_outputs.enabled.value(),
            crate::defaults::DEFAULT_STEP_OUTPUTS_ENABLED
        );

        let err = merge_documents(&[
            source(
                "short.ncl",
                stated(StepOutputPolicyLatest {
                    enabled: mediapm_utils::Value::Raw::Stated(true),
                    retention_seconds: mediapm_utils::Value::Raw::Stated(Some(60)),
                }),
            ),
            source("long.ncl", stated(explicit_default)),
        ])
        .expect_err("different retentions must conflict");
        let message = format!("{err}");
        assert!(
            message.contains("step_outputs")
                && message.contains("short.ncl")
                && message.contains("long.ncl"),
            "the conflict must name the field and both documents: {message}",
        );
    }

    /// The verify-on-read policy merges like every other runtime field: a
    /// lower rank wins, and an equal rank stating two different policies
    /// conflicts instead of one silently standing.
    #[test]
    fn merge_runtime_verify_on_read_follows_the_rank_rule() {
        let stated = |policy: VerifyOnReadConfig| {
            let mut document = envelope();
            document.runtime.as_stated_mut().unwrap().cas.verify_on_read =
                mediapm_utils::Value::Raw::Stated(policy);
            document
        };
        let disabled = VerifyOnReadConfig::DISABLED;
        let default = VerifyOnReadConfig::default();

        let merged = merge_documents(&[
            ranked_source("low.ncl", 0, stated(disabled)),
            ranked_source("high.ncl", 1, stated(default)),
        ])
        .expect("the lower rank wins without a conflict");
        assert_eq!(
            *merged.runtime.value().cas.verify_on_read.value(),
            disabled,
            "rank 0 outranks rank 1"
        );

        let err = merge_documents(&[
            source("off.ncl", stated(disabled)),
            source("on.ncl", stated(default)),
        ])
        .expect_err("two policies at equal rank must conflict");
        let message = format!("{err}");
        assert!(
            message.contains("cas.verify_on_read")
                && message.contains("off.ncl")
                && message.contains("on.ncl"),
            "the conflict must name the field and both documents: {message}",
        );
    }

    /// Lifecycle timings merge field by field under the same rank rule, so a
    /// document that states one timing does not discard another's.
    #[test]
    fn merge_runtime_lifecycle_merges_each_field_and_conflicts_on_a_difference() {
        let instance_ttl = |value: u64| {
            let mut document = envelope();
            document.runtime.as_stated_mut().unwrap().conductor.instance_ttl_seconds =
                mediapm_utils::Value::Raw::Stated(value);
            document
        };
        let mut cas_interval = envelope();
        cas_interval.runtime.as_stated_mut().unwrap().cas.maintenance_interval_seconds =
            mediapm_utils::Value::Raw::Stated(19);

        let merged = merge_documents(&[
            source("ttl.ncl", instance_ttl(17)),
            source("interval.ncl", cas_interval),
        ])
        .expect("different fields from different documents merge");
        assert_eq!(*merged.runtime.value().conductor.instance_ttl_seconds.value(), 17);
        assert_eq!(*merged.runtime.value().cas.maintenance_interval_seconds.value(), 19);

        let err = merge_documents(&[
            source("short.ncl", instance_ttl(17)),
            source("long.ncl", instance_ttl(259_200)),
        ])
        .expect_err("two different instance TTLs must conflict");
        let message = format!("{err}");
        assert!(
            message.contains("instance_ttl_seconds")
                && message.contains("short.ncl")
                && message.contains("long.ncl"),
            "the conflict must name the field and both documents: {message}",
        );
    }

    /// Builds an empty latest-schema wire envelope.
    fn envelope() -> NickelEnvelopeLatest {
        NickelEnvelopeLatest {
            version: NICKEL_VERSION_LATEST,
            tools: mediapm_utils::value::Raw::Stated(BTreeMap::new()),
            workflows: mediapm_utils::value::Raw::Stated(Vec::new()),
            external_data: mediapm_utils::value::Raw::Stated(BTreeMap::new()),
            runtime: mediapm_utils::value::Raw::Stated(ConductorRuntimeConfigLatest::default()),
        }
    }

    /// Wraps an envelope in a user-footed `SourceDocument` under a dummy path.
    fn source(path: &str, envelope: NickelEnvelopeLatest) -> SourceDocument {
        ranked_source(path, 0, envelope)
    }

    /// Wraps an envelope in a `SourceDocument` at an explicit rank.
    fn ranked_source(path: &str, rank: u32, envelope: NickelEnvelopeLatest) -> SourceDocument {
        SourceDocument {
            source: ConfigSource::ranked(rank, path),
            envelope,
            source_version: NICKEL_VERSION_LATEST,
        }
    }

    /// Builds a minimal builtin-tool wire entry.
    fn builtin_tool(name: &str) -> ToolSpecLatest {
        ToolSpecLatest {
            version: mediapm_utils::Value::Raw::Missing,
            kind: ToolKindLatest::Builtin { builtin_id: "echo@v1".into() },
            name: name.into(),
            inputs: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            default_inputs: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            outputs: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            runtime: mediapm_utils::Value::Raw::Stated(ToolRuntimeLatest::default()),
        }
    }

    /// Builds a minimal workflow wire entry with the given step ids.
    fn workflow(name: &str, step_ids: &[&str]) -> WorkflowSpecLatest {
        WorkflowSpecLatest {
            name: name.into(),
            display_name: mediapm_utils::Value::Raw::Missing,
            description: mediapm_utils::Value::Raw::Missing,
            steps: mediapm_utils::Value::Raw::Stated(
                step_ids
                    .iter()
                    .map(|id| WorkflowStepSpecLatest {
                        id: (*id).into(),
                        tool: "echo".into(),
                        inputs: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                        outputs: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                        runtime: mediapm_utils::Value::Raw::Stated(
                            crate::config::versions::v_latest::StepRuntimeLatest {
                                max_retries: mediapm_utils::Value::Raw::Stated(Some(0)),
                            },
                        ),
                        depends_on: mediapm_utils::Value::Raw::Stated(Vec::new()),
                    })
                    .collect(),
            ),
        }
    }

    /// Builds an external-data wire entry.
    fn external_data(
        description: Option<&str>,
        save_mode: Option<SaveModeLatest>,
    ) -> ExternalDataEntryLatest {
        ExternalDataEntryLatest {
            hash: mediapm_utils::Value::Raw::Missing,
            description: description.map_or(mediapm_utils::Value::Raw::Missing, |s| {
                mediapm_utils::Value::Raw::Stated(s.to_owned())
            }),
            save_mode: save_mode
                .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated),
        }
    }

    /// Verifies `merge_documents` with one source passes through its tool.
    #[test]
    fn merge_documents_single_passthrough() {
        let mut env = envelope();
        env.tools.as_stated_mut().unwrap().insert("echo".to_string(), builtin_tool("echo"));
        let result = merge_documents(&[source("/dummy/a.ncl", env)]).unwrap();
        assert!(result.tools.value().contains_key("echo"));
    }

    /// Verifies `merge_documents` merges two documents with disjoint tool sets.
    #[test]
    fn merge_documents_disjoint_tools_merge() {
        let mut env1 = envelope();
        env1.tools.as_stated_mut().unwrap().insert("tool-a".to_string(), builtin_tool("tool-a"));
        let mut env2 = envelope();
        env2.tools.as_stated_mut().unwrap().insert("tool-b".to_string(), builtin_tool("tool-b"));
        let result =
            merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)]).unwrap();
        assert!(result.tools.value().contains_key("tool-a"));
        assert!(result.tools.value().contains_key("tool-b"));
    }

    /// Verifies `merge_documents` rejects two DIFFERENT definitions of one
    /// tool name at the same rank with a merge-conflict error.
    #[test]
    fn merge_documents_duplicate_tool_rejected() {
        let mut env1 = envelope();
        env1.tools.as_stated_mut().unwrap().insert("echo".to_string(), builtin_tool("echo"));
        let mut env2 = envelope();
        let mut different = builtin_tool("echo");
        different.name = "echo-again".into();
        env2.tools.as_stated_mut().unwrap().insert("echo".to_string(), different);
        let err = merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)])
            .unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("merge conflicts"), "error should mention merge conflicts: {msg}");
        assert!(msg.contains("tool 'echo'"), "error should mention tool name: {msg}");
        assert!(msg.contains("defined in"), "error should mention duplicate tool: {msg}");
    }

    /// Verifies `merge_documents` carries a `builtin` id this build does not
    /// ship through unchanged.
    ///
    /// The document layer has no registry to judge a builtin id against: a host
    /// program registers runners for ids this build cannot know, so the merge
    /// keeps whatever the document names and the run-start check is what
    /// refuses an id nothing supplies. Re-adding a static check here would make
    /// a host id unloadable, so this test pins the absence.
    #[test]
    fn a_merge_carries_an_unknown_builtin_id_through() {
        let mut env1 = envelope();
        env1.tools.as_stated_mut().unwrap().insert("echo".to_string(), builtin_tool("echo"));
        let mut ghost = builtin_tool("ghost");
        ghost.kind = ToolKindLatest::Builtin { builtin_id: "ghost@v1".into() };
        let mut env2 = envelope();
        env2.tools.as_stated_mut().unwrap().insert("ghost".to_string(), ghost);

        let merged = merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)])
            .expect("a builtin id is the document's to name, not the merge's to judge");
        assert_eq!(
            merged.tools.value()["ghost"].kind,
            ToolKindSpec::Builtin { builtin_id: "ghost@v1".to_string() },
            "the id the document named must survive the merge unchanged",
        );
    }

    /// Verifies `merge_documents` merges identical workflow re-declarations
    /// (same name and steps) into a single entry.
    #[test]
    fn merge_documents_identical_workflows_merge_cleanly() {
        let mut env1 = envelope();
        env1.workflows.as_stated_mut().unwrap().push(workflow("w", &["s1"]));
        let mut env2 = envelope();
        env2.workflows.as_stated_mut().unwrap().push(workflow("w", &["s1"]));
        let result =
            merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)]).unwrap();
        assert_eq!(result.workflows.value().len(), 1);
        assert_eq!(result.workflows.value()[0].name, "w");
        assert_eq!(result.workflows.value()[0].steps.value().len(), 1);
    }

    /// Verifies `merge_documents` never compares the human-readable workflow
    /// `display_name`/`description` when deciding conflicts.
    #[test]
    fn merge_documents_human_fields_not_compared() {
        let mut env1 = envelope();
        env1.workflows.as_stated_mut().unwrap().push(workflow("w", &["s1"]));
        let mut env2 = envelope();
        let mut humanized = workflow("w", &["s1"]);
        humanized.display_name = mediapm_utils::Value::Raw::Stated("Human name".into());
        humanized.description = mediapm_utils::Value::Raw::Stated("Human description".into());
        env2.workflows.as_stated_mut().unwrap().push(humanized);
        let result =
            merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)]).unwrap();
        // Merged entry carries no human fields (rule 1: never merged).
        assert_eq!(
            result.workflows.value()[0].display_name,
            mediapm_utils::value::Resolved::Default(None)
        );
        assert_eq!(
            result.workflows.value()[0].description,
            mediapm_utils::value::Resolved::Default(None)
        );
    }

    /// Verifies `merge_documents` rejects duplicate workflow names with
    /// CONFLICTING definitions.
    #[test]
    fn merge_documents_duplicate_workflow_rejected() {
        let mut env1 = envelope();
        env1.workflows.as_stated_mut().unwrap().push(workflow("w", &["s1"]));
        let mut env2 = envelope();
        env2.workflows.as_stated_mut().unwrap().push(workflow("w", &["s1", "s2"]));
        let err = merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)])
            .unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("merge conflicts"), "error should mention merge conflicts: {msg}");
        assert!(msg.contains("workflow 'w'"), "error should mention workflow name: {msg}");
        assert!(msg.contains("defined in"), "error should mention duplicate workflow: {msg}");
    }

    /// Verifies `merge_documents` unions external data by hash across
    /// documents and applies the implicit `Saved` default.
    #[test]
    fn merge_documents_external_data_union() {
        let hash_a = Hash::from_content(b"payload-a");
        let hash_b = Hash::from_content(b"payload-b");
        let mut env1 = envelope();
        env1.external_data.as_stated_mut().unwrap().insert(hash_a, external_data(None, None));
        let mut env2 = envelope();
        env2.external_data.as_stated_mut().unwrap().insert(hash_b, external_data(None, None));
        let result =
            merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)]).unwrap();
        assert_eq!(result.external_data.value().len(), 2);
        // Implicit `save` defaults to Saved (definite final document).
        assert_eq!(
            result.external_data.value().get(&hash_a).unwrap().save_mode,
            mediapm_utils::value::Resolved::Default(crate::state::OutputSaveMode::Saved)
        );
        assert_eq!(
            result.external_data.value().get(&hash_b).unwrap().save_mode,
            mediapm_utils::value::Resolved::Default(crate::state::OutputSaveMode::Saved)
        );
    }

    /// Verifies an equal rank must agree on an explicit `save` policy:
    /// identical explicit values merge, two different ones are a conflict.
    #[test]
    fn merge_documents_external_data_equal_rank_requires_agreement() {
        let hash = Hash::from_content(b"shared-payload");
        let doc = |save: Option<SaveModeLatest>| {
            let mut env = envelope();
            env.external_data.as_stated_mut().unwrap().insert(hash, external_data(None, save));
            env
        };

        let merged = merge_documents(&[
            source("/dummy/a.ncl", doc(Some(SaveModeLatest::Full))),
            source("/dummy/b.ncl", doc(Some(SaveModeLatest::Full))),
        ])
        .expect("identical explicit values at one rank agree");
        assert_eq!(
            merged.external_data.value().get(&hash).unwrap().save_mode,
            mediapm_utils::value::Resolved::Explicit(crate::state::OutputSaveMode::Full)
        );

        let err = merge_documents(&[
            source("/dummy/a.ncl", doc(Some(SaveModeLatest::False))),
            source("/dummy/b.ncl", doc(Some(SaveModeLatest::Full))),
        ])
        .expect_err("different explicit values at one rank must conflict");
        let msg = format!("{err}");
        assert!(
            msg.contains("external_data.save"),
            "the conflict must name the exact field: {msg}"
        );
        assert!(
            msg.contains("a.ncl") && msg.contains("b.ncl"),
            "the conflict must name both documents: {msg}"
        );
    }

    /// Verifies an explicit `save` policy beats an implicit (absent) one,
    /// in either document order.
    #[test]
    fn merge_documents_external_data_save_mode_explicit_beats_implicit() {
        let hash = Hash::from_content(b"explicit-payload");
        let mut implicit_env = envelope();
        implicit_env.external_data.as_stated_mut().unwrap().insert(hash, external_data(None, None));
        let mut explicit_env = envelope();
        explicit_env
            .external_data
            .as_stated_mut()
            .unwrap()
            .insert(hash, external_data(None, Some(SaveModeLatest::False)));
        let result = merge_documents(&[
            source("/dummy/a.ncl", implicit_env.clone()),
            source("/dummy/b.ncl", explicit_env.clone()),
        ])
        .unwrap();
        assert_eq!(
            result.external_data.value().get(&hash).unwrap().save_mode,
            mediapm_utils::value::Resolved::Explicit(crate::state::OutputSaveMode::Unsaved)
        );
        // Order-independence: explicit document first yields the same result.
        let result = merge_documents(&[
            source("/dummy/b.ncl", explicit_env),
            source("/dummy/a.ncl", implicit_env),
        ])
        .unwrap();
        assert_eq!(
            result.external_data.value().get(&hash).unwrap().save_mode,
            mediapm_utils::value::Resolved::Explicit(crate::state::OutputSaveMode::Unsaved)
        );
    }

    /// Verifies external-data descriptions are never merged: the merged
    /// document always carries `None` regardless of the source descriptions.
    #[test]
    fn merge_documents_external_data_descriptions_stay_none() {
        let hash = Hash::from_content(b"described-payload");
        let mut env1 = envelope();
        env1.external_data
            .as_stated_mut()
            .unwrap()
            .insert(hash, external_data(Some("first description"), None));
        let mut env2 = envelope();
        env2.external_data
            .as_stated_mut()
            .unwrap()
            .insert(hash, external_data(Some("second description"), None));
        let result =
            merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)]).unwrap();
        assert_eq!(
            result.external_data.value().get(&hash).unwrap().description,
            mediapm_utils::value::Resolved::Default(None)
        );
    }

    /// Verifies runtime `platform_inherited_env_vars` merges explicitly-set
    /// platform maps and skips empty (implicit) ones.
    #[test]
    fn merge_documents_runtime_platform_explicit_beats_implicit() {
        let env1 = envelope();
        let mut env2 = envelope();
        env2.runtime.as_stated_mut().unwrap().conductor.environment.platform_inherited_env_vars =
            mediapm_utils::Value::Raw::Stated(PlatformInheritedEnvVarsLatest {
                windows: mediapm_utils::Value::Raw::Stated(Vec::new()),
                linux: mediapm_utils::Value::Raw::Stated(vec!["PATH".into()]),
                macos: mediapm_utils::Value::Raw::Stated(Vec::new()),
            });
        let result =
            merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)]).unwrap();
        assert_eq!(
            result
                .runtime
                .value()
                .conductor
                .environment
                .platform_inherited_env_vars
                .value()
                .env_names_for("linux"),
            Some(&vec!["PATH".to_string()])
        );
    }

    /// Verifies two documents explicitly setting conflicting
    /// `platform_inherited_env_vars` error with a runtime-field conflict.
    #[test]
    fn merge_documents_runtime_conflicting_platform_rejected() {
        let mut env1 = envelope();
        env1.runtime.as_stated_mut().unwrap().conductor.environment.platform_inherited_env_vars =
            mediapm_utils::Value::Raw::Stated(PlatformInheritedEnvVarsLatest {
                windows: mediapm_utils::Value::Raw::Stated(Vec::new()),
                linux: mediapm_utils::Value::Raw::Stated(vec!["PATH".into()]),
                macos: mediapm_utils::Value::Raw::Stated(Vec::new()),
            });
        let mut env2 = envelope();
        env2.runtime.as_stated_mut().unwrap().conductor.environment.platform_inherited_env_vars =
            mediapm_utils::Value::Raw::Stated(PlatformInheritedEnvVarsLatest {
                windows: mediapm_utils::Value::Raw::Stated(Vec::new()),
                linux: mediapm_utils::Value::Raw::Stated(Vec::new()),
                macos: mediapm_utils::Value::Raw::Stated(vec!["HOME".into()]),
            });
        let err = merge_documents(&[source("/dummy/a.ncl", env1), source("/dummy/b.ncl", env2)])
            .unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("merge conflicts"), "error should mention merge conflicts: {msg}");
        assert!(
            msg.contains("runtime field 'conductor.environment.platform_inherited_env_vars'"),
            "error should name the field: {msg}"
        );
    }

    /// Verifies the merge result is order-independent for a mixed document
    /// set (identical workflow, external data, runtime).
    #[test]
    fn merge_documents_order_independent() {
        let hash = Hash::from_content(b"order-payload");
        let mut env_user = envelope();
        env_user.workflows.as_stated_mut().unwrap().push(workflow("w", &["s1"]));
        env_user
            .external_data
            .as_stated_mut()
            .unwrap()
            .insert(hash, external_data(None, Some(SaveModeLatest::True)));

        let mut env_generated = envelope();
        env_generated.workflows.as_stated_mut().unwrap().push(workflow("w", &["s1"]));
        env_generated
            .external_data
            .as_stated_mut()
            .unwrap()
            .insert(hash, external_data(None, None));

        let forward = merge_documents(&[
            source("/dummy/user.ncl", env_user.clone()),
            source("/dummy/generated.ncl", env_generated.clone()),
        ])
        .unwrap();
        let reverse = merge_documents(&[
            source("/dummy/generated.ncl", env_generated),
            source("/dummy/user.ncl", env_user),
        ])
        .unwrap();
        // NickelDocument has no PartialEq; compare field-wise. Workflows are a
        // Vec so compare element-wise (both docs declare the same single
        // workflow, so order is identical).
        assert_eq!(forward.tools, reverse.tools);
        assert_eq!(forward.external_data, reverse.external_data);
        assert_eq!(forward.runtime, reverse.runtime);
        assert_eq!(forward.workflows.value().len(), reverse.workflows.value().len());
        for (a, b) in forward.workflows.value().iter().zip(reverse.workflows.value().iter()) {
            assert_eq!(a.name, b.name);
            assert_eq!(a.steps, b.steps);
        }
    }
    /// A lower rank wins in both document orders for a duplicate tool.
    #[test]
    fn a_lower_rank_wins_a_duplicate_tool_in_both_orders() {
        let mut user = envelope();
        let mut user_tool = builtin_tool("echo");
        user_tool.name = "from-user".into();
        user.tools.as_stated_mut().unwrap().insert("echo".to_string(), user_tool);
        let mut generated = envelope();
        let mut generated_tool = builtin_tool("echo");
        generated_tool.name = "from-generated".into();
        generated.tools.as_stated_mut().unwrap().insert("echo".to_string(), generated_tool);

        let forward = merge_documents(&[
            ranked_source("user.ncl", 0, user.clone()),
            ranked_source("generated.ncl", 1, generated.clone()),
        ])
        .expect("a lower rank resolves the duplicate");
        assert_eq!(forward.tools.value()["echo"].name, "from-user");

        let reverse = merge_documents(&[
            ranked_source("generated.ncl", 1, generated),
            ranked_source("user.ncl", 0, user),
        ])
        .expect("the rank order is the same whatever the load order");
        assert_eq!(reverse.tools.value()["echo"].name, "from-user");
    }

    /// Two identical declarations at one rank merge cleanly, while two
    /// different ones at that rank conflict.
    #[test]
    fn an_equal_rank_merges_identical_tools_and_rejects_different_ones() {
        let mut first = envelope();
        first.tools.as_stated_mut().unwrap().insert("echo".to_string(), builtin_tool("echo"));
        let mut identical = envelope();
        identical.tools.as_stated_mut().unwrap().insert("echo".to_string(), builtin_tool("echo"));

        let merged = merge_documents(&[
            ranked_source("a.ncl", 3, first.clone()),
            ranked_source("b.ncl", 3, identical),
        ])
        .expect("identical declarations at one rank agree");
        assert!(merged.tools.value().contains_key("echo"));

        let mut different = envelope();
        let mut other = builtin_tool("echo");
        other.name = "other".into();
        different.tools.as_stated_mut().unwrap().insert("echo".to_string(), other);
        let error = merge_documents(&[
            ranked_source("a.ncl", 3, first),
            ranked_source("b.ncl", 3, different),
        ])
        .expect_err("different declarations at one rank must conflict");
        assert!(format!("{error}").contains("tool 'echo'"), "{error}");
    }

    /// Arbitrary ranks order like any other: a lower number wins, whatever
    /// the standard footings are.
    #[test]
    fn arbitrary_ranks_order_by_number() {
        let mut high = envelope();
        let mut high_tool = builtin_tool("echo");
        high_tool.name = "rank-7".into();
        high.tools.as_stated_mut().unwrap().insert("echo".to_string(), high_tool);
        let mut low = envelope();
        let mut low_tool = builtin_tool("echo");
        low_tool.name = "rank-4".into();
        low.tools.as_stated_mut().unwrap().insert("echo".to_string(), low_tool);

        let merged = merge_documents(&[
            ranked_source("high.ncl", 7, high),
            ranked_source("low.ncl", 4, low),
        ])
        .expect("arbitrary ranks merge");
        assert_eq!(merged.tools.value()["echo"].name, "rank-4", "the lower rank number wins");
    }

    /// A ranked runtime declaration resolves by rank instead of erroring.
    #[test]
    fn a_lower_rank_wins_a_runtime_conflict() {
        let mut user = envelope();
        user.runtime
            .as_stated_mut()
            .unwrap()
            .conductor
            .provisioned_tools
            .payload_staging_strategy =
            mediapm_utils::Value::Raw::Stated(PayloadStagingLatest::Copy);
        let mut generated = envelope();
        generated
            .runtime
            .as_stated_mut()
            .unwrap()
            .conductor
            .provisioned_tools
            .payload_staging_strategy =
            mediapm_utils::Value::Raw::Stated(PayloadStagingLatest::HardLink);

        let merged = merge_documents(&[
            ranked_source("generated.ncl", 1, generated),
            ranked_source("user.ncl", 0, user),
        ])
        .expect("the lower rank resolves the runtime field");
        assert_eq!(
            *merged.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
            crate::config::PayloadStaging::Copy
        );
    }

    /// The external-data save policy follows the rank: a lower rank's explicit
    /// value wins in either document order.
    #[test]
    fn external_data_save_policy_follows_rank() {
        let hash = Hash::from_content(b"ranked-save");
        let doc = |save: Option<SaveModeLatest>| {
            let mut env = envelope();
            env.external_data.as_stated_mut().unwrap().insert(hash, external_data(None, save));
            env
        };

        let forward = merge_documents(&[
            ranked_source("generated.ncl", 1, doc(Some(SaveModeLatest::Full))),
            ranked_source("user.ncl", 0, doc(Some(SaveModeLatest::False))),
        ])
        .expect("ranked save policies merge");
        assert_eq!(
            forward.external_data.value()[&hash].save_mode,
            mediapm_utils::value::Resolved::Explicit(crate::state::OutputSaveMode::Unsaved)
        );

        let reverse = merge_documents(&[
            ranked_source("user.ncl", 0, doc(Some(SaveModeLatest::False))),
            ranked_source("generated.ncl", 1, doc(Some(SaveModeLatest::Full))),
        ])
        .expect("the rank order is the same whatever the load order");
        assert_eq!(
            reverse.external_data.value()[&hash].save_mode,
            mediapm_utils::value::Resolved::Explicit(crate::state::OutputSaveMode::Unsaved)
        );
    }

    /// The merged document serializes identically whatever order its sources
    /// were loaded in.
    #[test]
    fn merged_serialization_is_deterministic_across_source_order() {
        let mut first = envelope();
        first.tools.as_stated_mut().unwrap().insert("t1".to_string(), builtin_tool("t1"));
        first.workflows.as_stated_mut().unwrap().push(workflow("zeta", &["s1"]));
        let mut second = envelope();
        second.tools.as_stated_mut().unwrap().insert("t2".to_string(), builtin_tool("t2"));
        second.workflows.as_stated_mut().unwrap().push(workflow("alpha", &["s2"]));

        let forward =
            merge_documents(&[source("a.ncl", first.clone()), source("b.ncl", second.clone())])
                .expect("forward merge");
        let reverse =
            merge_documents(&[source("b.ncl", second), source("a.ncl", first)]).expect("reverse");
        assert_eq!(
            super::super::encode_document(forward).expect("encode forward"),
            super::super::encode_document(reverse).expect("encode reverse"),
        );
    }

    /// Human-readable fields are restored only for entries that still exist in
    /// the outgoing document. Stale description records in the previous envelope
    /// (workflow or external-data entries absent from the outgoing document) are
    /// not resurrected.
    #[test]
    fn preserve_readable_fields_restores_existing_slots_and_ignores_stale_records() {
        let kept_hash = Hash::from_content(b"kept");
        let stale_hash = Hash::from_content(b"stale");

        let mut old = envelope();
        let mut kept_workflow = workflow("kept", &["s1"]);
        kept_workflow.display_name = mediapm_utils::Value::Raw::Stated("Kept name".into());
        kept_workflow.description = mediapm_utils::Value::Raw::Stated("Kept description".into());
        let mut stale_workflow = workflow("stale", &["s1"]);
        stale_workflow.display_name = mediapm_utils::Value::Raw::Stated("Stale name".into());
        stale_workflow.description = mediapm_utils::Value::Raw::Stated("Stale description".into());
        old.workflows.as_stated_mut().unwrap().push(kept_workflow);
        old.workflows.as_stated_mut().unwrap().push(stale_workflow);
        old.external_data
            .as_stated_mut()
            .unwrap()
            .insert(kept_hash, external_data(Some("kept description"), None));
        old.external_data
            .as_stated_mut()
            .unwrap()
            .insert(stale_hash, external_data(Some("stale description"), None));

        let mut outgoing_env = envelope();
        outgoing_env.workflows.as_stated_mut().unwrap().push(workflow("kept", &["s1"]));
        outgoing_env
            .external_data
            .as_stated_mut()
            .unwrap()
            .insert(kept_hash, external_data(None, None));
        let mut outgoing = merge_documents(&[source("outgoing.ncl", outgoing_env)])
            .expect("outgoing envelope merges");

        // Merge clears human-readable slots; this is the state preserve_readable_fields sees.
        assert_eq!(
            outgoing.workflows.value()[0].display_name,
            mediapm_utils::value::Resolved::Default(None)
        );
        assert_eq!(
            outgoing.workflows.value()[0].description,
            mediapm_utils::value::Resolved::Default(None)
        );
        assert_eq!(
            outgoing.external_data.value()[&kept_hash].description,
            mediapm_utils::value::Resolved::Default(None)
        );

        preserve_readable_fields(&mut outgoing, &old);

        assert_eq!(outgoing.workflows.value().len(), 1, "stale workflow record must not be added");
        assert_eq!(outgoing.workflows.value()[0].name, "kept");
        assert_eq!(
            outgoing.workflows.value()[0].display_name.value().as_deref(),
            Some("Kept name")
        );
        assert_eq!(
            outgoing.workflows.value()[0].description.value().as_deref(),
            Some("Kept description")
        );
        assert_eq!(
            outgoing.external_data.value().len(),
            1,
            "stale external-data record must not be added"
        );
        assert_eq!(
            outgoing.external_data.value()[&kept_hash].description.value().as_deref(),
            Some("kept description")
        );
        assert!(
            !outgoing.external_data.value().contains_key(&stale_hash),
            "stale external-data description must not be resurrected"
        );
    }

    /// An explicit human-readable value in the outgoing document is not
    /// overwritten by the previous envelope.
    #[test]
    fn preserve_readable_fields_does_not_overwrite_explicit_outgoing_values() {
        let hash = Hash::from_content(b"explicit");
        let mut old = envelope();
        let mut old_workflow = workflow("w", &["s1"]);
        old_workflow.display_name = mediapm_utils::Value::Raw::Stated("Old name".into());
        old_workflow.description = mediapm_utils::Value::Raw::Stated("Old description".into());
        old.workflows.as_stated_mut().unwrap().push(old_workflow);
        old.external_data
            .as_stated_mut()
            .unwrap()
            .insert(hash, external_data(Some("old description"), None));

        let mut outgoing_env = envelope();
        let mut explicit_workflow = workflow("w", &["s1"]);
        explicit_workflow.display_name = mediapm_utils::Value::Raw::Stated("Explicit name".into());
        explicit_workflow.description =
            mediapm_utils::Value::Raw::Stated("Explicit description".into());
        outgoing_env.workflows.as_stated_mut().unwrap().push(explicit_workflow);
        outgoing_env
            .external_data
            .as_stated_mut()
            .unwrap()
            .insert(hash, external_data(Some("explicit description"), None));
        let mut outgoing =
            merge_documents(&[source("outgoing.ncl", outgoing_env)]).expect("outgoing merges");

        // merge_documents clears human-readable fields by design; restore explicit
        // values to model an outgoing document that already carried them.
        outgoing.workflows.value_mut()[0].display_name =
            mediapm_utils::value::Resolved::Explicit(Some("Explicit name".into()));
        outgoing.workflows.value_mut()[0].description =
            mediapm_utils::value::Resolved::Explicit(Some("Explicit description".into()));
        outgoing.external_data.value_mut().get_mut(&hash).unwrap().description =
            mediapm_utils::value::Resolved::Explicit(Some("explicit description".into()));

        preserve_readable_fields(&mut outgoing, &old);

        assert_eq!(
            outgoing.workflows.value()[0].display_name.value().as_deref(),
            Some("Explicit name")
        );
        assert_eq!(
            outgoing.workflows.value()[0].description.value().as_deref(),
            Some("Explicit description")
        );
        assert_eq!(
            outgoing.external_data.value()[&hash].description.value().as_deref(),
            Some("explicit description")
        );
    }

    /// A stated-empty runtime object is preserved as stated, but its absent
    /// child fields remain defaults (no leaked explicit child defaults).
    #[test]
    fn merge_runtime_stated_empty_does_not_leak_child_defaults() {
        let mut doc = envelope();
        doc.runtime = mediapm_utils::Value::Raw::Stated(ConductorRuntimeConfigLatest::default());
        let merged = merge_documents(&[source("/dummy/a.ncl", doc)]).unwrap();
        assert!(merged.runtime.is_explicit());
        let rt = merged.runtime.value();
        assert!(rt.conductor.instance_ttl_seconds.is_default());
        assert!(rt.conductor.maintenance_interval_seconds.is_default());
        assert!(rt.cas.maintenance_interval_seconds.is_default());
        assert!(rt.cas.reconstructed_cache_ttl_seconds.is_default());
        assert!(rt.cas.verify_on_read.is_default());
        assert!(rt.conductor.provisioned_tools.ttl_seconds.is_default());
        assert!(
            rt.conductor.provisioned_tools.payload_staging_strategy.is_default(),
            "stated-empty runtime must not materialize payload_staging_strategy"
        );
        assert!(rt.conductor.step_outputs.enabled.is_default());
        assert!(rt.conductor.step_outputs.retention_seconds.is_default());
        assert!(rt.conductor.instance_key_secret.use_secret.is_default());
        assert!(rt.conductor.instance_key_secret.require_generated_format.is_default());
    }

    /// Stated-empty containers/groups are preserved as explicit empty; missing
    /// containers remain missing/defaulted.
    #[test]
    fn merge_preserves_stated_empty_vs_missing_containers() {
        let mut stated = envelope();
        stated.tools = mediapm_utils::Value::Raw::Stated(BTreeMap::new());
        stated.workflows = mediapm_utils::Value::Raw::Stated(Vec::new());
        stated.external_data = mediapm_utils::Value::Raw::Stated(BTreeMap::new());
        stated.runtime = mediapm_utils::Value::Raw::Stated(ConductorRuntimeConfigLatest::default());
        let merged = merge_documents(&[source("/dummy/stated.ncl", stated)]).unwrap();
        assert!(merged.tools.is_explicit());
        assert!(merged.workflows.is_explicit());
        assert!(merged.external_data.is_explicit());
        assert!(merged.runtime.is_explicit());
        assert!(merged.tools.value().is_empty());
        assert!(merged.workflows.value().is_empty());
        assert!(merged.external_data.value().is_empty());

        let mut missing = envelope();
        missing.tools = mediapm_utils::Value::Raw::Missing;
        missing.workflows = mediapm_utils::Value::Raw::Missing;
        missing.external_data = mediapm_utils::Value::Raw::Missing;
        missing.runtime = mediapm_utils::Value::Raw::Missing;
        let merged_missing = merge_documents(&[source("/dummy/missing.ncl", missing)]).unwrap();
        assert!(merged_missing.tools.is_default());
        assert!(merged_missing.workflows.is_default());
        assert!(merged_missing.external_data.is_default());
        assert!(merged_missing.runtime.is_default());
    }

    /// A stated `step_outputs` group preserves field omission inside it.
    #[test]
    fn merge_runtime_stated_step_outputs_preserves_field_omission() {
        let mut doc = envelope();
        let mut runtime = ConductorRuntimeConfigLatest::default();
        runtime.conductor.step_outputs = mediapm_utils::Value::Raw::Stated(
            crate::config::versions::v_latest::StepOutputPolicyLatest {
                enabled: mediapm_utils::Value::Raw::Stated(false),
                retention_seconds: mediapm_utils::Value::Raw::Missing,
            },
        );
        doc.runtime = mediapm_utils::Value::Raw::Stated(runtime);
        let merged = merge_documents(&[source("/dummy/a.ncl", doc)]).unwrap();
        let step_outputs = &merged.runtime.value().conductor.step_outputs;
        assert!(step_outputs.enabled.is_explicit());
        assert_eq!(*step_outputs.enabled.value(), false);
        assert!(step_outputs.retention_seconds.is_default());
    }
}

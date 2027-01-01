//! Multi-document configuration model.
//!
//! In the simplified multi-doc model, conductor accepts zero to many user
//! configuration documents plus one volatile state document.  Each document is
//! a versioned Nickel envelope parsed independently by its embedded schema
//! version marker and merged in declaration order (conflicts produce errors).
//!
//! This replaces the old three-document model (`UserNickelDocument`,
//! `MachineNickelDocument`, `StateNickelDocument`) with a single unified type.
//!
//! Merging operates on the presence-preserving wire envelope so that explicit
//! values never lose to implicit serde defaults, and human-readable fields
//! (`external_data` descriptions, workflow `display_name`/`description`) are
//! never merged or compared across documents. The merge itself is version
//! code and lives in `super::versions`, reachable only through the
//! unversioned `super::versions::merge_document_sources` entry point.

use std::collections::{BTreeMap, BTreeSet};

use mediapm_cas::Hash;
use serde::{Deserialize, Serialize};

use super::{
    ConductorRuntimeConfig, InputBinding, PayloadStaging, ToolKindSpec, ToolSpec, WorkflowSpec,
};
use crate::error::ConductorError;
use crate::orchestration::protocol::{UnifiedNickelDocument, UnifiedToolSpec};

/// A single evaluated Nickel configuration document.
///
/// In the multi-doc model, each user config file and the volatile state
/// document produce one `NickelDocument`.  These are merged in order during
/// configuration loading.
///
/// Runtime-only fields (concurrency, retries, `content_map`, env overrides)
/// live inline on each [`ToolSpec`] via its
/// [`ToolRuntime`](super::ToolRuntime) — there is no
/// separate `tool_runtimes` map.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NickelDocument {
    /// Tool definitions in this document keyed by tool name.
    #[serde(default = "default_doc_tools_resolved")]
    pub tools: mediapm_utils::Value::Resolved<BTreeMap<String, ToolSpec>>,
    /// Workflow definitions in this document.
    #[serde(default = "default_doc_workflows_resolved")]
    pub workflows: mediapm_utils::Value::Resolved<Vec<WorkflowSpec>>,
    /// Conductor-level runtime configuration.
    #[serde(default = "default_doc_runtime_resolved")]
    pub runtime: mediapm_utils::Value::Resolved<ConductorRuntimeConfig>,
    /// External data entries keyed by CAS hash.
    #[serde(default = "default_doc_external_data_resolved")]
    pub external_data: mediapm_utils::Value::Resolved<BTreeMap<Hash, super::ExternalDataEntry>>,
}

fn default_doc_tools_resolved() -> mediapm_utils::Value::Resolved<BTreeMap<String, ToolSpec>> {
    mediapm_utils::Value::Resolved::Default(BTreeMap::new())
}

fn default_doc_workflows_resolved() -> mediapm_utils::Value::Resolved<Vec<WorkflowSpec>> {
    mediapm_utils::Value::Resolved::Default(Vec::new())
}

fn default_doc_runtime_resolved() -> mediapm_utils::Value::Resolved<ConductorRuntimeConfig> {
    mediapm_utils::Value::Resolved::Default(ConductorRuntimeConfig::default())
}

fn default_doc_external_data_resolved()
-> mediapm_utils::Value::Resolved<BTreeMap<Hash, super::ExternalDataEntry>> {
    mediapm_utils::Value::Resolved::Default(BTreeMap::new())
}

impl Default for NickelDocument {
    fn default() -> Self {
        Self {
            tools: default_doc_tools_resolved(),
            workflows: default_doc_workflows_resolved(),
            runtime: default_doc_runtime_resolved(),
            external_data: default_doc_external_data_resolved(),
        }
    }
}

/// Prefix reserved for managed external-data descriptions that root tool
/// content-map CAS hashes against pruning.
const MANAGED_TOOL_CONTENT_DESCRIPTION_PREFIX: &str = "managed tool content CAS root for";

/// Extracts every CAS hash one template string reads through
/// `${external_data.<hash>}`.
///
/// The scan is the resolver's own parse of the string, so it agrees with what a
/// step reads by construction: a reference that carries post-processing
/// selectors (`${external_data.<hash>:file(name)}`) and a reference inside a
/// conditional branch are both found, because both are resolved. A reference the
/// resolver would reject, a `${…}` after a `\${` escape, and a `${…}` inside a
/// selector argument name nothing here, because the resolver never reads them.
///
/// Both this crate's document invariant and the mediapm application's
/// declaration pass call this function, so the two cannot disagree with the
/// engine, or with each other, about which strings name bytes.
#[must_use]
pub fn external_data_reference_hashes(value: &str) -> Vec<Hash> {
    crate::orchestration::step_worker::template::external_data_hashes(value)
}

/// Collects all CAS hashes referenced by tool content maps AND external data
/// entries in one document.
///
/// Returns a set of every CAS hash value found in any tool's
/// `runtime.content_map` entries plus the keys of the `external_data` map.
#[must_use]
pub fn collect_config_content_hashes(
    tools: &BTreeMap<String, ToolSpec>,
    external_data: &BTreeMap<Hash, super::ExternalDataEntry>,
) -> BTreeSet<Hash> {
    let mut hashes: BTreeSet<Hash> = tools
        .values()
        .flat_map(|spec| spec.runtime.value().content_map.value().values())
        .filter_map(|value| {
            // Attempt to parse each content_map value as a CAS hash.
            // Non-hash values (inline descriptions, base64) are skipped.
            value.parse::<Hash>().ok()
        })
        .collect();
    // Include external data entry keys directly.
    hashes.extend(external_data.keys().copied());
    hashes
}

/// The deterministic half of one tool's declared environment: non-empty literals only.
///
/// An empty declaration means "inherit this name", so it must stay out of the
/// map instance-key derivation reads — a name the document did not fix would
/// put the host's value into the key. The full declared map, empty values
/// included, belongs to [`NickelDocument::execution_env_vars_for`], which
/// resolves those names against the host for template resolution.
#[must_use]
pub fn tool_literal_env_vars(spec: &ToolSpec) -> BTreeMap<String, String> {
    let ToolKindSpec::Executable { env_vars, .. } = &spec.kind else {
        return BTreeMap::new();
    };
    env_vars
        .iter()
        .filter(|(_, value)| !value.is_empty())
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

impl NickelDocument {
    /// Resolves the environment one tool's `${env.…}` template references read.
    ///
    /// Both worker-side template contexts (command parts and input bindings)
    /// and the materializer's key-reader context call this — with the same
    /// document and spec — so a binding resolves to identical bytes on both
    /// sides of the cache comparison or both sides refuse it together.
    ///
    /// The fold order is the rule: the document's platform-inherited names,
    /// then the tool's inherited names — each read from the host at this
    /// moment — and the tool's declared literals last, so the document's
    /// statement outranks an inherited name of the same key. An empty literal
    /// means "inherit the host's value" and is resolved here rather than at
    /// spawn; a name the host does not define stays empty, which the spawn
    /// site reads as "leave it unset".
    ///
    /// Side effect: reads the process environment for every inherited name.
    #[must_use]
    pub fn execution_env_vars_for(&self, spec: &ToolSpec) -> BTreeMap<String, String> {
        let literal_env_vars: BTreeMap<String, String> = match &spec.kind {
            ToolKindSpec::Executable { env_vars, .. } => env_vars.clone(),
            ToolKindSpec::Builtin { .. } => BTreeMap::new(),
        };

        let current_platform = if cfg!(target_os = "windows") {
            "windows"
        } else if cfg!(target_os = "linux") {
            "linux"
        } else if cfg!(target_os = "macos") {
            "macos"
        } else {
            "unknown"
        };

        let mut env_vars = BTreeMap::new();

        // 1. Inherit env var names from the host, selected by current platform.
        if let Some(platform_names) = self
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .env_names_for(current_platform)
        {
            for name in platform_names {
                if let Ok(val) = std::env::var(name) {
                    env_vars.insert(name.clone(), val);
                }
            }
        }

        // 2. Tool-level inherited env var names.
        for name in spec.runtime.value().inherited_env_vars.value() {
            if let Ok(val) = std::env::var(name) {
                env_vars.insert(name.clone(), val);
            }
        }

        // 3. The tool's own literal values. Folded last, so the document's
        //    statement about a name outranks an inherited name of the same
        //    key: a literal is what the document says the value is, while an
        //    inherited name is a copy of whatever the host happens to hold.
        //
        //    An empty literal means "inherit the host's value" and is
        //    resolved here, not at spawn, so the map holds the value this run
        //    gives the child. A name the host does not define stays empty, and
        //    the spawn site reads that as "leave it unset".
        for (name, value) in literal_env_vars {
            let resolved =
                if value.is_empty() { std::env::var(&name).unwrap_or_default() } else { value };
            env_vars.insert(name, resolved);
        }
        env_vars
    }

    /// Converts this document into a [`UnifiedNickelDocument`] for the
    /// orchestration runtime.
    ///
    /// Each tool spec is mapped to a [`UnifiedToolSpec`] by combining the
    /// tool definition with its runtime configuration. Content-map hashes
    /// and external-data hashes are collected into a deduplicated set.
    #[must_use]
    pub(crate) fn to_unified(&self) -> UnifiedNickelDocument {
        let config_content_hashes =
            collect_config_content_hashes(self.tools.value(), self.external_data.value());

        let tools: BTreeMap<String, UnifiedToolSpec> = self
            .tools
            .value()
            .iter()
            .map(|(name, spec)| {
                let id = name.clone();
                let (command_parts, success_codes) = match &spec.kind {
                    ToolKindSpec::Executable { command, success_codes, .. } => {
                        (command.clone(), success_codes.clone())
                    }
                    ToolKindSpec::Builtin { .. } => (Vec::new(), vec![0]),
                };

                let builtin_id = match &spec.kind {
                    ToolKindSpec::Builtin { builtin_id } => Some(builtin_id.clone()),
                    ToolKindSpec::Executable { .. } => None,
                };
                let unified = UnifiedToolSpec {
                    name: spec.name.clone(),
                    version: spec.version.value().clone(),
                    is_impure: spec.effective_impure(),
                    max_concurrent_calls: spec
                        .runtime
                        .value()
                        .max_concurrent_calls
                        .value()
                        .to_owned(),
                    max_retries: *spec.runtime.value().max_retries.value(),
                    builtin_id,
                    command_parts,
                    success_codes,
                    literal_env_vars: tool_literal_env_vars(spec),
                    inputs: spec.inputs.value().clone(),
                    default_inputs: spec.default_inputs.value().clone(),
                    execution_env_vars: self.execution_env_vars_for(spec),
                    // Bridged: a tool's capture defaults are live. The step
                    // worker merges them with the step's own declarations
                    // before capturing — the tool owns the capture identity of
                    // a name it declares and the step contributes only `save`,
                    // while a step-only name is kept whole — so one instance
                    // holds every name a step with this work can bind. They are
                    // not key material: the v4 instance key derives from inputs
                    // alone, and a step reads the names it binds out of the
                    // instance it found.
                    outputs: spec.outputs.value().clone(),
                    tool_content_map: spec.runtime.value().content_map.value().clone(),
                    // The choice is resolved here, so a tool that inherits
                    // reaches the worker with the document's strategy. The
                    // directory it reads is derived by the worker from the
                    // tools root and the tool id, never carried in the
                    // document.
                    payload_staging: self.effective_payload_staging(spec),
                };
                (id, unified)
            })
            .collect();

        let workflows: BTreeMap<String, WorkflowSpec> =
            self.workflows.value().iter().map(|w| (w.name.clone(), w.clone())).collect();

        let external_data_policies = self
            .external_data
            .value()
            .iter()
            .map(|(hash, entry)| (*hash, *entry.save_mode.value()))
            .collect();

        UnifiedNickelDocument {
            tools,
            workflows,
            tool_content_hashes: config_content_hashes,
            external_data_policies,
            runtime: self.runtime.value().clone(),
        }
    }

    /// Returns true when the document still names `hash` on any surface
    /// [`Self::validate_external_data_invariant`] checks.
    ///
    /// Used when retiring a declaration: a hash a remaining tool, command
    /// part, step input, or default input still names must keep its entry, or
    /// the next load fails the invariant. Both readers walk
    /// [`Self::named_external_data_hashes`], so no surface can name a hash for
    /// one and not the other.
    #[must_use]
    pub(crate) fn names_external_data_hash(&self, hash: Hash) -> bool {
        self.named_external_data_hashes().any(|named| named.hash == hash)
    }

    /// Every CAS hash the document names on a surface
    /// [`Self::validate_external_data_invariant`] checks, in document order.
    ///
    /// This is the one surface list both the invariant and
    /// [`Self::names_external_data_hash`] read: a surface added here is checked
    /// at load and honored by a removal in the same change, so a removal can
    /// never retire a declaration something else still names.
    fn named_external_data_hashes(&self) -> impl Iterator<Item = NamedExternalDataHash> + '_ {
        let mut named: Vec<NamedExternalDataHash> = Vec::new();
        for (tool_name, spec) in self.tools.value() {
            for (path, value) in spec.runtime.value().content_map.value() {
                if let Ok(hash) = value.parse::<Hash>() {
                    named.push(NamedExternalDataHash {
                        location: format!("tool '{tool_name}' content_map entry '{path}'"),
                        kind: NamedHashKind::ContentMap,
                        hash,
                    });
                }
            }
        }
        for workflow in self.workflows.value() {
            for step in workflow.steps.value() {
                for (key, binding) in step.inputs.value() {
                    push_named_input(
                        format!("workflow '{}' step '{}' input '{key}'", workflow.name, step.id),
                        binding,
                        &mut named,
                    );
                }
            }
        }
        for (tool_name, spec) in self.tools.value() {
            if let ToolKindSpec::Executable { command, .. } = &spec.kind {
                for (index, part) in command.iter().enumerate() {
                    push_named_references(
                        &format!("tool '{tool_name}' command part {index}"),
                        part,
                        &mut named,
                    );
                }
            }
        }
        for (tool_name, spec) in self.tools.value() {
            for (key, binding) in spec.default_inputs.value() {
                push_named_input(
                    format!("tool '{tool_name}' default input '{key}'"),
                    binding,
                    &mut named,
                );
            }
        }
        named.into_iter()
    }

    /// Validates that every CAS hash the document names has a matching entry in
    /// `external_data`.
    ///
    /// Three shapes name a hash, and all three name bytes the CAS GC must keep:
    ///
    /// - a tool's `runtime.content_map` value, which is the payload the tool
    ///   runs on;
    /// - a `${external_data.<hash>}` reference in a tool's command part, which is
    ///   the one surface the template engine resolves with a CAS handle, so the
    ///   step reads those bytes out of CAS; and
    /// - an input value that *is* a hash, which a builtin such as `import`
    ///   consumes as one.
    ///
    /// A `${external_data.<hash>}` reference in a step input or in a tool's
    /// `default_inputs` is checked as well, and there the engine cannot resolve
    /// it: step inputs are resolved without a CAS handle, so such a reference
    /// fails its step at run time instead of reading anything. The rule stays on
    /// that surface because it errs toward keeping bytes — a declaration costs
    /// nothing while nothing can read them, and it is already in place for the
    /// run that can.
    ///
    /// A reference is found by parsing the template with the engine's own
    /// scanner, so a reference that carries post-processing selectors
    /// (`${external_data.<hash>:file(name)}`) and one inside either branch of a
    /// conditional are both found; a `${…}` after a `\${` escape or inside a
    /// selector argument is not, because the resolver never interpolates those.
    ///
    /// Step output captures are deliberately not checked: a capture selector is
    /// matched literally against the sandbox, never interpolated, so a
    /// `${external_data.…}` inside one resolves to nothing.
    ///
    /// The declaration is what makes the bytes reachable, and it has to be here
    /// rather than inferred: the GC's root set is built from `external_data`
    /// keys and from recorded instance outputs, so a hash named only inside an
    /// input is an orphan to the next sweep. A step that needs bytes kept alive
    /// declares them; the document that forgets fails here, at load, instead of
    /// losing the bytes at the next reclamation.
    ///
    /// # Errors
    ///
    /// Returns `ConductorError::Workflow` listing every hash that is named
    /// without being declared, with the tool, workflow, step, and input key or
    /// command part that named it.
    pub(crate) fn validate_external_data_invariant(&self) -> Result<(), ConductorError> {
        let mut missing: Vec<String> = Vec::new();

        for named in self.named_external_data_hashes() {
            if self.external_data.value().contains_key(&named.hash) {
                continue;
            }
            let NamedExternalDataHash { location, kind, hash } = named;
            missing.push(match kind {
                NamedHashKind::ContentMap => {
                    format!("{location} references hash {hash}, which is not in external_data")
                }
                NamedHashKind::InputHash => {
                    format!("{location} is the CAS hash {hash}, which is not in external_data")
                }
                NamedHashKind::Reference => format!(
                    "{location} references hash {hash} through ${{external_data.…}}, which is not \
                     in external_data"
                ),
            });
        }

        if missing.is_empty() {
            Ok(())
        } else {
            Err(ConductorError::Workflow(format!(
                "document references hashes not in external_data: {}",
                missing.join("; ")
            )))
        }
    }

    /// Parses every template string the conductor interpolates, rejecting bad
    /// syntax at load.
    ///
    /// The fields walked are exactly the ones the resolver reads as templates:
    /// executable command parts, tool `default_inputs`, and workflow step
    /// `inputs`. The parse validates grammar only — it never expands a
    /// reference or checks that the step id or hash it names exists, which the
    /// dependency graph and [`Self::validate_external_data_invariant`] judge.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Workflow`] listing every malformed value with
    /// the tool, workflow, step, and input key or command part that carries it.
    pub(crate) fn validate_template_syntax(&self) -> Result<(), ConductorError> {
        let mut errors: Vec<String> = Vec::new();

        let mut check = |location: String, value: &str| {
            if let Err(error) =
                crate::orchestration::step_worker::template::validate_template(value)
            {
                errors.push(format!("{location}: {error}"));
            }
        };

        for (tool_name, spec) in self.tools.value() {
            if let ToolKindSpec::Executable { command, .. } = &spec.kind {
                for (index, part) in command.iter().enumerate() {
                    check(format!("tool '{tool_name}' command part {index}"), part);
                }
            }
            for (key, binding) in spec.default_inputs.value() {
                match binding {
                    InputBinding::String(value) => {
                        check(format!("tool '{tool_name}' default input '{key}'"), value);
                    }
                    InputBinding::Vec(values) => {
                        for (index, value) in values.iter().enumerate() {
                            check(
                                format!("tool '{tool_name}' default input '{key}[{index}]'"),
                                value,
                            );
                        }
                    }
                }
            }
        }

        for workflow in self.workflows.value() {
            for step in workflow.steps.value() {
                for (key, binding) in step.inputs.value() {
                    match binding {
                        InputBinding::String(value) => {
                            check(
                                format!(
                                    "workflow '{}' step '{}' input '{key}'",
                                    workflow.name, step.id
                                ),
                                value,
                            );
                        }
                        InputBinding::Vec(values) => {
                            for (index, value) in values.iter().enumerate() {
                                check(
                                    format!(
                                        "workflow '{}' step '{}' input '{key}[{index}]'",
                                        workflow.name, step.id
                                    ),
                                    value,
                                );
                            }
                        }
                    }
                }
            }
        }

        drop(check);

        if errors.is_empty() {
            Ok(())
        } else {
            Err(ConductorError::Workflow(format!(
                "malformed template string: {}",
                errors.join("; ")
            )))
        }
    }

    /// Resolves the strategy a tool's payload is staged by.
    ///
    /// A tool that states a strategy gets it; a tool that inherits takes the
    /// document's `provisioned_tools.payload_staging_strategy`, which is
    /// `in_place` when the document states no default.
    #[must_use]
    pub(crate) fn effective_payload_staging(&self, spec: &ToolSpec) -> PayloadStaging {
        spec.runtime.value().payload_staging.value().resolve(
            *self.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        )
    }

    /// Validates that every tool whose payload staging reads a payload
    /// directory can derive one.
    ///
    /// The directory is derived from the tools root and the conductor tool id,
    /// so the only structural failure here is an id that yields no directory
    /// segment at all. Whether the derived directory exists is judged where the
    /// payload is staged, by the step worker, not at document load.
    ///
    /// `copy` needs no payload directory, and a tool with no content map
    /// stages nothing, so both pass.
    ///
    /// # Errors
    ///
    /// Returns [`ConductorError::Workflow`] listing every tool whose resolved
    /// strategy needs a payload directory it cannot derive.
    pub(crate) fn validate_payload_staging_invariant(&self) -> Result<(), ConductorError> {
        let mut unusable: Vec<String> = Vec::new();

        for (tool_name, spec) in self.tools.value() {
            let staging = self.effective_payload_staging(spec);
            let needs_payload = matches!(
                staging,
                crate::config::PayloadStaging::InPlace | crate::config::PayloadStaging::HardLink
            );
            if needs_payload
                && !spec.runtime.value().content_map.value().is_empty()
                && crate::provision::helpers::sanitize_tool_id(tool_name).is_empty()
            {
                unusable.push(format!(
                    "tool '{tool_name}' stages its payload by '{}' but its tool id yields no payload directory",
                    staging.as_str()
                ));
            }
        }

        if unusable.is_empty() {
            Ok(())
        } else {
            Err(ConductorError::Workflow(format!(
                "document stages payloads without a usable payload directory: {}",
                unusable.join("; ")
            )))
        }
    }

    /// Validates that builtin tool specs do not restate the input contract.
    ///
    /// Builtin input names, kinds, and defaults are owned by the builtin
    /// registry (`tools/mod.rs`). A document that declares them forks the
    /// contract from the registry.
    pub(crate) fn validate_builtin_tool_contracts(&self) -> Result<(), ConductorError> {
        let mut errors: Vec<String> = Vec::new();
        for (tool_name, spec) in self.tools.value() {
            let super::ToolKindSpec::Builtin { builtin_id } = &spec.kind else {
                continue;
            };
            if !spec.inputs.value().is_empty() {
                errors.push(format!(
                    "builtin tool '{tool_name}' ({builtin_id}) declares `inputs`; builtin input contract is owned by the builtin registry"
                ));
            }
            if !spec.default_inputs.value().is_empty() {
                errors.push(format!(
                    "builtin tool '{tool_name}' ({builtin_id}) declares `default_inputs`; builtin input contract is owned by the builtin registry"
                ));
            }
        }
        if errors.is_empty() { Ok(()) } else { Err(ConductorError::Workflow(errors.join("; "))) }
    }

    /// Validates that step input bindings match the declared tool input kinds.
    ///
    /// A scalar bound to a `string_list`-declared input is an error; an array
    /// bound to a non-`string_list` declared input is an error. Bindings for
    /// inputs not declared by the tool are not constrained here.
    ///
    /// Builtin declared input kinds come from the builtin registry; executable
    /// declared input kinds come from the tool spec.
    pub(crate) fn validate_step_input_bindings(&self) -> Result<(), ConductorError> {
        fn declared_kind(
            spec: &super::ToolSpec,
            input_name: &str,
        ) -> Option<crate::config::ToolInputKind> {
            match &spec.kind {
                super::ToolKindSpec::Builtin { builtin_id } => {
                    crate::tools::builtin_input_specs(builtin_id).and_then(|inputs| {
                        inputs.iter().find(|(name, _)| *name == input_name).map(|(_, i)| i.kind)
                    })
                }
                super::ToolKindSpec::Executable { .. } => {
                    spec.inputs.value().get(input_name).map(|i| *i.kind.value())
                }
            }
        }

        let mut errors: Vec<String> = Vec::new();

        for workflow in self.workflows.value() {
            for step in workflow.steps.value() {
                if let Some(tool_spec) = self.tools.value().get(&step.tool) {
                    for (input_name, binding) in step.inputs.value() {
                        if let Some(kind) = declared_kind(tool_spec, input_name) {
                            match (&kind, binding) {
                                (
                                    crate::config::ToolInputKind::StringList,
                                    InputBinding::String(_),
                                ) => {
                                    errors.push(format!(
                                        "workflow '{}' step '{}' input '{}' is bound as a scalar string but the tool declares it as string_list",
                                        workflow.name, step.id, input_name
                                    ));
                                }
                                (kind, InputBinding::Vec(_))
                                    if !matches!(
                                        kind,
                                        crate::config::ToolInputKind::StringList
                                    ) =>
                                {
                                    errors.push(format!(
                                        "workflow '{}' step '{}' input '{}' is bound as an array but the tool declares it as {:?}",
                                        workflow.name, step.id, input_name, kind
                                    ));
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
        }

        for (tool_name, tool_spec) in self.tools.value() {
            for (input_name, binding) in tool_spec.default_inputs.value() {
                if let Some(kind) = declared_kind(tool_spec, input_name) {
                    match (&kind, binding) {
                        (crate::config::ToolInputKind::StringList, InputBinding::String(_)) => {
                            errors.push(format!(
                                "tool '{tool_name}' default input '{input_name}' is bound as a scalar string but the tool declares it as string_list"
                            ));
                        }
                        (kind, InputBinding::Vec(_))
                            if !matches!(kind, crate::config::ToolInputKind::StringList) =>
                        {
                            errors.push(format!(
                                "tool '{tool_name}' default input '{input_name}' is bound as an array but the tool declares it as {kind:?}"
                            ));
                        }
                        _ => {}
                    }
                }
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(ConductorError::Workflow(format!(
                "step/tool input binding shape does not match declared input kind: {}",
                errors.join("; ")
            )))
        }
    }
}

/// One place in the document that names a CAS hash.
///
/// [`NickelDocument::named_external_data_hashes`] yields these in document
/// order, so the invariant's rejection and a removal's keep-check read the same
/// surfaces.
struct NamedExternalDataHash {
    /// Where the hash is named, worded so an error points at the value to fix.
    location: String,
    /// How the hash was named, which decides how a rejection words it.
    kind: NamedHashKind,
    /// The CAS hash the surface names.
    hash: Hash,
}

/// The shape that named a hash.
#[derive(Clone, Copy)]
enum NamedHashKind {
    /// A tool `runtime.content_map` value, the payload the tool runs on.
    ContentMap,
    /// An input value that *is* a hash, which a builtin such as `import`
    /// consumes as one.
    InputHash,
    /// A `${external_data.<hash>}` reference.
    Reference,
}

/// Records every hash an input binding names at `location`.
///
/// A scalar binding names at `location`; an array's elements name at
/// `location[index]`, which is how a rejection points at one element.
fn push_named_input(
    location: String,
    binding: &InputBinding,
    named: &mut Vec<NamedExternalDataHash>,
) {
    match binding {
        InputBinding::String(value) => push_named_input_value(location, value, named),
        InputBinding::Vec(values) => {
            for (index, value) in values.iter().enumerate() {
                push_named_input_value(format!("{location}[{index}]"), value, named);
            }
        }
    }
}

/// Records what one input value names: its references, then the hash it spells
/// itself.
///
/// A value that is both reads as a reference first, the order the invariant has
/// always listed them in.
fn push_named_input_value(location: String, value: &str, named: &mut Vec<NamedExternalDataHash>) {
    push_named_references(&location, value, named);
    let trimmed = value.trim();
    if let Ok(hash) = trimmed.parse::<Hash>() {
        named.push(NamedExternalDataHash { location, kind: NamedHashKind::InputHash, hash });
    }
}

/// Records every `${external_data.<hash>}` reference one value makes.
fn push_named_references(location: &str, value: &str, named: &mut Vec<NamedExternalDataHash>) {
    for hash in external_data_reference_hashes(value) {
        named.push(NamedExternalDataHash {
            location: location.to_string(),
            kind: NamedHashKind::Reference,
            hash,
        });
    }
}

/// Returns true when one external-data description marks managed tool content.
#[must_use]
pub fn is_tool_content_description(description: Option<&str>) -> bool {
    description.is_some_and(|text| text.starts_with(MANAGED_TOOL_CONTENT_DESCRIPTION_PREFIX))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mediapm_cas::Hash;

    use super::*;
    use crate::config::{
        ConfigPayloadStaging, PayloadStaging, ToolRuntime, ToolSpec, WorkflowStepSpec,
    };

    /// One workflow with a single step whose inputs are the given pairs.
    ///
    /// Steps are the surface the input-side rules are about: a bare hash input
    /// and a `${external_data.<hash>}` reference both reach the document through
    /// one. Tests that need a hash named outside a step build the tool or the
    /// command part they want instead.
    fn workflow_with_inputs(inputs: &[(&str, &str)]) -> WorkflowSpec {
        WorkflowSpec {
            name: "default".to_string(),
            steps: mediapm_utils::value::Resolved::Explicit(vec![WorkflowStepSpec {
                id: "s1".to_string(),
                tool: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(
                    inputs
                        .iter()
                        .map(|(key, value)| {
                            ((*key).to_string(), super::InputBinding::String((*value).to_string()))
                        })
                        .collect(),
                ),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StepRuntime {
                        max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                    },
                )),
                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            }]),
            ..WorkflowSpec::default()
        }
    }

    /// One document carrying a single workflow step with the given inputs and
    /// the given `external_data` declarations.
    fn document_with_step_inputs(inputs: &[(&str, &str)], declared: &[Hash]) -> NickelDocument {
        NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
            workflows: mediapm_utils::value::Resolved::Explicit(vec![workflow_with_inputs(inputs)]),
            runtime: mediapm_utils::value::Resolved::Explicit(ConductorRuntimeConfig::default()),
            external_data: mediapm_utils::value::Resolved::Explicit(
                declared
                    .iter()
                    .map(|hash| {
                        (
                            *hash,
                            super::super::ExternalDataEntry {
                                description: mediapm_utils::value::Resolved::Explicit(None),
                                save_mode: mediapm_utils::value::Resolved::Explicit(
                                    crate::state::OutputSaveMode::Saved,
                                ),
                            },
                        )
                    })
                    .collect(),
            ),
        }
    }

    /// Verifies `collect_config_content_hashes` collects hashes from tool
    /// content maps and external data entries.
    #[test]
    fn collect_config_content_hashes_finds_referenced_hashes() {
        let hash_a = Hash::from_content(b"payload-a");
        let hash_b = Hash::from_content(b"payload-b");

        let tools = BTreeMap::from([
            (
                "tool-a".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Executable {
                        command: vec!["tool-a".to_string()],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    name: "tool-a".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
                            ("file-a.bin".to_string(), hash_a.to_string()),
                            ("file-b.bin".to_string(), hash_b.to_string()),
                        ])),
                        ..ToolRuntime::default()
                    }),
                },
            ),
            (
                "tool-b".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Executable {
                        command: vec!["tool-b".to_string()],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    name: "tool-b".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "file-c.bin".to_string(),
                            hash_a.to_string(),
                        )])),
                        ..ToolRuntime::default()
                    }),
                },
            ),
        ]);

        let hashes = collect_config_content_hashes(&tools, &BTreeMap::new());
        assert!(hashes.contains(&hash_a));
        assert!(hashes.contains(&hash_b));
        assert_eq!(hashes.len(), 2);
    }

    /// Verifies `collect_config_content_hashes` skips non-hash values.
    #[test]
    fn collect_config_content_hashes_skips_inline_values() {
        let tools = BTreeMap::from([(
            "echo".to_string(),
            ToolSpec {
                version: mediapm_utils::value::Resolved::Explicit(None),
                kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
                name: "echo".to_string(),
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                    content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                        "payload.txt".to_string(),
                        "not-a-hash".to_string(),
                    )])),
                    ..ToolRuntime::default()
                }),
            },
        )]);

        let hashes = collect_config_content_hashes(&tools, &BTreeMap::new());
        assert!(hashes.is_empty());
    }

    /// Verifies `is_tool_content_description` matches the expected prefix.
    #[test]
    fn is_tool_content_description_matches_prefix() {
        assert!(is_tool_content_description(Some(
            "managed tool content CAS root for 00000000000000000000000000000000"
        )));
        assert!(!is_tool_content_description(Some("user-provided content")));
        assert!(!is_tool_content_description(None));
    }

    /// Verifies `NickelDocument::default` produces an empty document.
    #[test]
    fn nickel_document_default_is_empty() {
        let doc = NickelDocument::default();
        assert!(doc.tools.value().is_empty());
        assert_eq!(doc.workflows.value().len(), 0, "a default document declares no workflows");
    }

    /// Verifies `validate_external_data_invariant` passes when all
    /// content-map hashes have matching `external_data` entries.
    #[test]
    fn validate_external_data_invariant_passes_when_all_hashes_covered() {
        let hash_a = Hash::from_content(b"payload-a");
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "tool-a".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Executable {
                        command: vec!["tool-a".to_string()],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    name: "tool-a".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "file.bin".to_string(),
                            hash_a.to_string(),
                        )])),
                        ..ToolRuntime::default()
                    }),
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig::default(),
            ),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                hash_a,
                super::super::ExternalDataEntry {
                    description: mediapm_utils::value::Resolved::Explicit(Some(
                        "test payload".to_string(),
                    )),
                    save_mode: mediapm_utils::value::Resolved::Explicit(
                        crate::state::OutputSaveMode::Saved,
                    ),
                },
            )])),
        };

        assert!(doc.validate_external_data_invariant().is_ok());
    }

    /// Verifies `validate_external_data_invariant` fails when a tool's
    /// `content_map` references a hash not declared in `external_data`.
    #[test]
    fn validate_external_data_invariant_rejects_missing_hash() {
        let hash_a = Hash::from_content(b"payload-a");
        let hash_b = Hash::from_content(b"payload-b");
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "tool-a".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Executable {
                        command: vec!["tool-a".to_string()],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    name: "tool-a".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
                            ("file-a.bin".to_string(), hash_a.to_string()),
                            ("file-b.bin".to_string(), hash_b.to_string()),
                        ])),
                        ..ToolRuntime::default()
                    }),
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig::default(),
            ),
            // Only hash_a is declared — hash_b is missing.
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                hash_a,
                super::super::ExternalDataEntry {
                    description: mediapm_utils::value::Resolved::Explicit(Some(
                        "test payload".to_string(),
                    )),
                    save_mode: mediapm_utils::value::Resolved::Explicit(
                        crate::state::OutputSaveMode::Saved,
                    ),
                },
            )])),
        };

        let err = doc.validate_external_data_invariant().unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("not in external_data"), "error should mention missing hash: {msg}");
        assert!(msg.contains(hash_b.to_string().as_str()), "error should mention hash_b: {msg}");
    }

    /// Verifies `validate_external_data_invariant` ignores non-hash
    /// `content_map` values (inline descriptions, base64).
    #[test]
    fn validate_external_data_invariant_skips_non_hash_values() {
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "echo".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
                    name: "echo".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "payload.txt".to_string(),
                            "not-a-hash".to_string(),
                        )])),
                        ..ToolRuntime::default()
                    }),
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig::default(),
            ),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        };

        assert!(doc.validate_external_data_invariant().is_ok());
    }

    /// Verifies `validate_external_data_invariant` fails when a step input
    /// names a hash through `${external_data.<hash>}` without declaring it.
    #[test]
    fn validate_external_data_invariant_rejects_undeclared_template_reference() {
        let hash_a = Hash::from_content(b"payload-a");
        let reference = format!("${{external_data.{hash_a}}}");
        let doc = document_with_step_inputs(&[("text", reference.as_str())], &[]);

        let err = doc.validate_external_data_invariant().unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("not in external_data"), "error should state the invariant: {msg}");
        assert!(msg.contains(hash_a.to_string().as_str()), "error should name the hash: {msg}");
        assert!(
            msg.contains("workflow 'default' step 's1' input 'text'"),
            "error should name the input that carried the reference: {msg}"
        );
    }

    /// Verifies `validate_external_data_invariant` fails when a step input *is*
    /// a CAS hash the document does not declare.
    ///
    /// This is the import builtin's shape: it reads its payload by hash from an
    /// input value, so the value is a CAS reference even though it carries no
    /// template syntax.
    #[test]
    fn validate_external_data_invariant_rejects_undeclared_bare_hash_input() {
        let hash_a = Hash::from_content(b"payload-a");
        let doc = document_with_step_inputs(&[("hash", hash_a.to_string().as_str())], &[]);

        let err = doc.validate_external_data_invariant().unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("not in external_data"), "error should state the invariant: {msg}");
        assert!(msg.contains(hash_a.to_string().as_str()), "error should name the hash: {msg}");
        assert!(
            msg.contains("workflow 'default' step 's1' input 'hash'"),
            "error should name the input that carried the hash: {msg}"
        );
    }

    /// Verifies both input-side shapes pass once the hash is declared.
    #[test]
    fn validate_external_data_invariant_passes_when_input_hashes_are_declared() {
        let hash_a = Hash::from_content(b"payload-a");
        let reference = format!("${{external_data.{hash_a}}}");
        let doc = document_with_step_inputs(
            &[("text", reference.as_str()), ("hash", hash_a.to_string().as_str())],
            &[hash_a],
        );

        assert!(doc.validate_external_data_invariant().is_ok());
    }

    /// Verifies `names_external_data_hash` reads every surface the invariant
    /// rejects: a hash named anywhere the invariant reports is one a removal
    /// keeps.
    ///
    /// The two readers share [`NickelDocument::named_external_data_hashes`],
    /// and this pins each surface so a future split of that list fails here
    /// rather than retiring a still-named declaration at removal time.
    #[test]
    fn names_external_data_hash_agrees_with_the_invariant_on_every_surface() {
        let hash_a = Hash::from_content(b"payload-a");
        let reference = format!("${{external_data.{hash_a}}}");
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "tool-a".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Executable {
                        command: vec![reference.clone()],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    name: "tool-a".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
                        ("bare".to_string(), InputBinding::String(hash_a.to_string())),
                        ("ref".to_string(), InputBinding::String(reference.clone())),
                    ])),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "file.bin".to_string(),
                            hash_a.to_string(),
                        )])),
                        ..ToolRuntime::default()
                    }),
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(vec![workflow_with_inputs(&[
                ("bare", hash_a.to_string().as_str()),
                ("ref", reference.as_str()),
            ])]),
            runtime: mediapm_utils::value::Resolved::Explicit(ConductorRuntimeConfig::default()),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        };

        assert!(doc.names_external_data_hash(hash_a));
        assert!(!doc.names_external_data_hash(Hash::from_content(b"absent")));
        let err = doc.validate_external_data_invariant().unwrap_err();
        let msg = format!("{err}");
        for location in [
            "tool 'tool-a' content_map entry 'file.bin'",
            "workflow 'default' step 's1' input 'bare'",
            "workflow 'default' step 's1' input 'ref'",
            "tool 'tool-a' command part 0",
            "tool 'tool-a' default input 'bare'",
            "tool 'tool-a' default input 'ref'",
        ] {
            assert!(msg.contains(location), "{location} should be rejected: {msg}");
        }
    }

    /// Verifies a tool's default input is held to the same rule as a step's own.
    ///
    /// A step that omits the key inherits the default, so the default names the
    /// hash just as directly as the step would have.
    #[test]
    fn validate_external_data_invariant_rejects_undeclared_default_input() {
        let hash_a = Hash::from_content(b"payload-a");
        let reference = format!("${{external_data.{hash_a}}}");
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "echo".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
                    name: "echo".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                        "text".to_string(),
                        InputBinding::String(reference),
                    )])),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime::default()),
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(ConductorRuntimeConfig::default()),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        };

        let err = doc.validate_external_data_invariant().unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("tool 'echo' default input 'text'"),
            "error should name the default input that carried the reference: {msg}"
        );
        assert!(msg.contains(hash_a.to_string().as_str()), "error should name the hash: {msg}");
    }

    /// Verifies a reference that carries a post-processing selector is checked
    /// by the hash it reads, not by the selector text after it.
    ///
    /// The engine strips `:file(…)` before it resolves the base reference, so
    /// `${external_data.<hash>:file(name)}` reads those bytes out of CAS and the
    /// GC must keep them.
    #[test]
    fn validate_external_data_invariant_rejects_selector_carrying_reference() {
        let hash_a = Hash::from_content(b"payload-a");
        let reference = format!("${{external_data.{hash_a}:file(payload.bin)}}");
        let doc = document_with_step_inputs(&[("text", reference.as_str())], &[]);

        let err = doc.validate_external_data_invariant().unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains(hash_a.to_string().as_str()),
            "error should name the hash the reference reads, not the selector text: {msg}"
        );
    }

    /// Verifies the same reference passes once the hash it reads is declared.
    #[test]
    fn validate_external_data_invariant_accepts_declared_selector_carrying_reference() {
        let hash_a = Hash::from_content(b"payload-a");
        let reference = format!("${{external_data.{hash_a}:file(payload.bin)}}");
        let doc = document_with_step_inputs(&[("text", reference.as_str())], &[hash_a]);

        doc.validate_external_data_invariant().expect("a declared selector reference is rooted");
    }

    /// Verifies a reference inside a tool command part is checked.
    ///
    /// Command parts are interpolated before the process runs, so a reference
    /// there reads CAS exactly as an input does.
    #[test]
    fn validate_external_data_invariant_rejects_undeclared_command_part_reference() {
        let hash_a = Hash::from_content(b"payload-a");
        let reference = format!("${{external_data.{hash_a}}}");
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "probe".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Executable {
                        command: vec!["probe".to_string(), reference],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    name: "probe".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime::default()),
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(ConductorRuntimeConfig::default()),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        };

        let err = doc.validate_external_data_invariant().unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("tool 'probe' command part 1"),
            "error should name the command part that carried the reference: {msg}"
        );
        assert!(msg.contains(hash_a.to_string().as_str()), "error should name the hash: {msg}");
    }

    /// Verifies a command part that merely spells out a hash is not treated as a
    /// CAS read.
    ///
    /// Only an input value is read as a hash, by a builtin such as `import`; a
    /// command part is an argument, and requiring a declaration for every hex
    /// string a command mentions would reject documents that name no bytes.
    #[test]
    fn validate_external_data_invariant_ignores_bare_hash_command_parts() {
        let hash_a = Hash::from_content(b"payload-a");
        let doc = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "probe".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Executable {
                        command: vec!["probe".to_string(), hash_a.to_string()],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    name: "probe".to_string(),
                    inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime::default()),
                },
            )])),
            workflows: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            runtime: mediapm_utils::value::Resolved::Explicit(ConductorRuntimeConfig::default()),
            external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
        };

        doc.validate_external_data_invariant()
            .expect("a bare hash argument names no bytes the engine reads");
    }

    /// Verifies a reference inside a conditional branch is checked.
    ///
    /// The resolver picks a branch at run time and wraps a branch that names a
    /// reference, so either branch can read CAS and both have to be declared.
    #[test]
    fn validate_external_data_invariant_rejects_reference_in_conditional_branch() {
        let hash_a = Hash::from_content(b"payload-a");
        let reference =
            format!("${{*inputs.probe ? external_data.{hash_a}:file(payload.bin) | ''}}");
        let doc = document_with_step_inputs(&[("text", reference.as_str())], &[]);

        let err = doc.validate_external_data_invariant().unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains(hash_a.to_string().as_str()),
            "error should name the hash the branch reads: {msg}"
        );
    }

    /// Verifies an escaped reference names nothing, because the resolver reads it
    /// as literal text.
    #[test]
    fn validate_external_data_invariant_ignores_escaped_reference() {
        let hash_a = Hash::from_content(b"payload-a");
        let reference = format!("\\${{external_data.{hash_a}}}");
        let doc = document_with_step_inputs(&[("text", reference.as_str())], &[]);

        doc.validate_external_data_invariant()
            .expect("an escaped reference is literal text, not a CAS read");
    }

    /// Verifies `collect_config_content_hashes` returns an empty set for empty inputs.
    #[test]
    fn collect_config_content_hashes_empty_tools() {
        let hashes = collect_config_content_hashes(&BTreeMap::new(), &BTreeMap::new());
        assert!(hashes.is_empty());
    }

    /// Verifies `collect_config_content_hashes` deduplicates the same hash across tools.
    #[test]
    fn collect_config_content_hashes_deduplicates_across_tools() {
        let hash_a = Hash::from_content(b"same-payload");
        let tools =
            BTreeMap::from([
                (
                    "tool-a".to_string(),
                    ToolSpec {
                        version: mediapm_utils::value::Resolved::Explicit(None),
                        kind: ToolKindSpec::Executable {
                            command: vec!["tool-a".to_string()],
                            env_vars: BTreeMap::new(),
                            success_codes: vec![0],
                        },
                        name: "tool-a".to_string(),
                        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from(
                                [("file.bin".to_string(), hash_a.to_string())],
                            )),
                            ..ToolRuntime::default()
                        }),
                    },
                ),
                (
                    "tool-b".to_string(),
                    ToolSpec {
                        version: mediapm_utils::value::Resolved::Explicit(None),
                        kind: ToolKindSpec::Executable {
                            command: vec!["tool-b".to_string()],
                            env_vars: BTreeMap::new(),
                            success_codes: vec![0],
                        },
                        name: "tool-b".to_string(),
                        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        default_inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::value::Resolved::Explicit(BTreeMap::from(
                                [("other.bin".to_string(), hash_a.to_string())],
                            )),
                            ..ToolRuntime::default()
                        }),
                    },
                ),
            ]);
        let hashes = collect_config_content_hashes(&tools, &BTreeMap::new());
        assert_eq!(hashes.len(), 1);
    }

    /// Verifies `collect_config_content_hashes` includes external-data keys.
    #[test]
    fn collect_config_content_hashes_includes_external_data_keys() {
        let hash_a = Hash::from_content(b"external-payload");
        let external_data = BTreeMap::from([(
            hash_a,
            super::super::ExternalDataEntry {
                description: mediapm_utils::value::Resolved::Explicit(Some(
                    "external data".to_string(),
                )),
                save_mode: mediapm_utils::value::Resolved::Explicit(
                    crate::state::OutputSaveMode::Saved,
                ),
            },
        )]);
        let hashes = collect_config_content_hashes(&BTreeMap::new(), &external_data);
        assert_eq!(hashes.len(), 1);
        assert!(hashes.contains(&hash_a));
    }

    /// A tool's declared output captures reach the unified spec.
    ///
    /// They are the defaults the step worker merges under a step's own
    /// declarations before capturing, so a bridge that dropped them would
    /// leave every tool-level capture inert and a step that reuses another
    /// step's work unable to find the names it binds.
    #[test]
    fn to_unified_carries_a_tools_declared_output_captures() {
        let content = super::super::OutputCaptureSpec {
            name: "content".to_string(),
            capture: crate::config::CaptureKind::parse_token("file:out.mkv")
                .expect("valid capture"),
            ..super::super::OutputCaptureSpec::default()
        };
        let document = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "ffmpeg".to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Builtin { builtin_id: "ffmpeg@v1".to_string() },
                    name: "ffmpeg".to_string(),
                    outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                        "content".to_string(),
                        content.clone(),
                    )])),
                    ..ToolSpec::default()
                },
            )])),
            ..NickelDocument::default()
        };

        let unified = document.to_unified();

        assert_eq!(
            unified.tools["ffmpeg"].outputs.get("content"),
            Some(&content),
            "a tool's declared capture defaults must reach the unified spec",
        );
    }

    /// One executable tool spec carrying `env_vars` and inheriting the names in
    /// `inherited_env_vars` from the host.
    ///
    /// The two environment surfaces sit on different records — the literal
    /// values on the kind, the inherited names on the runtime — so a test that
    /// needs both states them on one spec here rather than at each call site.
    fn executable_tool(
        name: &str,
        env_vars: BTreeMap<String, String>,
        inherited_env_vars: Vec<String>,
    ) -> ToolSpec {
        ToolSpec {
            version: mediapm_utils::value::Resolved::Explicit(None),
            kind: ToolKindSpec::Executable {
                command: vec![name.to_string()],
                env_vars,
                success_codes: vec![0],
            },
            name: name.to_string(),
            runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                inherited_env_vars: mediapm_utils::value::Resolved::Explicit(inherited_env_vars),
                ..ToolRuntime::default()
            }),
            ..ToolSpec::default()
        }
    }

    /// A tool's own `env_vars` reach the unified spec the step worker reads.
    ///
    /// The document states these values itself, so the field is a statement
    /// about the child's environment rather than a name to copy from the host.
    /// A bridge that drops the map leaves the value in the document and out of
    /// every run: the step spawns its process without the variable and nothing
    /// reports the absence.
    #[test]
    fn a_tools_env_var_name_that_a_child_cannot_be_handed_is_refused_on_decode() {
        // A child's environment cannot express an empty name, a name carrying
        // `=` (which separates name from value, and splits twice on Windows), or
        // a NUL (which fails the spawn with an error naming no document key), so
        // the decode refuses each one instead of writing a key the spawn site
        // would pass through as junk.
        for name in ["", "A=B", "A\0B"] {
            let spec = serde_json::json!({
                "kind": "executable",
                "command": ["ffmpeg"],
                "env_vars": { (name): "value" },
            });
            let error = serde_json::from_value::<ToolKindSpec>(spec)
                .expect_err("a name a child cannot be handed must be refused");
            assert!(
                error.to_string().contains("environment variable name"),
                "the refusal names the surface for {name:?}: {error}"
            );
        }
    }

    /// A document's literal environment value reaches the unified spec.
    #[test]
    fn to_unified_carries_a_tools_literal_env_vars() {
        let document = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "ffmpeg".to_string(),
                executable_tool(
                    "ffmpeg",
                    BTreeMap::from([("FOO".to_string(), "bar".to_string())]),
                    Vec::new(),
                ),
            )])),
            ..NickelDocument::default()
        };

        let unified = document.to_unified();

        assert_eq!(
            unified.tools["ffmpeg"].execution_env_vars.get("FOO"),
            Some(&"bar".to_string()),
            "a tool's declared env var value must reach the process it spawns",
        );
    }

    /// Only a non-empty `env_vars` declaration is the literal half.
    ///
    /// An empty declaration means "inherit this name" (platform or host), so it
    /// must stay out of `literal_env_vars` — the map key derivation reads —
    /// while `execution_env_vars` still carries the name for template
    /// resolution. Keying a name the document did not fix would let the host's
    /// value for it move the key later.
    #[test]
    fn to_unified_carries_only_non_empty_env_vars_as_literal_env_vars() {
        let document = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                "ffmpeg".to_string(),
                executable_tool(
                    "ffmpeg",
                    BTreeMap::from([
                        ("FOO".to_string(), "bar".to_string()),
                        ("MEDIAPM_T3_INHERITED_ONE".to_string(), String::new()),
                    ]),
                    Vec::new(),
                ),
            )])),
            ..NickelDocument::default()
        };

        let unified = document.to_unified();

        assert_eq!(
            unified.tools["ffmpeg"].literal_env_vars,
            BTreeMap::from([("FOO".to_string(), "bar".to_string())]),
            "only a non-empty declaration is deterministic key material; the empty \
             name stays inherited and must not enter the literal map",
        );
        assert!(
            unified.tools["ffmpeg"].execution_env_vars.contains_key("MEDIAPM_T3_INHERITED_ONE"),
            "the inherited name is still present for template resolution, resolved to \
             the host's value or empty",
        );
    }

    /// A v1 document whose `tool_configs` states an environment value for an
    /// executable tool.
    ///
    /// `runtime` is required by the v1 envelope contract, so the fixture
    /// carries it even though the value under test lives on `tool_configs`.
    const V1_DOC_WITH_TOOL_CONFIG_ENV: &str = r#"{
    version = 1,
    runtime = {},
    tool_configs = {
        "ffmpeg" = {
            env_vars = { FFMPEG_HOME = "/opt/ffmpeg" },
        },
    },
    tools = {
        "ffmpeg" = { kind = "executable", command = ["ffmpeg"] },
    },
    workflows = {},
    external_data = {},
}"#;

    /// A v1 document whose `tool_configs` states an identity pair — a value
    /// that repeats the key — beside a plain literal.
    ///
    /// The identity pair is the spelling the down-hop writes for an inherited
    /// host name (`migrate_v2_to_v1` in `v1.ncl` folds
    /// `runtime.inherited_env_vars` into `{ name = name }`), so a document
    /// that came back from a down-hop carries one without the user ever
    /// writing it.
    const V1_DOC_WITH_IDENTITY_TOOL_CONFIG_ENV: &str = r#"{
    version = 1,
    runtime = {},
    tool_configs = {
        "ffmpeg" = {
            env_vars = {
                FFMPEG_HOME = "FFMPEG_HOME",
                MEDIAPM_TEST_TOOL_CONFIG_LITERAL = "/opt/ffmpeg-log",
            },
        },
    },
    tools = {
        "ffmpeg" = { kind = "executable", command = ["ffmpeg"] },
    },
    workflows = {},
    external_data = {},
}"#;

    /// A v1 document stating one environment variable on both of the v1
    /// surfaces, plus one stated only on `tool_configs`.
    ///
    /// The two surfaces have to fold into a single literal map, and the two
    /// halves pin opposite sides of that fold: the shared name shows which
    /// surface wins, the config-only name shows the other surface still lands
    /// rather than being reduced to a name read back from the host.
    const V1_DOC_WITH_DUPLICATED_ENV: &str = r#"{
    version = 1,
    runtime = {},
    tool_configs = {
        "ffmpeg" = {
            env_vars = {
                FFMPEG_HOME = "/opt/from-tool-config",
                MEDIAPM_TEST_TOOL_CONFIG_ONLY = "/opt/from-tool-config-only",
            },
        },
    },
    tools = {
        "ffmpeg" = {
            kind = "executable",
            command = ["ffmpeg"],
            env_vars = { FFMPEG_HOME = "/opt/from-tools" },
        },
    },
    workflows = {},
    external_data = {},
}"#;

    /// A v1 document's `tool_configs.<tool>.env_vars` value reaches the
    /// unified spec the step worker reads.
    ///
    /// The up-hop used to keep only the key, so the document's own value
    /// became a name copied back from the host and no run ever saw what the
    /// document said. The unified spec is the surface the spawn reads, so this
    /// pins migrate → decode → unify rather than one hop of it.
    #[test]
    fn to_unified_carries_a_migrated_tool_config_env_value() {
        let document =
            super::super::versions::decode_document(V1_DOC_WITH_TOOL_CONFIG_ENV.as_bytes())
                .expect("a v1 document stating a tool_configs env value must migrate");

        let unified = document.to_unified();

        assert_eq!(
            unified.tools["ffmpeg"].execution_env_vars.get("FFMPEG_HOME"),
            Some(&"/opt/ffmpeg".to_string()),
            "the document's own value must reach the process, not a name copied from the host",
        );
    }

    /// An identity pair from `tool_configs` never reaches the executable's
    /// env map, while a plain value on the same map still lands.
    ///
    /// The pair is the down-hop's encoding of an inherited host name, not a
    /// literal the document asked for: folding it as one would spawn the child
    /// with the variable set to its own name — a value no document stated —
    /// instead of leaving the name to the child's normal inheritance, where
    /// the resolved environment carries the host value for names left to
    /// inheritance, and `set_child_environment` applies that whitelist at
    /// spawn. The plain value beside it pins that the skip is
    /// keyed on the pair repeating its key, not on the surface being
    /// `tool_configs`.
    #[test]
    fn to_unified_skips_a_tool_config_identity_pair_and_keeps_a_literal() {
        let document = super::super::versions::decode_document(
            V1_DOC_WITH_IDENTITY_TOOL_CONFIG_ENV.as_bytes(),
        )
        .expect("a v1 document stating an identity pair must migrate");

        let unified = document.to_unified();

        assert_eq!(
            unified.tools["ffmpeg"].execution_env_vars.get("FFMPEG_HOME"),
            None,
            "an identity pair must not run the child with the variable set to its own name",
        );
        assert_eq!(
            unified.tools["ffmpeg"].execution_env_vars.get("MEDIAPM_TEST_TOOL_CONFIG_LITERAL"),
            Some(&"/opt/ffmpeg-log".to_string()),
            "a plain tool_configs value must still land as the document's literal",
        );
    }

    /// The two v1 environment surfaces fold into one literal map, with the
    /// tool's own value winning the name they share.
    ///
    /// Both surfaces state values, so a name stated on both has to resolve to
    /// one of them rather than to a host copy: `tools.<tool>.env_vars` is the
    /// statement about the tool and wins, while a name stated only on
    /// `tool_configs` still lands as the document's literal.
    #[test]
    fn to_unified_folds_the_two_v1_env_surfaces_with_the_tools_value_winning() {
        let document =
            super::super::versions::decode_document(V1_DOC_WITH_DUPLICATED_ENV.as_bytes())
                .expect("a v1 document stating both environment surfaces must migrate");

        let unified = document.to_unified();
        let resolved = |name: &str| unified.tools["ffmpeg"].execution_env_vars.get(name).cloned();

        assert_eq!(
            resolved("FFMPEG_HOME"),
            Some("/opt/from-tools".to_string()),
            "the tool's own value wins a name the two surfaces share",
        );
        assert_eq!(
            resolved("MEDIAPM_TEST_TOOL_CONFIG_ONLY"),
            Some("/opt/from-tool-config-only".to_string()),
            "a name stated only on tool_configs lands as the document's literal",
        );
    }

    /// The host variable the precedence test installs.
    ///
    /// Named after this module so no other test in the process reads it: the
    /// value stands for whatever the host happens to hold, and a name a sibling
    /// read would make this test's assertion depend on that sibling.
    const PRECEDENCE_ENV_NAME: &str = "MEDIAPM_CONDUCTOR_TEST_ENV_VARS_HOST_VALUE";

    /// A host variable the precedence test never defines.
    ///
    /// The empty-literal case needs a name whose host value is absent, or the
    /// test cannot see the difference between "resolved to the host's value" and
    /// "left as a marker".
    const UNSET_HOST_ENV_NAME: &str = "MEDIAPM_CONDUCTOR_TEST_ENV_VARS_UNSET_HOST_VALUE";

    /// Serializes the tests in this module that mutate the host environment.
    ///
    /// [`NickelDocument::to_unified`] reads the host environment for every name
    /// a document inherits, so a mutation is visible to any test running in this
    /// process at the same time. A `std::sync::Mutex` suffices because these
    /// tests are synchronous and hold the lock across no await point.
    static HOST_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// One host environment value, restored when the guard drops.
    ///
    /// The guard restores the value (or absence) the host had before it was
    /// built, so a panicking assertion cannot leak this test's value into a
    /// later test in the same process. Its holder keeps [`HOST_ENV_LOCK`] for
    /// the guard's whole lifetime and declares the lock first, because locals
    /// drop in reverse order and the restore has to run while the lock is still
    /// held.
    struct HostEnvValue {
        /// Name of the variable this guard installed.
        name: &'static str,
        /// What the variable held before the guard, or `None` for absence.
        previous: Option<std::ffi::OsString>,
    }

    impl HostEnvValue {
        /// Installs `value` as the host's value for `name`.
        fn set(name: &'static str, value: &str) -> Self {
            let previous = std::env::var_os(name);
            // SAFETY: the caller holds HOST_ENV_LOCK for the override window,
            // as this type's documentation requires.
            unsafe { std::env::set_var(name, value) };
            Self { name, previous }
        }
    }

    impl Drop for HostEnvValue {
        /// Restores the value, or the absence, the variable had before.
        fn drop(&mut self) {
            // SAFETY: HOST_ENV_LOCK is still held here; the lock guard is
            // declared before this one and therefore dropped after it.
            unsafe {
                match &self.previous {
                    Some(value) => std::env::set_var(self.name, value),
                    None => std::env::remove_var(self.name),
                }
            }
        }
    }

    /// The document's own value outranks a name inherited from the host, and at
    /// the spawn site an empty value keeps its meaning: inherit the host's
    /// value.
    ///
    /// Both surfaces name one environment variable and the two are not
    /// equivalent: `runtime.inherited_env_vars` copies whatever the host holds,
    /// while `env_vars` states the value the document wants the process to run
    /// with. The literal is the document's own statement, so it is what the
    /// process gets; spelling a literal empty asks for the host's value, so a
    /// key in both places behaves as the literal says.
    #[test]
    fn to_unified_lets_a_literal_env_var_outrank_an_inherited_one() {
        let _lock = HOST_ENV_LOCK.lock().expect("host environment lock");
        let _host = HostEnvValue::set(PRECEDENCE_ENV_NAME, "from-host");
        let document = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
                (
                    "literal".to_string(),
                    executable_tool(
                        "literal",
                        BTreeMap::from([(
                            PRECEDENCE_ENV_NAME.to_string(),
                            "from-document".to_string(),
                        )]),
                        vec![PRECEDENCE_ENV_NAME.to_string()],
                    ),
                ),
                (
                    "empty-literal".to_string(),
                    executable_tool(
                        "empty-literal",
                        BTreeMap::from([(PRECEDENCE_ENV_NAME.to_string(), String::new())]),
                        Vec::new(),
                    ),
                ),
                (
                    "empty-literal-with-inherited-name".to_string(),
                    executable_tool(
                        "empty-literal-with-inherited-name",
                        BTreeMap::from([(PRECEDENCE_ENV_NAME.to_string(), String::new())]),
                        vec![PRECEDENCE_ENV_NAME.to_string()],
                    ),
                ),
                (
                    "empty-literal-with-no-host-value".to_string(),
                    executable_tool(
                        "empty-literal-with-no-host-value",
                        BTreeMap::from([(UNSET_HOST_ENV_NAME.to_string(), String::new())]),
                        Vec::new(),
                    ),
                ),
            ])),
            ..NickelDocument::default()
        };

        let unified = document.to_unified();

        let resolved =
            |tool: &str, name: &str| unified.tools[tool].execution_env_vars.get(name).cloned();
        // The four tools differ only in the two environment surfaces, so one
        // assertion states the whole precedence table: a literal value beats an
        // inherited copy of the host's, an empty literal resolves to the host's
        // value whether or not the same key is also inherited, and an empty
        // literal the host does not define stays empty — the marker the spawn
        // site reads as "leave it unset".
        assert_eq!(
            (
                resolved("literal", PRECEDENCE_ENV_NAME),
                resolved("empty-literal", PRECEDENCE_ENV_NAME),
                resolved("empty-literal-with-inherited-name", PRECEDENCE_ENV_NAME),
                resolved("empty-literal-with-no-host-value", UNSET_HOST_ENV_NAME),
            ),
            (
                Some("from-document".to_string()),
                Some("from-host".to_string()),
                Some("from-host".to_string()),
                Some(String::new()),
            ),
            "a literal outranks an inherited name, and an empty literal means the host's value",
        );
    }

    /// A tool's staging choice is resolved where the executor reads it.
    ///
    /// `to_unified` is the only place a persisted `ConfigPayloadStaging` becomes
    /// the concrete strategy a step runs with, and the unresolved choice cannot
    /// cross that boundary. A tool that names no strategy takes the document's
    /// default; a tool that names one keeps it, whatever the default is. The two
    /// tools differ only in that field, so a resolution against the wrong
    /// operand (the tool's own value where it inherits, or the default where it
    /// states one) fails here rather than in a step that stages its payload the
    /// wrong way.
    #[test]
    fn to_unified_resolves_an_inheriting_tool_against_the_document_default() {
        let tool = |name: &str, staging: ConfigPayloadStaging| {
            (
                name.to_string(),
                ToolSpec {
                    version: mediapm_utils::value::Resolved::Explicit(None),
                    kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
                    name: name.to_string(),
                    runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                        payload_staging: mediapm_utils::Value::Resolved::Explicit(staging),
                        ..ToolRuntime::default()
                    }),
                    ..ToolSpec::default()
                },
            )
        };
        let document = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
                tool("inheriting", ConfigPayloadStaging::Inherit),
                tool("overriding", ConfigPayloadStaging::Copy),
            ])),
            runtime: mediapm_utils::value::Resolved::Explicit(ConductorRuntimeConfig {
                conductor: crate::config::RuntimeConductorConfig {
                    provisioned_tools: crate::config::RuntimeConductorProvisionedToolsConfig {
                        payload_staging_strategy: mediapm_utils::Value::Resolved::Explicit(
                            PayloadStaging::HardLink,
                        ),
                        ..crate::config::RuntimeConductorProvisionedToolsConfig::default()
                    },
                    ..crate::config::RuntimeConductorConfig::default()
                },
                ..ConductorRuntimeConfig::default()
            }),
            ..NickelDocument::default()
        };

        let unified = document.to_unified();

        assert_eq!(
            unified.tools["inheriting"].payload_staging,
            PayloadStaging::HardLink,
            "a tool that states no strategy runs the document's default",
        );
        assert_eq!(
            unified.tools["overriding"].payload_staging,
            PayloadStaging::Copy,
            "a tool that states a strategy keeps it, whatever the default is",
        );
    }

    /// A version declared in the persisted document reaches the unified spec
    /// a workflow row reads, and an undeclared one stays absent.
    ///
    /// The row can only render what the merge carries, so this pins the whole
    /// decode-then-unify path rather than one hop of it.
    #[test]
    fn declared_tool_version_reaches_the_unified_spec() {
        let document = NickelDocument {
            tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
                (
                    "ffmpeg".to_string(),
                    ToolSpec {
                        version: mediapm_utils::value::Resolved::Explicit(Some(
                            "autobuild-2025-07-15+1759500000_N-127260-g7bc3576910".to_string(),
                        )),
                        kind: ToolKindSpec::Executable {
                            command: vec!["ffmpeg".to_string()],
                            env_vars: BTreeMap::new(),
                            success_codes: vec![0],
                        },
                        name: "ffmpeg".to_string(),
                        ..ToolSpec::default()
                    },
                ),
                (
                    "echo".to_string(),
                    ToolSpec {
                        version: mediapm_utils::value::Resolved::Default(None),
                        kind: ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
                        name: "echo".to_string(),
                        ..ToolSpec::default()
                    },
                ),
            ])),
            ..NickelDocument::default()
        };

        let bytes = super::super::versions::encode_document(document.clone())
            .expect("encode document declaring a version");
        let decoded = super::super::versions::decode_document(&bytes).expect("decode document");

        assert_eq!(
            decoded.tools.value()["ffmpeg"].version,
            document.tools.value()["ffmpeg"].version
        );
        assert_eq!(
            decoded.tools.value()["echo"].version,
            mediapm_utils::value::Resolved::Default(None)
        );
        let unified = decoded.to_unified();
        assert_eq!(
            unified.tools["ffmpeg"].version.as_deref(),
            Some("autobuild-2025-07-15+1759500000_N-127260-g7bc3576910")
        );
        assert_eq!(unified.tools["echo"].version, None);
    }

    /// Returns the current host platform key, matching `execution_env_vars_for`.
    fn current_platform() -> &'static str {
        if cfg!(target_os = "windows") {
            "windows"
        } else if cfg!(target_os = "linux") {
            "linux"
        } else if cfg!(target_os = "macos") {
            "macos"
        } else {
            "unknown"
        }
    }

    /// Builds a minimal executable tool spec with no inherited names or
    /// literals.
    fn empty_executable_tool() -> ToolSpec {
        ToolSpec {
            name: "t".to_string(),
            kind: ToolKindSpec::Executable {
                command: vec!["true".to_string()],
                env_vars: BTreeMap::new(),
                success_codes: vec![0],
            },
            ..ToolSpec::default()
        }
    }

    /// An absent `platform_inherited_env_vars` field resolves to the platform
    /// defaults, so the resolver reads host values for the default name list.
    #[test]
    fn execution_env_vars_for_absent_platform_inherited_env_yields_default_list() {
        let doc = NickelDocument::default();
        let env = doc.execution_env_vars_for(&empty_executable_tool());
        // PATH is in every platform's default list and is set in test
        // environments, so the default list must be in effect.
        assert!(
            env.contains_key("PATH"),
            "absent platform_inherited_env_vars must resolve to the default list"
        );
    }

    /// A stated platform list wins over the defaults, and an explicitly empty
    /// array yields an empty environment for that platform.
    #[test]
    fn execution_env_vars_for_stated_list_wins_and_explicit_empty_is_empty() {
        let platform = current_platform();

        // Stated list wins: only PATH is inherited from the platform layer.
        let mut doc = NickelDocument::default();
        let defaults =
            doc.runtime.value().conductor.environment.platform_inherited_env_vars.value().clone();
        let platform_vars = defaults.env_names_for(platform).expect("current platform");
        // Pick a name from the defaults that is not PATH and is unlikely to be
        // contributed by other layers, to prove the stated list replaced the
        // default list rather than being merged into it.
        let other_default = platform_vars
            .iter()
            .find(|name| name.as_str() != "PATH")
            .expect("platform defaults contain more than PATH")
            .clone();
        let mut stated = defaults.clone();
        match platform {
            "windows" => {
                stated.windows =
                    mediapm_utils::Value::Resolved::Explicit(vec!["PATH".to_string()]);
            }
            "linux" => {
                stated.linux = mediapm_utils::Value::Resolved::Explicit(vec!["PATH".to_string()]);
            }
            "macos" => {
                stated.macos = mediapm_utils::Value::Resolved::Explicit(vec!["PATH".to_string()]);
            }
            _ => unreachable!("known platform"),
        }
        doc.runtime.value_mut().conductor.environment.platform_inherited_env_vars =
            mediapm_utils::Value::Resolved::Explicit(stated);
        let env = doc.execution_env_vars_for(&empty_executable_tool());
        assert!(env.contains_key("PATH"), "the stated list must still inherit its names");
        assert!(
            !env.contains_key(&other_default),
            "a name absent from the stated list must not be inherited from the platform defaults"
        );

        // Explicitly empty array yields an empty environment for that platform.
        let mut doc = NickelDocument::default();
        let mut empty =
            doc.runtime.value().conductor.environment.platform_inherited_env_vars.value().clone();
        match platform {
            "windows" => {
                empty.windows = mediapm_utils::Value::Resolved::Explicit(Vec::new());
            }
            "linux" => {
                empty.linux = mediapm_utils::Value::Resolved::Explicit(Vec::new());
            }
            "macos" => {
                empty.macos = mediapm_utils::Value::Resolved::Explicit(Vec::new());
            }
            _ => unreachable!("known platform"),
        }
        doc.runtime.value_mut().conductor.environment.platform_inherited_env_vars =
            mediapm_utils::Value::Resolved::Explicit(empty);
        let env = doc.execution_env_vars_for(&empty_executable_tool());
        assert!(
            env.is_empty(),
            "an explicitly empty platform list must yield an empty environment when no other layer contributes"
        );
    }
}

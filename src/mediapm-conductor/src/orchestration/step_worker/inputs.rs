//! Step input resolution via template interpolation.

use std::collections::{BTreeMap, BTreeSet};

use mediapm_cas::{CasApi, Hash};

use crate::error::ConductorError;
use crate::instance_key::input_binding_to_string;
use crate::orchestration::protocol::StepExecutionRequest;
// Test-only: `StepOutputs` is referenced solely by the legacy
// `resolve_step_output_refs` shim and its tests.
#[cfg(test)]
use crate::orchestration::protocol::StepOutputs;
use crate::state::ResolvedInput;

use super::template::{TemplateContext, resolve_template};

/// Resolves step inputs from the step's declared inputs + tool defaults
/// using the full template interpolation engine.
pub(super) async fn resolve_step_inputs<C: CasApi + Send + Sync>(
    request: &StepExecutionRequest,
) -> Result<Vec<ResolvedInput>, ConductorError> {
    let tool_spec = request.unified.tools.get(&request.step.tool).ok_or_else(|| {
        ConductorError::Workflow(format!(
            "step '{}' references unknown tool '{}'",
            request.step.id, request.step.tool,
        ))
    })?;

    let mut resolved = Vec::new();

    // Build a TemplateContext from the request.
    let step_inputs_str: BTreeMap<String, String> = request
        .step
        .inputs
        .value()
        .iter()
        .map(|(k, v)| (k.clone(), input_binding_to_string(v)))
        .collect();
    let ctx = TemplateContext::<C> {
        cas: None, // step-workers don't have direct CAS for template resolution
        step_outputs: &request.step_outputs,
        env_vars: &tool_spec.execution_env_vars, // literals and inherited values, as the run sees them
        tokens: &BTreeMap::new(),
        sandbox_dir: None,
        host_os: std::env::consts::OS,
        inputs: &step_inputs_str,
        staged_inputs: None,
        runtime_gate: None,
    };

    // Collect all input keys: the tool spec declares its known input
    // contract, but steps may also bind inputs directly (e.g. builtin steps
    // like import bind `kind`/`hash` without declaring them on the tool
    // spec); union both sets so step-declared bindings are never dropped.
    let mut all_keys: BTreeSet<&String> = tool_spec.inputs.keys().collect();
    all_keys.extend(request.step.inputs.value().keys());

    for key in all_keys {
        let value: String = request
            .step
            .inputs
            .value()
            .get(key)
            .map(input_binding_to_string)
            .or_else(|| tool_spec.default_inputs.get(key).map(input_binding_to_string))
            .unwrap_or_default();

        // Resolve all template references via the full engine.
        let resolved_value = resolve_template(&value, &ctx).await?;

        resolved.push(ResolvedInput { key: key.clone(), value: resolved_value });
    }

    Ok(resolved)
}

/// The value bytes one step's instance key hashes, and the bindings that could
/// not be resolved.
///
/// A binding that raised is reported rather than dropped: the key derived
/// without it is not the step's key, and a caller that cannot tell the
/// difference would match an instance recorded from different work.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InstanceKeyInputValues {
    /// Binding name to the bytes the template resolved to.
    pub values: BTreeMap<String, Vec<u8>>,
    /// Binding name to the reason its template did not resolve.
    ///
    /// The text is the engine's own error, because a reader writes a diagnostic
    /// per input and a name alone cannot say what the engine objected to. It is
    /// never key material: the key derives from [`Self::values`] alone, and a
    /// recorded reason only refuses the match.
    pub unresolved: BTreeMap<String, String>,
}

/// Resolves the values an instance key hashes, the way the step worker resolves
/// them.
///
/// The key of a step is derived twice: once by the worker that runs it, and once
/// by a reader that has only the document and the recorded instances. The two
/// only agree while both hash the same bytes, so the reader calls this function
/// rather than re-implementing resolution: it builds the context
/// `resolve_step_inputs` builds — no store handle, the step's own bindings as
/// `${inputs.…}`, the recorded step outputs as `${step_output.…}`, the host OS
/// as `${context.os}`, and the tool's execution environment — and resolves every
/// binding through the same engine.
///
/// `bindings` is the step's input map merged with the tool's declared defaults,
/// which is the map the worker iterates; `step_inputs` is the step's own map,
/// which is what `${inputs.…}` reads inside a default. `execution_env_vars` is
/// the tool's resolved environment — the same map both worker-side contexts
/// read — so a binding carrying `${env.…}` resolves to identical bytes on both
/// sides or the reader reports the same refusal the worker would meet.
///
/// A binding whose template raises is reported in
/// [`InstanceKeyInputValues::unresolved`] with the engine's own error text
/// instead of being hashed from its unexpanded text.
pub async fn resolve_instance_key_input_values<C: CasApi + Send + Sync>(
    bindings: &BTreeMap<String, String>,
    step_inputs: &BTreeMap<String, String>,
    step_outputs: &BTreeMap<String, BTreeMap<String, Hash>>,
    execution_env_vars: &BTreeMap<String, String>,
) -> InstanceKeyInputValues {
    let tokens = BTreeMap::new();
    let ctx = TemplateContext::<C> {
        cas: None,
        step_outputs,
        env_vars: execution_env_vars,
        tokens: &tokens,
        sandbox_dir: None,
        host_os: std::env::consts::OS,
        inputs: step_inputs,
        staged_inputs: None,
        runtime_gate: None,
    };

    let mut resolved = InstanceKeyInputValues::default();
    for (key, raw_binding) in bindings {
        match resolve_template(raw_binding, &ctx).await {
            Ok(value) => {
                resolved.values.insert(key.clone(), value.into_bytes());
            }
            Err(error) => {
                resolved.unresolved.insert(key.clone(), error.to_string());
            }
        }
    }
    resolved
}

/// Resolves `${step_output[\"<step_id>\"][\"<name>\"]}` references only (legacy).
///
/// Uses regex-based substitution to remain synchronous and runtime-independent.
/// The async [`resolve_step_inputs`] entry point uses the full template engine.
///
/// Test-only: superseded by that engine's own `step_output` handling in
/// [`super::template`], which every production path goes through. This shim
/// is retained so the legacy substitution contract stays covered by tests.
#[cfg(test)]
pub(super) fn resolve_step_output_refs(
    value: &str,
    step_outputs: &StepOutputs,
) -> Result<String, ConductorError> {
    let re = regex::Regex::new(r#"\$\{step_output\["(.+?)"\]\["([^"]+)"\]\}"#)
        .expect("valid step output regex");
    let mut result = value.to_string();

    for cap in re.captures_iter(value) {
        let dep_step_id = cap[1].to_string();
        let output_name = cap[2].to_string();

        let output_hash = step_outputs
            .get(&dep_step_id)
            .and_then(|outputs| outputs.get(&output_name))
            .ok_or_else(|| {
                ConductorError::Workflow(format!(
                    "step output '${{step_output[\"{dep_step_id}\"][\"{output_name}\"]}}' not found",
                ))
            })?;

        result = result.replace(&cap[0], &output_hash.to_string());
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verifies that `InputBinding::String` resolves as a plain string value.
    #[test]
    fn string_binding_resolves_as_plain_string() {
        let binding = crate::config::InputBinding::String("hello".to_string());
        assert_eq!(super::input_binding_to_string(&binding), "hello");
    }

    /// Verifies that `InputBinding::Vec` resolves as a JSON-encoded array.
    #[test]
    fn vec_binding_resolves_as_json_array() {
        let binding = crate::config::InputBinding::Vec(vec!["a".to_string(), "b".to_string()]);
        assert_eq!(super::input_binding_to_string(&binding), r#"["a","b"]"#);
    }

    /// A binding that reads the host OS resolves to the OS name, not to its
    /// template.
    ///
    /// The demo's tools bind `js_runtimes` to
    /// `deno:${context.os == "linux" ? … | …}`. The worker still resolves the
    /// branch, because the command it runs names the selected path; the key
    /// material hashes the binding's text instead, because the branch chooses
    /// where the payload lives rather than what the step does.
    #[tokio::test]
    async fn a_context_reading_binding_resolves_to_the_host_os_but_does_not_key_it() {
        let mut bindings = BTreeMap::new();
        bindings.insert(
            "js_runtimes".to_string(),
            "deno:${context.os == \"linux\" ? deps/deno/linux/deno : deps/deno/other/deno}"
                .to_string(),
        );
        let step_inputs = bindings.clone();
        let step_outputs = BTreeMap::new();

        let resolved = resolve_instance_key_input_values::<mediapm_cas::InMemoryCas>(
            &bindings,
            &step_inputs,
            &step_outputs,
            &BTreeMap::new(),
        )
        .await;

        let expected = if std::env::consts::OS == "linux" {
            "deno:deps/deno/linux/deno"
        } else {
            "deno:deps/deno/other/deno"
        };
        assert_eq!(
            resolved.values.get("js_runtimes").map(Vec::as_slice),
            Some(expected.as_bytes()),
            "a context-reading binding must resolve to the host's branch, not to its template",
        );
        assert!(resolved.unresolved.is_empty(), "every binding here resolves");

        // Resolution and key material answer different questions, and this pins
        // the difference: the resolved value is the host's branch, while the key
        // material hashes the binding's text, so the two hosts share one key.
        let parts = vec!["--js-runtimes".to_string(), "${inputs.js_runtimes}".to_string()];
        let other_host = if std::env::consts::OS == "linux" {
            b"deno:deps/deno/other/deno".to_vec()
        } else {
            b"deno:deps/deno/linux/deno".to_vec()
        };
        let other_values = BTreeMap::from([("js_runtimes".to_string(), other_host)]);
        assert_eq!(
            crate::instance_key::key_material_for_tool(
                &parts,
                &resolved.values,
                &bindings,
                &BTreeMap::new(),
                &crate::instance_key_secret::ResolvedSecretMode::Unkeyed
            ),
            crate::instance_key::key_material_for_tool(
                &parts,
                &other_values,
                &bindings,
                &BTreeMap::new(),
                &crate::instance_key_secret::ResolvedSecretMode::Unkeyed
            ),
            "a binding that reads only the host must key its text, not the branch it selects",
        );
        let composed = Hash::composite(&[
            Hash::from_content(parts[1].as_bytes()),
            Hash::from_content(bindings["js_runtimes"].as_bytes()),
        ]);
        assert_eq!(
            crate::instance_key::key_material_for_tool(
                &parts,
                &resolved.values,
                &bindings,
                &BTreeMap::new(),
                &crate::instance_key_secret::ResolvedSecretMode::Unkeyed
            )[1],
            composed,
            "the term is the binding's text composed with the part that reads it",
        );
    }

    /// A binding that reads a step output resolves to that output's hash text.
    ///
    /// The worker runs with no store handle, so `${step_output.…}` hands the
    /// hash on rather than fetching bytes; a reader that fetched them would hash
    /// content the worker never hashed.
    #[tokio::test]
    async fn a_step_output_binding_resolves_to_the_hash_text() {
        let hash = Hash::from_content(b"primary");
        let mut outputs = BTreeMap::new();
        outputs.insert("primary".to_string(), hash);
        let mut step_outputs = BTreeMap::new();
        step_outputs.insert("step-1".to_string(), outputs);
        let mut bindings = BTreeMap::new();
        bindings.insert("input".to_string(), "${step_output[\"step-1\"][\"primary\"]}".to_string());

        let resolved = resolve_instance_key_input_values::<mediapm_cas::InMemoryCas>(
            &bindings,
            &bindings,
            &step_outputs,
            &BTreeMap::new(),
        )
        .await;

        assert_eq!(
            resolved.values.get("input").map(Vec::as_slice),
            Some(hash.to_string().as_bytes()),
        );
    }

    /// A binding whose template raises is reported, never hashed as written.
    #[tokio::test]
    async fn an_unresolvable_binding_is_reported() {
        let mut bindings = BTreeMap::new();
        bindings.insert("path".to_string(), "${step_output[\"absent\"][\"primary\"]}".to_string());
        let step_outputs = BTreeMap::new();

        let resolved = resolve_instance_key_input_values::<mediapm_cas::InMemoryCas>(
            &bindings,
            &bindings,
            &step_outputs,
            &BTreeMap::new(),
        )
        .await;

        assert!(!resolved.values.contains_key("path"), "an unresolved binding has no value");
        assert!(
            resolved.unresolved.contains_key("path"),
            "an unresolved binding must be named, or its absence reads as an empty value",
        );
    }

    /// A binding whose template raises carries the reason, not only its name.
    ///
    /// The reader in mediapm writes a diagnostic per unresolved input. A name alone
    /// sends the user to the step's inputs without saying what the engine objected
    /// to, and two different failures on one step would read identically.
    #[tokio::test]
    async fn an_unresolved_binding_records_the_templates_own_failure() {
        let bindings = BTreeMap::from([(
            "output".to_string(),
            "${step_output[\"missing_step\"][\"default\"]}".to_string(),
        )]);

        let resolved = resolve_instance_key_input_values::<mediapm_cas::InMemoryCas>(
            &bindings,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .await;

        let reason =
            resolved.unresolved.get("output").expect("the binding must be recorded as unresolved");
        assert!(
            reason.contains("missing_step") || reason.contains("unknown"),
            "the recorded reason must come from the engine: {reason}",
        );
    }

    /// Verifies that an empty `InputBinding::Vec` resolves as an empty JSON array.
    #[test]
    fn empty_vec_binding_resolves_as_empty_json_array() {
        let binding = crate::config::InputBinding::Vec(vec![]);
        assert_eq!(super::input_binding_to_string(&binding), r"[]");
    }

    /// Verifies `resolve_step_output_refs` replaces a known step output reference.
    #[test]
    fn resolve_step_output_refs_replaces_known_reference() {
        let mut step_outputs = StepOutputs::new();
        let mut outputs = BTreeMap::new();
        outputs.insert("result".to_string(), mediapm_cas::Hash::from_bytes([1; 32]));
        step_outputs.insert("step1".to_string(), outputs);

        let result =
            resolve_step_output_refs("${step_output[\"step1\"][\"result\"]}", &step_outputs)
                .unwrap();
        assert!(result.starts_with("blake3:"), "expected blake3 hash prefix, got: {result}");
    }

    /// A dotted step id resolves whole: the last dot separates the output.
    #[test]
    fn resolve_step_output_refs_accepts_dotted_step_ids() {
        let mut step_outputs = StepOutputs::new();
        step_outputs.insert(
            "1.1/yt-dlp/video/download".to_string(),
            BTreeMap::from([("primary".to_string(), mediapm_cas::Hash::from_bytes([2; 32]))]),
        );

        let resolved = resolve_step_output_refs(
            "${step_output[\"1.1/yt-dlp/video/download\"][\"primary\"]}",
            &step_outputs,
        )
        .expect("dotted step id resolves");

        assert_eq!(resolved, mediapm_cas::Hash::from_bytes([2; 32]).to_string());
    }

    /// Verifies `resolve_step_output_refs` errors on missing step output.
    #[test]
    fn resolve_step_output_refs_errors_on_missing_reference() {
        let step_outputs = StepOutputs::new();
        let result =
            resolve_step_output_refs("${step_output[\"missing\"][\"out\"]}", &step_outputs);
        assert!(result.is_err());
    }

    /// A step referencing a tool by bare logical id (not the exact catalogue
    /// key) is a hard error at input resolution.
    #[tokio::test]
    async fn resolve_step_inputs_rejects_bare_logical_tool_id() {
        use std::sync::Arc;

        use mediapm_utils::dir_gate::DirGate;

        use crate::config::{ConductorRuntimeConfig, PayloadStaging, WorkflowStepSpec};
        use crate::orchestration::protocol::{
            StepExecutionRequest, UnifiedNickelDocument, UnifiedToolSpec,
        };

        let tool = UnifiedToolSpec {
            name: "mediapm.tools.echo@somehash".to_string(),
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
            payload_staging: PayloadStaging::Copy,
            builtin_id: Some("echo@v1".to_string()),
        };
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let request = StepExecutionRequest {
            unified: Arc::new(UnifiedNickelDocument {
                tools: BTreeMap::from([("mediapm.tools.echo@somehash".to_string(), tool)]),
                workflows: BTreeMap::new(),
                tool_content_hashes: BTreeSet::new(),
                external_data_policies: BTreeMap::new(),
                runtime: ConductorRuntimeConfig::default(),
            }),
            workflow_id: "wf".to_string(),
            step: WorkflowStepSpec {
                id: "step-1".to_string(),
                tool: "echo".to_string(), // bare logical id, not the exact key
                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                runtime: mediapm_utils::value::Resolved::Explicit(None),
                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
            },
            impure_timestamp: None,
            state_snapshot: Arc::new(crate::state::ConductorState::new_empty()),
            outermost_config_dir: tmp.path().to_path_buf(),
            conductor_tmp_dir: tmp.path().join("runtime"),
            conductor_tools_dir: tmp.path().join("tools"),
            runtime_gate: Arc::new(DirGate::new()),
            host_builtins: Arc::new(crate::tools::HostBuiltins::default()),
            step_outputs: Arc::new(BTreeMap::new()),
            required_output_names: BTreeSet::new(),
            force_rerun: false,
            instance_key_mode: crate::instance_key_secret::ResolvedSecretMode::Unkeyed,
            deadline: None,
        };

        let err = resolve_step_inputs::<mediapm_cas::InMemoryCas>(&request)
            .await
            .expect_err("bare logical id must not resolve");
        let msg = err.to_string();
        assert!(msg.contains("unknown tool"), "{msg}");
        assert!(msg.contains("echo"), "{msg}");
    }
}

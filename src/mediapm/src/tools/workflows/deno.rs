//! deno workflow spec generation.
//!
//! Produces the [`mediapm_conductor::ToolSpec`] and [`mediapm_conductor::ToolRuntime`] for the managed `deno`
//! JavaScript/TypeScript runtime (used as a companion dependency for tools
//! like `yt-dlp`). Does not produce workflow steps.
//!
//! The spec is minimal — no tool-specific inputs, outputs, or command
//! tokens beyond the common leading/trailing args. deno is not run as a
//! mediapm workflow step; it is only provisioned as a managed binary that
//! companion tools can invoke.

use std::collections::BTreeMap;

use mediapm_conductor::config::CaptureKind;
use mediapm_conductor::{InputBinding, OutputCaptureSpec, SaveMode, ToolInputKind, ToolInputSpec};

use mediapm_conductor::tools::helpers::build_os_conditional_selector;

use crate::conductor_bridge::constants::{
    INPUT_CONTENT, INPUT_LEADING_ARGS, INPUT_TRAILING_ARGS, OUTPUT_CONTENT,
    OUTPUT_SANDBOX_ARTIFACTS,
};

use super::definition::ToolDefinition;
use super::spec::assemble_tool_spec;

/// Fixed sandbox path used for deno input materialization.
const SANDBOX_INPUT_FILE: &str = "inputs/input.bin";

/// Builds the deno executable command vector.
///
/// Unlike media-processing tools, deno receives no tool-specific arguments —
/// only the executable path and the standard leading/trailing arg slots.
#[must_use]
fn build_deno_command(command_path: &str) -> Vec<String> {
    vec![
        command_path.to_string(),
        format!("${{*inputs.{INPUT_LEADING_ARGS}}}"),
        format!("${{*inputs.{INPUT_TRAILING_ARGS}}}"),
    ]
}

/// Builds the deno input spec map.
///
/// Includes the common leading-args and trailing-args inputs plus an unused
/// `INPUT_CONTENT` slot for consistency with the legacy fallthrough path.
/// deno has no tool-specific option inputs in the mediapm workflow model.
#[must_use]
fn build_deno_inputs() -> BTreeMap<String, ToolInputSpec> {
    BTreeMap::from([
        (
            INPUT_LEADING_ARGS.to_string(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Explicit(ToolInputKind::StringList),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            INPUT_CONTENT.to_string(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            INPUT_TRAILING_ARGS.to_string(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Explicit(ToolInputKind::StringList),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
    ])
}

/// Builds the deno output capture spec map.
///
/// Provides the standard content/sandbox-artifacts captures plus terminal
/// output signals. No yt-dlp-style artifact bundles or tool-specific
/// captures are needed.
#[must_use]
fn build_deno_outputs() -> BTreeMap<String, OutputCaptureSpec> {
    BTreeMap::from([
        (
            OUTPUT_CONTENT.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_CONTENT.to_string(),
                capture: CaptureKind::parse_token(&format!("file:{SANDBOX_INPUT_FILE}"))
                    .expect("valid deno capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            OUTPUT_SANDBOX_ARTIFACTS.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_SANDBOX_ARTIFACTS.to_string(),
                capture: CaptureKind::parse_token("folder:inputs")
                    .expect("valid deno folder capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(true),
            },
        ),
        (
            "stdout".to_string(),
            OutputCaptureSpec {
                name: "stdout".to_string(),
                capture: CaptureKind::parse_token("stdout")
                    .expect("valid deno stdout capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            "stderr".to_string(),
            OutputCaptureSpec {
                name: "stderr".to_string(),
                capture: CaptureKind::parse_token("stderr")
                    .expect("valid deno stderr capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            "process_code".to_string(),
            OutputCaptureSpec {
                name: "process_code".to_string(),
                capture: CaptureKind::parse_token("process_code")
                    .expect("valid deno process_code capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
    ])
}

/// Builds default input values for deno.
///
/// Leading/trailing args and content all default to empty — deno receives no
/// mandatory arguments from mediapm.
#[must_use]
fn build_deno_default_input_defaults() -> BTreeMap<String, InputBinding> {
    BTreeMap::from([
        (INPUT_LEADING_ARGS.to_string(), InputBinding::Vec(vec![])),
        (INPUT_CONTENT.to_string(), InputBinding::String(String::new())),
        (INPUT_TRAILING_ARGS.to_string(), InputBinding::Vec(vec![])),
    ])
}

/// Builds the [`ToolDefinition`] for the managed `deno` tool.
///
/// deno is a pure tool with no network access requirements. It is provisioned
/// as a managed binary for companion tool use, not as a workflow step runner.
#[must_use]
pub(crate) fn build_deno_spec(
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
) -> ToolDefinition {
    let command_path = build_os_conditional_selector(os_exec_paths);
    let mut definition = assemble_tool_spec(
        "deno",
        content_map,
        build_deno_command(&command_path),
        build_deno_inputs(),
        build_deno_outputs(),
        build_deno_default_input_defaults(),
        true, // pure
    );
    // The hermetic stub chain publishes these names in the host environment.
    // Declaring them lets whitelisted deno steps receive the invocation log when
    // a run mounts the chain.
    for name in ["MEDIAPM_STUB_MANIFEST", "MEDIAPM_STUB_INVOCATIONS"] {
        definition
            .spec_mut()
            .runtime
            .value_mut()
            .inherited_env_vars
            .value_mut()
            .push(name.to_owned());
    }
    definition
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_deno_command_includes_basic_tokens() {
        let command = build_deno_command("/tools/deno");
        assert_eq!(command.len(), 3);
        assert_eq!(command[0], "/tools/deno");
        assert!(command[1].contains("leading_args"));
        assert!(command[2].contains("trailing_args"));
    }

    #[test]
    fn build_deno_inputs_has_common_inputs_and_content() {
        let inputs = build_deno_inputs();
        assert_eq!(inputs.len(), 3);
        assert!(inputs.contains_key(INPUT_LEADING_ARGS));
        assert!(inputs.contains_key(INPUT_CONTENT));
        assert!(inputs.contains_key(INPUT_TRAILING_ARGS));
    }

    #[test]
    fn build_deno_outputs_includes_standard_captures() {
        let outputs = build_deno_outputs();
        assert!(outputs.contains_key(OUTPUT_CONTENT));
        assert!(outputs.contains_key(OUTPUT_SANDBOX_ARTIFACTS));
        assert!(outputs.contains_key("stdout"));
        assert!(outputs.contains_key("stderr"));
        assert!(outputs.contains_key("process_code"));
    }

    #[test]
    fn build_deno_spec_sets_correct_runtime_defaults() {
        let content_map = BTreeMap::from([("bin/deno".to_string(), "abc123".to_string())]);
        let os_exec_paths = BTreeMap::from([("linux".into(), "deno".into())]);
        let runtime = build_deno_spec(content_map, &os_exec_paths).runtime();
        assert_eq!(runtime.pure, mediapm_utils::Value::Resolved::Explicit(Some(true)));
        assert_eq!(*runtime.max_concurrent_calls.value(), None);
        assert_eq!(
            *runtime.max_retries.value(),
            mediapm_conductor::config::DEFAULT_TOOL_MAX_RETRIES,
            "deno inherits the default retry count"
        );
    }
}

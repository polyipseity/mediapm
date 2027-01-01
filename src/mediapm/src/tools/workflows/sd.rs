//! sd workflow spec generation.
//!
//! Produces the [`mediapm_conductor::ToolSpec`] and [`mediapm_conductor::ToolRuntime`] for the managed `sd`
//! (string-replacement) tool. Does not produce workflow steps — sd is a
//! utility tool used internally by step expansions.

use std::collections::BTreeMap;

use mediapm_conductor::config::CaptureKind;
use mediapm_conductor::{InputBinding, OutputCaptureSpec, SaveMode, ToolInputKind, ToolInputSpec};

use mediapm_conductor::tools::helpers::build_os_conditional_selector;

use crate::conductor_bridge::constants::{
    INPUT_CONTENT, INPUT_LEADING_ARGS, INPUT_SD_PATTERN, INPUT_SD_REPLACEMENT, INPUT_TRAILING_ARGS,
    OUTPUT_CONTENT, OUTPUT_SANDBOX_ARTIFACTS,
};

use super::definition::ToolDefinition;
use super::spec::assemble_tool_spec;

/// Fixed sandbox file path used by `sd` in-place rewrite operations.
const SANDBOX_SD_INPUT_FILE: &str = "inputs/input.ffmeta";

/// Static default values for sd inputs.
const SD_INPUT_DEFAULTS: &[(&str, &str)] = &[("pattern", ""), ("replacement", "")];

/// Builds the sd executable command vector.
#[must_use]
fn build_sd_command(command_path: &str) -> Vec<String> {
    vec![
        command_path.to_string(),
        format!("${{*inputs.{INPUT_LEADING_ARGS}}}"),
        format!("${{*inputs.{INPUT_SD_PATTERN}}}"),
        format!("${{*inputs.{INPUT_SD_REPLACEMENT}}}"),
        format!("${{inputs.{INPUT_CONTENT}:file({SANDBOX_SD_INPUT_FILE})}}"),
        format!("${{*inputs.{INPUT_TRAILING_ARGS}}}"),
    ]
}

/// Builds the sd input spec map.
#[must_use]
fn build_sd_inputs() -> BTreeMap<String, ToolInputSpec> {
    BTreeMap::from([
        (
            INPUT_LEADING_ARGS.to_string(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Explicit(ToolInputKind::StringList),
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
        (
            INPUT_CONTENT.to_string(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            INPUT_SD_PATTERN.to_string(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            INPUT_SD_REPLACEMENT.to_string(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
    ])
}

/// Builds the sd output capture spec map.
#[must_use]
fn build_sd_outputs() -> BTreeMap<String, OutputCaptureSpec> {
    BTreeMap::from([
        (
            OUTPUT_CONTENT.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_CONTENT.to_string(),
                capture: CaptureKind::parse_token(&format!("file:{SANDBOX_SD_INPUT_FILE}"))
                    .expect("valid sd file capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            OUTPUT_SANDBOX_ARTIFACTS.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_SANDBOX_ARTIFACTS.to_string(),
                capture: CaptureKind::parse_token("folder:inputs")
                    .expect("valid sd folder capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(true),
            },
        ),
        (
            "stdout".to_string(),
            OutputCaptureSpec {
                name: "stdout".to_string(),
                capture: CaptureKind::parse_token("stdout").expect("valid sd stdout capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            "stderr".to_string(),
            OutputCaptureSpec {
                name: "stderr".to_string(),
                capture: CaptureKind::parse_token("stderr").expect("valid sd stderr capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            "process_code".to_string(),
            OutputCaptureSpec {
                name: "process_code".to_string(),
                capture: CaptureKind::parse_token("process_code")
                    .expect("valid sd process_code capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
    ])
}

/// Builds default input values for sd.
#[must_use]
fn build_sd_default_input_defaults() -> BTreeMap<String, InputBinding> {
    let mut defaults = BTreeMap::from([
        (INPUT_LEADING_ARGS.to_string(), InputBinding::Vec(vec![])),
        (INPUT_TRAILING_ARGS.to_string(), InputBinding::Vec(vec![])),
    ]);
    for (key, value) in SD_INPUT_DEFAULTS {
        defaults.insert(key.to_string(), InputBinding::String(value.to_string()));
    }
    defaults
}

/// Builds the [`ToolDefinition`] for the managed `sd` tool.
#[must_use]
pub(crate) fn build_sd_spec(
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
) -> ToolDefinition {
    let command_path = build_os_conditional_selector(os_exec_paths);
    let mut definition = assemble_tool_spec(
        "sd",
        content_map,
        build_sd_command(&command_path),
        build_sd_inputs(),
        build_sd_outputs(),
        build_sd_default_input_defaults(),
        true, // pure
    );
    // The hermetic stub chain publishes these names in the host environment.
    // Declaring them lets whitelisted sd steps receive the invocation log when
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
    use crate::conductor_bridge::constants::INPUT_CONTENT;

    #[test]
    fn build_sd_command_includes_required_tokens() {
        let command = build_sd_command("sd");
        assert!(command.iter().any(|c| c.contains(INPUT_LEADING_ARGS)));
        assert!(command.iter().any(|c| c.contains(INPUT_SD_PATTERN)));
        assert!(command.iter().any(|c| c.contains(INPUT_SD_REPLACEMENT)));
        assert!(command.iter().any(|c| c.contains(INPUT_CONTENT)));
        assert!(command.iter().any(|c| c.contains(INPUT_TRAILING_ARGS)));
    }

    #[test]
    fn build_sd_inputs_includes_sd_specific_entries() {
        let inputs = build_sd_inputs();
        assert!(inputs.contains_key(INPUT_CONTENT));
        assert!(inputs.contains_key(INPUT_SD_PATTERN));
        assert!(inputs.contains_key(INPUT_SD_REPLACEMENT));
        assert!(inputs.contains_key(INPUT_LEADING_ARGS));
        assert!(inputs.contains_key(INPUT_TRAILING_ARGS));
    }

    #[test]
    fn build_sd_outputs_includes_standard_and_content_entries() {
        let outputs = build_sd_outputs();
        assert!(outputs.contains_key(OUTPUT_CONTENT));
        assert!(outputs.contains_key(OUTPUT_SANDBOX_ARTIFACTS));
        assert!(outputs.contains_key("stdout"));
        assert!(outputs.contains_key("stderr"));
        assert!(outputs.contains_key("process_code"));
    }

    #[test]
    fn build_sd_defaults_include_empty_pattern_and_replacement() {
        let defaults = build_sd_default_input_defaults();
        assert_eq!(defaults.get("pattern"), Some(&InputBinding::String(String::new())));
        assert_eq!(defaults.get("replacement"), Some(&InputBinding::String(String::new())));
    }

    #[test]
    fn build_sd_spec_preserves_content_map() {
        let mut content_map = BTreeMap::new();
        content_map.insert("linux/sd".into(), "abc".into());
        content_map.insert("macos/sd".into(), "def".into());
        content_map.insert("windows/sd.exe".into(), "ghi".into());

        let os_exec_paths = BTreeMap::from([("linux".into(), "sd".into())]);
        let runtime = build_sd_spec(content_map.clone(), &os_exec_paths).runtime();

        assert_eq!(runtime.content_map.value().len(), 3);
        assert_eq!(runtime.content_map.value()["linux/sd"], "abc");
        assert_eq!(runtime.content_map.value()["macos/sd"], "def");
        assert_eq!(runtime.content_map.value()["windows/sd.exe"], "ghi");
    }

    #[test]
    fn build_sd_spec_returns_executable_kind() {
        let content_map = BTreeMap::new();
        let os_exec_paths = BTreeMap::from([("linux".into(), "sd".into())]);
        let spec = build_sd_spec(content_map, &os_exec_paths).into_spec();
        let mediapm_conductor::ToolKindSpec::Executable { command, .. } = &spec.kind else {
            panic!("expected Executable kind");
        };
        assert_eq!(command.first().unwrap(), "linux/sd");
        assert_eq!(spec.name, "sd");
    }

    #[test]
    fn build_sd_spec_sets_impure_false() {
        let content_map = BTreeMap::new();
        let os_exec_paths = BTreeMap::from([("linux".into(), "sd".into())]);
        let runtime = build_sd_spec(content_map, &os_exec_paths).runtime();
        assert_eq!(runtime.pure, mediapm_utils::Value::Resolved::Explicit(Some(true)));
    }

    #[test]
    fn sd_states_no_policy_so_the_defaults_apply() {
        let runtime = build_sd_spec(BTreeMap::new(), &BTreeMap::new()).runtime();
        assert_eq!(*runtime.max_concurrent_calls.value(), None, "sd leaves the cap unlimited");
        assert_eq!(
            *runtime.max_retries.value(),
            mediapm_conductor::config::DEFAULT_TOOL_MAX_RETRIES,
            "sd inherits the default retry count"
        );
    }
}

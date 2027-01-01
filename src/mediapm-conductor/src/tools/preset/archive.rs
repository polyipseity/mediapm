//! Preset for the `archive` builtin tool.

use std::collections::BTreeMap;

use crate::tools::helpers::build_os_conditional_selector;
use crate::{OutputCaptureSpec, SaveMode, ToolInputKind, ToolInputSpec, ToolRuntime, ToolSpec};

/// Builds the [`ToolSpec`] and [`ToolRuntime`] for `archive`.
#[must_use]
pub fn apply(os_exec_paths: &BTreeMap<String, String>) -> (ToolSpec, ToolRuntime) {
    let command_path = build_os_conditional_selector(os_exec_paths);
    let command = if command_path.is_empty() {
        vec!["${executable}".into(), "${*inputs.args}".into()]
    } else {
        vec![command_path, "${*inputs.args}".into()]
    };
    let spec = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "archive".into(),
        kind: crate::ToolKindSpec::Executable {
            command,
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        inputs: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "args".into(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        )])),
        default_inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        outputs: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
            (
                "stdout".into(),
                OutputCaptureSpec {
                    name: "stdout".into(),
                    capture: crate::config::CaptureKind::Stdout,
                    save: mediapm_utils::Value::Resolved::Default(SaveMode::True),
                    allow_empty: mediapm_utils::Value::Resolved::Default(false),
                },
            ),
            (
                "stderr".into(),
                OutputCaptureSpec {
                    name: "stderr".into(),
                    capture: crate::config::CaptureKind::Stderr,
                    save: mediapm_utils::Value::Resolved::Default(SaveMode::True),
                    allow_empty: mediapm_utils::Value::Resolved::Default(false),
                },
            ),
        ])),
        runtime: mediapm_utils::Value::Resolved::Default(ToolRuntime::default()),
    };
    (spec, ToolRuntime::default())
}

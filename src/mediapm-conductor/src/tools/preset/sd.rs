//! Preset for the `sd` managed tool.

use std::collections::BTreeMap;

use crate::tools::helpers::build_os_conditional_selector;
use crate::{
    ConfigPayloadStaging, InputBinding, OutputCaptureSpec, SaveMode, ToolInputKind, ToolInputSpec,
    ToolRuntime, ToolSpec,
};

fn sd_inputs() -> BTreeMap<String, ToolInputSpec> {
    BTreeMap::from([
        (
            "leading_args".into(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            "trailing_args".into(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            "content".into(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            "pattern".into(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            "replacement".into(),
            ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
    ])
}

fn sd_outputs() -> BTreeMap<String, OutputCaptureSpec> {
    BTreeMap::from([
        (
            "content".into(),
            OutputCaptureSpec {
                name: "content".into(),
                capture: crate::config::CaptureKind::parse_token("file:inputs/input.ffmeta")
                    .expect("valid capture"),
                save: mediapm_utils::Value::Resolved::Default(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            "sandbox_artifacts".into(),
            OutputCaptureSpec {
                name: "sandbox_artifacts".into(),
                capture: crate::config::CaptureKind::parse_token("folder:inputs")
                    .expect("valid capture"),
                save: mediapm_utils::Value::Resolved::Default(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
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
    ])
}

/// Builds the [`ToolSpec`] and [`ToolRuntime`] for `sd`.
#[must_use]
pub fn apply(
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
) -> (ToolSpec, ToolRuntime) {
    let command_path = build_os_conditional_selector(os_exec_paths);
    let command = vec![
        command_path,
        "${*inputs.leading_args}".to_string(),
        "${*inputs.pattern}".to_string(),
        "${*inputs.replacement}".to_string(),
        "${inputs.content:file(inputs/input.ffmeta)}".to_string(),
        "${*inputs.trailing_args}".to_string(),
    ];

    let default_inputs = BTreeMap::from([
        ("leading_args".into(), InputBinding::Vec(vec![])),
        ("trailing_args".into(), InputBinding::Vec(vec![])),
        ("pattern".into(), InputBinding::String(String::new())),
        ("replacement".into(), InputBinding::String(String::new())),
    ]);

    let spec = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "sd".into(),
        kind: crate::ToolKindSpec::Executable {
            command,
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        inputs: mediapm_utils::Value::Resolved::Explicit(sd_inputs()),
        default_inputs: mediapm_utils::Value::Resolved::Explicit(default_inputs),
        outputs: mediapm_utils::Value::Resolved::Explicit(sd_outputs()),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            pure: mediapm_utils::Value::Resolved::Explicit(Some(true)),
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map.clone()),
            max_retries: mediapm_utils::Value::Resolved::Explicit(0),
            max_concurrent_calls: mediapm_utils::Value::Resolved::Default(None),
            // `sd` is invoked from the content map the caller hands it, so it
            // needs no payload root and stages that map by copying it.
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..ToolRuntime::default()
        }),
    };

    (
        spec,
        ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..ToolRuntime::default()
        },
    )
}

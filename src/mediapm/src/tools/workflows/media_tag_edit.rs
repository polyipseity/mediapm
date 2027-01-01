//! Media-tag-edit workflow step synthesis.
//!
//! Produces the payload tool spec and helpers for the `media-tag-edit`
//! step that applies ffmetadata to media containers.

use std::collections::BTreeMap;

use mediapm_conductor::config::CaptureKind;
use mediapm_conductor::{OutputCaptureSpec, SaveMode, ToolKindSpec, ToolRuntime, ToolSpec};

use crate::conductor_bridge::constants::{INPUT_CONTENT, OUTPUT_CONTENT};

use super::definition::ToolDefinition;

/// The builtin id `media-tag-edit` is dispatched by.
pub(crate) const MEDIA_TAG_EDIT_TOOL_ID: &str = "media-tag-edit";

/// Step input name carrying cover-art slot artifacts as a folder-capture zip.
pub(crate) const INPUT_COVER_ART_CONTENT: &str = "cover_art_content";

/// Step input selecting the operation. Supported values: `apply` (default),
/// `export_ffmetadata`, `apply_ffmetadata`.
pub(crate) const INPUT_ACTION: &str = "action";

/// Step input carrying an ffmetadata document.
pub(crate) const INPUT_FFMETADATA_CONTENT: &str = "ffmetadata_content";

/// Step input carrying extra ffmetadata-style `key=value` lines merged during apply.
pub(crate) const INPUT_METADATA: &str = "metadata";

/// Step input selecting Matroska tag-name normalization (`strict` or `preserve`).
pub(crate) const INPUT_TAG_NAME_POLICY: &str = "tag_name_policy";

/// Fixed sandbox output file name for the tagged media file or exported ffmetadata.
pub(crate) const MEDIA_TAG_EDIT_OUTPUT_FILE: &str = "output/tagged";

/// Fixed sandbox output file name for the tag-edit report.
pub(crate) const MEDIA_TAG_EDIT_REPORT_FILE: &str = "output/report.json";

/// Step output name carrying the tag-edit report JSON.
pub(crate) const OUTPUT_REPORT: &str = "report";

/// Builds the tool definition for the `media-tag-edit` payload tool.
///
/// The tool runs the mediapm binary as a normal command (`mediapm tool
/// media-tag-edit ...`) with declared file inputs staged into the sandbox.
#[must_use]
#[expect(
    clippy::too_many_lines,
    reason = "declarative tool spec builder; the single literal keeps inputs, outputs, and command in one auditable place"
)]
pub(crate) fn build_media_tag_edit_spec(
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
) -> ToolDefinition {
    use mediapm_conductor::ToolInputKind;
    use mediapm_conductor::tools::helpers::build_os_conditional_selector;

    let command_path = build_os_conditional_selector(os_exec_paths);
    let inputs = BTreeMap::from([
        (
            INPUT_CONTENT.to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Explicit(true),
            },
        ),
        (
            INPUT_COVER_ART_CONTENT.to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            INPUT_ACTION.to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            INPUT_FFMETADATA_CONTENT.to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            INPUT_METADATA.to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            INPUT_TAG_NAME_POLICY.to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            "delete_tags".to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
        (
            "delete_stream_tags".to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                required: mediapm_utils::Value::Resolved::Default(false),
            },
        ),
    ]);

    let outputs = BTreeMap::from([
        (
            OUTPUT_CONTENT.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_CONTENT.to_string(),
                capture: CaptureKind::parse_token(&format!("file:{MEDIA_TAG_EDIT_OUTPUT_FILE}"))
                    .expect("valid media-tag-edit output capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            OUTPUT_REPORT.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_REPORT.to_string(),
                capture: CaptureKind::parse_token(&format!("file:{MEDIA_TAG_EDIT_REPORT_FILE}"))
                    .expect("valid media-tag-edit report capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
    ]);

    let default_inputs = BTreeMap::from([
        (INPUT_ACTION.to_string(), mediapm_conductor::InputBinding::String("apply".to_string())),
        (
            INPUT_TAG_NAME_POLICY.to_string(),
            mediapm_conductor::InputBinding::String("strict".to_string()),
        ),
    ]);

    let command = vec![
        command_path,
        "tool".to_string(),
        "media-tag-edit".to_string(),
        "--sandbox".to_string(),
        ".".to_string(),
        "--action".to_string(),
        "${inputs.action}".to_string(),
        "--tag-name-policy".to_string(),
        "${inputs.tag_name_policy}".to_string(),
        format!("${{*inputs.{INPUT_CONTENT} ? --input-content | ''}}"),
        format!("${{*inputs.{INPUT_CONTENT} ? inputs.{INPUT_CONTENT}:file(input/content) | ''}}"),
        "${*inputs.ffmetadata_content ? --ffmetadata-content | ''}".to_string(),
        "${*inputs.ffmetadata_content ? inputs.ffmetadata_content:file(input/ffmetadata) | ''}"
            .to_string(),
        "${*inputs.cover_art_content ? --cover-art-content | ''}".to_string(),
        "${*inputs.cover_art_content ? inputs.cover_art_content:file(input/cover_art) | ''}"
            .to_string(),
        "${*inputs.metadata ? --metadata | ''}".to_string(),
        "${*inputs.metadata ? inputs.metadata | ''}".to_string(),
        "${*inputs.delete_tags ? --delete-tags | ''}".to_string(),
        "${*inputs.delete_tags ? inputs.delete_tags | ''}".to_string(),
        "${*inputs.delete_stream_tags ? --delete-stream-tags | ''}".to_string(),
        "${*inputs.delete_stream_tags ? inputs.delete_stream_tags | ''}".to_string(),
    ];

    ToolDefinition::new(ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        kind: ToolKindSpec::Executable {
            command,
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: MEDIA_TAG_EDIT_TOOL_ID.to_string(),
        inputs: mediapm_utils::Value::Resolved::Explicit(inputs),
        default_inputs: mediapm_utils::Value::Resolved::Explicit(default_inputs),
        outputs: mediapm_utils::Value::Resolved::Explicit(outputs),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            pure: mediapm_utils::Value::Resolved::Explicit(Some(true)),
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            ..ToolRuntime::default()
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_content_map() -> BTreeMap<String, String> {
        BTreeMap::from([
            ("mediapm-linux-x86_64".to_string(), "blake3:a".to_string()),
            ("mediapm-macos-aarch64".to_string(), "blake3:b".to_string()),
            ("mediapm-macos-x86_64".to_string(), "blake3:c".to_string()),
            ("mediapm-windows-x86_64".to_string(), "blake3:d".to_string()),
        ])
    }

    fn sample_os_exec_paths() -> BTreeMap<String, String> {
        BTreeMap::from([
            ("linux".to_string(), "mediapm".to_string()),
            ("macos".to_string(), "mediapm".to_string()),
            ("windows".to_string(), "mediapm.exe".to_string()),
        ])
    }

    #[test]
    fn the_tool_definition_is_a_payload_tool() {
        let (spec, runtime) =
            build_media_tag_edit_spec(sample_content_map(), &sample_os_exec_paths()).into_parts();
        assert!(matches!(spec.kind, ToolKindSpec::Executable { .. }));
        assert_eq!(spec.name, MEDIA_TAG_EDIT_TOOL_ID);
        assert_eq!(runtime.content_map.value().len(), 4);
        assert_eq!(runtime.pure, mediapm_utils::Value::Resolved::Explicit(Some(true)));
        assert!(*spec.inputs.value()[INPUT_CONTENT].required.value());
        assert!(!spec.inputs.value().contains_key("tag_payload_content"));
        assert!(!*spec.inputs.value()[INPUT_COVER_ART_CONTENT].required.value());
        assert!(!*spec.inputs.value()[INPUT_ACTION].required.value());
        assert!(!*spec.inputs.value()[INPUT_FFMETADATA_CONTENT].required.value());
        assert!(!*spec.inputs.value()[INPUT_METADATA].required.value());
        assert_eq!(
            spec.default_inputs.value().get(INPUT_ACTION),
            Some(&mediapm_conductor::InputBinding::String("apply".to_string()))
        );
        assert!(spec.outputs.value().contains_key(OUTPUT_CONTENT));
        assert!(spec.outputs.value().contains_key(OUTPUT_REPORT));
        assert_eq!(
            spec.outputs.value()[OUTPUT_REPORT].capture,
            CaptureKind::parse_token(&format!("file:{MEDIA_TAG_EDIT_REPORT_FILE}"))
                .expect("valid report capture token")
        );
        let ToolKindSpec::Executable { command, .. } = &spec.kind else {
            panic!("expected executable tool kind");
        };
        let joined = command.join(" ");
        assert!(
            joined.contains("inputs.input_content"),
            "command must reference the declared input_content name: {joined}"
        );
        assert!(
            !joined.contains("inputs.content ?") && !joined.contains("inputs.content:"),
            "command must not reference undeclared 'content' input name: {joined}"
        );
    }
}

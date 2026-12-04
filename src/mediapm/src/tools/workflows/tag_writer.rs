//! Tag-writer workflow step synthesis.
//!
//! Produces the host-builtin tool spec and helpers for the `tag-writer` step
//! that applies typed tag payloads to media containers.

use std::collections::BTreeMap;

use mediapm_conductor::config::CaptureKind;
use mediapm_conductor::{OutputCaptureSpec, SaveMode, ToolKindSpec, ToolRuntime, ToolSpec};

use crate::conductor_bridge::constants::{INPUT_CONTENT, OUTPUT_CONTENT};

use super::definition::ToolDefinition;

/// The builtin id `tag-writer` is dispatched by.
pub(crate) const TAG_WRITER_BUILTIN_ID: &str = "tag-writer";

/// Step input name carrying the serialized [`crate::builtins::tag_writer::payload::TagPayload`].
pub(crate) const INPUT_TAG_PAYLOAD_CONTENT: &str = "tag_payload_content";

/// Step input name carrying cover-art slot artifacts as a folder-capture zip.
pub(crate) const INPUT_COVER_ART_CONTENT: &str = "cover_art_content";

/// Fixed sandbox output file name for the tagged media file.
pub(crate) const TAG_WRITER_OUTPUT_FILE: &str = "output/tagged";

/// Builds the tool definition for the host-supplied `tag-writer` builtin.
///
/// The tool is a payload-free host builtin: no command, no content map. It
/// reads the media content and tag payload from step inputs and writes a
/// tagged media file into the sandbox.
#[must_use]
pub(crate) fn build_tag_writer_spec() -> ToolDefinition {
    let inputs = BTreeMap::from([
        (
            INPUT_CONTENT.to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_conductor::ToolInputKind::String,
                required: true,
            },
        ),
        (
            INPUT_TAG_PAYLOAD_CONTENT.to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_conductor::ToolInputKind::String,
                required: true,
            },
        ),
        (
            INPUT_COVER_ART_CONTENT.to_string(),
            mediapm_conductor::ToolInputSpec {
                kind: mediapm_conductor::ToolInputKind::String,
                required: false,
            },
        ),
    ]);

    let outputs = BTreeMap::from([(
        OUTPUT_CONTENT.to_string(),
        OutputCaptureSpec {
            name: OUTPUT_CONTENT.to_string(),
            capture: CaptureKind::parse_token(&format!("file:{TAG_WRITER_OUTPUT_FILE}"))
                .expect("valid tag-writer output capture token"),
            save: SaveMode::True,
            allow_empty: false,
        },
    )]);

    ToolDefinition::new(ToolSpec {
        version: None,
        kind: ToolKindSpec::Builtin { builtin_id: TAG_WRITER_BUILTIN_ID.to_string() },
        name: TAG_WRITER_BUILTIN_ID.to_string(),
        inputs,
        default_inputs: BTreeMap::new(),
        outputs,
        runtime: ToolRuntime { impure: false, ..ToolRuntime::default() },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tool_definition_is_a_payload_free_builtin() {
        let (spec, runtime) = build_tag_writer_spec().into_parts();
        assert_eq!(
            spec.kind,
            ToolKindSpec::Builtin { builtin_id: TAG_WRITER_BUILTIN_ID.to_string() }
        );
        assert_eq!(spec.name, TAG_WRITER_BUILTIN_ID);
        assert!(runtime.content_map.is_empty());
        assert!(!runtime.impure);
        assert!(spec.inputs.contains_key(INPUT_CONTENT));
        assert!(spec.inputs.contains_key(INPUT_TAG_PAYLOAD_CONTENT));
        assert!(spec.inputs.contains_key(INPUT_COVER_ART_CONTENT));
        assert!(spec.outputs.contains_key(OUTPUT_CONTENT));
    }
}

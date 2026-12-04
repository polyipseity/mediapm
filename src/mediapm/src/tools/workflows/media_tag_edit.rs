//! Media-tag-edit workflow step synthesis.
//!
//! Produces the host-builtin tool spec and helpers for the `media-tag-edit`
//! step that applies typed tag payloads to media containers.

use std::collections::BTreeMap;

use mediapm_conductor::config::CaptureKind;
use mediapm_conductor::{OutputCaptureSpec, SaveMode, ToolKindSpec, ToolRuntime, ToolSpec};

use crate::conductor_bridge::constants::{INPUT_CONTENT, OUTPUT_CONTENT};

use super::definition::ToolDefinition;

/// The builtin id `media-tag-edit` is dispatched by.
pub(crate) const MEDIA_TAG_EDIT_BUILTIN_ID: &str = "media-tag-edit";

/// Step input name carrying the serialized [`crate::builtins::media_tag_edit::payload::TagPayload`].
pub(crate) const INPUT_TAG_PAYLOAD_CONTENT: &str = "tag_payload_content";

/// Step input name carrying cover-art slot artifacts as a folder-capture zip.
pub(crate) const INPUT_COVER_ART_CONTENT: &str = "cover_art_content";

/// Fixed sandbox output file name for the tagged media file.
pub(crate) const MEDIA_TAG_EDIT_OUTPUT_FILE: &str = "output/tagged";

/// Builds the tool definition for the host-supplied `media-tag-edit` builtin.
///
/// The tool is a payload-free host builtin: no command, no content map. It
/// reads the media content and tag payload from step inputs and writes a
/// tagged media file into the sandbox.
#[must_use]
pub(crate) fn build_media_tag_edit_spec() -> ToolDefinition {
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
            capture: CaptureKind::parse_token(&format!("file:{MEDIA_TAG_EDIT_OUTPUT_FILE}"))
                .expect("valid media-tag-edit output capture token"),
            save: SaveMode::True,
            allow_empty: false,
        },
    )]);

    ToolDefinition::new(ToolSpec {
        version: None,
        kind: ToolKindSpec::Builtin { builtin_id: MEDIA_TAG_EDIT_BUILTIN_ID.to_string() },
        name: MEDIA_TAG_EDIT_BUILTIN_ID.to_string(),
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
        let (spec, runtime) = build_media_tag_edit_spec().into_parts();
        assert_eq!(
            spec.kind,
            ToolKindSpec::Builtin { builtin_id: MEDIA_TAG_EDIT_BUILTIN_ID.to_string() }
        );
        assert_eq!(spec.name, MEDIA_TAG_EDIT_BUILTIN_ID);
        assert!(runtime.content_map.is_empty());
        assert!(!runtime.impure);
        assert!(spec.inputs.contains_key(INPUT_CONTENT));
        assert!(spec.inputs.contains_key(INPUT_TAG_PAYLOAD_CONTENT));
        assert!(spec.inputs.contains_key(INPUT_COVER_ART_CONTENT));
        assert!(spec.outputs.contains_key(OUTPUT_CONTENT));
    }

    /// The tool id, the host builtin registry, and the published spec agree.
    ///
    /// This keeps the id centralised: a literal bypass or a registry/spec
    /// mismatch fails here instead of surfacing as a missing-tool run failure.
    #[test]
    fn the_tool_id_registry_and_spec_agree() {
        assert!(
            crate::builtins::HOST_BUILTIN_IDS
                .iter()
                .any(|id| id.eq_ignore_ascii_case(MEDIA_TAG_EDIT_BUILTIN_ID)),
            "host builtin registry must contain {MEDIA_TAG_EDIT_BUILTIN_ID}"
        );
        let (spec, _) = build_media_tag_edit_spec().into_parts();
        assert_eq!(spec.name, MEDIA_TAG_EDIT_BUILTIN_ID);
        assert_eq!(
            spec.kind,
            ToolKindSpec::Builtin { builtin_id: MEDIA_TAG_EDIT_BUILTIN_ID.to_string() }
        );
        let published = crate::builtins::host_builtin_tool_spec(MEDIA_TAG_EDIT_BUILTIN_ID)
            .expect("host builtin spec is published for the id");
        assert_eq!(published.name, MEDIA_TAG_EDIT_BUILTIN_ID);
    }
}

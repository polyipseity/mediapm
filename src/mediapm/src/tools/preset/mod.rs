//! Managed-tool preset dispatcher.
//!
//! Routes tool names to the appropriate per-tool spec builder, delegating
//! to [`crate::tools::workflows`] for the actual spec construction.

pub(crate) mod deno;
pub(crate) mod ffmpeg;
#[cfg(feature = "media-tag-edit")]
pub(crate) mod media_tag_edit;
#[cfg(feature = "media-tagger")]
pub(crate) mod media_tagger;
pub(crate) mod rsgain;
pub(crate) mod sd;
pub(crate) mod yt_dlp;

use std::collections::BTreeMap;

use crate::conductor_bridge::tool_runtime::FfmpegSlotLimits;
use crate::tools::workflows::definition::ToolDefinition;

/// Where a media tool's payload bytes come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PayloadSource {
    /// Fetch the payload from an external source and import it into the CAS.
    Fetch,
    /// Provision the currently running mediapm binary as the payload.
    SelfBinary,
}

/// Returns the payload source for a media tool id.
///
/// External tools default to [`PayloadSource::Fetch`]. The mediapm self-binary
/// tools (`media-tagger`, `media-tag-edit`) use [`PayloadSource::SelfBinary`].
/// This is the single mapping; callers do not match on tool ids.
#[must_use]
pub(crate) fn payload_source_for_tool_id(tool_id: &str) -> PayloadSource {
    #[cfg(feature = "media-tag-edit")]
    if tool_id.eq_ignore_ascii_case("media-tag-edit") {
        return PayloadSource::SelfBinary;
    }
    #[cfg(feature = "media-tagger")]
    if tool_id.eq_ignore_ascii_case("media-tagger") {
        return PayloadSource::SelfBinary;
    }
    PayloadSource::Fetch
}

/// Media tool ids that have a preset.
#[must_use]
pub(crate) fn known_tool_ids() -> Vec<&'static str> {
    let mut ids = vec!["deno", "ffmpeg", "rsgain", "sd", "yt-dlp"];
    #[cfg(feature = "media-tag-edit")]
    ids.push("media-tag-edit");
    #[cfg(feature = "media-tagger")]
    ids.push("media-tagger");
    ids
}

/// Returns whether `tool_id` names a media tool that has a preset.
#[must_use]
pub(crate) fn is_known_tool_id(tool_id: &str) -> bool {
    known_tool_ids().iter().any(|id| id.eq_ignore_ascii_case(tool_id))
}

/// Builds a [`ToolDefinition`] for the named managed tool.
///
/// # Panics
///
/// Panics if `tool_name` is not a recognized managed tool.
#[must_use]
pub(crate) fn apply_preset(
    tool_name: &str,
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
    slot_limits: FfmpegSlotLimits,
) -> ToolDefinition {
    match tool_name {
        n if n.eq_ignore_ascii_case("ffmpeg") => {
            ffmpeg::apply(content_map, os_exec_paths, slot_limits)
        }
        n if n.eq_ignore_ascii_case("yt-dlp") => yt_dlp::apply(content_map, os_exec_paths),
        n if n.eq_ignore_ascii_case("deno") => deno::apply(content_map, os_exec_paths),
        n if n.eq_ignore_ascii_case("rsgain") => rsgain::apply(content_map, os_exec_paths),
        n if n.eq_ignore_ascii_case("sd") => sd::apply(content_map, os_exec_paths),
        #[cfg(feature = "media-tag-edit")]
        n if n.eq_ignore_ascii_case("media-tag-edit") => {
            media_tag_edit::apply(content_map, os_exec_paths)
        }
        #[cfg(feature = "media-tagger")]
        n if n.eq_ignore_ascii_case("media-tagger") => {
            media_tagger::apply(content_map, os_exec_paths)
        }
        _ => panic!("unknown managed tool: {tool_name}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conductor_bridge::tool_runtime::FfmpegSlotLimits;

    #[test]
    fn apply_preset_routes_all_managed_tools() {
        let empty_map = BTreeMap::new();
        let empty_paths = BTreeMap::new();
        let defaults = FfmpegSlotLimits::default();
        for name in &["ffmpeg", "yt-dlp", "deno", "rsgain", "sd"] {
            let spec = apply_preset(name, empty_map.clone(), &empty_paths, defaults).into_spec();
            assert!(
                !spec.inputs.is_empty() || !spec.outputs.is_empty(),
                "tool {name}: should have at least one input or output"
            );
            // All managed tools are Executable kind.
            assert!(
                matches!(spec.kind, mediapm_conductor::ToolKindSpec::Executable { .. }),
                "tool {name}: expected Executable kind, got {kind:?}",
                kind = spec.kind
            );
        }
    }

    #[test]
    #[should_panic(expected = "unknown managed tool")]
    fn apply_preset_rejects_unknown_tool() {
        let defaults = FfmpegSlotLimits::default();
        let _ = apply_preset("nonexistent-tool", BTreeMap::new(), &BTreeMap::new(), defaults);
    }
}

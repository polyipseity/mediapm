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
    /// No downloadable/provisioned payload: the tool is implemented inside
    /// conductor as a builtin.
    NoPayload,
}

/// How a media tool is implemented on the conductor side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConductorKind {
    /// A conductor builtin implemented inside conductor (no downloadable
    /// payload). The value is the registered builtin id (for example
    /// `import@v1`).
    Builtin(&'static str),
    /// An executable tool backed by a CAS payload staged as a mediapm tool.
    Executable,
}

/// Single registry of media tool ids.
///
/// This is the only list of media tool ids. It includes external executable
/// tools, mediapm self-binary executable tools, and media tool entries that
/// configure a conductor builtin (`import`).
#[must_use]
pub(crate) fn media_tool_ids() -> Vec<&'static str> {
    let ids = vec!["deno", "ffmpeg", "import", "rsgain", "sd", "yt-dlp"];
    #[cfg(any(feature = "media-tag-edit", feature = "media-tagger"))]
    let mut ids = ids;
    #[cfg(feature = "media-tag-edit")]
    ids.push("media-tag-edit");
    #[cfg(feature = "media-tagger")]
    ids.push("media-tagger");
    ids
}

/// Returns the conductor kind for a media tool id.
///
/// A media tool whose conductor implementation is a registered conductor
/// builtin resolves to [`ConductorKind::Builtin`]; every other media tool
/// resolves to [`ConductorKind::Executable`].
#[must_use]
pub(crate) fn conductor_kind(media_tool_id: &str) -> ConductorKind {
    if media_tool_id.eq_ignore_ascii_case("import") {
        return ConductorKind::Builtin("import@v1");
    }
    ConductorKind::Executable
}

/// Returns whether a conductor tool id names a conductor builtin that has no
/// downloadable payload source (implemented inside conductor).
///
/// Accepts a conductor builtin id such as `import@v1` and also a media tool id
/// whose conductor kind is a builtin (such as `import`). Executable media
/// tools, including mediapm self-binary builtins, return `false`.
#[cfg(test)]
#[must_use]
pub(crate) fn conductor_tool_has_no_payload(conductor_tool_id: &str) -> bool {
    if mediapm_conductor::tools::registered_builtin_ids().contains(conductor_tool_id) {
        return true;
    }
    media_tool_ids().iter().any(|id| id.eq_ignore_ascii_case(conductor_tool_id))
        && matches!(conductor_kind(conductor_tool_id), ConductorKind::Builtin(_))
}

/// Returns the payload source for a media tool id.
///
/// Media tools that configure a conductor builtin (no payload) return
/// [`PayloadSource::NoPayload`]. The mediapm self-binary tools (`media-tagger`,
/// `media-tag-edit`) use [`PayloadSource::SelfBinary`]. Other external
/// executable media tools default to [`PayloadSource::Fetch`]. This is the
/// single mapping; callers do not match on tool ids.
#[must_use]
pub(crate) fn payload_source_for_tool_id(tool_id: &str) -> PayloadSource {
    if matches!(conductor_kind(tool_id), ConductorKind::Builtin(_)) {
        return PayloadSource::NoPayload;
    }
    if is_self_binary_tool_id(tool_id) {
        return PayloadSource::SelfBinary;
    }
    PayloadSource::Fetch
}

/// Returns whether `tool_id` names a mediapm self-binary tool.
#[must_use]
fn is_self_binary_tool_id(tool_id: &str) -> bool {
    #[cfg(feature = "media-tag-edit")]
    if tool_id.eq_ignore_ascii_case("media-tag-edit") {
        return true;
    }
    #[cfg(feature = "media-tagger")]
    if tool_id.eq_ignore_ascii_case("media-tagger") {
        return true;
    }
    let _ = tool_id;
    false
}

/// Returns whether `tool_id` names a known media tool id.
#[must_use]
pub(crate) fn is_known_tool_id(tool_id: &str) -> bool {
    media_tool_ids().iter().any(|id| id.eq_ignore_ascii_case(tool_id))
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
    fn apply_preset_routes_all_executable_media_tools() {
        let empty_map = BTreeMap::new();
        let empty_paths = BTreeMap::new();
        let defaults = FfmpegSlotLimits::default();
        for name in media_tool_ids() {
            if !matches!(conductor_kind(name), ConductorKind::Executable) {
                continue;
            }
            let spec = apply_preset(name, empty_map.clone(), &empty_paths, defaults).into_spec();
            assert!(
                !spec.inputs.value().is_empty() || !spec.outputs.value().is_empty(),
                "tool {name}: should have at least one input or output"
            );
            // All executable media tools are Executable kind.
            assert!(
                matches!(spec.kind, mediapm_conductor::ToolKindSpec::Executable { .. }),
                "tool {name}: expected Executable kind, got {kind:?}",
                kind = spec.kind
            );
        }
    }

    #[test]
    fn regression_import_payload_source_is_no_payload() {
        assert_eq!(
            payload_source_for_tool_id("import"),
            PayloadSource::NoPayload,
            "import is a conductor-builtin media tool entry; it must not be classified as fetchable"
        );
    }

    #[test]
    #[should_panic(expected = "unknown managed tool")]
    fn apply_preset_rejects_unknown_tool() {
        let defaults = FfmpegSlotLimits::default();
        let _ = apply_preset("nonexistent-tool", BTreeMap::new(), &BTreeMap::new(), defaults);
    }
}

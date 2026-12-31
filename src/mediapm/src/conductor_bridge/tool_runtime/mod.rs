//! Managed-tool runtime contract dispatcher.
//!
//! This module dispatches [`mediapm_conductor::ToolSpec`] and [`mediapm_conductor::ToolRuntime`] construction to
//! per-tool workflow modules. It also defines the shared [`FfmpegSlotLimits`]
//! type used by the ffmpeg spec builder and the sync pipeline.

use std::collections::BTreeMap;

use crate::tools::preset;
use crate::tools::workflows::definition::ToolDefinition;

/// ffmpeg slot-limit configuration derived from tool requirements.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FfmpegSlotLimits {
    /// Maximum number of ffmpeg input content / cover-art slots.
    pub(crate) max_input_slots: usize,
    /// Maximum number of ffmpeg indexed output-file slots.
    pub(crate) max_output_slots: usize,
}

impl Default for FfmpegSlotLimits {
    /// The declared defaults (R35/R36): 64 input and 64 output slots.
    ///
    /// This mirrors [`crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS`]
    /// and [`crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS`] so the
    /// type carries the same default the config and spec declare.
    fn default() -> Self {
        Self {
            max_input_slots: crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS as usize,
            max_output_slots: crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS as usize,
        }
    }
}

/// Resolves ffmpeg slot limits from config default or overrides.
///
/// Config defaults and tool-requirement overrides carry `u32` counts
/// (`DEFAULT_FFMPEG_MAX_INPUT_SLOTS` / `DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS` in
/// `crate::config::defaults`), while spec builders and the workflow
/// synthesizer consume `usize`; the conversion happens here so callers never
/// cast.
#[must_use]
pub(crate) fn resolve_ffmpeg_slot_limits(max_input: u32, max_output: u32) -> FfmpegSlotLimits {
    FfmpegSlotLimits { max_input_slots: max_input as usize, max_output_slots: max_output as usize }
}

/// Builds a [`ToolDefinition`] for one managed tool by delegating to the
/// appropriate per-tool preset.
pub(crate) fn build_tool_spec(
    tool_name: &str,
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
    ffmpeg_slot_limits: FfmpegSlotLimits,
) -> ToolDefinition {
    preset::apply_preset(tool_name, content_map, os_exec_paths, ffmpeg_slot_limits)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::conductor_bridge::constants::OUTPUT_SANDBOX_ARTIFACTS;

    /// Every executable media tool resolves to a spec through the preset
    /// dispatcher (the only door for executable media tools).
    #[test]
    fn build_tool_spec_resolves_all_executable_media_tools() {
        let content_map = BTreeMap::new();
        let limits = FfmpegSlotLimits::default();

        for tool_name in crate::tools::preset::media_tool_ids() {
            if !matches!(
                crate::tools::preset::conductor_kind(tool_name),
                crate::tools::preset::ConductorKind::Executable
            ) {
                continue;
            }
            let os_exec_paths = BTreeMap::from([("linux".into(), tool_name.to_string())]);
            let (spec, runtime) =
                build_tool_spec(tool_name, content_map.clone(), &os_exec_paths, limits)
                    .into_parts();
            assert_eq!(spec.name, tool_name);
            assert_eq!(
                runtime.content_map,
                mediapm_utils::Value::Resolved::Explicit(content_map.clone())
            );
            assert!(matches!(spec.kind, mediapm_conductor::ToolKindSpec::Executable { .. }));
        }
    }

    /// Sandbox artifacts folder varies per tool: yt-dlp uses `downloads`,
    /// media-tagger uses `coverart`, others use `inputs`.
    #[test]
    fn sandbox_artifacts_folder_differs_by_tool() {
        let content_map = BTreeMap::new();
        let limits = FfmpegSlotLimits::default();

        let yt_os = BTreeMap::from([("linux".into(), "yt-dlp".into())]);
        let yt_dlp_outputs =
            build_tool_spec("yt-dlp", content_map.clone(), &yt_os, limits).spec().outputs.clone();
        assert_eq!(
            yt_dlp_outputs.value()[OUTPUT_SANDBOX_ARTIFACTS].capture.to_token(),
            "folder:downloads",
            "yt-dlp sandbox folder"
        );

        let media_tagger_outputs = build_tool_spec(
            "media-tagger",
            content_map.clone(),
            &BTreeMap::from([("linux".into(), "mediapm".into())]),
            limits,
        )
        .spec()
        .outputs
        .clone();
        assert_eq!(
            media_tagger_outputs.value()[OUTPUT_SANDBOX_ARTIFACTS].capture.to_token(),
            "folder:coverart",
            "media-tagger sandbox folder"
        );

        for tool_name in &["ffmpeg", "rsgain", "sd", "deno"] {
            let os_exec_paths = BTreeMap::from([("linux".into(), (*tool_name).to_string())]);
            let outputs = build_tool_spec(tool_name, content_map.clone(), &os_exec_paths, limits)
                .spec()
                .outputs
                .clone();
            assert_eq!(
                outputs.value()[OUTPUT_SANDBOX_ARTIFACTS].capture.to_token(),
                "folder:inputs",
                "{tool_name} sandbox folder"
            );
        }
    }
}

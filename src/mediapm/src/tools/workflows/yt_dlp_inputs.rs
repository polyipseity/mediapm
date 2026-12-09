//! yt-dlp output variant decoding and input-binding resolution.
//!
//! Provides decoding helpers for yt-dlp specific output variant configs and
//! step-output binding resolution across workflow steps.

use std::collections::BTreeMap;

use mediapm_conductor::InputBinding;
use mediapm_conductor::tools::helpers::build_raw_os_conditional_selector;
use mediapm_conductor::tools::provider::host_arch_label;

use crate::conductor_bridge::constants::{
    DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS, OUTPUT_YT_DLP_ANNOTATION_FILE, OUTPUT_YT_DLP_ARCHIVE_FILE,
    OUTPUT_YT_DLP_CHAPTER_ARTIFACTS, OUTPUT_YT_DLP_DESCRIPTION_FILE, OUTPUT_YT_DLP_INFOJSON_FILE,
    OUTPUT_YT_DLP_LINK_ARTIFACTS, OUTPUT_YT_DLP_SUBTITLE_ARTIFACTS,
    OUTPUT_YT_DLP_THUMBNAIL_ARTIFACTS,
};
use crate::config::{MediaStepTool, OutputVariantValue, YtDlpOutputKind, YtDlpOutputVariantConfig};
use crate::error::MediaPmError;

use super::{FfmpegSlotLimits, OUTPUT_PRIMARY};

/// Output capture name for yt-dlp comment artifacts (no shared constant exists).
const YT_DLP_COMMENTS_ARTIFACTS: &str = "yt_dlp_comments_artifacts";

/// Decodes a yt-dlp variant config from raw JSON [`serde_json::Value`].
///
/// Step output binding pointing to another step's output by name and optional
/// zip member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepOutputBinding {
    /// Logical output name targeted by this binding.
    pub output_name: String,
    /// Zip-member path inside a folder output (`None` = whole folder).
    pub zip_member: Option<String>,
}

/// Resolves one step output binding from the step's tool and variant config.
///
/// Generic (non-ffmpeg) variants bind to their raw `kind`; ffmpeg variants bind
/// to the indexed output capture name validated against the ffmpeg slot limit.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when the variant is missing, the ffmpeg
/// index is invalid, or it exceeds `tools.ffmpeg.max_output_slots`.
pub(crate) fn resolve_step_output_binding(
    tool: MediaStepTool,
    output_variants: &BTreeMap<String, OutputVariantValue>,
    output_variant: &str,
    ffmpeg_slot_limits: FfmpegSlotLimits,
) -> Result<StepOutputBinding, MediaPmError> {
    let value = output_variants.get(output_variant).ok_or_else(|| {
        MediaPmError::Workflow(format!(
            "missing output variant '{output_variant}' while resolving step output binding"
        ))
    })?;

    Ok(match value {
        OutputVariantValue::Generic(config) => {
            let output_name = if matches!(tool, MediaStepTool::Ffmpeg) {
                let index = config.idx;
                let output_index = usize::try_from(index).map_err(|_| {
                    MediaPmError::Workflow(format!(
                        "invalid ffmpeg idx '{index}' for output variant '{output_variant}'"
                    ))
                })?;
                if output_index >= ffmpeg_slot_limits.max_output_slots {
                    return Err(MediaPmError::Workflow(format!(
                        "output variant '{output_variant}' uses ffmpeg idx '{index}' but tools.ffmpeg.max_output_slots is {}; reduce idx usage or increase tools.ffmpeg.max_output_slots (default {DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS})",
                        ffmpeg_slot_limits.max_output_slots,
                    )));
                }
                crate::tools::workflows::ffmpeg::ffmpeg_output_capture_name(output_index)
            } else {
                config.kind.clone()
            };

            StepOutputBinding {
                output_name,
                zip_member: if config.zip_member.is_empty() {
                    None
                } else {
                    Some(config.zip_member.clone())
                },
            }
        }
        OutputVariantValue::YtDlp(config) => {
            let resolved = super::resolve_variant_capture(output_variant, config)?;
            StepOutputBinding {
                output_name: yt_dlp_output_name_for_kind(config.kind),
                zip_member: resolved.zip_member,
            }
        }
    })
}

/// OS-conditional inlined companion-dep path for yt-dlp post-processing.
///
/// The path is sandbox-relative, and which tree it names is the staging
/// strategy's business: under `copy` and `hard_link` the inlined companion
/// sits at `deps/ffmpeg/<os>/…` inside the sandbox, and under `in_place` the
/// step worker pre-qualifies the value against the tool's payload root, where
/// the same `deps/` key lives. This selector states the key and never an
/// absolute path, so it means the same thing under every strategy.
/// macOS is dual-arch: the inlined ffmpeg payload lives under the arch
/// segment (`deps/ffmpeg/macos/{host_arch}/ffmpeg`, mirroring the `macos/`
/// content keys two macOS sources produce), so its selector resolves the
/// host arch. Linux and Windows sources are single (`x86_64`) payloads whose
/// keys stay flat.
///
/// Uses `build_raw_os_conditional_selector` because the paths already contain
/// the OS directory component. Using `build_os_conditional_selector` would
/// produce double-prefixed paths like `macos/deps/ffmpeg/macos/…`.
#[must_use]
fn yt_dlp_managed_ffmpeg_location_selector() -> String {
    build_raw_os_conditional_selector(&BTreeMap::from([
        ("linux".to_string(), "deps/ffmpeg/linux/ffmpeg".to_string()),
        ("macos".to_string(), format!("deps/ffmpeg/macos/{}/ffmpeg", host_arch_label())),
        ("windows".to_string(), "deps/ffmpeg/windows/ffmpeg.exe".to_string()),
    ]))
}

/// OS-conditional inlined companion-dep path for the deno JS runtime yt-dlp
/// requires for modern `YouTube` extraction. yt-dlp's `--js-runtimes` expects
/// the `RUNTIME[:PATH]` form, so the `deno:` runtime name prefixes the
/// OS-conditional path selector. The path is the content-map key
/// `deps/deno/<os>/deno`, which names the companion inside the sandbox under
/// `copy` and `hard_link` and under the payload root under `in_place`, where
/// the step worker pre-qualifies it.
///
/// Uses `build_raw_os_conditional_selector` because the paths already contain
/// the OS directory component (`deps/deno/{os}/deno`). Using
/// `build_os_conditional_selector` would produce double-prefixed paths like
/// `deno:macos/deps/deno/macos/deno`.
#[must_use]
fn yt_dlp_managed_js_runtimes_selector() -> String {
    let inner = build_raw_os_conditional_selector(&BTreeMap::from([
        ("linux".to_string(), "deps/deno/linux/deno".to_string()),
        ("macos".to_string(), "deps/deno/macos/deno".to_string()),
        ("windows".to_string(), "deps/deno/windows/deno.exe".to_string()),
    ]));
    format!("deno:{inner}")
}

/// Logical output capture name for a yt-dlp output variant kind.
#[must_use]
pub(crate) fn yt_dlp_output_name_for_kind(kind: YtDlpOutputKind) -> String {
    match kind {
        YtDlpOutputKind::Primary => OUTPUT_PRIMARY.to_string(),
        YtDlpOutputKind::Chapters => OUTPUT_YT_DLP_CHAPTER_ARTIFACTS.to_string(),
        YtDlpOutputKind::Subtitles => OUTPUT_YT_DLP_SUBTITLE_ARTIFACTS.to_string(),
        YtDlpOutputKind::Thumbnails => OUTPUT_YT_DLP_THUMBNAIL_ARTIFACTS.to_string(),
        YtDlpOutputKind::Description => OUTPUT_YT_DLP_DESCRIPTION_FILE.to_string(),
        YtDlpOutputKind::Infojson => OUTPUT_YT_DLP_INFOJSON_FILE.to_string(),
        YtDlpOutputKind::Comment => YT_DLP_COMMENTS_ARTIFACTS.to_string(),
        YtDlpOutputKind::Archive => OUTPUT_YT_DLP_ARCHIVE_FILE.to_string(),
        YtDlpOutputKind::Annotation => OUTPUT_YT_DLP_ANNOTATION_FILE.to_string(),
        YtDlpOutputKind::Links => OUTPUT_YT_DLP_LINK_ARTIFACTS.to_string(),
    }
}

/// yt-dlp input name used for the `convert` override semantics.
#[must_use]
pub(crate) fn yt_dlp_convert_input_name_for_kind(kind: YtDlpOutputKind) -> &'static str {
    match kind {
        YtDlpOutputKind::Subtitles => "convert_subs",
        YtDlpOutputKind::Thumbnails => "convert_thumbnails",
        _ => "recode_video",
    }
}

/// Builds yt-dlp option inputs from one value-driven output-variant config.
#[must_use]
pub(crate) fn yt_dlp_variant_inputs(
    config: &YtDlpOutputVariantConfig,
) -> BTreeMap<String, InputBinding> {
    let mut inputs: BTreeMap<String, InputBinding> = BTreeMap::new();

    if !matches!(config.kind, YtDlpOutputKind::Primary) {
        inputs.insert("skip_download".to_string(), InputBinding::String("true".to_string()));
    }

    // Every yt-dlp invocation needs the deno JS runtime for modern YouTube
    // extraction (the JS-challenge solver); without it, sidecar-only variants
    // (infojson/links/subtitles/thumbnails/description) fail with
    // "Requested format is not available". ffmpeg_location is harmless to pass
    // unconditionally and avoids per-kind special-casing.
    inputs.insert(
        "js_runtimes".to_string(),
        InputBinding::String(yt_dlp_managed_js_runtimes_selector()),
    );
    inputs.insert(
        "ffmpeg_location".to_string(),
        InputBinding::String(yt_dlp_managed_ffmpeg_location_selector()),
    );

    match config.kind {
        YtDlpOutputKind::Chapters => {
            inputs.insert("split_chapters".to_string(), InputBinding::String("true".to_string()));
            inputs
                .insert("write_description".to_string(), InputBinding::String("false".to_string()));
            inputs.insert("write_info_json".to_string(), InputBinding::String("false".to_string()));
        }
        YtDlpOutputKind::Subtitles => {
            inputs.insert("write_subs".to_string(), InputBinding::String("true".to_string()));
            inputs.insert("write_auto_subs".to_string(), InputBinding::String("true".to_string()));
            inputs.insert("convert_subs".to_string(), InputBinding::String("vtt".to_string()));
            inputs
                .insert("write_description".to_string(), InputBinding::String("false".to_string()));
            inputs.insert("write_info_json".to_string(), InputBinding::String("false".to_string()));
        }
        YtDlpOutputKind::Thumbnails => {
            inputs.insert("write_thumbnail".to_string(), InputBinding::String("true".to_string()));
            inputs
                .insert("write_description".to_string(), InputBinding::String("false".to_string()));
            inputs.insert("write_info_json".to_string(), InputBinding::String("false".to_string()));
        }
        YtDlpOutputKind::Description => {
            inputs
                .insert("write_description".to_string(), InputBinding::String("true".to_string()));
            inputs.insert("write_info_json".to_string(), InputBinding::String("false".to_string()));
        }
        YtDlpOutputKind::Infojson => {
            inputs.insert("write_info_json".to_string(), InputBinding::String("true".to_string()));
            inputs
                .insert("write_description".to_string(), InputBinding::String("false".to_string()));
        }
        YtDlpOutputKind::Comment => {
            inputs.insert("write_comments".to_string(), InputBinding::String("true".to_string()));
            inputs
                .insert("write_description".to_string(), InputBinding::String("false".to_string()));
            inputs.insert("write_info_json".to_string(), InputBinding::String("false".to_string()));
        }
        YtDlpOutputKind::Archive => {
            // Old workflow synthesis had no Archive arm; mirror the annotation
            // sidecar family so only the archive artifact is produced. No
            // `write_archive` token exists in the yt-dlp option spec.
            inputs
                .insert("write_description".to_string(), InputBinding::String("false".to_string()));
            inputs.insert("write_info_json".to_string(), InputBinding::String("false".to_string()));
        }
        YtDlpOutputKind::Annotation => {
            inputs
                .insert("write_description".to_string(), InputBinding::String("false".to_string()));
            inputs.insert("write_info_json".to_string(), InputBinding::String("false".to_string()));
        }
        YtDlpOutputKind::Links => {
            inputs.insert("write_link".to_string(), InputBinding::String("true".to_string()));
            inputs
                .insert("write_description".to_string(), InputBinding::String("false".to_string()));
            inputs.insert("write_info_json".to_string(), InputBinding::String("false".to_string()));
        }
        YtDlpOutputKind::Primary => {}
    }

    if !config.langs.is_empty() {
        inputs.insert("sub_langs".to_string(), InputBinding::String(config.langs.clone()));
    }
    if !config.sub_format.is_empty() {
        inputs.insert("sub_format".to_string(), InputBinding::String(config.sub_format.clone()));
    }
    if !config.convert.is_empty() {
        inputs.insert(
            yt_dlp_convert_input_name_for_kind(config.kind).to_string(),
            InputBinding::String(config.convert.clone()),
        );
    }

    inputs
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding_string(binding: &InputBinding) -> &str {
        match binding {
            InputBinding::String(value) => value,
            InputBinding::Vec(_) => panic!("expected string input binding, got vec"),
        }
    }

    #[test]
    fn ffmpeg_selector_resolves_to_sandbox_relative_deps_path() {
        let selector = yt_dlp_managed_ffmpeg_location_selector();
        // On all platforms (BTreeMap iterates by key order, 3 OSes present),
        // the selector must be a nested template. The key invariant: each
        // branch must resolve to `deps/ffmpeg/{os}/…` WITHOUT double
        // OS-prefix duplication (the original bug produced
        // `macos/deps/ffmpeg/macos/ffmpeg`). macOS is dual-arch, so its
        // inlined dep payload lives under the host-arch segment.
        assert!(
            selector.contains("deps/ffmpeg/linux/ffmpeg"),
            "selector must contain literal deps path: {selector}"
        );
        assert!(
            selector.contains(&format!("deps/ffmpeg/macos/{}/ffmpeg", host_arch_label())),
            "macOS branch must name the host-arch deps path: {selector}"
        );
        assert!(
            selector.contains("deps/ffmpeg/windows/ffmpeg.exe"),
            "selector must contain literal deps path: {selector}"
        );
        // Core regression: no OS label appears before `deps/`
        assert!(
            !selector.contains("linux/deps/"),
            "selector must not double-prefix linux: {selector}"
        );
        assert!(
            !selector.contains("macos/deps/"),
            "selector must not double-prefix macos: {selector}"
        );
        assert!(
            !selector.contains("windows/deps/"),
            "selector must not double-prefix windows: {selector}"
        );
        assert!(
            selector.contains("${context.os == "),
            "selector must be a nested template: {selector}"
        );
    }

    #[test]
    fn deno_selector_resolves_to_sandbox_relative_deps_path() {
        let selector = yt_dlp_managed_js_runtimes_selector();
        assert!(selector.starts_with("deno:"), "selector must start with deno: prefix: {selector}");
        assert!(
            selector.contains("deps/deno/linux/deno"),
            "selector must contain literal deps path: {selector}"
        );
        assert!(
            selector.contains("deps/deno/macos/deno"),
            "selector must contain literal deps path: {selector}"
        );
        assert!(
            selector.contains("deps/deno/windows/deno.exe"),
            "selector must contain literal deps path: {selector}"
        );
        // Core regression: no OS label appears before `deps/`
        assert!(
            !selector.contains("deno:linux/deps/"),
            "selector must not double-prefix linux: {selector}"
        );
        assert!(
            !selector.contains("deno:macos/deps/"),
            "selector must not double-prefix macos: {selector}"
        );
        assert!(
            !selector.contains("deno:windows/deps/"),
            "selector must not double-prefix windows: {selector}"
        );
    }

    #[test]
    fn ffmpeg_selector_has_no_os_prefix_duplication() {
        let selector = yt_dlp_managed_ffmpeg_location_selector();
        // Core regression: no OS label appears before `deps/`
        assert!(
            !selector.starts_with("linux/")
                && !selector.starts_with("macos/")
                && !selector.starts_with("windows/"),
            "selector must not start with an OS label (double-prefix bug): {selector}"
        );
    }

    #[test]
    fn deno_selector_has_no_os_prefix_duplication() {
        let selector = yt_dlp_managed_js_runtimes_selector();
        assert!(
            !selector.starts_with("deno:linux/")
                && !selector.starts_with("deno:macos/")
                && !selector.starts_with("deno:windows/"),
            "selector must not start with deno:OS (double-prefix bug): {selector}"
        );
    }

    #[test]
    fn yt_dlp_primary_variant_inputs_ffmpeg_location_has_no_double_prefix() {
        let config =
            YtDlpOutputVariantConfig { kind: YtDlpOutputKind::Primary, ..Default::default() };
        let inputs = yt_dlp_variant_inputs(&config);
        let ffmpeg_loc = binding_string(
            inputs.get("ffmpeg_location").expect("ffmpeg_location must be set for primary"),
        );
        assert!(
            !ffmpeg_loc.starts_with("linux/")
                && !ffmpeg_loc.starts_with("macos/")
                && !ffmpeg_loc.starts_with("windows/"),
            "ffmpeg_location in variant inputs must not have double OS prefix: {ffmpeg_loc}"
        );
        assert!(
            ffmpeg_loc.contains("deps/ffmpeg/"),
            "ffmpeg_location must reference inlined ffmpeg: {ffmpeg_loc}"
        );
    }

    #[test]
    fn yt_dlp_primary_variant_inputs_js_runtimes_has_no_double_prefix() {
        let config =
            YtDlpOutputVariantConfig { kind: YtDlpOutputKind::Primary, ..Default::default() };
        let inputs = yt_dlp_variant_inputs(&config);
        let js_runtimes =
            binding_string(inputs.get("js_runtimes").expect("js_runtimes must be set for primary"));
        // With 3 OSes, selector is `deno:${context.os == ...}` — the deno:
        // prefix is outside the template, so we check the inner paths.
        assert!(
            js_runtimes.starts_with("deno:"),
            "js_runtimes must start with deno: prefix: {js_runtimes}"
        );
        assert!(
            js_runtimes.contains("deps/deno/linux/deno"),
            "js_runtimes must contain inlined deno path: {js_runtimes}"
        );
        // Core regression: no OS label appears before `deps/` inside the template
        assert!(
            !js_runtimes.contains("linux/deps/"),
            "js_runtimes must not double-prefix linux: {js_runtimes}"
        );
        assert!(
            !js_runtimes.contains("macos/deps/"),
            "js_runtimes must not double-prefix macos: {js_runtimes}"
        );
        assert!(
            !js_runtimes.contains("windows/deps/"),
            "js_runtimes must not double-prefix windows: {js_runtimes}"
        );
    }

    #[test]
    fn yt_dlp_all_variant_inputs_include_js_runtimes() {
        let variants = [
            YtDlpOutputKind::Primary,
            YtDlpOutputKind::Chapters,
            YtDlpOutputKind::Subtitles,
            YtDlpOutputKind::Thumbnails,
            YtDlpOutputKind::Description,
            YtDlpOutputKind::Infojson,
            YtDlpOutputKind::Comment,
            YtDlpOutputKind::Archive,
            YtDlpOutputKind::Annotation,
            YtDlpOutputKind::Links,
        ];
        for kind in variants {
            let config = YtDlpOutputVariantConfig { kind, ..Default::default() };
            let inputs = yt_dlp_variant_inputs(&config);
            let js_runtimes = binding_string(
                inputs
                    .get("js_runtimes")
                    .unwrap_or_else(|| panic!("js_runtimes must be set for {kind:?}")),
            );
            assert!(
                js_runtimes.starts_with("deno:"),
                "js_runtimes must start with deno: prefix for {kind:?}: {js_runtimes}"
            );
            assert!(
                js_runtimes.contains("deps/deno/linux/deno"),
                "js_runtimes must contain inlined deno path for {kind:?}: {js_runtimes}"
            );
            assert!(
                !js_runtimes.contains("linux/deps/"),
                "js_runtimes must not double-prefix linux for {kind:?}: {js_runtimes}"
            );
            assert!(
                !js_runtimes.contains("macos/deps/"),
                "js_runtimes must not double-prefix macos for {kind:?}: {js_runtimes}"
            );
            assert!(
                !js_runtimes.contains("windows/deps/"),
                "js_runtimes must not double-prefix windows for {kind:?}: {js_runtimes}"
            );
        }
    }

    #[test]
    fn yt_dlp_all_variant_inputs_include_ffmpeg_location() {
        let variants = [
            YtDlpOutputKind::Primary,
            YtDlpOutputKind::Chapters,
            YtDlpOutputKind::Subtitles,
            YtDlpOutputKind::Thumbnails,
            YtDlpOutputKind::Description,
            YtDlpOutputKind::Infojson,
            YtDlpOutputKind::Comment,
            YtDlpOutputKind::Archive,
            YtDlpOutputKind::Annotation,
            YtDlpOutputKind::Links,
        ];
        for kind in variants {
            let config = YtDlpOutputVariantConfig { kind, ..Default::default() };
            let inputs = yt_dlp_variant_inputs(&config);
            let ffmpeg_loc = inputs
                .get("ffmpeg_location")
                .unwrap_or_else(|| panic!("ffmpeg_location must be set for {kind:?}"));
            let ffmpeg_loc = match ffmpeg_loc {
                mediapm_conductor::InputBinding::String(s) => s.as_str(),
                other => panic!("ffmpeg_location must be a string for {kind:?}: {other:?}"),
            };
            assert!(
                !ffmpeg_loc.starts_with("linux/"),
                "ffmpeg_location must not start with linux/ for {kind:?}: {ffmpeg_loc}"
            );
            assert!(
                !ffmpeg_loc.starts_with("macos/"),
                "ffmpeg_location must not start with macos/ for {kind:?}: {ffmpeg_loc}"
            );
            assert!(
                !ffmpeg_loc.starts_with("windows/"),
                "ffmpeg_location must not start with windows/ for {kind:?}: {ffmpeg_loc}"
            );
            assert!(
                ffmpeg_loc.contains("deps/ffmpeg/"),
                "ffmpeg_location must reference inlined ffmpeg for {kind:?}: {ffmpeg_loc}"
            );
        }
    }
}

//! Rsgain workflow step synthesis.
//!
//! Produces the conductor workflow steps for one `rsgain` loudness analysis step.
//! Also provides spec-generation functions for building the managed rsgain tool
//! definition from its command, inputs, outputs, and default configuration.

use std::collections::BTreeMap;

#[cfg(feature = "media-tag-edit")]
use mediapm_conductor::WorkflowStepSpec;
use mediapm_conductor::config::CaptureKind;
use mediapm_conductor::{
    InputBinding, NickelDocument, OutputCaptureSpec, SaveMode, ToolInputKind, ToolInputSpec,
    WorkflowSpec,
};

use mediapm_conductor::tools::helpers::build_os_conditional_selector;

use crate::conductor_bridge::constants::{
    INPUT_CONTENT, INPUT_LEADING_ARGS, INPUT_TRAILING_ARGS, OUTPUT_CONTENT,
    OUTPUT_SANDBOX_ARTIFACTS,
};
#[cfg(feature = "media-tag-edit")]
use crate::conductor_bridge::constants::{INPUT_SD_PATTERN, INPUT_SD_REPLACEMENT};
use crate::config::MediaStep;
use crate::config::output_types::ResolvedStepVariantFlow;
#[cfg(feature = "media-tag-edit")]
use crate::config::source_types::step_option_scalar;
#[cfg(feature = "media-tag-edit")]
use crate::config::{MediaStepTool, OutputVariantValue, TransformInputValue};
use crate::error::MediaPmError;

use super::definition::ToolDefinition;
#[cfg(feature = "media-tag-edit")]
use super::ffmpeg::{
    ffmpeg_input_content_name, ffmpeg_output_capture_name, ffmpeg_output_file_regex,
    ffmpeg_output_path_input_name, ffmpeg_sandbox_output_path,
};
#[cfg(feature = "media-tag-edit")]
use super::media_tag_edit::{
    INPUT_ACTION as INPUT_MEDIA_TAG_EDIT_ACTION, INPUT_FFMETADATA_CONTENT,
    INPUT_METADATA as INPUT_MEDIA_TAG_EDIT_METADATA, MEDIA_TAG_EDIT_TOOL_ID,
};
use super::spec::{TokenSpec, assemble_tool_spec, command_option_tokens_for_tool};
#[cfg(feature = "media-tag-edit")]
use super::yt_dlp_inputs::resolve_step_output_binding;
use super::{AutoSaveContext, FfmpegSlotLimits, StepIdAllocator, ToolDeployments, VariantProducer};
#[cfg(feature = "media-tag-edit")]
use super::{
    resolve_input_variant_producer, resolve_selected_dependency_tool_id, resolve_step_tool_id,
    resolve_variant_save, step_option_input_bindings,
};

/// Conductor step ids the rsgain chain emits for one mapping.
///
/// Shared with variant-binding resolution so both derive the same ids from the
/// same mapping.
#[cfg(feature = "media-tag-edit")]
#[derive(Debug, Clone)]
pub(crate) struct RsgainStepIds {
    /// The ffmpeg audio-extract step.
    pub(crate) extract: String,
    /// The rsgain loudness step.
    pub(crate) rsgain: String,
    /// The media-tag-edit ffmetadata export step.
    pub(crate) export_metadata: String,
    /// The sd `ReplayGain` tag rewrite step.
    pub(crate) rewrite_metadata: String,
    /// The sd R128 tag rewrite step.
    pub(crate) rewrite_r128_metadata: String,
    /// The media-tag-edit apply step.
    pub(crate) apply: String,
}

/// Allocates the six step ids of one rsgain mapping, in chain order.
#[cfg(feature = "media-tag-edit")]
pub(crate) fn allocate_rsgain_step_ids(ids: &mut StepIdAllocator, variant: &str) -> RsgainStepIds {
    RsgainStepIds {
        extract: ids.allocate("ffmpeg", variant, Some("extract")),
        rsgain: ids.allocate("rsgain", variant, Some("loudness")),
        export_metadata: ids.allocate("media-tag-edit", variant, Some("export-metadata")),
        rewrite_metadata: ids.allocate("sd", variant, Some("rewrite-metadata")),
        rewrite_r128_metadata: ids.allocate("sd", variant, Some("rewrite-r128-metadata")),
        apply: ids.allocate("media-tag-edit", variant, Some("apply")),
    }
}

/// File extensions the provisioned `rsgain` binary accepts for in-place tagging.
const RSGAIN_RUNTIME_INPUT_EXTENSIONS: &[&str] = &[
    "flac", "ogg", "oga", "spx", "opus", "mp2", "mp3", "mp4", "m4a", "wma", "wv", "ape", "wav",
    "aiff", "aif", "snd", "tak",
];

/// Expands one `rsgain` config step into ffmpeg extract → rsgain → metadata export →
/// sd steps → tag apply.
///
/// ffmpeg extracts analysis audio (metadata stripped). `media-tag-edit` exports tags
/// and applies the merged ffmetadata back onto the source container, canonicalizing
/// tag names itself; the retained `sd` steps are removed in a later task.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when dependency tools are missing, the input
/// variant has no producer, or output variant decoding fails.
#[cfg(feature = "media-tag-edit")]
#[expect(
    clippy::too_many_lines,
    reason = "rsgain chain synthesis keeps the full extract/tag/apply pipeline explicit"
)]
#[expect(
    clippy::too_many_arguments,
    reason = "rsgain chain synthesis threads workflow, planning, dependency resolution, and producer state explicitly to keep orchestration deterministic"
)]
pub(crate) fn synthesize_rsgain_step_chain(
    workflow: &mut WorkflowSpec,
    media_id: &str,
    step_index: usize,
    step: &MediaStep,
    mappings: &[ResolvedStepVariantFlow],
    tool_id: &str,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
    producer_snapshot: &BTreeMap<String, VariantProducer>,
    ids: &mut StepIdAllocator,
    variant_producers: &mut BTreeMap<String, VariantProducer>,
    ffmpeg_slot_limits: FfmpegSlotLimits,
    context: &AutoSaveContext,
) -> Result<(), MediaPmError> {
    let ffmpeg_tool_id = resolve_selected_dependency_tool_id("ffmpeg", generated_doc, deployments)?;
    let sd_tool_id = resolve_selected_dependency_tool_id("sd", generated_doc, deployments)?;
    let media_tag_edit_tool_id =
        resolve_selected_dependency_tool_id(MEDIA_TAG_EDIT_TOOL_ID, generated_doc, deployments)?;
    let rsgain_tool_id = if tool_id.is_empty() {
        resolve_step_tool_id(MediaStepTool::Rsgain, generated_doc, deployments)?
    } else {
        tool_id.to_string()
    };

    for mapping in mappings {
        let producer = resolve_input_variant_producer(&mapping.input, producer_snapshot)
            .ok_or_else(|| {
                MediaPmError::Workflow(format!(
                    "media '{media_id}' step #{step_index} references unknown input variant '{}'",
                    mapping.input
                ))
            })?;
        let rsgain_input_extension =
            resolve_rsgain_input_extension(media_id, step_index, step, producer)?;
        let extract_codec_copy = !rsgain_input_extension.eq_ignore_ascii_case("flac");

        let (input_binding, input_dependency) = producer.to_binding()?;
        let allocated = allocate_rsgain_step_ids(ids, &mapping.output);
        let extract_step_id = allocated.extract;
        let rsgain_step_id = allocated.rsgain;
        let metadata_export_step_id = allocated.export_metadata;
        let metadata_rewrite_step_id = allocated.rewrite_metadata;
        let metadata_r128_rewrite_step_id = allocated.rewrite_r128_metadata;
        let apply_step_id = allocated.apply;

        let output_variant_value = step.output_variants.get(&mapping.output).ok_or_else(|| {
            MediaPmError::Workflow(format!(
                "missing output variant '{}' while resolving output policy",
                mapping.output
            ))
        })?;
        if !matches!(output_variant_value, OutputVariantValue::Generic(_)) {
            return Err(MediaPmError::Workflow(format!(
                "media '{media_id}' step #{step_index} output variant '{}' must decode as rsgain generic output config",
                mapping.output
            )));
        }
        let OutputVariantValue::Generic(output_config) = output_variant_value else {
            unreachable!("validated above");
        };

        let output_binding = resolve_step_output_binding(
            MediaStepTool::Rsgain,
            &step.output_variants,
            &mapping.output,
            ffmpeg_slot_limits,
        )?;
        let apply_output_extension =
            resolve_rsgain_output_extension(Some(&output_config.extension), producer);
        if let (Some(requested), Some(source_ext)) =
            (apply_output_extension.as_deref(), producer.output_extension())
            && !requested.eq_ignore_ascii_case(source_ext)
        {
            return Err(MediaPmError::Workflow(format!(
                "media '{media_id}' step #{step_index} output extension '{requested}' differs from source extension '{source_ext}'; rsgain applies tags in place and cannot change the container"
            )));
        }
        let apply_output_capture = ffmpeg_output_capture_name(0);
        let apply_save_mode = resolve_variant_save(
            output_config.save,
            &mapping.output,
            step_index,
            context,
            step.tool.is_impure(),
        );

        let extract_inputs: BTreeMap<String, InputBinding> = BTreeMap::from([
            (ffmpeg_input_content_name(0), InputBinding::String(input_binding.clone())),
            (
                ffmpeg_output_path_input_name(0),
                InputBinding::String(ffmpeg_sandbox_output_path(0, Some(&rsgain_input_extension))),
            ),
            (INPUT_LEADING_ARGS.to_string(), InputBinding::Vec(vec![])),
            (
                INPUT_TRAILING_ARGS.to_string(),
                InputBinding::Vec(vec!["-map".to_string(), "0:a?".to_string()]),
            ),
            ("codec_copy".to_string(), InputBinding::String(extract_codec_copy.to_string())),
            ("vn".to_string(), InputBinding::String("true".to_string())),
            ("movflags".to_string(), InputBinding::String(String::new())),
            ("map_metadata".to_string(), InputBinding::String("-1".to_string())),
            ("map_chapters".to_string(), InputBinding::String("-1".to_string())),
        ]);
        let mut extract_depends_on = Vec::new();
        if let Some(step_dependency) = input_dependency.clone() {
            extract_depends_on.push(step_dependency);
        }

        workflow.steps.push(WorkflowStepSpec {
            id: extract_step_id.clone(),
            tool: ffmpeg_tool_id.clone(),
            inputs: extract_inputs,
            depends_on: extract_depends_on,
            outputs: BTreeMap::from([(
                apply_output_capture.clone(),
                ffmpeg_slot_output_capture(0),
            )]),
            runtime: None,
        });

        let mut rsgain_inputs: BTreeMap<String, InputBinding> = BTreeMap::from([
            (
                INPUT_CONTENT.to_string(),
                InputBinding::String(format!(
                    "${{step_output.{extract_step_id}.{apply_output_capture}}}"
                )),
            ),
            (
                INPUT_LEADING_ARGS.to_string(),
                InputBinding::Vec(
                    step_option_json_list(step, INPUT_LEADING_ARGS).unwrap_or_default(),
                ),
            ),
            (
                INPUT_TRAILING_ARGS.to_string(),
                InputBinding::Vec(
                    step_option_json_list(step, INPUT_TRAILING_ARGS).unwrap_or_default(),
                ),
            ),
            (
                INPUT_RSGAIN_INPUT_EXTENSION.to_string(),
                InputBinding::String(rsgain_input_extension.clone()),
            ),
        ]);
        for (key, value) in step_option_input_bindings(step) {
            if key != INPUT_RSGAIN_INPUT_EXTENSION {
                rsgain_inputs.insert(key, value);
            }
        }

        workflow.steps.push(WorkflowStepSpec {
            id: rsgain_step_id.clone(),
            tool: rsgain_tool_id.clone(),
            inputs: rsgain_inputs,
            depends_on: vec![extract_step_id.clone()],
            outputs: BTreeMap::from([(
                output_binding.output_name.clone(),
                rsgain_workflow_output_capture(&output_binding.output_name),
            )]),
            runtime: None,
        });

        workflow.steps.push(WorkflowStepSpec {
            id: metadata_export_step_id.clone(),
            tool: media_tag_edit_tool_id.clone(),
            inputs: BTreeMap::from([
                (
                    INPUT_CONTENT.to_string(),
                    InputBinding::String(format!(
                        "${{step_output.{rsgain_step_id}.{}}}",
                        output_binding.output_name
                    )),
                ),
                (
                    INPUT_MEDIA_TAG_EDIT_ACTION.to_string(),
                    InputBinding::String("export_ffmetadata".to_string()),
                ),
            ]),
            depends_on: vec![rsgain_step_id.clone()],
            outputs: BTreeMap::from([(
                OUTPUT_CONTENT.to_string(),
                OutputCaptureSpec {
                    name: OUTPUT_CONTENT.to_string(),
                    capture: CaptureKind::parse_token(&format!(
                        "file:{}",
                        super::media_tag_edit::MEDIA_TAG_EDIT_OUTPUT_FILE
                    ))
                    .expect("valid media-tag-edit ffmetadata export capture token"),
                    save: SaveMode::True,
                    allow_empty: false,
                },
            )]),
            runtime: None,
        });

        // Task 8 removes these sd steps; until then they keep valid operands even
        // though apply already canonicalizes.
        let metadata_rewrite_inputs: BTreeMap<String, InputBinding> = BTreeMap::from([
            (
                INPUT_CONTENT.to_string(),
                InputBinding::String(format!(
                    "${{step_output.{metadata_export_step_id}.{OUTPUT_CONTENT}}}"
                )),
            ),
            (INPUT_LEADING_ARGS.to_string(), InputBinding::Vec(vec![])),
            (INPUT_TRAILING_ARGS.to_string(), InputBinding::Vec(vec![])),
            (INPUT_SD_PATTERN.to_string(), InputBinding::String("(?i)REPLAYGAIN_".to_string())),
            (INPUT_SD_REPLACEMENT.to_string(), InputBinding::String("replaygain_".to_string())),
        ]);

        workflow.steps.push(WorkflowStepSpec {
            id: metadata_rewrite_step_id.clone(),
            tool: sd_tool_id.clone(),
            inputs: metadata_rewrite_inputs,
            depends_on: vec![metadata_export_step_id.clone()],
            outputs: BTreeMap::from([(OUTPUT_CONTENT.to_string(), sd_output_capture())]),
            runtime: None,
        });

        let metadata_r128_rewrite_inputs: BTreeMap<String, InputBinding> = BTreeMap::from([
            (
                INPUT_CONTENT.to_string(),
                InputBinding::String(format!(
                    "${{step_output.{metadata_rewrite_step_id}.{OUTPUT_CONTENT}}}"
                )),
            ),
            (INPUT_LEADING_ARGS.to_string(), InputBinding::Vec(vec![])),
            (INPUT_TRAILING_ARGS.to_string(), InputBinding::Vec(vec![])),
            (INPUT_SD_PATTERN.to_string(), InputBinding::String("(?i)R128_".to_string())),
            (INPUT_SD_REPLACEMENT.to_string(), InputBinding::String("r128_".to_string())),
        ]);

        workflow.steps.push(WorkflowStepSpec {
            id: metadata_r128_rewrite_step_id.clone(),
            tool: sd_tool_id.clone(),
            inputs: metadata_r128_rewrite_inputs,
            depends_on: vec![metadata_rewrite_step_id.clone()],
            outputs: BTreeMap::from([(OUTPUT_CONTENT.to_string(), sd_output_capture())]),
            runtime: None,
        });

        let mut apply_depends_on = vec![metadata_r128_rewrite_step_id.clone()];
        if let Some(step_dependency) = input_dependency {
            apply_depends_on.push(step_dependency);
        }

        workflow.steps.push(WorkflowStepSpec {
            id: apply_step_id.clone(),
            tool: media_tag_edit_tool_id.clone(),
            inputs: BTreeMap::from([
                (INPUT_CONTENT.to_string(), InputBinding::String(input_binding)),
                (
                    INPUT_FFMETADATA_CONTENT.to_string(),
                    InputBinding::String(format!(
                        "${{step_output.{metadata_r128_rewrite_step_id}.{OUTPUT_CONTENT}}}"
                    )),
                ),
                (
                    INPUT_MEDIA_TAG_EDIT_ACTION.to_string(),
                    InputBinding::String("apply_ffmetadata".to_string()),
                ),
                (
                    INPUT_MEDIA_TAG_EDIT_METADATA.to_string(),
                    InputBinding::String("replaygain_reference_loudness=89.0 dB".to_string()),
                ),
            ]),
            depends_on: apply_depends_on,
            outputs: BTreeMap::from([(
                OUTPUT_CONTENT.to_string(),
                OutputCaptureSpec {
                    name: OUTPUT_CONTENT.to_string(),
                    capture: CaptureKind::parse_token(&format!(
                        "file:{}",
                        super::media_tag_edit::MEDIA_TAG_EDIT_OUTPUT_FILE
                    ))
                    .expect("valid rsgain apply capture token"),
                    save: apply_save_mode,
                    allow_empty: false,
                },
            )]),
            runtime: None,
        });

        variant_producers.insert(
            mapping.output.clone(),
            VariantProducer::StepOutput {
                step_id: apply_step_id,
                output_name: OUTPUT_CONTENT.to_string(),
                zip_member: output_binding.zip_member,
                extension: apply_output_extension,
            },
        );
    }

    Ok(())
}

/// Reports an rsgain step that a build without the `media-tag-edit` builtin
/// cannot run.
///
/// The chain's tag-export and tag-apply legs are `media-tag-edit` steps, so a
/// build without that builtin has no way to read the file's tags out or write
/// the gain tags back in. Reported at synthesis rather than skipped: a chain
/// missing its apply leg would hand back a file with no `ReplayGain` tags and no
/// error.
///
/// # Errors
///
/// Always returns [`MediaPmError::Workflow`].
#[cfg(not(feature = "media-tag-edit"))]
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors the chain signature so the step dispatcher needs no cfg of its own"
)]
pub(crate) fn synthesize_rsgain_step_chain(
    _workflow: &mut WorkflowSpec,
    media_id: &str,
    step_index: usize,
    _step: &MediaStep,
    _mappings: &[ResolvedStepVariantFlow],
    _tool_id: &str,
    _generated_doc: &NickelDocument,
    _deployments: &ToolDeployments,
    _producer_snapshot: &BTreeMap<String, VariantProducer>,
    _ids: &mut StepIdAllocator,
    _variant_producers: &mut BTreeMap<String, VariantProducer>,
    _ffmpeg_slot_limits: FfmpegSlotLimits,
    _context: &AutoSaveContext,
) -> Result<(), MediaPmError> {
    Err(MediaPmError::Workflow(format!(
        "media '{media_id}' step #{step_index} uses rsgain, whose tag path runs through the media-tag-edit builtin, which this build does not include: rebuild with the `media-tag-edit` feature"
    )))
}

/// Resolves managed rsgain extraction extension for the ffmpeg audio-extract step.
#[cfg(feature = "media-tag-edit")]
fn resolve_rsgain_input_extension(
    media_id: &str,
    step_index: usize,
    step: &MediaStep,
    input_producer: &VariantProducer,
) -> Result<String, MediaPmError> {
    let configured = step_option_scalar(step, "input_extension")
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_ascii_lowercase);

    let resolved = configured
        .or_else(|| {
            input_producer.output_extension().and_then(|extension| {
                RSGAIN_RUNTIME_INPUT_EXTENSIONS
                    .iter()
                    .any(|candidate| candidate.eq_ignore_ascii_case(extension))
                    .then(|| extension.to_string())
            })
        })
        .unwrap_or_else(|| "flac".to_string());

    if RSGAIN_RUNTIME_INPUT_EXTENSIONS
        .iter()
        .any(|candidate| candidate.eq_ignore_ascii_case(&resolved))
    {
        return Ok(resolved);
    }

    Err(MediaPmError::Workflow(format!(
        "media '{media_id}' step #{step_index} options.input_extension='{resolved}' is unsupported for managed rsgain; supported values are: {}",
        RSGAIN_RUNTIME_INPUT_EXTENSIONS.join(", "),
    )))
}

/// Resolves the effective output extension for the final ffmpeg apply step.
#[must_use]
pub(super) fn resolve_rsgain_output_extension(
    configured_extension: Option<&str>,
    input_producer: &VariantProducer,
) -> Option<String> {
    match configured_extension.map(str::trim) {
        Some("") => None,
        Some(value) => normalize_output_extension(Some(value)),
        None => input_producer
            .output_extension()
            .map(ToString::to_string)
            .or_else(|| Some("mkv".to_string())),
    }
}

#[must_use]
fn normalize_output_extension(extension: Option<&str>) -> Option<String> {
    let extension = extension?.trim();
    if extension.is_empty() {
        return None;
    }
    Some(extension.trim_start_matches('.').to_ascii_lowercase())
}

#[must_use]
#[cfg(feature = "media-tag-edit")]
fn ffmpeg_slot_output_capture(index: usize) -> OutputCaptureSpec {
    OutputCaptureSpec {
        name: ffmpeg_output_capture_name(index),
        capture: CaptureKind::parse_token(&format!(
            "file_regex:{}",
            ffmpeg_output_file_regex(index)
        ))
        .expect("valid rsgain ffmpeg slot capture token"),
        save: SaveMode::True,
        allow_empty: false,
    }
}

#[must_use]
#[cfg(any(feature = "media-tag-edit", test))]
fn rsgain_workflow_output_capture(output_name: &str) -> OutputCaptureSpec {
    OutputCaptureSpec {
        name: output_name.to_string(),
        capture: CaptureKind::parse_token(&format!("file_regex:{}", rsgain_output_file_regex()))
            .expect("valid rsgain workflow output capture token"),
        save: SaveMode::True,
        allow_empty: false,
    }
}

#[must_use]
#[cfg(feature = "media-tag-edit")]
fn sd_output_capture() -> OutputCaptureSpec {
    OutputCaptureSpec {
        name: OUTPUT_CONTENT.to_string(),
        capture: CaptureKind::parse_token("file:inputs/input.ffmeta")
            .expect("valid rsgain sd output capture token"),
        save: SaveMode::True,
        allow_empty: false,
    }
}

#[cfg(feature = "media-tag-edit")]
fn step_option_json_list(step: &MediaStep, key: &str) -> Option<Vec<String>> {
    match step.options.get(key) {
        Some(TransformInputValue::String(value)) => {
            let items: Vec<String> = value.split_whitespace().map(ToString::to_string).collect();
            Some(items)
        }
        None => None,
    }
}

/// Internal rsgain-only input selecting sandbox materialization extension.
const INPUT_RSGAIN_INPUT_EXTENSION: &str = "input_extension";
/// File extensions supported by rsgain command template materialization.
const SUPPORTED_RSGAIN_INPUT_EXTENSIONS: &[&str] = RSGAIN_RUNTIME_INPUT_EXTENSIONS;

const RSGAIN_INPUT_DEFAULTS: &[(&str, &str)] = &[
    ("input_extension", "flac"),
    ("album", "false"),
    ("album_mode", "false"),
    ("target_lufs", "-18"),
    ("tagmode", "i"),
    ("clip_mode", "p"),
    ("true_peak", "true"),
    ("max_peak", "0"),
    ("preserve_mtimes", "true"),
    ("album_aes77", "false"),
    ("dual_mono", "false"),
    ("lowercase", "false"),
    ("opus_mode", ""),
    ("skip_existing", "false"),
    ("preserve_mtime", "false"),
    ("skip_tags", "false"),
    ("dry_run", "false"),
    ("quiet", "false"),
    ("output", ""),
    ("multithread", ""),
    ("loudness", "-18"),
    ("jobs", ""),
    ("preset", ""),
];

const RSGAIN_TOKEN_SPECS: &[(&str, TokenSpec)] = &[
    ("input_extension", TokenSpec::None),
    ("mode", TokenSpec::None),
    ("album", TokenSpec::Bool("--album")),
    ("album_mode", TokenSpec::Bool("--album")),
    ("album_aes77", TokenSpec::Bool("--album-aes77")),
    ("skip_existing", TokenSpec::Bool("--skip-existing")),
    ("tagmode", TokenSpec::Pair("--tagmode")),
    ("target_lufs", TokenSpec::Pair("--loudness")),
    ("loudness", TokenSpec::Pair("--loudness")),
    ("clip_mode", TokenSpec::Pair("--clip-mode")),
    ("true_peak", TokenSpec::Bool("--true-peak")),
    ("dual_mono", TokenSpec::Bool("--dual-mono")),
    ("max_peak", TokenSpec::Pair("--max-peak")),
    ("lowercase", TokenSpec::Bool("--lowercase")),
    ("id3v2_version", TokenSpec::Pair("--id3v2-version")),
    ("opus_mode", TokenSpec::Pair("--opus-mode")),
    ("jobs", TokenSpec::None),
    ("multithread", TokenSpec::None),
    ("preset", TokenSpec::Pair("--preset")),
    ("dry_run", TokenSpec::Bool("--dry-run")),
    ("output", TokenSpec::Pair("--output")),
    ("quiet", TokenSpec::Bool("--quiet")),
    ("skip_tags", TokenSpec::BoolPair("--tagmode", "s")),
    ("preserve_mtime", TokenSpec::Bool("--preserve-mtimes")),
    ("preserve_mtimes", TokenSpec::Bool("--preserve-mtimes")),
];

const RSGAIN_OPTION_INPUTS: &[&str] = &[
    "input_extension",
    "mode",
    "album",
    "album_aes77",
    "skip_existing",
    "tagmode",
    "target_lufs",
    "loudness",
    "clip_mode",
    "true_peak",
    "dual_mono",
    "album_mode",
    "max_peak",
    "lowercase",
    "id3v2_version",
    "opus_mode",
    "multithread",
    "jobs",
    "preset",
    "dry_run",
    "output",
    "quiet",
    "skip_tags",
    "preserve_mtime",
    "preserve_mtimes",
    "loudness_range",
    "integrated_loudness",
    "true_peak_level",
    "lra_loudness",
    "loudness_correction",
    "sample_peak",
    "bit_depth",
    "dynamic_range",
    "dynamic_range_max",
    "dynamic_range_count",
    "dynamic_range_avg",
    "dynamic_range_stdev",
    "dynamic_range_threshold",
    "dynamic_range_histogram",
    "dynamic_range_histogram_count",
    "dynamic_range_histogram_bins",
];

#[must_use]
fn rsgain_input_file_path(extension: &str) -> String {
    format!("inputs/input.{extension}")
}

#[must_use]
fn rsgain_output_file_regex() -> String {
    format!("^inputs/input[.](?:{})$", SUPPORTED_RSGAIN_INPUT_EXTENSIONS.join("|"))
}

#[must_use]
fn build_rsgain_command(command_path: &str) -> Vec<String> {
    let mut command = vec![
        command_path.to_string(),
        format!("${{*inputs.{INPUT_LEADING_ARGS}}}"),
        "custom".to_string(),
    ];
    command.extend(command_option_tokens_for_tool(RSGAIN_OPTION_INPUTS, RSGAIN_TOKEN_SPECS));
    command.push(format!("${{*inputs.{INPUT_TRAILING_ARGS}}}"));
    for extension in SUPPORTED_RSGAIN_INPUT_EXTENSIONS {
        let input_path = rsgain_input_file_path(extension);
        command.push(format!(
            "${{*inputs.{INPUT_RSGAIN_INPUT_EXTENSION} == \"{extension}\" ? inputs.{INPUT_CONTENT}:file({input_path}) | ''}}"
        ));
    }
    command
}

#[must_use]
fn build_rsgain_inputs() -> BTreeMap<String, ToolInputSpec> {
    let mut inputs = BTreeMap::from([
        (
            INPUT_LEADING_ARGS.to_string(),
            ToolInputSpec { kind: ToolInputKind::StringList, required: false },
        ),
        (
            INPUT_TRAILING_ARGS.to_string(),
            ToolInputSpec { kind: ToolInputKind::StringList, required: false },
        ),
        (INPUT_CONTENT.to_string(), ToolInputSpec { kind: ToolInputKind::String, required: false }),
    ]);
    for option_input in RSGAIN_OPTION_INPUTS {
        inputs.insert(
            (*option_input).to_string(),
            ToolInputSpec { kind: ToolInputKind::String, required: false },
        );
    }
    inputs
}

#[must_use]
fn build_rsgain_outputs() -> BTreeMap<String, OutputCaptureSpec> {
    BTreeMap::from([
        (
            OUTPUT_CONTENT.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_CONTENT.to_string(),
                capture: CaptureKind::parse_token(&format!(
                    "file_regex:{}",
                    rsgain_output_file_regex()
                ))
                .expect("valid rsgain workflow output capture token"),
                save: SaveMode::True,
                allow_empty: false,
            },
        ),
        (
            OUTPUT_SANDBOX_ARTIFACTS.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_SANDBOX_ARTIFACTS.to_string(),
                capture: CaptureKind::parse_token("folder:inputs")
                    .expect("valid rsgain folder capture token"),
                save: SaveMode::True,
                allow_empty: true,
            },
        ),
        (
            "stdout".to_string(),
            OutputCaptureSpec {
                name: "stdout".to_string(),
                capture: CaptureKind::parse_token("stdout")
                    .expect("valid rsgain stdout capture token"),
                save: SaveMode::True,
                allow_empty: false,
            },
        ),
        (
            "stderr".to_string(),
            OutputCaptureSpec {
                name: "stderr".to_string(),
                capture: CaptureKind::parse_token("stderr")
                    .expect("valid rsgain stderr capture token"),
                save: SaveMode::True,
                allow_empty: false,
            },
        ),
        (
            "process_code".to_string(),
            OutputCaptureSpec {
                name: "process_code".to_string(),
                capture: CaptureKind::parse_token("process_code")
                    .expect("valid rsgain process_code capture token"),
                save: SaveMode::True,
                allow_empty: false,
            },
        ),
    ])
}

#[must_use]
fn build_rsgain_default_input_defaults() -> BTreeMap<String, InputBinding> {
    let mut defaults = BTreeMap::from([
        (INPUT_LEADING_ARGS.to_string(), InputBinding::Vec(vec![])),
        (INPUT_TRAILING_ARGS.to_string(), InputBinding::Vec(vec![])),
    ]);
    for option_input in RSGAIN_OPTION_INPUTS {
        defaults.entry((*option_input).to_string()).or_default();
    }
    for (key, value) in RSGAIN_INPUT_DEFAULTS {
        defaults.insert(key.to_string(), InputBinding::String(value.to_string()));
    }
    defaults
}

/// Builds the [`ToolDefinition`] for the managed rsgain tool.
#[must_use]
pub(crate) fn build_rsgain_spec(
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
) -> ToolDefinition {
    let command_path = build_os_conditional_selector(os_exec_paths);
    let mut definition = assemble_tool_spec(
        "rsgain",
        content_map,
        build_rsgain_command(&command_path),
        build_rsgain_inputs(),
        build_rsgain_outputs(),
        build_rsgain_default_input_defaults(),
        false, // impure
    );
    // The hermetic stub chain publishes these names in the host environment.
    // Declaring them lets whitelisted rsgain steps receive the invocation log
    // when a run mounts the chain.
    for name in ["MEDIAPM_STUB_MANIFEST", "MEDIAPM_STUB_INVOCATIONS"] {
        definition.spec_mut().runtime.inherited_env_vars.push(name.to_owned());
    }
    definition
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_rsgain_outputs_use_regex_for_content() {
        let outputs = build_rsgain_outputs();
        assert!(outputs.contains_key(OUTPUT_CONTENT));
        let content = &outputs[OUTPUT_CONTENT];
        assert!(
            content.capture.to_token().starts_with("file_regex:"),
            "got: {}",
            content.capture.to_token()
        );
    }

    #[test]
    fn build_rsgain_outputs_include_standard_captures() {
        let outputs = build_rsgain_outputs();
        assert!(outputs.contains_key("stdout"), "missing stdout output");
        assert!(outputs.contains_key("stderr"), "missing stderr output");
        assert!(outputs.contains_key("process_code"), "missing process_code output");
    }

    #[test]
    fn build_rsgain_defaults_match_expected_loudness_profile() {
        let defaults = build_rsgain_default_input_defaults();
        assert_eq!(defaults.get("target_lufs"), Some(&InputBinding::String("-18".to_string())));
        assert_eq!(defaults.get("album"), Some(&InputBinding::String("false".to_string())));
        assert_eq!(defaults.get("tagmode"), Some(&InputBinding::String("i".to_string())));
        assert_eq!(defaults.get("true_peak"), Some(&InputBinding::String("true".to_string())));
        assert_eq!(defaults.get("clip_mode"), Some(&InputBinding::String("p".to_string())));
        assert_eq!(defaults.get("max_peak"), Some(&InputBinding::String("0".to_string())));
    }

    #[test]
    fn build_rsgain_command_includes_input_extension_conditionals() {
        let command = build_rsgain_command("rsgain");
        assert!(command.iter().any(|c| c.contains("custom")), "expected 'custom' subcommand");
        assert!(
            command.iter().any(|c| c.contains("input_extension")),
            "expected input_extension conditionals"
        );
        assert!(
            command.iter().any(|c| c.contains("m4a")),
            "expected m4a input_extension conditional branch"
        );
        assert!(
            !command.iter().any(|c| c.contains("mkv")),
            "mkv must not be passed directly to rsgain; video flows use ffmpeg extract"
        );
    }

    #[test]
    fn build_rsgain_spec_uses_os_exec_paths() {
        let content_map = BTreeMap::new();
        let os_exec_paths = BTreeMap::from([("linux".into(), "rsgain".into())]);
        let runtime = build_rsgain_spec(content_map, &os_exec_paths).runtime();
        assert_eq!(runtime.impure, Some(false));
    }

    #[test]
    fn rsgain_output_file_regex_matches_staged_input_paths_and_rejects_bare_name() {
        let regex = regex::Regex::new(&rsgain_output_file_regex())
            .expect("rsgain output file regex must compile");
        for &ext in SUPPORTED_RSGAIN_INPUT_EXTENSIONS {
            let staged = rsgain_input_file_path(ext);
            assert!(
                regex.is_match(&staged),
                "regex must match staged path '{staged}' for extension '{ext}'"
            );
        }
        assert!(
            !regex.is_match("input.flac"),
            "bare input.flac must not match; the capture must anchor to the staged path"
        );
    }

    #[test]
    fn rsgain_workflow_output_capture_matches_staged_default_path() {
        let capture = rsgain_workflow_output_capture(OUTPUT_CONTENT);
        let token = capture.capture.to_token();
        let pattern =
            token.strip_prefix("file_regex:").expect("output capture token must be a file_regex");
        let regex = regex::Regex::new(pattern).expect("capture token pattern must compile");
        assert!(
            regex.is_match(&rsgain_input_file_path("flac")),
            "workflow output capture must match the staged default path"
        );
    }
}

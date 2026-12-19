//! Media-tagger workflow step synthesis.
//!
//! Produces the conductor workflow steps for one `media-tagger` metadata step.
//!
//! The tagging step uses the managed `media-tagger` tool definition
//! ([`build_media_tagger_spec`]), a self-binary payload tool provisioned by
//! sync that runs `mediapm tool media-tagger --sandbox .` inside the sandbox.

use std::collections::BTreeMap;
use std::path::Path;

use mediapm_conductor::config::CaptureKind;
use mediapm_conductor::{
    InputBinding, NickelDocument, OutputCaptureSpec, SaveMode, ToolKindSpec, ToolRuntime, ToolSpec,
    WorkflowSpec, WorkflowStepSpec,
};

use crate::conductor_bridge::constants::{
    INPUT_CONTENT, INPUT_LEADING_ARGS, INPUT_TRAILING_ARGS, OUTPUT_CONTENT,
    OUTPUT_SANDBOX_ARTIFACTS,
};
use crate::conductor_bridge::sync::{ToolDeployments, find_active_tool_spec};
use crate::config::MediaStep;
use crate::config::output_types::{OutputVariantValue, ResolvedStepVariantFlow};
use crate::config::source_types::step_option_scalar;
use crate::error::MediaPmError;

use super::definition::ToolDefinition;
use super::ffmpeg::{
    ffmpeg_input_content_name, ffmpeg_output_capture_name, ffmpeg_output_file_path,
    ffmpeg_output_path_input_name,
};
use super::media_tag_edit::{
    INPUT_COVER_ART_CONTENT, INPUT_FFMETADATA_CONTENT, MEDIA_TAG_EDIT_OUTPUT_FILE,
    MEDIA_TAG_EDIT_REPORT_FILE, MEDIA_TAG_EDIT_TOOL_ID, OUTPUT_REPORT,
};
use super::yt_dlp_inputs::resolve_step_output_binding;
use super::{
    AutoSaveContext, FfmpegSlotLimits, StepIdAllocator, VariantProducer,
    resolve_input_variant_producer, step_option_input_bindings, variant_to_output_capture_spec,
};

/// Conductor step ids media-tagger synthesis emits for one mapping.
///
/// Shared with variant-binding resolution so both derive the same ids from the
/// same mapping.
#[derive(Debug, Clone)]
pub(crate) struct MediaTaggerStepIds {
    /// The media-tagger metadata step.
    pub(crate) metadata: String,
    /// The ffmpeg remux step.
    pub(crate) apply: String,
    /// The media-tag-edit writer step.
    pub(crate) write: String,
}

/// Allocates the three step ids of one media-tagger mapping.
pub(crate) fn allocate_media_tagger_step_ids(
    ids: &mut StepIdAllocator,
    variant: &str,
) -> MediaTaggerStepIds {
    MediaTaggerStepIds {
        metadata: ids.allocate(MEDIA_TAGGER_TOOL_ID, variant, Some("metadata")),
        apply: ids.allocate("ffmpeg", variant, Some("apply")),
        write: ids.allocate("media-tag-edit", variant, Some("write")),
    }
}

/// Fixed sandbox output file path for the ffmetadata artifact.
///
/// The tagging step captures it as a `file:` output and the media-tagger tool
/// writes it at the same sandbox-relative path, so the capture and the write
/// cannot disagree about where the document lands. This document is the stable
/// inter-step contract between the tagger and the media-tag-edit step.
pub(crate) const MEDIA_TAGGER_OUTPUT_FILE: &str = "metadata/output.ffmeta";

/// The logical tool id for `media-tagger`.
///
/// One spelling for the tool definition and the generated document's retention set.
pub(crate) const MEDIA_TAGGER_TOOL_ID: &str = "media-tagger";

/// Regex matching the apply step's single ffmpeg output file (slot 0).
///
/// Mirrors the private `ffmpeg::ffmpeg_output_file_regex(0)` pattern so the
/// apply step (synthesized here, not by the ffmpeg synthesizer) captures the
/// output regardless of the container-override extension.
const MEDIA_TAGGER_APPLY_OUTPUT_FILE_REGEX: &str = r"^output-0(?:[.][^/\\]+)?$";

/// Synthesizes one media-tagger step as a metadata-fetch + ffmpeg-remux +
/// media-tag-edit chain.
///
/// Each variant-flow mapping produces three consecutive [`WorkflowStepSpec`]s:
///
/// - a **metadata** step running the managed `media-tagger` builtin, emitting
///   the ffmetadata document on `OUTPUT_CONTENT`, and
/// - a **remux** step running ffmpeg as a stream-preserving remux only (no tag
///   values injected), and
/// - a **writer** step running the `media-tag-edit` builtin, applying the
///   ffmetadata to the remuxed file.
///
/// The writer step's output registers as the `mapping.output` variant producer.
///
/// # Errors
///
/// Returns `MediaPmError::Workflow` when the input variant has no producer,
/// the `ffmpeg` or `media-tag-edit` dependency tool is not active, or the output
/// variant is missing.
#[expect(
    clippy::too_many_arguments,
    reason = "media-tagger synthesis creates dependent metadata, remux, and writer steps while preserving explicit planning inputs and tool resolution state"
)]
#[expect(
    clippy::too_many_lines,
    reason = "synthesis is a linear 3-step expansion (metadata, remux, writer) kept in one place for clarity"
)]
pub(crate) fn synthesize_media_tagger_step(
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
    media_tagger_cache_dir: &Path,
    context: &AutoSaveContext,
    source_identifiers: &crate::config::MediaIdentifiers,
) -> Result<(), MediaPmError> {
    let ffmpeg_tool_id = resolve_media_tagger_ffmpeg_tool_id(step, generated_doc, deployments)?;
    let writer_tool_id = super::resolve_selected_dependency_tool_id(
        MEDIA_TAG_EDIT_TOOL_ID,
        generated_doc,
        deployments,
    )?;
    let ffmpeg_bin_for_metadata = resolve_media_tagger_ffmpeg_bin(step);

    let mut pending_variant_updates = Vec::new();

    for mapping in mappings {
        let Some(producer) = resolve_input_variant_producer(&mapping.input, producer_snapshot)
        else {
            return Err(MediaPmError::Workflow(format!(
                "media '{media_id}' step #{step_index} references unknown input variant '{}'",
                mapping.input
            )));
        };
        let (input_binding, input_dependency) = producer.to_binding()?;

        let allocated = allocate_media_tagger_step_ids(ids, &mapping.output);
        let metadata_step_id = allocated.metadata;
        let remux_step_id = allocated.apply;
        let writer_step_id = allocated.write;
        let output_binding = resolve_step_output_binding(
            step.tool,
            &step.output_variants,
            &mapping.output,
            FfmpegSlotLimits::default(),
        )?;
        let output_variant_value = step.output_variants.get(&mapping.output).ok_or_else(|| {
            MediaPmError::Workflow(format!(
                "missing output variant '{}' while resolving output policy",
                mapping.output
            ))
        })?;
        let remux_output_name = ffmpeg_output_capture_name(0);
        let writer_output_name = OUTPUT_CONTENT.to_string();

        // Metadata step: run media-tagger to produce the ffmetadata document.
        let mut metadata_depends_on = Vec::new();
        if let Some(step_dependency) = input_dependency.clone() {
            metadata_depends_on.push(step_dependency);
        }
        workflow.steps.push(WorkflowStepSpec {
            id: metadata_step_id.clone(),
            tool: tool_id.to_string(),
            inputs: build_media_tagger_metadata_inputs(
                step,
                &input_binding,
                &ffmpeg_bin_for_metadata,
                media_tagger_cache_dir.to_str().unwrap_or(""),
                source_identifiers,
            ),
            depends_on: metadata_depends_on,
            outputs: BTreeMap::from([
                (
                    OUTPUT_CONTENT.to_string(),
                    OutputCaptureSpec {
                        name: OUTPUT_CONTENT.to_string(),
                        capture: CaptureKind::parse_token(&format!(
                            "file:{MEDIA_TAGGER_OUTPUT_FILE}"
                        ))
                        .expect("valid media-tagger output capture token"),
                        save: SaveMode::Full,
                        allow_empty: false,
                    },
                ),
                (
                    OUTPUT_SANDBOX_ARTIFACTS.to_string(),
                    OutputCaptureSpec {
                        name: OUTPUT_SANDBOX_ARTIFACTS.to_string(),
                        capture: CaptureKind::parse_token("folder:coverart")
                            .expect("valid media-tagger coverart capture token"),
                        save: SaveMode::True,
                        allow_empty: true,
                    },
                ),
            ]),
            runtime: None,
        });

        // Remux step: stream-preserving ffmpeg remux only; no tag values.
        let mut remux_depends_on = Vec::new();
        if let Some(step_dependency) = input_dependency {
            remux_depends_on.push(step_dependency);
        }
        workflow.steps.push(WorkflowStepSpec {
            id: remux_step_id.clone(),
            tool: ffmpeg_tool_id.clone(),
            inputs: build_media_tagger_apply_inputs(step, &input_binding),
            depends_on: remux_depends_on,
            outputs: BTreeMap::from([(
                remux_output_name.clone(),
                build_media_tagger_apply_output(
                    &remux_output_name,
                    &mapping.output,
                    output_variant_value,
                    step_index,
                    context,
                    step.tool.is_impure(),
                )?,
            )]),
            runtime: None,
        });

        // Writer step: apply ffmetadata (and cover art) to the remuxed file.
        let mut writer_inputs: BTreeMap<String, InputBinding> = BTreeMap::from([
            (
                INPUT_CONTENT.to_string(),
                InputBinding::String(format!(
                    "${{step_output.{remux_step_id}.{remux_output_name}}}"
                )),
            ),
            (
                INPUT_FFMETADATA_CONTENT.to_string(),
                InputBinding::String(format!(
                    "${{step_output.{metadata_step_id}.{OUTPUT_CONTENT}}}"
                )),
            ),
            (
                INPUT_COVER_ART_CONTENT.to_string(),
                InputBinding::String(format!(
                    "${{step_output.{metadata_step_id}.{OUTPUT_SANDBOX_ARTIFACTS}}}"
                )),
            ),
        ]);
        if let Some(value) =
            step_option_scalar(step, "delete_tags").map(str::trim).filter(|value| !value.is_empty())
        {
            writer_inputs
                .insert("delete_tags".to_string(), InputBinding::String(value.to_string()));
        }
        if let Some(value) = step_option_scalar(step, "delete_stream_tags")
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            writer_inputs
                .insert("delete_stream_tags".to_string(), InputBinding::String(value.to_string()));
        }
        workflow.steps.push(WorkflowStepSpec {
            id: writer_step_id.clone(),
            tool: writer_tool_id.clone(),
            inputs: writer_inputs,
            depends_on: vec![metadata_step_id.clone(), remux_step_id.clone()],
            outputs: BTreeMap::from([
                (
                    writer_output_name.clone(),
                    OutputCaptureSpec {
                        name: writer_output_name.clone(),
                        capture: CaptureKind::parse_token(&format!(
                            "file:{MEDIA_TAG_EDIT_OUTPUT_FILE}"
                        ))
                        .expect("valid media-tag-edit output capture token"),
                        save: variant_to_output_capture_spec(
                            &writer_output_name,
                            &mapping.output,
                            output_variant_value,
                            step_index,
                            context,
                            step.tool.is_impure(),
                        )?
                        .save,
                        allow_empty: false,
                    },
                ),
                (
                    OUTPUT_REPORT.to_string(),
                    OutputCaptureSpec {
                        name: OUTPUT_REPORT.to_string(),
                        capture: CaptureKind::parse_token(&format!(
                            "file:{MEDIA_TAG_EDIT_REPORT_FILE}"
                        ))
                        .expect("valid media-tag-edit report capture token"),
                        save: SaveMode::True,
                        allow_empty: false,
                    },
                ),
            ]),
            runtime: None,
        });

        pending_variant_updates.push((
            mapping.output.clone(),
            VariantProducer::StepOutput {
                step_id: writer_step_id,
                output_name: writer_output_name,
                zip_member: output_binding.zip_member,
                extension: None,
            },
        ));
    }

    for (output_variant, producer) in pending_variant_updates {
        variant_producers.insert(output_variant, producer);
    }

    Ok(())
}

/// Builds the metadata step's input bindings for one variant flow.
///
/// `input_binding` is the source content binding resolved from the input
/// producer; `ffmpeg_bin_for_metadata` seeds the `ffmpeg_bin` option when the
/// step does not override it. Synthesizer-owned options (`ffmpeg_version`,
/// `output_container`) are dropped; nothing here renders a command, because the
/// tool spec owns the command template and the payload tool reads the rendered
/// inputs inside the sandbox.
fn build_media_tagger_metadata_inputs(
    step: &MediaStep,
    input_binding: &str,
    ffmpeg_bin_for_metadata: &str,
    cache_dir: &str,
    source_identifiers: &crate::config::MediaIdentifiers,
) -> BTreeMap<String, InputBinding> {
    let mut inputs: BTreeMap<String, InputBinding> = BTreeMap::from([(
        INPUT_CONTENT.to_string(),
        InputBinding::String(input_binding.to_string()),
    )]);
    inputs.extend(step_option_input_bindings(step));
    // Consumed by this synthesizer, never forwarded to media-tagger.
    inputs.remove("ffmpeg_version");
    inputs.remove("output_container");
    // Step overrides beat source identifiers, per key (D6). Step option
    // identifier keys were filtered out of step_option_input_bindings, so
    // insert overrides first, then fill from source identifiers.
    for key in [
        "musicbrainz_recording_id",
        "musicbrainz_release_id",
        "musicbrainz_release_group_id",
        "musicbrainz_track_id",
        "isrc",
        "discid",
        "iswc",
    ] {
        if let Some(value) = step_option_scalar(step, key) {
            inputs.insert(key.to_string(), InputBinding::String(value.to_string()));
        }
    }
    let source_id_pairs: [(&str, Option<String>); 7] = [
        (
            "musicbrainz_recording_id",
            source_identifiers
                .musicbrainz_recording_id
                .as_explicit()
                .map(|v| v.as_str().to_string()),
        ),
        (
            "musicbrainz_release_id",
            source_identifiers.musicbrainz_release_id.as_explicit().map(|v| v.as_str().to_string()),
        ),
        (
            "musicbrainz_release_group_id",
            source_identifiers
                .musicbrainz_release_group_id
                .as_explicit()
                .map(|v| v.as_str().to_string()),
        ),
        (
            "musicbrainz_track_id",
            source_identifiers.musicbrainz_track_id.as_explicit().map(|v| v.as_str().to_string()),
        ),
        ("isrc", source_identifiers.isrc.as_explicit().map(|v| v.as_str().to_string())),
        ("discid", source_identifiers.discid.as_explicit().map(|v| v.as_str().to_string())),
        ("iswc", source_identifiers.iswc.as_explicit().map(|v| v.as_str().to_string())),
    ];
    for (key, value) in source_id_pairs {
        if !inputs.contains_key(key)
            && let Some(value) = value
        {
            inputs.insert(key.to_string(), InputBinding::String(value));
        }
    }
    inputs
        .entry("ffmpeg_bin".to_string())
        .or_insert_with(|| InputBinding::String(ffmpeg_bin_for_metadata.to_string()));
    // R48/R51: cache_dir and auth_file travel as inherited env refs (never
    // instance-key material). The service exports both; the step binds the
    // environment references rather than literal host paths.
    let _ = cache_dir;
    inputs.insert(
        "cache_dir".to_string(),
        InputBinding::String("${env.MEDIAPM_TAGGER_CACHE_DIR}".to_string()),
    );
    inputs.insert(
        "auth_file".to_string(),
        InputBinding::String("${env.MEDIAPM_AUTH_FILE}".to_string()),
    );
    inputs
}

/// Returns one media-tagger step option as a boolean, defaulting to `true`.
///
/// Missing, empty, or unrecognized values preserve the current media, so the
/// absent form never behaves like an explicit `false`.
fn media_tagger_step_option_bool(step: &MediaStep, key: &str) -> bool {
    match step_option_scalar(step, key).map(str::trim).map(str::to_ascii_lowercase) {
        Some(value) if value == "false" => false,
        Some(value) if value == "true" => true,
        _ => true,
    }
}

/// Returns true when the step requests deleting all per-stream tags/blocks.
fn media_tagger_step_delete_stream_tags_all(step: &MediaStep) -> bool {
    step_option_scalar(step, "delete_stream_tags")
        .map(str::trim)
        .is_some_and(|value| value.eq_ignore_ascii_case("all"))
}

/// Builds the remux step's input bindings for one variant flow.
///
/// The remux step is a stream-preserving ffmpeg remux only: it copies streams
/// without injecting tag values. The media-tag-edit step applies tags afterwards.
fn build_media_tagger_apply_inputs(
    step: &MediaStep,
    input_binding: &str,
) -> BTreeMap<String, InputBinding> {
    let mut inputs: BTreeMap<String, InputBinding> = BTreeMap::from([(
        ffmpeg_input_content_name(0),
        InputBinding::String(input_binding.to_string()),
    )]);
    inputs
        .insert(ffmpeg_output_path_input_name(0), InputBinding::String(ffmpeg_output_file_path(0)));
    inputs.insert(INPUT_LEADING_ARGS.to_string(), InputBinding::Vec(vec![]));
    inputs.insert("codec_copy".to_string(), InputBinding::String("true".to_string()));
    // No explicit `-vn`: the stream mapping below decides which video streams,
    // if any, reach the output.
    inputs.insert("vn".to_string(), InputBinding::String("false".to_string()));

    let delete_stream_tags_all = media_tagger_step_delete_stream_tags_all(step);
    let preserve_images = media_tagger_step_option_bool(step, "preserve_existing_images");

    let mut trailing_args = if preserve_images {
        vec!["-map".to_string(), "0".to_string()]
    } else {
        vec![
            "-map".to_string(),
            "0".to_string(),
            "-map".to_string(),
            "-v".to_string(),
            "-map".to_string(),
            "V".to_string(),
            "-map".to_string(),
            "-0:t?".to_string(),
        ]
    };
    if delete_stream_tags_all {
        trailing_args.push("-map_metadata:s".to_string());
        trailing_args.push("-1".to_string());
    }
    inputs.insert(INPUT_TRAILING_ARGS.to_string(), InputBinding::Vec(trailing_args));

    if let Some(output_container) = step_option_scalar(step, "output_container")
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        inputs.insert("container".to_string(), InputBinding::String(output_container.to_string()));
    }

    inputs
}

/// Builds the apply step's single slot-0 output capture.
///
/// The capture matches the ffmpeg slot-0 output file regardless of the
/// container-override extension; the save mode derives from the step's
/// output-variant configuration, resolved against the declared variant name the
/// hierarchy selector matches rather than against the capture key.
///
/// # Errors
///
/// Returns [`MediaPmError::ConfigValidation`] with code `MPM-E011` when the
/// output variant declares a shape that cannot be one capture.
fn build_media_tagger_apply_output(
    apply_output_name: &str,
    variant: &str,
    output_variant_value: &OutputVariantValue,
    step_index: usize,
    context: &AutoSaveContext,
    step_impure: bool,
) -> Result<OutputCaptureSpec, MediaPmError> {
    let save = variant_to_output_capture_spec(
        apply_output_name,
        variant,
        output_variant_value,
        step_index,
        context,
        step_impure,
    )?
    .save;
    Ok(OutputCaptureSpec {
        name: apply_output_name.to_string(),
        capture: CaptureKind::parse_token(&format!(
            "file_regex:{MEDIA_TAGGER_APPLY_OUTPUT_FILE_REGEX}"
        ))
        .expect("valid media-tagger apply capture token"),
        save,
        allow_empty: false,
    })
}

/// Resolves the selected ffmpeg tool id for one `media-tagger` step.
///
/// The `ffmpeg_version` option is consumed by this synthesizer (never
/// forwarded as a metadata input). An unset option or the `"global"` selector
/// resolves the active ffmpeg tool; a pinned version request also resolves
/// through the active ffmpeg tool because managed [`mediapm_conductor::ToolSpec`] entries carry
/// no version field to match against (the old version-filtering registry
/// lookup has no equivalent in the content-addressed tool registry).
///
/// # Errors
///
/// Returns `MediaPmError::Workflow` when no active ffmpeg tool is registered
/// in the conductor machine config.
fn resolve_media_tagger_ffmpeg_tool_id(
    step: &MediaStep,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
) -> Result<String, MediaPmError> {
    let requested_version =
        step_option_scalar(step, "ffmpeg_version").map(str::trim).filter(|value| !value.is_empty());

    match requested_version {
        // No pin or the "global" selector: use the active ffmpeg tool.
        None | Some("global") => {
            let (_, spec) = find_active_tool_spec(generated_doc, deployments, "ffmpeg")
                .ok_or_else(|| {
                    MediaPmError::Workflow(
                        "media-tagger step requires active logical tool 'ffmpeg' for metadata apply"
                            .to_string(),
                    )
                })?;
            Ok(spec.name.clone())
        }
        // Pinned `ffmpeg_version`: any registered ffmpeg tool satisfies the
        // request (managed specs carry no version data to match); prefer the
        // active entry.
        Some(requested_version) => {
            let (_, spec) =
                find_active_tool_spec(generated_doc, deployments, "ffmpeg").ok_or_else(|| {
                    MediaPmError::Workflow(format!(
                        "media-tagger step requested ffmpeg_version '{requested_version}', but no matching ffmpeg tool is registered in conductor machine config"
                    ))
                })?;
            Ok(spec.name.clone())
        }
    }
}

/// Resolves the ffmpeg executable path passed into the metadata-fetch stage.
fn resolve_media_tagger_ffmpeg_bin(step: &MediaStep) -> String {
    if let Some(explicit_bin) =
        step_option_scalar(step, "ffmpeg_bin").map(str::trim).filter(|value| !value.is_empty())
    {
        return explicit_bin.to_string();
    }

    "ffmpeg".to_string()
}

/// Builds media-tagger output capture spec map.
///
/// The primary content output is the ffmetadata document consumed by
/// media-tag-edit. The typed tag payload remains an internal representation
/// parsed by the editor, not the step contract.
///
/// These are live defaults, so the cover-art folder tolerates an empty match:
/// whether a release has artwork is the provider's answer, not the run's, and a
/// track without it must not fail the step.
#[must_use]
fn build_media_tagger_outputs() -> BTreeMap<String, OutputCaptureSpec> {
    BTreeMap::from([
        (
            OUTPUT_CONTENT.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_CONTENT.to_string(),
                capture: CaptureKind::parse_token(&format!("file:{MEDIA_TAGGER_OUTPUT_FILE}"))
                    .expect("valid media-tagger default output capture token"),
                save: SaveMode::True,
                allow_empty: false,
            },
        ),
        (
            OUTPUT_SANDBOX_ARTIFACTS.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_SANDBOX_ARTIFACTS.to_string(),
                capture: CaptureKind::parse_token("folder:coverart")
                    .expect("valid media-tagger coverart capture token"),
                save: SaveMode::True,
                allow_empty: true,
            },
        ),
        (
            "stdout".to_string(),
            OutputCaptureSpec {
                name: "stdout".to_string(),
                capture: CaptureKind::parse_token("stdout")
                    .expect("valid media-tagger stdout capture token"),
                save: SaveMode::True,
                allow_empty: false,
            },
        ),
        (
            "stderr".to_string(),
            OutputCaptureSpec {
                name: "stderr".to_string(),
                capture: CaptureKind::parse_token("stderr")
                    .expect("valid media-tagger stderr capture token"),
                save: SaveMode::True,
                allow_empty: false,
            },
        ),
        (
            "process_code".to_string(),
            OutputCaptureSpec {
                name: "process_code".to_string(),
                capture: CaptureKind::parse_token("process_code")
                    .expect("valid media-tagger process_code capture token"),
                save: SaveMode::True,
                allow_empty: false,
            },
        ),
    ])
}

/// Declared defaults for the media-tagger tool spec (R35/R36/R48).
///
/// Every wired option that has a constant default is declared here so the spec
/// carries the default (identity material). Values are derived from the
/// constants — no duplicated literals. `cache_dir` is intentionally absent: it
/// is bound to `${env.MEDIAPM_TAGGER_CACHE_DIR}` at synthesis time (R48), never
/// as a literal default, so moving the cache does not re-key a step.
///
/// Identity: declared defaults are work identity (a change re-runs). A rebuilt
/// binary with unchanged declarations is a tool upgrade and keeps identity
/// (`src/mediapm/AGENTS.md:51`); invalidation is explicit (`media invalidate`,
/// `sync --repin-tools`). Documents that omitted `max_input_slots`/`max_output_slots`
/// now mean 64.
#[must_use]
fn build_media_tagger_default_inputs() -> BTreeMap<String, mediapm_conductor::InputBinding> {
    use crate::builtins::media_tagger::{
        DEFAULT_ACOUSTID_ENDPOINT, DEFAULT_ARTISTS_GENRES, DEFAULT_CA_PROVIDERS,
        DEFAULT_CAA_APPROVED_ONLY, DEFAULT_CAA_ENDPOINT, DEFAULT_CAA_IMAGE_SIZE,
        DEFAULT_CACHE_EXPIRY_SECONDS, DEFAULT_COVER_ART_SLOT_COUNT,
        DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE, DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
        DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ, DEFAULT_ENABLE_RATINGS,
        DEFAULT_ENABLE_TAG_SAVING, DEFAULT_FOLKSONOMY_TAGS, DEFAULT_GENRES_FILTER,
        DEFAULT_JOIN_GENRES, DEFAULT_MAX_GENRES, DEFAULT_MIN_GENRE_USAGE,
        DEFAULT_MUSICBRAINZ_ENDPOINT, DEFAULT_ONLY_MY_GENRES, DEFAULT_PRESERVE_EXISTING_IMAGES,
        DEFAULT_RELEASE_ARS, DEFAULT_SAVE_IMAGES_TO_TAGS, DEFAULT_STANDALONE_ARTIST_GENRES,
        DEFAULT_TRACK_ARS, DEFAULT_USE_CACHE, DEFAULT_USE_GENRES, DEFAULT_WRITE_IMAGES,
        DEFAULT_WRITE_TAGS,
    };

    let mut defaults = BTreeMap::new();
    let mut insert = |name: &str, value: String| {
        defaults.insert(name.to_string(), mediapm_conductor::InputBinding::String(value));
    };

    insert("acoustid_endpoint", DEFAULT_ACOUSTID_ENDPOINT.to_string());
    insert("cache_expiry_seconds", DEFAULT_CACHE_EXPIRY_SECONDS.to_string());
    insert("caa_approved_only", DEFAULT_CAA_APPROVED_ONLY.to_string());
    insert("caa_endpoint", DEFAULT_CAA_ENDPOINT.to_string());
    insert("caa_image_size", DEFAULT_CAA_IMAGE_SIZE.to_string());
    insert("ca_providers", DEFAULT_CA_PROVIDERS.to_string());
    insert("cover_art_slot_count", DEFAULT_COVER_ART_SLOT_COUNT.to_string());
    insert("embed_only_one_front_image", DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE.to_string());
    insert(
        "enable_logged_in_features_acoustid",
        DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID.to_string(),
    );
    insert(
        "enable_logged_in_features_musicbrainz",
        DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ.to_string(),
    );
    insert("enable_ratings", DEFAULT_ENABLE_RATINGS.to_string());
    insert("enable_tag_saving", DEFAULT_ENABLE_TAG_SAVING.to_string());
    insert("genres_filter", DEFAULT_GENRES_FILTER.to_string());
    insert("join_genres", DEFAULT_JOIN_GENRES.to_string());
    insert("max_genres", DEFAULT_MAX_GENRES.to_string());
    insert("min_genre_usage", DEFAULT_MIN_GENRE_USAGE.to_string());
    insert("musicbrainz_endpoint", DEFAULT_MUSICBRAINZ_ENDPOINT.to_string());
    insert("only_my_genres", DEFAULT_ONLY_MY_GENRES.to_string());
    insert("preserve_existing_images", DEFAULT_PRESERVE_EXISTING_IMAGES.to_string());
    insert("release_ars", DEFAULT_RELEASE_ARS.to_string());
    insert("track_ars", DEFAULT_TRACK_ARS.to_string());
    insert("save_images_to_tags", DEFAULT_SAVE_IMAGES_TO_TAGS.to_string());
    insert("use_genres", DEFAULT_USE_GENRES.to_string());
    insert("artists_genres", DEFAULT_ARTISTS_GENRES.to_string());
    insert("standalone_artist_genres", DEFAULT_STANDALONE_ARTIST_GENRES.to_string());
    insert("folksonomy_tags", DEFAULT_FOLKSONOMY_TAGS.to_string());
    insert("use_cache", DEFAULT_USE_CACHE.to_string());
    insert("write_images", DEFAULT_WRITE_IMAGES.to_string());
    insert("write_tags", DEFAULT_WRITE_TAGS.to_string());

    defaults
}

/// Builds the tool definition the conductor dispatches `media-tagger` through.
///
/// The tool is a self-binary payload tool: the sync provisions the mediapm
/// executable as its content map and the command runs
/// `mediapm tool media-tagger ...` inside the sandbox. The declared outputs
/// are the captures every run records — the ffmetadata document and the
/// cover-art folder — and each step says which of them it saves.
///
/// The declared inputs enumerate every option a `media-tagger` step may bind.
/// The step's bindings remain the source of values: no default lives here, but
/// plan-build validation uses this set to reject unknown step options.
#[must_use]
#[expect(
    clippy::too_many_lines,
    reason = "declarative spec builder enumerates the full media-tagger input and command surface in one place"
)]
pub(crate) fn build_media_tagger_spec(
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
) -> ToolDefinition {
    use mediapm_conductor::ToolInputKind;
    use mediapm_conductor::tools::helpers::build_os_conditional_selector;
    let command_path = build_os_conditional_selector(os_exec_paths);
    let accepted_inputs = [
        "acoustid_endpoint",
        "cache_dir",
        "cache_expiry_seconds",
        "caa_approved_only",
        "caa_endpoint",
        "caa_image_size",
        "ca_providers",
        "cover_art_slot_count",
        "embed_only_one_front_image",
        "enable_logged_in_features_acoustid",
        "enable_logged_in_features_musicbrainz",
        "enable_ratings",
        "enable_tag_saving",
        "ffmpeg_bin",
        "ffmpeg_version",
        "genres_filter",
        "include_user_collections",
        "include_user_genres",
        "include_user_ratings",
        "include_user_tags",
        "join_genres",
        "max_genres",
        "min_genre_usage",
        "musicbrainz_endpoint",
        "only_my_genres",
        "output_container",
        "preserve_existing_images",
        "delete_stream_tags",
        "delete_tags",
        "musicbrainz_recording_id",
        "musicbrainz_release_id",
        "musicbrainz_release_group_id",
        "musicbrainz_track_id",
        "isrc",
        "discid",
        "iswc",
        "release_ars",
        "track_ars",
        "save_images_to_tags",
        "use_genres",
        "artists_genres",
        "standalone_artist_genres",
        "folksonomy_tags",
        "write_images",
        "write_tags",
        "use_cache",
        "auth_file",
    ];
    let mut inputs: BTreeMap<String, mediapm_conductor::ToolInputSpec> = accepted_inputs
        .into_iter()
        .map(|name| {
            (
                name.to_string(),
                mediapm_conductor::ToolInputSpec { kind: ToolInputKind::String, required: false },
            )
        })
        .collect();
    inputs.insert(
        INPUT_CONTENT.to_string(),
        mediapm_conductor::ToolInputSpec { kind: ToolInputKind::String, required: false },
    );
    let mut command = vec![
        command_path,
        "${*inputs.auth_file ? --auth-file | ''}".to_string(),
        "${*inputs.auth_file ? inputs.auth_file | ''}".to_string(),
        "tool".to_string(),
        "media-tagger".to_string(),
        "--sandbox".to_string(),
        ".".to_string(),
        "--output".to_string(),
        MEDIA_TAGGER_OUTPUT_FILE.to_string(),
        format!("${{*inputs.{INPUT_CONTENT} ? --input | ''}}"),
        format!("${{*inputs.{INPUT_CONTENT} ? inputs.{INPUT_CONTENT}:file(input/content) | ''}}"),
    ];
    for name in accepted_inputs {
        let flag = format!("--{}", name.replace('_', "-"));
        command.push(format!("${{*inputs.{name} ? {flag} | ''}}"));
        command.push(format!("${{*inputs.{name} ? inputs.{name} | ''}}"));
    }
    // R48/R51: cache_dir and auth_file travel as env refs (never key material); inherit for runner fallback.
    let spec = ToolSpec {
        version: None,
        kind: ToolKindSpec::Executable {
            command,
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: MEDIA_TAGGER_TOOL_ID.to_string(),
        inputs,
        default_inputs: build_media_tagger_default_inputs(),
        outputs: build_media_tagger_outputs(),
        runtime: ToolRuntime {
            impure: Some(true),
            max_concurrent_calls: Some(1),
            content_map,
            inherited_env_vars: vec![
                "MEDIAPM_TAGGER_CACHE_DIR".to_string(),
                "MEDIAPM_AUTH_FILE".to_string(),
            ],
            ..ToolRuntime::default()
        },
    };
    ToolDefinition::new(spec)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::config::source_types::TransformInputValue;
    use crate::config::{MediaIdentifiers, MediaStepTool};

    #[test]
    fn media_tagger_caps_concurrency_and_inherits_the_retry_default() {
        let runtime = build_media_tagger_spec(BTreeMap::new(), &BTreeMap::new()).runtime();
        assert_eq!(
            runtime.max_concurrent_calls,
            Some(1),
            "media-tagger must run one instance at a time, because it writes shared AcoustID state"
        );
        assert_eq!(
            runtime.max_retries,
            mediapm_conductor::config::DEFAULT_TOOL_MAX_RETRIES,
            "media-tagger must inherit the document default rather than restating one"
        );
    }

    #[test]
    fn build_media_tagger_outputs_include_standard_captures() {
        let outputs = build_media_tagger_outputs();
        assert!(outputs.contains_key("stdout"), "missing stdout output");
        assert!(outputs.contains_key("stderr"), "missing stderr output");
        assert!(outputs.contains_key("process_code"), "missing process_code output");
    }

    /// The cover-art default tolerates an empty extraction.
    ///
    /// Whether a cover image exists is a property of the release, not of the
    /// run: a track with no artwork on the provider legitimately produces an
    /// empty cover-art directory, and a folder capture treats that as a failure.
    #[test]
    fn the_cover_art_default_tolerates_an_empty_match() {
        let outputs = build_media_tagger_outputs();
        assert!(
            outputs[OUTPUT_SANDBOX_ARTIFACTS].allow_empty,
            "cover art is optional for a release, so an empty extraction must not fail the step",
        );
    }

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

    /// The tool definition is an ordinary payload tool: it runs the mediapm
    /// binary out of process and carries the executable as its content map.
    #[test]
    fn the_tool_definition_is_a_payload_tool() {
        let (spec, runtime) =
            build_media_tagger_spec(sample_content_map(), &sample_os_exec_paths()).into_parts();

        assert!(
            matches!(spec.kind, ToolKindSpec::Executable { .. }),
            "media-tagger must run as a payload command"
        );
        assert_eq!(spec.name, MEDIA_TAGGER_TOOL_ID);
        assert_eq!(runtime.content_map.len(), 4, "the executable is the whole payload");
        assert_eq!(
            runtime.impure,
            Some(true),
            "tagging reaches the network, so the step is impure"
        );
        assert_eq!(
            runtime.max_concurrent_calls,
            Some(1),
            "one concurrent call by default (R49): the on-disk cache is single-writer"
        );
        assert_eq!(
            spec.default_inputs.get("use_cache"),
            Some(&mediapm_conductor::InputBinding::String("true".to_string())),
            "use_cache default must be declared (R47)"
        );
        for key in [
            "delete_tags",
            "delete_stream_tags",
            "preserve_existing_images",
            "ffmpeg_bin",
            "ffmpeg_version",
            "output_container",
            "use_cache",
        ] {
            assert!(spec.inputs.contains_key(key), "missing declared option input '{key}'");
        }
        assert!(
            spec.outputs.contains_key(OUTPUT_CONTENT)
                && spec.outputs.contains_key(OUTPUT_SANDBOX_ARTIFACTS),
            "both artifacts a run produces must be capturable, got {:?}",
            spec.outputs.keys().collect::<Vec<_>>(),
        );
    }

    /// The spec's command matches the sandbox CLI contract: it invokes
    /// `mediapm tool media-tagger` with --sandbox/--output/--input.
    #[test]
    fn the_spec_command_matches_the_sandbox_cli_contract() {
        let (spec, _runtime) =
            build_media_tagger_spec(sample_content_map(), &sample_os_exec_paths()).into_parts();
        let ToolKindSpec::Executable { command, .. } = spec.kind else {
            panic!("expected executable tool kind");
        };
        let joined = command.join(" ");
        let tool_pos = command
            .iter()
            .position(|token| token == "tool")
            .expect("command must invoke tool subcommand");
        assert_eq!(
            &command[tool_pos..tool_pos + 4],
            ["tool", "media-tagger", "--sandbox", "."],
            "command must invoke `mediapm tool media-tagger --sandbox .`: {joined}"
        );
        assert!(
            !command.iter().any(|token| token == "builtin"),
            "command must not use the old builtin subcommand: {joined}"
        );
        assert!(joined.contains("--output"), "command must pass --output: {joined}");
        assert!(
            joined.contains(MEDIA_TAGGER_OUTPUT_FILE),
            "command must pass the fixed output file: {joined}"
        );
        assert!(joined.contains("--input"), "command must pass --input: {joined}");
        assert!(
            !joined.contains("--input-content"),
            "must not use stale --input-content flag: {joined}"
        );
        assert!(
            joined.contains("inputs.input_content"),
            "command must reference the declared input_content name: {joined}"
        );
        assert!(
            !joined.contains("inputs.content ?") && !joined.contains("inputs.content:"),
            "command must not reference undeclared 'content' input name: {joined}"
        );
    }

    /// R51: the spec declares `auth_file` and passes it before the `tool`
    /// subcommand so the payload receives the host credential path as an
    /// explicit step input.
    #[test]
    fn the_spec_declares_auth_file_input_and_passes_it_before_tool() {
        let (spec, _runtime) =
            build_media_tagger_spec(sample_content_map(), &sample_os_exec_paths()).into_parts();
        assert!(
            spec.inputs.contains_key("auth_file"),
            "media-tagger spec must declare auth_file input"
        );
        assert!(
            spec.runtime.inherited_env_vars.iter().any(|name| name == "MEDIAPM_AUTH_FILE"),
            "media-tagger spec must inherit MEDIAPM_AUTH_FILE (R51, mirrors R48): {:?}",
            spec.runtime.inherited_env_vars
        );
        let ToolKindSpec::Executable { command, .. } = spec.kind else {
            panic!("expected executable tool kind");
        };
        assert!(
            command.len() >= 5,
            "command must start with executable + auth-file pair + tool subcommand: {command:?}"
        );
        assert_eq!(
            command[1], "${*inputs.auth_file ? --auth-file | ''}",
            "command[1] must be the --auth-file flag conditional"
        );
        assert_eq!(
            command[2], "${*inputs.auth_file ? inputs.auth_file | ''}",
            "command[2] must be the auth_file value conditional"
        );
        assert_eq!(command[3], "tool", "command[3] must be the tool subcommand");
    }

    /// R48: `cache_dir` is bound to an inherited env ref (never key material).
    #[test]
    fn build_media_tagger_metadata_inputs_default_cache_dir() {
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: vec![],
            output_variants: BTreeMap::new(),
            options: BTreeMap::new(),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
            "ffmpeg",
            "/workspace/cache/media-tagger",
            &MediaIdentifiers::default(),
        );
        assert_eq!(
            inputs.get("cache_dir").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("${env.MEDIAPM_TAGGER_CACHE_DIR}"),
            "cache_dir must be the inherited env ref (R48)"
        );
    }

    /// R51: `auth_file` travels as an inherited env ref (never key material), like `cache_dir`.
    #[test]
    fn build_media_tagger_metadata_inputs_binds_auth_file_env_ref() {
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: vec![],
            output_variants: BTreeMap::new(),
            options: BTreeMap::new(),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
            "ffmpeg",
            "/workspace/cache/media-tagger",
            &MediaIdentifiers::default(),
        );
        assert_eq!(
            inputs.get("auth_file").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("${env.MEDIAPM_AUTH_FILE}"),
            "auth_file must be the inherited env ref (R51), not a literal path"
        );
        assert!(
            inputs.get("auth_file").is_some_and(|v| matches!(v, mediapm_conductor::InputBinding::String(s) if s.starts_with("${env."))),
            "auth_file must be an environment reference, not a literal path"
        );
    }

    /// R48: a user-supplied `cache_dir` option does not override the env ref.
    #[test]
    fn build_media_tagger_metadata_inputs_step_cache_dir_wins() {
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: vec![],
            output_variants: BTreeMap::new(),
            options: BTreeMap::from([(
                "cache_dir".to_string(),
                TransformInputValue::String("/user/cache".to_string()),
            )]),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
            "ffmpeg",
            "/workspace/cache/media-tagger",
            &MediaIdentifiers::default(),
        );
        assert_eq!(
            inputs.get("cache_dir").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("${env.MEDIAPM_TAGGER_CACHE_DIR}"),
            "cache_dir must remain the inherited env ref even when user sets option (R48)"
        );
    }

    /// R35/R36/R48: the spec declares defaults from constants and never a
    /// literal `cache_dir`. The cache path is bound at synthesis time as an env
    /// ref so it travels as an inherited env value (not key material).
    #[test]
    fn media_tagger_spec_defaults_match_constants_and_omit_cache_dir_literal() {
        use crate::builtins::media_tagger::{
            DEFAULT_COVER_ART_SLOT_COUNT, DEFAULT_STANDALONE_ARTIST_GENRES, DEFAULT_USE_CACHE,
            DEFAULT_USE_GENRES, DEFAULT_WRITE_IMAGES, DEFAULT_WRITE_TAGS,
        };

        let spec =
            build_media_tagger_spec(sample_content_map(), &sample_os_exec_paths()).into_spec();

        assert_eq!(
            spec.default_inputs.get("write_tags"),
            Some(&mediapm_conductor::InputBinding::String(DEFAULT_WRITE_TAGS.to_string())),
            "write_tags default must come from the constant"
        );
        assert_eq!(
            spec.default_inputs.get("write_images"),
            Some(&mediapm_conductor::InputBinding::String(DEFAULT_WRITE_IMAGES.to_string())),
            "write_images default must come from the constant"
        );
        assert_eq!(
            spec.default_inputs.get("cover_art_slot_count"),
            Some(&mediapm_conductor::InputBinding::String(
                DEFAULT_COVER_ART_SLOT_COUNT.to_string()
            )),
            "cover_art_slot_count default must come from the constant (R35: 64)"
        );
        assert_eq!(
            spec.default_inputs.get("use_genres"),
            Some(&mediapm_conductor::InputBinding::String(DEFAULT_USE_GENRES.to_string())),
            "use_genres default must come from the constant"
        );
        assert_eq!(
            spec.default_inputs.get("standalone_artist_genres"),
            Some(&mediapm_conductor::InputBinding::String(
                DEFAULT_STANDALONE_ARTIST_GENRES.to_string()
            )),
            "standalone_artist_genres default must come from the constant (D9: presets carry defaults)"
        );
        assert_eq!(
            spec.default_inputs.get("use_cache"),
            Some(&mediapm_conductor::InputBinding::String(DEFAULT_USE_CACHE.to_string())),
            "use_cache default must come from the constant"
        );
        assert!(
            !spec.default_inputs.contains_key("cache_dir"),
            "cache_dir has no literal default; synthesis binds ${{env.MEDIAPM_TAGGER_CACHE_DIR}} (R48)"
        );

        // Generated-config/doc path proof (R48): synthesis binds the env ref.
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: vec![],
            output_variants: BTreeMap::new(),
            options: BTreeMap::new(),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
            "ffmpeg",
            "/workspace/cache/media-tagger",
            &MediaIdentifiers::default(),
        );
        assert_eq!(
            inputs.get("cache_dir").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("${env.MEDIAPM_TAGGER_CACHE_DIR}"),
            "generated step input must bind cache_dir as the env ref, not a literal path"
        );
    }

    /// Step 4b (R48): the inherited env ref for `cache_dir` is not key material.
    /// Same inputs but different resolved `MEDIAPM_TAGGER_CACHE_DIR` values keep
    /// the same instance key; changing a declared work input (`use_cache`) changes it.
    #[test]
    fn media_tagger_cache_dir_env_binding_does_not_key_but_use_cache_does() {
        use mediapm_conductor::instance_key::{derive_instance_key, key_material_for_tool};
        use mediapm_conductor::instance_key_secret::ResolvedSecretMode;

        let (spec, _runtime) =
            build_media_tagger_spec(sample_content_map(), &sample_os_exec_paths()).into_parts();
        let ToolKindSpec::Executable { command, .. } = spec.kind else {
            panic!("expected executable tool kind");
        };

        // cache_dir is bound to an inherited env ref (R48); other inputs are stable.
        let mut raw_bindings = BTreeMap::new();
        raw_bindings.insert("cache_dir".to_string(), "${env.MEDIAPM_TAGGER_CACHE_DIR}".to_string());
        raw_bindings.insert("use_cache".to_string(), "true".to_string());
        raw_bindings
            .insert("input_content".to_string(), "${step_output.upstream.content}".to_string());

        let mut input_values_a = BTreeMap::new();
        input_values_a.insert("cache_dir".to_string(), b"/cache/a".to_vec());
        input_values_a.insert("use_cache".to_string(), b"true".to_vec());
        input_values_a.insert("input_content".to_string(), b"hash-a".to_vec());

        let mut input_values_b = input_values_a.clone();
        input_values_b.insert("cache_dir".to_string(), b"/cache/b".to_vec());

        let literal_env = BTreeMap::new(); // MEDIAPM_TAGGER_CACHE_DIR is inherited, not a literal
        let mode = ResolvedSecretMode::Unkeyed;

        let material_a =
            key_material_for_tool(&command, &input_values_a, &raw_bindings, &literal_env, &mode);
        let material_b =
            key_material_for_tool(&command, &input_values_b, &raw_bindings, &literal_env, &mode);
        let key_a = derive_instance_key("media-tagger", &material_a, mode.clone());
        let key_b = derive_instance_key("media-tagger", &material_b, mode.clone());
        assert_eq!(
            key_a, key_b,
            "different resolved MEDIAPM_TAGGER_CACHE_DIR values must not change the instance key (R48)"
        );

        // Changing a real work input (use_cache) must change the key.
        let mut raw_bindings_c = raw_bindings.clone();
        raw_bindings_c.insert("use_cache".to_string(), "false".to_string());
        let mut input_values_c = input_values_a.clone();
        input_values_c.insert("use_cache".to_string(), b"false".to_vec());
        let material_c =
            key_material_for_tool(&command, &input_values_c, &raw_bindings_c, &literal_env, &mode);
        let key_c = derive_instance_key("media-tagger", &material_c, mode);
        assert_ne!(key_a, key_c, "changing use_cache must change the instance key");
    }

    /// Builds a media-tagger step with the given `output_container` option.
    fn media_tagger_step(output_container: Option<&str>) -> MediaStep {
        MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: vec![],
            output_variants: BTreeMap::new(),
            options: output_container
                .map(|value| {
                    BTreeMap::from([(
                        "output_container".to_string(),
                        TransformInputValue::String(value.to_string()),
                    )])
                })
                .unwrap_or_default(),
        }
    }

    /// The apply/remux step is stream-preserving only and carries no tag values.
    ///
    /// Tag values are applied by the media-tag-edit step after the remux. The ffmpeg
    /// remux must not receive ffmetadata content, metadata mapping, or typed tag
    /// payloads.
    #[test]
    fn build_media_tagger_apply_inputs_is_a_stream_preserving_remux_without_tag_values() {
        let step = media_tagger_step(None);
        let source_binding = "${external_data.blake3:abc}";
        let inputs = build_media_tagger_apply_inputs(&step, source_binding);

        assert_eq!(
            inputs.get("codec_copy").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("true")
        );
        assert_eq!(
            inputs.get("vn").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("false")
        );
        assert_eq!(
            inputs.get(INPUT_LEADING_ARGS),
            Some(&mediapm_conductor::InputBinding::Vec(vec![])),
        );
        assert_eq!(
            inputs.get(INPUT_TRAILING_ARGS),
            Some(&mediapm_conductor::InputBinding::Vec(vec!["-map".to_string(), "0".to_string()])),
            "default preservation keeps every source stream, including attached pictures",
        );
        assert_eq!(
            inputs.get(&ffmpeg_input_content_name(0)).and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some(source_binding),
            "the source keeps the binding its producer resolved",
        );
        assert_eq!(
            inputs.get(&ffmpeg_output_path_input_name(0)).and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some(ffmpeg_output_file_path(0).as_str()),
            "the output path is the slot-0 file the apply capture matches",
        );
        for forbidden in ["ffmetadata_content", "map_metadata", "tag_payload_content"] {
            assert!(
                !inputs.contains_key(forbidden),
                "remux step must not receive tag-bearing input '{forbidden}': {inputs:?}"
            );
        }
        assert!(
            !inputs.contains_key("container"),
            "a step that names no output_container must not constrain the muxer",
        );
    }

    /// No ffmpeg step in the generated media-tagger workflow receives tag values.
    ///
    /// The remux step must be a stream-preserving ffmpeg pass only; tag values
    /// travel through the typed payload to the media-tag-edit step.
    #[test]
    fn no_ffmpeg_step_in_the_generated_workflow_receives_tag_values() {
        let mut options = BTreeMap::new();
        options.insert(
            "delete_stream_tags".to_string(),
            TransformInputValue::String("all".to_string()),
        );
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: vec![],
            output_variants: BTreeMap::new(),
            options,
        };
        let inputs = build_media_tagger_apply_inputs(&step, "${external_data.blake3:abc}");

        for forbidden in ["ffmetadata_content", "map_metadata", "tag_payload_content"] {
            assert!(
                !inputs.contains_key(forbidden),
                "ffmpeg remux input '{forbidden}' must not be present: {inputs:?}"
            );
        }
        let trailing_args = inputs.get(INPUT_TRAILING_ARGS).expect("trailing args present");
        let parsed: Vec<String> = match trailing_args {
            mediapm_conductor::InputBinding::String(s) => {
                serde_json::from_str(s).expect("trailing args are valid JSON")
            }
            mediapm_conductor::InputBinding::Vec(v) => v.clone(),
        };
        assert!(
            !parsed.iter().any(|arg| arg == "-metadata" || arg == "-map_metadata"),
            "ffmpeg remux trailing args must not inject or map tag metadata: {parsed:?}"
        );
        assert!(
            !parsed.iter().any(|arg| arg.contains("ffmetadata")),
            "ffmpeg remux trailing args must not reference ffmetadata: {parsed:?}"
        );
    }

    /// Stream-tag deletion and image preservation flags control remux-step stripping.
    #[test]
    fn build_media_tagger_apply_inputs_respects_preservation_flags() {
        let mut options = BTreeMap::new();
        options.insert(
            "delete_stream_tags".to_string(),
            TransformInputValue::String("all".to_string()),
        );
        options.insert(
            "preserve_existing_images".to_string(),
            TransformInputValue::String("false".to_string()),
        );
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: vec![],
            output_variants: BTreeMap::new(),
            options,
        };
        let inputs = build_media_tagger_apply_inputs(&step, "input");

        assert_eq!(
            inputs.get(INPUT_TRAILING_ARGS),
            Some(&mediapm_conductor::InputBinding::Vec(vec![
                "-map".to_string(),
                "0".to_string(),
                "-map".to_string(),
                "-v".to_string(),
                "-map".to_string(),
                "V".to_string(),
                "-map".to_string(),
                "-0:t?".to_string(),
                "-map_metadata:s".to_string(),
                "-1".to_string(),
            ])),
            "explicit false strips attached-picture video streams and source stream tags",
        );
        for forbidden in ["ffmetadata_content", "map_metadata", "tag_payload_content"] {
            assert!(
                !inputs.contains_key(forbidden),
                "remux step must not receive tag-bearing input '{forbidden}': {inputs:?}"
            );
        }
    }

    /// Applies ffmpeg with the tagger apply-step mapping/metadata args and
    /// returns parsed stream disposition/tag summaries for assertions.
    #[expect(
        clippy::too_many_lines,
        reason = "test helper keeps the ffmpeg/ffprobe setup and parsing explicit"
    )]
    fn probe_apply_result(
        trailing_args: &[&str],
        with_attached_pic: bool,
    ) -> (Vec<(String, String, String)>, String) {
        use std::process::Command;

        let env_pairs = crate::child_env::default_host_inherited_env_pairs();
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let fixture =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/media/demo.mkv");
        let src = tmp.path().join(if with_attached_pic { "src.mp4" } else { "src.mkv" });
        if with_attached_pic {
            let status = fixture_generator::ffmpeg_command(&env_pairs)
                .args([
                    "-v",
                    "error",
                    "-y",
                    "-i",
                    fixture.to_str().expect("fixture path"),
                    "-f",
                    "lavfi",
                    "-i",
                    "color=c=green:s=16x16:d=1",
                    "-map",
                    "0",
                    "-map",
                    "1:v:0",
                    "-c",
                    "copy",
                    "-c:v:1",
                    "mjpeg",
                    "-metadata:s:v:0",
                    "language=eng",
                    "-metadata:s:a:0",
                    "language=jpn",
                    "-disposition:v:1",
                    "attached_pic",
                    src.to_str().expect("src path"),
                ])
                .status()
                .expect("ffmpeg");
            assert!(status.success(), "ffmpeg failed to create attached-pic source");
        } else {
            let status = fixture_generator::ffmpeg_command(&env_pairs)
                .args([
                    "-v",
                    "error",
                    "-y",
                    "-i",
                    fixture.to_str().expect("fixture path"),
                    "-c",
                    "copy",
                    "-metadata:s:v:0",
                    "language=eng",
                    "-metadata:s:a:0",
                    "language=jpn",
                    src.to_str().expect("src path"),
                ])
                .status()
                .expect("ffmpeg");
            assert!(status.success(), "ffmpeg failed to create tagged-stream source");
        }
        let meta = tmp.path().join("meta.ffmeta");
        std::fs::write(&meta, ";FFMETADATA1\nartist=NewArtist\n").expect("write ffmetadata");
        let out = tmp.path().join(if with_attached_pic { "out.mp4" } else { "out.mkv" });
        let mut cmd = fixture_generator::ffmpeg_command(&env_pairs);
        cmd.args([
            "-v",
            "error",
            "-y",
            "-i",
            src.to_str().expect("src path"),
            "-i",
            meta.to_str().expect("meta path"),
            "-map_metadata",
            "1",
            "-map_chapters",
            "0",
            "-c",
            "copy",
        ]);
        cmd.args(trailing_args);
        cmd.arg(out.to_str().expect("out path"));
        let status = cmd.status().expect("ffmpeg apply");
        assert!(status.success(), "ffmpeg apply failed");
        let mut probe = Command::new("ffprobe");
        mediapm_utils::child_env::apply_std(&mut probe, &env_pairs);
        let probe = probe
            .args([
                "-v",
                "error",
                "-show_entries",
                "stream=codec_type:stream_tags=language:stream_disposition=attached_pic",
                "-of",
                "compact=p=0",
                out.to_str().expect("out path"),
            ])
            .output()
            .expect("ffprobe");
        assert!(probe.status.success(), "ffprobe failed");
        let text = String::from_utf8_lossy(&probe.stdout).to_string();
        let streams = text
            .lines()
            .filter(|line| line.contains("codec_type="))
            .map(|line| {
                let mut codec = String::new();
                let mut attached = String::new();
                let mut language = String::new();
                for part in line.split('|') {
                    if let Some(value) = part.strip_prefix("codec_type=") {
                        codec = value.to_string();
                    } else if let Some(value) = part.strip_prefix("disposition:attached_pic=") {
                        attached = value.to_string();
                    } else if let Some(value) = part.strip_prefix("tag:language=") {
                        language = value.to_string();
                    }
                }
                (codec, attached, language)
            })
            .collect();
        (streams, text)
    }

    /// The default apply mapping preserves source stream tags and attached pictures.
    #[test]
    fn the_default_apply_mapping_preserves_stream_tags_and_attached_pictures() {
        let (streams, _) = probe_apply_result(&["-map", "0"], true);
        assert!(
            streams.iter().any(|(codec, attached, _)| codec == "video" && attached == "1"),
            "default preservation must keep attached-picture streams: {streams:?}"
        );
        assert!(
            streams.iter().any(|(codec, _, lang)| codec == "audio" && lang == "jpn"),
            "default preservation must keep stream tags: {streams:?}"
        );
    }

    /// Explicit false flags strip source stream tags and attached pictures.
    #[test]
    fn the_apply_mapping_strips_stream_tags_and_attached_pictures_when_disabled() {
        let (streams, _) = probe_apply_result(
            &["-map", "0", "-map", "-v", "-map", "V", "-map", "-0:t?", "-map_metadata:s", "-1"],
            true,
        );
        assert!(
            !streams.iter().any(|(_, attached, _)| attached == "1"),
            "preserve_existing_images=false must remove attached-picture streams: {streams:?}"
        );
        assert!(
            streams.iter().any(|(codec, attached, _)| codec == "video" && attached == "0"),
            "ordinary video streams must survive attached-picture removal: {streams:?}"
        );
        assert!(
            streams.iter().all(|(_, _, lang)| lang != "eng" && lang != "jpn"),
            "delete_stream_tags=all must strip source stream tags: {streams:?}"
        );
    }

    /// A step's `output_container` option reaches the apply step's command.
    ///
    /// The user-level guarantee: asking for a container is enough to get it.
    /// The option is the only way a media-tagger step can override the muxer,
    /// and dropping it would silently write the tool's own default instead.
    #[test]
    fn build_media_tagger_apply_inputs_forwards_a_container_override() {
        let step = media_tagger_step(Some("mp4"));
        let inputs = build_media_tagger_apply_inputs(&step, "input");

        assert_eq!(
            inputs.get("container").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("mp4")
        );
    }
}

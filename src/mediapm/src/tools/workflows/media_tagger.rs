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

use crate::conductor_bridge::constants::{INPUT_CONTENT, OUTPUT_CONTENT, OUTPUT_SANDBOX_ARTIFACTS};
use crate::conductor_bridge::sync::ToolDeployments;
use crate::config::MediaStep;
use crate::config::output_types::ResolvedStepVariantFlow;
use crate::config::source_types::step_option_scalar;
use crate::error::MediaPmError;

use super::definition::ToolDefinition;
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
    /// The media-tag-edit writer step.
    pub(crate) apply: String,
}

/// Allocates the two step ids of one media-tagger mapping.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when either allocation is rejected
/// (empty variant, malformed description, or a duplicate suffix).
pub(crate) fn allocate_media_tagger_step_ids(
    ids: &mut StepIdAllocator,
    variant: &str,
) -> Result<MediaTaggerStepIds, MediaPmError> {
    Ok(MediaTaggerStepIds {
        metadata: ids.allocate(&[variant], "metadata")?,
        apply: ids.allocate(&[variant], "apply")?,
    })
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

/// Extensions that identify a Matroska-family container by name.
///
/// The writer detects Matroska by magic bytes; plan-build validation only has
/// the producer's tracked extension, so it recognizes the family's usual file
/// names and leaves an unknown extension to the writer's runtime check.
const MATROSKA_EXTENSIONS: &[&str] = &["mkv", "mka", "mks", "mk3d", "webm"];

/// Refuses media-tagger options the metadata + writer chain cannot honor.
///
/// The writer applies the metadata to the untouched source media: nothing
/// remuxes the file, so an option that only a remux could implement is an
/// error rather than a silent no-op. Per-name Matroska stream-tag deletion
/// stays supported because the writer implements it.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] naming the media, step, option, and why
/// the option is unsupported.
pub(crate) fn validate_media_tagger_options(
    media_id: &str,
    step_index: usize,
    step: &MediaStep,
    producers: &BTreeMap<String, VariantProducer>,
) -> Result<(), MediaPmError> {
    if let Some(value) = step_option_scalar(step, "output_container") {
        return Err(MediaPmError::Workflow(format!(
            "media '{media_id}' step #{step_index} option 'output_container' is '{value}', but media-tagger keeps the source container and extension; select a container with a preceding ffmpeg step instead"
        )));
    }
    if step_option_scalar(step, "preserve_existing_images")
        .map(str::trim)
        .is_some_and(|value| value.eq_ignore_ascii_case("false"))
    {
        return Err(MediaPmError::Workflow(format!(
            "media '{media_id}' step #{step_index} option 'preserve_existing_images' is 'false', but media-tagger always preserves existing images and attachments; strip them with a preceding ffmpeg step instead"
        )));
    }
    let Some(value) =
        step_option_scalar(step, "delete_stream_tags").map(str::trim).filter(|v| !v.is_empty())
    else {
        return Ok(());
    };
    let selection =
        crate::builtins::media_tag_edit::DeleteStreamTags::parse(value).map_err(|error| {
            MediaPmError::Workflow(format!(
                "media '{media_id}' step #{step_index} option 'delete_stream_tags': {error}"
            ))
        })?;
    if selection.all {
        return Err(MediaPmError::Workflow(format!(
            "media '{media_id}' step #{step_index} option 'delete_stream_tags' is 'all', but media-tagger only deletes named per-stream tags; name the tags to delete, or strip every per-track block with a preceding ffmpeg step instead"
        )));
    }
    let extension = step
        .input_variants_list()
        .iter()
        .find_map(|variant| producers.get(variant).and_then(VariantProducer::output_extension));
    if let Some(extension) = extension
        && !MATROSKA_EXTENSIONS.iter().any(|matroska| matroska.eq_ignore_ascii_case(extension))
    {
        return Err(MediaPmError::Workflow(format!(
            "media '{media_id}' step #{step_index} option 'delete_stream_tags' is only supported for Matroska inputs, but the input variant has extension '{extension}'"
        )));
    }
    Ok(())
}

/// Synthesizes one media-tagger step as a metadata-fetch + media-tag-edit
/// chain.
///
/// Each variant-flow mapping produces two consecutive [`WorkflowStepSpec`]s:
///
/// - a **metadata** step running the managed `media-tagger` builtin, emitting
///   the ffmetadata document on `OUTPUT_CONTENT`, and
/// - a **writer** step running the `media-tag-edit` builtin, applying the
///   ffmetadata (and cover art) to the original source media.
///
/// The writer step's output registers as the `mapping.output` variant producer.
/// The source container and extension are preserved because nothing remuxes the
/// media on the way to the writer.
///
/// # Errors
///
/// Returns `MediaPmError::Workflow` when the input variant has no producer,
/// the `media-tag-edit` or `ffmpeg` dependency tool is not active, or the
/// output variant is missing.
#[expect(
    clippy::too_many_arguments,
    reason = "media-tagger synthesis creates a dependent metadata and writer step while preserving explicit planning inputs and tool resolution state"
)]
#[expect(
    clippy::too_many_lines,
    reason = "synthesis is a linear two-step expansion (metadata, writer) kept in one place for clarity"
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
    let writer_tool_id = super::resolve_selected_dependency_tool_id(
        MEDIA_TAG_EDIT_TOOL_ID,
        generated_doc,
        deployments,
    )?;
    // The metadata step probes the source with ffmpeg/ffprobe, so ffmpeg must
    // be active even though this chain synthesizes no ffmpeg step of its own.
    super::resolve_selected_dependency_tool_id("ffmpeg", generated_doc, deployments)?;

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

        let allocated = allocate_media_tagger_step_ids(ids, &mapping.output)?;
        let metadata_step_id = allocated.metadata;
        let writer_step_id = allocated.apply;
        let output_binding = resolve_step_output_binding(
            step.tool,
            step.output_variants_map(),
            &mapping.output,
            FfmpegSlotLimits::default(),
        )?;
        let output_variant_value =
            step.output_variants_map().get(&mapping.output).ok_or_else(|| {
                MediaPmError::Workflow(format!(
                    "missing output variant '{}' while resolving output policy",
                    mapping.output
                ))
            })?;
        let writer_output_name = OUTPUT_CONTENT.to_string();

        // Metadata step: run media-tagger to produce the ffmetadata document.
        let mut metadata_depends_on = Vec::new();
        if let Some(step_dependency) = input_dependency.clone() {
            metadata_depends_on.push(step_dependency);
        }
        workflow.steps.value_mut().push(WorkflowStepSpec {
            id: metadata_step_id.clone(),
            tool: tool_id.to_string(),
            inputs: mediapm_utils::Value::Resolved::Explicit(build_media_tagger_metadata_inputs(
                step,
                &input_binding,
                media_tagger_cache_dir.to_str().unwrap_or(""),
                source_identifiers,
            )),
            depends_on: mediapm_utils::Value::Resolved::Explicit(metadata_depends_on),
            outputs: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
                (
                    OUTPUT_CONTENT.to_string(),
                    OutputCaptureSpec {
                        name: OUTPUT_CONTENT.to_string(),
                        capture: CaptureKind::parse_token(&format!(
                            "file:{MEDIA_TAGGER_OUTPUT_FILE}"
                        ))
                        .expect("valid media-tagger output capture token"),
                        save: mediapm_utils::Value::Resolved::Explicit(SaveMode::Full),
                        allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
                    },
                ),
                (
                    OUTPUT_SANDBOX_ARTIFACTS.to_string(),
                    OutputCaptureSpec {
                        name: OUTPUT_SANDBOX_ARTIFACTS.to_string(),
                        capture: CaptureKind::parse_token("folder:coverart")
                            .expect("valid media-tagger coverart capture token"),
                        save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                        allow_empty: mediapm_utils::Value::Resolved::Explicit(true),
                    },
                ),
            ])),
            runtime: mediapm_utils::Value::Resolved::Default(None),
        });

        // Writer step: apply ffmetadata (and cover art) to the original source
        // media, so the container and extension stay the source's.
        let mut writer_inputs: BTreeMap<String, InputBinding> = BTreeMap::from([
            (INPUT_CONTENT.to_string(), InputBinding::String(input_binding)),
            (
                INPUT_FFMETADATA_CONTENT.to_string(),
                InputBinding::String(format!(
                    "${{step_output[\"{metadata_step_id}\"][\"{OUTPUT_CONTENT}\"]}}"
                )),
            ),
            (
                INPUT_COVER_ART_CONTENT.to_string(),
                InputBinding::String(format!(
                    "${{step_output[\"{metadata_step_id}\"][\"{OUTPUT_SANDBOX_ARTIFACTS}\"]}}"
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
        let mut writer_depends_on = vec![metadata_step_id.clone()];
        if let Some(step_dependency) = input_dependency {
            writer_depends_on.push(step_dependency);
        }
        workflow.steps.value_mut().push(WorkflowStepSpec {
            id: writer_step_id.clone(),
            tool: writer_tool_id.clone(),
            inputs: mediapm_utils::Value::Resolved::Explicit(writer_inputs),
            depends_on: mediapm_utils::Value::Resolved::Explicit(writer_depends_on),
            outputs: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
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
                        allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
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
                        save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                        allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
                    },
                ),
            ])),
            runtime: mediapm_utils::Value::Resolved::Default(None),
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
/// producer. Nothing here renders a command, because the tool spec owns the
/// command template and the payload tool reads the rendered inputs inside the
/// sandbox.
///
/// Identifier precedence is per key across all seven identifier fields. A step
/// option wins over the media `identifiers` value for the same key (`none`,
/// `infer`, `required`, or an explicit value). Each absent step key inherits the
/// media `identifiers` value independently. When neither the media `identifiers`
/// nor the step option sets a key, the effective default is
/// `musicbrainz_recording_id=required` and the other six identifier keys
/// `infer`; absent inputs are not injected and sandbox parsing applies those
/// defaults.
fn build_media_tagger_metadata_inputs(
    step: &MediaStep,
    input_binding: &str,
    cache_dir: &str,
    source_identifiers: &crate::config::MediaIdentifiers,
) -> BTreeMap<String, InputBinding> {
    let mut inputs: BTreeMap<String, InputBinding> = BTreeMap::from([(
        INPUT_CONTENT.to_string(),
        InputBinding::String(input_binding.to_string()),
    )]);
    inputs.extend(step_option_input_bindings(step));
    // Step overrides beat source identifiers, per key (D6). Step option
    // identifier keys were filtered out of step_option_input_bindings, so
    // insert overrides first, then fill from source identifiers.
    for key in super::MEDIA_TAGGER_IDENTIFIER_OPTION_KEYS {
        if let Some(value) = step_option_scalar(step, key) {
            inputs.insert((*key).to_string(), InputBinding::String(value.to_string()));
        }
    }
    // Inherit source identifier intents when they differ from the tagger
    // default. The tagger default is `MediaIdentifiers::default()`
    // (recording_id required, all others infer), which is also what the
    // sandbox applies when an input is absent — so only non-default source
    // intents need to be emitted.
    let defaults = crate::config::MediaIdentifiers::default();
    let source_id_pairs: [(&str, String, String); 7] = [
        (
            "musicbrainz_recording_id",
            source_identifiers
                .musicbrainz_recording_id
                .clone()
                .resolve(crate::config::source_types::default_recording_identifier_intent)
                .into_value()
                .as_str(),
            crate::config::source_types::default_recording_identifier_intent().as_str(),
        ),
        (
            "musicbrainz_release_id",
            source_identifiers
                .musicbrainz_release_id
                .clone()
                .resolve(Default::default)
                .into_value()
                .as_str(),
            defaults.musicbrainz_release_id.clone().resolve(Default::default).into_value().as_str(),
        ),
        (
            "musicbrainz_release_group_id",
            source_identifiers
                .musicbrainz_release_group_id
                .clone()
                .resolve(Default::default)
                .into_value()
                .as_str(),
            defaults
                .musicbrainz_release_group_id
                .clone()
                .resolve(Default::default)
                .into_value()
                .as_str(),
        ),
        (
            "musicbrainz_track_id",
            source_identifiers
                .musicbrainz_track_id
                .clone()
                .resolve(Default::default)
                .into_value()
                .as_str(),
            defaults.musicbrainz_track_id.clone().resolve(Default::default).into_value().as_str(),
        ),
        (
            "isrc",
            source_identifiers.isrc.clone().resolve(Default::default).into_value().as_str(),
            defaults.isrc.clone().resolve(Default::default).into_value().as_str(),
        ),
        (
            "discid",
            source_identifiers.discid.clone().resolve(Default::default).into_value().as_str(),
            defaults.discid.clone().resolve(Default::default).into_value().as_str(),
        ),
        (
            "iswc",
            source_identifiers.iswc.clone().resolve(Default::default).into_value().as_str(),
            defaults.iswc.clone().resolve(Default::default).into_value().as_str(),
        ),
    ];
    for (key, source_value, default_value) in source_id_pairs {
        if !inputs.contains_key(key) && source_value != default_value {
            inputs.insert(key.to_string(), InputBinding::String(source_value));
        }
    }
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
    inputs.insert(
        "cache_index_schema_file".to_string(),
        InputBinding::String("${env.MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE}".to_string()),
    );
    inputs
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
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            OUTPUT_SANDBOX_ARTIFACTS.to_string(),
            OutputCaptureSpec {
                name: OUTPUT_SANDBOX_ARTIFACTS.to_string(),
                capture: CaptureKind::parse_token("folder:coverart")
                    .expect("valid media-tagger coverart capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(true),
            },
        ),
        (
            "stdout".to_string(),
            OutputCaptureSpec {
                name: "stdout".to_string(),
                capture: CaptureKind::parse_token("stdout")
                    .expect("valid media-tagger stdout capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            "stderr".to_string(),
            OutputCaptureSpec {
                name: "stderr".to_string(),
                capture: CaptureKind::parse_token("stderr")
                    .expect("valid media-tagger stderr capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        ),
        (
            "process_code".to_string(),
            OutputCaptureSpec {
                name: "process_code".to_string(),
                capture: CaptureKind::parse_token("process_code")
                    .expect("valid media-tagger process_code capture token"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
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
        "cache_index_schema_file",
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
                mediapm_conductor::ToolInputSpec {
                    kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
                    required: mediapm_utils::Value::Resolved::Default(false),
                },
            )
        })
        .collect();
    inputs.insert(
        INPUT_CONTENT.to_string(),
        mediapm_conductor::ToolInputSpec {
            kind: mediapm_utils::Value::Resolved::Default(ToolInputKind::String),
            required: mediapm_utils::Value::Resolved::Default(false),
        },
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
        version: mediapm_utils::Value::Resolved::Default(None),
        kind: ToolKindSpec::Executable {
            command,
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: MEDIA_TAGGER_TOOL_ID.to_string(),
        inputs: mediapm_utils::Value::Resolved::Explicit(inputs),
        default_inputs: mediapm_utils::Value::Resolved::Explicit(
            build_media_tagger_default_inputs(),
        ),
        outputs: mediapm_utils::Value::Resolved::Explicit(build_media_tagger_outputs()),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            pure: mediapm_utils::Value::Resolved::Explicit(Some(false)),
            max_concurrent_calls: mediapm_utils::Value::Resolved::Explicit(Some(1)),
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            inherited_env_vars: mediapm_utils::Value::Resolved::Explicit(vec![
                "MEDIAPM_TAGGER_CACHE_DIR".to_string(),
                "MEDIAPM_AUTH_FILE".to_string(),
                "MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE".to_string(),
            ]),
            ..ToolRuntime::default()
        }),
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
            *runtime.max_concurrent_calls.value(),
            Some(1),
            "media-tagger must run one instance at a time, because it writes shared AcoustID state"
        );
        assert_eq!(
            *runtime.max_retries.value(),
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
            *outputs[OUTPUT_SANDBOX_ARTIFACTS].allow_empty.value(),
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
        assert_eq!(runtime.content_map.value().len(), 4, "the executable is the whole payload");
        assert_eq!(
            runtime.pure,
            mediapm_utils::Value::Resolved::Explicit(Some(false)),
            "tagging reaches the network, so the step is impure"
        );
        assert_eq!(
            *runtime.max_concurrent_calls.value(),
            Some(1),
            "one concurrent call by default (R49): the on-disk cache is single-writer"
        );
        assert_eq!(
            spec.default_inputs.value().get("use_cache"),
            Some(&mediapm_conductor::InputBinding::String("true".to_string())),
            "use_cache default must be declared (R47)"
        );
        for key in ["delete_tags", "delete_stream_tags", "preserve_existing_images", "use_cache"] {
            assert!(spec.inputs.value().contains_key(key), "missing declared option input '{key}'");
        }
        assert!(
            spec.outputs.value().contains_key(OUTPUT_CONTENT)
                && spec.outputs.value().contains_key(OUTPUT_SANDBOX_ARTIFACTS),
            "both artifacts a run produces must be capturable, got {:?}",
            spec.outputs.value().keys().collect::<Vec<_>>(),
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
            spec.inputs.value().contains_key("auth_file"),
            "media-tagger spec must declare auth_file input"
        );
        assert!(
            spec.runtime
                .value()
                .inherited_env_vars
                .value()
                .iter()
                .any(|name| name == "MEDIAPM_AUTH_FILE"),
            "media-tagger spec must inherit MEDIAPM_AUTH_FILE (R51, mirrors R48): {:?}",
            spec.runtime.value().inherited_env_vars.value()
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
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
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
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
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

    /// The tagger cache index schema path travels as an inherited env ref (never key material).
    #[test]
    fn the_spec_and_metadata_inputs_wire_cache_index_schema_file() {
        let (spec, _runtime) =
            build_media_tagger_spec(sample_content_map(), &sample_os_exec_paths()).into_parts();
        assert!(
            spec.inputs.value().contains_key("cache_index_schema_file"),
            "media-tagger spec must declare cache_index_schema_file input"
        );
        assert!(
            spec.runtime
                .value()
                .inherited_env_vars
                .value()
                .iter()
                .any(|name| name == "MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE"),
            "media-tagger spec must inherit MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE: {:?}",
            spec.runtime.value().inherited_env_vars.value()
        );
        let ToolKindSpec::Executable { command, .. } = spec.kind else {
            panic!("expected executable tool kind");
        };
        let joined = command.join(" ");
        assert!(
            joined.contains("--cache-index-schema-file"),
            "command must forward cache_index_schema_file: {joined}"
        );
        assert!(
            joined.contains("inputs.cache_index_schema_file"),
            "command must reference cache_index_schema_file input: {joined}"
        );

        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
            "/workspace/cache/media-tagger",
            &MediaIdentifiers::default(),
        );
        assert_eq!(
            inputs.get("cache_index_schema_file").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("${env.MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE}"),
            "cache_index_schema_file must be the inherited env ref, not a literal path"
        );
    }

    /// R48: a user-supplied `cache_dir` option does not override the env ref.
    #[test]
    fn build_media_tagger_metadata_inputs_step_cache_dir_wins() {
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "cache_dir".to_string(),
                TransformInputValue::String("/user/cache".to_string()),
            )])),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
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

    /// Default source identifier intents must not add noise to generated metadata inputs.
    #[test]
    fn build_media_tagger_metadata_inputs_omits_default_source_identifiers() {
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
            "/workspace/cache/media-tagger",
            &MediaIdentifiers::default(),
        );
        for key in [
            "musicbrainz_recording_id",
            "musicbrainz_release_id",
            "musicbrainz_release_group_id",
            "musicbrainz_track_id",
            "isrc",
            "discid",
            "iswc",
        ] {
            assert!(
                !inputs.contains_key(key),
                "default source identifier '{key}' must not add noise to metadata inputs"
            );
        }
    }

    /// Each source identifier intent form is inherited when it differs from the tagger default.
    #[test]
    fn build_media_tagger_metadata_inputs_inherits_each_identifier_intent_form() {
        use crate::config::{IdentifierIntent, Iswc, Mbid};

        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
        };

        // recording_id default is `required`; `infer` is a non-default intent.
        let source = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            ..MediaIdentifiers::default()
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);
        assert_eq!(
            inputs.get("musicbrainz_recording_id"),
            Some(&mediapm_conductor::InputBinding::String("infer".to_string()))
        );
        for key in [
            "musicbrainz_release_id",
            "musicbrainz_release_group_id",
            "musicbrainz_track_id",
            "isrc",
            "discid",
            "iswc",
        ] {
            assert!(!inputs.contains_key(key), "default '{key}' must be omitted");
        }

        // recording_id default is `required`; `none` is a non-default intent.
        let source = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            ..MediaIdentifiers::default()
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);
        assert_eq!(
            inputs.get("musicbrainz_recording_id"),
            Some(&mediapm_conductor::InputBinding::String("none".to_string()))
        );

        // recording_id default is `required`; explicit is non-default.
        let source = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(
                    Mbid::parse("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae").expect("mbid"),
                ),
            ),
            ..MediaIdentifiers::default()
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);
        assert_eq!(
            inputs.get("musicbrainz_recording_id"),
            Some(&mediapm_conductor::InputBinding::String(
                "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae".to_string()
            ))
        );

        // Non-recording defaults are `infer`; `required` is non-default.
        let source = MediaIdentifiers {
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            ..MediaIdentifiers::default()
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);
        assert_eq!(
            inputs.get("isrc"),
            Some(&mediapm_conductor::InputBinding::String("required".to_string()))
        );

        // Non-recording defaults are `infer`; `none` is non-default.
        let source = MediaIdentifiers {
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            ..MediaIdentifiers::default()
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);
        assert_eq!(
            inputs.get("discid"),
            Some(&mediapm_conductor::InputBinding::String("none".to_string()))
        );

        // Explicit non-recording identifier is inherited.
        let source = MediaIdentifiers {
            iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Iswc::parse("T-345.246.800-1").expect("iswc"),
            )),
            ..MediaIdentifiers::default()
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);
        assert_eq!(
            inputs.get("iswc"),
            Some(&mediapm_conductor::InputBinding::String("T-345.246.800-1".to_string()))
        );
    }

    /// All seven identifier keys are inherited when source values differ from tagger defaults.
    #[test]
    fn build_media_tagger_metadata_inputs_inherits_all_seven_identifier_keys() {
        use crate::config::{DiscId, IdentifierIntent, Isrc, Iswc, Mbid};

        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
        };
        let source = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(
                    Mbid::parse("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae").expect("mbid"),
                ),
            ),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Mbid::parse("11111111-2222-3333-4444-555555555555").expect("mbid"),
            )),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(
                    Mbid::parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").expect("mbid"),
                ),
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Mbid::parse("12345678-1234-1234-1234-1234567890ab").expect("mbid"),
            )),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Isrc::parse("USRC17607839").expect("isrc"),
            )),
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                DiscId::parse("XzPS7vW.HPHsYemQh0HBUGr8vuU-").expect("discid"),
            )),
            iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Iswc::parse("T-345.246.800-1").expect("iswc"),
            )),
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);

        let string_input = |key: &str| -> String {
            match inputs.get(key).expect(key) {
                mediapm_conductor::InputBinding::String(s) => s.clone(),
                mediapm_conductor::InputBinding::Vec(_) => panic!("expected string for {key}"),
            }
        };

        assert_eq!(
            string_input("musicbrainz_recording_id"),
            "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae"
        );
        assert_eq!(string_input("musicbrainz_release_id"), "11111111-2222-3333-4444-555555555555");
        assert_eq!(
            string_input("musicbrainz_release_group_id"),
            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        );
        assert_eq!(string_input("musicbrainz_track_id"), "12345678-1234-1234-1234-1234567890ab");
        assert_eq!(string_input("isrc"), "USRC17607839");
        assert_eq!(string_input("discid"), "XzPS7vW.HPHsYemQh0HBUGr8vuU-");
        assert_eq!(string_input("iswc"), "T-345.246.800-1");
    }

    /// Step identifier options override source identifiers per key.
    #[test]
    fn build_media_tagger_metadata_inputs_step_identifier_overrides_source() {
        use crate::config::{IdentifierIntent, Mbid};

        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
                (
                    "musicbrainz_recording_id".to_string(),
                    TransformInputValue::String("none".to_string()),
                ),
                ("isrc".to_string(), TransformInputValue::String("GBAYE0000351".to_string())),
            ])),
        };
        let source = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(
                    Mbid::parse("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae").expect("mbid"),
                ),
            ),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            ..MediaIdentifiers::default()
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);

        assert_eq!(
            inputs.get("musicbrainz_recording_id"),
            Some(&mediapm_conductor::InputBinding::String("none".to_string())),
            "step override must win over a source explicit identifier"
        );
        assert_eq!(
            inputs.get("isrc"),
            Some(&mediapm_conductor::InputBinding::String("GBAYE0000351".to_string())),
            "step override must win over a source non-default intent"
        );
    }

    /// Mixed step and source identifier keys are merged independently per key.
    #[test]
    fn build_media_tagger_metadata_inputs_mixes_step_and_source_identifier_keys() {
        use crate::config::{IdentifierIntent, Isrc, Mbid};

        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "musicbrainz_release_id".to_string(),
                TransformInputValue::String("11111111-2222-3333-4444-555555555555".to_string()),
            )])),
        };
        let source = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Mbid::parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").expect("mbid"),
            )),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Isrc::parse("USRC17607839").expect("isrc"),
            )),
            ..MediaIdentifiers::default()
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);

        assert_eq!(
            inputs.get("musicbrainz_recording_id"),
            Some(&mediapm_conductor::InputBinding::String("none".to_string())),
            "source non-default intent must be inherited when step does not override the key"
        );
        assert_eq!(
            inputs.get("musicbrainz_release_id"),
            Some(&mediapm_conductor::InputBinding::String(
                "11111111-2222-3333-4444-555555555555".to_string()
            )),
            "step override must win for the same key"
        );
        assert_eq!(
            inputs.get("isrc"),
            Some(&mediapm_conductor::InputBinding::String("USRC17607839".to_string())),
            "source explicit identifier must be inherited independently"
        );
        assert!(
            !inputs.contains_key("musicbrainz_release_group_id"),
            "default source intent must remain omitted"
        );
    }

    /// Synthesis passes invalid explicit step identifier strings through; sandbox parsing validates them.
    #[test]
    fn build_media_tagger_metadata_inputs_passes_invalid_explicit_step_identifier_through() {
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "musicbrainz_recording_id".to_string(),
                TransformInputValue::String("not-a-mbid".to_string()),
            )])),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
            "/cache",
            &MediaIdentifiers::default(),
        );

        assert_eq!(
            inputs.get("musicbrainz_recording_id"),
            Some(&mediapm_conductor::InputBinding::String("not-a-mbid".to_string())),
            "synthesis must not swallow invalid step option values; sandbox parsing validates them"
        );
    }

    /// Neither media identifiers nor step options set a key: the workflow emits no
    /// identifier input (absent inputs do not inject literals). Effective defaults are
    /// recording=required and the other six=infer, which sandbox parsing applies.
    #[test]
    fn build_media_tagger_metadata_inputs_omits_all_seven_identifier_keys_when_unset() {
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
            "/workspace/cache/media-tagger",
            &MediaIdentifiers::default(),
        );
        let keys = [
            "musicbrainz_recording_id",
            "musicbrainz_release_id",
            "musicbrainz_release_group_id",
            "musicbrainz_track_id",
            "isrc",
            "discid",
            "iswc",
        ];
        for key in keys {
            assert!(
                !inputs.contains_key(key),
                "neither source nor step set '{key}'; workflow must not inject a literal default"
            );
        }
        let defaults = MediaIdentifiers::default();
        assert_eq!(
            defaults.musicbrainz_recording_id_effective().as_str(),
            "required",
            "effective default for musicbrainz_recording_id"
        );
        for (name, value) in [
            ("musicbrainz_release_id", defaults.musicbrainz_release_id_effective().as_str()),
            (
                "musicbrainz_release_group_id",
                defaults.musicbrainz_release_group_id_effective().as_str(),
            ),
            ("musicbrainz_track_id", defaults.musicbrainz_track_id_effective().as_str()),
            ("isrc", defaults.isrc_effective().as_str()),
            ("discid", defaults.discid_effective().as_str()),
            ("iswc", defaults.iswc_effective().as_str()),
        ] {
            assert_eq!(value, "infer", "effective default for {name}");
        }
    }

    /// Step option wins per key for none/infer/required/explicit values, across all seven keys.
    /// Absent step keys inherit media values independently. Per-key step wins even when the
    /// media value is the default or non-default.
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "data-driven matrix covers 7 keys x 4 intents x source modes"
    )]
    fn build_media_tagger_metadata_inputs_step_wins_per_key_for_all_intent_forms() {
        fn source_with(key: &str, value: &str) -> MediaIdentifiers {
            let mut source = MediaIdentifiers::default();
            match key {
                "musicbrainz_recording_id" => {
                    source.musicbrainz_recording_id = mediapm_utils::Value::Raw::Stated(
                        value.parse().expect("recording id intent"),
                    );
                }
                "musicbrainz_release_id" => {
                    source.musicbrainz_release_id = mediapm_utils::Value::Raw::Stated(
                        value.parse().expect("release id intent"),
                    );
                }
                "musicbrainz_release_group_id" => {
                    source.musicbrainz_release_group_id = mediapm_utils::Value::Raw::Stated(
                        value.parse().expect("release group id intent"),
                    );
                }
                "musicbrainz_track_id" => {
                    source.musicbrainz_track_id =
                        mediapm_utils::Value::Raw::Stated(value.parse().expect("track id intent"));
                }
                "isrc" => {
                    source.isrc =
                        mediapm_utils::Value::Raw::Stated(value.parse().expect("isrc intent"));
                }
                "discid" => {
                    source.discid =
                        mediapm_utils::Value::Raw::Stated(value.parse().expect("discid intent"));
                }
                "iswc" => {
                    source.iswc =
                        mediapm_utils::Value::Raw::Stated(value.parse().expect("iswc intent"));
                }
                other => panic!("unknown identifier key: {other}"),
            }
            source
        }
        fn source_value(source: &MediaIdentifiers, key: &str) -> String {
            match key {
                "musicbrainz_recording_id" => source.musicbrainz_recording_id_effective().as_str(),
                "musicbrainz_release_id" => source.musicbrainz_release_id_effective().as_str(),
                "musicbrainz_release_group_id" => {
                    source.musicbrainz_release_group_id_effective().as_str()
                }
                "musicbrainz_track_id" => source.musicbrainz_track_id_effective().as_str(),
                "isrc" => source.isrc_effective().as_str(),
                "discid" => source.discid_effective().as_str(),
                "iswc" => source.iswc_effective().as_str(),
                other => panic!("unknown identifier key: {other}"),
            }
        }
        fn string_input(
            inputs: &BTreeMap<String, mediapm_conductor::InputBinding>,
            key: &str,
        ) -> Option<String> {
            match inputs.get(key) {
                Some(mediapm_conductor::InputBinding::String(value)) => Some(value.clone()),
                Some(mediapm_conductor::InputBinding::Vec(_)) => {
                    panic!("expected string for {key}")
                }
                None => None,
            }
        }

        let explicit_by_key: [(&str, &str, &str); 7] = [
            (
                "musicbrainz_recording_id",
                "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae",
                "11111111-2222-3333-4444-555555555555",
            ),
            (
                "musicbrainz_release_id",
                "11111111-2222-3333-4444-555555555555",
                "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            ),
            (
                "musicbrainz_release_group_id",
                "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                "bbbbbbbb-cccc-dddd-eeee-ffffffffffff",
            ),
            (
                "musicbrainz_track_id",
                "12345678-1234-1234-1234-1234567890ab",
                "99999999-8888-7777-6666-555555555555",
            ),
            ("isrc", "USRC17607839", "GBAYE0000351"),
            ("discid", "XzPS7vW.HPHsYemQh0HBUGr8vuU-", "Abc12345"),
            ("iswc", "T-345.246.800-1", "T-123.456.789-0"),
        ];
        let all_keys = explicit_by_key.map(|(key, _, _)| key);

        for (key, explicit_value, alt_explicit_value) in explicit_by_key {
            let default_value = source_value(&MediaIdentifiers::default(), key);
            let non_default_source_values = ["none", "infer", "required", alt_explicit_value]
                .into_iter()
                .filter(|value| *value != default_value)
                .collect::<Vec<_>>();
            let step_values = ["none", "infer", "required", explicit_value];

            for step_value in step_values {
                // Step wins when media value is the default.
                let default_source = MediaIdentifiers::default();
                let step = MediaStep {
                    tool: MediaStepTool::MediaTagger,
                    input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
                    output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                    options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                        key.to_string(),
                        TransformInputValue::String(step_value.to_string()),
                    )])),
                };
                let inputs =
                    build_media_tagger_metadata_inputs(&step, "input", "/cache", &default_source);
                assert_eq!(
                    string_input(&inputs, key).as_deref(),
                    Some(step_value),
                    "step option must win for '{key}' when media value is default ({default_value}) and step sets '{step_value}'"
                );

                // Step wins when media value is non-default.
                for source_value in &non_default_source_values {
                    let source = source_with(key, source_value);
                    let inputs =
                        build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);
                    assert_eq!(
                        string_input(&inputs, key).as_deref(),
                        Some(step_value),
                        "step option must win for '{key}' when media value is non-default ('{source_value}') and step sets '{step_value}'"
                    );
                }
            }

            // Absent step key inherits a non-default media value independently.
            let source =
                source_with(key, if default_value == "infer" { "required" } else { "infer" });
            let inherited_value = source_value(&source, key);
            let step = MediaStep {
                tool: MediaStepTool::MediaTagger,
                input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
                output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            };
            let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);
            assert_eq!(
                string_input(&inputs, key).as_deref(),
                Some(inherited_value.as_str()),
                "absent step key '{key}' must inherit non-default media value"
            );
            for other_key in all_keys {
                if other_key == key {
                    continue;
                }
                let other_default = source_value(&MediaIdentifiers::default(), other_key);
                if other_default == source_value(&source, other_key) {
                    assert!(
                        !inputs.contains_key(other_key),
                        "unrelated default key '{other_key}' must remain absent when only '{key}' is set"
                    );
                }
            }
        }

        // Mixed: each absent step key inherits its own media value, and each set step key wins.
        let source = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                "none".parse().expect("intent"),
            ),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(
                "11111111-2222-3333-4444-555555555555".parse().expect("intent"),
            ),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                "required".parse().expect("intent"),
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(
                "12345678-1234-1234-1234-1234567890ab".parse().expect("intent"),
            ),
            isrc: mediapm_utils::Value::Raw::Stated("USRC17607839".parse().expect("intent")),
            discid: mediapm_utils::Value::Raw::Stated("none".parse().expect("intent")),
            iswc: mediapm_utils::Value::Raw::Stated("required".parse().expect("intent")),
        };
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
                (
                    "musicbrainz_recording_id".to_string(),
                    TransformInputValue::String("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae".to_string()),
                ),
                (
                    "musicbrainz_release_group_id".to_string(),
                    TransformInputValue::String("infer".to_string()),
                ),
                ("isrc".to_string(), TransformInputValue::String("none".to_string())),
                ("iswc".to_string(), TransformInputValue::String("T-345.246.800-1".to_string())),
            ])),
        };
        let inputs = build_media_tagger_metadata_inputs(&step, "input", "/cache", &source);
        // Step wins per key (even when media value is non-default).
        assert_eq!(
            string_input(&inputs, "musicbrainz_recording_id").as_deref(),
            Some("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae")
        );
        assert_eq!(string_input(&inputs, "musicbrainz_release_group_id").as_deref(), Some("infer"));
        assert_eq!(string_input(&inputs, "isrc").as_deref(), Some("none"));
        assert_eq!(string_input(&inputs, "iswc").as_deref(), Some("T-345.246.800-1"));
        // Absent step keys inherit media values independently.
        assert_eq!(
            string_input(&inputs, "musicbrainz_release_id").as_deref(),
            Some("11111111-2222-3333-4444-555555555555")
        );
        assert_eq!(
            string_input(&inputs, "musicbrainz_track_id").as_deref(),
            Some("12345678-1234-1234-1234-1234567890ab")
        );
        assert_eq!(string_input(&inputs, "discid").as_deref(), Some("none"));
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
            spec.default_inputs.value().get("write_tags"),
            Some(&mediapm_conductor::InputBinding::String(DEFAULT_WRITE_TAGS.to_string())),
            "write_tags default must come from the constant"
        );
        assert_eq!(
            spec.default_inputs.value().get("write_images"),
            Some(&mediapm_conductor::InputBinding::String(DEFAULT_WRITE_IMAGES.to_string())),
            "write_images default must come from the constant"
        );
        assert_eq!(
            spec.default_inputs.value().get("cover_art_slot_count"),
            Some(&mediapm_conductor::InputBinding::String(
                DEFAULT_COVER_ART_SLOT_COUNT.to_string()
            )),
            "cover_art_slot_count default must come from the constant (R35: 64)"
        );
        assert_eq!(
            spec.default_inputs.value().get("use_genres"),
            Some(&mediapm_conductor::InputBinding::String(DEFAULT_USE_GENRES.to_string())),
            "use_genres default must come from the constant"
        );
        assert_eq!(
            spec.default_inputs.value().get("standalone_artist_genres"),
            Some(&mediapm_conductor::InputBinding::String(
                DEFAULT_STANDALONE_ARTIST_GENRES.to_string()
            )),
            "standalone_artist_genres default must come from the constant (D9: presets carry defaults)"
        );
        assert_eq!(
            spec.default_inputs.value().get("use_cache"),
            Some(&mediapm_conductor::InputBinding::String(DEFAULT_USE_CACHE.to_string())),
            "use_cache default must come from the constant"
        );
        assert!(
            !spec.default_inputs.value().contains_key("cache_dir"),
            "cache_dir has no literal default; synthesis binds ${{env.MEDIAPM_TAGGER_CACHE_DIR}} (R48)"
        );

        // Generated-config/doc path proof (R48): synthesis binds the env ref.
        let step = MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
        };
        let inputs = build_media_tagger_metadata_inputs(
            &step,
            "input",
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
        raw_bindings.insert(
            "input_content".to_string(),
            "${step_output[\"upstream\"][\"content\"]}".to_string(),
        );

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
}

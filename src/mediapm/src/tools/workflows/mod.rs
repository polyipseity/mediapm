//! Workflow-step synthesis from `mediapm.ncl` media-step configs.
//!
//! Each per-tool submodule converts a [`MediaStep`] + source config into one or
//! more [`WorkflowStepSpec`] entries for conductor execution.
//!
//! The entry point is [`reconcile_media_workflows`]: it drops previously
//! synthesized `mediapm.media.*` workflow names, rebuilds them from the
//! mediapm document, and persists the result into the conductor generated
//! document (adding only the external-data refs those workflows consume).

pub(crate) mod definition;
pub(crate) mod deno;
pub(crate) mod ffmpeg;
#[cfg(feature = "media-tag-edit")]
pub(crate) mod media_tag_edit;
#[cfg(feature = "media-tagger")]
pub(crate) mod media_tagger;
pub(crate) mod rsgain;
pub(crate) mod sd;
pub(crate) mod spec;
pub(crate) mod variant_binding;
pub(crate) mod yt_dlp;
pub(crate) mod yt_dlp_inputs;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::str::FromStr;

use mediapm_cas::Hash;
use mediapm_conductor::config::CaptureKind;
use mediapm_conductor::{
    ExternalDataEntry, NickelDocument, OutputCaptureSpec, OutputSaveMode, SaveMode, WorkflowSpec,
    WorkflowStepSpec,
};

use crate::conductor_bridge::constants::{INPUT_LEADING_ARGS, INPUT_TRAILING_ARGS};
use crate::conductor_bridge::documents::save_conductor_generated_document;
use crate::conductor_bridge::sync::{
    ToolDeployments, find_active_tool_spec, stamp_step_output_policy,
};
pub(crate) use crate::conductor_bridge::tool_runtime::FfmpegSlotLimits;
use crate::config::hierarchy_types::{
    hierarchy_consumed_variants, hierarchy_entry_paths_for_variant, validate_media_ids,
};
use crate::config::output_types::default_generic_capture_kind_for_kind;
use crate::config::output_types::{ResolvedStepVariantFlow, resolve_step_variant_flow};
use crate::config::source_types::step_option_scalar;
use crate::config::{
    GenericOutputVariantConfig, MediaPmDocument, MediaSourceSpec, MediaStep, MediaStepTool,
    OutputCaptureKind, OutputSaveConfig, OutputVariantValue, RuntimeStepOutputConfig,
    TransformInputValue,
};
use crate::error::MediaPmError;
use crate::paths::MediaPmPaths;
pub(crate) use variant_binding::resolve_media_variant_output_binding_with_limits;

/// Prefix for managed workflow names synthesized by mediapm.
pub(crate) const MANAGED_WORKFLOW_PREFIX: &str = "mediapm.media.";

/// Logical output name for source-ingest primary results.
pub(crate) const OUTPUT_PRIMARY: &str = "primary";

/// Logical input name for import kind selection.
pub(crate) const INPUT_IMPORT_KIND: &str = "kind";
/// Input name for the import builtin's CAS hash param (`kind=cas_hash`).
pub(crate) const INPUT_IMPORT_HASH: &str = "hash";
/// Value for import kind: CAS hash pointer.
pub(crate) const IMPORT_KIND_CAS_HASH: &str = "cas_hash";

/// Facts an `auto` save policy resolves against.
///
/// [`resolve_variant_save`] needs three things it cannot derive from the
/// declared policy alone: which of the media's variants the library
/// materializes, where the producing step sits in the media's step list, and
/// whether that step is impure (asked separately, because it belongs to the
/// tool rather than to the media).
pub(crate) struct AutoSaveContext {
    /// Variants this media's hierarchy materializes.
    ///
    /// Taken from
    /// [`crate::config::hierarchy_types::hierarchy_consumed_variants`] for the
    /// media being synthesized, so the answer matches what the materializer
    /// writes rather than what a selector looks like it should write.
    materialized: BTreeSet<String>,
    /// Index of the media's final mediapm step in `MediaSourceSpec::steps`.
    ///
    /// A step at this index is final even when it fans out into several
    /// conductor calls, so the answer is a step index rather than a step id.
    /// A media with no steps has no final step, and `None` says so rather than
    /// naming an index that does not exist.
    last_step_index: Option<usize>,
}

impl AutoSaveContext {
    /// Builds the context for one media.
    #[must_use]
    pub(crate) const fn new(
        materialized: BTreeSet<String>,
        last_step_index: Option<usize>,
    ) -> Self {
        Self { materialized, last_step_index }
    }
}

/// Resolves a declared [`OutputSaveConfig`] into the [`SaveMode`] the conductor
/// records on the capture spec.
///
/// An explicit policy answers with itself and never consults `context` or
/// `step_impure`. [`OutputSaveConfig::Auto`] resolves in this order:
///
/// 1. `variant` is one the hierarchy materializes, so the library links to the
///    object: [`SaveMode::Full`], which keeps the blob whole instead of storing
///    it as a delta against another blob.
/// 2. `step_index` is the media's final step, so its output is what a user sees
///    as the result: [`SaveMode::True`]. A media with no steps matches nothing
///    here.
/// 3. `step_impure`, so the output cannot be reproduced from the step's
///    inputs and is worth keeping: [`SaveMode::True`].
/// 4. otherwise [`SaveMode::False`]: an intermediate output of a reproducible
///    step.
///
/// The order is the rule, not a preference among equals: a materialized variant
/// resolves to `Full` even when it is also the final step's output or was
/// produced by an impure step.
///
/// The returned mode is what the conductor records; retention is decided later,
/// by the collector reading that record, so this function performs no I/O and
/// keeps no state.
#[must_use]
pub(crate) fn resolve_variant_save(
    declared: mediapm_utils::Value::Raw<OutputSaveConfig>,
    variant: &str,
    step_index: usize,
    context: &AutoSaveContext,
    step_impure: bool,
) -> SaveMode {
    match declared.resolve(OutputSaveConfig::default).into_value() {
        OutputSaveConfig::Bool(true) => SaveMode::True,
        OutputSaveConfig::Bool(false) => SaveMode::False,
        OutputSaveConfig::Full => SaveMode::Full,
        OutputSaveConfig::Auto => {
            if context.materialized.contains(variant) {
                SaveMode::Full
            } else if context.last_step_index == Some(step_index) || step_impure {
                SaveMode::True
            } else {
                SaveMode::False
            }
        }
    }
}

/// Resolves the managed conductor tool id for one media-step tool.
///
/// The conductor resolves a step's tool by exact catalogue key (R37), so the
/// returned id is the generated-document map key. Mediapm-provisioned tools use
/// prefixed keys in the reserved `mediapm.tools.` namespace.
///
/// # Errors
///
/// Returns `MediaPmError::Workflow` when the logical tool is not active
/// (managed tools require a prior tool sync) or the import builtin is not
/// registered.
pub(crate) fn resolve_step_tool_id(
    tool: MediaStepTool,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
) -> Result<String, MediaPmError> {
    let tool_name = tool.as_str();
    let (key, _spec) = find_active_tool_spec(generated_doc, deployments, tool_name).ok_or_else(|| {
        let available: Vec<String> = generated_doc.tools.value().keys().cloned().collect();
        if tool == MediaStepTool::Import {
            MediaPmError::Workflow(format!(
                "builtin tool 'import@v1' is required but not registered in conductor machine config; available={available:?}"
            ))
        } else {
            MediaPmError::Workflow(format!(
                "logical tool '{tool_name}' is required but not active; add it under mediapm.ncl tools and run tool sync; available={available:?}"
            ))
        }
    })?;
    Ok(key.clone())
}

/// Resolves the managed conductor tool id for a dependency tool.
///
/// `tool_name` is the dependency's bare logical tool id (for example
/// `"ffmpeg"`). The returned id is the generated-document map key, the same
/// exact-key contract (R37) as [`resolve_step_tool_id`].
///
/// # Errors
///
/// Returns `MediaPmError::Workflow` when the dependency is not active.
///
/// Callers are the media-tagger step synthesis (writer leg) and the rsgain
/// chain synthesis (tag-export and tag-apply legs).
#[cfg_attr(
    not(feature = "media-tag-edit"),
    expect(
        dead_code,
        reason = "used by media-tagger and rsgain call sites, which are compiled only when those features are enabled"
    )
)]
pub(crate) fn resolve_selected_dependency_tool_id(
    tool_name: &str,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
) -> Result<String, MediaPmError> {
    let (key, _spec) =
        find_active_tool_spec(generated_doc, deployments, tool_name).ok_or_else(|| {
            MediaPmError::Workflow(format!(
                "dependency tool '{tool_name}' is required but not active; add it under mediapm.ncl tools and run tool sync"
            ))
        })?;
    Ok(key.clone())
}

/// Builds a step-output capture spec from one decoded variant config.
///
/// `name` is the capture spec's own key, which the workflow step and the
/// variant producers address the output by; `variant` is the declared output
/// variant the policy belongs to, which is the name a hierarchy selector
/// matches. The two differ for the tools whose capture keys are logical output
/// names (yt-dlp's `yt_dlp_subtitle_artifacts`, ffmpeg's `primary`), so the save
/// policy is resolved against `variant`.
///
/// The capture family and the materialization member are resolved together for
/// yt-dlp variants so the step's capture token and the materializer's member
/// cannot disagree. The capture family follows the variant's `capture_kind`
/// override when set and otherwise the kind's default, so `allow_empty`
/// follows that effective family: a folder capture tolerates nothing being
/// captured, a file capture does not.
///
/// When a step and its tool both declare a name, the step's `allow_empty` wins
/// for that name at merge time.
///
/// # Errors
///
/// Returns [`MediaPmError::ConfigValidation`] with code `MPM-E011` when a
/// yt-dlp variant declares a shape that cannot be one capture.
pub(crate) fn variant_to_output_capture_spec(
    name: &str,
    variant: &str,
    config: &OutputVariantValue,
    step_index: usize,
    context: &AutoSaveContext,
    step_impure: bool,
) -> Result<OutputCaptureSpec, MediaPmError> {
    let (capture, save) = match config {
        OutputVariantValue::Generic(g) => {
            generic_variant_capture_and_save(g, variant, step_index, context, step_impure)
        }
        OutputVariantValue::YtDlp(y) => {
            yt_dlp::yt_dlp_variant_capture_and_save(y, variant, step_index, context, step_impure)?
        }
    };
    Ok(OutputCaptureSpec {
        name: name.to_string(),
        allow_empty: mediapm_utils::Value::Resolved::Explicit(capture.is_folder_family()),
        capture,
        save: mediapm_utils::Value::Resolved::Explicit(save),
    })
}

/// Subtitle file extensions yt-dlp may produce, in the order used by capture
/// regexes.
const YT_DLP_SUBTITLE_EXTENSIONS: &str = "ass|dfxp|json3|lrc|srt|srv1|srv2|srv3|ssa|ttml|vtt";

/// Result of resolving one yt-dlp variant's capture shape.
///
/// The capture token and the materialization member come from one decision so a
/// step's capture and the materializer's member cannot disagree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedYtDlpVariantCapture {
    /// Parsed capture selector for the step output.
    pub capture: CaptureKind,
    /// ZIP member to extract from a folder capture, or `None` for the whole
    /// capture. This is the explicit `zip_member` only; it is never synthesized.
    pub zip_member: Option<String>,
}

/// Returns the base yt-dlp capture regex for one output kind.
///
/// Subtitle variants that select languages use a scoped regex built by
/// [`resolve_variant_capture`] instead of this base form.
#[must_use]
fn yt_dlp_base_capture_regex(kind: crate::config::YtDlpOutputKind) -> &'static str {
    match kind {
        crate::config::YtDlpOutputKind::Primary => {
            crate::tools::workflows::yt_dlp::YT_DLP_OUTPUT_CONTENT_REGEX
        }
        crate::config::YtDlpOutputKind::Subtitles => {
            crate::tools::workflows::yt_dlp::YT_DLP_SUBTITLE_ARTIFACTS_REGEX
        }
        crate::config::YtDlpOutputKind::Thumbnails => {
            crate::tools::workflows::yt_dlp::YT_DLP_THUMBNAIL_ARTIFACTS_REGEX
        }
        crate::config::YtDlpOutputKind::Chapters => {
            crate::tools::workflows::yt_dlp::YT_DLP_CHAPTER_ARTIFACTS_REGEX
        }
        crate::config::YtDlpOutputKind::Description => {
            crate::tools::workflows::yt_dlp::YT_DLP_DESCRIPTION_OUTPUT_REGEX
        }
        crate::config::YtDlpOutputKind::Infojson | crate::config::YtDlpOutputKind::Comment => {
            crate::tools::workflows::yt_dlp::YT_DLP_INFOJSON_OUTPUT_REGEX
        }
        crate::config::YtDlpOutputKind::Archive => {
            crate::tools::workflows::yt_dlp::YT_DLP_ARCHIVE_OUTPUT_REGEX
        }
        crate::config::YtDlpOutputKind::Annotation => {
            crate::tools::workflows::yt_dlp::YT_DLP_ANNOTATION_OUTPUT_REGEX
        }
        crate::config::YtDlpOutputKind::Links => {
            crate::tools::workflows::yt_dlp::YT_DLP_LINK_ARTIFACTS_REGEX
        }
    }
}

/// Builds the MPM-E011 error for a yt-dlp variant whose capture shape is
/// contradictory.
fn invalid_variant_capture_error(
    variant: &str,
    detail: impl Into<String>,
    suggestion: impl Into<String>,
) -> MediaPmError {
    MediaPmError::ConfigValidation {
        code: "MPM-E011",
        context: format!("variant '{variant}'"),
        detail: detail.into(),
        suggestion: suggestion.into(),
    }
}

/// Parses subtitle language tags from a `langs` string.
///
/// Tags are comma-separated and trimmed. An empty string yields no tags.
fn parse_subtitle_lang_tags(langs: &str) -> Vec<String> {
    langs.split(',').map(str::trim).filter(|tag| !tag.is_empty()).map(ToString::to_string).collect()
}

/// Resolves one yt-dlp variant's capture token and ZIP member.
///
/// The effective family is `capture_kind` when set and the kind's default
/// otherwise. For a subtitles kind with a non-empty `langs`, the capture regex
/// is scoped to the selected languages for both families. The member is the
/// explicit `zip_member` or `None`; it is never synthesized.
///
/// # Errors
///
/// Returns [`MediaPmError::ConfigValidation`] with code `MPM-E011` when the
/// variant declares a file-family capture with a language list or `all`, a
/// non-empty `zip_member` on a file-family capture, or `langs` on a
/// non-subtitles variant.
pub(crate) fn resolve_variant_capture(
    variant: &str,
    config: &crate::config::YtDlpOutputVariantConfig,
) -> Result<ResolvedYtDlpVariantCapture, MediaPmError> {
    use crate::config::output_types::default_yt_dlp_capture_kind_for_kind;
    use crate::config::{OutputCaptureKind, YtDlpOutputKind};

    let effective_kind = config
        .capture_kind
        .as_stated()
        .copied()
        .unwrap_or_else(|| default_yt_dlp_capture_kind_for_kind(config.kind));
    let langs = config.langs.as_stated().map_or("", String::as_str).trim();
    let explicit_member = config
        .zip_member
        .as_stated()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    if !langs.is_empty() && !matches!(config.kind, YtDlpOutputKind::Subtitles) {
        return Err(invalid_variant_capture_error(
            variant,
            "field 'langs' is set but this variant is not a subtitles variant",
            "remove 'langs' or change the variant kind to 'subtitles'",
        ));
    }

    if matches!(effective_kind, OutputCaptureKind::File) {
        if explicit_member.is_some() {
            return Err(invalid_variant_capture_error(
                variant,
                "field 'zip_member' is set but a file-family capture produces one file, not a folder to extract from",
                "drop 'zip_member', or use 'capture_kind: folder'",
            ));
        }
        if matches!(config.kind, YtDlpOutputKind::Subtitles) && !langs.is_empty() {
            let tags = parse_subtitle_lang_tags(langs);
            if langs == "all" || tags.len() != 1 {
                return Err(invalid_variant_capture_error(
                    variant,
                    format!(
                        "field 'langs' selects '{langs}' but a file-family capture can hold exactly one language"
                    ),
                    "select a single language, or use 'capture_kind: folder'",
                ));
            }
        }
    }

    let regex = if matches!(config.kind, YtDlpOutputKind::Subtitles) && !langs.is_empty() {
        let tags = parse_subtitle_lang_tags(langs);
        let lang_pattern = tags.iter().map(|tag| regex::escape(tag)).collect::<Vec<_>>().join("|");
        format!(
            "^downloads/(.+?)(?:__mediapm__)?[.](?:{lang_pattern})[.]({YT_DLP_SUBTITLE_EXTENSIONS})$"
        )
    } else {
        yt_dlp_base_capture_regex(config.kind).to_string()
    };

    let token = match effective_kind {
        OutputCaptureKind::File => format!("file_regex:{regex}"),
        OutputCaptureKind::Folder => format!("folder_regex:{regex}"),
    };
    let capture = CaptureKind::parse_token(&token).map_err(|error| {
        MediaPmError::Workflow(format!(
            "yt-dlp variant '{variant}' produced an invalid capture token '{token}': {error}"
        ))
    })?;

    Ok(ResolvedYtDlpVariantCapture { capture, zip_member: explicit_member })
}

/// Builds the capture selector and save mode of one generic output variant.
///
/// The capture family follows `config.capture_kind` when set and otherwise
/// [`default_generic_capture_kind_for_kind`], emitting `file:<kind>` or
/// `folder:<kind>` for the resolved family.
fn generic_variant_capture_and_save(
    config: &GenericOutputVariantConfig,
    variant: &str,
    step_index: usize,
    context: &AutoSaveContext,
    step_impure: bool,
) -> (CaptureKind, SaveMode) {
    let effective_kind = config
        .capture_kind
        .as_stated()
        .copied()
        .unwrap_or_else(|| default_generic_capture_kind_for_kind(&config.kind));
    let capture = match effective_kind {
        OutputCaptureKind::File => format!("file:{}", config.kind),
        OutputCaptureKind::Folder => format!("folder:{}", config.kind),
    };
    let save = resolve_variant_save(config.save, variant, step_index, context, step_impure);
    let capture = CaptureKind::parse_token(&capture)
        .unwrap_or_else(|error| panic!("valid generic variant capture token '{capture}': {error}"));
    (capture, save)
}

/// Returns managed workflow name for a source entry.
#[must_use]
pub(crate) fn managed_workflow_name(media_id: &str) -> String {
    format!("{MANAGED_WORKFLOW_PREFIX}{media_id}")
}

/// Returns the default source-URI input binding for a media step.
///
/// Option keys never forwarded as raw tool inputs.
///
/// These are reserved for per-tool synthesizer handling: source-URI
/// resolution (`uri`) and import kind/hash selection (`kind`, `hash`).
const STEP_OPTION_INPUT_SKIP_LIST: &[&str] = &["uri", "kind", "hash"];

/// Flat identifier option keys accepted only on `media-tagger` steps.
///
/// They are synthesizer-handled and must not be forwarded as raw tool inputs.
const MEDIA_TAGGER_IDENTIFIER_OPTION_KEYS: &[&str] = &[
    "musicbrainz_recording_id",
    "musicbrainz_release_id",
    "musicbrainz_release_group_id",
    "musicbrainz_track_id",
    "isrc",
    "discid",
    "iswc",
];

/// Returns step-option input bindings as `(input_key, binding)` entries.
///
/// Options on [`STEP_OPTION_INPUT_SKIP_LIST`] and
/// [`MEDIA_TAGGER_IDENTIFIER_OPTION_KEYS`] are handled by synthesizers and are
/// never bound as raw tool inputs. `leading_args` and `trailing_args` are
/// argument lists: a JSON string array is parsed as-is so quoted arguments keep
/// their spaces, and any other text is whitespace-split, matching the
/// `string_list` kind those inputs declare.
pub(crate) fn step_option_input_bindings(
    step: &MediaStep,
) -> Vec<(String, mediapm_conductor::InputBinding)> {
    step.options_map()
        .iter()
        .filter(|(key, _)| {
            let k = key.as_str();
            !STEP_OPTION_INPUT_SKIP_LIST.contains(&k)
                && !MEDIA_TAGGER_IDENTIFIER_OPTION_KEYS.contains(&k)
        })
        .map(|(k, v)| {
            let value = match v {
                TransformInputValue::String(s) => s.clone(),
            };
            let binding = if k == INPUT_LEADING_ARGS || k == INPUT_TRAILING_ARGS {
                mediapm_conductor::InputBinding::Vec(parse_argument_list(&value))
            } else {
                mediapm_conductor::InputBinding::String(value)
            };
            (k.clone(), binding)
        })
        .collect()
}

/// Parses one `leading_args`/`trailing_args` option value into argument tokens.
///
/// A JSON string array (the `string_list` convention) is authoritative and
/// preserves arguments that contain spaces; anything else falls back to
/// whitespace splitting for plain command-line strings.
fn parse_argument_list(value: &str) -> Vec<String> {
    serde_json::from_str::<Vec<String>>(value)
        .unwrap_or_else(|_| value.split_whitespace().map(ToString::to_string).collect())
}

/// Resolves ffmpeg slot limits from the mediapm document's ffmpeg tool
/// requirement, falling back to config defaults when ffmpeg is not declared.
#[must_use]
pub(crate) fn resolve_ffmpeg_slot_limits(document: &MediaPmDocument) -> FfmpegSlotLimits {
    let (max_input, max_output) = document.tools_map().get("ffmpeg").map_or(
        (
            crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS,
            crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS,
        ),
        |requirement| (requirement.max_input_slots_value(), requirement.max_output_slots_value()),
    );
    crate::conductor_bridge::tool_runtime::resolve_ffmpeg_slot_limits(max_input, max_output)
}

/// One variant-source producer binding available to downstream steps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum VariantProducer {
    /// Variant bytes come from one external-data reference.
    ExternalData { hash: Hash },
    /// Variant bytes come from one prior step output.
    StepOutput {
        step_id: String,
        output_name: String,
        zip_member: Option<String>,
        /// Tracked container extension for downstream synthesizers (no leading dot).
        extension: Option<String>,
    },
}

impl VariantProducer {
    /// Returns the tracked output extension when the producer records one.
    ///
    /// Only the media-tag-edit chain reads a tracked extension (rsgain's
    /// in-place apply check and the media-tagger Matroska guard), so the
    /// method is gated with the modules that call it.
    #[cfg(feature = "media-tag-edit")]
    #[must_use]
    pub(crate) fn output_extension(&self) -> Option<&str> {
        match self {
            Self::ExternalData { .. } => None,
            Self::StepOutput { extension, .. } => extension.as_deref(),
        }
    }

    /// Renders this producer into one input expression plus optional
    /// execution-order dependency on the producing step id.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Workflow`] when the step id or output name
    /// carries a quote or a backslash, or when the ZIP-member selector is
    /// empty or carries a character the selector syntax cannot represent:
    /// the bracket syntax has no escape mechanism and the selector ends at
    /// its `)`, so each parser that reads the reference would decode it
    /// differently, and the failure would surface only at run time after a
    /// successful sync.
    pub(crate) fn to_binding(&self) -> Result<(String, Option<String>), MediaPmError> {
        match self {
            Self::ExternalData { hash } => Ok((format!("${{external_data.{hash}}}"), None)),
            Self::StepOutput { step_id, output_name, zip_member, .. } => {
                validate_bracket_key("step id", step_id)?;
                validate_bracket_key("output name", output_name)?;
                let expression = if let Some(member) = zip_member.as_deref() {
                    validate_zip_member(member)?;
                    format!("${{step_output[\"{step_id}\"][\"{output_name}\"]:zip({member})}}")
                } else {
                    format!("${{step_output[\"{step_id}\"][\"{output_name}\"]}}")
                };
                Ok((expression, Some(step_id.clone())))
            }
        }
    }
}

/// Refuses one bracket key that the template syntax cannot carry literally.
///
/// The bracket syntax has no escape mechanism: the conductor template
/// parser, the mediapm reference parser, and the v10 Nickel contract all end
/// a key at its closing quote. A key holding a quote or a backslash would
/// therefore be rejected by one reader and silently truncated by another,
/// so it is refused where it is known, at plan build. `role` names the key in
/// the error.
fn validate_bracket_key(role: &str, value: &str) -> Result<(), MediaPmError> {
    match value.chars().find(|c| *c == '"' || *c == '\\') {
        Some(bad) => Err(MediaPmError::Workflow(format!(
            "step output {role} '{value}' contains '{bad}': the bracket template syntax has no escape mechanism"
        ))),
        None => Ok(()),
    }
}

/// Refuses one ZIP-member selector the reference syntax cannot carry.
///
/// The member sits inside `:zip(<member>)` and every reader of the template
/// scans it, so the rule is deliberately conservative: `(`/`)`, `"` and
/// `{`/`}` are refused whenever they appear, not only when they are
/// unbalanced. A member carrying one could still break a reader after a
/// successful sync - an unmatched `(` steals the conductor's backward paren
/// match, a `"` starts a quoted span that may run to the end of the input,
/// and `{`/`}` change its brace depth. The mediapm reference parser is
/// stricter still: it accepts only a non-empty member free of `/` and `\`,
/// and the selector itself ends at its `)`. A member failing these would be
/// rejected or misread after a successful sync, so it is refused where it is
/// known, at plan build.
fn validate_zip_member(member: &str) -> Result<(), MediaPmError> {
    if member.is_empty() {
        return Err(MediaPmError::Workflow(
            "step output zip member is empty: the ':zip(<member>)' selector needs a member"
                .to_string(),
        ));
    }
    match member.chars().find(|c| matches!(*c, '/' | '\\' | '(' | ')' | '"' | '{' | '}')) {
        Some(bad) => Err(MediaPmError::Workflow(format!(
            "step output zip member '{member}' contains '{bad}': the ':zip(<member>)' selector cannot carry it"
        ))),
        None => Ok(()),
    }
}

/// Resolves one input variant to a producer plus optional ZIP-member selector.
///
/// Resolution priority: exact key match only (plain lookup; the generic
/// per-mapping loop reports unknown variants itself).
pub(crate) fn resolve_input_variant_producer<'a>(
    input_variant: &str,
    producer_snapshot: &'a BTreeMap<String, VariantProducer>,
) -> Option<&'a VariantProducer> {
    producer_snapshot.get(input_variant)
}

/// Allocates the step id of one import mapping.
///
/// Import emits one step per mapping and captures exactly that mapping's output
/// variant, so the id names it under the `ingest` description. Synthesis and
/// variant-binding resolution both call this, so the two cannot drift.
pub(crate) fn allocate_import_step_id(
    ids: &mut StepIdAllocator,
    output_variant: &str,
) -> Result<String, MediaPmError> {
    ids.allocate(&[output_variant], "ingest")
}

/// Allocates the conductor step ids of one media step.
///
/// An id is `<mediapm_step>.<substep>/<mediapm tool>/<variants>/<description>`:
/// two numeric levels, each counting from 1, followed by slash-separated
/// segments. The first level is the media step's position in the media's step
/// list, which is what `media invalidate` selects by; the second counts the
/// conductor steps one media step synthesizes, in emission order, so a fan-out
/// (one step per mapping, or several legs per mapping) stays unique and
/// deterministic. The tool segment is the media step's own tool, not the tool a
/// leg happens to run: rsgain's extract leg runs ffmpeg and still belongs to the
/// rsgain step. The variants segment names every output variant the step
/// captures, sanitized, sorted, and joined by `+`. The description is required
/// and says what the step does (`ingest`, `transcode`, `download`, `sidecars`,
/// `metadata`, `apply`, `extract`, `loudness`, `export-metadata`): a tool that
/// emits several legs per mapping names each one.
///
/// The segments after the numeric prefix never contain a dot, so a template
/// parser can split the `N.M` prefix once and treat the rest as opaque.
#[derive(Debug, Clone)]
pub(crate) struct StepIdAllocator {
    /// One-based media step position.
    mediapm_step: usize,
    /// Tool of the media step this allocator serves.
    tool: MediaStepTool,
    /// One-based conductor step counter within the media step.
    next_conductor_step: usize,
    /// Suffixes already allocated, as `(tool, variants, description)`.
    allocated_suffixes: BTreeSet<(String, String, String)>,
}

impl StepIdAllocator {
    /// Starts an allocator for one zero-based media step index and its tool.
    #[must_use]
    pub(crate) fn new(step_index: usize, tool: MediaStepTool) -> Self {
        Self {
            mediapm_step: step_index + 1,
            tool,
            next_conductor_step: 0,
            allocated_suffixes: BTreeSet::new(),
        }
    }

    /// Allocates the next conductor step id.
    ///
    /// `variants` names every output variant the step captures; each is
    /// sanitized with [`sanitize_step_id_segment`], deduplicated, sorted, and
    /// joined with `+`. `description` is required, lowercase words separated by
    /// `-` (one to three words). Every segment, the tool's included, goes
    /// through [`sanitize_step_id_segment`]: the current tool ids are already
    /// safe, and sanitizing them keeps `step_index_of`'s no-dot invariant true
    /// for any future tool id.
    ///
    /// # Errors
    ///
    /// Returns [`MediaPmError::Workflow`] when `variants` is empty, the
    /// description is empty or malformed, or this allocator already emitted a
    /// step with the same tool, variants, and description (a duplicate id
    /// suffix would make two steps indistinguishable).
    pub(crate) fn allocate(
        &mut self,
        variants: &[&str],
        description: &str,
    ) -> Result<String, MediaPmError> {
        let description = validate_step_description(description)?;
        let variant_segment = join_step_variants(variants)?;
        let tool = sanitize_step_id_segment(self.tool.as_str());
        let suffix = (tool.clone(), variant_segment.clone(), description.to_string());
        if !self.allocated_suffixes.insert(suffix.clone()) {
            return Err(MediaPmError::Workflow(format!(
                "media step {} would emit two conductor steps with the same id suffix '{}/{}/{}': give each step distinct output variants or a distinct description",
                self.mediapm_step, suffix.0, suffix.1, suffix.2
            )));
        }
        self.next_conductor_step += 1;
        Ok(format!(
            "{}.{}/{}/{}/{}",
            self.mediapm_step, self.next_conductor_step, tool, variant_segment, description,
        ))
    }
}

/// Joins the output variants of one step into the id's variants segment.
///
/// Each variant is sanitized first, so a configured `+` collapses into `-` and
/// can never masquerade as the separator. The sanitized tokens are deduplicated
/// and sorted, which keeps the segment stable regardless of mapping order.
fn join_step_variants(variants: &[&str]) -> Result<String, MediaPmError> {
    if variants.is_empty() {
        return Err(MediaPmError::Workflow(
            "conductor step id needs at least one output variant".to_string(),
        ));
    }
    let tokens: BTreeSet<String> =
        variants.iter().map(|variant| sanitize_step_id_segment(variant)).collect();
    Ok(tokens.into_iter().collect::<Vec<_>>().join("+"))
}

/// Validates one step-id description and returns it trimmed.
///
/// A description is one to three lowercase words joined by `-` (`ingest`,
/// `export-metadata`). It is required: an id without one cannot say what its
/// step does, and the parser rejects it.
fn validate_step_description(description: &str) -> Result<&str, MediaPmError> {
    let trimmed = description.trim();
    let words: Vec<&str> = trimmed.split('-').collect();
    let valid = !trimmed.is_empty()
        && words.len() <= 3
        && words.iter().all(|word| {
            !word.is_empty()
                && word
                    .chars()
                    .all(|character| character.is_ascii_lowercase() || character.is_ascii_digit())
        });
    if !valid {
        return Err(MediaPmError::Workflow(format!(
            "step id description '{description}' must be one to three lowercase hyphen-separated words"
        )));
    }
    Ok(trimmed)
}

/// Returns the media step index encoded in a managed step id.
///
/// The inverse of [`StepIdAllocator::allocate`], which writes
/// `{mediapm_step}.{conductor_step}/{tool}/{variants}/{description}`. Parsing the
/// id is how a step index selects its steps: one media step can synthesize
/// several conductor steps, so the index is not an ordinal position in the
/// workflow. The numeric levels are parsed as whole tokens: `1.1/…` and
/// `1.10/…` are both media step 1 (they differ only in the conductor step),
/// `11.1/…` is media step 11 and not media step 1, and an id with a third
/// numeric level (`1.2.3/…`) belongs to nobody.
///
/// The prefix must be exactly `N.M/<tool>/<variants>/<description>` with
/// canonical decimal levels (digits only, no leading zero, positive); every
/// segment is non-empty and there are no further segments. The variants segment
/// accepts `+`-joined tokens and the description `-`-joined words; both may
/// carry `_` and `-` too. A dot after the prefix is rejected, because the
/// allocator never writes one and a template parser relies on that to split the
/// prefix once.
///
/// `None` means the id was not produced by the allocator — a user-authored step
/// or a legacy three-segment id, which `media invalidate` has no business
/// touching.
#[must_use]
pub(crate) fn step_index_of(step_id: &str) -> Option<usize> {
    let (mediapm_step, rest) = step_id.split_once('.')?;
    let (conductor_step, tail) = rest.split_once('/')?;
    let mediapm_step = parse_canonical_level(mediapm_step)?;
    parse_canonical_level(conductor_step)?;
    let mut segments = tail.split('/');
    let tool = segments.next()?;
    let variants = segments.next()?;
    let description = segments.next()?;
    if tool.is_empty()
        || variants.is_empty()
        || description.is_empty()
        || segments.next().is_some()
        || tail.contains('.')
    {
        return None;
    }
    Some(mediapm_step - 1)
}

/// Parses one positive numeric id level in canonical decimal form.
///
/// Canonical means digits only with no leading zero, so `1` and `10` parse while
/// `0`, `01`, and `+1` do not. Rejecting `0` keeps the one-based levels honest;
/// rejecting leading zeros keeps one id per step instead of many spellings.
fn parse_canonical_level(level: &str) -> Option<usize> {
    if level.is_empty()
        || level.starts_with('0')
        || !level.chars().all(|character| character.is_ascii_digit())
    {
        return None;
    }
    level.parse().ok()
}

/// Collects the step ids the generated document assigned to one media step
/// index.
///
/// A media step synthesizes one conductor step per output mapping, and some
/// builtins fan a single mapping out further — media-tagger has a metadata and
/// a writer call, rsgain has four — so the answer is a set, not an id. Filtering
/// is by the index encoded in the id, which is why ids must be built by the
/// constructors this module owns: an id that does not parse belongs to a step no
/// invalidation may touch, and is skipped.
///
/// An empty result means the index is not in this workflow, which the caller
/// reports: a valid index always resolves, so silence here is a stale document,
/// not a no-op.
pub(crate) fn step_ids_for_index(
    mut steps: impl Iterator<Item = String>,
    index: usize,
) -> Vec<String> {
    steps.by_ref().filter(|id| step_index_of(id) == Some(index)).collect()
}

/// Normalizes one step-id segment into a lowercase ASCII-safe token.
///
/// The result is a valid single path component (no separator, no `.`, no `..`):
/// alphanumeric characters and `_` are kept lowercased, every other run
/// collapses to one `-`, and an empty result becomes `default`. Underscores
/// stay because they are common in output-variant names (`video_untagged`), and
/// the `/`-separated id no longer needs `-` as its only separator.
fn sanitize_step_id_segment(value: &str) -> String {
    sanitize_token(value, UnderscorePolicy::Keep)
}

/// Normalizes one step-id segment into a lowercase ASCII-safe token.
///
/// The result is a valid single path component (no separator, no `..`):
/// alphanumeric characters are kept lowercased, every other run collapses to
/// one `-`, and an empty result becomes `default`. Used for capture-name slugs,
/// where `_` is a separator like any other.
pub(crate) fn sanitize_step_token(value: &str) -> String {
    sanitize_token(value, UnderscorePolicy::Replace)
}

/// Whether `_` survives [`sanitize_token`].
#[derive(Clone, Copy)]
enum UnderscorePolicy {
    /// Keep `_` as a word character (step-id segments).
    Keep,
    /// Treat `_` like any other separator (capture-name slugs).
    Replace,
}

/// Shared body of [`sanitize_step_id_segment`] and [`sanitize_step_token`].
fn sanitize_token(value: &str, underscore: UnderscorePolicy) -> String {
    let keep_underscore = matches!(underscore, UnderscorePolicy::Keep);
    let mut token = String::with_capacity(value.len());
    for character in value.chars() {
        if character.is_ascii_alphanumeric() || (keep_underscore && character == '_') {
            token.push(character.to_ascii_lowercase());
        } else if !token.is_empty() && !token.ends_with('-') {
            token.push('-');
        }
    }
    while token.ends_with('-') {
        token.pop();
    }
    if token.is_empty() { "default".to_string() } else { token }
}

/// Seeds initial variant producers from local-source CAS variant pointers.
fn seed_local_variant_sources(
    plan: &mut MediaWorkflowPlan,
    media_id: &str,
    source: &MediaSourceSpec,
    variant_producers: &mut BTreeMap<String, VariantProducer>,
) -> Result<(), MediaPmError> {
    for (variant, hash_text) in source.variant_hashes_map() {
        let hash = Hash::from_str(hash_text).map_err(|_| {
            MediaPmError::Workflow(format!(
                "media '{media_id}' local variant '{variant}' has invalid CAS hash '{hash_text}'"
            ))
        })?;

        plan.external_data.insert(
            hash,
            ExternalDataEntry {
                description: mediapm_utils::Value::Resolved::Default(None),
                save_mode: mediapm_utils::Value::Resolved::Explicit(OutputSaveMode::Saved),
            },
        );
        variant_producers.insert(variant.clone(), VariantProducer::ExternalData { hash });
    }

    Ok(())
}

/// Builds import-step output capture: the import builtin emits stdout bytes,
/// not sandbox file paths, regardless of variant policy kind labels.
///
/// Both variant shapes declare the same `save` field, so the declared policy is
/// read once and resolved through [`resolve_variant_save`] rather than matched
/// per shape.
fn import_step_output_capture(
    output_variants: &BTreeMap<String, OutputVariantValue>,
    output_variant: &str,
    step_index: usize,
    context: &AutoSaveContext,
    step_impure: bool,
) -> Result<BTreeMap<String, OutputCaptureSpec>, MediaPmError> {
    let value = output_variants.get(output_variant).ok_or_else(|| {
        MediaPmError::Workflow(format!(
            "missing output variant '{output_variant}' while resolving import output policy"
        ))
    })?;
    let declared = match value {
        OutputVariantValue::Generic(g) => g.save,
        OutputVariantValue::YtDlp(y) => y.save,
    };
    let save = resolve_variant_save(declared, output_variant, step_index, context, step_impure);
    Ok(BTreeMap::from([(
        output_variant.to_string(),
        OutputCaptureSpec {
            name: output_variant.to_string(),
            capture: CaptureKind::parse_token("stdout").expect("valid import stdout capture token"),
            save: mediapm_utils::Value::Resolved::Explicit(save),
            allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
        },
    )]))
}

/// Builds the import steps for one media step, one step per variant mapping.
///
/// The import builtin reads its payload from the `hash` input under
/// `kind=cas_hash`, so the hash is bound there rather than to the
/// executable-side `source_url` name the media tools use. Because that input is
/// a bare CAS hash, the same function declares it in `plan.external_data`:
/// the conductor's GC reclaims every object that neither a recorded instance
/// output nor an `external_data` entry names, and the import step is the
/// payload's only consumer.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when the step declares no `hash` option,
/// the tool is absent from the generated document, or an output variant carries
/// no capture spec.
#[expect(
    clippy::too_many_arguments,
    reason = "import step synthesis threads the plan, workflow, source context, and producer state explicitly to avoid hidden mutable coupling"
)]
fn synthesize_import_step(
    workflow: &mut WorkflowSpec,
    plan: &mut MediaWorkflowPlan,
    media_id: &str,
    step_index: usize,
    step: &MediaStep,
    mappings: &[ResolvedStepVariantFlow],
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
    ids: &mut StepIdAllocator,
    variant_producers: &mut BTreeMap<String, VariantProducer>,
    context: &AutoSaveContext,
) -> Result<(), MediaPmError> {
    let tool_id = resolve_step_tool_id(step.tool, generated_doc, deployments)?;
    let kind = step_option_scalar(step, INPUT_IMPORT_KIND)
        .map_or_else(|| IMPORT_KIND_CAS_HASH.to_string(), ToString::to_string);
    let hash = step_option_scalar(step, "hash").map(ToString::to_string).ok_or_else(|| {
        MediaPmError::Workflow(format!(
            "media '{media_id}' step #{step_index} uses tool '{}' and must define options.hash",
            step.tool.as_str()
        ))
    })?;

    // Root the payload for the conductor's GC. A value that does not parse as a
    // CAS hash names no object, so there is nothing to declare for it: the
    // conductor refuses to encode a bare hash input it cannot find in
    // `external_data`, and the builtin rejects an unusable one at run time.
    if kind == IMPORT_KIND_CAS_HASH
        && let Ok(parsed) = hash.parse::<Hash>()
    {
        // `or_insert` rather than `insert`: a tool's content map can legitimately
        // name the same hash, and its entry carries the description.
        plan.external_data.entry(parsed).or_insert(ExternalDataEntry {
            description: mediapm_utils::Value::Resolved::Default(None),
            save_mode: mediapm_utils::Value::Resolved::Explicit(OutputSaveMode::Saved),
        });
    }

    let mut pending_variant_updates = Vec::new();

    for mapping in mappings {
        let step_id = allocate_import_step_id(ids, &mapping.output)?;

        let mut inputs = BTreeMap::new();
        // The import builtin's `cas_hash` arm reads its payload under the
        // `hash` param (not `source_url`, which is the executable-side input
        // name used by the media tools).
        inputs.insert(
            INPUT_IMPORT_HASH.to_string(),
            mediapm_conductor::InputBinding::String(hash.clone()),
        );
        inputs.insert(
            INPUT_IMPORT_KIND.to_string(),
            mediapm_conductor::InputBinding::String(kind.clone()),
        );

        let outputs = import_step_output_capture(
            step.output_variants_map(),
            &mapping.output,
            step_index,
            context,
            step.tool.is_impure(),
        )?;

        workflow.steps.value_mut().push(WorkflowStepSpec {
            id: step_id.clone(),
            tool: tool_id.clone(),
            inputs: mediapm_utils::Value::Resolved::Explicit(inputs),
            outputs: mediapm_utils::Value::Resolved::Explicit(outputs),
            runtime: mediapm_utils::Value::Resolved::Default(None),
            depends_on: mediapm_utils::Value::Resolved::Default(Vec::new()),
        });

        pending_variant_updates.push((
            mapping.output.clone(),
            VariantProducer::StepOutput {
                step_id,
                output_name: mapping.output.clone(),
                zip_member: None,
                extension: None,
            },
        ));
    }

    for (output_variant, producer) in pending_variant_updates {
        variant_producers.insert(output_variant, producer);
    }

    Ok(())
}

/// Refuses a media step option that the tool does not declare.
///
/// Generic plan-build validation runs before any command is built: every option
/// key must be a tool-declared input, a synthesizer key carried by
/// [`STEP_OPTION_INPUT_SKIP_LIST`], or a media-tagger identifier key on a
/// `media-tagger` step. The error names the media, step index, option key, and
/// tool so the caller can correct the step without guessing.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when a step binds an option key that is
/// not accepted for the step's tool.
fn validate_step_option_inputs(
    media_id: &str,
    step_index: usize,
    step: &MediaStep,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
    producers: &BTreeMap<String, VariantProducer>,
) -> Result<(), MediaPmError> {
    if step.options_map().is_empty() {
        return Ok(());
    }
    if step.tool == MediaStepTool::MediaTagger {
        // The tagger chain's own contract: options that would need a remux are
        // refused here, with a message naming the option and the alternative.
        #[cfg(feature = "media-tagger")]
        media_tagger::validate_media_tagger_options(media_id, step_index, step, producers)?;
        // Without the tagger feature there is no tagger synthesis to validate.
        #[cfg(not(feature = "media-tagger"))]
        let _ = producers;
    }
    let Some((_tool_key, spec)) =
        find_active_tool_spec(generated_doc, deployments, step.tool.as_str())
    else {
        // Missing/inactive tools are reported by the existing synthesis and
        // resolution paths with their established messages.
        return Ok(());
    };
    for option_key in step.options_map().keys() {
        let key = option_key.as_str();
        if STEP_OPTION_INPUT_SKIP_LIST.contains(&key) {
            continue;
        }
        if MEDIA_TAGGER_IDENTIFIER_OPTION_KEYS.contains(&key) {
            if step.tool == MediaStepTool::MediaTagger {
                continue;
            }
            return Err(MediaPmError::Workflow(format!(
                "media '{media_id}' step #{step_index} option '{option_key}' is only supported by tool 'media-tagger', not '{}'",
                step.tool.as_str()
            )));
        }
        if spec.inputs.value().contains_key(option_key)
            || spec.default_inputs.value().contains_key(option_key)
        {
            continue;
        }
        return Err(MediaPmError::Workflow(format!(
            "media '{media_id}' step #{step_index} option '{option_key}' is not a declared input of tool '{}'",
            step.tool.as_str()
        )));
    }
    Ok(())
}

/// Creates ordered workflow steps from unified media-step declarations.
///
/// Import steps are synthesized inline; the four managed tools delegate to
/// their per-tool submodule synthesizers (which own step building AND
/// variant-producer registration).
///
/// `context` carries the facts the `auto` save policy resolves against for this
/// media — the variants its hierarchy entries materialize and where its final
/// step sits — so no synthesizer has to walk the hierarchy itself. Each one
/// answers the step's purity from the step it was handed.
#[expect(
    clippy::too_many_arguments,
    reason = "media step synthesis operates over explicit workflow planning inputs and shared producer state without widening scope"
)]
#[expect(
    clippy::too_many_lines,
    reason = "the dispatcher keeps every per-tool arm beside the shared allocator and producer snapshot so the id sequence stays readable in one place"
)]
fn synthesize_media_steps(
    workflow: &mut WorkflowSpec,
    plan: &mut MediaWorkflowPlan,
    media_id: &str,
    source: &MediaSourceSpec,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
    variant_producers: &mut BTreeMap<String, VariantProducer>,
    ffmpeg_slot_limits: FfmpegSlotLimits,
    media_tagger_cache_dir: &Path,
    context: &AutoSaveContext,
    pinning: &StepPinning,
) -> Result<(), MediaPmError> {
    for (step_index, step) in source.steps_list().iter().enumerate() {
        let mappings = resolve_step_variant_flow(step)
            .map_err(|reason| MediaPmError::Workflow(format!("step #{step_index} {reason}")))?;
        validate_step_option_inputs(
            media_id,
            step_index,
            step,
            generated_doc,
            deployments,
            variant_producers,
        )?;
        let producer_snapshot = variant_producers.clone();
        let mut ids = StepIdAllocator::new(step_index, step.tool);

        match step.tool {
            MediaStepTool::Import => {
                synthesize_import_step(
                    workflow,
                    plan,
                    media_id,
                    step_index,
                    step,
                    &mappings,
                    generated_doc,
                    deployments,
                    &mut ids,
                    variant_producers,
                    context,
                )?;
            }
            MediaStepTool::YtDlp => {
                let tool_id = resolve_step_tool_id(step.tool, generated_doc, deployments)?;
                yt_dlp::synthesize_yt_dlp_step(
                    workflow,
                    media_id,
                    step_index,
                    step,
                    &mappings,
                    &tool_id,
                    &producer_snapshot,
                    &mut ids,
                    variant_producers,
                    context,
                )?;
            }
            MediaStepTool::Ffmpeg => {
                let tool_id = resolve_step_tool_id(step.tool, generated_doc, deployments)?;
                ffmpeg::synthesize_ffmpeg_step(
                    workflow,
                    media_id,
                    step_index,
                    step,
                    &mappings,
                    &tool_id,
                    &producer_snapshot,
                    &mut ids,
                    variant_producers,
                    ffmpeg_slot_limits,
                    context,
                )?;
            }
            MediaStepTool::MediaTagger => {
                #[cfg(not(feature = "media-tagger"))]
                {
                    // The cache directory is only read by the tagger's own
                    // step pair, which this build does not compile.
                    let _ = media_tagger_cache_dir;
                    return Err(MediaPmError::Workflow(format!(
                        "media '{media_id}' {:?} uses media-tagger, which this build does not include: rebuild with the `media-tagger` feature",
                        step.tool,
                    )));
                }
                #[cfg(feature = "media-tagger")]
                let tool_id = resolve_step_tool_id(step.tool, generated_doc, deployments)?;
                #[cfg(feature = "media-tagger")]
                media_tagger::synthesize_media_tagger_step(
                    workflow,
                    media_id,
                    step_index,
                    step,
                    &mappings,
                    &tool_id,
                    generated_doc,
                    deployments,
                    &producer_snapshot,
                    &mut ids,
                    variant_producers,
                    media_tagger_cache_dir,
                    context,
                    source.identifiers_value(),
                )?;
            }
            MediaStepTool::Rsgain => {
                let tool_id = resolve_step_tool_id(step.tool, generated_doc, deployments)?;
                rsgain::synthesize_rsgain_step_chain(
                    workflow,
                    media_id,
                    step_index,
                    step,
                    &mappings,
                    &tool_id,
                    generated_doc,
                    deployments,
                    &producer_snapshot,
                    &mut ids,
                    variant_producers,
                    ffmpeg_slot_limits,
                    context,
                )?;
            }
        }
    }

    apply_step_tool_pinning(workflow, generated_doc, pinning);
    Ok(())
}

/// Desired managed workflows plus the external-data refs they consume.
#[derive(Debug, Clone, Default)]
pub(crate) struct MediaWorkflowPlan {
    /// Desired managed workflows keyed by workflow name.
    pub(crate) workflows: BTreeMap<String, WorkflowSpec>,
    /// Desired managed external-data refs keyed by CAS hash identity.
    pub(crate) external_data: BTreeMap<Hash, ExternalDataEntry>,
}

/// Refuses a document that declares a variant the hierarchy materializes
/// unsaved.
///
/// `auto` cannot produce this shape: the resolver keeps a materialized variant
/// whole. Only a hand-written policy reaches it, and honoring it would ask the
/// library for a file whose bytes nothing keeps, so the declaration is refused
/// where the two facts first meet rather than discovered by a missing path after
/// the workflow ran.
///
/// The check is deliberately narrow. `true` and `"full"` both keep the file
/// whole, and an unsaved variant nothing materializes retains nothing anyone
/// needs, so only an explicit `false` on a consumed variant is the
/// contradiction.
///
/// # Errors
///
/// Returns [`MediaPmError::ConfigValidation`] with code `MPM-E010`, naming the
/// media, the step, the variant and the hierarchy entry whose selector consumes
/// it.
fn reject_unsaved_materialized_variants(
    document: &MediaPmDocument,
    consumed: &BTreeMap<String, BTreeSet<String>>,
) -> Result<(), MediaPmError> {
    for (media_id, source) in document.media_map() {
        let Some(materialized) = consumed.get(media_id) else {
            continue;
        };
        for (step_index, step) in source.steps_list().iter().enumerate() {
            for (variant_name, variant) in step.output_variants_map() {
                if variant.declared_save() != OutputSaveConfig::Bool(false)
                    || !materialized.contains(variant_name)
                {
                    continue;
                }
                let entry_paths =
                    hierarchy_entry_paths_for_variant(document, media_id, variant_name)?;
                return Err(MediaPmError::ConfigValidation {
                    code: "MPM-E010",
                    context: format!(
                        "media '{media_id}' variant '{variant_name}' (step {step_index})"
                    ),
                    detail: format!(
                        "the hierarchy materializes this variant at '{}', so marking it unsaved asks \
                         the library for a file whose bytes nothing keeps",
                        entry_paths.join("', '")
                    ),
                    suggestion: format!(
                        "keep the bytes by declaring save = \"full\", true or \"auto\" for variant \
                         '{variant_name}' of media '{media_id}', or drop the hierarchy entry that \
                         selects it"
                    ),
                });
            }
        }
    }

    Ok(())
}

/// Builds the full managed workflow/external-data plan from `mediapm` config
/// with explicit ffmpeg slot limits.
///
/// The index of variants each media's hierarchy materializes is built once here
/// rather than per step, and each media's synthesis receives it as an
/// [`AutoSaveContext`] so a declared `auto` save policy resolves to the mode the
/// conductor records.
fn build_media_workflow_plan_with_limits(
    document: &MediaPmDocument,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
    ffmpeg_slot_limits: FfmpegSlotLimits,
    media_tagger_cache_dir: &Path,
    pinning: &StepPinning,
) -> Result<MediaWorkflowPlan, MediaPmError> {
    let mut plan = MediaWorkflowPlan::default();

    // All-keys boundary for the media-id rules. The loop below turns *every*
    // `document.media` key into a `media/{id}` workflow name, whether or not a
    // hierarchy node binds it, so this is the one place on this path that
    // observes an unreferenced key. `config::hierarchy_types::validate_media_id`
    // alone does not cover that case: the hierarchy walk only sees a key once a
    // node binds it. Validated up front, so an offending key fails the whole
    // reconcile instead of leaving a partially synthesized plan behind.
    validate_media_ids(document)?;

    // One pass for the whole document: the answer is per media, but the walk
    // over the hierarchy is not, so asking per step would repeat it.
    let consumed = hierarchy_consumed_variants(document)?;

    // The same index answers the other question the save policy raises: a
    // variant the library holds may not also be declared unsaved.
    reject_unsaved_materialized_variants(document, &consumed)?;

    for (media_id, source) in document.media_map() {
        // A media with no hierarchy entry materializes nothing, so an absent key
        // is the answer rather than a failure. `checked_sub` states the same
        // thing for the step list: a media with no steps has no final step.
        let context = AutoSaveContext::new(
            consumed.get(media_id).cloned().unwrap_or_default(),
            source.steps_list().len().checked_sub(1),
        );
        let mut workflow = WorkflowSpec {
            name: managed_workflow_name(media_id),
            description: mediapm_utils::Value::Resolved::Explicit(
                (!source.description_text().is_empty())
                    .then(|| source.description_text().to_owned()),
            ),
            display_name: mediapm_utils::Value::Resolved::Default(None),
            steps: mediapm_utils::Value::Resolved::Default(Vec::new()),
        };
        let mut variant_producers = BTreeMap::<String, VariantProducer>::new();

        seed_local_variant_sources(&mut plan, media_id, source, &mut variant_producers)?;
        synthesize_media_steps(
            &mut workflow,
            &mut plan,
            media_id,
            source,
            generated_doc,
            deployments,
            &mut variant_producers,
            ffmpeg_slot_limits,
            media_tagger_cache_dir,
            &context,
            pinning,
        )?;

        plan.workflows.insert(managed_workflow_name(media_id), workflow);
    }

    Ok(plan)
}

/// Conservative reuse evidence derived from conductor state (R39).
///
/// Sync-time pinning cannot compute a full [`mediapm_conductor::StepWorkMaterial`],
/// so it cannot call [`mediapm_conductor::step_instance_reusable`] literally.
/// Instead it applies the predicate's observable conditions conservatively:
/// no recorded instance for the previous step key => not reusable, invalidated
/// => not reusable, and missing declared outputs => not reusable (outputs not
/// provably satisfied). Missing evidence means take active.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReuseEvidence {
    /// `workflow_name -> step_id -> stored instance key` pointer.
    step_pointers: BTreeMap<String, BTreeMap<String, mediapm_conductor::DerivedHash>>,
    /// Minimal instance facts keyed by stored instance key.
    instances: BTreeMap<mediapm_conductor::DerivedHash, ReuseInstanceInfo>,
}

#[derive(Clone, Debug)]
struct ReuseInstanceInfo {
    tool_call_id: String,
    invalidated: bool,
    output_names: BTreeSet<String>,
}

impl ReuseEvidence {
    /// Builds reuse evidence from a conductor state snapshot.
    #[must_use]
    pub(crate) fn from_state(state: &mediapm_conductor::ConductorState) -> Self {
        let instances = state
            .tool_call_instances
            .iter()
            .map(|(key, instance)| {
                (
                    *key,
                    ReuseInstanceInfo {
                        tool_call_id: instance.tool_call_id.clone(),
                        invalidated: instance.invalidated_at_nk.is_some(),
                        output_names: instance.outputs.keys().cloned().collect(),
                    },
                )
            })
            .collect();
        Self { step_pointers: state.step_instances.clone(), instances }
    }

    /// Returns `true` only when the old step has provable reuse evidence.
    ///
    /// A missing pointer/instance, invalidation, tool mismatch, or any missing
    /// declared output name means the step would run and must take the active
    /// deployment.
    fn can_reuse_old_step(
        &self,
        workflow_name: &str,
        step_id: &str,
        previous_tool_id: &str,
        declared_output_names: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> bool {
        let Some(pointer) =
            self.step_pointers.get(workflow_name).and_then(|steps| steps.get(step_id))
        else {
            return false;
        };
        let Some(instance) = self.instances.get(pointer) else {
            return false;
        };
        if instance.invalidated {
            return false;
        }
        if instance.tool_call_id != previous_tool_id {
            return false;
        }
        declared_output_names.into_iter().all(|name| instance.output_names.contains(name.as_ref()))
    }

    /// Test helper: evidence that marks one step as reusable for `previous_tool_id`.
    #[cfg(test)]
    fn test_reusable(
        workflow_name: &str,
        step_id: &str,
        previous_tool_id: &str,
        declared_output_names: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        let key = mediapm_conductor::DerivedHash::from(Hash::from_bytes([0x42; 32]));
        let mut pointers = BTreeMap::new();
        pointers
            .entry(workflow_name.to_owned())
            .or_insert_with(BTreeMap::new)
            .insert(step_id.to_owned(), key);
        let mut instances = BTreeMap::new();
        instances.insert(
            key,
            ReuseInstanceInfo {
                tool_call_id: previous_tool_id.to_owned(),
                invalidated: false,
                output_names: declared_output_names.into_iter().map(Into::into).collect(),
            },
        );
        Self { step_pointers: pointers, instances }
    }
}

#[derive(Clone, Debug, Default)]
struct StepPinning {
    previous_workflows: BTreeMap<String, WorkflowSpec>,
    repin_tools: bool,
    /// Workflow-step pairs with at least one explicitly invalidated instance.
    ///
    /// Invalidation is an instance-level "must run" signal (R41). At sync time
    /// we do not have the fully derived instance key, so we conservatively treat
    /// an invalidated step as not reusable for pinning and pin it to the active
    /// deployment.
    invalidated_steps: BTreeSet<(String, String)>,
    /// Conservative reuse evidence. Missing evidence means not reusable.
    reuse_evidence: ReuseEvidence,
}

fn capture_previous_managed_workflows(
    generated_doc: &NickelDocument,
) -> BTreeMap<String, WorkflowSpec> {
    generated_doc
        .workflows
        .value()
        .iter()
        .filter(|workflow| workflow.name.starts_with(MANAGED_WORKFLOW_PREFIX))
        .map(|workflow| (workflow.name.clone(), workflow.clone()))
        .collect()
}

fn managed_logical_tool_id_from_step_tool(tool_ref: &str) -> Option<&str> {
    let logical = crate::conductor_bridge::sync::managed_tool_logical_id(tool_ref);
    crate::tools::preset::media_tool_ids().contains(&logical).then_some(logical)
}

fn step_config_unchanged_except_tool(
    previous: &WorkflowStepSpec,
    current: &WorkflowStepSpec,
) -> bool {
    let mut previous = previous.clone();
    let mut current = current.clone();
    previous.tool.clear();
    current.tool.clear();
    previous == current
}

/// Decides which conductor tool id a synthesized step should reference (R39/R40).
///
/// - missing previous step => active
/// - repin requested / different logical tool / config changed / invalidated /
///   previous ref missing => active
/// - same config and previous key present => ask reuse predicate; keep the old
///   id only when reuse is proven, otherwise take active
///
/// The conductor's reuse predicate is the runtime authority. Sync-time pinning
/// cannot build full [`mediapm_conductor::StepWorkMaterial`], so it applies the
/// predicate's observable conditions conservatively: no recorded instance for
/// the previous step key, invalidation, or outputs not provably satisfied means
/// not reusable (R39). Missing evidence means take active.
fn pin_step_tool(
    previous: Option<&WorkflowStepSpec>,
    active_tool: &str,
    candidate: &WorkflowStepSpec,
    generated_doc: &NickelDocument,
    invalidated: bool,
    reusable: bool,
) -> String {
    let Some(previous) = previous else {
        return active_tool.to_owned();
    };
    let previous_tool = previous.tool.as_str();
    if previous_tool == active_tool {
        return active_tool.to_owned();
    }
    let previous_logical = managed_logical_tool_id_from_step_tool(previous_tool);
    let active_logical = managed_logical_tool_id_from_step_tool(active_tool);
    if previous_logical.is_none() || previous_logical != active_logical {
        return active_tool.to_owned();
    }
    if !step_config_unchanged_except_tool(previous, candidate) {
        return active_tool.to_owned();
    }
    if invalidated {
        return active_tool.to_owned();
    }
    if !generated_doc.tools.value().contains_key(previous_tool) {
        return active_tool.to_owned();
    }
    // Same config and previous key present: keep old only when the reuse
    // predicate says it is reusable. Missing evidence means take active.
    if !reusable {
        return active_tool.to_owned();
    }
    previous_tool.to_owned()
}

fn apply_step_tool_pinning(
    workflow: &mut WorkflowSpec,
    generated_doc: &NickelDocument,
    pinning: &StepPinning,
) {
    let Some(previous_workflow) = pinning.previous_workflows.get(&workflow.name) else {
        return;
    };
    let previous_steps: BTreeMap<&str, &WorkflowStepSpec> =
        previous_workflow.steps.value().iter().map(|step| (step.id.as_str(), step)).collect();
    for step in workflow.steps.value_mut() {
        if pinning.repin_tools {
            continue;
        }
        let previous = previous_steps.get(step.id.as_str()).copied();
        let invalidated =
            pinning.invalidated_steps.contains(&(workflow.name.clone(), step.id.clone()));
        let reusable = previous.is_some_and(|previous_step| {
            pinning.reuse_evidence.can_reuse_old_step(
                &workflow.name,
                &step.id,
                &previous_step.tool,
                step.outputs.value().keys(),
            )
        });
        let pinned =
            pin_step_tool(previous, &step.tool, step, generated_doc, invalidated, reusable);
        step.tool = pinned;
    }
}

fn cleanup_legacy_tool_entries(generated_doc: &mut NickelDocument) {
    let referenced: BTreeSet<String> = generated_doc
        .workflows
        .value()
        .iter()
        .filter(|workflow| workflow.name.starts_with(MANAGED_WORKFLOW_PREFIX))
        .flat_map(|workflow| workflow.steps.value().iter().map(|step| step.tool.clone()))
        .collect();
    let keys: Vec<String> = generated_doc.tools.value().keys().cloned().collect();
    for key in &keys {
        if key.starts_with("mediapm.tools.") {
            continue;
        }
        let logical = crate::conductor_bridge::sync::managed_tool_logical_id(key);
        if !crate::tools::preset::media_tool_ids().contains(&logical) {
            continue;
        }
        let legacy_hash = generated_doc
            .tools
            .value()
            .get(key)
            .map(|spec| {
                crate::conductor_bridge::sync::content_map_hash(
                    spec.runtime.value().content_map.value(),
                )
            })
            .unwrap_or_default();
        let has_prefixed_same_deployment = keys.iter().any(|other| {
            if !other.starts_with("mediapm.tools.") {
                return false;
            }
            if crate::conductor_bridge::sync::managed_tool_logical_id(other) != logical {
                return false;
            }
            let prefixed_hash = generated_doc
                .tools
                .value()
                .get(other)
                .map(|spec| {
                    crate::conductor_bridge::sync::content_map_hash(
                        spec.runtime.value().content_map.value(),
                    )
                })
                .unwrap_or_default();
            !prefixed_hash.is_empty() && prefixed_hash == legacy_hash
        });
        // Empty the map only when it describes the same deployment as a prefixed one.
        if has_prefixed_same_deployment
            && let Some(spec) = generated_doc.tools.value_mut().get_mut(key)
        {
            spec.runtime.value_mut().content_map.value_mut().clear();
        }
        // Keep an unprefixed entry (empty map) whenever a step still references it;
        // drop unprefixed entries no step references.
        if !referenced.contains(key) {
            generated_doc.tools.value_mut().remove(key);
        }
    }
}

/// Reconciles managed media workflows into the conductor generated document.
///
/// Drops all previously synthesized `mediapm.media.*` workflow names, rebuilds
/// them from the mediapm document, adds the external-data refs the workflows
/// consume (never overwriting entries the tools-phase reconcile left behind),
/// and persists via [`save_conductor_generated_document`]. External data is
/// never re-identified by description: descriptions stay `None` through
/// processing and the tools-phase reconcile owns the full rebuild.
///
/// `step_output_policy` is mediapm's already-resolved step-output setting.
/// Every writer of the generated document stamps it, and this reconcile is the
/// sync's last writer: a later path that skipped the tools-phase save still
/// cannot leave the conductor run on its own defaults.
///
/// # Errors
///
/// Returns `MediaPmError` when a workflow cannot be synthesized (invalid
/// variant flow, missing hash, unresolvable tool) or the generated document
/// fails to persist.
#[expect(
    clippy::too_many_arguments,
    reason = "orchestration entry point requires distinct document, deployment, and pinning inputs; grouping would add indirection without reducing coupling"
)]
pub(crate) fn reconcile_media_workflows(
    paths: &MediaPmPaths,
    document: &MediaPmDocument,
    generated_doc: &mut NickelDocument,
    user_doc: Option<&NickelDocument>,
    deployments: &ToolDeployments,
    repin_tools: bool,
    invalidated_steps: &BTreeSet<(String, String)>,
    reuse_evidence: &ReuseEvidence,
    step_output_policy: &RuntimeStepOutputConfig,
) -> Result<(), MediaPmError> {
    let pinning = StepPinning {
        previous_workflows: capture_previous_managed_workflows(generated_doc),
        repin_tools,
        invalidated_steps: invalidated_steps.clone(),
        reuse_evidence: reuse_evidence.clone(),
    };
    generated_doc
        .workflows
        .value_mut()
        .retain(|workflow| !workflow.name.starts_with(MANAGED_WORKFLOW_PREFIX));

    let ffmpeg_slot_limits = resolve_ffmpeg_slot_limits(document);
    let plan = build_media_workflow_plan_with_limits(
        document,
        generated_doc,
        deployments,
        ffmpeg_slot_limits,
        &paths.workspace_media_tagger_cache_dir(),
        &pinning,
    )?;
    generated_doc.workflows.value_mut().extend(plan.workflows.into_values());

    for (hash, entry) in plan.external_data {
        generated_doc.external_data.value_mut().entry(hash).or_insert(entry);
    }

    // User-owned workflows may reference external-data hashes directly; add
    // placeholder entries so the generated-doc encode invariant
    // (`external_data` ⊇ referenced hashes) holds even before the tools
    // phase rebuilds the map from usage.
    if let Some(user_doc) = user_doc {
        for hash in crate::conductor_bridge::sync::external_data::referenced_hashes(user_doc) {
            generated_doc.external_data.value_mut().entry(hash).or_insert(ExternalDataEntry {
                description: mediapm_utils::Value::Resolved::Default(None),
                save_mode: mediapm_utils::Value::Resolved::Explicit(OutputSaveMode::Saved),
            });
        }
    }

    cleanup_legacy_tool_entries(generated_doc);
    stamp_step_output_policy(generated_doc, step_output_policy);
    save_conductor_generated_document(paths, generated_doc)
}

#[cfg(test)]
mod tests_definition;

#[cfg(test)]
mod tests_impure_parity;

#[cfg(test)]
mod tests_tool_pinning;

#[cfg(all(test, feature = "media-tagger"))]
mod tests_media_tagger_apply;

#[cfg(all(test, feature = "media-tagger"))]
mod tests_media_tagger_registration;

#[cfg(test)]
mod tests {
    use super::*;

    use mediapm_conductor::{ToolKindSpec, ToolSpec};

    use crate::config::hierarchy_types::{
        HierarchyNode, HierarchyNodeKind, HierarchyPath, PlaylistFormat,
    };

    /// The workflow reconcile stamps the policy its caller supplies.
    ///
    /// It is the sync's last writer of the generated document, so a policy it
    /// dropped would reach the conductor as the defaults even though the tools
    /// phase stamped the same file first. This calls it on an empty library,
    /// where the only thing the save can carry is the policy itself.
    #[test]
    fn reconcile_stamps_the_caller_step_output_policy() {
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let paths = MediaPmPaths::from_root(tmp.path());
        let policy = RuntimeStepOutputConfig {
            enabled: mediapm_utils::Value::Resolved::Explicit(false),
            retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
        };

        reconcile_media_workflows(
            &paths,
            &MediaPmDocument::default(),
            &mut NickelDocument::default(),
            None,
            &ToolDeployments::default(),
            false,
            &BTreeSet::new(),
            &ReuseEvidence::default(),
            &policy,
        )
        .expect("reconcile media workflows");

        let saved = crate::conductor_bridge::documents::load_conductor_generated_document(&paths)
            .expect("load saved generated document");
        assert_eq!(
            saved.runtime.value().conductor.step_outputs,
            mediapm_conductor::config::StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(false),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
            },
            "the reconcile save must carry the caller's policy, not the conductor defaults"
        );
    }

    /// Re-running the reconcile on unchanged inputs leaves the generated file
    /// byte-identical and does not rewrite it.
    ///
    /// The second pass encodes the same document, so `write_bytes_if_changed`
    /// must skip the write: a new mtime would mean a redundant disk write on
    /// every sync that had nothing to reconcile. The document's directory is
    /// sealed for the second pass, so a rewrite cannot succeed there, and the
    /// mtime assertion backs that up on a host that can write into a sealed
    /// directory (root) or where the seal is not enforced (Windows).
    #[test]
    fn an_unchanged_reconcile_does_not_rewrite_the_generated_document() {
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let paths = MediaPmPaths::from_root(tmp.path());
        let policy = RuntimeStepOutputConfig {
            enabled: mediapm_utils::Value::Resolved::Explicit(true),
            retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
        };
        let reconcile = |generated_doc: &mut NickelDocument| {
            reconcile_media_workflows(
                &paths,
                &MediaPmDocument::default(),
                generated_doc,
                None,
                &ToolDeployments::default(),
                false,
                &BTreeSet::new(),
                &ReuseEvidence::default(),
                &policy,
            )
        };
        let path = &paths.conductor_generated_ncl;
        let mut generated_doc = NickelDocument::default();

        reconcile(&mut generated_doc).expect("first reconcile");
        let first_bytes = std::fs::read(path).expect("read saved document");
        let first_modified =
            std::fs::metadata(path).and_then(|metadata| metadata.modified()).expect("first mtime");

        // A rewrite publishes through a sibling temporary and a rename, so it
        // needs a writable directory. Sealing it makes any write attempt fail
        // instead of silently replacing the file with identical bytes.
        let directory = path.parent().expect("the document's directory");
        let original_permissions =
            std::fs::metadata(directory).expect("directory metadata").permissions();
        let mut sealed = original_permissions.clone();
        sealed.set_readonly(true);
        std::fs::set_permissions(directory, sealed).expect("seal the document's directory");
        let second = reconcile(&mut generated_doc);
        std::fs::set_permissions(directory, original_permissions)
            .expect("restore the document's directory");
        second.expect("an unchanged reconcile must not try to write the document");

        assert_eq!(std::fs::read(path).expect("read again"), first_bytes);
        assert_eq!(
            std::fs::metadata(path).and_then(|metadata| metadata.modified()).expect("second mtime"),
            first_modified,
            "an unchanged reconcile must not rewrite the generated document"
        );
    }

    /// The reconcile hands back the document it saved.
    ///
    /// The workflow phase runs from this value instead of re-reading the file,
    /// so it must be exactly the saved content: a reconcile that mutated a
    /// copy would leave the run on a document the disk does not hold.
    #[test]
    fn reconcile_hands_back_the_document_it_saved() {
        const USER_HASH: &str =
            "blake3:0000000000000000000000000000000000000000000000000000000000000000";
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let paths = MediaPmPaths::from_root(tmp.path());
        // A stale managed workflow proves the rebuild replaced it, and a user
        // tool binding an external-data hash exercises the user-document branch
        // that adds placeholder entries.
        let mut generated_doc = NickelDocument {
            workflows: mediapm_utils::Value::Resolved::Explicit(vec![
                mediapm_conductor::WorkflowSpec {
                    name: format!("{MANAGED_WORKFLOW_PREFIX}stale"),
                    ..mediapm_conductor::WorkflowSpec::default()
                },
            ]),
            ..NickelDocument::default()
        };
        let user_doc = NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                "user_tool".to_string(),
                ToolSpec {
                    name: "user_tool".to_string(),
                    default_inputs: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                        "path".to_string(),
                        mediapm_conductor::config::InputBinding::String(format!(
                            "${{external_data.{USER_HASH}}}"
                        )),
                    )])),
                    ..ToolSpec::default()
                },
            )])),
            ..NickelDocument::default()
        };
        reconcile_media_workflows(
            &paths,
            &MediaPmDocument::default(),
            &mut generated_doc,
            Some(&user_doc),
            &ToolDeployments::default(),
            false,
            &BTreeSet::new(),
            &ReuseEvidence::default(),
            &RuntimeStepOutputConfig::default(),
        )
        .expect("reconcile media workflows");
        let saved_bytes =
            std::fs::read(&paths.conductor_generated_ncl).expect("read saved document");
        let saved = mediapm_conductor::decode_document(&saved_bytes).expect("decode saved");
        assert!(
            saved
                .workflows
                .value()
                .iter()
                .all(|workflow| !workflow.name.starts_with(MANAGED_WORKFLOW_PREFIX)),
            "the stale managed workflow must be dropped before the plan is rebuilt"
        );
        assert!(
            saved.external_data.value().keys().any(|hash| hash.to_string() == USER_HASH),
            "the user document's referenced hash must be added as a placeholder"
        );
        // The saved file is the explicit encoding, so the handed document is
        // compared under that same encoding rather than the minimal one.
        let handed = mediapm_conductor::encode_document_explicit(generated_doc)
            .expect("encode handed document");
        assert_eq!(handed, saved_bytes, "the handed document must be the saved file content");
    }

    /// The index of a step id round-trips through the parser.
    ///
    /// Invalidation selects steps by this parse, so a constructor that wrote a
    /// different prefix would make `media invalidate` match nothing.
    #[test]
    fn step_index_of_reads_back_the_managed_id_shape() {
        assert_eq!(step_index_of("1.1/ffmpeg/media/transcode"), Some(0));
        assert_eq!(step_index_of("4.3/ffmpeg/media/transcode"), Some(3));
        assert_eq!(step_index_of("13.2/import/primary/ingest"), Some(12));
    }

    /// A bracket key carries no escape mechanism, so a step-output binding
    /// whose step id or output name holds a quote or a backslash is refused
    /// at plan build.
    ///
    /// The conductor template parser, the mediapm reference parser, and the
    /// v10 Nickel contract all end a bracket key at its closing quote. A name
    /// needing an escape would either fail the contract or resolve to a
    /// different key at run time, after a successful sync; refusing here keeps
    /// the failure early and names the offending value. A plain name still
    /// binds exactly.
    #[test]
    fn step_output_binding_refuses_names_the_bracket_syntax_cannot_carry() {
        let producer = |step_id: &str, output_name: &str| VariantProducer::StepOutput {
            step_id: step_id.to_string(),
            output_name: output_name.to_string(),
            zip_member: None,
            extension: None,
        };

        for (step_id, output_name, offending) in [
            ("1.1/ffmpeg/media/transcode", "a\"b", "a\"b"),
            ("1.1/ffmpeg/media/transcode", "a\\b", "a\\b"),
            ("1.1/ffmpeg/a\"b/transcode", "primary", "1.1/ffmpeg/a\"b/transcode"),
        ] {
            let error = producer(step_id, output_name)
                .to_binding()
                .expect_err("a bracket key with a quote or backslash must be refused");
            assert!(
                error.to_string().contains(offending),
                "the refusal names the offending value: {error}"
            );
        }

        let (binding, dependency) = producer("1.1/ffmpeg/media/transcode", "primary")
            .to_binding()
            .expect("a plain name binds");
        assert_eq!(binding, "${step_output[\"1.1/ffmpeg/media/transcode\"][\"primary\"]}");
        assert_eq!(dependency.as_deref(), Some("1.1/ffmpeg/media/transcode"));
    }

    /// A ZIP-member selector is scanned by every reader of the template, so
    /// the rejection set is conservative: empty, `/`, `\`, `(`, `)`, `"`,
    /// `{` and `}` are all refused at plan build, whether balanced or not.
    ///
    /// The mediapm reference parser accepts a member only when it is
    /// non-empty and free of `/` and `\`, the selector ends at its `)`, and a
    /// paren, quote or brace can break the conductor's scan. Emitting one
    /// would fail or be misread after a successful sync; refusing here names
    /// the offending value. A plain member still binds with its selector
    /// attached.
    #[test]
    fn step_output_binding_refuses_zip_members_the_selector_cannot_carry() {
        let producer = |zip_member: &str| VariantProducer::StepOutput {
            step_id: "1.1/ffmpeg/media/transcode".to_string(),
            output_name: "primary".to_string(),
            zip_member: Some(zip_member.to_string()),
            extension: None,
        };

        for member in ["", "a/b", "a\\b", "a(b", "a)b", "a\"b", "a{b", "a}b"] {
            let error = producer(member)
                .to_binding()
                .expect_err("a member the selector cannot carry must be refused");
            let message = error.to_string();
            let expected = if member.is_empty() { "zip member is empty" } else { member };
            assert!(
                message.contains(expected),
                "the refusal names the offending member {member:?}: {message}"
            );
        }

        let (binding, _) = producer("track.en.vtt").to_binding().expect("a plain member binds");
        assert_eq!(
            binding,
            "${step_output[\"1.1/ffmpeg/media/transcode\"][\"primary\"]:zip(track.en.vtt)}"
        );
    }

    /// The dependency resolver returns the generated-document map key (R37),
    /// not the spec name, so the conductor resolves the exact catalogue entry.
    #[cfg(feature = "media-tag-edit")]
    #[test]
    fn resolve_selected_dependency_tool_id_returns_catalogue_key() {
        let key = crate::conductor_bridge::sync::managed_tool_key("ffmpeg", "abc123");
        let spec = ToolSpec {
            kind: ToolKindSpec::Executable {
                command: vec!["ffmpeg".to_string()],
                env_vars: BTreeMap::new(),
                success_codes: vec![0],
            },
            name: "ffmpeg".to_string(),
            version: mediapm_utils::Value::Resolved::Default(None),
            inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
            default_inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
            outputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
            runtime: mediapm_utils::Value::Resolved::Default(
                mediapm_conductor::ToolRuntime::default(),
            ),
        };
        let doc = mediapm_conductor::NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(key.clone(), spec)])),
            ..mediapm_conductor::NickelDocument::default()
        };
        let deployments = ToolDeployments::from_records(&[crate::config::ToolRegistryEntry {
            tool_id: "ffmpeg".to_string(),
            version: String::new(),
            canonical_version: String::new(),
            content_map_hash: "abc123".to_string(),
            deployed_at: mediapm_utils::Timestamp::from_unix_nanos(1),
            resolved_tag: None,
            resolved_version: None,
            resolved_vcs_hash: None,
        }]);

        let resolved = resolve_selected_dependency_tool_id("ffmpeg", &doc, &deployments)
            .expect("active dependency resolves");
        assert_eq!(resolved, key);
    }

    /// A generic folder-shaped kind with no override defaults to a folder
    /// capture. This is a deliberate behavior fix: folder-shaped kinds used to
    /// emit `file:<kind>` when `capture_kind` was unset.
    #[test]
    fn generic_folder_shaped_kind_defaults_to_folder_capture() {
        let context = AutoSaveContext::new(std::collections::BTreeSet::new(), None);
        let spec = variant_to_output_capture_spec(
            "subs",
            "subs",
            &OutputVariantValue::Generic(crate::config::GenericOutputVariantConfig {
                kind: "subtitles".to_string(),
                ..crate::config::GenericOutputVariantConfig::default()
            }),
            0,
            &context,
            false,
        )
        .expect("generic subtitles capture");
        assert_eq!(spec.capture.to_token(), "folder:subtitles");
        assert!(*spec.allow_empty.value(), "a folder capture tolerates nothing being captured");
    }

    /// A generic file-shaped kind with no override defaults to a file capture.
    #[test]
    fn generic_file_shaped_kind_defaults_to_file_capture() {
        let context = AutoSaveContext::new(std::collections::BTreeSet::new(), None);
        let spec = variant_to_output_capture_spec(
            "primary",
            "primary",
            &OutputVariantValue::Generic(crate::config::GenericOutputVariantConfig {
                kind: "output_content".to_string(),
                ..crate::config::GenericOutputVariantConfig::default()
            }),
            0,
            &context,
            false,
        )
        .expect("generic primary capture");
        assert_eq!(spec.capture.to_token(), "file:output_content");
        assert!(!*spec.allow_empty.value(), "a file capture does not tolerate an empty match");
    }

    /// An explicit file override forces a file capture for a folder-shaped kind.
    #[test]
    fn generic_explicit_file_override_on_folder_shaped_kind() {
        let context = AutoSaveContext::new(std::collections::BTreeSet::new(), None);
        let spec = variant_to_output_capture_spec(
            "subs",
            "subs",
            &OutputVariantValue::Generic(crate::config::GenericOutputVariantConfig {
                kind: "subtitles".to_string(),
                capture_kind: mediapm_utils::Value::Raw::Stated(OutputCaptureKind::File),
                ..crate::config::GenericOutputVariantConfig::default()
            }),
            0,
            &context,
            false,
        )
        .expect("generic file override capture");
        assert_eq!(spec.capture.to_token(), "file:subtitles");
        assert!(!*spec.allow_empty.value(), "a file capture does not tolerate an empty match");
    }

    /// An explicit folder override forces a folder capture for a file-shaped kind.
    #[test]
    fn generic_explicit_folder_override_on_file_shaped_kind() {
        let context = AutoSaveContext::new(std::collections::BTreeSet::new(), None);
        let spec = variant_to_output_capture_spec(
            "primary",
            "primary",
            &OutputVariantValue::Generic(crate::config::GenericOutputVariantConfig {
                kind: "output_content".to_string(),
                capture_kind: mediapm_utils::Value::Raw::Stated(OutputCaptureKind::Folder),
                ..crate::config::GenericOutputVariantConfig::default()
            }),
            0,
            &context,
            false,
        )
        .expect("generic folder override capture");
        assert_eq!(spec.capture.to_token(), "folder:output_content");
        assert!(*spec.allow_empty.value(), "a folder capture tolerates nothing being captured");
    }

    /// An explicit folder override on a folder-shaped subtitles kind keeps the
    /// folder capture.
    #[test]
    fn generic_explicit_folder_override_on_subtitles_kind() {
        let context = AutoSaveContext::new(std::collections::BTreeSet::new(), None);
        let spec = variant_to_output_capture_spec(
            "subs",
            "subs",
            &OutputVariantValue::Generic(crate::config::GenericOutputVariantConfig {
                kind: "subtitles".to_string(),
                capture_kind: mediapm_utils::Value::Raw::Stated(OutputCaptureKind::Folder),
                ..crate::config::GenericOutputVariantConfig::default()
            }),
            0,
            &context,
            false,
        )
        .expect("generic folder override subtitles capture");
        assert_eq!(spec.capture.to_token(), "folder:subtitles");
        assert!(*spec.allow_empty.value(), "a folder capture tolerates nothing being captured");
    }

    /// An explicit folder override on a folder-shaped thumbnails kind keeps the
    /// folder capture.
    #[test]
    fn generic_explicit_folder_override_on_thumbnails_kind() {
        let context = AutoSaveContext::new(std::collections::BTreeSet::new(), None);
        let spec = variant_to_output_capture_spec(
            "thumbs",
            "thumbs",
            &OutputVariantValue::Generic(crate::config::GenericOutputVariantConfig {
                kind: "thumbnails".to_string(),
                capture_kind: mediapm_utils::Value::Raw::Stated(OutputCaptureKind::Folder),
                ..crate::config::GenericOutputVariantConfig::default()
            }),
            0,
            &context,
            false,
        )
        .expect("generic folder override thumbnails capture");
        assert_eq!(spec.capture.to_token(), "folder:thumbnails");
        assert!(*spec.allow_empty.value(), "a folder capture tolerates nothing being captured");
    }

    /// An explicit folder override on a folder-shaped chapters kind keeps the
    /// folder capture.
    #[test]
    fn generic_explicit_folder_override_on_chapters_kind() {
        let context = AutoSaveContext::new(std::collections::BTreeSet::new(), None);
        let spec = variant_to_output_capture_spec(
            "chapters",
            "chapters",
            &OutputVariantValue::Generic(crate::config::GenericOutputVariantConfig {
                kind: "chapters".to_string(),
                capture_kind: mediapm_utils::Value::Raw::Stated(OutputCaptureKind::Folder),
                ..crate::config::GenericOutputVariantConfig::default()
            }),
            0,
            &context,
            false,
        )
        .expect("generic folder override chapters capture");
        assert_eq!(spec.capture.to_token(), "folder:chapters");
        assert!(*spec.allow_empty.value(), "a folder capture tolerates nothing being captured");
    }

    /// An explicit folder override on a folder-shaped links kind keeps the
    /// folder capture.
    #[test]
    fn generic_explicit_folder_override_on_links_kind() {
        let context = AutoSaveContext::new(std::collections::BTreeSet::new(), None);
        let spec = variant_to_output_capture_spec(
            "links",
            "links",
            &OutputVariantValue::Generic(crate::config::GenericOutputVariantConfig {
                kind: "links".to_string(),
                capture_kind: mediapm_utils::Value::Raw::Stated(OutputCaptureKind::Folder),
                ..crate::config::GenericOutputVariantConfig::default()
            }),
            0,
            &context,
            false,
        )
        .expect("generic folder override links capture");
        assert_eq!(spec.capture.to_token(), "folder:links");
        assert!(*spec.allow_empty.value(), "a folder capture tolerates nothing being captured");
    }

    /// One index resolves to every id a fan-out wrote for it.
    ///
    /// A media-tagger step emits a metadata and a writer call under one index,
    /// rsgain emits four. Resolving a single id would leave the other calls
    /// cached and re-tag half a library, so the set shape is the contract, not an
    /// implementation detail.
    #[test]
    fn step_ids_for_index_collects_every_id_a_fan_out_wrote() {
        let ids = [
            "1.1/media-tagger/media/metadata".to_string(),
            "1.2/media-tagger/media/apply".to_string(),
            "2.1/import/media/ingest".to_string(),
            "11.1/import/media/ingest".to_string(),
        ];

        assert_eq!(
            step_ids_for_index(ids.iter().cloned(), 0),
            vec![
                "1.1/media-tagger/media/metadata".to_string(),
                "1.2/media-tagger/media/apply".to_string(),
            ],
            "both calls of the step are selected, and nothing from another index",
        );
        assert_eq!(
            step_ids_for_index(ids.iter().cloned(), 1),
            vec!["2.1/import/media/ingest".to_string()],
            "index 1 must not pick up index 10",
        );
        assert!(
            step_ids_for_index(ids.iter().cloned(), 2).is_empty(),
            "an index the workflow does not have resolves to nothing",
        );
    }

    /// Allocated ids are multi-segment, ordered, and safe path segments.
    #[test]
    fn allocated_step_ids_are_safe_multi_segment_paths() {
        let mut ids = StepIdAllocator::new(4, MediaStepTool::YtDlp);
        let first = ids.allocate(&["../video_untagged/.."], "side-car").expect("allocate first");
        let second = ids.allocate(&["video"], "download").expect("allocate second");

        assert_eq!(first, "5.1/yt-dlp/video_untagged/side-car");
        assert_eq!(second, "5.2/yt-dlp/video/download");
        for id in [&first, &second] {
            assert!(!id.contains('\\'), "'{id}' must not carry a Windows separator");
            assert!(!id.split('/').any(|part| part == ".."), "'{id}' must not traverse");
            assert_eq!(id.matches('.').count(), 1, "'{id}' must have exactly two numeric levels");
        }
    }

    /// Several variants become one sorted, deduplicated `+` segment.
    #[test]
    fn allocated_step_ids_sort_and_deduplicate_variants() {
        let mut ids = StepIdAllocator::new(0, MediaStepTool::Ffmpeg);
        let id = ids
            .allocate(&["video_untagged", "audio", "video_untagged"], "transcode")
            .expect("allocate multi-variant id");
        assert_eq!(id, "1.1/ffmpeg/audio+video_untagged/transcode");
    }

    /// A configured `+` is sanitized away, so it never reads as the separator.
    #[test]
    fn allocated_step_ids_keep_the_plus_separator_unambiguous() {
        let mut ids = StepIdAllocator::new(0, MediaStepTool::Ffmpeg);
        let id = ids.allocate(&["a+b", "c"], "transcode").expect("allocate sanitized id");
        assert_eq!(id, "1.1/ffmpeg/a-b+c/transcode");
    }

    /// An allocator refuses an empty variant list, a malformed description, and
    /// a duplicate suffix.
    #[test]
    fn allocated_step_ids_reject_incomplete_or_duplicate_suffixes() {
        let mut ids = StepIdAllocator::new(0, MediaStepTool::Ffmpeg);
        assert!(ids.allocate(&[], "transcode").is_err(), "no output variant");
        assert!(ids.allocate(&["media"], "").is_err(), "empty description");
        assert!(ids.allocate(&["media"], "  ").is_err(), "whitespace description");
        assert!(ids.allocate(&["media"], "Too Loud").is_err(), "uppercase and space");
        assert!(ids.allocate(&["media"], "a-b-c-d").is_err(), "four words");
        ids.allocate(&["media"], "transcode").expect("first allocation");
        assert!(
            ids.allocate(&["media"], "transcode").is_err(),
            "the same tool, variants, and description would duplicate the suffix"
        );
    }

    /// rsgain allocates its four legs in chain order with the ruled
    /// descriptions.
    #[cfg(feature = "media-tag-edit")]
    #[test]
    fn rsgain_helper_names_every_leg() {
        let mut ids = StepIdAllocator::new(2, MediaStepTool::Rsgain);
        let legs =
            rsgain::allocate_rsgain_step_ids(&mut ids, "audio").expect("allocate rsgain legs");
        assert_eq!(legs.extract, "3.1/rsgain/audio/extract");
        assert_eq!(legs.rsgain, "3.2/rsgain/audio/loudness");
        assert_eq!(legs.export_metadata, "3.3/rsgain/audio/export-metadata");
        assert_eq!(legs.apply, "3.4/rsgain/audio/apply");
    }

    /// media-tagger allocates its metadata and writer calls in order.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_helper_names_both_calls() {
        let mut ids = StepIdAllocator::new(0, MediaStepTool::MediaTagger);
        let calls = media_tagger::allocate_media_tagger_step_ids(&mut ids, "video")
            .expect("allocate tagger ids");
        assert_eq!(calls.metadata, "1.1/media-tagger/video/metadata");
        assert_eq!(calls.apply, "1.2/media-tagger/video/apply");
    }

    /// The index is the whole token, not a prefix of it.
    ///
    /// A substring match would resolve index 1 to the steps of index 10 and
    /// invalidate work the operator did not name.
    #[test]
    fn step_index_of_does_not_confuse_indexes_with_the_same_prefix() {
        assert_eq!(step_index_of("11.1/ffmpeg/media/transcode"), Some(10));
        assert_ne!(step_index_of("11.1/ffmpeg/media/transcode"), Some(1));
        assert_eq!(step_index_of("1.1/ffmpeg/media/transcode"), Some(0));
        assert_eq!(
            step_index_of("1.10/ffmpeg/media/transcode"),
            Some(0),
            "a two-digit conductor step still belongs to media step 1"
        );
    }

    /// Ids this module did not build belong to nobody.
    #[test]
    fn step_index_of_rejects_foreign_ids() {
        assert_eq!(step_index_of("import-step-0"), None);
        assert_eq!(step_index_of("step-"), None);
        assert_eq!(step_index_of("step-abc-ffmpeg"), None);
        assert_eq!(step_index_of("1.2.3/ffmpeg/media/transcode"), None);
        assert_eq!(step_index_of("0.1/ffmpeg/media/transcode"), None);
        assert_eq!(step_index_of("1.0/ffmpeg/media/transcode"), None);
        assert_eq!(step_index_of(""), None);
        assert_eq!(step_index_of("1.1-ffmpeg-media"), None, "the superseded hyphen layout");
        assert_eq!(step_index_of("1.1/ffmpeg/media"), None, "a legacy three-segment id");
        assert_eq!(step_index_of("1.1/ffmpeg"), None, "a missing variants segment");
        assert_eq!(step_index_of("1.1//media/transcode"), None, "an empty tool");
        assert_eq!(step_index_of("1.1/ffmpeg//transcode"), None, "an empty variants segment");
        assert_eq!(step_index_of("1.1/ffmpeg/media/"), None, "an empty description");
        assert_eq!(
            step_index_of("1.1/ffmpeg/video.extra/transcode"),
            None,
            "a dot after the numeric prefix"
        );
        assert_eq!(
            step_index_of("01.1/ffmpeg/media/transcode"),
            None,
            "a leading zero in the media step"
        );
        assert_eq!(
            step_index_of("1.01/ffmpeg/media/transcode"),
            None,
            "a leading zero in the conductor step"
        );
        assert_eq!(
            step_index_of("1.1/ffmpeg/media/apply/extra"),
            None,
            "more segments than the allocator writes"
        );
        assert_eq!(
            step_index_of("1.1/ffmpeg/media+archive/download"),
            Some(0),
            "`+` and `-` are valid inside the tail"
        );
    }
    use serde_json::{Value, json};

    const ZERO_HASH: &str =
        "blake3:0000000000000000000000000000000000000000000000000000000000000000";
    const ONE_HASH: &str =
        "blake3:1111111111111111111111111111111111111111111111111111111111111111";
    const AAA_HASH: &str =
        "blake3:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn generic_output_variant(kind: &str) -> Value {
        json!({ "kind": kind, "save": true })
    }

    fn ffmpeg_output_variant(idx: u32) -> Value {
        json!({ "kind": "output_content", "save": true, "idx": idx })
    }

    fn yt_dlp_output_variant(kind: &str) -> Value {
        json!({ "kind": kind, "save": true })
    }

    fn media_step(
        tool: MediaStepTool,
        input_variants: Vec<&str>,
        output_variants: Vec<(&str, Value)>,
        options: Vec<(&str, &str)>,
    ) -> MediaStep {
        MediaStep {
            tool,
            input_variants: mediapm_utils::Value::Raw::Stated(
                input_variants.into_iter().map(str::to_string).collect(),
            ),
            output_variants: mediapm_utils::Value::Raw::Stated(
                output_variants
                    .into_iter()
                    .map(|(key, value)| {
                        (
                            key.to_string(),
                            serde_json::from_value::<OutputVariantValue>(value)
                                .expect("decode output variant"),
                        )
                    })
                    .collect(),
            ),
            options: mediapm_utils::Value::Raw::Stated(
                options
                    .into_iter()
                    .map(|(key, value)| {
                        (key.to_string(), TransformInputValue::String(value.to_string()))
                    })
                    .collect(),
            ),
        }
    }

    fn media_source(
        description: &str,
        variant_hashes: Vec<(&str, &str)>,
        steps: Vec<MediaStep>,
    ) -> MediaSourceSpec {
        MediaSourceSpec {
            description: mediapm_utils::Value::Raw::Stated(description.to_string()),
            variant_hashes: mediapm_utils::Value::Raw::Stated(
                variant_hashes
                    .into_iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect(),
            ),
            steps: mediapm_utils::Value::Raw::Stated(steps),
            ..MediaSourceSpec::default()
        }
    }

    fn media_document(media_id: &str, source: MediaSourceSpec) -> MediaPmDocument {
        MediaPmDocument {
            media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                media_id.to_string(),
                source,
            )])),
            ..MediaPmDocument::default()
        }
    }

    fn tools_document(names: &[&str]) -> NickelDocument {
        use mediapm_conductor::{ToolKindSpec, ToolSpec};

        use super::definition::ToolDefinition;
        let slot_limits = FfmpegSlotLimits::default();
        let empty_map = std::collections::BTreeMap::new();
        NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(
                names
                    .iter()
                    .map(|&name| {
                        let definition = match name {
                            "ffmpeg" => ffmpeg::build_ffmpeg_spec(
                                empty_map.clone(),
                                &empty_map,
                                slot_limits,
                            ),
                            "yt-dlp" => yt_dlp::build_yt_dlp_spec(empty_map.clone(), &empty_map),
                            "rsgain" => rsgain::build_rsgain_spec(empty_map.clone(), &empty_map),
                            "sd" => sd::build_sd_spec(empty_map.clone(), &empty_map),
                            #[cfg(feature = "media-tagger")]
                            "media-tagger" => {
                                media_tagger::build_media_tagger_spec(empty_map.clone(), &empty_map)
                            }
                            #[cfg(feature = "media-tag-edit")]
                            "media-tag-edit" => media_tag_edit::build_media_tag_edit_spec(
                                empty_map.clone(),
                                &empty_map,
                            ),
                            "import" => ToolDefinition::new(ToolSpec {
                                version: mediapm_utils::Value::Resolved::Default(None),
                                name: "import".to_string(),
                                kind: ToolKindSpec::Builtin { builtin_id: "import".to_string() },
                                ..ToolSpec::default()
                            }),
                            other => ToolDefinition::new(ToolSpec {
                                version: mediapm_utils::Value::Resolved::Default(None),
                                name: other.to_string(),
                                kind: ToolKindSpec::default(),
                                ..ToolSpec::default()
                            }),
                        };
                        (name.to_string(), definition.into_spec())
                    })
                    .collect(),
            ),
            ..NickelDocument::default()
        }
    }

    fn import_document() -> NickelDocument {
        NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                "import@v1".to_string(),
                ToolSpec {
                    version: mediapm_utils::Value::Resolved::Default(None),
                    name: "import".to_string(),
                    kind: ToolKindSpec::Builtin { builtin_id: "import@v1".to_string() },
                    ..ToolSpec::default()
                },
            )])),
            ..NickelDocument::default()
        }
    }

    fn build_plan(
        document: &MediaPmDocument,
        generated_doc: &NickelDocument,
    ) -> Result<MediaWorkflowPlan, MediaPmError> {
        build_media_workflow_plan_with_limits(
            document,
            generated_doc,
            &crate::conductor_bridge::sync::ToolDeployments::empty(),
            resolve_ffmpeg_slot_limits(document),
            Path::new(""),
            &StepPinning::default(),
        )
    }

    #[test]
    fn plan_builds_exactly_one_workflow_per_media() {
        let document = MediaPmDocument {
            media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
                ("media-a".to_string(), media_source("", vec![("default", ZERO_HASH)], vec![])),
                (
                    "media-b".to_string(),
                    media_source("custom media description", vec![("default", ONE_HASH)], vec![]),
                ),
            ])),
            ..MediaPmDocument::default()
        };
        let generated_doc = NickelDocument::default();
        let plan = build_plan(&document, &generated_doc).expect("plan");

        assert_eq!(plan.workflows.len(), 2);
        let workflow_a =
            plan.workflows.get(&managed_workflow_name("media-a")).expect("media-a workflow");
        assert_eq!(workflow_a.name, managed_workflow_name("media-a"));
        assert_eq!(workflow_a.description, mediapm_utils::Value::Resolved::Explicit(None));
        let workflow_b =
            plan.workflows.get(&managed_workflow_name("media-b")).expect("media-b workflow");
        assert_eq!(workflow_b.name, managed_workflow_name("media-b"));
        assert_eq!(workflow_b.description.value().as_deref(), Some("custom media description"));
        // The old `workflow_id` field is gone, so no `custom.workflow.media-b` key exists.
        assert!(!plan.workflows.contains_key("custom.workflow.media-b"));

        assert_eq!(plan.external_data.len(), 2);
        for reference in plan.external_data.values() {
            assert!(reference.description.value().is_none());
            assert_eq!(
                reference.save_mode,
                mediapm_utils::Value::Resolved::Explicit(OutputSaveMode::Saved)
            );
        }
        assert!(plan.external_data.keys().all(|hash| hash.to_string().starts_with("blake3:")));
    }

    #[test]
    fn variant_flow_creates_explicit_step_dependencies() {
        let document = media_document(
            "remote-a",
            media_source(
                "",
                vec![],
                vec![
                    media_step(
                        MediaStepTool::YtDlp,
                        vec![],
                        vec![("default", yt_dlp_output_variant("primary"))],
                        vec![("uri", "https://example.com/video")],
                    ),
                    media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["default"],
                        vec![("aac", ffmpeg_output_variant(0))],
                        vec![],
                    ),
                    media_step(
                        MediaStepTool::Rsgain,
                        vec!["aac"],
                        vec![("aac", generic_output_variant("output_content"))],
                        vec![],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp", "ffmpeg", "rsgain", "media-tag-edit"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("remote-a")];

        assert_eq!(workflow.steps.value().len(), 6);
        assert_step_id_shape(workflow.steps.value().as_slice());
        let download = &workflow.steps.value()[0];
        let ffmpeg_step = &workflow.steps.value()[1];
        let rsgain_export = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id.ends_with("/export-metadata"))
            .expect("rsgain metadata export step");
        let rsgain_apply = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id.ends_with("/apply"))
            .expect("rsgain apply step");
        assert_eq!(download.id, "1.1/yt-dlp/default/download");
        assert_eq!(ffmpeg_step.id, "2.1/ffmpeg/aac/transcode");
        assert_eq!(
            download.depends_on.value().len(),
            0,
            "the download step is the workflow's first"
        );
        assert_eq!(ffmpeg_step.depends_on.value().as_slice(), [download.id.clone()].as_slice());
        assert_eq!(rsgain_export.tool, "media-tag-edit");
        assert_eq!(
            rsgain_export.inputs.value().get("action").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("export_ffmetadata")
        );
        assert_eq!(rsgain_apply.tool, "media-tag-edit");
        assert_eq!(
            rsgain_apply.inputs.value().get("action").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("apply_ffmetadata")
        );
        assert_eq!(
            rsgain_apply.depends_on.value().iter().filter(|dep| **dep == rsgain_export.id).count(),
            1,
            "apply step should depend on the metadata export step: {:?}",
            rsgain_apply.depends_on
        );
        assert_eq!(
            rsgain_apply.inputs.value().get("ffmetadata_content"),
            Some(&mediapm_conductor::InputBinding::String(format!(
                "${{step_output[\"{}\"][\"content\"]}}",
                rsgain_export.id
            ))),
            "apply reads the exported metadata directly, with no rewrite step in between"
        );
        assert_eq!(
            ffmpeg_step.inputs.value().get("output_path_0").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("output-0.mkv"),
            "ffmpeg step must bind sandbox output path for slot 0"
        );
    }

    #[test]
    fn rsgain_chain_does_not_map_metadata_through_tag_carrying_inputs() {
        let document = media_document(
            "rg-a",
            media_source(
                "",
                vec![("default", AAA_HASH)],
                vec![media_step(
                    MediaStepTool::Rsgain,
                    vec!["default"],
                    vec![("normalized", generic_output_variant("output_content"))],
                    vec![],
                )],
            ),
        );
        let generated_doc = tools_document(&["ffmpeg", "rsgain", "media-tag-edit"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("rg-a")];

        assert_eq!(workflow.steps.value().len(), 4);
        assert!(workflow.steps.value().iter().any(|step| step.id.ends_with("/export-metadata")));
        assert!(
            workflow.steps.value().iter().any(|step| step.id.ends_with("/rsgain/normalized/apply"))
        );

        for step in workflow.steps.value() {
            if let Some(value) = step.inputs.value().get("map_metadata") {
                assert_eq!(
                    value,
                    &mediapm_conductor::InputBinding::from("-1"),
                    "step '{}' sets map_metadata={value:?}; only the pre-tag extract strip (-1) is allowed in the rsgain chain",
                    step.id
                );
            }
            let trailing: Vec<String> = match step.inputs.value().get("trailing_args") {
                Some(mediapm_conductor::InputBinding::String(s)) => {
                    serde_json::from_str(s).unwrap_or_default()
                }
                Some(mediapm_conductor::InputBinding::Vec(v)) => v.clone(),
                None => Vec::new(),
            };
            let mut iter = trailing.iter();
            while let Some(token) = iter.next() {
                if token == "-map_metadata" {
                    let value = iter.next().map_or("", String::as_str);
                    assert_eq!(
                        value, "-1",
                        "step '{}' passes -map_metadata {value:?}; tag-carrying metadata mapping is forbidden in the rsgain chain",
                        step.id
                    );
                }
                assert!(
                    !token.starts_with("-map_metadata:"),
                    "step '{}' passes {token:?}; tag-carrying metadata mapping is forbidden in the rsgain chain",
                    step.id
                );
            }
        }
    }

    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_step_expands_to_metadata_and_media_tag_edit_steps() {
        let document = media_document(
            "tag-a",
            media_source(
                "",
                vec![("default", AAA_HASH)],
                vec![media_step(
                    MediaStepTool::MediaTagger,
                    vec!["default"],
                    vec![("tagged", generic_output_variant("output_content"))],
                    vec![],
                )],
            ),
        );
        let generated_doc = tools_document(&[
            "ffmpeg",
            "media-tagger",
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("tag-a")];

        assert_eq!(workflow.steps.value().len(), 2, "metadata plus one writer, no remux");
        assert_step_id_shape(workflow.steps.value().as_slice());
        let metadata = &workflow.steps.value()[0];
        let writer = &workflow.steps.value()[1];
        assert_eq!(metadata.id, "1.1/media-tagger/tagged/metadata");
        assert_eq!(metadata.tool, "media-tagger");
        assert_eq!(writer.id, "1.2/media-tagger/tagged/apply");
        assert_eq!(writer.tool, crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID);

        let metadata_output =
            metadata.outputs.value().get("content").expect("metadata content output");
        assert_eq!(*metadata_output.save.value(), SaveMode::Full);
        assert_eq!(metadata_output.capture.to_token(), "file:metadata/output.ffmeta");

        assert_eq!(writer.depends_on.value().clone(), vec![metadata.id.clone()]);
        let expected_ffmetadata = format!("${{step_output[\"{}\"][\"content\"]}}", metadata.id);
        assert_eq!(
            writer.inputs.value().get("ffmetadata_content"),
            Some(&mediapm_conductor::InputBinding::from(expected_ffmetadata.as_str()))
        );
        assert!(!writer.inputs.value().contains_key("tag_payload_content"));
        assert_eq!(
            writer.inputs.value().get("input_content"),
            Some(&mediapm_conductor::InputBinding::from(
                format!("${{external_data.{AAA_HASH}}}").as_str()
            )),
            "the writer applies metadata to the original source media, not a remux"
        );
        assert!(writer.inputs.value().contains_key("cover_art_content"));
        let writer_output = writer.outputs.value().get("content").expect("writer content output");
        assert_eq!(*writer_output.save.value(), SaveMode::True);
        assert_eq!(
            writer_output.capture.to_token(),
            "file:output/tagged",
            "the writer keeps the source container by writing the source-extension output file"
        );
    }

    /// The variant binding must name a step-output pair synthesis declared.
    ///
    /// The materializer looks the binding up in the generated workflow, so a
    /// binding that points at another step's output (or at a name the step does
    /// not capture) fails every materialization of the variant.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_variant_binding_names_the_synthesized_writer_output() {
        let document = media_document(
            "tag-a",
            media_source(
                "",
                vec![("default", AAA_HASH)],
                vec![media_step(
                    MediaStepTool::MediaTagger,
                    vec!["default"],
                    vec![("tagged", generic_output_variant("output_content"))],
                    vec![],
                )],
            ),
        );
        let generated_doc = tools_document(&[
            "ffmpeg",
            "media-tagger",
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("tag-a")];
        let source = document.media_map().get("tag-a").expect("source");

        let binding =
            super::variant_binding::resolve_media_variant_output_binding(source, "tagged")
                .expect("binding resolves")
                .expect("tagged has a producer");

        assert_eq!(binding.step_id, "1.2/media-tagger/tagged/apply");
        assert_eq!(binding.output_name, "content");
        let producer = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id == binding.step_id)
            .unwrap_or_else(|| {
                panic!(
                    "binding names step '{}' but synthesis emitted {:?}",
                    binding.step_id,
                    workflow.steps.value().iter().map(|step| step.id.as_str()).collect::<Vec<_>>()
                )
            });
        assert!(
            producer.outputs.value().contains_key(&binding.output_name),
            "binding names output '{}' but step '{}' captures {:?}",
            binding.output_name,
            producer.id,
            producer.outputs.value().keys().collect::<Vec<_>>()
        );
    }

    /// The metadata step probes with ffmpeg, so the dependency must be active
    /// even though the chain synthesizes no ffmpeg step.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_requires_the_ffmpeg_dependency() {
        let document = media_document(
            "tag-a",
            media_source(
                "",
                vec![("default", AAA_HASH)],
                vec![media_step(
                    MediaStepTool::MediaTagger,
                    vec!["default"],
                    vec![("tagged", generic_output_variant("output_content"))],
                    vec![],
                )],
            ),
        );
        let generated_doc = tools_document(&[
            "media-tagger",
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ]);
        let error = build_plan(&document, &generated_doc)
            .expect_err("a tagger step without ffmpeg must not plan")
            .to_string();
        assert!(
            error.contains("ffmpeg") && error.contains("not active"),
            "error must name the inactive ffmpeg dependency: {error}"
        );
    }

    /// Options that would need a remux are refused at plan build.
    ///
    /// The tagger chain is metadata + writer on the untouched source, so an
    /// option only a remux could honor must fail loudly instead of being
    /// silently ignored.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_rejects_options_the_writer_cannot_honor() {
        for (option, value, expected) in [
            ("output_container", "mp4", "output_container"),
            ("preserve_existing_images", "false", "preserve_existing_images"),
            ("delete_stream_tags", "all", "delete_stream_tags"),
        ] {
            let document = media_document(
                "tag-a",
                media_source(
                    "",
                    vec![("default", AAA_HASH)],
                    vec![media_step(
                        MediaStepTool::MediaTagger,
                        vec!["default"],
                        vec![("tagged", generic_output_variant("output_content"))],
                        vec![(option, value)],
                    )],
                ),
            );
            let generated_doc = tools_document(&[
                "media-tagger",
                crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
            ]);
            let error = build_plan(&document, &generated_doc)
                .expect_err("the option must be refused")
                .to_string();
            assert!(
                error.contains(expected) && error.contains("tag-a"),
                "error for {option}={value} must name the option and media: {error}"
            );
        }
    }

    /// Named Matroska stream-tag deletion stays supported and reaches the writer.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_forwards_named_matroska_stream_deletion_to_the_writer() {
        let document = media_document(
            "tag-a",
            media_source(
                "",
                vec![("default", AAA_HASH)],
                vec![
                    media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["default"],
                        vec![(
                            "audio",
                            json!({ "kind": "primary", "save": true, "extension": "mkv" }),
                        )],
                        vec![],
                    ),
                    media_step(
                        MediaStepTool::MediaTagger,
                        vec!["audio"],
                        vec![("tagged", generic_output_variant("output_content"))],
                        vec![("delete_stream_tags", "TITLE"), ("preserve_existing_images", "true")],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&[
            "ffmpeg",
            "media-tagger",
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ]);
        let plan = build_plan(&document, &generated_doc).expect("named stream deletion plans");
        let workflow = &plan.workflows[&managed_workflow_name("tag-a")];
        let writer = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id.ends_with("/media-tagger/tagged/apply"))
            .expect("writer step");
        assert_eq!(
            writer.inputs.value().get("delete_stream_tags"),
            Some(&mediapm_conductor::InputBinding::from("TITLE"))
        );
    }

    /// Stream-tag deletion on a non-Matroska source is refused at plan build.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_rejects_stream_deletion_for_a_non_matroska_input() {
        let document = media_document(
            "tag-a",
            media_source(
                "",
                vec![("default", AAA_HASH)],
                vec![
                    media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["default"],
                        vec![(
                            "audio",
                            json!({ "kind": "primary", "save": true, "extension": "mp3" }),
                        )],
                        vec![],
                    ),
                    media_step(
                        MediaStepTool::MediaTagger,
                        vec!["audio"],
                        vec![("tagged", generic_output_variant("output_content"))],
                        vec![("delete_stream_tags", "TITLE")],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&[
            "ffmpeg",
            "media-tagger",
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ]);
        let error = build_plan(&document, &generated_doc)
            .expect_err("non-Matroska stream deletion must fail")
            .to_string();
        assert!(
            error.contains("delete_stream_tags") && error.contains("Matroska"),
            "error must explain the Matroska restriction: {error}"
        );
    }

    #[test]
    fn import_step_synthesizes_builtin_import_binding() {
        let document = media_document(
            "local-a",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::Import,
                    vec![],
                    vec![("source", generic_output_variant("output_content"))],
                    vec![("kind", "cas_hash"), ("hash", AAA_HASH)],
                )],
            ),
        );
        let generated_doc = import_document();
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("local-a")];

        assert_eq!(workflow.steps.value().len(), 1);
        assert_step_id_shape(workflow.steps.value().as_slice());
        let step = &workflow.steps.value()[0];
        assert_eq!(step.id, "1.1/import/source/ingest");
        assert_eq!(step.tool, "import@v1");
        assert_eq!(
            step.inputs.value().get("hash").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some(AAA_HASH)
        );
        assert_eq!(
            step.inputs.value().get("kind").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("cas_hash")
        );
        assert_eq!(step.depends_on.value().len(), 0, "the import step has no dependency");
        assert_eq!(
            step.outputs.value().get("source").map(|output| *output.save.value()),
            Some(SaveMode::True)
        );
        assert_eq!(
            step.outputs.value().get("source").map(|output| output.capture.to_token()),
            Some("stdout".to_string())
        );
    }

    #[test]
    fn step_output_variant_policy_maps_to_workflow_output_policy() {
        let document = media_document(
            "policy-a",
            media_source(
                "",
                vec![("source", AAA_HASH)],
                vec![media_step(
                    MediaStepTool::Ffmpeg,
                    vec!["source"],
                    vec![(
                        "normalized",
                        json!({ "kind": "output_content", "save": false, "idx": 0 }),
                    )],
                    vec![],
                )],
            ),
        );
        let generated_doc = tools_document(&["ffmpeg"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let step = &plan.workflows[&managed_workflow_name("policy-a")].steps.value()[0];

        assert_eq!(
            step.outputs.value().get("primary").map(|output| *output.save.value()),
            Some(SaveMode::False)
        );
    }

    /// A variant the source declares is bound by the hash the document roots.
    ///
    /// A `variant_hashes` entry says the bytes are already in the store, so a
    /// step consuming that variant binds `${external_data.<hash>}` rather than a
    /// step output — and the same hash has to be declared in `external_data`,
    /// because the conductor's collection pass reclaims every object nothing
    /// names. The binding and the declaration are asserted together: a binding
    /// without the declaration loses the bytes on the first sweep, and a
    /// declaration without the binding reads bytes nothing consumes.
    #[test]
    fn a_declared_variant_reaches_a_step_as_its_stored_hash() {
        let document = media_document(
            "staged-a",
            media_source(
                "",
                vec![("media", AAA_HASH)],
                vec![media_step(
                    MediaStepTool::Ffmpeg,
                    vec!["media"],
                    vec![("normalized", ffmpeg_output_variant(0))],
                    vec![],
                )],
            ),
        );
        let generated_doc = tools_document(&["ffmpeg"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let step = &plan.workflows[&managed_workflow_name("staged-a")].steps.value()[0];

        assert_eq!(
            step.inputs.value().get(&ffmpeg::ffmpeg_input_content_name(0)).and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some(format!("${{external_data.{AAA_HASH}}}").as_str()),
            "the step binds the stored hash rather than a step output",
        );
        assert!(
            plan.external_data.contains_key(&AAA_HASH.parse().expect("fixture hash parses")),
            "the hash the binding names is declared, or collection reclaims it",
        );
        assert!(
            step.depends_on.value().is_empty(),
            "stored bytes have no producing step to wait for"
        );
    }

    #[test]
    fn yt_dlp_artifact_variant_maps_output_policy_to_artifact_capture() {
        let document = media_document(
            "policy-ytdlp",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::YtDlp,
                    vec![],
                    vec![("subtitles", json!({ "kind": "subtitles", "save": true }))],
                    vec![("uri", "https://example.com/video")],
                )],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let step = &plan.workflows[&managed_workflow_name("policy-ytdlp")].steps.value()[0];

        assert_eq!(
            step.outputs
                .value()
                .get("yt_dlp_subtitle_artifacts")
                .map(|output| *output.save.value()),
            Some(SaveMode::True)
        );
        assert!(!step.outputs.value().contains_key("primary"));
    }

    #[test]
    fn yt_dlp_sidecar_variant_without_policy_still_emits_artifact_output_key() {
        let document = media_document(
            "policy-ytdlp-2",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::YtDlp,
                    vec![],
                    vec![("thumbnail", yt_dlp_output_variant("thumbnails"))],
                    vec![("uri", "https://example.com/video")],
                )],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let step = &plan.workflows[&managed_workflow_name("policy-ytdlp-2")].steps.value()[0];

        assert!(step.outputs.value().contains_key("yt_dlp_thumbnail_artifacts"));
        assert!(!step.outputs.value().contains_key("primary"));
    }

    #[test]
    fn step_option_bindings_keep_scalar_values() {
        let step = media_step(
            MediaStepTool::YtDlp,
            vec![],
            vec![],
            vec![("merge_output_format", "mkv"), ("no_playlist", "true")],
        );
        let bindings = step_option_input_bindings(&step).into_iter().collect::<BTreeMap<_, _>>();

        assert_eq!(
            bindings.get("merge_output_format"),
            Some(&mediapm_conductor::InputBinding::String("mkv".to_string()))
        );
        assert_eq!(
            bindings.get("no_playlist"),
            Some(&mediapm_conductor::InputBinding::String("true".to_string()))
        );
    }

    #[test]
    fn step_option_bindings_split_argument_lists() {
        let step = media_step(
            MediaStepTool::YtDlp,
            vec![],
            vec![],
            vec![("leading_args", "--no-config --verbose"), ("trailing_args", "--limit-rate 1M")],
        );
        let bindings = step_option_input_bindings(&step).into_iter().collect::<BTreeMap<_, _>>();

        assert_eq!(
            bindings.get("leading_args"),
            Some(&mediapm_conductor::InputBinding::Vec(vec![
                "--no-config".to_string(),
                "--verbose".to_string()
            ]))
        );
        assert_eq!(
            bindings.get("trailing_args"),
            Some(&mediapm_conductor::InputBinding::Vec(vec![
                "--limit-rate".to_string(),
                "1M".to_string()
            ]))
        );
    }

    #[test]
    fn step_option_bindings_parse_json_argument_arrays() {
        let step = media_step(
            MediaStepTool::YtDlp,
            vec![],
            vec![],
            vec![("trailing_args", r#"["--title","My Song"]"#)],
        );
        let bindings = step_option_input_bindings(&step).into_iter().collect::<BTreeMap<_, _>>();

        assert_eq!(
            bindings.get("trailing_args"),
            Some(&mediapm_conductor::InputBinding::Vec(vec![
                "--title".to_string(),
                "My Song".to_string()
            ]))
        );
    }

    #[test]
    fn step_option_bindings_fall_back_on_malformed_json_arguments() {
        let step = media_step(
            MediaStepTool::YtDlp,
            vec![],
            vec![],
            vec![("leading_args", r#"["--flag", "unterminated"#)],
        );
        let bindings = step_option_input_bindings(&step).into_iter().collect::<BTreeMap<_, _>>();

        assert_eq!(
            bindings.get("leading_args"),
            Some(&mediapm_conductor::InputBinding::Vec(vec![
                "[\"--flag\",".to_string(),
                "\"unterminated".to_string()
            ]))
        );
    }

    #[test]
    fn step_option_bindings_skip_yt_dlp_uri_option() {
        let step = media_step(
            MediaStepTool::YtDlp,
            vec![],
            vec![],
            vec![("uri", "https://example.com/video")],
        );
        let bindings = step_option_input_bindings(&step).into_iter().collect::<BTreeMap<_, _>>();

        assert!(!bindings.contains_key("uri"));
    }

    #[test]
    fn variant_binding_resolves_non_latest_variant_name_when_still_unique() {
        let document = media_document(
            "remote-b",
            media_source(
                "",
                vec![],
                vec![
                    media_step(
                        MediaStepTool::YtDlp,
                        vec![],
                        vec![
                            ("downloaded", yt_dlp_output_variant("primary")),
                            ("subtitles", yt_dlp_output_variant("subtitles")),
                        ],
                        vec![("uri", "https://example.com/video")],
                    ),
                    media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["downloaded"],
                        vec![("video_144p", ffmpeg_output_variant(0))],
                        vec![],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp", "ffmpeg"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("remote-b")];

        assert_eq!(workflow.steps.value()[0].id, "1.1/yt-dlp/downloaded/download");
        assert!(workflow.steps.value()[0].outputs.value().contains_key("primary"));
        assert_eq!(workflow.steps.value()[1].id, "1.2/yt-dlp/subtitles/sidecars");
        assert!(
            workflow.steps.value()[1].outputs.value().contains_key("yt_dlp_subtitle_artifacts")
        );
        assert_eq!(workflow.steps.value()[2].id, "2.1/ffmpeg/video_144p/transcode");
        assert_eq!(
            workflow.steps.value()[2].inputs.value().get("input_content_0").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("${step_output[\"1.1/yt-dlp/downloaded/download\"][\"primary\"]}")
        );
    }

    #[test]
    fn variant_binding_uses_last_producer_for_duplicate_output_variant() {
        let document = media_document(
            "normalized-a",
            media_source(
                "",
                vec![],
                vec![
                    media_step(
                        MediaStepTool::YtDlp,
                        vec![],
                        vec![("downloaded", yt_dlp_output_variant("primary"))],
                        vec![("uri", "https://example.com/video")],
                    ),
                    media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["downloaded"],
                        vec![("normalized", ffmpeg_output_variant(0))],
                        vec![],
                    ),
                    media_step(
                        MediaStepTool::Rsgain,
                        vec!["normalized"],
                        vec![("normalized", generic_output_variant("output_content"))],
                        vec![],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp", "ffmpeg", "rsgain", "media-tag-edit"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("normalized-a")];

        let apply_step_id = "3.4/rsgain/normalized/apply";
        let apply_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id == apply_step_id)
            .expect("rsgain apply step");
        assert!(apply_step.outputs.value().contains_key("content"));
    }

    #[test]
    fn variant_binding_supports_custom_ffmpeg_output_limit() {
        let document = media_document(
            "limit-a",
            media_source(
                "",
                vec![("default", AAA_HASH)],
                vec![media_step(
                    MediaStepTool::Ffmpeg,
                    vec!["default"],
                    vec![("hi", ffmpeg_output_variant(70))],
                    vec![],
                )],
            ),
        );
        let generated_doc = tools_document(&["ffmpeg"]);

        let error = build_media_workflow_plan_with_limits(
            &document,
            &generated_doc,
            &crate::conductor_bridge::sync::ToolDeployments::empty(),
            resolve_ffmpeg_slot_limits(&document),
            Path::new(""),
            &StepPinning::default(),
        )
        .expect_err("default slot limits reject idx 70");
        assert!(
            error.to_string().contains("tools.ffmpeg.max_output_slots"),
            "unexpected error: {error}"
        );

        let plan = build_media_workflow_plan_with_limits(
            &document,
            &generated_doc,
            &crate::conductor_bridge::sync::ToolDeployments::empty(),
            FfmpegSlotLimits { max_input_slots: 128, max_output_slots: 128 },
            Path::new(""),
            &StepPinning::default(),
        )
        .expect("custom slot limits accept idx 70");
        assert!(
            plan.workflows[&managed_workflow_name("limit-a")].steps.value()[0]
                .outputs
                .value()
                .contains_key("primary_70")
        );
    }

    #[test]
    fn yt_dlp_description_binding_uses_file_capture_without_zip_member() {
        let document = media_document(
            "desc-a",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::YtDlp,
                    vec![],
                    vec![("description", yt_dlp_output_variant("description"))],
                    vec![("uri", "https://example.com/video")],
                )],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let step = &plan.workflows[&managed_workflow_name("desc-a")].steps.value()[0];

        assert_eq!(step.id, "1.1/yt-dlp/description/sidecars");
        let output =
            step.outputs.value().get("yt_dlp_description_file").expect("description output");
        assert_eq!(
            output.capture.to_token(),
            "file_regex:^downloads/.+(?:__mediapm__)?[.]description$"
        );
        assert!(!step.outputs.value().contains_key("primary"));
    }

    #[test]
    fn yt_dlp_description_and_infojson_steps_set_complementary_flags() {
        let document = media_document(
            "sidecar-a",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::YtDlp,
                    vec![],
                    vec![
                        ("description", yt_dlp_output_variant("description")),
                        ("info_json", yt_dlp_output_variant("infojson")),
                    ],
                    vec![("uri", "https://example.com/video")],
                )],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("sidecar-a")];

        let step = workflow.steps.value().first().expect("merged sidecar step");
        assert_eq!(step.id, "1.1/yt-dlp/description+info_json/sidecars");
        assert_eq!(workflow.steps.value().len(), 1, "all sidecar variants share one step");
        assert_eq!(
            step.inputs.value().get("write_description").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("true"),
            "the description variant needs its file even though the infojson variant turns it off"
        );
        assert_eq!(
            step.inputs.value().get("write_info_json").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("true"),
            "the infojson variant needs its file even though the description variant turns it off"
        );
        assert_eq!(
            step.outputs.value().len(),
            2,
            "each variant keeps its own capture: {:?}",
            step.outputs
        );
    }

    /// Every non-primary, non-archive yt-dlp variant runs in one fastpath step.
    ///
    /// One invocation can fetch all sidecars, so per-variant steps would repeat
    /// the same extraction. The primary mapping keeps its own download step and
    /// the archive capture rides along with it; each variant still resolves its
    /// own producer binding, and two subtitle variants that share a logical
    /// output name get distinct capture keys.
    #[test]
    fn yt_dlp_sidecar_variants_share_one_skip_download_step() {
        fn string_input<'a>(
            step: &'a mediapm_conductor::WorkflowStepSpec,
            key: &str,
        ) -> Option<&'a str> {
            step.inputs.value().get(key).and_then(|value| match value {
                mediapm_conductor::InputBinding::String(text) => Some(text.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            })
        }

        let source = media_source(
            "",
            vec![],
            vec![media_step(
                MediaStepTool::YtDlp,
                vec![],
                vec![
                    ("archive", yt_dlp_output_variant("archive")),
                    ("description", yt_dlp_output_variant("description")),
                    ("info_json", yt_dlp_output_variant("infojson")),
                    ("links", yt_dlp_output_variant("links")),
                    ("subtitles", yt_dlp_output_variant("subtitles")),
                    ("subtitles_en", json!({ "kind": "subtitles", "save": true, "langs": "en" })),
                    ("thumbnails", yt_dlp_output_variant("thumbnails")),
                    ("video", yt_dlp_output_variant("primary")),
                ],
                vec![("uri", "https://example.com/video")],
            )],
        );
        let document = media_document("merged-a", source.clone());
        let generated_doc = tools_document(&["yt-dlp"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("merged-a")];

        assert_eq!(workflow.steps.value().len(), 2, "one sidecars step and one download step");
        let sidecars = &workflow.steps.value()[0];
        let video = &workflow.steps.value()[1];
        assert_eq!(
            sidecars.id,
            "1.1/yt-dlp/description+info_json+links+subtitles+subtitles_en+thumbnails/sidecars"
        );
        assert_eq!(video.id, "1.2/yt-dlp/archive+video/download");

        assert_eq!(string_input(sidecars, "skip_download"), Some("true"));
        assert_eq!(
            string_input(video, "skip_download"),
            None,
            "the primary download step must not skip its download"
        );
        assert_eq!(
            string_input(sidecars, "sub_langs"),
            Some("en"),
            "an unconstrained subtitle variant must not widen an explicit 'en' selection to 'all'"
        );
        assert_eq!(string_input(sidecars, "write_description"), Some("true"));
        assert_eq!(string_input(sidecars, "write_info_json"), Some("true"));
        assert_eq!(string_input(sidecars, "write_thumbnail"), Some("true"));
        assert_eq!(string_input(sidecars, "write_link"), Some("true"));
        assert_eq!(string_input(sidecars, "write_subs"), Some("true"));

        assert!(
            video.outputs.value().contains_key("yt_dlp_archive_file"),
            "the archive is written by the primary download: {:?}",
            video.outputs.value().keys().collect::<Vec<_>>()
        );
        assert!(
            !sidecars.outputs.value().contains_key("yt_dlp_archive_file"),
            "a standalone archive capture would run before the download and capture nothing"
        );
        assert_eq!(
            sidecars.outputs.value().len(),
            6,
            "one capture per sidecar variant, no duplicate key"
        );
        assert!(sidecars.outputs.value().contains_key("yt_dlp_subtitle_artifacts"));
        assert!(
            sidecars.outputs.value().contains_key("yt_dlp_subtitle_artifacts-subtitles-en"),
            "the second subtitle variant needs its own capture key: {:?}",
            sidecars.outputs.value().keys().collect::<Vec<_>>()
        );

        for variant in
            ["description", "info_json", "links", "subtitles", "subtitles_en", "thumbnails"]
        {
            let binding =
                super::variant_binding::resolve_media_variant_output_binding(&source, variant)
                    .expect("binding resolves")
                    .expect("variant has a producer");
            assert_eq!(
                binding.step_id, sidecars.id,
                "variant '{variant}' must bind the merged step"
            );
        }
        let archive =
            super::variant_binding::resolve_media_variant_output_binding(&source, "archive")
                .expect("binding resolves")
                .expect("archive has a producer");
        assert_eq!(archive.step_id, video.id, "the archive binds the primary step");

        assert_step_id_shape(workflow.steps.value().as_slice());
    }

    /// Asserts every step id matches the managed id grammar.
    ///
    /// Shape: `N.M/<tool>/<variants>/<description>`, where the tool is one of
    /// the media tools, the variants are `+`-joined, sorted, unique lowercase
    /// tokens, and the description is one to three lowercase hyphen-separated
    /// words. The numeric levels are canonical (no leading zero).
    fn assert_step_id_shape(steps: &[mediapm_conductor::WorkflowStepSpec]) {
        let shape = regex::Regex::new(
            r"^[1-9]\d*\.[1-9]\d*/(?:import|ffmpeg|yt-dlp|media-tagger|rsgain)/[a-z0-9_-]+(?:\+[a-z0-9_-]+)*/[a-z0-9]+(?:-[a-z0-9]+){0,2}$",
        )
        .expect("valid id regex");
        for step in steps {
            assert!(
                shape.is_match(&step.id),
                "step id '{}' must be N.M/<tool>/<variants>/<description>",
                step.id
            );
            let tail = step.id.split_once('/').expect("numeric prefix").1;
            let mut segments = tail.split('/');
            let _tool = segments.next();
            let variants = segments.next().expect("variants segment");
            let tokens: Vec<&str> = variants.split('+').collect();
            let mut sorted = tokens.clone();
            sorted.sort_unstable();
            sorted.dedup();
            assert_eq!(tokens, sorted, "step id '{}' variants must be sorted and unique", step.id);
        }
    }

    #[test]
    fn yt_dlp_thumbnail_step_disables_description_and_infojson_sidecars() {
        let document = media_document(
            "thumb-a",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::YtDlp,
                    vec![],
                    vec![("thumbnails/", yt_dlp_output_variant("thumbnails"))],
                    vec![("uri", "https://example.com/video")],
                )],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let step = &plan.workflows[&managed_workflow_name("thumb-a")].steps.value()[0];

        assert_eq!(step.id, "1.1/yt-dlp/thumbnails/sidecars");
        assert_eq!(
            step.inputs.value().get("write_thumbnail").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("true")
        );
        assert_eq!(
            step.inputs.value().get("write_description").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("false")
        );
        assert_eq!(
            step.inputs.value().get("write_info_json").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("false")
        );
    }

    /// Variant names become step-output names, so a dot is ambiguous.
    ///
    /// A reference separates the step id from the output name at its last dot,
    /// so a variant named `video.v2` would be read as step `…-video` output
    /// `v2` instead of step `…-video-v2` output `video.v2`.
    #[test]
    fn output_variant_names_must_not_contain_dots() {
        let step = media_step(
            MediaStepTool::Import,
            vec![],
            vec![("video.v2", generic_output_variant("primary"))],
            vec![("hash", ZERO_HASH)],
        );

        let error =
            resolve_step_variant_flow(&step).expect_err("a dotted variant name is ambiguous");

        assert!(error.contains("video.v2"), "{error}");
        assert!(error.contains("must not contain '.'"), "{error}");
    }

    #[test]
    fn scoped_input_variant_requires_exact_producer_without_folder_fallback() {
        let document = media_document(
            "scoped-a",
            media_source(
                "",
                vec![],
                vec![
                    media_step(
                        MediaStepTool::YtDlp,
                        vec![],
                        vec![("subtitles/", yt_dlp_output_variant("subtitles"))],
                        vec![("uri", "https://example.com/video")],
                    ),
                    media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["subtitles/en"],
                        vec![("aac", ffmpeg_output_variant(0))],
                        vec![],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp", "ffmpeg"]);
        let error = build_plan(&document, &generated_doc).expect_err("no exact producer");
        assert!(
            error.to_string().contains("references unknown input variant 'subtitles/en'"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn scoped_input_variant_prefers_exact_output_over_folder_fallback() {
        let document = media_document(
            "scoped-b",
            media_source(
                "",
                vec![],
                vec![
                    media_step(
                        MediaStepTool::YtDlp,
                        vec![],
                        vec![
                            ("subtitles/", yt_dlp_output_variant("subtitles")),
                            (
                                "subtitles/en",
                                json!({ "kind": "subtitles", "save": true, "langs": "en" }),
                            ),
                        ],
                        vec![("uri", "https://example.com/video")],
                    ),
                    media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["subtitles/en"],
                        vec![("aac", ffmpeg_output_variant(0))],
                        vec![],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp", "ffmpeg"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("scoped-b")];

        assert_eq!(workflow.steps.value()[0].id, "1.1/yt-dlp/subtitles+subtitles-en/sidecars");
        assert_eq!(workflow.steps.value()[1].id, "2.1/ffmpeg/aac/transcode");
        let expected = "${step_output[\"1.1/yt-dlp/subtitles+subtitles-en/sidecars\"][\"yt_dlp_subtitle_artifacts-subtitles-en\"]}";
        assert_eq!(
            workflow.steps.value()[1].inputs.value().get("input_content_0"),
            Some(&mediapm_conductor::InputBinding::from(expected))
        );
    }

    #[test]
    fn yt_dlp_scoped_subtitle_variant_auto_injects_write_and_langs_inputs() {
        let document = media_document(
            "scoped-sub-a",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::YtDlp,
                    vec![],
                    vec![(
                        "subtitles/en",
                        json!({ "kind": "subtitles", "save": true, "langs": "en" }),
                    )],
                    vec![("uri", "https://example.com/video")],
                )],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let step = &plan.workflows[&managed_workflow_name("scoped-sub-a")].steps.value()[0];

        assert_eq!(step.id, "1.1/yt-dlp/subtitles-en/sidecars");
        assert_eq!(
            step.inputs.value().get("write_subs").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("true")
        );
        assert_eq!(
            step.inputs.value().get("sub_langs").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("en")
        );
        assert_eq!(
            step.inputs.value().get("skip_download").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some("true")
        );
        assert!(!step.inputs.value().contains_key("output"));
        assert!(!step.outputs.value().contains_key("primary"));
    }

    #[test]
    fn yt_dlp_subtitles_en_file_capture_uses_no_synthesized_zip_member() {
        use crate::tools::workflows::variant_binding::resolve_media_variant_output_binding;

        let document = media_document(
            "scoped-sub-en-file",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::YtDlp,
                    vec![],
                    vec![(
                        "subtitles_en",
                        json!({
                            "kind": "subtitles",
                            "save": true,
                            "capture_kind": "file",
                            "langs": "en"
                        }),
                    )],
                    vec![("uri", "https://example.com/video")],
                )],
            ),
        );
        let source = document.media_map().get("scoped-sub-en-file").expect("source");
        let binding = resolve_media_variant_output_binding(source, "subtitles_en")
            .expect("resolve binding")
            .expect("binding");
        assert!(
            binding.zip_member.is_none(),
            "a file capture binds the captured file directly, so no member is synthesized: {binding:?}"
        );
    }

    #[test]
    fn yt_dlp_primary_variant_does_not_auto_inject_skip_download() {
        let document = media_document(
            "primary-a",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::YtDlp,
                    vec![],
                    vec![("video", yt_dlp_output_variant("primary"))],
                    vec![("uri", "https://example.com/video")],
                )],
            ),
        );
        let generated_doc = tools_document(&["yt-dlp"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let step = &plan.workflows[&managed_workflow_name("primary-a")].steps.value()[0];

        assert!(!step.inputs.value().contains_key("skip_download"));
    }

    #[cfg(feature = "media-tagger")]
    #[test]
    fn import_and_media_tagger_generated_doc_roundtrips() {
        let document = media_document(
            "tag-demo",
            media_source(
                "",
                vec![("default", ZERO_HASH)],
                vec![
                    media_step(
                        MediaStepTool::Import,
                        vec![],
                        vec![("default", yt_dlp_output_variant("primary"))],
                        vec![("kind", "cas_hash"), ("hash", ZERO_HASH)],
                    ),
                    media_step(
                        MediaStepTool::MediaTagger,
                        vec!["default"],
                        vec![("tagged", yt_dlp_output_variant("primary"))],
                        vec![],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&[
            "import",
            "media-tagger",
            "ffmpeg",
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow_name = managed_workflow_name("tag-demo");
        let expected_step_ids: Vec<String> = plan.workflows[&workflow_name]
            .steps
            .value()
            .iter()
            .map(|step| step.id.clone())
            .collect();
        assert!(!expected_step_ids.is_empty(), "test setup must produce synthesized steps");

        let mut doc = generated_doc;
        doc.workflows.value_mut().extend(plan.workflows.into_values());
        for (hash, entry) in plan.external_data {
            doc.external_data.value_mut().insert(hash, entry);
        }
        let bytes = mediapm_conductor::encode_document_explicit(doc)
            .expect("encode explicit generated doc");
        let decoded = mediapm_conductor::decode_document(&bytes).expect("decode roundtrip");
        let decoded_workflow = decoded
            .workflows
            .value()
            .iter()
            .find(|workflow| workflow.name == workflow_name)
            .expect("managed workflow survives roundtrip");
        let decoded_step_ids: Vec<String> =
            decoded_workflow.steps.value().iter().map(|step| step.id.clone()).collect();
        assert_eq!(decoded_step_ids, expected_step_ids);
    }

    /// An import step's payload hash is declared as external data by the plan
    /// that names it.
    ///
    /// The import step is the payload's only consumer, and the conductor's GC
    /// reclaims every CAS object that neither a recorded instance output nor an
    /// `external_data` entry names. A plan that omits the declaration therefore
    /// hands the bytes the step reads to the collector.
    #[test]
    fn import_step_payload_hash_is_declared_as_external_data() {
        let document = media_document(
            "import-rooting",
            media_source(
                "",
                vec![],
                vec![media_step(
                    MediaStepTool::Import,
                    vec![],
                    vec![("default", yt_dlp_output_variant("primary"))],
                    vec![("kind", "cas_hash"), ("hash", AAA_HASH)],
                )],
            ),
        );
        let generated_doc = tools_document(&["import"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");

        let declared = AAA_HASH.parse::<Hash>().expect("AAA_HASH parses as a CAS hash");
        let entry = plan
            .external_data
            .get(&declared)
            .expect("the import payload hash must be declared as external data");
        assert!(entry.description.value().is_none());
        assert_eq!(
            entry.save_mode,
            mediapm_utils::Value::Resolved::Explicit(OutputSaveMode::Saved)
        );

        let step = &plan.workflows[&managed_workflow_name("import-rooting")].steps.value()[0];
        assert_eq!(
            step.inputs.value().get("hash").and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            }),
            Some(AAA_HASH),
            "the declaration roots the payload; it must not change what the step is given",
        );
    }

    #[test]
    fn local_demo_tool_chain_without_media_tagger_roundtrips() {
        let document = media_document(
            "demo.local",
            media_source(
                "",
                vec![],
                vec![
                    media_step(
                        MediaStepTool::Import,
                        vec![],
                        vec![("video_untagged", yt_dlp_output_variant("primary"))],
                        vec![("kind", "cas_hash"), ("hash", ZERO_HASH)],
                    ),
                    media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["video_untagged"],
                        vec![(
                            "audio",
                            json!({ "kind": "primary", "extension": "m4a", "save": true }),
                        )],
                        vec![("vn", "true")],
                    ),
                    media_step(
                        MediaStepTool::Rsgain,
                        vec!["audio"],
                        vec![("audio", generic_output_variant("output_content"))],
                        vec![("input_extension", "m4a")],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&["import", "ffmpeg", "rsgain", "sd", "media-tag-edit"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let mut doc = generated_doc;
        doc.workflows.value_mut().extend(plan.workflows.into_values());
        for (hash, entry) in plan.external_data {
            doc.external_data.value_mut().insert(hash, entry);
        }
        let bytes = mediapm_conductor::encode_document(doc).expect("encode");
        mediapm_conductor::decode_document(&bytes).expect("decode roundtrip");
    }

    #[cfg(feature = "media-tagger")]
    #[test]
    fn local_demo_tool_chain_generated_doc_roundtrips() {
        let document = media_document(
            "demo.local",
            media_source(
                "",
                vec![],
                vec![
                    media_step(
                        MediaStepTool::Import,
                        vec![],
                        vec![("video_untagged", yt_dlp_output_variant("primary"))],
                        vec![("kind", "cas_hash"), ("hash", ZERO_HASH)],
                    ),
                    media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["video_untagged"],
                        vec![(
                            "audio",
                            json!({ "kind": "primary", "extension": "m4a", "save": true }),
                        )],
                        vec![("vn", "true")],
                    ),
                    media_step(
                        MediaStepTool::Rsgain,
                        vec!["audio"],
                        vec![("audio", generic_output_variant("output_content"))],
                        vec![("input_extension", "m4a")],
                    ),
                    media_step(
                        MediaStepTool::MediaTagger,
                        vec!["audio"],
                        vec![("audio", yt_dlp_output_variant("primary"))],
                        vec![],
                    ),
                ],
            ),
        );
        let generated_doc = tools_document(&[
            "import",
            "ffmpeg",
            "rsgain",
            "media-tagger",
            "sd",
            crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID,
        ]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow_name = managed_workflow_name("demo.local");
        let expected_step_ids: Vec<String> = plan.workflows[&workflow_name]
            .steps
            .value()
            .iter()
            .map(|step| step.id.clone())
            .collect();
        assert!(!expected_step_ids.is_empty(), "test setup must produce synthesized steps");

        let mut doc = generated_doc;
        doc.workflows.value_mut().extend(plan.workflows.into_values());
        for (hash, entry) in plan.external_data {
            doc.external_data.value_mut().insert(hash, entry);
        }
        let bytes = mediapm_conductor::encode_document_explicit(doc)
            .expect("encode explicit generated doc");
        let decoded = mediapm_conductor::decode_document(&bytes).expect("decode roundtrip");
        let decoded_workflow = decoded
            .workflows
            .value()
            .iter()
            .find(|workflow| workflow.name == workflow_name)
            .expect("managed workflow survives roundtrip");
        let decoded_step_ids: Vec<String> =
            decoded_workflow.steps.value().iter().map(|step| step.id.clone()).collect();
        assert_eq!(decoded_step_ids, expected_step_ids);
    }

    /// `auto` saves what the library materializes, then what the media's final
    /// step produces, then anything an impure step produced, and nothing else.
    ///
    /// The order is the contract: a materialized variant resolves to `full` even
    /// when it is also the final step's output, because the library links to
    /// that object and a delta against another blob would outlive the base's
    /// reachability with it.
    #[test]
    fn auto_save_resolves_materialized_then_final_then_impure_then_unsaved() {
        const LAST_STEP: usize = 2;
        let context = AutoSaveContext::new(BTreeSet::from(["keep".to_string()]), Some(LAST_STEP));

        assert_eq!(
            resolve_variant_save(
                mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Auto),
                "keep",
                0,
                &context,
                false
            ),
            SaveMode::Full,
            "a variant the hierarchy materializes is kept whole"
        );
        assert_eq!(
            resolve_variant_save(
                mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Auto),
                "result",
                LAST_STEP,
                &context,
                false
            ),
            SaveMode::True,
            "the final step's output is saved without being forced whole"
        );
        assert_eq!(
            resolve_variant_save(
                mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Auto),
                "scratch",
                0,
                &context,
                true
            ),
            SaveMode::True,
            "an impure step's output cannot be reproduced, so it is saved"
        );
        assert_eq!(
            resolve_variant_save(
                mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Auto),
                "scratch",
                0,
                &context,
                false
            ),
            SaveMode::False,
            "an intermediate output of a pure step is not retained"
        );
        assert_eq!(
            resolve_variant_save(
                mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Auto),
                "keep",
                LAST_STEP,
                &context,
                true
            ),
            SaveMode::Full,
            "materialized wins over the final step and over impurity"
        );
    }

    /// Builds the `media_folder` hierarchy entry that materializes `variants`
    /// for `media_id`.
    ///
    /// A folder entry with an empty selector list materializes every available
    /// variant, so naming one variant here is what makes the rest of the
    /// media's output variants unsaved by default.
    fn media_folder_node(media_id: &str, variants: &[&str]) -> HierarchyNode {
        HierarchyNode {
            path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple(media_id)),
            kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::MediaFolder),
            id: mediapm_utils::Value::Raw::Missing,
            media_id: mediapm_utils::Value::Raw::Stated(media_id.to_string()),
            variant: mediapm_utils::Value::Raw::Missing,
            variants: mediapm_utils::Value::Raw::Stated(
                variants.iter().map(|variant| (*variant).to_string()).collect(),
            ),
            rename_files: mediapm_utils::Value::Raw::Stated(Vec::new()),
            format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::default()),
            ids: mediapm_utils::Value::Raw::Stated(Vec::new()),
            sanitize_names: mediapm_utils::Value::Raw::Stated(
                crate::config::SanitizeNamesConfig::Default,
            ),
            children: mediapm_utils::Value::Raw::Stated(Vec::new()),
        }
    }

    /// Builds one ffmpeg output variant that declares the given `save` policy,
    /// or leaves the policy out when `save` is `None` so the field decodes to
    /// its `auto` default.
    fn ffmpeg_variant_with_policy(idx: u32, save: Option<Value>) -> Value {
        match save {
            Some(save) => json!({ "kind": "output_content", "idx": idx, "save": save }),
            None => json!({ "kind": "output_content", "idx": idx }),
        }
    }

    /// A variant the hierarchy materializes is kept whole, an intermediate
    /// output of a pure step is not retained, and the media's final step is
    /// saved.
    ///
    /// This is the end of the `auto` policy's wiring: the resolver's answer has
    /// to reach the capture spec the conductor records, because retention reads
    /// that record rather than the document.
    #[test]
    fn auto_save_reaches_the_generated_capture_specs() {
        let document = MediaPmDocument {
            media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "keep-media".to_string(),
                media_source(
                    "",
                    vec![("default", AAA_HASH)],
                    vec![
                        media_step(
                            MediaStepTool::Ffmpeg,
                            vec!["default"],
                            vec![
                                ("keep", ffmpeg_variant_with_policy(0, None)),
                                ("scratch", ffmpeg_variant_with_policy(1, None)),
                            ],
                            vec![],
                        ),
                        media_step(
                            MediaStepTool::Ffmpeg,
                            vec!["keep"],
                            vec![("final", ffmpeg_variant_with_policy(0, None))],
                            vec![],
                        ),
                    ],
                ),
            )])),
            hierarchy: mediapm_utils::Value::Raw::Stated(vec![media_folder_node(
                "keep-media",
                &["keep"],
            )]),
            ..MediaPmDocument::default()
        };
        let generated_doc = tools_document(&["ffmpeg"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("keep-media")];
        assert_step_id_shape(workflow.steps.value().as_slice());

        let first_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id == "1.1/ffmpeg/keep+scratch/transcode")
            .expect("the first media step synthesizes one ffmpeg call");
        assert_eq!(
            first_step.outputs.value().get("primary").map(|output| *output.save.value()),
            Some(SaveMode::Full),
            "the hierarchy materializes 'keep', so the blob must stay whole"
        );
        assert_eq!(
            first_step.outputs.value().get("primary_1").map(|output| *output.save.value()),
            Some(SaveMode::False),
            "'scratch' feeds a later step and can be reproduced, so it is not retained"
        );

        let final_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id == "2.1/ffmpeg/final/transcode")
            .expect("the second media step synthesizes one ffmpeg call");
        assert_eq!(
            final_step.outputs.value().get("primary").map(|output| *output.save.value()),
            Some(SaveMode::True),
            "the media's final step produces what a user sees as the result"
        );
    }

    /// An explicit policy never consults the library, the step position or the
    /// step's purity.
    ///
    /// The two declared values are chosen to contradict what `auto` would say
    /// for the same variant, so the assertion fails if the wiring forgets to
    /// pass the declaration through.
    #[test]
    fn an_explicit_policy_overrides_the_auto_rule() {
        let document = MediaPmDocument {
            media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "keep-media".to_string(),
                media_source(
                    "",
                    vec![("default", AAA_HASH)],
                    vec![
                        media_step(
                            MediaStepTool::Ffmpeg,
                            vec!["default"],
                            vec![
                                ("keep", ffmpeg_variant_with_policy(0, Some(json!(true)))),
                                ("scratch", ffmpeg_variant_with_policy(1, Some(json!("full")))),
                            ],
                            vec![],
                        ),
                        media_step(
                            MediaStepTool::Ffmpeg,
                            vec!["keep"],
                            vec![("final", ffmpeg_variant_with_policy(0, None))],
                            vec![],
                        ),
                    ],
                ),
            )])),
            hierarchy: mediapm_utils::Value::Raw::Stated(vec![media_folder_node(
                "keep-media",
                &["keep"],
            )]),
            ..MediaPmDocument::default()
        };
        let generated_doc = tools_document(&["ffmpeg"]);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = &plan.workflows[&managed_workflow_name("keep-media")];
        let first_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id == "1.1/ffmpeg/keep+scratch/transcode")
            .expect("the first media step synthesizes one ffmpeg call");

        assert_eq!(
            first_step.outputs.value().get("primary").map(|output| *output.save.value()),
            Some(SaveMode::True),
            "an explicit true is saved even where auto would keep the blob whole"
        );
        assert_eq!(
            first_step.outputs.value().get("primary_1").map(|output| *output.save.value()),
            Some(SaveMode::Full),
            "an explicit full is kept whole even where auto would not retain it"
        );
    }

    /// A variant the hierarchy materializes may not be declared unsaved.
    ///
    /// `auto` resolves such a variant to `"full"`, so only a hand-written
    /// policy reaches this shape, and honoring it asks the library to hold a
    /// file whose bytes nothing keeps. The rejection names the media, the
    /// variant and the hierarchy entry whose selector consumes it, because a
    /// document with many entries otherwise says nothing about which one is
    /// contradictory.
    #[test]
    fn a_materialized_variant_marked_unsaved_is_rejected() {
        let mut folder = media_folder_node("keep-media", &["keep"]);
        folder.path = mediapm_utils::Value::Raw::Stated(HierarchyPath::from("library/keep"));
        let document = MediaPmDocument {
            media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "keep-media".to_string(),
                media_source(
                    "",
                    vec![("default", AAA_HASH)],
                    vec![media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["default"],
                        vec![
                            ("keep", ffmpeg_variant_with_policy(0, Some(json!(false)))),
                            ("scratch", ffmpeg_variant_with_policy(1, Some(json!(false)))),
                        ],
                        vec![],
                    )],
                ),
            )])),
            hierarchy: mediapm_utils::Value::Raw::Stated(vec![folder]),
            ..MediaPmDocument::default()
        };

        let error = build_plan(&document, &tools_document(&["ffmpeg"]))
            .expect_err("a materialized variant declared unsaved contradicts the hierarchy");

        assert_eq!(
            error.code(),
            "MPM-E010",
            "the rejection is a config validation with its own catalog code"
        );
        let text = error.to_string();
        for expected in ["keep-media", "keep", "library/keep"] {
            assert!(
                text.contains(expected),
                "the rejection must name '{expected}' so the document can be fixed; got: {text}"
            );
        }
    }

    /// The rejection is about the contradiction, not about the keyword.
    ///
    /// A materialized variant declared `"full"` keeps the library whole, and a
    /// variant nothing materializes may be unsaved: neither is a conflict, so
    /// both must build.
    #[test]
    fn a_materialized_variant_marked_full_is_accepted() {
        let document = MediaPmDocument {
            media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "keep-media".to_string(),
                media_source(
                    "",
                    vec![("default", AAA_HASH)],
                    vec![media_step(
                        MediaStepTool::Ffmpeg,
                        vec!["default"],
                        vec![
                            ("keep", ffmpeg_variant_with_policy(0, Some(json!("full")))),
                            ("scratch", ffmpeg_variant_with_policy(1, Some(json!(false)))),
                        ],
                        vec![],
                    )],
                ),
            )])),
            hierarchy: mediapm_utils::Value::Raw::Stated(vec![media_folder_node(
                "keep-media",
                &["keep"],
            )]),
            ..MediaPmDocument::default()
        };

        let plan = build_plan(&document, &tools_document(&["ffmpeg"]))
            .expect("a kept variant and an unsaved variant nothing materializes are both legal");
        let workflow = &plan.workflows[&managed_workflow_name("keep-media")];
        let step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id == "1.1/ffmpeg/keep+scratch/transcode")
            .expect("the media step synthesizes one ffmpeg call");

        assert_eq!(
            step.outputs.value().get("primary").map(|output| *output.save.value()),
            Some(SaveMode::Full),
            "the accepted declaration reaches the capture spec as written"
        );
        assert_eq!(
            step.outputs.value().get("primary_1").map(|output| *output.save.value()),
            Some(SaveMode::False),
            "an unsaved variant the hierarchy does not materialize stays unsaved"
        );
    }

    /// An explicit policy answers with itself, whatever the library, the step
    /// position and the step's purity say.
    #[test]
    fn auto_save_leaves_an_explicit_policy_alone() {
        let context = AutoSaveContext::new(BTreeSet::from(["keep".to_string()]), Some(2));
        for (declared, expected) in [
            (OutputSaveConfig::Bool(true), SaveMode::True),
            (OutputSaveConfig::Bool(false), SaveMode::False),
            (OutputSaveConfig::Full, SaveMode::Full),
        ] {
            for (step_index, impure) in [(0, false), (2, false), (0, true), (2, true)] {
                for variant in ["keep", "other"] {
                    assert_eq!(
                        resolve_variant_save(
                            mediapm_utils::Value::Raw::Stated(declared),
                            variant,
                            step_index,
                            &context,
                            impure
                        ),
                        expected,
                        "an explicit policy must not consult the context"
                    );
                }
            }
        }
    }

    /// Builder-produced output capture specs parse to the expected capture kind.
    ///
    /// Folder layout is encoded in the capture token/kind (`folder` vs
    /// `folder_flat`, `folder_regex` vs `folder_flat_regex`); builders must
    /// produce the matching `CaptureKind` variant.
    #[test]
    fn builder_output_captures_parse_to_expected_kinds() {
        use mediapm_conductor::config::CaptureKind;

        use crate::config::{
            GenericOutputVariantConfig, OutputSaveConfig, OutputVariantValue, YtDlpOutputKind,
            YtDlpOutputVariantConfig,
        };

        let context = AutoSaveContext::new(BTreeSet::new(), Some(0));

        let file = variant_to_output_capture_spec(
            "primary",
            "primary",
            &OutputVariantValue::Generic(GenericOutputVariantConfig {
                kind: "outputs/a.mkv".to_string(),
                save: mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Auto),
                ..Default::default()
            }),
            0,
            &context,
            false,
        )
        .expect("generic file");
        assert!(
            matches!(file.capture, CaptureKind::File(_)),
            "generic file capture should parse as file"
        );
        assert_eq!(file.capture.to_token(), "file:outputs/a.mkv");

        let yt_primary = yt_dlp::yt_dlp_variant_capture_and_save(
            &YtDlpOutputVariantConfig {
                kind: YtDlpOutputKind::Primary,
                save: mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Auto),
                ..Default::default()
            },
            "primary",
            0,
            &context,
            true,
        )
        .expect("yt primary");
        assert!(
            matches!(yt_primary.0, CaptureKind::FileRegex(_)),
            "yt-dlp primary should parse as file_regex"
        );

        let yt_subs = yt_dlp::yt_dlp_variant_capture_and_save(
            &YtDlpOutputVariantConfig {
                kind: YtDlpOutputKind::Subtitles,
                save: mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Auto),
                ..Default::default()
            },
            "subs",
            0,
            &context,
            true,
        )
        .expect("yt subs");
        assert!(
            matches!(yt_subs.0, CaptureKind::FolderRegex(_)),
            "yt-dlp subtitles folder capture should parse as folder_regex (layout kept in token)"
        );

        // Layout is encoded in the token/kind for folder-style captures.
        assert!(matches!(
            CaptureKind::parse_token("folder:downloads/subs").expect("parse folder"),
            CaptureKind::Folder(_)
        ));
        assert!(matches!(
            CaptureKind::parse_token("folder_flat:downloads/subs").expect("parse folder_flat"),
            CaptureKind::FolderFlat(_)
        ));
        assert!(matches!(
            CaptureKind::parse_token("folder_regex:^thumbs/").expect("parse folder_regex"),
            CaptureKind::FolderRegex(_)
        ));
        assert!(
            matches!(
                CaptureKind::parse_token("folder_flat_regex:^thumbs/")
                    .expect("parse folder_flat_regex"),
                CaptureKind::FolderFlatRegex(_)
            ),
            "folder_flat_regex must parse to the flat folder-regex kind"
        );
    }

    #[test]
    fn demo_subtitles_en_shape_yields_scoped_token_without_member() {
        use crate::config::{OutputCaptureKind, YtDlpOutputKind, YtDlpOutputVariantConfig};

        let config = YtDlpOutputVariantConfig {
            kind: YtDlpOutputKind::Subtitles,
            capture_kind: mediapm_utils::Value::Raw::Stated(OutputCaptureKind::File),
            langs: mediapm_utils::Value::Raw::Stated("en".to_string()),
            ..YtDlpOutputVariantConfig::default()
        };
        let resolved = resolve_variant_capture("subtitles_en", &config).expect("resolve");

        assert!(resolved.zip_member.is_none(), "file capture yields no member: {resolved:?}");
        let token = resolved.capture.to_token();
        assert!(token.contains("[.](?:en)[.]"), "token should scope to English: {token}");
    }

    #[test]
    fn folder_subtitle_capture_narrows_languages_and_keeps_declared_member() {
        use crate::config::{OutputCaptureKind, YtDlpOutputKind, YtDlpOutputVariantConfig};

        let config = YtDlpOutputVariantConfig {
            kind: YtDlpOutputKind::Subtitles,
            capture_kind: mediapm_utils::Value::Raw::Stated(OutputCaptureKind::Folder),
            langs: mediapm_utils::Value::Raw::Stated("en,de".to_string()),
            zip_member: mediapm_utils::Value::Raw::Stated("track.en.vtt".to_string()),
            ..YtDlpOutputVariantConfig::default()
        };
        let resolved = resolve_variant_capture("subtitles_multi", &config).expect("resolve");

        assert_eq!(resolved.zip_member.as_deref(), Some("track.en.vtt"));
        let token = resolved.capture.to_token();
        assert!(
            token.contains("(?:en|de)") && token.starts_with("folder_regex:"),
            "folder capture should narrow to selected languages: {token}"
        );
    }

    #[test]
    fn file_subtitle_capture_refuses_language_list_all_and_member() {
        use crate::config::{OutputCaptureKind, YtDlpOutputKind, YtDlpOutputVariantConfig};

        for (langs, zip_member, label) in
            [("en,de", "", "list"), ("all", "", "all"), ("en", "track.en.vtt", "member")]
        {
            let config = YtDlpOutputVariantConfig {
                kind: YtDlpOutputKind::Subtitles,
                capture_kind: mediapm_utils::Value::Raw::Stated(OutputCaptureKind::File),
                langs: mediapm_utils::Value::Raw::Stated(langs.to_string()),
                zip_member: mediapm_utils::Value::Raw::Stated(zip_member.to_string()),
                ..YtDlpOutputVariantConfig::default()
            };
            let error = resolve_variant_capture("subtitles_en", &config)
                .expect_err(&format!("{label} should be refused"));
            assert_eq!(error.code(), "MPM-E011", "{label}: {error}");
        }
    }

    #[cfg(feature = "media-tagger")]
    #[test]
    fn a_media_tagger_step_with_an_unknown_option_fails_naming_media_step_key_and_tool() {
        use crate::config::MediaStepTool;
        use crate::tools::workflows::media_tagger::build_media_tagger_spec;

        let spec = build_media_tagger_spec(BTreeMap::new(), &BTreeMap::new()).into_spec();
        let generated_doc = NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                spec.name.clone(),
                spec,
            )])),
            ..NickelDocument::default()
        };
        let document = media_document(
            "song-a",
            media_source(
                "",
                vec![("default", ZERO_HASH)],
                vec![media_step(
                    MediaStepTool::MediaTagger,
                    vec!["default"],
                    vec![("tagged", generic_output_variant("output_content"))],
                    vec![("bogus_option", "surprise")],
                )],
            ),
        );

        let error = build_plan(&document, &generated_doc)
            .expect_err("unknown media-tagger option must be rejected at plan build");

        let message = error.to_string();
        assert!(message.contains("song-a"), "error must name media: {message}");
        assert!(message.contains("step #0"), "error must name step index: {message}");
        assert!(message.contains("bogus_option"), "error must name option key: {message}");
        assert!(message.contains("media-tagger"), "error must name the tool: {message}");
    }

    /// Defect 6: an identifier option on a non-tagger step is rejected.
    #[test]
    fn identifier_option_on_non_tagger_step_is_rejected() {
        let generated_doc = tools_document(&["ffmpeg"]);
        let document = media_document(
            "song-a",
            media_source(
                "",
                vec![("default", ZERO_HASH)],
                vec![media_step(
                    MediaStepTool::Ffmpeg,
                    vec!["default"],
                    vec![("out", generic_output_variant("output_content"))],
                    vec![("musicbrainz_recording_id", "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae")],
                )],
            ),
        );

        let error = build_plan(&document, &generated_doc)
            .expect_err("identifier on a non-tagger step must be rejected");
        let message = error.to_string();
        assert!(message.contains("musicbrainz_recording_id"), "error must name option: {message}");
        assert!(message.contains("media-tagger"), "error must mention media-tagger: {message}");
        assert!(message.contains("ffmpeg"), "error must name the actual tool: {message}");
    }

    /// Identifier keys are synthesizer-handled and not forwarded as raw tool inputs.
    #[test]
    fn step_option_input_bindings_skip_identifier_keys() {
        let step = media_step(
            MediaStepTool::MediaTagger,
            vec!["default"],
            vec![("tagged", generic_output_variant("output_content"))],
            vec![
                ("musicbrainz_recording_id", "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae"),
                ("isrc", "USRC17607839"),
                ("use_genres", "true"),
            ],
        );
        let bindings = step_option_input_bindings(&step);
        let keys: Vec<&str> = bindings.iter().map(|(k, _)| k.as_str()).collect();
        assert!(!keys.contains(&"musicbrainz_recording_id"));
        assert!(!keys.contains(&"isrc"));
        assert!(
            keys.contains(&"use_genres"),
            "non-identifier options must still be forwarded: {keys:?}"
        );
    }

    /// Source identifier defaults must not add noise to generated media-tagger inputs.
    #[test]
    fn media_tagger_workflow_omits_default_source_identifiers() {
        let generated_doc = tools_document(&["media-tagger", "media-tag-edit", "ffmpeg"]);
        let source = media_source(
            "",
            vec![("default", ZERO_HASH)],
            vec![media_step(
                MediaStepTool::MediaTagger,
                vec!["default"],
                vec![("tagged", generic_output_variant("output_content"))],
                vec![],
            )],
        );
        let document = media_document("song-a", source);

        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = plan.workflows.get(&managed_workflow_name("song-a")).expect("workflow");
        let metadata_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id.ends_with("/metadata"))
            .unwrap_or_else(|| {
                panic!(
                    "metadata step not found; step ids: {:?}",
                    workflow.steps.value().iter().map(|s| s.id.as_str()).collect::<Vec<_>>()
                )
            });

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
                !metadata_step.inputs.value().contains_key(key),
                "default source identifier '{key}' must not be emitted into the workflow"
            );
        }
    }

    /// Non-default source identifier intents are inherited into generated metadata inputs.
    #[test]
    fn media_tagger_workflow_inherits_non_default_source_identifier_intents() {
        use crate::config::{IdentifierIntent, Isrc, Iswc, Mbid};

        let generated_doc = tools_document(&["media-tagger", "media-tag-edit", "ffmpeg"]);
        let mut source = media_source(
            "",
            vec![("default", ZERO_HASH)],
            vec![media_step(
                MediaStepTool::MediaTagger,
                vec!["default"],
                vec![("tagged", generic_output_variant("output_content"))],
                vec![],
            )],
        );
        source.identifiers = mediapm_utils::Value::Raw::Stated(crate::config::MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(
                    Mbid::parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").expect("mbid"),
                ),
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Isrc::parse("USRC17607839").expect("isrc"),
            )),
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Iswc::parse("T-345.246.800-1").expect("iswc"),
            )),
        });
        let document = media_document("song-a", source);

        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = plan.workflows.get(&managed_workflow_name("song-a")).expect("workflow");
        let metadata_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id.ends_with("/metadata"))
            .unwrap_or_else(|| {
                panic!(
                    "metadata step not found; step ids: {:?}",
                    workflow.steps.value().iter().map(|s| s.id.as_str()).collect::<Vec<_>>()
                )
            });

        let string_input = |key: &str| -> Option<String> {
            metadata_step.inputs.value().get(key).and_then(|v| match v {
                mediapm_conductor::InputBinding::String(s) => Some(s.clone()),
                mediapm_conductor::InputBinding::Vec(_) => None,
            })
        };

        assert_eq!(string_input("musicbrainz_recording_id"), Some("none".to_string()));
        assert_eq!(string_input("musicbrainz_release_id"), Some("required".to_string()));
        assert_eq!(
            string_input("musicbrainz_release_group_id"),
            Some("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_string())
        );
        assert!(
            !metadata_step.inputs.value().contains_key("musicbrainz_track_id"),
            "infer is the tagger default for track id and must not be emitted"
        );
        assert_eq!(string_input("isrc"), Some("USRC17607839".to_string()));
        assert_eq!(string_input("discid"), Some("none".to_string()));
        assert_eq!(string_input("iswc"), Some("T-345.246.800-1".to_string()));
    }

    /// Step identifier options override source identifiers per key.
    #[test]
    fn media_tagger_workflow_step_identifier_overrides_source_identifier() {
        use crate::config::{IdentifierIntent, Mbid};

        let generated_doc = tools_document(&["media-tagger", "media-tag-edit", "ffmpeg"]);
        let mut source = media_source(
            "",
            vec![("default", ZERO_HASH)],
            vec![media_step(
                MediaStepTool::MediaTagger,
                vec!["default"],
                vec![("tagged", generic_output_variant("output_content"))],
                vec![("musicbrainz_recording_id", "none"), ("isrc", "GBAYE0000351")],
            )],
        );
        let identifiers = source.identifiers_mut();
        identifiers.musicbrainz_recording_id =
            mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Mbid::parse("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae").expect("mbid"),
            ));
        identifiers.isrc = mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required);
        let document = media_document("song-a", source);

        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = plan.workflows.get(&managed_workflow_name("song-a")).expect("workflow");
        let metadata_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id.ends_with("/metadata"))
            .unwrap_or_else(|| {
                panic!(
                    "metadata step not found; step ids: {:?}",
                    workflow.steps.value().iter().map(|s| s.id.as_str()).collect::<Vec<_>>()
                )
            });

        assert_eq!(
            metadata_step.inputs.value().get("musicbrainz_recording_id"),
            Some(&mediapm_conductor::InputBinding::String("none".to_string())),
            "step option must override source explicit identifier"
        );
        assert_eq!(
            metadata_step.inputs.value().get("isrc"),
            Some(&mediapm_conductor::InputBinding::String("GBAYE0000351".to_string())),
            "step option must override source non-default intent"
        );
    }

    /// Mixed step and source identifier keys are merged independently per key.
    #[test]
    fn media_tagger_workflow_mixes_step_and_source_identifier_keys() {
        use crate::config::{IdentifierIntent, Isrc, Mbid};

        let generated_doc = tools_document(&["media-tagger", "media-tag-edit", "ffmpeg"]);
        let mut source = media_source(
            "",
            vec![("default", ZERO_HASH)],
            vec![media_step(
                MediaStepTool::MediaTagger,
                vec!["default"],
                vec![("tagged", generic_output_variant("output_content"))],
                vec![("musicbrainz_release_id", "11111111-2222-3333-4444-555555555555")],
            )],
        );
        let identifiers = source.identifiers_mut();
        identifiers.musicbrainz_recording_id =
            mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer);
        identifiers.musicbrainz_release_id =
            mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Mbid::parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").expect("mbid"),
            ));
        identifiers.isrc = mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
            Isrc::parse("USRC17607839").expect("isrc"),
        ));
        let document = media_document("song-a", source);

        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = plan.workflows.get(&managed_workflow_name("song-a")).expect("workflow");
        let metadata_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id.ends_with("/metadata"))
            .unwrap_or_else(|| {
                panic!(
                    "metadata step not found; step ids: {:?}",
                    workflow.steps.value().iter().map(|s| s.id.as_str()).collect::<Vec<_>>()
                )
            });

        assert_eq!(
            metadata_step.inputs.value().get("musicbrainz_recording_id"),
            Some(&mediapm_conductor::InputBinding::String("infer".to_string())),
            "source non-default infer must be inherited when the step does not override the key"
        );
        assert_eq!(
            metadata_step.inputs.value().get("musicbrainz_release_id"),
            Some(&mediapm_conductor::InputBinding::String(
                "11111111-2222-3333-4444-555555555555".to_string()
            )),
            "step override must win for the same key"
        );
        assert_eq!(
            metadata_step.inputs.value().get("isrc"),
            Some(&mediapm_conductor::InputBinding::String("USRC17607839".to_string())),
            "source explicit identifier must be inherited independently"
        );
        assert!(
            !metadata_step.inputs.value().contains_key("musicbrainz_release_group_id"),
            "default source identifier must remain omitted"
        );
    }

    /// All seven identifier keys are inherited when each source intent differs from the tagger default.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn media_tagger_workflow_inherits_all_seven_source_identifier_keys() {
        use crate::config::{DiscId, IdentifierIntent, Isrc, Iswc, Mbid};

        let generated_doc = tools_document(&["media-tagger", "media-tag-edit", "ffmpeg"]);
        let mut source = media_source(
            "",
            vec![("default", ZERO_HASH)],
            vec![media_step(
                MediaStepTool::MediaTagger,
                vec!["default"],
                vec![("tagged", generic_output_variant("output_content"))],
                vec![],
            )],
        );
        source.identifiers = mediapm_utils::Value::Raw::Stated(crate::config::MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Required,
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
        });
        let document = media_document("song-a", source);

        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = plan.workflows.get(&managed_workflow_name("song-a")).expect("workflow");
        let metadata_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id.ends_with("/metadata"))
            .unwrap_or_else(|| {
                panic!(
                    "metadata step not found; step ids: {:?}",
                    workflow.steps.value().iter().map(|s| s.id.as_str()).collect::<Vec<_>>()
                )
            });

        let expected = [
            ("musicbrainz_recording_id", "none"),
            ("musicbrainz_release_id", "none"),
            ("musicbrainz_release_group_id", "required"),
            ("musicbrainz_track_id", "required"),
            ("isrc", "none"),
            ("discid", "required"),
            ("iswc", "none"),
        ];
        for (key, value) in expected {
            assert_eq!(
                metadata_step.inputs.value().get(key),
                Some(&mediapm_conductor::InputBinding::String(value.to_string())),
                "source identifier '{key}' must be inherited"
            );
        }

        // Also prove explicit forms work in a generated workflow for each typed slot.
        let mut source = media_source(
            "",
            vec![("default", ZERO_HASH)],
            vec![media_step(
                MediaStepTool::MediaTagger,
                vec!["default"],
                vec![("tagged", generic_output_variant("output_content"))],
                vec![],
            )],
        );
        source.identifiers = mediapm_utils::Value::Raw::Stated(crate::config::MediaIdentifiers {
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
        });
        let document = media_document("song-b", source);
        let plan = build_plan(&document, &generated_doc).expect("plan");
        let workflow = plan.workflows.get(&managed_workflow_name("song-b")).expect("workflow");
        let metadata_step = workflow
            .steps
            .value()
            .iter()
            .find(|step| step.id.ends_with("/metadata"))
            .unwrap_or_else(|| {
                panic!(
                    "metadata step not found; step ids: {:?}",
                    workflow.steps.value().iter().map(|s| s.id.as_str()).collect::<Vec<_>>()
                )
            });
        let explicit_expected = [
            ("musicbrainz_recording_id", "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae"),
            ("musicbrainz_release_id", "11111111-2222-3333-4444-555555555555"),
            ("musicbrainz_release_group_id", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
            ("musicbrainz_track_id", "12345678-1234-1234-1234-1234567890ab"),
            ("isrc", "USRC17607839"),
            ("discid", "XzPS7vW.HPHsYemQh0HBUGr8vuU-"),
            ("iswc", "T-345.246.800-1"),
        ];
        for (key, value) in explicit_expected {
            assert_eq!(
                metadata_step.inputs.value().get(key),
                Some(&mediapm_conductor::InputBinding::String(value.to_string())),
                "explicit source identifier '{key}' must be inherited"
            );
        }
    }
}

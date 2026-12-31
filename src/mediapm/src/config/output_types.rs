//! Output variant configuration types for mediapm step outputs.
//!
//! These types model per-variant output behavior across tools.  Tool-specific
//! variant decoding (yt-dlp vs generic) is dispatched at decode time so
//! downstream code works with uniformly typed variant configs.

use mediapm_utils::Value;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use super::source_types::MediaStep;

/// Output persistence policy for one output variant.
///
/// The wire shape is a boolean, the literal `"full"`, or the literal
/// `"auto"`. `"auto"` is the default, so it is the value serialization omits:
/// it asks mediapm to resolve the policy for the variant, while an explicit
/// value states the decision.
///
/// Both halves of the serde surface are written out below rather than derived.
/// A unit variant inside an untagged enum matches no string and serializes as
/// `null`, so a derived implementation would accept neither literal and write
/// neither one, while the Nickel contract accepts both.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OutputSaveConfig {
    /// Boolean policy: `true` keeps the bytes as a saved artifact, `false`
    /// leaves them unrooted once the producing instance is superseded.
    Bool(bool),
    /// Full persistence: the blob is kept whole instead of being stored as a
    /// delta against another blob, so it stays a complete artifact.
    Full,
    /// Persist when mediapm's own rules say to (the default).
    ///
    /// A policy that has not been resolved behaves as `true`; mediapm's
    /// synthesis resolves it against the hierarchy, the step position and the
    /// step's purity.
    #[default]
    Auto,
}

impl Serialize for OutputSaveConfig {
    /// Writes a boolean, `"full"` or `"auto"`, so a document keeps the shape
    /// the user wrote.
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Bool(flag) => serializer.serialize_bool(*flag),
            Self::Full => serializer.serialize_str("full"),
            Self::Auto => serializer.serialize_str("auto"),
        }
    }
}

impl<'de> Deserialize<'de> for OutputSaveConfig {
    /// Decodes a boolean, `"full"` or `"auto"`.
    ///
    /// Any other value is an error rather than a fallback to the default, so a
    /// misspelt policy fails where it is written.
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        /// Visitor accepting the four wire shapes of one save policy.
        struct SavePolicyVisitor;

        impl serde::de::Visitor<'_> for SavePolicyVisitor {
            type Value = OutputSaveConfig;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a boolean, \"full\" or \"auto\"")
            }

            fn visit_bool<E>(self, flag: bool) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(OutputSaveConfig::Bool(flag))
            }

            fn visit_str<E>(self, name: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                match name {
                    "full" => Ok(OutputSaveConfig::Full),
                    "auto" => Ok(OutputSaveConfig::Auto),
                    other => Err(E::invalid_value(serde::de::Unexpected::Str(other), &self)),
                }
            }
        }

        deserializer.deserialize_any(SavePolicyVisitor)
    }
}

/// Output capture kind for one variant's artifact type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputCaptureKind {
    /// Variant produces a single file.
    File,
    /// Variant produces a folder of files.
    Folder,
}

/// Generic tool output variant config (non-yt-dlp tools).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenericOutputVariantConfig {
    /// Output kind label.
    pub kind: String,
    /// Persistence policy.
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub save: Value::Raw<OutputSaveConfig>,
    /// Optional explicit capture kind override.
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub capture_kind: Value::Raw<OutputCaptureKind>,
    /// Archive member name for zip-folder variants.
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub zip_member: Value::Raw<String>,
    /// Numeric index (used by ffmpeg output slots).
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub idx: Value::Raw<u32>,
    /// File extension override.
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub extension: Value::Raw<String>,
}

/// yt-dlp output variant kind identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum YtDlpOutputKind {
    /// Primary media output.
    Primary,
    /// Chapter-segmented outputs.
    Chapters,
    /// Subtitle track outputs.
    Subtitles,
    /// Thumbnail image outputs.
    Thumbnails,
    /// Description text outputs.
    Description,
    /// `InfoJSON` metadata outputs.
    Infojson,
    /// Comment metadata outputs.
    Comment,
    /// Archive/log outputs.
    Archive,
    /// Annotation outputs.
    Annotation,
    /// URL/link sidecar outputs.
    Links,
}

/// yt-dlp specific output variant config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct YtDlpOutputVariantConfig {
    /// yt-dlp output kind.
    pub kind: YtDlpOutputKind,
    /// Persistence policy.
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub save: Value::Raw<OutputSaveConfig>,
    /// Optional explicit capture kind override.
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub capture_kind: Value::Raw<OutputCaptureKind>,
    /// Language filter hint (for subtitle variants).
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub langs: Value::Raw<String>,
    /// Thumbnail id filter (for thumbnail variants).
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub thumbnail_ids: Value::Raw<String>,
    /// Subtitle format override.
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub sub_format: Value::Raw<String>,
    /// Subtitle conversion format.
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub convert: Value::Raw<String>,
    /// Archive member name.
    #[serde(default, skip_serializing_if = "Value::Raw::is_missing")]
    pub zip_member: Value::Raw<String>,
}

impl Default for YtDlpOutputVariantConfig {
    fn default() -> Self {
        Self {
            kind: YtDlpOutputKind::Primary,
            save: Value::Raw::Missing,
            capture_kind: Value::Raw::Missing,
            langs: Value::Raw::Missing,
            thumbnail_ids: Value::Raw::Missing,
            sub_format: Value::Raw::Missing,
            convert: Value::Raw::Missing,
            zip_member: Value::Raw::Missing,
        }
    }
}

/// Typed output variant value stored on [`MediaStep`].
///
/// The untagged decode tries yt-dlp-specific decoding first (matching the
/// historical tool-dispatched decode order), then falls back to the generic
/// variant config.  Both arms reject unknown fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum OutputVariantValue {
    /// yt-dlp specific variant config.
    YtDlp(YtDlpOutputVariantConfig),
    /// Generic tool variant config.
    Generic(GenericOutputVariantConfig),
}

impl OutputVariantValue {
    /// The save policy this variant declares, whichever tool shape carries it.
    ///
    /// Missing resolves to the typed default (`Auto`).
    #[must_use]
    pub fn declared_save(&self) -> OutputSaveConfig {
        match self {
            Self::YtDlp(config) => config.save.resolve(OutputSaveConfig::default).into_value(),
            Self::Generic(config) => config.save.resolve(OutputSaveConfig::default).into_value(),
        }
    }

    /// The raw save policy this variant declares, preserving stated-vs-missing.
    #[must_use]
    pub fn save_policy(&self) -> mediapm_utils::Value::Raw<OutputSaveConfig> {
        match self {
            Self::YtDlp(config) => config.save.clone(),
            Self::Generic(config) => config.save.clone(),
        }
    }
}

/// Simplified output variant policy used by workflow persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputVariantPolicyConfig {
    /// Whether this variant's outputs are persisted.
    pub save: bool,
    /// Whether all outputs are kept (not just the latest).
    pub keep_all: bool,
}

impl From<&GenericOutputVariantConfig> for OutputVariantPolicyConfig {
    fn from(config: &GenericOutputVariantConfig) -> Self {
        match config.save.resolve(OutputSaveConfig::default).into_value() {
            OutputSaveConfig::Bool(true) | OutputSaveConfig::Auto => {
                Self { save: true, keep_all: false }
            }
            OutputSaveConfig::Bool(false) => Self { save: false, keep_all: false },
            OutputSaveConfig::Full => Self { save: true, keep_all: true },
        }
    }
}

impl From<&YtDlpOutputVariantConfig> for OutputVariantPolicyConfig {
    fn from(config: &YtDlpOutputVariantConfig) -> Self {
        match config.save.resolve(OutputSaveConfig::default).into_value() {
            OutputSaveConfig::Bool(true) | OutputSaveConfig::Auto => {
                Self { save: true, keep_all: false }
            }
            OutputSaveConfig::Bool(false) => Self { save: false, keep_all: false },
            OutputSaveConfig::Full => Self { save: true, keep_all: true },
        }
    }
}

/// Resolved per-step input/output variant mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedStepVariantFlow {
    /// Input variant name consumed by one generated step.
    pub input: String,
    /// Output variant name produced by one generated step.
    pub output: String,
}

/// Returns the default [`OutputCaptureKind`] for a generic output kind label.
#[must_use]
pub fn default_generic_capture_kind_for_kind(kind: &str) -> OutputCaptureKind {
    match kind {
        "subtitles" | "thumbnails" | "chapters" | "links" => OutputCaptureKind::Folder,
        _ => OutputCaptureKind::File,
    }
}

/// Returns the default [`OutputCaptureKind`] for a yt-dlp output kind.
#[must_use]
pub fn default_yt_dlp_capture_kind_for_kind(kind: YtDlpOutputKind) -> OutputCaptureKind {
    match kind {
        YtDlpOutputKind::Subtitles
        | YtDlpOutputKind::Thumbnails
        | YtDlpOutputKind::Chapters
        | YtDlpOutputKind::Links => OutputCaptureKind::Folder,
        _ => OutputCaptureKind::File,
    }
}

/// Decodes one output variant config value for the given tool.
///
/// yt-dlp steps use [`YtDlpOutputVariantConfig`]; all other tools use
/// [`GenericOutputVariantConfig`].
///
/// # Errors
///
/// Returns the underlying `serde_json` decoding error, prefixed with the
/// variant key and the owning tool name, when `value` does not match that
/// tool's output-variant shape.
pub fn decode_output_variant_config(
    tool: &MediaStep,
    variant_key: &str,
    value: &JsonValue,
) -> Result<OutputVariantValue, String> {
    if tool.tool.is_online_media_downloader() {
        serde_json::from_value::<YtDlpOutputVariantConfig>(value.clone())
            .map(OutputVariantValue::YtDlp)
            .map_err(|err| format!("output variant '{variant_key}' for yt-dlp: {err}"))
    } else {
        serde_json::from_value::<GenericOutputVariantConfig>(value.clone())
            .map(OutputVariantValue::Generic)
            .map_err(|err| {
                format!("output variant '{variant_key}' for tool '{}': {err}", tool.tool.as_str())
            })
    }
}

/// Decodes one output-variant policy object for workflow output persistence.
///
/// # Errors
///
/// Returns the same decoding failure as [`decode_output_variant_config`] when
/// `value` does not match the tool's output-variant shape.
pub fn decode_output_variant_policy(
    tool: &MediaStep,
    variant_key: &str,
    value: &JsonValue,
) -> Result<OutputVariantPolicyConfig, String> {
    match decode_output_variant_config(tool, variant_key, value)? {
        OutputVariantValue::Generic(config) => Ok(OutputVariantPolicyConfig::from(&config)),
        OutputVariantValue::YtDlp(config) => Ok(OutputVariantPolicyConfig::from(&config)),
    }
}

/// Resolves one step's effective variant-flow entries.
///
/// # Errors
///
/// Returns a message naming the offending entry when an output or input variant
/// name is empty after trimming, when an output variant name contains `.`, when
/// a source-ingest tool declares input variants, when a non-source-ingest tool
/// declares no input variant, when `output_variants` is empty, or when the
/// input and output counts cannot be paired.
pub fn resolve_step_variant_flow(step: &MediaStep) -> Result<Vec<ResolvedStepVariantFlow>, String> {
    for output in step.output_variants_map().keys() {
        let output = output.trim();
        if output.is_empty() {
            return Err("contains an empty output variant".to_string());
        }
        if output.contains('.') {
            return Err(format!(
                "output variant '{output}' must not contain '.'; a step-output reference separates the step id from the output name at the last dot, so a dotted variant name would be ambiguous"
            ));
        }
    }

    for input in step.input_variants_list() {
        let input = input.trim();
        if input.is_empty() {
            return Err("contains an empty input variant".to_string());
        }
    }

    if step.tool.is_source_ingest_tool() && !step.input_variants_list().is_empty() {
        return Err(format!(
            "must not define input_variants for source-ingest tool '{}'",
            step.tool.as_str()
        ));
    }

    if !step.tool.is_source_ingest_tool() && step.input_variants_list().is_empty() {
        return Err("must define at least one input variant".to_string());
    }
    if step.output_variants_map().is_empty() {
        return Err("must define at least one output variant".to_string());
    }

    // ffmpeg: single input fans out to all outputs.
    if matches!(step.tool, crate::config::source_types::MediaStepTool::Ffmpeg) {
        let outputs = step
            .output_variants_map()
            .keys()
            .map(|output| Ok(output.trim().to_string()))
            .collect::<Result<Vec<_>, String>>()?;
        let primary_input = step
            .input_variants_list()
            .first()
            .map(|value| value.trim().to_string())
            .ok_or_else(|| "must define at least one input variant".to_string())?;

        return Ok(outputs
            .into_iter()
            .map(|output| ResolvedStepVariantFlow { input: primary_input.clone(), output })
            .collect());
    }

    if !step.input_variants_list().is_empty()
        && step.input_variants_list().len() != 1
        && step.input_variants_list().len() != step.output_variants_map().len()
    {
        return Err(format!(
            "must define one input variant or equal counts of input_variants ({}) and output_variants ({})",
            step.input_variants_list().len(),
            step.output_variants_map().len()
        ));
    }

    let outputs = step
        .output_variants_map()
        .keys()
        .map(|output| Ok(output.trim().to_string()))
        .collect::<Result<Vec<_>, String>>()?;

    if step.input_variants_list().is_empty() {
        return Ok(outputs
            .into_iter()
            .map(|output| ResolvedStepVariantFlow { input: output.clone(), output })
            .collect());
    }

    let inputs = step
        .input_variants_list()
        .iter()
        .map(|input| Ok(input.trim().to_string()))
        .collect::<Result<Vec<_>, String>>()?;

    if inputs.len() == 1 {
        return Ok(outputs
            .into_iter()
            .map(|output| ResolvedStepVariantFlow { input: inputs[0].clone(), output })
            .collect());
    }

    Ok(inputs
        .into_iter()
        .zip(outputs)
        .map(|(input, output)| ResolvedStepVariantFlow { input, output })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mediapm_utils::Value;

    #[test]
    fn generic_output_save_omission_and_explicit_default_are_preserved() {
        let omitted = GenericOutputVariantConfig {
            kind: "audio".to_string(),
            ..GenericOutputVariantConfig::default()
        };
        let json = serde_json::to_value(&omitted).expect("serialize");
        let obj = json.as_object().expect("object");
        assert!(!obj.contains_key("save"));

        let explicit_default = GenericOutputVariantConfig {
            kind: "audio".to_string(),
            save: Value::Raw::Stated(OutputSaveConfig::Auto),
            ..GenericOutputVariantConfig::default()
        };
        let json = serde_json::to_value(&explicit_default).expect("serialize");
        assert_eq!(json.get("save").and_then(|v| v.as_str()), Some("auto"));
    }
}

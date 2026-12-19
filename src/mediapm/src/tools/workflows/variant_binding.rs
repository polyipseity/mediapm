//! Resolves media variant names to managed workflow step-output bindings.
//!
//! Mirrors variant-producer registration during workflow synthesis so the
//! materializer can locate conductor step outputs without re-running synthesis.

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use mediapm_cas::Hash;

use crate::config::hierarchy_types::expand_variant_selectors;
use crate::config::output_types::{OutputVariantValue, ResolvedStepVariantFlow};
use crate::config::{MediaSourceSpec, MediaStep, MediaStepTool};
use crate::error::MediaPmError;

#[cfg(feature = "media-tagger")]
use super::ffmpeg::ffmpeg_output_capture_name;
#[cfg(feature = "media-tagger")]
use super::media_tagger::allocate_media_tagger_step_ids;
#[cfg(feature = "media-tag-edit")]
use super::rsgain::allocate_rsgain_step_ids;
use super::yt_dlp::plan_yt_dlp_steps;
use super::yt_dlp_inputs::resolve_step_output_binding;
use super::{
    FfmpegSlotLimits, StepIdAllocator, VariantProducer, resolve_input_variant_producer,
    resolve_step_variant_flow,
};

/// Resolved workflow output binding that produces one media variant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedVariantOutputBinding {
    /// Step id whose output should be materialized for the requested variant.
    pub step_id: String,
    /// Output name captured from the selected step.
    pub output_name: String,
    /// Optional ZIP member selected from folder output artifacts.
    pub zip_member: Option<String>,
    /// Whether the binding fell back to producer variant `default`.
    pub used_default_variant: bool,
}

/// Resolves one variant to the managed workflow step-output producer binding.
#[cfg(test)]
pub(crate) fn resolve_media_variant_output_binding(
    source: &MediaSourceSpec,
    variant: &str,
) -> Result<Option<ResolvedVariantOutputBinding>, MediaPmError> {
    resolve_media_variant_output_binding_with_limits(
        source,
        variant,
        FfmpegSlotLimits::default().max_input_slots,
        FfmpegSlotLimits::default().max_output_slots,
    )
}

/// Resolves one variant with explicit ffmpeg slot limits.
pub(crate) fn resolve_media_variant_output_binding_with_limits(
    source: &MediaSourceSpec,
    variant: &str,
    max_ffmpeg_input_slots: usize,
    max_ffmpeg_output_slots: usize,
) -> Result<Option<ResolvedVariantOutputBinding>, MediaPmError> {
    let ffmpeg_slot_limits = FfmpegSlotLimits {
        max_input_slots: max_ffmpeg_input_slots,
        max_output_slots: max_ffmpeg_output_slots,
    };
    resolve_media_variant_output_binding_with_ffmpeg_limits(source, variant, ffmpeg_slot_limits)
}

fn resolve_media_variant_output_binding_with_ffmpeg_limits(
    source: &MediaSourceSpec,
    variant: &str,
    ffmpeg_slot_limits: FfmpegSlotLimits,
) -> Result<Option<ResolvedVariantOutputBinding>, MediaPmError> {
    let mut variant_producers = BTreeMap::<String, VariantProducer>::new();

    for (local_variant, hash_text) in &source.variant_hashes {
        let hash = Hash::from_str(hash_text).map_err(|_| {
            MediaPmError::Workflow(format!(
                "local variant '{local_variant}' has invalid CAS hash '{hash_text}'"
            ))
        })?;
        variant_producers.insert(local_variant.clone(), VariantProducer::ExternalData { hash });
    }

    for (step_index, step) in source.steps.iter().enumerate() {
        let mut ids = StepIdAllocator::new(step_index);
        let producer_snapshot = variant_producers.clone();
        let mut resolved_step = step.clone();
        if !step.tool.is_source_ingest_tool() {
            let available_variants =
                producer_snapshot.keys().cloned().collect::<BTreeSet<String>>();
            resolved_step.input_variants =
                expand_variant_selectors(&step.input_variants, &available_variants).map_err(
                    |reason| MediaPmError::Workflow(format!("step #{step_index} {reason}")),
                )?;
        }

        let mappings = resolve_step_variant_flow(&resolved_step)
            .map_err(|reason| MediaPmError::Workflow(format!("step #{step_index} {reason}")))?;

        match step.tool {
            MediaStepTool::Import => {
                register_import_variant_producers(
                    step_index,
                    step.tool,
                    &mappings,
                    &mut ids,
                    &mut variant_producers,
                )?;
            }
            MediaStepTool::Ffmpeg => {
                register_ffmpeg_variant_producers(
                    step_index,
                    &resolved_step,
                    &mappings,
                    &producer_snapshot,
                    &mut ids,
                    ffmpeg_slot_limits,
                    &mut variant_producers,
                )?;
            }
            MediaStepTool::YtDlp => {
                register_yt_dlp_variant_producers(
                    step_index,
                    &resolved_step,
                    &mappings,
                    &mut ids,
                    &mut variant_producers,
                )?;
            }
            MediaStepTool::MediaTagger => {
                // A build without the tagger cannot synthesize this step, so
                // there is no producer to register.
                #[cfg(feature = "media-tagger")]
                register_media_tagger_variant_producers(
                    step_index,
                    step.tool,
                    &mappings,
                    &mut ids,
                    &mut variant_producers,
                )?;
            }
            MediaStepTool::Rsgain => {
                // A build without the tag-edit builtin cannot synthesize the
                // rsgain chain, so there is no producer to register.
                #[cfg(feature = "media-tag-edit")]
                register_rsgain_variant_producers(
                    step_index,
                    step.tool,
                    step,
                    &mappings,
                    &mut ids,
                    &producer_snapshot,
                    &mut variant_producers,
                )?;
            }
        }
    }

    let (producer, used_default_variant) = if let Some(exact) = variant_producers.get(variant) {
        (exact, false)
    } else if let Some(default_variant) = variant_producers.get("default") {
        (default_variant, true)
    } else {
        return Ok(None);
    };

    match producer {
        VariantProducer::StepOutput { step_id, output_name, zip_member, .. } => {
            Ok(Some(ResolvedVariantOutputBinding {
                step_id: step_id.clone(),
                output_name: output_name.clone(),
                zip_member: zip_member.clone(),
                used_default_variant,
            }))
        }
        VariantProducer::ExternalData { .. } => Ok(None),
    }
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "variant producer registration keeps a fallible Result contract shared with other registration helpers"
)]
fn register_import_variant_producers(
    step_index: usize,
    tool: MediaStepTool,
    mappings: &[ResolvedStepVariantFlow],
    ids: &mut StepIdAllocator,
    variant_producers: &mut BTreeMap<String, VariantProducer>,
) -> Result<(), MediaPmError> {
    let _ = step_index;
    for mapping in mappings {
        let step_id = ids.allocate(tool.as_str(), &mapping.output, None);
        variant_producers.insert(
            mapping.output.clone(),
            VariantProducer::StepOutput {
                step_id,
                output_name: mapping.output.clone(),
                zip_member: None,
                extension: None,
            },
        );
    }
    Ok(())
}

fn register_ffmpeg_variant_producers(
    step_index: usize,
    step: &MediaStep,
    mappings: &[ResolvedStepVariantFlow],
    producer_snapshot: &BTreeMap<String, VariantProducer>,
    ids: &mut StepIdAllocator,
    ffmpeg_slot_limits: FfmpegSlotLimits,
    variant_producers: &mut BTreeMap<String, VariantProducer>,
) -> Result<(), MediaPmError> {
    if step.input_variants.len() > ffmpeg_slot_limits.max_input_slots {
        return Err(MediaPmError::Workflow(format!(
            "step #{step_index} declares {} ffmpeg input variants but maximum supported is {}",
            step.input_variants.len(),
            ffmpeg_slot_limits.max_input_slots,
        )));
    }

    for input_variant in &step.input_variants {
        if !producer_snapshot.contains_key(input_variant) {
            return Err(MediaPmError::Workflow(format!(
                "step #{step_index} references unknown input variant '{input_variant}'"
            )));
        }
    }

    let step_id = ids.allocate(MediaStepTool::Ffmpeg.as_str(), "media", None);
    for mapping in mappings {
        let output_binding = resolve_step_output_binding(
            MediaStepTool::Ffmpeg,
            &step.output_variants,
            &mapping.output,
            ffmpeg_slot_limits,
        )?;
        variant_producers.insert(
            mapping.output.clone(),
            VariantProducer::StepOutput {
                step_id: step_id.clone(),
                output_name: output_binding.output_name,
                zip_member: output_binding.zip_member,
                extension: generic_output_extension(step.output_variants.get(&mapping.output)),
            },
        );
    }

    Ok(())
}

fn register_yt_dlp_variant_producers(
    step_index: usize,
    step: &MediaStep,
    mappings: &[ResolvedStepVariantFlow],
    ids: &mut StepIdAllocator,
    variant_producers: &mut BTreeMap<String, VariantProducer>,
) -> Result<(), MediaPmError> {
    let _ = step_index;
    let plan = plan_yt_dlp_steps(step, mappings, ids)?;
    for planned in &plan.steps {
        for capture in &planned.captures {
            variant_producers.insert(
                capture.variant.clone(),
                VariantProducer::StepOutput {
                    step_id: planned.step_id.clone(),
                    output_name: capture.output_name.clone(),
                    zip_member: capture.zip_member.clone(),
                    extension: None,
                },
            );
        }
    }
    Ok(())
}

#[cfg(feature = "media-tagger")]
#[expect(
    clippy::unnecessary_wraps,
    reason = "variant producer registration keeps a fallible Result contract shared with other registration helpers"
)]
fn register_media_tagger_variant_producers(
    step_index: usize,
    _tool: MediaStepTool,
    mappings: &[ResolvedStepVariantFlow],
    ids: &mut StepIdAllocator,
    variant_producers: &mut BTreeMap<String, VariantProducer>,
) -> Result<(), MediaPmError> {
    let _ = step_index;
    for mapping in mappings {
        let apply_step_id = allocate_media_tagger_step_ids(ids, &mapping.output).write;
        let apply_output_name = ffmpeg_output_capture_name(0);
        variant_producers.insert(
            mapping.output.clone(),
            VariantProducer::StepOutput {
                step_id: apply_step_id,
                output_name: apply_output_name,
                zip_member: None,
                extension: None,
            },
        );
    }
    Ok(())
}

#[cfg(feature = "media-tag-edit")]
fn register_rsgain_variant_producers(
    step_index: usize,
    _tool: MediaStepTool,
    step: &MediaStep,
    mappings: &[ResolvedStepVariantFlow],
    ids: &mut StepIdAllocator,
    producer_snapshot: &BTreeMap<String, VariantProducer>,
    variant_producers: &mut BTreeMap<String, VariantProducer>,
) -> Result<(), MediaPmError> {
    for mapping in mappings {
        let producer = resolve_input_variant_producer(&mapping.input, producer_snapshot)
            .ok_or_else(|| {
                MediaPmError::Workflow(format!(
                    "step #{step_index} references unknown input variant '{}'",
                    mapping.input
                ))
            })?;
        let output_variant_value = step.output_variants.get(&mapping.output).ok_or_else(|| {
            MediaPmError::Workflow(format!(
                "missing output variant '{}' while resolving output policy",
                mapping.output
            ))
        })?;
        let OutputVariantValue::Generic(output_config) = output_variant_value else {
            return Err(MediaPmError::Workflow(format!(
                "step #{step_index} output variant '{}' must decode as rsgain generic output config",
                mapping.output
            )));
        };
        let apply_output_extension = super::rsgain::resolve_rsgain_output_extension(
            Some(&output_config.extension),
            producer,
        );
        if let (Some(requested), Some(source_ext)) =
            (apply_output_extension.as_deref(), producer.output_extension())
            && !requested.eq_ignore_ascii_case(source_ext)
        {
            return Err(MediaPmError::Workflow(format!(
                "step #{step_index} output extension '{requested}' differs from source extension '{source_ext}'; rsgain applies tags in place and cannot change the container"
            )));
        }

        let apply_step_id = allocate_rsgain_step_ids(ids, &mapping.output).apply;
        let apply_output_name = crate::conductor_bridge::constants::OUTPUT_CONTENT.to_string();
        variant_producers.insert(
            mapping.output.clone(),
            VariantProducer::StepOutput {
                step_id: apply_step_id,
                output_name: apply_output_name,
                zip_member: None,
                extension: apply_output_extension,
            },
        );
    }
    Ok(())
}

#[must_use]
fn generic_output_extension(value: Option<&OutputVariantValue>) -> Option<String> {
    match value {
        Some(OutputVariantValue::Generic(config)) => {
            let trimmed = config.extension.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.trim_start_matches('.').to_ascii_lowercase())
            }
        }
        _ => None,
    }
}

//! Hermetic execution of the media-tagger remux (apply) step.
//!
//! This module runs the **synthesized** remux step — the step a sync writes,
//! not a hand-built copy of it — against the workspace's stub `ffmpeg`,
//! proving the wiring: the source content reaches the step as an input, the
//! step's command runs, and its declared capture records an output.
//!
//! Tag application is covered by the media-tag-edit builtin and its tests; this
//! module covers the remux half of the 3-step synthesis.
//!
//! # The stub needs no build step of its own
//!
//! `cargo test-pkg mediapm` selects the `mediapm` package alone, and Cargo does
//! not build a dev-dependency's binary target for it. `stub_tool_path()` compiles
//! the stub from the source `mediapm-test-support` embeds when Cargo built none, so
//! the selective per-crate command runs on a clean `target/` with no prior
//! `cargo build-pkg` step.

use std::collections::BTreeMap;

use bytes::Bytes;
use mediapm_cas::{CasApi, Hash};
use mediapm_conductor::api::RunWorkflowOptions;
use mediapm_conductor::{
    Conductor, ExternalDataEntry, NickelDocument, OutputSaveMode, RuntimeStoragePaths,
    ToolInputKind, ToolInputSpec, ToolKindSpec, ToolRuntime, ToolSpec, WorkflowSpec,
    WorkflowStepSpec, config::versions::encode_document, instance_key_secret::ResolvedSecretMode,
};
use mediapm_test_support::stub_tool_path;
use serde_json::json;

use crate::config::MediaPmDocument;
use crate::config::output_types::OutputVariantValue;
use crate::config::source_types::{MediaSourceSpec, MediaStep, MediaStepTool};
use crate::tools::workflows::{
    build_media_workflow_plan_with_limits, ffmpeg::ffmpeg_input_content_name,
    managed_workflow_name, resolve_ffmpeg_slot_limits,
};

/// The media id the synthesized workflow is named after.
const MEDIA_ID: &str = "tag-a";

/// The name the apply step gives the file it writes, and the capture this test
/// reads back.
const APPLY_OUTPUT_NAME: &str = "primary";

/// The source media bytes the apply step is handed. The stub never decodes
/// them: it has to find the file the step's input staged, nothing more.
const SOURCE_MEDIA_BYTES: &[u8] = b"source media bytes";

/// Builds the media-tagger step's config document over one staged source hash.
///
/// The step is the whole media entry's chain, so its input variant is the media
/// source itself and the synthesizer binds the apply step's source input to
/// `${external_data.<hash>}` rather than to a preceding step.
fn media_document(source_hash: Hash) -> MediaPmDocument {
    let output_variant = serde_json::from_value::<OutputVariantValue>(json!({
        "kind": "output_content",
        "save": true,
    }))
    .expect("the generic output variant shape must decode");
    MediaPmDocument {
        media: BTreeMap::from([(
            MEDIA_ID.to_string(),
            MediaSourceSpec {
                description: String::new(),
                variant_hashes: BTreeMap::from([("default".to_string(), source_hash.to_string())]),
                steps: vec![MediaStep {
                    tool: MediaStepTool::MediaTagger,
                    input_variants: vec!["default".to_string()],
                    output_variants: BTreeMap::from([("tagged".to_string(), output_variant)]),
                    options: BTreeMap::new(),
                }],
                ..MediaSourceSpec::default()
            },
        )]),
        ..MediaPmDocument::default()
    }
}

/// A generated-document tool entry that exists only to be resolved by name.
///
/// The planner looks both managed tools up while it synthesizes the chain; it
/// reads neither tool's command, which this test supplies separately.
fn resolvable_tool(name: &str) -> ToolSpec {
    ToolSpec {
        version: None,
        kind: ToolKindSpec::default(),
        name: name.to_string(),
        inputs: BTreeMap::new(),
        default_inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
        runtime: ToolRuntime::default(),
    }
}

/// The generated document the planner resolves `media-tagger` and `ffmpeg` in.
fn generated_document() -> NickelDocument {
    NickelDocument {
        tools: BTreeMap::from([
            ("media-tagger@stub".to_string(), resolvable_tool("media-tagger")),
            ("ffmpeg@stub".to_string(), resolvable_tool("ffmpeg")),
            (
                format!("{}@stub", crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID),
                resolvable_tool(crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID),
            ),
        ]),
        ..NickelDocument::default()
    }
}

/// An executable tool spec that runs `stub` with `arguments`.
///
/// The command is a template, so `${inputs.<name>}` reaches the stub as the
/// value the step's input resolved to — the same mechanism the real presets use.
fn stub_tool(
    name: &str,
    stub: &std::path::Path,
    arguments: &[&str],
    inputs: &[(&str, ToolInputKind)],
) -> ToolSpec {
    ToolSpec {
        version: None,
        kind: ToolKindSpec::Executable {
            command: std::iter::once(stub.display().to_string())
                .chain(arguments.iter().map(|argument| (*argument).to_string()))
                .collect(),
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: name.to_string(),
        inputs: inputs
            .iter()
            .map(|(name, kind)| {
                ((*name).to_string(), ToolInputSpec { kind: *kind, required: false })
            })
            .collect(),
        default_inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
        runtime: ToolRuntime::default(),
    }
}

/// The synthesized remux step runs, consumes source content, and records an output.
///
/// The user-level guarantee: a remuxed file is produced by the ffmpeg step the
/// synthesis emitted, receiving the source content as its input. The stub reads
/// the first `-i` and writes the last argument, which the template's single
/// output slot makes the step's own `output_path_0`. The captured bytes are
/// therefore the source content that reached the step.
#[tokio::test]
async fn the_synthesized_apply_step_consumes_the_source_content() {
    let workspace = mediapm_utils::temp::output_dir().expect("artifact dir");
    let conductor = Conductor::new(
        RuntimeStoragePaths::new(workspace.path()),
        mediapm_cas::InMemoryCas::new(),
        ResolvedSecretMode::Unkeyed,
        None,
    );

    let source_hash = conductor
        .cas()
        .put(Bytes::from_static(SOURCE_MEDIA_BYTES))
        .await
        .expect("the source bytes must be storable");

    let document = media_document(source_hash);
    let generated = generated_document();
    let plan = build_media_workflow_plan_with_limits(
        &document,
        &generated,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        resolve_ffmpeg_slot_limits(&document),
        workspace.path(),
        &super::StepPinning::default(),
    )
    .expect("the plan must synthesize");
    let steps = &plan.workflows[&managed_workflow_name(MEDIA_ID)].steps;
    let apply_step = steps.get(1).expect("an apply step").clone();
    assert_eq!(apply_step.tool, "ffmpeg", "the apply step runs the ffmpeg dependency");
    assert_eq!(
        apply_step.inputs.get(&ffmpeg_input_content_name(0)).and_then(|b| match b {
            mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
            mediapm_conductor::InputBinding::Vec(_) => None,
        }),
        Some(format!("${{external_data.{source_hash}}}").as_str()),
        "the source input is the media's own variant",
    );

    let stub = stub_tool_path();
    let doc = remux_document(&apply_step, source_hash, &stub);
    std::fs::write(workspace.path().join("conductor.ncl"), encode_document(doc).expect("encode"))
        .expect("write the conductor document");

    let summary = conductor
        .run_workflow("default", RunWorkflowOptions::default())
        .await
        .expect("the apply step must run");
    assert_eq!(
        (summary.executed_steps, summary.cached_steps, summary.failed_steps),
        (1, 0, 0),
        "the remux step runs once and succeeds: {summary:?}",
    );
    assert_eq!(
        captured_primary(&conductor).await.as_ref(),
        SOURCE_MEDIA_BYTES,
        "the captured output must be the source content the step received",
    );

    conductor.shutdown().await.expect("conductor shutdown");
}

/// The conductor document the run executes.
///
/// The apply step is the synthesized one, unmodified. The ffmpeg template is
/// hand-written to put the source input first so the stub copies it to the
/// declared output path.
fn remux_document(
    apply_step: &WorkflowStepSpec,
    source_hash: Hash,
    stub: &std::path::Path,
) -> NickelDocument {
    let mut doc = NickelDocument {
        tools: BTreeMap::from([(
            "ffmpeg".to_string(),
            stub_tool(
                "ffmpeg",
                stub,
                &[
                    "--mode",
                    "copy",
                    "-i",
                    "${inputs.input_content_0:file(inputs/input-0.bin)}",
                    "${inputs.output_path_0}",
                ],
                &[
                    ("input_content_0", ToolInputKind::Content),
                    ("output_path_0", ToolInputKind::String),
                    ("leading_args", ToolInputKind::StringList),
                    ("trailing_args", ToolInputKind::StringList),
                    ("codec_copy", ToolInputKind::String),
                    ("vn", ToolInputKind::String),
                ],
            ),
        )]),
        workflows: vec![WorkflowSpec {
            name: "default".to_string(),
            display_name: None,
            description: None,
            impure: false,
            steps: vec![apply_step.clone()],
        }],
        ..NickelDocument::default()
    };
    doc.external_data.insert(
        source_hash,
        ExternalDataEntry { description: None, save_mode: OutputSaveMode::Saved },
    );
    doc
}

/// Reads back the bytes the apply step recorded under its `primary` capture.
///
/// The instance is found by the capture name rather than by tool, because the
/// producer step also writes a captured output and the two runs share one
/// instance map.
async fn captured_primary<C>(conductor: &Conductor<C>) -> bytes::Bytes
where
    C: CasApi + mediapm_cas::CasMaintenanceApi + mediapm_cas::ConstraintApi + Send + Sync + 'static,
{
    let state = conductor.get_state().expect("the run must record state");
    let instance = state
        .tool_call_instances
        .values()
        .find(|instance| instance.outputs.contains_key(APPLY_OUTPUT_NAME))
        .expect("the apply step must record its captured output");
    let captured = instance.outputs.get(APPLY_OUTPUT_NAME).expect("primary output");
    conductor
        .cas()
        .get(captured.hash_nk.expect("captured output must have a hash"))
        .await
        .expect("the captured output must be in the store")
}

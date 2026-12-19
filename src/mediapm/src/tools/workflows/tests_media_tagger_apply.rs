//! Hermetic execution of the media-tagger writer (apply) step.
//!
//! This module runs the **synthesized** writer step — the step a sync writes,
//! not a hand-built copy of it — against the workspace's stub tool, proving the
//! wiring: the source content reaches the step as an input, the step's command
//! runs, and its declared capture records an output.
//!
//! The metadata step's own tagging is covered by the media-tagger suite; this
//! module covers the writer half of the two-step synthesis, which is a
//! `media-tag-edit` step on the original source media.
//!
//! The executed copy changes two tool-owned details the stub cannot reproduce:
//! its output capture is the sandbox-root `tagged` file (the stub cannot create
//! the `output/` directory the real tool creates), and the cover-art input is
//! dropped (a stub produces no folder artifact). The plan assertions below pin
//! the synthesized step's real capture and cover-art binding.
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
    Conductor, ExternalDataEntry, NickelDocument, OutputCaptureSpec, OutputSaveMode,
    RuntimeStoragePaths, SaveMode, ToolInputKind, ToolInputSpec, ToolKindSpec, ToolRuntime,
    ToolSpec, WorkflowSpec, WorkflowStepSpec, config::CaptureKind,
    config::versions::encode_document, instance_key_secret::ResolvedSecretMode,
};
use mediapm_test_support::stub_tool_path;
use serde_json::json;

use crate::config::MediaPmDocument;
use crate::config::output_types::OutputVariantValue;
use crate::config::source_types::{MediaSourceSpec, MediaStep, MediaStepTool};
use crate::tools::workflows::{
    build_media_workflow_plan_with_limits, managed_workflow_name, resolve_ffmpeg_slot_limits,
};

/// The media id the synthesized workflow is named after.
const MEDIA_ID: &str = "tag-a";

/// The name the writer step gives the file it writes, and the capture this test
/// reads back.
const WRITER_OUTPUT_NAME: &str = "content";

/// The source media bytes the writer step is handed. The stub never decodes
/// them: it has to find the file the step's input staged, nothing more.
const SOURCE_MEDIA_BYTES: &[u8] = b"source media bytes";

/// Builds the media-tagger step's config document over one staged source hash.
///
/// The step is the whole media entry's chain, so its input variant is the media
/// source itself and the synthesizer binds the metadata and writer steps to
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

/// The generated document the planner resolves `media-tagger` and
/// `media-tag-edit` in.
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

/// The synthesized writer step runs, consumes the source content, and records an output.
///
/// The user-level guarantee: the writer is the `media-tag-edit` step the
/// synthesis emitted, it receives the original source media as its content
/// input (no remux in between), and its capture records the bytes it wrote. A
/// metadata stub step with the synthesized id stands in for the tagger so the
/// writer's real cross-step bindings resolve unchanged.
#[expect(
    clippy::too_many_lines,
    reason = "the test keeps plan assertions, the stand-in metadata step, and the stub tool specs together so the executed wiring stays readable in one place"
)]
#[tokio::test]
async fn the_synthesized_writer_step_consumes_the_source_content() {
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
    assert_eq!(steps.len(), 2, "the tagger chain is metadata plus writer: {steps:?}");
    let writer_step = steps.get(1).expect("a writer step").clone();
    assert!(
        writer_step.tool.starts_with("media-tag-edit"),
        "the writer step runs the media-tag-edit dependency, got {}",
        writer_step.tool
    );
    assert_eq!(
        writer_step.inputs.get("input_content").and_then(|b| match b {
            mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
            mediapm_conductor::InputBinding::Vec(_) => None,
        }),
        Some(format!("${{external_data.{source_hash}}}").as_str()),
        "the writer's content input is the media's own variant, not a remux output",
    );
    assert!(
        writer_step.inputs.contains_key("cover_art_content"),
        "the synthesized writer binds the metadata step's cover-art folder",
    );
    assert_eq!(
        writer_step.outputs[WRITER_OUTPUT_NAME].capture.to_token(),
        "file:output/tagged",
        "the synthesized writer captures the tool's source-extension output file",
    );
    let metadata_step_id =
        writer_step.depends_on.first().expect("the writer depends on the metadata step").clone();

    let stub = stub_tool_path();
    let metadata_step = WorkflowStepSpec {
        id: metadata_step_id,
        tool: "metadata-stub".to_string(),
        inputs: BTreeMap::new(),
        depends_on: Vec::new(),
        outputs: BTreeMap::from([(
            "content".to_string(),
            OutputCaptureSpec {
                name: "content".to_string(),
                capture: CaptureKind::parse_token("file:ffmeta").expect("valid metadata capture"),
                save: SaveMode::True,
                allow_empty: false,
            },
        )]),
        runtime: None,
    };
    // The stub writes at the sandbox root and produces no report, so the
    // executed copy captures only `tagged` there; the real captures are
    // asserted above.
    let writer_tool_key = writer_step.tool.clone();
    let mut writer_step = writer_step;
    writer_step.inputs.remove("cover_art_content");
    writer_step.outputs = BTreeMap::from([(
        WRITER_OUTPUT_NAME.to_string(),
        OutputCaptureSpec {
            name: WRITER_OUTPUT_NAME.to_string(),
            capture: CaptureKind::parse_token("file:tagged").expect("valid writer capture"),
            save: SaveMode::True,
            allow_empty: false,
        },
    )]);

    let metadata_stub = stub_tool(
        "metadata-stub",
        &stub,
        &["--mode", "echo", "--output", "ffmeta", "artist=NewArtist"],
        &[],
    );
    let writer_stub = stub_tool(
        "media-tag-edit",
        &stub,
        &[
            "--mode",
            "copy",
            "-i",
            "${inputs.input_content:file(inputs/input-0.bin)}",
            "--ffmetadata",
            "${inputs.ffmetadata_content:file(inputs/ffmetadata)}",
            "tagged",
        ],
        &[
            ("input_content", ToolInputKind::Content),
            ("ffmetadata_content", ToolInputKind::String),
            ("delete_tags", ToolInputKind::String),
            ("delete_stream_tags", ToolInputKind::String),
        ],
    );

    let mut doc = NickelDocument {
        tools: BTreeMap::from([
            ("metadata-stub".to_string(), metadata_stub),
            (writer_tool_key, writer_stub),
        ]),
        workflows: vec![WorkflowSpec {
            name: "default".to_string(),
            display_name: None,
            description: None,
            impure: false,
            steps: vec![metadata_step, writer_step],
        }],
        ..NickelDocument::default()
    };
    doc.external_data.insert(
        source_hash,
        ExternalDataEntry { description: None, save_mode: OutputSaveMode::Saved },
    );
    std::fs::write(workspace.path().join("conductor.ncl"), encode_document(doc).expect("encode"))
        .expect("write the conductor document");

    let summary = conductor
        .run_workflow("default", RunWorkflowOptions::default())
        .await
        .expect("the writer step must run");
    assert_eq!(
        (summary.executed_steps, summary.cached_steps, summary.failed_steps),
        (2, 0, 0),
        "the metadata stub and the writer each run once and succeed: {summary:?}",
    );
    assert_eq!(
        captured_writer_output(&conductor).await.as_ref(),
        SOURCE_MEDIA_BYTES,
        "the captured output must be the source content the step received",
    );

    conductor.shutdown().await.expect("conductor shutdown");
}

/// Reads back the bytes the writer step recorded under its `content` capture.
async fn captured_writer_output<C>(conductor: &Conductor<C>) -> bytes::Bytes
where
    C: CasApi + mediapm_cas::CasMaintenanceApi + mediapm_cas::ConstraintApi + Send + Sync + 'static,
{
    let state = conductor.get_state().expect("the run must record state");
    let instance = state
        .tool_call_instances
        .values()
        .find(|instance| instance.outputs.contains_key(WRITER_OUTPUT_NAME))
        .expect("the writer step must record its captured output");
    let captured = instance.outputs.get(WRITER_OUTPUT_NAME).expect("writer output");
    conductor
        .cas()
        .get(captured.hash_nk.expect("captured output must have a hash"))
        .await
        .expect("the captured output must be in the store")
}

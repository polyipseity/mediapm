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

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use mediapm_cas::{CasApi, Hash};
use mediapm_conductor::api::RunWorkflowOptions;
use mediapm_conductor::{
    CapturedOutput, Conductor, ConductorState, DerivedHash, ExternalDataEntry,
    INSTANCE_KEY_VERSION, NickelDocument, OutputCaptureSpec, OutputSaveMode, RuntimeStoragePaths,
    SaveMode, StepRef, ToolCallInstance, ToolInputKind, ToolInputSpec, ToolKindSpec, ToolRuntime,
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

/// Name of the workflow the executed document declares.
const EXECUTED_WORKFLOW_NAME: &str = "default";

/// The ffmetadata payload the stand-in metadata step writes.
const METADATA_PAYLOAD: &[u8] = b"artist=NewArtist";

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
        media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            MEDIA_ID.to_string(),
            MediaSourceSpec {
                description: mediapm_utils::Value::Raw::Stated(String::new()),
                variant_hashes: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                    "default".to_string(),
                    source_hash.to_string(),
                )])),
                steps: mediapm_utils::Value::Raw::Stated(vec![MediaStep {
                    tool: MediaStepTool::MediaTagger,
                    input_variants: mediapm_utils::Value::Raw::Stated(vec!["default".to_string()]),
                    output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                        "tagged".to_string(),
                        output_variant,
                    )])),
                    options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                }]),
                ..MediaSourceSpec::default()
            },
        )])),
        ..MediaPmDocument::default()
    }
}

/// A generated-document tool entry that exists only to be resolved by name.
///
/// The planner looks both managed tools up while it synthesizes the chain; it
/// reads neither tool's command, which this test supplies separately.
fn resolvable_tool(name: &str) -> ToolSpec {
    ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        kind: ToolKindSpec::default(),
        name: name.to_string(),
        inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        default_inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        outputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        runtime: mediapm_utils::Value::Resolved::Default(ToolRuntime::default()),
    }
}

/// The generated document the planner resolves `media-tagger` and
/// `media-tag-edit` in.
fn generated_document() -> NickelDocument {
    NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
            ("media-tagger@stub".to_string(), resolvable_tool("media-tagger")),
            ("ffmpeg@stub".to_string(), resolvable_tool("ffmpeg")),
            (
                format!("{}@stub", crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID),
                resolvable_tool(crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID),
            ),
        ])),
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
        version: mediapm_utils::Value::Resolved::Default(None),
        kind: ToolKindSpec::Executable {
            command: std::iter::once(stub.display().to_string())
                .chain(arguments.iter().map(|argument| (*argument).to_string()))
                .collect(),
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: name.to_string(),
        inputs: mediapm_utils::Value::Resolved::Explicit(
            inputs
                .iter()
                .map(|(name, kind)| {
                    (
                        (*name).to_string(),
                        ToolInputSpec {
                            kind: mediapm_utils::Value::Resolved::Explicit(*kind),
                            required: mediapm_utils::Value::Resolved::Default(false),
                        },
                    )
                })
                .collect(),
        ),
        default_inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        outputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        runtime: mediapm_utils::Value::Resolved::Default(ToolRuntime::default()),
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
    assert_eq!(steps.value().len(), 2, "the tagger chain is metadata plus writer: {steps:?}");
    let writer_step = steps.value().get(1).expect("a writer step").clone();
    assert!(
        writer_step.tool.starts_with("media-tag-edit"),
        "the writer step runs the media-tag-edit dependency, got {}",
        writer_step.tool
    );
    assert_eq!(
        writer_step.inputs.value().get("input_content").and_then(|b| match b {
            mediapm_conductor::InputBinding::String(s) => Some(s.as_str()),
            mediapm_conductor::InputBinding::Vec(_) => None,
        }),
        Some(format!("${{external_data.{source_hash}}}").as_str()),
        "the writer's content input is the media's own variant, not a remux output",
    );
    assert!(
        writer_step.inputs.value().contains_key("cover_art_content"),
        "the synthesized writer binds the metadata step's cover-art folder",
    );
    assert_eq!(
        writer_step.outputs.value()[WRITER_OUTPUT_NAME].capture.to_token(),
        "file:output/tagged",
        "the synthesized writer captures the tool's source-extension output file",
    );
    let metadata_step_id = writer_step
        .depends_on
        .value()
        .first()
        .expect("the writer depends on the metadata step")
        .clone();
    let writer_step_id = writer_step.id.clone();

    let stub = stub_tool_path();
    let metadata_step = WorkflowStepSpec {
        id: metadata_step_id.clone(),
        tool: "metadata-stub".to_string(),
        inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        depends_on: mediapm_utils::Value::Resolved::Default(Vec::new()),
        outputs: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "content".to_string(),
            OutputCaptureSpec {
                name: "content".to_string(),
                capture: CaptureKind::parse_token("file:ffmeta").expect("valid metadata capture"),
                save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
                allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
            },
        )])),
        runtime: mediapm_utils::Value::Resolved::Explicit(None),
    };
    // The stub writes at the sandbox root and produces no report, so the
    // executed copy captures only `tagged` there; the real captures are
    // asserted above.
    let writer_tool_key = writer_step.tool.clone();
    let mut writer_step = writer_step;
    writer_step.inputs.value_mut().remove("cover_art_content");
    writer_step.outputs = mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
        WRITER_OUTPUT_NAME.to_string(),
        OutputCaptureSpec {
            name: WRITER_OUTPUT_NAME.to_string(),
            capture: CaptureKind::parse_token("file:tagged").expect("valid writer capture"),
            save: mediapm_utils::Value::Resolved::Explicit(SaveMode::True),
            allow_empty: mediapm_utils::Value::Resolved::Explicit(false),
        },
    )]));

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
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
            ("metadata-stub".to_string(), metadata_stub),
            (writer_tool_key, writer_stub),
        ])),
        workflows: mediapm_utils::Value::Resolved::Explicit(vec![WorkflowSpec {
            name: "default".to_string(),
            display_name: mediapm_utils::Value::Resolved::Explicit(None),
            description: mediapm_utils::Value::Resolved::Default(None),
            steps: mediapm_utils::Value::Resolved::Explicit(vec![metadata_step, writer_step]),
        }]),
        ..NickelDocument::default()
    };
    doc.external_data.value_mut().insert(
        source_hash,
        ExternalDataEntry {
            description: mediapm_utils::Value::Resolved::Default(None),
            save_mode: mediapm_utils::Value::Resolved::Explicit(OutputSaveMode::Saved),
        },
    );
    std::fs::write(workspace.path().join("conductor.ncl"), encode_document(doc).expect("encode"))
        .expect("write the conductor document");

    let summary = conductor
        .run_workflow(EXECUTED_WORKFLOW_NAME, RunWorkflowOptions::default())
        .await
        .expect("the writer step must run");
    assert_eq!(
        (summary.executed_steps, summary.cached_steps, summary.failed_steps),
        (2, 0, 0),
        "the metadata stub and the writer each run once and succeed: {summary:?}",
    );
    assert_eq!(
        captured_writer_output(&conductor, EXECUTED_WORKFLOW_NAME, &writer_step_id).await.as_ref(),
        SOURCE_MEDIA_BYTES,
        "the captured output must be the source content the step received",
    );
    // Both steps capture an output named `content`; the metadata step's copy is
    // the ffmetadata payload, so a lookup by output name alone cannot tell them
    // apart and this asserts the two really do differ.
    let state = conductor.get_state().expect("the run must record state");
    let metadata =
        captured_output(&state, EXECUTED_WORKFLOW_NAME, &metadata_step_id, WRITER_OUTPUT_NAME);
    assert_eq!(
        conductor
            .cas()
            .get(metadata.hash_nk.expect("metadata output must have a hash"))
            .await
            .expect("the metadata output must be in the store")
            .as_ref(),
        METADATA_PAYLOAD,
        "the metadata step records its own `content` output, distinct from the writer's",
    );

    conductor.shutdown().await.expect("conductor shutdown");
}

/// Selects the capture one step recorded, by step identity rather than by name.
///
/// The conductor's `step_instances` map is the authoritative workflow -> step ->
/// instance pairing (the materializer reads it the same way), so this cannot
/// confuse two steps that happen to share an output name.
fn captured_output<'a>(
    state: &'a ConductorState,
    workflow_id: &str,
    step_id: &str,
    output_name: &str,
) -> &'a CapturedOutput {
    let instance_key =
        state.step_instances.get(workflow_id).and_then(|steps| steps.get(step_id)).unwrap_or_else(
            || panic!("step '{workflow_id}/{step_id}' must be recorded in step_instances"),
        );
    state
        .tool_call_instances
        .get(instance_key)
        .and_then(|instance| instance.outputs.get(output_name))
        .unwrap_or_else(|| {
            panic!("step '{workflow_id}/{step_id}' must record output '{output_name}'")
        })
}

/// Reads back the bytes the writer step recorded under its `content` capture.
async fn captured_writer_output<C>(
    conductor: &Conductor<C>,
    workflow_id: &str,
    writer_step_id: &str,
) -> bytes::Bytes
where
    C: CasApi + mediapm_cas::CasMaintenanceApi + mediapm_cas::ConstraintApi + Send + Sync + 'static,
{
    let state = conductor.get_state().expect("the run must record state");
    let captured = captured_output(&state, workflow_id, writer_step_id, WRITER_OUTPUT_NAME);
    conductor
        .cas()
        .get(captured.hash_nk.expect("captured output must have a hash"))
        .await
        .expect("the captured output must be in the store")
}

/// One recorded instance whose `content` capture holds `output_hash`.
///
/// `capture` is the token the real step captures, so a decoy mirrors the shape
/// of the step it stands in for rather than reusing the writer's token.
fn stub_instance(step_id: &str, output_hash: Hash, capture: &str) -> ToolCallInstance {
    let timestamp = mediapm_utils::Timestamp::from_unix_nanos(0);
    ToolCallInstance {
        key_version: INSTANCE_KEY_VERSION,
        attempted_key_version_nk: INSTANCE_KEY_VERSION,
        tool_call_id: "stub".to_string(),
        command_args: Vec::new(),
        env_vars_ck: BTreeMap::new(),
        materialized_inputs: BTreeMap::new(),
        outputs: BTreeMap::from([(
            WRITER_OUTPUT_NAME.to_string(),
            CapturedOutput {
                capture: capture.to_string(),
                hash_nk: Some(output_hash),
                saved_nk: true,
            },
        )]),
        impure_nk: false,
        invalidated_at_nk: None,
        executed_at_nk: timestamp,
        last_referenced_at_nk: timestamp,
        step_ids_nk: BTreeSet::from([StepRef {
            workflow_id: EXECUTED_WORKFLOW_NAME.to_string(),
            step_id: step_id.to_string(),
        }]),
    }
}

/// A capture is resolved by the step that recorded it, not by its output name.
///
/// The metadata step and the writer both capture an output named `content`, so
/// a name-only scan over `tool_call_instances` is ambiguous: which instance it
/// finds depends on instance-key order, which differs across platforms and
/// builds. This drives the same `captured_writer_output` the integration test
/// uses, with the metadata instance under the smaller key (the order a
/// name-only scan visits first), so a lookup that stops being step-scoped fails
/// here rather than passing by luck.
#[tokio::test]
async fn a_shared_output_name_is_resolved_by_step_identity() {
    let workspace = mediapm_utils::temp::output_dir().expect("artifact dir");
    let conductor = Conductor::new(
        RuntimeStoragePaths::new(workspace.path()),
        mediapm_cas::InMemoryCas::new(),
        ResolvedSecretMode::Unkeyed,
        None,
    );
    let writer_hash = conductor
        .cas()
        .put(Bytes::from_static(SOURCE_MEDIA_BYTES))
        .await
        .expect("the writer bytes must be storable");
    let metadata_step_id = "4.1/media-tagger/video/metadata";
    let writer_step_id = "4.2/media-tagger/video/apply";
    let first = DerivedHash::Unkeyed(Hash::from_content(b"instance-a"));
    let second = DerivedHash::Unkeyed(Hash::from_content(b"instance-b"));
    let (metadata_key, writer_key) = if first < second { (first, second) } else { (second, first) };
    let mut state = ConductorState::new_empty();
    state.tool_call_instances.insert(
        metadata_key,
        stub_instance(metadata_step_id, Hash::from_content(METADATA_PAYLOAD), "file:ffmeta"),
    );
    state
        .tool_call_instances
        .insert(writer_key, stub_instance(writer_step_id, writer_hash, "file:tagged"));
    state.step_instances.insert(
        EXECUTED_WORKFLOW_NAME.to_string(),
        BTreeMap::from([
            (metadata_step_id.to_string(), metadata_key),
            (writer_step_id.to_string(), writer_key),
        ]),
    );
    conductor.replace_resolved_state(state).expect("the state must be installable");
    assert_eq!(
        captured_writer_output(&conductor, EXECUTED_WORKFLOW_NAME, writer_step_id).await.as_ref(),
        SOURCE_MEDIA_BYTES,
        "the writer's own capture must win over an earlier instance with the same output name",
    );
    conductor.shutdown().await.expect("conductor shutdown");
}

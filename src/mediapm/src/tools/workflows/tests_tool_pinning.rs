//! Focused tests for R38-R41 workflow step tool pinning.

#![expect(clippy::indexing_slicing, reason = "test assertions use infallible patterns for clarity")]

use std::collections::{BTreeMap, BTreeSet};

use mediapm_conductor::config::ToolKindSpec;
use mediapm_conductor::{NickelDocument, ToolRuntime, ToolSpec, WorkflowSpec, WorkflowStepSpec};

use super::{
    ReuseEvidence, StepPinning, apply_step_tool_pinning, cleanup_legacy_tool_entries, pin_step_tool,
};
use crate::conductor_bridge::sync::managed_tool_key;

fn tool_spec(name: &str, content_map_entries: &[(&str, &str)]) -> ToolSpec {
    ToolSpec {
        kind: ToolKindSpec::Executable {
            command: vec![name.to_string()],
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        name: name.to_string(),
        version: mediapm_utils::Value::Resolved::Default(None),
        inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        default_inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        outputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(
                content_map_entries
                    .iter()
                    .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                    .collect(),
            ),
            ..ToolRuntime::default()
        }),
    }
}

fn doc_with_tools(entries: Vec<(&str, ToolSpec)>) -> NickelDocument {
    let mut tools = BTreeMap::new();
    for (key, spec) in entries {
        tools.insert(key.to_string(), spec);
    }
    NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(tools),
        ..NickelDocument::default()
    }
}

fn step(id: &str, tool: &str) -> WorkflowStepSpec {
    WorkflowStepSpec {
        id: id.to_string(),
        tool: tool.to_string(),
        inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        outputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
        runtime: mediapm_utils::Value::Resolved::Explicit(None),
        depends_on: mediapm_utils::Value::Resolved::Default(Vec::new()),
    }
}

fn step_with_input(id: &str, tool: &str, key: &str, value: &str) -> WorkflowStepSpec {
    let mut s = step(id, tool);
    s.inputs
        .value_mut()
        .insert(key.to_string(), mediapm_conductor::InputBinding::String(value.to_string()));
    s
}

fn workflow(name: &str, steps: Vec<WorkflowStepSpec>) -> WorkflowSpec {
    WorkflowSpec {
        name: name.to_string(),
        description: mediapm_utils::Value::Resolved::Default(None),
        display_name: mediapm_utils::Value::Resolved::Default(None),
        steps: mediapm_utils::Value::Resolved::Explicit(steps),
    }
}

#[test]
fn reuse_keeps_the_old_tool_and_a_changed_step_takes_the_active_one() {
    let old = managed_tool_key("ffmpeg", "blake3:old");
    let active = managed_tool_key("ffmpeg", "blake3:new");

    let mut old_spec = tool_spec(&old, &[("bin/ffmpeg", "h-old")]);
    old_spec.name = old.clone();
    let mut active_spec = tool_spec(&active, &[("bin/ffmpeg", "h-new")]);
    active_spec.name = active.clone();
    let doc = doc_with_tools(vec![(&old, old_spec), (&active, active_spec)]);

    let previous = workflow(
        "mediapm.media.m1",
        vec![
            step("2.1/ffmpeg/media/transcode", &old),
            step_with_input("2.2/ffmpeg/media/transcode", &old, "k", "old"),
        ],
    );
    let mut current = workflow(
        "mediapm.media.m1",
        vec![
            step("2.1/ffmpeg/media/transcode", &active),
            step_with_input("2.2/ffmpeg/media/transcode", &active, "k", "changed"),
        ],
    );

    let pinning = StepPinning {
        previous_workflows: BTreeMap::from([(previous.name.clone(), previous)]),
        repin_tools: false,
        invalidated_steps: BTreeSet::new(),
        reuse_evidence: ReuseEvidence::test_reusable(
            "mediapm.media.m1",
            "2.1/ffmpeg/media/transcode",
            &old,
            std::iter::empty::<String>(),
        ),
    };
    apply_step_tool_pinning(&mut current, &doc, &pinning);

    assert_eq!(
        current.steps.value()[0].tool,
        old,
        "unchanged step must keep the old tool id when reuse is proven"
    );
    assert_eq!(
        current.steps.value()[1].tool,
        active,
        "changed step must take the active deployment"
    );
}

#[test]
fn repin_sets_every_step_to_the_active_deployment() {
    let old = managed_tool_key("ffmpeg", "blake3:old");
    let active = managed_tool_key("ffmpeg", "blake3:new");

    let mut old_spec = tool_spec(&old, &[("bin/ffmpeg", "h-old")]);
    old_spec.name = old.clone();
    let mut active_spec = tool_spec(&active, &[("bin/ffmpeg", "h-new")]);
    active_spec.name = active.clone();
    let doc = doc_with_tools(vec![(&old, old_spec), (&active, active_spec)]);

    let previous = workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &old)]);
    let mut current =
        workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &active)]);

    let pinning = StepPinning {
        previous_workflows: BTreeMap::from([(previous.name.clone(), previous)]),
        repin_tools: true,
        invalidated_steps: BTreeSet::new(),
        reuse_evidence: ReuseEvidence::default(),
    };
    apply_step_tool_pinning(&mut current, &doc, &pinning);

    assert_eq!(current.steps.value()[0].tool, active);
}

#[test]
fn repin_rewrites_a_legacy_id_step_to_the_prefixed_active_id() {
    let legacy = "ffmpeg@blake3:old".to_string();
    let active = managed_tool_key("ffmpeg", "blake3:new");

    let mut legacy_spec = tool_spec(&legacy, &[("bin/ffmpeg", "h-old")]);
    legacy_spec.name = "ffmpeg".to_string();
    let mut active_spec = tool_spec(&active, &[("bin/ffmpeg", "h-new")]);
    active_spec.name = active.clone();
    let doc = doc_with_tools(vec![(&legacy, legacy_spec), (&active, active_spec)]);

    let previous = workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &legacy)]);
    let mut current =
        workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &active)]);

    let pinning = StepPinning {
        previous_workflows: BTreeMap::from([(previous.name.clone(), previous)]),
        repin_tools: true,
        invalidated_steps: BTreeSet::new(),
        reuse_evidence: ReuseEvidence::default(),
    };
    apply_step_tool_pinning(&mut current, &doc, &pinning);

    assert_eq!(current.steps.value()[0].tool, active);
}

#[test]
fn legacy_migration_keeps_a_referenced_legacy_id_and_drops_unreferenced_one() {
    let legacy = "ffmpeg@blake3:old".to_string();
    let prefixed_same = managed_tool_key("ffmpeg", "blake3:old");
    let mut legacy_spec = tool_spec(&legacy, &[("bin/ffmpeg", "h-old")]);
    legacy_spec.name = "ffmpeg".to_string();
    let mut prefixed_spec = tool_spec(&prefixed_same, &[("bin/ffmpeg", "h-old")]);
    prefixed_spec.name = prefixed_same.clone();

    // A referenced legacy entry (same deployment as prefixed) must be kept with
    // empty content_map so exact-key resolution still works.
    let mut doc = doc_with_tools(vec![
        (&legacy, legacy_spec.clone()),
        (&prefixed_same, prefixed_spec.clone()),
    ]);
    doc.workflows
        .value_mut()
        .push(workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &legacy)]));
    cleanup_legacy_tool_entries(&mut doc);
    assert!(doc.tools.value().contains_key(&legacy), "referenced legacy key must remain");
    assert!(
        doc.tools.value()[&legacy].runtime.value().content_map.value().is_empty(),
        "same-deployment referenced legacy map must be emptied"
    );
    assert!(doc.tools.value().contains_key(&prefixed_same));

    // An unreferenced legacy entry must be dropped.
    let mut doc2 = doc_with_tools(vec![(&legacy, legacy_spec), (&prefixed_same, prefixed_spec)]);
    doc2.workflows.value_mut().push(workflow(
        "mediapm.media.m1",
        vec![step("2.1/ffmpeg/media/transcode", &prefixed_same)],
    ));
    cleanup_legacy_tool_entries(&mut doc2);
    assert!(!doc2.tools.value().contains_key(&legacy), "unreferenced legacy key must be dropped");
    assert!(doc2.tools.value().contains_key(&prefixed_same));
}

#[test]
fn invalidated_step_is_not_kept_on_old_tool() {
    let old = managed_tool_key("ffmpeg", "blake3:old");
    let active = managed_tool_key("ffmpeg", "blake3:new");

    let mut old_spec = tool_spec(&old, &[("bin/ffmpeg", "h-old")]);
    old_spec.name = old.clone();
    let mut active_spec = tool_spec(&active, &[("bin/ffmpeg", "h-new")]);
    active_spec.name = active.clone();
    let doc = doc_with_tools(vec![(&old, old_spec), (&active, active_spec)]);

    let previous = workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &old)]);
    let mut current =
        workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &active)]);

    let pinning = StepPinning {
        previous_workflows: BTreeMap::from([(previous.name.clone(), previous)]),
        repin_tools: false,
        invalidated_steps: BTreeSet::from([(
            "mediapm.media.m1".to_string(),
            "2.1/ffmpeg/media/transcode".to_string(),
        )]),
        reuse_evidence: ReuseEvidence::default(),
    };
    apply_step_tool_pinning(&mut current, &doc, &pinning);

    assert_eq!(
        current.steps.value()[0].tool,
        active,
        "invalidated step must be pinned to active (must-run)"
    );
}

#[test]
fn unchanged_non_invalidated_step_without_reuse_evidence_takes_active() {
    let old = managed_tool_key("ffmpeg", "blake3:old");
    let active = managed_tool_key("ffmpeg", "blake3:new");

    let mut old_spec = tool_spec(&old, &[("bin/ffmpeg", "h-old")]);
    old_spec.name = old.clone();
    let mut active_spec = tool_spec(&active, &[("bin/ffmpeg", "h-new")]);
    active_spec.name = active.clone();
    let doc = doc_with_tools(vec![(&old, old_spec), (&active, active_spec)]);

    let previous = workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &old)]);
    let mut current =
        workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &active)]);

    // No invalidation, unchanged config, previous key exists in doc — but no
    // recorded instance / reuse evidence. R39: missing evidence means take
    // active (would run).
    let pinning = StepPinning {
        previous_workflows: BTreeMap::from([(previous.name.clone(), previous)]),
        repin_tools: false,
        invalidated_steps: BTreeSet::new(),
        reuse_evidence: ReuseEvidence::default(),
    };
    apply_step_tool_pinning(&mut current, &doc, &pinning);

    assert_eq!(
        current.steps.value()[0].tool,
        active,
        "unchanged but non-reusable (missing instance) step must take active"
    );
}

#[test]
fn pin_step_tool_missing_previous_takes_active() {
    let doc = doc_with_tools(vec![]);
    let candidate = step("2.1/ffmpeg/media/transcode", "mediapm.tools.ffmpeg@blake3:new");
    let chosen =
        pin_step_tool(None, "mediapm.tools.ffmpeg@blake3:new", &candidate, &doc, false, false);
    assert_eq!(chosen, "mediapm.tools.ffmpeg@blake3:new");
}

/// Legacy migration (R38 step 7): a reusable step stays on the legacy id across
/// two syncs, and the second sync is byte-identical.
#[test]
fn legacy_migration_reusable_step_stays_on_legacy_id_across_two_syncs() {
    let legacy = "ffmpeg@blake3:same".to_string();
    let prefixed_same = managed_tool_key("ffmpeg", "blake3:same");
    let mut legacy_spec = tool_spec(&legacy, &[("bin/ffmpeg", "h-same")]);
    legacy_spec.name = "ffmpeg".to_string();
    let mut prefixed_spec = tool_spec(&prefixed_same, &[("bin/ffmpeg", "h-same")]);
    prefixed_spec.name = prefixed_same.clone();

    // First sync: previous workflow references the legacy id, synthesis
    // produces the active prefixed id, but the step is reusable so it keeps
    // the legacy id.
    let mut doc = doc_with_tools(vec![
        (&legacy, legacy_spec.clone()),
        (&prefixed_same, prefixed_spec.clone()),
    ]);
    let previous = workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &legacy)]);
    let mut current =
        workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &prefixed_same)]);
    let pinning = StepPinning {
        previous_workflows: BTreeMap::from([(previous.name.clone(), previous.clone())]),
        repin_tools: false,
        invalidated_steps: BTreeSet::new(),
        reuse_evidence: ReuseEvidence::test_reusable(
            "mediapm.media.m1",
            "2.1/ffmpeg/media/transcode",
            &legacy,
            std::iter::empty::<String>(),
        ),
    };
    apply_step_tool_pinning(&mut current, &doc, &pinning);
    assert_eq!(
        current.steps.value()[0].tool,
        legacy,
        "reusable step must keep legacy id on first sync"
    );
    doc.workflows = mediapm_utils::Value::Resolved::Explicit(vec![current.clone()]);
    cleanup_legacy_tool_entries(&mut doc);
    assert!(doc.tools.value().contains_key(&legacy), "referenced legacy entry must remain");
    let after_first = doc.clone();

    // Second sync: same inputs; step stays on legacy id and the document is
    // byte-identical.
    let mut current2 =
        workflow("mediapm.media.m1", vec![step("2.1/ffmpeg/media/transcode", &prefixed_same)]);
    let pinning2 = StepPinning {
        previous_workflows: BTreeMap::from([(previous.name.clone(), current.clone())]),
        repin_tools: false,
        invalidated_steps: BTreeSet::new(),
        reuse_evidence: ReuseEvidence::test_reusable(
            "mediapm.media.m1",
            "2.1/ffmpeg/media/transcode",
            &legacy,
            std::iter::empty::<String>(),
        ),
    };
    apply_step_tool_pinning(&mut current2, &doc, &pinning2);
    assert_eq!(
        current2.steps.value()[0].tool,
        legacy,
        "reusable step must keep legacy id on second sync"
    );
    doc.workflows = mediapm_utils::Value::Resolved::Explicit(vec![current2]);
    cleanup_legacy_tool_entries(&mut doc);
    assert_eq!(
        format!("{doc:#?}"),
        format!("{after_first:#?}"),
        "second sync must be byte-identical"
    );
}

/// A superseded prefixed entry survives two cleanup passes (map cleared, entry
/// resolvable). Cleanup is the workflow-side structural pass.
#[test]
fn superseded_prefixed_entry_survives_two_cleanup_passes() {
    let old = managed_tool_key("ffmpeg", "blake3:old");
    let active = managed_tool_key("ffmpeg", "blake3:new");
    let mut old_spec = tool_spec(&old, &[("bin/ffmpeg", "h-old")]);
    old_spec.name = old.clone();
    let mut active_spec = tool_spec(&active, &[("bin/ffmpeg", "h-new")]);
    active_spec.name = active.clone();

    let mut doc = doc_with_tools(vec![(&old, old_spec), (&active, active_spec)]);
    // A step references the old (superseded) prefixed id.
    doc.workflows = mediapm_utils::Value::Resolved::Explicit(vec![workflow(
        "mediapm.media.m1",
        vec![step("2.1/ffmpeg/media/transcode", &old)],
    )]);

    // cleanup_legacy_tool_entries only acts on unprefixed legacy keys; the
    // superseded prefixed entry is retained by construction (never dropped).
    cleanup_legacy_tool_entries(&mut doc);
    let after_first = doc.clone();
    cleanup_legacy_tool_entries(&mut doc);

    assert!(doc.tools.value().contains_key(&old), "superseded prefixed entry must remain");
    assert!(
        !doc.tools.value()[&old].runtime.value().content_map.value().is_empty(),
        "prefixed entry content map is owned by clear_all_superseded_content_maps; cleanup must not touch it"
    );
    assert!(doc.tools.value().contains_key(&active));
    assert_eq!(
        format!("{doc:#?}"),
        format!("{after_first:#?}"),
        "second pass must be byte-identical"
    );
}

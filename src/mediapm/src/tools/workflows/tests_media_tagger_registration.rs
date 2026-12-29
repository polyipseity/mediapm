use crate::conductor_run_workflow_options;

/// R43: media-tagger is a payload tool (`mediapm tool media-tagger ...`),
/// not an in-process runner. Workflow options must not register it as a
/// conductor runner.
#[test]
fn workflow_options_do_not_register_media_tagger_runner() {
    let options = conductor_run_workflow_options(
        None,
        None,
        None,
        mediapm_conductor::StepOutputsRequest::NotRequested,
        None,
        None,
        None,
        None,
        None,
    );
    assert!(
        options.host_builtins.get("media-tagger").is_none(),
        "media-tagger is a payload tool (R43), not an in-process runner",
    );
}

/// R43: media-tag-edit is a payload tool, not an in-process runner.
#[test]
fn workflow_options_do_not_register_media_tag_edit_runner() {
    let options = conductor_run_workflow_options(
        None,
        None,
        None,
        mediapm_conductor::StepOutputsRequest::NotRequested,
        None,
        None,
        None,
        None,
        None,
    );
    assert!(
        options.host_builtins.get("media-tag-edit").is_none(),
        "media-tag-edit is a payload tool (R43), not an in-process runner",
    );
}

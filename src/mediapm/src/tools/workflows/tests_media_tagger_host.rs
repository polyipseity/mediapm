use crate::conductor_run_workflow_options;
use crate::config::MediaRuntimeStorage;

/// R43: media-tagger is a payload tool (`mediapm builtin media-tagger ...`),
/// not an in-process host builtin. Workflow options must not register it as a
/// host builtin.
#[test]
fn workflow_options_do_not_register_media_tagger_as_host_builtin() {
    let options = conductor_run_workflow_options(
        &MediaRuntimeStorage::default(),
        std::path::Path::new("/tmp/auth.json"),
        None,
        None,
    );
    assert!(
        options.host_builtins.get("media-tagger").is_none(),
        "media-tagger is a payload tool (R43), not a host builtin",
    );
}

/// R43: media-tag-edit is a payload tool, not an in-process host builtin.
#[test]
fn workflow_options_do_not_register_media_tag_edit_as_host_builtin() {
    let options = conductor_run_workflow_options(
        &MediaRuntimeStorage::default(),
        std::path::Path::new("/tmp/auth.json"),
        None,
        None,
    );
    assert!(
        options.host_builtins.get("media-tag-edit").is_none(),
        "media-tag-edit is a payload tool (R43), not a host builtin",
    );
}

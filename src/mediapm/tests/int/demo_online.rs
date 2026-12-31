//! Config-flow guardrails for remote media source setup.
//!
//! Tests emulate the `mediapm_demo_online` example's configuration path (add
//! remote source, hierarchy, tools) without requiring network access.

use crate::common::{read_doc, service_in_tempdir};
use mediapm::{MediaHierarchyPreset, MediaSourceSpec, media_id_from_uri};
use url::Url;

/// Adding a remote source via `add_media_source` persists the entry with no
/// auto-generated steps (the caller provides the step pipeline).
///
/// Note: `media_id_from_uri` for remote URIs uses the host slug + content
/// hash prefix, not URL query parameters.
#[tokio::test]
async fn add_remote_source_works() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root) = service_in_tempdir().await?;

    let uri = Url::parse("https://www.youtube.com/watch?v=dQw4w9WgXcQ").expect("url must parse");
    let media_id = media_id_from_uri(&uri);
    // media_id_from_uri produces "youtube-com.<12-hex-chars>" for https URIs
    assert!(media_id.starts_with("youtube-com."), "expected host slug prefix");
    assert_eq!(media_id.len(), 12 + "youtube-com.".len());

    service.add_media_source(&MediaSourceSpec::default(), media_id.clone(), &uri, None, None)?;

    let doc = read_doc(&service.paths().mediapm_ncl);
    let source = doc.media_map().get(&media_id).expect("source exists");
    assert!(source.steps_list().is_empty(), "default MediaSourceSpec has no steps");
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Adding a `YtDlpChannel` hierarchy preset creates non-empty hierarchy nodes.
#[tokio::test]
async fn add_channel_hierarchy_preset_creates_expected_nodes() -> Result<(), mediapm::MediaPmError>
{
    let (mut service, _root) = service_in_tempdir().await?;

    service.add_media_hierarchy_preset(MediaHierarchyPreset::YtDlpChannel)?;

    let doc = read_doc(&service.paths().mediapm_ncl);
    assert!(!doc.hierarchy_list().is_empty(), "YtDlpChannel preset should produce hierarchy nodes");
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// A single tool requirement for a remote-relevant managed tool (yt-dlp)
/// persists.
///
/// Note: only one `add_tool_requirement` call per test is reliable because
/// `ensure_and_load_mediapm_document` uses Nickel evaluation internally.
#[tokio::test]
async fn add_one_remote_tool_requirement_persists() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root) = service_in_tempdir().await?;

    service.add_tool_requirement("yt-dlp", None)?;

    let doc = read_doc(&service.paths().mediapm_ncl);
    assert!(doc.tools_map().contains_key("yt-dlp"));
    // Other tools were not added in this test — only one tool per test.
    assert!(!doc.tools_map().contains_key("ffmpeg"));
    assert!(!doc.tools_map().contains_key("media-tagger"));
    assert!(!doc.tools_map().contains_key("rsgain"));
    assert!(!doc.tools_map().contains_key("sd"));
    // import is a builtin, not a managed catalog tool.
    assert!(!doc.tools_map().contains_key("import"), "builtins are not in tool catalog");
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

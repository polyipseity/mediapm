//! A same-step dependency that moves upstream re-provisions its requester.
//!
//! The invariant: a sync that resolves a dep to a new identity re-provisions the
//! tool that declares it and rebuilds that tool's inlined `deps/<dep>/...`
//! payload keys from the dep's new map. The fresh dep version reaches the
//! requester through the provisioning pool's published gate, never through the
//! stored live-state entry the previous pass wrote, so a stale record cannot
//! mask a dep that moved in this pass.
//!
//! Two real passes over the mocked upstream carry the proof: the first sync pins
//! the dep to one tag, the second pins it to another. Both passes provision for
//! real (no pre-seeded records, no cache seeding), which is what makes the
//! second pass's composite and inlined keys the only place the new dep version
//! can come from.

use crate::example_isolation::env_lock;
use crate::output::ProgressScreen;
use mediapm_conductor::tools::provider::{ConfigVersionSpec, VersionSpecFields, host_arch_label};
use mediapm_test_support::{MockUpstream, PayloadFormat, StubAsset, StubEntry};
use std::collections::BTreeMap;

use super::*;

/// The tag the mocked yt-dlp release reports.
const YT_DLP_TAG: &str = "2026.01.01";
/// The commit hash the mocked yt-dlp tag ref reports; yt-dlp's canonical version.
const YT_DLP_SHA: &str = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f";
/// The deno tag the first pass pins its dependency to.
const DENO_TAG_BEFORE: &str = "v2.5.0";
/// The commit hash the first deno tag resolves to.
const DENO_SHA_BEFORE: &str = "1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e";
/// The deno tag the document changes its dependency to before the second pass.
const DENO_TAG_AFTER: &str = "v2.6.0";
/// The commit hash the second deno tag resolves to.
const DENO_SHA_AFTER: &str = "2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f";
/// The OS slots every managed tool publishes a payload for.
const OS_SLOTS: [&str; 3] = ["windows", "macos", "linux"];

/// Builds one deno slot's ZIP asset, its bytes naming the tag it was built for.
///
/// The tag in the body is what makes the two releases' payloads distinguishable:
/// the pipeline repacks the extracted directory, so two tags whose bytes matched
/// would produce the same content hash and the re-inline assertion would hold
/// even if the requester kept the first release's payload.
fn deno_asset(name: &str, tag: &str, slot: &str) -> StubAsset {
    let entries = [
        StubEntry::executable("deno", format!("deno stub for {slot} at {tag}\n")),
        StubEntry::executable("deno.exe", format!("deno stub for {slot} at {tag} (exe)\n")),
    ];
    StubAsset { name: name.to_string(), bytes: PayloadFormat::Zip.pack(&entries) }
}

/// Builds every deno OS-slot asset for one release.
///
/// The macOS and Linux names follow the host architecture, exactly as the
/// provider's own slot table does.
fn deno_assets(tag: &str) -> Vec<StubAsset> {
    let arch = host_arch_label();
    vec![
        deno_asset("deno-x86_64-pc-windows-msvc.zip", tag, "windows"),
        deno_asset(&format!("deno-{arch}-apple-darwin.zip"), tag, "macos"),
        deno_asset(&format!("deno-{arch}-unknown-linux-gnu.zip"), tag, "linux"),
    ]
}

/// Builds yt-dlp's three bare-binary assets.
fn yt_dlp_assets() -> Vec<StubAsset> {
    ["yt-dlp.exe", "yt-dlp_macos", "yt-dlp_linux"]
        .iter()
        .map(|name| StubAsset {
            name: (*name).to_string(),
            bytes: format!("{name} stub for the dep-change regression\n").into_bytes(),
        })
        .collect()
}

/// Declares yt-dlp with a pinned `deno` same-step dependency.
///
/// yt-dlp is the requester because it is the one registry tool whose dep carries
/// the same-step role, which is what puts the dep into the composite version and
/// into the inlined `deps/<dep>/...` keys.
fn desired_tools_with_deno(tag: &str) -> BTreeMap<String, serde_json::Value> {
    let requirement = ToolRequirement {
        version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
        dependencies: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            "deno".to_string(),
            ConfigVersionSpec::Exact(VersionSpecFields {
                tag: Some(tag.to_string()),
                version: None,
                vcs_hash: None,
            }),
        )])),
        recheck_seconds: mediapm_utils::Value::Raw::Stated(ToolRecheck::Always),
        ..Default::default()
    };
    BTreeMap::from([(
        "yt-dlp".to_string(),
        serde_json::to_value(requirement).expect("a ToolRequirement serializes to JSON"),
    )])
}

/// Returns the record a pass wrote for `tool_id`.
fn tool_record(report: &ToolSyncReport, tool_id: &str) -> ToolRegistryEntry {
    report
        .tool_records
        .iter()
        .find(|record| record.tool_id == tool_id)
        .unwrap_or_else(|| panic!("the pass must record {tool_id}"))
        .clone()
}

/// Returns the content map of the document's active (non-empty) spec for `name`.
fn active_content_map(document: &NickelDocument, name: &str) -> BTreeMap<String, String> {
    let prefixed = format!("mediapm.tools.{name}@");
    document
        .tools
        .value()
        .values()
        .find(|spec| {
            (spec.name == name || spec.name.starts_with(&prefixed))
                && !spec.runtime.value().content_map.value().is_empty()
        })
        .unwrap_or_else(|| panic!("the generated document must hold an active {name} spec"))
        .runtime
        .value()
        .content_map
        .value()
        .clone()
}

/// Runs one reconcile pass over the mocked upstream and returns its report.
///
/// Each pass opens the workspace CAS store the way the real sync path does, so
/// the second pass sees the payload blobs the first one imported.
async fn run_pass(
    paths: &MediaPmPaths,
    cache_root: &std::path::Path,
    deno_tag: &str,
    state: &MediaPmState,
) -> Result<ToolSyncReport, MediaPmError> {
    reconcile_desired_tools(
        open_workspace_cas_store(paths).await?,
        paths,
        TEST_SECRET_POLICY,
        &desired_tools_with_deno(deno_tag),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        state,
        Some(cache_root),
        &ProgressScreen::disabled(),
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report)
}

#[tokio::test]
async fn dep_change_reprovisions_the_requester_and_reinlines() -> Result<(), MediaPmError> {
    let tmp = mediapm_utils::temp::output_dir().expect("output temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache temp dir");
    let paths = MediaPmPaths::from_root(tmp.path());

    let mock = MockUpstream::start().await;
    mock.mount_github_release("yt-dlp", "yt-dlp", YT_DLP_TAG, YT_DLP_SHA, &yt_dlp_assets()).await;
    mock.mount_github_release(
        "denoland",
        "deno",
        DENO_TAG_BEFORE,
        DENO_SHA_BEFORE,
        &deno_assets(DENO_TAG_BEFORE),
    )
    .await;
    mock.mount_github_release(
        "denoland",
        "deno",
        DENO_TAG_AFTER,
        DENO_SHA_AFTER,
        &deno_assets(DENO_TAG_AFTER),
    )
    .await;
    // Held for the whole test: the provider reads the seam bases per call, so a
    // sibling test that installed its own seam mid-run could point one of these
    // passes at another server.
    let _seams = mock.all_seams(env_lock());

    // First pass: the document pins deno to the release it names today.
    let first =
        run_pass(&paths, cache_root.path(), DENO_TAG_BEFORE, &MediaPmState::default()).await?;

    let requester_before = tool_record(&first, "yt-dlp");
    assert_eq!(
        requester_before.canonical_version,
        format!("{YT_DLP_SHA};deno:{DENO_SHA_BEFORE}"),
        "the first pass folds the pinned dep's resolved version into the requester's composite",
    );
    let document_before = load_conductor_generated_document(&paths)?;
    let requester_map_before = active_content_map(&document_before, "yt-dlp");
    let deno_map_before = active_content_map(&document_before, "deno");

    // The record the first pass left is the state the second pass starts from.
    let state_after_first =
        MediaPmState { managed_tools: first.tool_records.clone(), ..MediaPmState::default() };

    // Second pass: only the dependency's pinned tag changed.
    let second = run_pass(&paths, cache_root.path(), DENO_TAG_AFTER, &state_after_first).await?;

    // Both tools provisioned again: the dep because its pin moved, the requester
    // because the dep's new version changes the composite it is recorded under.
    // A skip of either one is the defect this test pins.
    assert_eq!(
        (second.tools_added, second.tools_updated, second.tools_skipped),
        (0, 2, 0),
        "a dep whose pin moved must re-provision the dep and its requester: {:?}",
        second.tool_records,
    );

    let requester_after = tool_record(&second, "yt-dlp");
    assert_eq!(
        requester_after.canonical_version,
        format!("{YT_DLP_SHA};deno:{DENO_SHA_AFTER}"),
        "the requester's composite must carry the dep version this pass resolved, not the stored one",
    );
    assert_ne!(
        requester_after.content_map_hash, requester_before.content_map_hash,
        "a re-inlined dep payload changes the requester's content identity",
    );

    let document_after = load_conductor_generated_document(&paths)?;
    let requester_map_after = active_content_map(&document_after, "yt-dlp");
    let deno_map_after = active_content_map(&document_after, "deno");

    // The dep's own map really moved, otherwise the inlining assertions below
    // would pass for an unchanged payload.
    assert_ne!(
        deno_map_after, deno_map_before,
        "the second deno release must be different bytes from the first",
    );

    for os in OS_SLOTS {
        let own_key = format!("{os}/");
        let inlined_key = format!("deps/deno/{os}/");
        assert_eq!(
            requester_map_after.get(&inlined_key),
            deno_map_after.get(&own_key),
            "the requester's {inlined_key} must mirror deno's new own {own_key}",
        );
        assert_ne!(
            requester_map_before.get(&inlined_key),
            requester_map_after.get(&inlined_key),
            "the dep's new payload must reach the requester's inlined {inlined_key}",
        );
    }

    // The requester's own payload is the same fixture bytes in both passes, so
    // only the inlined dep keys may differ. The payload README is the one own
    // key that moves: it records the composite canonical version, which carries
    // the dep's version.
    for (key, hash) in requester_map_before.iter().filter(|(key, _)| {
        !key.starts_with("deps/")
            && key.as_str() != mediapm_conductor::tools::PAYLOAD_README_FILE_NAME
    }) {
        assert_eq!(
            requester_map_after.get(key),
            Some(hash),
            "the requester's own key {key} must keep its content address",
        );
    }
    assert_ne!(
        requester_map_before.get(mediapm_conductor::tools::PAYLOAD_README_FILE_NAME),
        requester_map_after.get(mediapm_conductor::tools::PAYLOAD_README_FILE_NAME),
        "the payload README records the composite canonical version, so a dep change moves it",
    );
    assert_eq!(
        requester_after.content_map_hash,
        content_map_hash(&requester_map_after),
        "the requester's record must describe the map the document holds",
    );
    Ok(())
}

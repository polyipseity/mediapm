//! The skip path: the runtime it rebuilds and the registry record it writes.

use super::deployments::ToolDeployments;
use crate::config::{ToolRecheck, ToolRequirement};
use crate::output::ProgressScreen;
use mediapm_conductor::tools::provider::VersionSpecFields;
use mediapm_conductor::{ConfigPayloadStaging, NickelDocument, ToolKindSpec, ToolSpec};
use std::collections::BTreeMap;

use super::*;

#[tokio::test]
async fn reconcile_desired_tools_skipped_tool_preserves_env_entries() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    // Pre-populate generated doc with a tool that has content_map entries.
    // The skip branch should reconstruct the runtime from this doc.
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/media-tagger".to_string(), "blake3:abc123".to_string());
    content_map.insert("macos/media-tagger".to_string(), "blake3:def456".to_string());
    // The record states the hash of the map the document holds: a skip only
    // fires when the deployed spec is the build the record describes.
    let recorded_hash = content_map_hash(&content_map);
    let tool_spec = ToolSpec {
        name: "media-tagger".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut tools = BTreeMap::new();
    tools.insert("media-tagger".to_string(), tool_spec);
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(tools),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    // State with matching canonical_version and content_map_hash → triggers skip.
    let mut state = MediaPmState::default();
    state.managed_tools.push(ToolRegistryEntry {
        tool_id: "media-tagger".to_string(),
        version: format!("{}+{}", env!("CARGO_PKG_VERSION"), crate::global::MEDIAPM_GIT_HASH),
        canonical_version: crate::global::MEDIAPM_GIT_HASH.to_string(),
        content_map_hash: recorded_hash,
        deployed_at: mediapm_utils::Timestamp::default(),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    });

    // Desired tools with media-tagger.
    let mut desired_tools = BTreeMap::new();
    // Reuse is what these tests exercise, so they state the policy that permits
    // it instead of relying on a default that now re-resolves.
    let req = ToolRequirement {
        recheck_seconds: mediapm_utils::Value::Raw::Stated(ToolRecheck::Never),
        ..Default::default()
    };
    desired_tools.insert("media-tagger".to_string(), serde_json::to_value(req).unwrap());

    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &ProgressScreen::disabled(),
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);

    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    // Verify env file has entries reconstructed from the generated doc.
    let env_path = &paths.env_generated_file;
    assert!(env_path.exists(), ".env.generated should exist");
    let content = std::fs::read_to_string(env_path).expect("env file readable");
    assert!(
        content.contains("MEDIAPM_MEDIA_TAGGER_LINUX"),
        "env file should have MEDIAPM_MEDIA_TAGGER_LINUX\n--- content:\n{content}",
    );
    assert!(
        content.contains("MEDIAPM_MEDIA_TAGGER_LINUX_DIR"),
        "env file should have MEDIAPM_MEDIA_TAGGER_LINUX_DIR\n--- content:\n{content}",
    );
    assert!(
        content.contains("MEDIAPM_MEDIA_TAGGER_MACOS"),
        "env file should have MEDIAPM_MEDIA_TAGGER_MACOS\n--- content:\n{content}",
    );
    assert!(
        content.contains("MEDIAPM_MEDIA_TAGGER_MACOS_DIR"),
        "env file should have MEDIAPM_MEDIA_TAGGER_MACOS_DIR\n--- content:\n{content}",
    );
    // The path points at the provisioned payload dir for the active key
    // (legacy or namespaced). The env var name is the stable logical name.
    let normalized = content.replace('\\', "/");
    assert!(
        normalized.contains("/payload/linux/"),
        "env file paths must point at a linux payload directory\n--- content:\n{content}",
    );
}

/// The spec-based skip path reconstructs the runtime under its conductor
/// tool id (the generated doc key), so env payload paths match the
/// `ProvisionCache` deployment layout.
#[tokio::test]
async fn reconcile_keys_tool_runtimes_by_conductor_tool_id() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    // Pre-populate generated doc with an active `{name}@{hash}` key.
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/yt-dlp".to_string(), "blake3:abc".to_string());
    // The record must carry the hash of the map the document actually holds:
    // the skip path refuses a record whose content map the active spec no
    // longer describes.
    let recorded_hash = content_map_hash(&content_map);
    let conductor_tool_id = managed_tool_key("yt-dlp", &recorded_hash);
    let tool_spec = ToolSpec {
        name: conductor_tool_id.clone(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut tools = BTreeMap::new();
    tools.insert(conductor_tool_id.clone(), tool_spec);
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(tools),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    // State whose resolved version matches the exact spec → spec-based
    // skip fires without any network access.
    let mut state = MediaPmState::default();
    state.managed_tools.push(ToolRegistryEntry {
        tool_id: "yt-dlp".to_string(),
        version: "seeded-version".to_string(),
        canonical_version: "yt-dlp-2024.01.01".to_string(),
        content_map_hash: recorded_hash,
        deployed_at: mediapm_utils::Timestamp::default(),
        resolved_tag: None,
        resolved_version: Some("2024.01.01".to_string()),
        resolved_vcs_hash: None,
    });

    let mut desired_tools = BTreeMap::new();
    let req = ToolRequirement {
        version_spec: mediapm_utils::Value::Raw::Stated(
            mediapm_conductor::tools::provider::ConfigVersionSpec::Exact(VersionSpecFields {
                version: Some("2024.01.01".to_string()),
                vcs_hash: None,
                tag: None,
            }),
        ),
        recheck_seconds: mediapm_utils::Value::Raw::Stated(ToolRecheck::Never),
        ..Default::default()
    };
    desired_tools.insert("yt-dlp".to_string(), serde_json::to_value(req).unwrap());

    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &ProgressScreen::disabled(),
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);

    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());
    assert_eq!(result.unwrap().tools_skipped, 1, "exact spec matching stored fields must skip");

    // Env paths must be keyed by the conductor tool id, not the plain id.
    let env_path = &paths.env_generated_file;
    let content = std::fs::read_to_string(env_path).expect("env file readable");
    assert!(
        content.contains("MEDIAPM_YT_DLP_LINUX="),
        "env file should have MEDIAPM_YT_DLP_LINUX\n--- content:\n{content}",
    );
    let plain_id_payload =
        mediapm_conductor::runtime_env::provisioned_payload_dir(&paths.tools_dir, "yt-dlp")
            .join("linux")
            .display()
            .to_string();
    assert!(
        content.contains(&expected_payload_binary(&paths, &conductor_tool_id, "linux/yt-dlp")),
        "env path must use the sanitized conductor tool id\n--- content:\n{content}",
    );
    assert!(
        !content.contains(&plain_id_payload),
        "env path must not use the plain mediapm tool id; it must not contain \
         {plain_id_payload}\n--- content:\n{content}",
    );
}

/// Regression: the skip path MUST register the skipped tool in
/// `report.tool_records` (and therefore in `state.managed_tools`), not
/// only push a `resolved_field_backfill`. A provisioned-but-unregistered
/// tool is illegal state — the post-sync warning check would otherwise
/// flag it as needing sync on every pass.
///
/// Uses `media-tagger`, whose provider resolves to `MEDIAPM_GIT_HASH`
/// without network access, so the skip path fires hermetically.
#[tokio::test]
async fn regression_skip_path_registers_managed_tool() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());

    // Generated doc carries the tool with a non-empty content map.
    // Placeholder values pass the CAS availability check without real
    // CAS bytes.
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/media-tagger".to_string(), "provisioned".to_string());
    // The document key and the record's hash are one identity: a skip fires
    // when the map the document holds is the one the record was written for.
    let recorded_hash = content_map_hash(&content_map);
    let tool_spec = ToolSpec {
        name: "media-tagger".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut tools = BTreeMap::new();
    tools.insert(format!("media-tagger@{recorded_hash}"), tool_spec);
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(tools),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    // State with a matching canonical_version (media-tagger resolves to
    // the git hash without network) and non-empty content_map_hash → the
    // skip path fires.
    let mut state = MediaPmState::default();
    state.managed_tools.push(ToolRegistryEntry {
        tool_id: "media-tagger".to_string(),
        version: format!("{}+{}", env!("CARGO_PKG_VERSION"), crate::global::MEDIAPM_GIT_HASH),
        canonical_version: crate::global::MEDIAPM_GIT_HASH.to_string(),
        content_map_hash: recorded_hash,
        deployed_at: mediapm_utils::Timestamp::default(),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    });

    let mut desired_tools = BTreeMap::new();
    let req = ToolRequirement {
        recheck_seconds: mediapm_utils::Value::Raw::Stated(ToolRecheck::Never),
        ..Default::default()
    };
    desired_tools.insert("media-tagger".to_string(), serde_json::to_value(req).unwrap());

    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &ProgressScreen::disabled(),
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);

    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());
    let report = result.unwrap();
    assert_eq!(report.tools_skipped, 1, "skip path must fire for matching state");

    // The skip path MUST contribute a tool_records entry with a non-empty
    // content_map_hash — currently it does NOT, which is the bug.
    let registered = report
        .tool_records
        .iter()
        .find(|e| e.tool_id == "media-tagger")
        .expect("skip path must register the tool in tool_records");
    assert!(
        !registered.content_map_hash.is_empty(),
        "skip-path registration must carry a non-empty content_map_hash",
    );
}

/// Runs one `media-tagger` reconcile pass and hands back what it wrote.
///
/// `media-tagger` is the fixture tool because its provider resolves locally with
/// no fetch sources: a resolve needs neither network nor a seeded download
/// cache. A test that needs a recorded content map hands one in through
/// `spec_content_map` instead of relying on a provider that produces one.
///
/// The document is filed under `{name}@{hash}` the way a real pass files it, and
/// `pinned_vcs_hash` is the field the user pins, because `vcs_hash` is what this
/// provider fills for its build: its `resolved_version` is the bare crate
/// version and its `resolved_vcs_hash` the mediapm git hash. A test makes the
/// record and the document agree or disagree by construction — the document
/// holds `spec_content_map`, and each record states the hash of the map it
/// describes.
///
/// The temporaries come back beside the paths: `TempDir` removes its tree when
/// it drops, so a caller that kept only the paths would read a directory that no
/// longer exists.
async fn reconcile_media_tagger(
    records: Vec<ToolRegistryEntry>,
    pinned_vcs_hash: &str,
    spec_content_map: BTreeMap<String, String>,
) -> (
    mediapm_utils::temp::ManagedTempDir,
    mediapm_utils::temp::ManagedTempDir,
    MediaPmPaths,
    ToolSyncReport,
) {
    let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let paths = MediaPmPaths::from_root(tmp.path());
    let spec_hash = content_map_hash(&spec_content_map);
    let conductor_tool_id = managed_tool_key("media-tagger", &spec_hash);
    let spec = ToolSpec {
        name: conductor_tool_id.clone(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            content_map: mediapm_utils::Value::Resolved::Explicit(spec_content_map),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            conductor_tool_id,
            spec,
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    let mut state = MediaPmState::default();
    state.managed_tools.extend(records);

    let req = ToolRequirement {
        version_spec: mediapm_utils::Value::Raw::Stated(
            mediapm_conductor::tools::provider::ConfigVersionSpec::Exact(VersionSpecFields {
                version: None,
                vcs_hash: Some(pinned_vcs_hash.to_string()),
                tag: None,
            }),
        ),
        recheck_seconds: mediapm_utils::Value::Raw::Stated(ToolRecheck::Never),
        ..Default::default()
    };
    let mut desired_tools = BTreeMap::new();
    desired_tools.insert("media-tagger".to_string(), serde_json::to_value(req).unwrap());

    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let report = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::Copy,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &ProgressScreen::disabled(),
        None,
    )
    .await
    .expect("the sync provisions media-tagger hermetically")
    .into_report();
    (tmp, cache_root, paths, report)
}

/// The absolute path a conductor tool id's payload entry is materialized at.
///
/// `provisioned_payload_dir` is the production rule for that layout — the one
/// `ProvisionCache::materialize` writes and the generated dotenv reads — so a
/// fixture that names the directory reads the rule instead of re-spelling it.
/// The content-map key is a payload-relative path written with `/` on every
/// platform, so it is split and pushed component by component: joining the
/// whole key as one component would keep the `/` inside a single component and
/// render a mixed-separator path on Windows.
fn expected_payload_binary(paths: &MediaPmPaths, conductor_tool_id: &str, key: &str) -> String {
    let mut path = mediapm_conductor::runtime_env::provisioned_payload_dir(
        &paths.tools_dir,
        conductor_tool_id,
    );
    for component in key.split('/') {
        path.push(component);
    }
    path.display().to_string()
}

/// The human-readable version `media-tagger` reports: the crate version plus the
/// mediapm build hash.
fn media_tagger_version() -> String {
    format!("{}+{}", env!("CARGO_PKG_VERSION"), crate::global::MEDIAPM_GIT_HASH)
}

/// One persisted record for `media-tagger` describing the build `content_map_hash`
/// belongs to.
///
/// The provenance fields are the ones the provider writes: `resolved_version` is
/// the bare crate version and `resolved_vcs_hash` the mediapm git hash, while the
/// `+{hash}` form lives in the informational `version` field that no skip
/// compares.
fn media_tagger_record(
    content_map_hash: String,
    canonical_version: &str,
    deployed_at_nanos: u64,
) -> ToolRegistryEntry {
    ToolRegistryEntry {
        tool_id: "media-tagger".to_string(),
        version: media_tagger_version(),
        canonical_version: canonical_version.to_string(),
        content_map_hash,
        deployed_at: mediapm_utils::Timestamp::from_unix_nanos(deployed_at_nanos),
        resolved_tag: None,
        resolved_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        resolved_vcs_hash: Some(crate::global::MEDIAPM_GIT_HASH.to_string()),
    }
}

/// Asserts the document the pass wrote and the record it pushed describe one
/// build.
///
/// A document key, a record's `content_map_hash` and the active spec's map are
/// one identity; a pass that writes one without the other leaves a tool whose
/// identity depends on which half a reader consults, which is what the skip
/// checks exist to prevent.
fn assert_document_and_record_agree(paths: &MediaPmPaths, report: &ToolSyncReport) {
    let doc = load_conductor_generated_document(paths).expect("load the generated document");
    let (key, spec) = find_active_tool_spec(&doc, &ToolDeployments::empty(), "media-tagger")
        .expect("the freshly provisioned tool is active");
    let recorded = report
        .tool_records
        .iter()
        .find(|entry| entry.tool_id == "media-tagger")
        .expect("the pass records the tool it provisioned");
    let document_hash = content_map_hash(spec.runtime.value().content_map.value());
    let expected_key = managed_tool_key("media-tagger", &document_hash);
    assert_eq!(
        document_hash, recorded.content_map_hash,
        "the document's active spec and the record must state one identity",
    );
    assert_eq!(key, &expected_key, "the active entry is keyed by the identity the record states");
    assert_eq!(
        recorded.canonical_version,
        crate::global::MEDIAPM_GIT_HASH,
        "the run records the build the pin asked for",
    );
}

/// Regression: an exact pin is matched against the **newest** record for the
/// tool, not the first one the registry happens to hold.
///
/// The registry keeps every deployment, in insertion order, so a record for an
/// older build can precede the newest one. Matching the pin against that older
/// record while activating the document's spec (the build the older record
/// agrees with) reports a skip for a build that is not the one deployed.
#[tokio::test]
async fn regression_a_pinned_tool_matches_the_newest_record_not_the_first() {
    // The document holds the build the older record describes, so every
    // condition the pre-fix check read is satisfied by that record: the pin
    // matches its version fields and its content hash matches the spec. Only
    // the newest record tells the pass that the tool has moved on since.
    let mut spec_content_map = BTreeMap::new();
    spec_content_map.insert("linux/media-tagger".to_string(), "blake3:old".to_string());
    let spec_hash = content_map_hash(&spec_content_map);

    // The two canonical versions differ because the loader collapses records
    // that share `(tool_id, canonical_version)`, and neither is the version the
    // provider resolves, which keeps the post-resolve skip out of this test.
    let records = vec![
        media_tagger_record(spec_hash, "canonical-of-the-documented-build", 1_000_000_000),
        media_tagger_record(
            "blake3:newer".to_string(),
            "canonical-of-the-newest-build",
            2_000_000_000,
        ),
    ];

    let (_tmp, _cache, paths, report) =
        reconcile_media_tagger(records, crate::global::MEDIAPM_GIT_HASH, spec_content_map).await;

    assert_eq!(
        report.tools_skipped, 0,
        "the newest record describes another build than the document holds, so the pin is not satisfied",
    );
    assert_document_and_record_agree(&paths, &report);
}

/// Regression: a record whose content map the active spec no longer holds
/// describes another build, so the pin cannot be reported as satisfied.
///
/// The version fields match, which is all the pre-fix check read; the document
/// nonetheless holds a build the record was never written for.
#[tokio::test]
async fn regression_a_record_describing_another_build_is_not_skipped() {
    let mut spec_content_map = BTreeMap::new();
    spec_content_map.insert("linux/media-tagger".to_string(), "blake3:new".to_string());

    let records = vec![media_tagger_record(
        "blake3:stale".to_string(),
        "canonical-of-another-build",
        1_000_000_000,
    )];

    let (_tmp, _cache, paths, report) =
        reconcile_media_tagger(records, crate::global::MEDIAPM_GIT_HASH, spec_content_map).await;

    assert_eq!(report.tools_skipped, 0, "a spec holding another build must not satisfy the pin");
    assert_document_and_record_agree(&paths, &report);
}

/// Regression: the skip decided **after** the resolve must also require the
/// document to hold the build its record describes.
///
/// The state's record names the version the provider resolves, so the
/// post-resolve check sees a composite match; its content hash describes a build
/// the document does not hold. Skipping on the version alone activates the
/// document's own spec while recording the resolved version, so the record it
/// writes names two builds at once and the run reports a build the workspace
/// does not hold as skipped.
#[tokio::test]
async fn regression_a_post_resolve_skip_requires_the_document_to_hold_the_recorded_build() {
    let mut spec_content_map = BTreeMap::new();
    spec_content_map.insert("linux/media-tagger".to_string(), "blake3:documented".to_string());
    let mut recorded_map = BTreeMap::new();
    recorded_map.insert("linux/media-tagger".to_string(), "blake3:recorded".to_string());

    let records = vec![media_tagger_record(
        content_map_hash(&recorded_map),
        crate::global::MEDIAPM_GIT_HASH,
        1_000_000_000,
    )];

    let (_tmp, _cache, paths, report) =
        reconcile_media_tagger(records, crate::global::MEDIAPM_GIT_HASH, spec_content_map).await;

    assert_eq!(
        report.tools_skipped, 0,
        "the record's content hash describes a build the document does not hold, so the resolve does not license a skip",
    );
    assert_document_and_record_agree(&paths, &report);
}

/// Regression: the post-resolve skip reads the newest record for the tool, not
/// the newest record that happens to carry the resolved composite.
///
/// State keeps every deployment. When the newest one has moved on, an older
/// record can still carry the composite this pass resolved and the content map
/// the document holds; selecting by composite match alone therefore reaches that
/// older record and skips, which reports a build the newest deployment does not
/// describe. Both arms read the newest deployment, so both refuse here and the
/// pass re-provisions.
#[tokio::test]
async fn regression_a_post_resolve_skip_reads_the_newest_deployment() {
    let mut spec_content_map = BTreeMap::new();
    spec_content_map.insert("linux/media-tagger".to_string(), "blake3:documented".to_string());

    // The older record is the one every condition agrees with: its composite is
    // the version the provider resolves and its content hash is the document's.
    // The newest record has moved to another build, which is what tells the pass
    // the tool is no longer the build the older record describes.
    let records = vec![
        media_tagger_record(
            content_map_hash(&spec_content_map),
            crate::global::MEDIAPM_GIT_HASH,
            1_000_000_000,
        ),
        media_tagger_record(
            "blake3:newest".to_string(),
            "canonical-of-an-earlier-build",
            2_000_000_000,
        ),
    ];

    let (_tmp, _cache, paths, report) =
        reconcile_media_tagger(records, crate::global::MEDIAPM_GIT_HASH, spec_content_map).await;

    assert_eq!(
        report.tools_skipped, 0,
        "the newest deployment is another build, so neither record licenses a skip",
    );
    assert_document_and_record_agree(&paths, &report);
}

/// The post-resolve skip parks its `[res]` row with the shared skipped suffix.
///
/// The first skip check is defeated by a pin whose `vcs_hash` the record's
/// resolved fields do not carry, while the composite check after resolve still
/// matches: the record's canonical version is the one the provider resolves and
/// its content map is the document's. Reading the recorded row proves the second
/// arm, not the first, finished it.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_post_resolve_skip_parks_its_resolve_row_with_the_skipped_suffix() {
    use mediapm_utils::progress::recording::{ProgressOp, RecordingProgressTracker};

    let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let paths = MediaPmPaths::from_root(tmp.path());
    let tag = "2025.07.15";
    let commit_hash = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0";
    let cache = Cache::open(
        cache_root.path(),
        &[CacheDomainConfig {
            domain: "tool_metadata".to_string(),
            index_file_name: "tool_metadata.json".to_string(),
            entry_ttl_seconds: 24 * 60 * 60,
            index_schema_ref: None,
        }],
    )
    .await
    .expect("seed cache opens");
    let api_key = format!(
        "{}/repos/yt-dlp/yt-dlp/releases/latest",
        crate::tools::provider::github_api_base()
    );
    cache.store_bytes("tool_metadata", &api_key, format!("{tag}\n{commit_hash}").as_bytes()).await;
    cache.shutdown().await;
    drop(cache);

    let spec = ToolSpec {
        name: "yt-dlp".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Default(ToolRuntime::default()),
        ..Default::default()
    };
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "yt-dlp".to_string(),
            spec,
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    let mut state = MediaPmState::default();
    state.managed_tools.push(ToolRegistryEntry {
        tool_id: "yt-dlp".to_string(),
        version: tag.to_string(),
        canonical_version: commit_hash.to_string(),
        content_map_hash: content_map_hash(&BTreeMap::new()),
        deployed_at: mediapm_utils::Timestamp::default(),
        resolved_tag: None,
        // Not the pin: this is what keeps the first skip check from firing.
        resolved_version: Some("not-the-pin".to_string()),
        resolved_vcs_hash: None,
    });
    let mut desired_tools = BTreeMap::new();
    let req = ToolRequirement {
        version_spec: mediapm_utils::Value::Raw::Stated(
            mediapm_conductor::tools::provider::ConfigVersionSpec::Exact(VersionSpecFields {
                version: None,
                vcs_hash: Some(commit_hash.to_string()),
                tag: None,
            }),
        ),
        recheck_seconds: mediapm_utils::Value::Raw::Stated(ToolRecheck::Never),
        ..Default::default()
    };
    desired_tools.insert("yt-dlp".to_string(), serde_json::to_value(req).unwrap());

    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let tracker = RecordingProgressTracker::new();
    let report = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report)
    .expect("reconcile");

    assert_eq!(report.tools_skipped, 1, "the post-resolve arm licenses the skip");
    let recorded = tracker.recorded();
    let resolve_bar = recorded
        .iter()
        .find_map(|entry| match &entry.op {
            ProgressOp::AddBar { label, .. } if label.ends_with("[res]") => Some(entry.bar),
            _ => None,
        })
        .expect("the fetch-provider entry draws a resolve row");
    let suffix = recorded
        .iter()
        .filter(|entry| entry.bar == resolve_bar)
        .find_map(|entry| match &entry.op {
            ProgressOp::SetSuffixComponents { components } => Some(components.custom.clone()),
            _ => None,
        })
        .expect("the skipped resolve row carries a suffix");
    assert_eq!(
        suffix, "skipped 1 cached",
        "the post-resolve skip words its row like the pre-resolve one"
    );
}

/// Fixture for recheck-behavior tests. Extends the skip-path helper pattern
/// so the same seeded state can exercise different recheck policies without a
/// parallel setup.
struct SkipPathFixture {
    _tmp: mediapm_utils::temp::ManagedTempDir,
    cache_root: mediapm_utils::temp::ManagedTempDir,
    paths: MediaPmPaths,
    state: MediaPmState,
    desired_tools: BTreeMap<String, serde_json::Value>,
    last_report: Option<ToolSyncReport>,
}

impl SkipPathFixture {
    /// Creates a fixture for a tool whose provider resolves with no fetch
    /// sources, with a matching spec and a pinned version spec so the first
    /// skip check can evaluate the record.
    fn new(tool_id: &str) -> Self {
        let tmp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let paths = MediaPmPaths::from_root(tmp.path());
        let spec_content_map = BTreeMap::new();
        // media-tagger's active spec carries an empty content map, filed under
        // its bare id. The content map hash is the empty string.
        let spec_hash = content_map_hash(&spec_content_map);
        let conductor_tool_id = if spec_hash.is_empty() {
            tool_id.to_string()
        } else {
            format!("{tool_id}@{spec_hash}")
        };
        let spec = ToolSpec {
            name: tool_id.to_string(),
            kind: ToolKindSpec::default(),
            runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                content_map: mediapm_utils::Value::Resolved::Explicit(spec_content_map),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut doc = NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                conductor_tool_id,
                spec,
            )])),
            ..Default::default()
        };
        save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

        let req = ToolRequirement {
            version_spec: mediapm_utils::Value::Raw::Stated(
                mediapm_conductor::tools::provider::ConfigVersionSpec::Exact(VersionSpecFields {
                    version: None,
                    vcs_hash: Some(crate::global::MEDIAPM_GIT_HASH.to_string()),
                    tag: None,
                }),
            ),
            ..Default::default()
        };
        let mut desired_tools = BTreeMap::new();
        desired_tools.insert(tool_id.to_string(), serde_json::to_value(req).unwrap());

        Self {
            _tmp: tmp,
            cache_root,
            paths,
            state: MediaPmState::default(),
            desired_tools,
            last_report: None,
        }
    }

    /// Sets the recheck policy for a desired tool.
    fn set_recheck_seconds(&mut self, tool_id: &str, recheck: ToolRecheck) {
        let value = self.desired_tools.get_mut(tool_id).expect("desired tool exists");
        let mut req: ToolRequirement = serde_json::from_value(value.clone()).expect("req");
        req.recheck_seconds = mediapm_utils::Value::Raw::Stated(recheck);
        *value = serde_json::to_value(req).expect("serialize req");
    }

    /// Seeds a matching record for the tool, deployed now.
    fn seed_matching_record(&mut self, tool_id: &str) {
        self.seed_matching_record_deployed_ago(tool_id, 0);
    }

    /// Seeds a matching record deployed `age_secs` ago.
    fn seed_matching_record_deployed_ago(&mut self, tool_id: &str, age_secs: u64) {
        let now = mediapm_utils::Timestamp::now().as_unix_secs();
        let deployed_at = now.saturating_sub(age_secs);
        self.state.managed_tools.push(ToolRegistryEntry {
            tool_id: tool_id.to_string(),
            version: media_tagger_version(),
            canonical_version: crate::global::MEDIAPM_GIT_HASH.to_string(),
            content_map_hash: String::new(),
            deployed_at: mediapm_utils::Timestamp::from_unix_nanos(
                deployed_at.saturating_mul(1_000_000_000),
            ),
            resolved_tag: None,
            resolved_version: Some(env!("CARGO_PKG_VERSION").to_string()),
            resolved_vcs_hash: Some(crate::global::MEDIAPM_GIT_HASH.to_string()),
        });
    }

    /// Runs one reconcile pass and stores the report.
    async fn run(&mut self) -> ToolSyncReport {
        let workspace_cas =
            super::open_workspace_cas_store(&self.paths).await.expect("open workspace cas");
        let report = reconcile_desired_tools(
            workspace_cas,
            &self.paths,
            TEST_SECRET_POLICY,
            &self.desired_tools,
            &PlatformInheritedEnvVars::default(),
            PayloadStaging::InPlace,
            None,
            &self.state,
            Some(self.cache_root.path()),
            None,
            &ProgressScreen::disabled(),
            None,
        )
        .await
        .expect("reconcile")
        .into_report();
        self.last_report = Some(report.clone());
        report
    }

    /// Returns how many resolves the last run performed for the tool.
    ///
    /// A first skip resolves nothing; a resolve that ends in a second skip or a
    /// fetch counts as one. `resolved_field_backfills` is the `SkippedAfterResolve`
    /// outcome: the provider resolved, then the composite matched an existing
    /// deployment, so the resolve happened even though no new artifact was fetched.
    fn resolve_count(&self, tool_id: &str) -> usize {
        let report = self.last_report.as_ref().expect("run before counting resolves");
        let resolved = report.resolved_field_backfills.iter().any(|entry| entry.tool_id == tool_id)
            || report.tool_records.iter().any(|entry| entry.tool_id == tool_id)
                && (report.tools_added > 0 || report.tools_updated > 0);
        usize::from(resolved)
    }
}

/// D6: `always` re-resolves even when the recorded deployment matches exactly, so
/// a user who wants fresh upstream metadata gets it without a flag.
#[tokio::test]
async fn recheck_always_resolves_despite_a_matching_record() {
    let mut fixture = SkipPathFixture::new("media-tagger");
    fixture.set_recheck_seconds("media-tagger", ToolRecheck::Always);
    fixture.seed_matching_record("media-tagger");

    let report = fixture.run().await;

    assert_eq!(
        fixture.resolve_count("media-tagger"),
        1,
        "recheck = always must resolve from upstream on every sync"
    );
    assert_eq!(report.tools_added, 0, "an unchanged result adds nothing");
}

/// D6: `never` reuses the record without asking upstream at all.
#[tokio::test]
async fn recheck_never_resolves_nothing() {
    let mut fixture = SkipPathFixture::new("media-tagger");
    fixture.set_recheck_seconds("media-tagger", ToolRecheck::Never);
    fixture.seed_matching_record("media-tagger");

    fixture.run().await;

    assert_eq!(
        fixture.resolve_count("media-tagger"),
        0,
        "recheck = never must not contact upstream"
    );
}

/// D6: `never` with no recorded deployment must still resolve; the policy
/// reuses a matching record but cannot reuse what does not exist. The
/// implementation emits an info notice before resolving (brief Step 8); this
/// harness asserts the observable resolve/registration behavior.
#[tokio::test]
async fn recheck_never_with_no_record_resolves() {
    let mut fixture = SkipPathFixture::new("media-tagger");
    fixture.set_recheck_seconds("media-tagger", ToolRecheck::Never);
    // No record seeded: never cannot reuse what was never deployed.

    let report = fixture.run().await;

    assert_eq!(
        fixture.resolve_count("media-tagger"),
        1,
        "recheck = never with no recorded deployment must resolve"
    );
    assert!(
        report.tool_records.iter().any(|entry| entry.tool_id == "media-tagger"),
        "resolved tool must be registered in tool_records"
    );
}

/// D6: a numeric interval reuses a young record and resolves a stale one.
#[tokio::test]
async fn recheck_interval_resolves_only_after_it_elapses() {
    let mut fixture = SkipPathFixture::new("media-tagger");
    fixture.set_recheck_seconds("media-tagger", ToolRecheck::AfterSeconds(3600));
    fixture.seed_matching_record_deployed_ago("media-tagger", 60);
    fixture.run().await;
    assert_eq!(fixture.resolve_count("media-tagger"), 0, "a young record is reused");

    let mut stale = SkipPathFixture::new("media-tagger");
    stale.set_recheck_seconds("media-tagger", ToolRecheck::AfterSeconds(3600));
    stale.seed_matching_record_deployed_ago("media-tagger", 7200);
    stale.run().await;
    assert_eq!(stale.resolve_count("media-tagger"), 1, "an expired record is not reused");
}

/// A skip reuse path clears superseded same-tool content maps through the
/// one post-apply structural pass, not per-arm clearing inside `apply_entry_outcome`.
#[test]
fn skip_reuse_clears_superseded_content_maps() {
    use mediapm_utils::Timestamp;
    let mut doc =
        NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
                (
                    "mediapm.tools.ffmpeg@old".to_string(),
                    ToolSpec {
                        name: "mediapm.tools.ffmpeg@old".to_string(),
                        kind: ToolKindSpec::default(),
                        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from(
                                [("bin/ffmpeg".to_string(), "h1".to_string())],
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
                (
                    "mediapm.tools.ffmpeg@new".to_string(),
                    ToolSpec {
                        name: "mediapm.tools.ffmpeg@new".to_string(),
                        kind: ToolKindSpec::default(),
                        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from(
                                [("bin/ffmpeg".to_string(), "h2".to_string())],
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
            ])),
            ..Default::default()
        };
    let deployments = ToolDeployments::from_records(&[ToolRegistryEntry {
        tool_id: "ffmpeg".to_string(),
        version: "v".to_string(),
        canonical_version: "c".to_string(),
        content_map_hash: "new".to_string(),
        deployed_at: Timestamp::from_unix_nanos(1),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    }]);

    let cleared =
        clear_all_superseded_content_maps(&mut doc, &deployments, vec!["ffmpeg".to_string()]);

    assert_eq!(cleared, 1);
    assert!(
        doc.tools.value()["mediapm.tools.ffmpeg@old"]
            .runtime
            .value()
            .content_map
            .value()
            .is_empty()
    );
    assert_eq!(
        doc.tools.value()["mediapm.tools.ffmpeg@new"]
            .runtime
            .value()
            .content_map
            .value()
            .get("bin/ffmpeg"),
        Some(&"h2".to_string())
    );
}

/// A fetched outcome leaves the stale sibling in the document until the
/// post-apply structural pass clears it.
#[test]
fn post_apply_pass_clears_superseded_content_maps_for_fetched_outcome() {
    use mediapm_utils::Timestamp;

    let mut fetched_doc =
        NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
                (
                    "mediapm.tools.ffmpeg@old".to_string(),
                    ToolSpec {
                        name: "mediapm.tools.ffmpeg@old".to_string(),
                        kind: ToolKindSpec::default(),
                        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from(
                                [("bin/ffmpeg".to_string(), "old".to_string())],
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
                (
                    "mediapm.tools.ffmpeg@new".to_string(),
                    ToolSpec {
                        name: "mediapm.tools.ffmpeg@new".to_string(),
                        kind: ToolKindSpec::default(),
                        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from(
                                [("bin/ffmpeg".to_string(), "new".to_string())],
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
            ])),
            ..Default::default()
        };
    let fetched_deployments = ToolDeployments::from_records(&[ToolRegistryEntry {
        tool_id: "ffmpeg".to_string(),
        version: "v".to_string(),
        canonical_version: "c".to_string(),
        content_map_hash: "new".to_string(),
        deployed_at: Timestamp::from_unix_nanos(2),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    }]);
    let fetched_cleared = clear_all_superseded_content_maps(
        &mut fetched_doc,
        &fetched_deployments,
        vec!["ffmpeg".to_string()],
    );
    assert_eq!(fetched_cleared, 1, "fetched outcome must clear the stale sibling");
    assert!(
        fetched_doc.tools.value()["mediapm.tools.ffmpeg@old"]
            .runtime
            .value()
            .content_map
            .value()
            .is_empty()
    );
    assert_eq!(
        fetched_doc.tools.value()["mediapm.tools.ffmpeg@new"]
            .runtime
            .value()
            .content_map
            .value()
            .get("bin/ffmpeg"),
        Some(&"new".to_string())
    );
}

/// A no-payload outcome leaves a stale keyed sibling in the document until the
/// post-apply structural pass clears it.
#[test]
fn post_apply_pass_clears_superseded_content_maps_for_no_payload_outcome() {
    use mediapm_utils::Timestamp;

    let mut no_payload_doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
            (
                "mediapm.tools.media-tagger@old".to_string(),
                ToolSpec {
                    name: "mediapm.tools.media-tagger@old".to_string(),
                    kind: ToolKindSpec::default(),
                    runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                            "bin/media-tagger".to_string(),
                            "old".to_string(),
                        )])),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
            (
                "mediapm.tools.media-tagger".to_string(),
                ToolSpec {
                    name: "mediapm.tools.media-tagger".to_string(),
                    kind: ToolKindSpec::default(),
                    runtime: mediapm_utils::Value::Resolved::Default(ToolRuntime::default()),
                    ..Default::default()
                },
            ),
        ])),
        ..Default::default()
    };
    let no_payload_deployments = ToolDeployments::from_records(&[ToolRegistryEntry {
        tool_id: "media-tagger".to_string(),
        version: "v".to_string(),
        canonical_version: "c".to_string(),
        content_map_hash: String::new(),
        deployed_at: Timestamp::from_unix_nanos(3),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    }]);
    let no_payload_cleared = clear_all_superseded_content_maps(
        &mut no_payload_doc,
        &no_payload_deployments,
        vec!["media-tagger".to_string()],
    );
    assert_eq!(no_payload_cleared, 1, "no-payload outcome must clear the stale sibling");
    assert!(
        no_payload_doc.tools.value()["mediapm.tools.media-tagger@old"]
            .runtime
            .value()
            .content_map
            .value()
            .is_empty()
    );
    assert!(
        no_payload_doc.tools.value()["mediapm.tools.media-tagger"]
            .runtime
            .value()
            .content_map
            .value()
            .is_empty()
    );
}

/// Regression: a stale bare tool key coexisting with a live hashed key must not
/// be treated as live. `clear_all_superseded_content_maps` resolves the live key
/// through the deployment-aware active spec; it must not short-circuit on a
/// stale bare key present in the document.
#[test]
fn regression_clear_all_superseded_content_maps_prefers_deployment_over_stale_bare_key() {
    use mediapm_utils::Timestamp;

    let mut doc =
        NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
                (
                    "mediapm.tools.ffmpeg".to_string(),
                    ToolSpec {
                        name: "mediapm.tools.ffmpeg".to_string(),
                        kind: ToolKindSpec::default(),
                        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from(
                                [("bin/ffmpeg".to_string(), "stale-bare".to_string())],
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
                (
                    "mediapm.tools.ffmpeg@new".to_string(),
                    ToolSpec {
                        name: "mediapm.tools.ffmpeg@new".to_string(),
                        kind: ToolKindSpec::default(),
                        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from(
                                [("bin/ffmpeg".to_string(), "live-hashed".to_string())],
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
            ])),
            ..Default::default()
        };
    let deployments = ToolDeployments::from_records(&[ToolRegistryEntry {
        tool_id: "ffmpeg".to_string(),
        version: "v".to_string(),
        canonical_version: "c".to_string(),
        content_map_hash: "new".to_string(),
        deployed_at: Timestamp::from_unix_nanos(4),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    }]);

    let cleared =
        clear_all_superseded_content_maps(&mut doc, &deployments, vec!["ffmpeg".to_string()]);

    assert_eq!(cleared, 1, "only the stale bare key should be cleared");
    assert!(
        doc.tools.value()["mediapm.tools.ffmpeg"].runtime.value().content_map.value().is_empty(),
        "stale bare key must be cleared when deployments name the hashed key live"
    );
    assert_eq!(
        doc.tools.value()["mediapm.tools.ffmpeg@new"]
            .runtime
            .value()
            .content_map
            .value()
            .get("bin/ffmpeg"),
        Some(&"live-hashed".to_string()),
        "live hashed key content map must be preserved"
    );
}

/// Legacy migration: an unprefixed entry is emptied only when it describes the
/// same deployment as a prefixed one (R38 step 7).
#[test]
fn clear_all_superseded_content_maps_empties_unprefixed_only_for_same_deployment() {
    use mediapm_utils::Timestamp;

    let same_map = BTreeMap::from([("bin/ffmpeg".to_string(), "same".to_string())]);
    let same_hash = super::content_map_hash(&same_map);
    let prefixed_same = super::managed_tool_key("ffmpeg", &same_hash);

    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
            (
                format!("ffmpeg@{same_hash}"),
                ToolSpec {
                    name: "ffmpeg".to_string(),
                    kind: ToolKindSpec::default(),
                    runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::Value::Resolved::Explicit(same_map.clone()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
            (
                prefixed_same.clone(),
                ToolSpec {
                    name: prefixed_same.clone(),
                    kind: ToolKindSpec::default(),
                    runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::Value::Resolved::Explicit(same_map),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
            (
                "ffmpeg@old-different".to_string(),
                ToolSpec {
                    name: "ffmpeg".to_string(),
                    kind: ToolKindSpec::default(),
                    runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                        content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                            "bin/ffmpeg".to_string(),
                            "old".to_string(),
                        )])),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
        ])),
        ..Default::default()
    };
    let deployments = ToolDeployments::from_records(&[ToolRegistryEntry {
        tool_id: "ffmpeg".to_string(),
        version: "v".to_string(),
        canonical_version: "c".to_string(),
        content_map_hash: same_hash.clone(),
        deployed_at: Timestamp::from_unix_nanos(6),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    }]);

    clear_all_superseded_content_maps(&mut doc, &deployments, vec!["ffmpeg".to_string()]);

    // Same-deployment legacy entry: emptied (prefixed same deployment exists).
    assert!(
        doc.tools.value()[&format!("ffmpeg@{same_hash}")]
            .runtime
            .value()
            .content_map
            .value()
            .is_empty(),
        "legacy same-deployment entry must be emptied"
    );
    // Active prefixed entry: preserved.
    assert!(
        !doc.tools.value()[&prefixed_same].runtime.value().content_map.value().is_empty(),
        "active prefixed entry must keep its content map"
    );
    // Different-deployment unprefixed entry: NOT emptied by clear_all_superseded_content_maps
    // (no prefixed same-deployment). It remains for workflow reconciliation to
    // drop if unreferenced / keep if referenced.
    assert!(
        !doc.tools.value()["ffmpeg@old-different"].runtime.value().content_map.value().is_empty(),
        "unprefixed different-deployment entry must not be emptied without a prefixed same-deployment"
    );
}

/// A superseded prefixed entry survives two sync passes: its content map is
/// cleared but the entry remains resolvable by exact key (R38).
#[test]
fn superseded_prefixed_entry_survives_two_syncs_map_cleared_entry_resolvable() {
    use mediapm_utils::Timestamp;

    let mut doc =
        NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
                (
                    "mediapm.tools.ffmpeg@old".to_string(),
                    ToolSpec {
                        name: "mediapm.tools.ffmpeg@old".to_string(),
                        kind: ToolKindSpec::default(),
                        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from(
                                [("bin/ffmpeg".to_string(), "old".to_string())],
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
                (
                    "mediapm.tools.ffmpeg@new".to_string(),
                    ToolSpec {
                        name: "mediapm.tools.ffmpeg@new".to_string(),
                        kind: ToolKindSpec::default(),
                        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                            content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from(
                                [("bin/ffmpeg".to_string(), "new".to_string())],
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ),
            ])),
            ..Default::default()
        };
    let deployments = ToolDeployments::from_records(&[ToolRegistryEntry {
        tool_id: "ffmpeg".to_string(),
        version: "v".to_string(),
        canonical_version: "c".to_string(),
        content_map_hash: "new".to_string(),
        deployed_at: Timestamp::from_unix_nanos(5),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    }]);

    clear_all_superseded_content_maps(&mut doc, &deployments, vec!["ffmpeg".to_string()]);
    let after_first = doc.clone();

    clear_all_superseded_content_maps(&mut doc, &deployments, vec!["ffmpeg".to_string()]);

    assert!(
        doc.tools.value().contains_key("mediapm.tools.ffmpeg@old"),
        "superseded entry must remain"
    );
    assert!(
        doc.tools.value()["mediapm.tools.ffmpeg@old"]
            .runtime
            .value()
            .content_map
            .value()
            .is_empty(),
        "superseded entry map must remain cleared"
    );
    // resolvable by exact key (present in map)
    assert!(doc.tools.value().contains_key("mediapm.tools.ffmpeg@old"));
    // active preserved
    assert_eq!(
        doc.tools.value()["mediapm.tools.ffmpeg@new"]
            .runtime
            .value()
            .content_map
            .value()
            .get("bin/ffmpeg"),
        Some(&"new".to_string())
    );
    assert_eq!(
        format!("{doc:#?}"),
        format!("{after_first:#?}"),
        "second sync pass must be byte-identical"
    );
}

/// A CAS wrapper that counts payload reads and metadata probes.
///
/// The point of the skip path's availability check is which operation it
/// uses, so the count is the observable: a full read shows up in `gets`, a
/// presence probe in `stats`.
struct CountingCas {
    inner: mediapm_cas::InMemoryCas,
    gets: std::sync::atomic::AtomicUsize,
    stats: std::sync::atomic::AtomicUsize,
}

impl CountingCas {
    fn new() -> Self {
        Self {
            inner: mediapm_cas::new_in_memory_cas(),
            gets: std::sync::atomic::AtomicUsize::new(0),
            stats: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn gets(&self) -> usize {
        self.gets.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn stats(&self) -> usize {
        self.stats.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl CasApi for CountingCas {
    async fn put(&self, data: bytes::Bytes) -> Result<Hash, mediapm_cas::CasError> {
        self.inner.put(data).await
    }

    async fn stat(&self, hash: Hash) -> Result<mediapm_cas::ObjectMeta, mediapm_cas::CasError> {
        self.stats.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.stat(hash).await
    }

    async fn delete(&self, hash: Hash) -> Result<(), mediapm_cas::CasError> {
        self.inner.delete(hash).await
    }

    async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
        &self,
        hash: Hash,
        writer: W,
    ) -> Result<(), mediapm_cas::CasError> {
        self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get_to_writer(hash, writer).await
    }
}

/// The skip path's availability check probes metadata and never reads a
/// payload: reading every content-map blob is what made a no-op re-sync pay
/// for gigabytes of tool payload.
#[tokio::test]
async fn content_map_availability_stats_and_never_reads_payloads() {
    let cas = CountingCas::new();
    let hash = cas.put(bytes::Bytes::from_static(b"payload")).await.expect("store payload");
    let present = BTreeMap::from([("bin/tool".to_string(), hash.to_string())]);

    assert!(workspace_content_map_is_available(&cas, &present).await);
    assert_eq!(cas.stats(), 1, "one hash is one metadata probe");
    assert_eq!(cas.gets(), 0, "an availability check must not read the payload");

    let missing = Hash::from_content(b"never stored");
    let absent = BTreeMap::from([("bin/tool".to_string(), missing.to_string())]);
    assert!(!workspace_content_map_is_available(&cas, &absent).await);
    assert_eq!(cas.stats(), 2, "the missing hash is decided by a metadata probe too");
    assert_eq!(cas.gets(), 0, "a missing payload is not discovered by reading it");
}

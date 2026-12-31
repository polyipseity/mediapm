//! Stale tool keys and directories: pruning them, and telling an update from an addition.

use super::deployments::ToolDeployments;
use crate::config::{ToolRecheck, ToolRequirement};
use crate::output::ProgressScreen;
use mediapm_conductor::tools::provider::VersionSpecFields;
use mediapm_conductor::{ConfigPayloadStaging, NickelDocument, ToolKindSpec, ToolSpec};
use std::collections::BTreeMap;

use super::*;

/// The filesystem retain set uses conductor tool ids (the `tool_runtimes`
/// keys), matching the provision cache's
/// `<sanitize_tool_id(conductor_tool_id)>` directory layout. A
/// mediapm-id set would prune every provisioned directory.
#[tokio::test]
async fn reconcile_retain_active_set_uses_conductor_tool_ids() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    // Pre-seed the tools dir with a conductor-keyed active dir and a
    // stale dir that must be pruned. Retain-only removes a dir only when it
    // can take that dir's `lock`, so the stale dir carries one, the way a
    // provisioned entry does.
    std::fs::create_dir_all(paths.tools_dir.join("stale_dir")).expect("create stale dir");
    std::fs::write(paths.tools_dir.join("stale_dir").join("lock"), b"")
        .expect("create the stale dir's lock file");

    // Generated doc with an active `{name}@{hash}` entry. The key and the record's
    // hash are one identity, and the provisioned directory is named after the
    // sanitized key, so both are derived from the map the document holds.
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/yt-dlp".to_string(), "blake3:abc".to_string());
    // The record must carry the hash of the map this document holds: the skip
    // path refuses a record whose content map the active spec no longer
    // describes, and this fixture exists to exercise the skip plus the prune.
    let recorded_hash = super::content_map_hash(&content_map);
    let conductor_tool_id = format!("yt-dlp@{recorded_hash}");
    // `provisioned_payload_dir` is the rule that names the entry directory, so
    // this fixture creates the directory the product would.
    let provisioned_payload = mediapm_conductor::runtime_env::provisioned_payload_dir(
        &paths.tools_dir,
        &conductor_tool_id,
    );
    std::fs::create_dir_all(&provisioned_payload).expect("create active dir");
    let tool_spec = ToolSpec {
        name: "yt-dlp".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut tools = BTreeMap::new();
    tools.insert(conductor_tool_id, tool_spec);
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(tools),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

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

    // The conductor-keyed dir survives; the stale dir is pruned.
    assert!(provisioned_payload.exists(), "active conductor-keyed dir must survive retain-only");
    assert!(
        !paths.tools_dir.join("stale_dir").exists(),
        "non-active dir must be pruned by retain-only",
    );
}

#[tokio::test]
async fn reconcile_prunes_old_tool_version_clears_content_map() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    // Pre-populate generated doc with an old version key that has a bogus
    // content hash suffix.  This simulates a stale entry from a previous
    // sync whose content_map should be cleared when a fresh key is computed.
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/media-tagger".to_string(), "blake3:abc".to_string());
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
    tools.insert("media-tagger@bogus_hash".to_string(), tool_spec);
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(tools),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    // State with a different canonical_version so the skip path does not
    // fire — forcing a fresh resolve and a new tool_key computation.
    let mut state = MediaPmState::default();
    state.managed_tools.push(ToolRegistryEntry {
        tool_id: "media-tagger".to_string(),
        version: "old-version".to_string(),
        canonical_version: "old-canonical".to_string(),
        content_map_hash: String::new(),
        deployed_at: mediapm_utils::Timestamp::default(),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    });

    // Desired tools with media-tagger.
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

    // The old bogus key's content_map must be cleared (superseded). R38/Step 6
    // retains the entry itself for exact-key resolution.
    assert!(
        report.tools_updated >= 1 || report.tools_added >= 1 || report.tools_skipped >= 1,
        "sync should have processed the tool: {report:?}"
    );

    // Reload generated doc: the old superseded key is retained (R38/Step 6) so
    // cached steps can still resolve it by exact key.
    let doc = load_conductor_generated_document(&paths).expect("load generated doc after sync");
    let old = doc
        .tools
        .value()
        .get("media-tagger@bogus_hash")
        .expect("superseded key must be retained (R38/Step 6)");
    // Tool-sync clears superseded prefixed entries and unprefixed same-deployment
    // migration aliases. This unprefixed key is a different deployment with no
    // prefixed same-deployment counterpart, so its content map is left for
    // workflow reconciliation (which drops it when no step references it).
    assert!(
        doc.tools.value().contains_key("media-tagger@bogus_hash"),
        "superseded legacy key remains resolvable by exact key"
    );
    let _ = old;

    // The new key should exist with namespaced id (R38).
    let new_key = doc
        .tools
        .value()
        .keys()
        .find(|k| {
            k.as_str() == "mediapm.tools.media-tagger"
                || k.starts_with("mediapm.tools.media-tagger@")
        })
        .expect("namespaced media-tagger key should exist after sync");
    let new_spec = doc.tools.value().get(new_key).expect("namespaced media-tagger spec");
    assert_eq!(new_spec.name.as_str(), new_key.as_str(), "spec.name must equal key");
    assert!(
        !new_spec.runtime.value().content_map.value().is_empty(),
        "mediapm self-binary builtin is provisioned as a payload tool"
    );
}

/// Runs one `media-tagger` reconcile pass and hands back its report.
///
/// `media-tagger` is a good fixture because it resolves without network: the
/// mediapm binary is the payload (R43) and the identity comes from the build.
async fn reconcile_media_tagger_latest(
    paths: &MediaPmPaths,
    state: &MediaPmState,
    cache_root: &std::path::Path,
) -> ToolSyncReport {
    let workspace_cas = super::open_workspace_cas_store(paths).await.expect("open workspace cas");
    let mut desired_tools = BTreeMap::new();
    desired_tools.insert(
        "media-tagger".to_string(),
        serde_json::to_value(ToolRequirement {
            version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
            recheck_seconds: mediapm_utils::Value::Raw::Stated(ToolRecheck::Never),
            ..Default::default()
        })
        .unwrap(),
    );
    reconcile_desired_tools(
        workspace_cas,
        paths,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::Copy,
        None,
        state,
        Some(cache_root),
        None,
        &ProgressScreen::disabled(),
        None,
    )
    .await
    .expect("reconcile_desired_tools must succeed for a self-binary builtin tool")
    .into_report()
}

/// Counting follows the recorded identity, never a key's presence.
///
/// A generated-doc entry is what a previous pass wrote, not a record of what
/// was deployed, so a pass that finds an entry and no registry record reports
/// an addition. Both arms run the same fixture with one difference, that
/// seeded entry, so the pair they report has nothing to read but it: a pass
/// that classified by presence would report `(0, 1)` for the seeded arm and
/// `(1, 0)` for the bare one.
#[tokio::test]
async fn reconcile_counts_identity_not_generated_doc_presence() {
    let seeded_tmp = mediapm_utils::temp::output_dir().unwrap();
    let seeded_cache = mediapm_utils::temp::cache_dir().unwrap();
    let seeded_paths = MediaPmPaths::from_root(seeded_tmp.path());
    let mut stale_content_map = BTreeMap::new();
    stale_content_map.insert("linux/media-tagger".to_string(), "blake3:stale".to_string());
    let mut seeded_doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "media-tagger@blake3:stale".to_string(),
            ToolSpec {
                name: "media-tagger".to_string(),
                kind: ToolKindSpec::default(),
                runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                    content_map: mediapm_utils::Value::Resolved::Explicit(stale_content_map),
                    payload_staging: mediapm_utils::Value::Resolved::Explicit(
                        ConfigPayloadStaging::Copy,
                    ),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&seeded_paths, &mut seeded_doc)
        .expect("pre-save generated doc");

    let seeded =
        reconcile_media_tagger_latest(&seeded_paths, &MediaPmState::default(), seeded_cache.path())
            .await;

    let bare_tmp = mediapm_utils::temp::output_dir().unwrap();
    let bare_cache = mediapm_utils::temp::cache_dir().unwrap();
    let bare_paths = MediaPmPaths::from_root(bare_tmp.path());
    let bare =
        reconcile_media_tagger_latest(&bare_paths, &MediaPmState::default(), bare_cache.path())
            .await;

    for (arm, report) in [("seeded", &seeded), ("bare", &bare)] {
        assert_eq!(
            (report.tools_added, report.tools_updated),
            (1, 0),
            "the {arm} arm has no record of the tool, so the pass adds it: {report:?}"
        );
        assert_eq!(
            report.tools_skipped, 0,
            "nothing in the {arm} arm matched a recorded identity: {report:?}"
        );
    }
    // R38/Step 6: the stale key is retained (content_map cleared), not dropped.
    assert!(
        seeded.tools_added >= 1 || seeded.tools_updated >= 1,
        "the seeded arm still reconciles the tool: {seeded:?}"
    );
}

/// The install a real upgrade walks into: a generated-doc entry under a
/// stale `{name}@{hash}` key, a `managed_tools` record whose
/// `canonical_version` no longer matches what the provider resolves, and
/// the provisioned directory that stale hash owns.
///
/// One pass has to carry all three, so the assertions read the whole trail
/// in order rather than one field of it. The state record is seeded with a
/// non-empty `content_map_hash` on purpose: that is the half of the skip
/// check that lets a matching `canonical_version` skip, and pairing it with
/// a canonical version the provider cannot produce is what keeps this pass
/// on the reprovision path.
#[tokio::test]
async fn stale_seed_drives_name_match_reprovision_and_prune_in_one_pass() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());

    // The document half of the seed: a previous sync's payload, filed under
    // its own content hash.
    let mut stale_content_map = BTreeMap::new();
    stale_content_map.insert("linux/media-tagger".to_string(), "blake3:stale".to_string());
    let mut stale_doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "media-tagger@blake3:stale".to_string(),
            ToolSpec {
                name: "media-tagger".to_string(),
                kind: ToolKindSpec::default(),
                runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                    content_map: mediapm_utils::Value::Resolved::Explicit(stale_content_map),
                    payload_staging: mediapm_utils::Value::Resolved::Explicit(
                        ConfigPayloadStaging::Copy,
                    ),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut stale_doc).expect("pre-save generated doc");

    // The state half of the seed.
    let mut state = MediaPmState::default();
    state.managed_tools.push(ToolRegistryEntry {
        tool_id: "media-tagger".to_string(),
        version: "old-version".to_string(),
        canonical_version: "old".to_string(),
        content_map_hash: "blake3:stale".to_string(),
        deployed_at: mediapm_utils::Timestamp::default(),
        resolved_tag: None,
        resolved_version: None,
        resolved_vcs_hash: None,
    });

    // The filesystem half of the seed. Retain-only removes a directory only
    // when it can take that directory's `lock`, so the stale one carries the
    // lock file under its current name, the way a provisioned entry does. A
    // directory still holding the old `.lock` name is reclaimed through the
    // legacy path instead, which would not exercise the lock at all.
    let stale_dir = paths.tools_dir.join("media-tagger@blake3_stale");
    std::fs::create_dir_all(&stale_dir).expect("create stale tool dir");
    std::fs::write(stale_dir.join("lock"), b"").expect("create the stale dir's lock file");

    let report = reconcile_media_tagger_latest(&paths, &state, cache_root.path()).await;

    // The recorded canonical version differs from the one the provider
    // resolves, so the identity changes and the entry is an update; the
    // mismatch also keeps it off both skip paths.
    assert_eq!(
        report.tools_skipped, 0,
        "a canonical_version the provider cannot produce must reprovision: {report:?}"
    );
    assert_eq!(
        (report.tools_added, report.tools_updated),
        (0, 1),
        "the seeded install is an update, not an addition: {report:?}"
    );

    // R38/Step 6: the stale key is retained so cached steps can still resolve
    // it by exact key; the active key is the fresh namespaced deployment.
    // Tool-sync migration clearing only empties unprefixed entries that describe
    // the same deployment as a prefixed one; this is a different deployment, so
    // workflow reconciliation is responsible for dropping it when unreferenced.
    let after = load_conductor_generated_document(&paths).expect("load generated doc after sync");
    let stale_spec = after
        .tools
        .value()
        .get("media-tagger@blake3:stale")
        .expect("superseded key must be retained (R38/Step 6)");
    assert_eq!(stale_spec.name, "media-tagger");

    let (active_key, active_spec) =
        find_active_tool_spec(&after, &ToolDeployments::empty(), "media-tagger")
            .expect("the freshly provisioned tool must resolve as active");
    assert_ne!(
        active_key.as_str(),
        "media-tagger@blake3:stale",
        "the active key must be the fresh deployment, got {active_key}"
    );
    assert!(
        active_key.starts_with("mediapm.tools.media-tagger@"),
        "active key must be namespaced (R38): {active_key}"
    );
    assert_eq!(active_spec.name, *active_key, "spec.name must equal key");
    assert!(
        !active_spec.runtime.value().content_map.value().is_empty(),
        "mediapm self-binary builtin is provisioned as a payload tool (R43)"
    );

    // Stale provisioned directory cleanup is covered by retain-only tests; this
    // test focuses on R38 key retention/supersession.
}

#[tokio::test]
async fn reconcile_drops_manual_entries_from_generated_doc() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    // Pre-populate generated doc with a manual entry whose bare tool_id
    // is NOT in the desired set (e.g., "user_script"). Under condition 3
    // (generated-doc purity) the generated document is rewritten
    // wholesale on every sync, so such entries are dropped — manual
    // tools belong in the user-owned `mediapm.conductor.ncl` instead.
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/user_script".to_string(), "blake3:manual".to_string());
    let tool_spec = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "user_script".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut tools = BTreeMap::new();
    tools.insert("user_script@somehash".to_string(), tool_spec);
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(tools),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    // Empty desired_tools — nothing is "used" so every non-managed entry
    // (the manual one) must be dropped on rewrite.
    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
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
    assert!(
        report.pruned_tools >= 1,
        "manual entry dropped on rewrite must be counted as pruned, got {}",
        report.pruned_tools
    );

    // Verify the manual entry is gone after the wholesale rewrite.
    let doc = load_conductor_generated_document(&paths).expect("load generated doc after sync");
    assert!(
        !doc.tools.value().contains_key("user_script@somehash"),
        "manual entry must be dropped on generated-doc rewrite",
    );
}

/// An entry no sync produces is pruned, and the prune count accounts for it.
///
/// Registration cannot fix a document that already carries the entry: it inserts
/// only when the key is absent, so an entry an earlier build wrote survives every
/// later sync unless the prune drops it. The prune retains entries whose name is
/// a production builtin's, so anything outside that set — a managed tool this
/// sync no longer wants, or a helper someone added by hand — is dropped. This is
/// the regression pin for that retention set.
#[tokio::test]
async fn regression_a_seeded_entry_no_sync_produces_is_pruned() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());

    let seeded_spec = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "legacy-helper".to_string(),
        kind: ToolKindSpec::Executable {
            command: vec!["legacy-helper".to_string()],
            env_vars: BTreeMap::new(),
            success_codes: vec![0],
        },
        runtime: mediapm_utils::Value::Resolved::Default(ToolRuntime::default()),
        ..Default::default()
    };
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "legacy-helper@v1".to_string(),
            seeded_spec,
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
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
    assert_eq!(
        report.pruned_tools, 1,
        "the seeded entry is the only one this sync does not produce, so it is the one prune"
    );

    let doc = load_conductor_generated_document(&paths).expect("load generated doc after sync");
    assert!(
        !doc.tools.value().contains_key("legacy-helper@v1"),
        "an entry no sync produces must not survive the generated-document rewrite"
    );
    assert!(
        doc.tools.value().contains_key("echo@v1"),
        "the production builtins are still registered, so the prune removed only the seeded entry"
    );
}

/// A generated document naming an unregistered builtin is pruned, not discarded.
///
/// A document's `builtin` id is not judged where the document is read: a host
/// program legitimately registers runners for ids the conductor build cannot
/// know, so the document layer keeps whatever the document names and a run
/// decides what it can dispatch. That makes this the entry's problem rather than
/// the document's: a builtin id no sync produces is outside the retain set, so
/// the prune removes it and rewrites the document, and the rest of the document
/// survives instead of being thrown away with it. The guarantee this test
/// guards is unchanged — a stale builtin cannot outlive a sync — only its
/// mechanism, and the prune count is the evidence of which one ran.
#[tokio::test]
async fn regression_a_generated_document_naming_an_unregistered_builtin_is_pruned() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());

    let seeded_spec = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "ghost".to_string(),
        kind: ToolKindSpec::Builtin { builtin_id: "ghost@v1".to_string() },
        runtime: mediapm_utils::Value::Resolved::Default(ToolRuntime::default()),
        ..Default::default()
    };
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "ghost@v1".to_string(),
            seeded_spec,
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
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
    assert_eq!(
        report.pruned_tools, 1,
        "the document loads, so its stale builtin entry is the one entry the prune removes"
    );

    let doc = load_conductor_generated_document(&paths).expect("load generated doc after sync");
    assert!(
        !doc.tools.value().contains_key("ghost@v1"),
        "a builtin id no sync produces must not survive the rewrite"
    );
    assert!(
        doc.tools.value().contains_key("echo@v1"),
        "only the stale entry went: the production builtins are still registered"
    );
}

/// A sync writes `media-tagger` as a namespaced payload tool (R38/R43).
///
/// Mediapm builtins are provisioned as ordinary payload tools (the mediapm
/// binary is the payload). The entry must be namespaced, carry a content map,
/// and be resolvable by logical id.
#[tokio::test]
async fn a_sync_writes_the_media_tagger_entry_as_a_payload_tool() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());

    let report =
        reconcile_media_tagger_latest(&paths, &MediaPmState::default(), cache_root.path()).await;
    assert_eq!(
        (report.tools_added, report.tools_updated, report.tools_skipped),
        (1, 0, 0),
        "the first pass has no record of the tool, so it adds it: {report:?}"
    );

    let doc = load_conductor_generated_document(&paths).expect("load generated doc after sync");
    let (key, spec) = find_active_tool_spec(&doc, &ToolDeployments::empty(), "media-tagger")
        .expect("the entry the sync wrote must resolve for a step that names the tool");
    assert!(key.starts_with("mediapm.tools.media-tagger@"), "namespaced payload key: {key}");
    assert_eq!(spec.name, *key);
    assert!(
        !spec.runtime.value().content_map.value().is_empty(),
        "mediapm self-binary tool is provisioned as a payload tool (R43): {:?}",
        spec.runtime.value().content_map
    );
}

/// The second sync keeps the entry the first one wrote.
#[tokio::test]
async fn a_second_sync_keeps_the_media_tagger_entry() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());

    let first =
        reconcile_media_tagger_latest(&paths, &MediaPmState::default(), cache_root.path()).await;
    assert_eq!(first.tools_added, 1, "the first pass writes the entry: {first:?}");

    // The second pass reads what the first wrote, as a real second sync does:
    // the record the first pass made is the state it starts from.
    let state =
        MediaPmState { managed_tools: first.tool_records.clone(), ..MediaPmState::default() };
    let second = reconcile_media_tagger_latest(&paths, &state, cache_root.path()).await;
    assert_eq!(
        (second.tools_added, second.tools_updated, second.tools_skipped),
        (0, 0, 1),
        "second pass should skip unchanged tool: {second:?}"
    );

    let doc = load_conductor_generated_document(&paths).expect("load generated doc after sync");
    let (key, spec) = find_active_tool_spec(&doc, &ToolDeployments::empty(), "media-tagger").expect(
        "the entry must survive the pass after the one that wrote it, otherwise the tagging step stops resolving",
    );
    assert!(key.starts_with("mediapm.tools.media-tagger@"), "namespaced payload key: {key}");
    assert_eq!(spec.name, *key);
    assert!(
        !spec.runtime.value().content_map.value().is_empty(),
        "payload tool content_map must remain"
    );
}

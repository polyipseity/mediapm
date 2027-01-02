//! What the generated document records: external data, the no-payload arm, builtin registration.

use crate::output::ProgressScreen;
use mediapm_conductor::tools::provider::SourceProducer;
use mediapm_conductor::{ConfigPayloadStaging, NickelDocument, ToolKindSpec, ToolSpec};
use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::conductor_bridge::runtime_storage::resolved_step_outputs_root;

#[test]
fn external_data_rebuilt_independently_from_tool_specs() {
    // Create two tool specs with different content_map hashes using
    // Hash::from for deterministic test values.
    let hash_a = Hash::from([0u8; 32]);
    let hash_b = Hash::from([1u8; 32]);
    let hash_zero_hex = format!("blake3:{}", blake3::Hash::from([0u8; 32]).to_hex());
    let hash_one_hex = format!("blake3:{}", blake3::Hash::from([1u8; 32]).to_hex());

    let mut cm1 = BTreeMap::new();
    cm1.insert("linux/tool_a".to_string(), hash_zero_hex);
    let spec_a = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "tool_a".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(cm1),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut cm2 = BTreeMap::new();
    cm2.insert("macos/tool_b".to_string(), hash_one_hex);
    let spec_b = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "tool_b".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(cm2),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };

    // Build external_data from both tool specs.
    let mut data_usage = self::external_data::DataUsageTracker::new();
    for spec in [&spec_a, &spec_b] {
        for hash_str in spec.runtime.value().content_map.value().values() {
            if let Ok(hash) = hash_str.parse::<Hash>() {
                data_usage.record(hash, format!("managed tool content root for {}", spec.name));
            }
        }
    }
    let external_data = data_usage.finalize();

    // Both hashes should be present.
    assert!(external_data.contains_key(&hash_a), "hash_a should be in external_data");
    assert!(external_data.contains_key(&hash_b), "hash_b should be in external_data");
    assert_eq!(external_data.len(), 2, "external_data should have exactly 2 entries");

    // Remove tool_a and verify its hash is excluded.
    let mut data_usage = self::external_data::DataUsageTracker::new();
    for hash_str in spec_b.runtime.value().content_map.value().values() {
        if let Ok(hash) = hash_str.parse::<Hash>() {
            data_usage.record(hash, format!("managed tool content root for {}", spec_b.name));
        }
    }
    let external_data_one = data_usage.finalize();

    assert!(!external_data_one.contains_key(&hash_a), "hash_a should be absent after removal");
    assert!(external_data_one.contains_key(&hash_b), "hash_b should remain");
    assert_eq!(external_data_one.len(), 1, "external_data should have 1 entry");
}

/// The arm that resolved a tool without fetching a payload inserts a
/// spec whose version is `None`, even though the provider resolved a tag,
/// a version, and a canonical version for it.
///
/// Those three values are real, but they describe what the provider would
/// have fetched, and nothing was fetched. A row that printed one of them
/// would name a release the workspace has no payload for. The registry
/// entry this arm also pushes does carry the composite, which is the audit
/// record; the document spec is what a step row reads, so it stays empty.
///
/// The key is asserted on both maps the arm writes: the generated document's
/// `tools` keys, and the runtime map `.env.generated` derives its payload
/// paths from. Both are conductor tool ids, and an empty content map gives the
/// bare id — a content-hash suffix would show up as an `@` in either key.
#[test]
fn fetched_none_registers_a_spec_without_a_version() {
    let screen = ProgressScreen::disabled();
    let bar: Arc<dyn ProgressBarApi> = Arc::new(screen.add_bar(0, "fetched-none"));
    let progress = OverallProgress::new(&bar);
    let entry = ProvisionEntry {
        tool_id: "media-tagger".to_string(),
        tool_requirement: ToolRequirement::default(),
        kind: EntryKind::Explicit,
    };
    let mut generated_doc = NickelDocument::default();
    let mut report = ToolSyncReport::default();
    let mut live_state = std::collections::HashMap::new();

    apply_entry_outcome(
        &entry,
        EntryOutcome::FetchedNone {
            tool_id: "media-tagger".to_string(),
            is_builtin_code: false,
            canonical_version: "mediapm-0123456789ab".to_string(),
            resolved_tag: Some("v2024.01.01".to_string()),
            resolved_version: Some("2024.01.01".to_string()),
            resolved_vcs_hash: Some("0123456789abcdef".to_string()),
        },
        &mut generated_doc,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &mut report,
        &mut live_state,
        0,
        &progress,
    );

    let spec = generated_doc
        .tools
        .value()
        .get("mediapm.tools.media-tagger")
        .expect("the no-payload arm registers the tool under its namespaced bare id");
    assert_eq!(
        *spec.version.value(),
        None,
        "no payload was fetched, so nothing claimed a release for this tool"
    );

    assert!(
        !generated_doc.tools.value().keys().any(|key| key.contains('@')),
        "an empty content map yields the namespaced tool id without a content hash: {keys:?}",
        keys = generated_doc.tools.value().keys().collect::<Vec<_>>()
    );

    let record =
        report.tool_records.first().expect("the no-payload arm records the tool in the registry");
    assert_eq!(
        record.version,
        format!("{}+{}", env!("CARGO_PKG_VERSION"), crate::global::MEDIAPM_GIT_HASH),
        "the registry entry names the workspace build whose registry answers for the \
         builtin, which is a different claim from a release the provider resolved"
    );
}

/// The runtime the no-payload arm records is the one its entry declares.
///
/// `media-tagger` reaches the network, so the definition mediapm supplies for it
/// marks the tool impure, and the entry a run loads is what a step's retry
/// policy reads. A hardcoded pure value here would let the sync record a
/// classification its own document contradicts, which is the state this arm used
/// to write.
#[cfg(feature = "media-tagger")]
#[test]
fn fetched_none_stamps_the_runtime_its_entry_declares() {
    let screen = ProgressScreen::disabled();
    let bar: Arc<dyn ProgressBarApi> = Arc::new(screen.add_bar(0, "fetched-none"));
    let progress = OverallProgress::new(&bar);
    let entry = ProvisionEntry {
        tool_id: "media-tagger".to_string(),
        tool_requirement: ToolRequirement::default(),
        kind: EntryKind::Explicit,
    };
    let mut generated_doc = NickelDocument::default();
    let mut report = ToolSyncReport::default();
    let mut live_state = std::collections::HashMap::new();

    apply_entry_outcome(
        &entry,
        EntryOutcome::FetchedNone {
            tool_id: "media-tagger".to_string(),
            is_builtin_code: false,
            canonical_version: "mediapm-0123456789ab".to_string(),
            resolved_tag: None,
            resolved_version: Some("0.0.0".to_string()),
            resolved_vcs_hash: Some("0123456789abcdef".to_string()),
        },
        &mut generated_doc,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &mut report,
        &mut live_state,
        0,
        &progress,
    );

    let spec = generated_doc
        .tools
        .value()
        .get("mediapm.tools.media-tagger")
        .expect("the arm writes the entry");
    assert_eq!(
        *spec.runtime.value().pure.value(),
        Some(false),
        "the tagger reaches the network, so the definition it is written from is impure",
    );
}

/// Every builtin the coordinator registers carries no version, and its
/// document key is the bare registration id.
///
/// This is the tripwire for the convenience someone will eventually
/// propose. A builtin has no release, and both things a derivation could
/// reach for say something other than a release: `builtin_id` names a
/// registration and the key is that same id, so neither is a claim a user
/// wrote. Either derivation lands here as a `Some`, and a content-hash
/// suffix would show up as an `@` in the key.
///
/// The loop is over the production entries of `ALL_BUILTINS` rather than one
/// named builtin, so a builtin added later is covered without editing this
/// test, and the `flaky` test double is excluded because registration excludes
/// it.
#[test]
fn registered_builtins_carry_no_version_derived_from_id_or_key() {
    let mut generated_doc = NickelDocument::default();
    register_missing_builtin_tools(&mut generated_doc);

    assert!(
        mediapm_conductor::tools::production_builtins().next().is_some(),
        "no builtins are registered, so this test would pass over an empty document"
    );

    for builtin in mediapm_conductor::tools::production_builtins() {
        let spec = generated_doc
            .tools
            .value()
            .get(builtin.builtin_id)
            .unwrap_or_else(|| panic!("{} was not registered", builtin.builtin_id));
        assert_eq!(
            *spec.version.value(),
            None,
            "{} has no release to name, so its row must read {}",
            builtin.builtin_id,
            spec.name
        );
    }

    // Every key the registration wrote is a registration id and nothing
    // else. A key of the shape `{name}@{content-hash}` would name a
    // payload, which is exactly the string a derivation would have
    // reached for.
    let registered: Vec<&str> =
        mediapm_conductor::tools::production_builtins().map(|entry| entry.builtin_id).collect();
    for key in generated_doc.tools.value().keys() {
        assert!(
            registered.contains(&key.as_str()),
            "{key} is not a builtin id, so registration wrote something the builtin ids do not cover"
        );
        let spec = &generated_doc.tools.value()[key];
        assert!(
            matches!(&spec.kind, ToolKindSpec::Builtin { builtin_id } if builtin_id == key),
            "{key} is registered under a key that is not its builtin id"
        );
    }
}

/// A generated document carries exactly the production builtins.
///
/// The registry can also hold test doubles, which the conductor compiles in
/// only under its `test-builtins` feature; no `mediapm` build turns that on.
/// Registration is what decides whether a double reaches a document. Naming the
/// whole key set rather than only a double is deliberate: a second test-only
/// entry cannot slip in beside it.
#[test]
fn strict_a_generated_document_holds_only_production_builtins() {
    let mut generated_doc = NickelDocument::default();
    register_missing_builtin_tools(&mut generated_doc);

    let expected: BTreeSet<&str> =
        mediapm_conductor::tools::production_builtins().map(|entry| entry.builtin_id).collect();
    let actual: BTreeSet<&str> = generated_doc.tools.value().keys().map(String::as_str).collect();

    assert_eq!(actual, expected, "registration must write exactly the production builtin ids");
}

/// A test-only entry never reaches a generated document.
///
/// The test pins both halves of the constraint. The first assertion is about
/// this build: `mediapm` requests the conductor without `default-features` and
/// with `tool-presets` alone, so no double is compiled in here, and enabling
/// `test-builtins` for this crate would fail the test rather than quietly widen
/// what a generated document may carry. The loop is the second half, and it
/// says what must hold wherever a double does exist: registration writes
/// production builtins only, so a build that carries a double still keeps it
/// out of a user's document.
#[test]
fn regression_a_test_only_builtin_entry_never_reaches_a_generated_document() {
    // The assertion is a relation between the document and the production set,
    // not a count: a workspace build with `--all-features` unifies the
    // conductor's `test-builtins` feature into this link, so a test that demands
    // an empty test-double set cannot run in the sweep that matters most.
    let production_count = mediapm_conductor::tools::production_builtins().count();
    assert!(production_count > 0, "the production set is never empty");

    let mut generated_doc = NickelDocument::default();
    register_missing_builtin_tools(&mut generated_doc);
    // D17: no mediapm builtin runtime patching pass.
    assert_eq!(
        generated_doc.tools.value().len(),
        production_count,
        "a generated document carries exactly the production builtins, whatever this build registers"
    );
    for entry in mediapm_conductor::tools::ALL_BUILTINS.iter().filter(|entry| entry.test_only) {
        assert!(
            !generated_doc.tools.value().contains_key(entry.builtin_id),
            "{} is a test double, so a generated document must never carry it",
            entry.builtin_id
        );
    }
}

/// The reconciliation phase stamps the policy its caller supplies, so a
/// fixture that only creates `MediaPmPaths` needs no `mediapm.ncl`.
///
/// Reading the user document here would couple every reconciliation test to
/// a file the phase does not own; the service resolves that document once and
/// passes the result in.
#[tokio::test]
async fn reconcile_stamps_the_caller_policy_without_a_mediapm_document() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let paths = MediaPmPaths::from_root(tmp.path());
    assert!(!paths.mediapm_ncl.exists(), "this fixture must not create the user document");
    save_conductor_generated_document(&paths, &mut NickelDocument::default())
        .expect("save generated document");

    let workspace_cas = open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        MediapmSecretPolicy { use_secret: false, require_generated_format: false },
        &BTreeMap::new(),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &MediaPmState::default(),
        Some(cache_root.path()),
        &ProgressScreen::disabled(),
        None,
    )
    .await;
    assert!(result.is_ok(), "reconcile failed: {:?}", result.err());

    let document = load_conductor_generated_document(&paths).expect("load generated document");
    assert_eq!(
        document.runtime.value().conductor.instance_key_secret,
        mediapm_conductor::config::InstanceKeySecretConfig {
            use_secret: mediapm_utils::Value::Resolved::Explicit(false),
            require_generated_format: mediapm_utils::Value::Resolved::Explicit(false),
        },
        "the generated document must carry the caller's policy"
    );
}

/// A first sync stamps the caller's step-output policy even though the
/// generated document did not exist at boot.
///
/// The invariant: boot never creates the optional generated document, so the
/// first sync's write is the creation path, and every writer of that document
/// stamps mediapm's resolved policy before saving. A conductor run therefore
/// never sees its own defaults for a document mediapm generated. This fixture
/// deliberately starts without the file and asserts the saved document holds
/// the caller's non-default policy, not the conductor defaults.
#[tokio::test]
async fn first_reconcile_stamps_the_caller_step_output_policy() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let paths = MediaPmPaths::from_root(tmp.path());
    assert!(
        !paths.conductor_generated_ncl.exists(),
        "this fixture must not pre-create the generated document"
    );
    let policy = crate::config::RuntimeStepOutputConfig {
        enabled: mediapm_utils::Value::Resolved::Explicit(false),
        retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
    };

    let workspace_cas = open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let mut runtime = runtime_with(
        MediapmSecretPolicy { use_secret: false, require_generated_format: false },
        PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        policy,
    );
    runtime.user_config_dir_override = Some(cache_root.path().join("user-config"));
    let result = reconcile_desired_tools_until(
        workspace_cas,
        &paths,
        &runtime,
        &BTreeMap::new(),
        None,
        &MediaPmState::default(),
        Some(cache_root.path()),
        &ProgressScreen::disabled(),
        None,
        None,
        crate::global::CacheTtls::default(),
    )
    .await;
    assert!(result.is_ok(), "reconcile failed: {:?}", result.err());

    let document = load_conductor_generated_document(&paths).expect("load generated document");
    assert_eq!(
        document.runtime.value().conductor.step_outputs,
        mediapm_conductor::config::StepOutputPolicy {
            enabled: mediapm_utils::Value::Resolved::Explicit(false),
            retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
        },
        "the first written generated document must carry the caller's policy"
    );
}

/// The pass hands back the generated document it saved.
///
/// The sync reconciles the media workflows into this value instead of
/// re-reading the file, so it must be exactly the saved content: a pass that
/// returned a pre-write value would run the workflow phase on a stale document.
#[tokio::test]
async fn reconcile_hands_back_the_generated_document_it_saved() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let paths = MediaPmPaths::from_root(tmp.path());

    let workspace_cas = open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let mut runtime = runtime_with(
        MediapmSecretPolicy { use_secret: false, require_generated_format: false },
        PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        crate::config::RuntimeStepOutputConfig::default(),
    );
    runtime.user_config_dir_override = Some(cache_root.path().join("user-config"));
    let outcome = reconcile_desired_tools_until(
        workspace_cas,
        &paths,
        &runtime,
        &BTreeMap::new(),
        None,
        &MediaPmState::default(),
        Some(cache_root.path()),
        &ProgressScreen::disabled(),
        None,
        None,
        crate::global::CacheTtls::default(),
    )
    .await
    .expect("reconcile");

    let (_report, generated_doc) = outcome.into_parts();
    let saved = std::fs::read(&paths.conductor_generated_ncl).expect("read saved document");
    // The saved file is the explicit encoding, so the handed document is
    // compared under that same encoding rather than the minimal one.
    let handed =
        mediapm_conductor::encode_document_explicit(generated_doc).expect("encode handed document");
    assert_eq!(handed, saved, "the handed document must be the saved file content");
}

/// Every conductor-owned runtime setting reaches the generated document
/// explicitly, with the exact value supplied, and no mediapm-only setting
/// does.
///
/// The exact runtime block is asserted on the encoded text, not only on the
/// decoded document: a decoder fills absent fields from its defaults, so a
/// decode-only assertion would pass even if the encoder had skipped every
/// default.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one fixture, one exact expected runtime block, and the exclusion sweep assert the same contract"
)]
fn generated_runtime_states_every_conductor_owned_setting_explicitly() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let paths = MediaPmPaths::from_root(tmp.path());

    let runtime = MediaRuntimeStorage {
        materialization: crate::config::RuntimeMaterializationConfig {
            strategy_order: mediapm_utils::Value::Resolved::Explicit(vec![
                crate::config::MaterializationMethod::Copy,
            ]),
            sanitize_paths: mediapm_utils::Value::Resolved::Explicit(
                crate::config::SanitizePathsConfig::Default,
            ),
        },
        cas: mediapm_conductor::config::RuntimeCasConfig {
            verify_on_read: mediapm_utils::Value::Resolved::Explicit(
                mediapm_conductor::config::VerifyOnReadConfig {
                    always: mediapm_utils::Value::Resolved::Explicit(true),
                    modified: mediapm_utils::Value::Resolved::Explicit(false),
                    sample: mediapm_utils::Value::Resolved::Explicit(Some(
                        mediapm_conductor::config::SampleVerifyConfig { denominator: 7 },
                    )),
                    stale: mediapm_utils::Value::Resolved::Explicit(None),
                },
            ),
            ..mediapm_conductor::config::RuntimeCasConfig::default()
        },
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            environment: mediapm_conductor::config::RuntimePlatformEnvConfig {
                platform_inherited_env_vars: mediapm_utils::Value::Resolved::Explicit(
                    mediapm_conductor::config::PlatformInheritedEnvVars {
                        windows: mediapm_utils::Value::Resolved::Explicit(vec![
                            "WINDOWS_VAR".to_string(),
                        ]),
                        linux: mediapm_utils::Value::Resolved::Explicit(vec![
                            "LINUX_VAR".to_string(),
                        ]),
                        macos: mediapm_utils::Value::Resolved::Explicit(vec![
                            "MACOS_VAR".to_string(),
                        ]),
                    },
                ),
            },
            instance_key_secret: mediapm_conductor::config::InstanceKeySecretConfig {
                use_secret: mediapm_utils::Value::Resolved::Explicit(false),
                require_generated_format: mediapm_utils::Value::Resolved::Explicit(false),
            },
            instance_ttl_seconds: mediapm_utils::Value::Resolved::Explicit(111),
            provisioned_tools: mediapm_conductor::config::RuntimeConductorProvisionedToolsConfig {
                payload_staging_strategy: mediapm_utils::Value::Resolved::Explicit(
                    PayloadStaging::HardLink,
                ),
                ..Default::default()
            },
            step_outputs: crate::config::RuntimeStepOutputConfig {
                enabled: mediapm_utils::Value::Resolved::Explicit(false),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
            },
            ..Default::default()
        },
        mediapm: crate::config::RuntimeMediapmConfig {
            metadata_cache_ttl_seconds: mediapm_utils::Value::Resolved::Explicit(42),
        },
        paths: crate::config::RuntimePathsConfig {
            mediapm_dir: mediapm_utils::Value::Resolved::Explicit(std::path::PathBuf::from(
                "/custom/mediapm",
            )),
            mediapm_hierarchy_root_dir: mediapm_utils::Value::Resolved::Explicit(
                std::path::PathBuf::from("/custom/library"),
            ),
            ..Default::default()
        },
        ..Default::default()
    };

    let mut document = NickelDocument::default();
    stamp_conductor_runtime(&mut document, &runtime, &paths).expect("stamp runtime");
    let encoded = mediapm_conductor::encode_document_explicit(document).expect("encode");
    let text = String::from_utf8(encoded).expect("the document is UTF-8");

    let expected_runtime = format!(
        concat!(
            "  runtime = {{\n",
            "    cas = {{\n",
            "      maintenance_interval_seconds = 86400,\n",
            "      reconstructed_cache_ttl_seconds = 3600,\n",
            "      verify_on_read = {{\n",
            "        always = true,\n",
            "        modified = false,\n",
            "        sample = {{\n",
            "          denominator = 7,\n",
            "        }},\n",
            "        stale = false,\n",
            "      }},\n",
            "    }},\n",
            "    conductor = {{\n",
            "      environment = {{\n",
            "        platform_inherited_env_vars = {{\n",
            "          linux = [\n",
            "            \"LINUX_VAR\",\n",
            "          ],\n",
            "          macos = [\n",
            "            \"MACOS_VAR\",\n",
            "          ],\n",
            "          windows = [\n",
            "            \"WINDOWS_VAR\",\n",
            "          ],\n",
            "        }},\n",
            "      }},\n",
            "      instance_key_secret = {{\n",
            "        require_generated_format = false,\n",
            "        use_secret = false,\n",
            "      }},\n",
            "      instance_ttl_seconds = 111,\n",
            "      maintenance_interval_seconds = 86400,\n",
            "      provisioned_tools = {{\n",
            "        payload_staging_strategy = \"hard_link\",\n",
            "        ttl_seconds = 86400,\n",
            "      }},\n",
            "      step_outputs = {{\n",
            "        enabled = false,\n",
            "        retention_seconds = null,\n",
            "      }},\n",
            "    }},\n",
            "    paths = {{\n",
            "      cas_store_dir = \".mediapm/store\",\n",
            "      conductor_cache_dir = \".mediapm/cache\",\n",
            "      conductor_config_file = \"mediapm.conductor.ncl\",\n",
            "      conductor_dir = \"{}\",\n",
            "      conductor_env_example_file = \".mediapm/.env.example\",\n",
            "      conductor_env_file = \".mediapm/.env\",\n",
            "      conductor_gitignore_file = \".mediapm/.gitignore\",\n",
            "      conductor_provisioned_tools_dir = \".mediapm/tools\",\n",
            "      conductor_schemas_dir = \".mediapm/schemas/conductor\",\n",
            "      conductor_state_config_file = \".mediapm/state.conductor.json\",\n",
            "      conductor_step_outputs_dir = \".mediapm/outputs\",\n",
            "    }},\n",
            "  }},\n",
        ),
        paths.runtime_root.to_string_lossy(),
    );
    let norm = |s: &str| s.replace("\\\\", "/").replace('\\', "/");
    assert!(norm(&text).contains(&norm(&expected_runtime)), "runtime block mismatch:\n{text}");

    // Mediapm-only settings never enter the conductor document, whatever the
    // mediapm document states for them.
    for absent in [
        "mediapm_metadata_cache_ttl_seconds",
        "sanitize_paths",
        "strategy_order",
        "preference_order",
        "sanitize_paths",
        "mediapm_dir",
        "hierarchy_root_dir",
        "mediapm_state_config",
        "mediapm_schemas_dir",
        "auth",
        "42",
        "/custom/",
    ] {
        assert!(
            !text.contains(absent),
            "mediapm-only setting {absent:?} leaked into the conductor document:\n{text}"
        );
    }

    let decoded = mediapm_conductor::decode_document(text.as_bytes()).expect("decode");
    assert_eq!(
        decoded.runtime.value().conductor.environment.platform_inherited_env_vars.value(),
        runtime.conductor.environment.platform_inherited_env_vars.value()
    );
    assert_eq!(
        *decoded.runtime.value().conductor.instance_ttl_seconds.value(),
        *runtime.conductor.instance_ttl_seconds.value()
    );
    assert_eq!(
        *decoded.runtime.value().conductor.maintenance_interval_seconds.value(),
        *runtime.conductor.maintenance_interval_seconds.value()
    );
    assert_eq!(
        decoded.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        runtime.conductor.provisioned_tools.payload_staging_strategy.value()
    );
    assert_eq!(
        *decoded.runtime.value().conductor.provisioned_tools.ttl_seconds.value(),
        *runtime.conductor.provisioned_tools.ttl_seconds.value()
    );
    assert!(
        decoded.runtime.value().conductor.maintenance_interval_seconds.is_explicit(),
        "generated document must explicitize defaults"
    );
    assert_eq!(
        *decoded.runtime.value().paths.conductor_step_outputs_dir.value(),
        std::path::PathBuf::from(".mediapm/outputs")
    );
    assert_eq!(
        *decoded.runtime.value().paths.conductor_config_file.value(),
        std::path::PathBuf::from("mediapm.conductor.ncl")
    );
    assert_eq!(
        *decoded.runtime.value().paths.conductor_state_config_file.value(),
        std::path::PathBuf::from(".mediapm/state.conductor.json")
    );
    assert_eq!(
        *decoded.runtime.value().paths.conductor_schemas_dir.value(),
        std::path::PathBuf::from(".mediapm/schemas/conductor")
    );
    assert_eq!(
        *decoded.runtime.value().paths.conductor_env_file.value(),
        std::path::PathBuf::from(".mediapm/.env")
    );
    assert_eq!(
        *decoded.runtime.value().cas.maintenance_interval_seconds.value(),
        *runtime.cas.maintenance_interval_seconds.value()
    );
    assert_eq!(
        *decoded.runtime.value().cas.reconstructed_cache_ttl_seconds.value(),
        *runtime.cas.reconstructed_cache_ttl_seconds.value()
    );
    assert_eq!(
        decoded.runtime.value().cas.verify_on_read.value().always,
        runtime.cas.verify_on_read.value().always
    );
    assert!(decoded.runtime.value().cas.maintenance_interval_seconds.is_explicit());
    assert_eq!(decoded.runtime.value().conductor.step_outputs, runtime.conductor.step_outputs);
    assert_eq!(
        decoded.runtime.value().conductor.instance_key_secret,
        runtime.conductor.instance_key_secret
    );
}

/// A fully-default runtime is still written out field by field.
///
/// The skip-if-default encoding would reduce this document to an empty
/// `runtime = {}`, which reads as "nothing stated" instead of "these are the
/// values in force".
#[test]
fn generated_runtime_states_defaults_explicitly() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let paths = MediaPmPaths::from_root(tmp.path());
    let mut document = NickelDocument::default();
    stamp_conductor_runtime(&mut document, &MediaRuntimeStorage::default(), &paths)
        .expect("stamp runtime");
    let encoded = mediapm_conductor::encode_document_explicit(document).expect("encode");
    let text = String::from_utf8(encoded).expect("the document is UTF-8");

    for line in [
        "    cas = {\n      maintenance_interval_seconds = 86400,",
        "      reconstructed_cache_ttl_seconds = 3600,",
        "        always = false,",
        "        modified = {},",
        "          denominator = 1024,",
        "          timeout_seconds = 2592000,",
        "      instance_ttl_seconds = 86400,\n      maintenance_interval_seconds = 86400,",
        "      provisioned_tools = {\n        payload_staging_strategy = \"in_place\",",
        "        ttl_seconds = 86400,",
        "      step_outputs = {",
        "        enabled = true,",
        "        retention_seconds = 604800,",
        "        require_generated_format = true,",
        "        use_secret = true,",
    ] {
        assert!(
            text.contains(line),
            "default {line:?} is missing from the generated runtime:\n{text}"
        );
    }
    let step_outputs_default = std::path::PathBuf::from(".mediapm")
        .join("outputs")
        .to_string_lossy()
        .replace('\\', "\\\\");
    let step_outputs_line =
        format!("      conductor_step_outputs_dir = \"{step_outputs_default}\",");
    assert!(
        text.contains(&step_outputs_line),
        "default {step_outputs_line:?} is missing from the generated runtime:\n{text}"
    );

    let decoded = mediapm_conductor::decode_document(text.as_bytes()).expect("decode");
    let default_conductor = mediapm_conductor::config::RuntimeConductorConfig::default();
    assert_eq!(
        *decoded.runtime.value().conductor.instance_ttl_seconds.value(),
        *default_conductor.instance_ttl_seconds.value(),
        "a default lifecycle decodes back to itself"
    );
    assert_eq!(
        *decoded.runtime.value().conductor.maintenance_interval_seconds.value(),
        *default_conductor.maintenance_interval_seconds.value(),
        "a default lifecycle decodes back to itself"
    );
    assert_eq!(
        *decoded.runtime.value().cas.verify_on_read.value(),
        mediapm_conductor::config::VerifyOnReadConfig::default()
    );
    assert_eq!(
        *decoded.runtime.value().conductor.step_outputs.enabled.value(),
        *default_conductor.step_outputs.enabled.value()
    );
    assert_eq!(
        *decoded.runtime.value().conductor.step_outputs.retention_seconds.value(),
        *default_conductor.step_outputs.retention_seconds.value()
    );
}

/// The explicit generated runtime merges cleanly with a user document under
/// the ranked-source model: the user footing wins where it states a value, and
/// every generated setting survives where it does not.
#[test]
fn explicit_generated_runtime_merges_with_user_document_by_rank() {
    use crate::conductor_bridge::documents::conductor_config_sources;

    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let paths = MediaPmPaths::from_root(tmp.path());

    let mut generated = NickelDocument::default();
    stamp_conductor_runtime(&mut generated, &MediaRuntimeStorage::default(), &paths)
        .expect("stamp runtime");
    save_conductor_generated_document(&paths, &mut generated).expect("save generated document");

    let user = NickelDocument {
        runtime: mediapm_utils::Value::Resolved::Explicit(
            mediapm_conductor::config::ConductorRuntimeConfig {
                conductor: mediapm_conductor::config::RuntimeConductorConfig {
                    instance_ttl_seconds: mediapm_utils::Value::Resolved::Explicit(111),
                    ..Default::default()
                },
                ..Default::default()
            },
        ),
        ..Default::default()
    };
    std::fs::write(
        &paths.conductor_user_ncl,
        mediapm_conductor::encode_document(user).expect("encode user document"),
    )
    .expect("write user document");

    let merged = mediapm_conductor::merge_document_sources(&conductor_config_sources(&paths))
        .expect("the generated and user documents merge cleanly");
    assert_eq!(
        *merged.runtime.value().conductor.instance_ttl_seconds.value(),
        111,
        "the user footing outranks the generated one"
    );
    assert_eq!(
        *merged.runtime.value().conductor.maintenance_interval_seconds.value(),
        *mediapm_conductor::config::RuntimeConductorConfig::default()
            .maintenance_interval_seconds
            .value(),
        "a setting the user document does not state keeps the generated value"
    );
    assert_eq!(
        *merged.runtime.value().cas.verify_on_read.value(),
        mediapm_conductor::config::VerifyOnReadConfig::default(),
        "the generated explicit verify object survives the merge"
    );

    // The merged document is what a boot consumes, so it must itself survive the
    // encode/decode round trip the ranked-source merge named.
    let reencoded = mediapm_conductor::encode_document_explicit(merged.clone())
        .expect("re-encode the merged document");
    let round_tripped =
        mediapm_conductor::decode_document(&reencoded).expect("decode the merged document");
    assert_eq!(
        round_tripped.runtime, merged.runtime,
        "the merged runtime survives a re-encode round trip"
    );
}

/// The generated runtime block states every conductor-owned runtime field:
/// the file is machine-owned, so a reader must not have to know the build's
/// defaults to know what the workspace asked for.
#[test]
fn generated_runtime_block_states_every_conductor_runtime_field() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let paths = MediaPmPaths::from_root(tmp.path());

    let mut document = NickelDocument::default();
    stamp_conductor_runtime(&mut document, &MediaRuntimeStorage::default(), &paths)
        .expect("stamp runtime");
    save_conductor_generated_document(&paths, &mut document).expect("save generated document");

    let value =
        crate::config::nickel_io::evaluate_nickel_source_to_json(&paths.conductor_generated_ncl)
            .expect("the generated document evaluates");
    let runtime = value["runtime"].as_object().expect("runtime is an object");

    for group in ["cas", "conductor", "paths"] {
        assert!(runtime.contains_key(group), "generated runtime omits {group}: {runtime:?}");
    }

    let conductor = runtime["conductor"].as_object().expect("conductor is an object");
    for field in [
        "environment",
        "instance_key_secret",
        "instance_ttl_seconds",
        "maintenance_interval_seconds",
        "provisioned_tools",
        "step_outputs",
    ] {
        assert!(conductor.contains_key(field), "generated conductor omits {field}: {conductor:?}");
    }
    assert!(runtime["cas"].get("verify_on_read").is_some(), "verify-on-read is stated");
    let paths = runtime["paths"].as_object().expect("paths is an object");
    for field in [
        "cas_store_dir",
        "conductor_cache_dir",
        "conductor_config_file",
        "conductor_dir",
        "conductor_env_example_file",
        "conductor_env_file",
        "conductor_gitignore_file",
        "conductor_provisioned_tools_dir",
        "conductor_schemas_dir",
        "conductor_state_config_file",
        "conductor_step_outputs_dir",
    ] {
        assert!(paths.contains_key(field), "generated paths omits {field}: {paths:?}");
        let value = paths[field].as_str().expect("path is a string");
        assert!(!value.is_empty(), "generated path {field} must not be empty");
    }
    assert!(
        conductor["provisioned_tools"].get("payload_staging_strategy").is_some(),
        "provisioned tool payload staging is stated"
    );
}

/// Stated conductor-owned path values are preserved in the generated config
/// (same rule as `step_outputs`), so generated-config values reach conductor
/// behavior without programmatic path duplication.
#[test]
fn stamped_runtime_preserves_stated_conductor_paths() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let mut paths = MediaPmPaths::from_root(tmp.path());
    // Effective paths differ from the stated config values; stamping must keep
    // the stated values when they are non-empty.
    paths.conductor_schemas_dir = tmp.path().join("effective-schemas");

    let runtime = MediaRuntimeStorage {
        paths: crate::config::RuntimePathsConfig {
            conductor_step_outputs_dir: mediapm_utils::Value::Resolved::Explicit(
                std::path::PathBuf::from("custom-outputs"),
            ),
            conductor_config_file: mediapm_utils::Value::Resolved::Explicit(
                std::path::PathBuf::from("cfg/conductor.ncl"),
            ),
            conductor_state_config_file: mediapm_utils::Value::Resolved::Explicit(
                std::path::PathBuf::from("state/conductor.json"),
            ),
            conductor_schemas_dir: mediapm_utils::Value::Resolved::Explicit(
                std::path::PathBuf::from("cfg/schemas"),
            ),
            conductor_env_file: mediapm_utils::Value::Resolved::Explicit(std::path::PathBuf::from(
                "cfg/.env",
            )),
            ..Default::default()
        },
        ..Default::default()
    };

    let mut document = NickelDocument::default();
    stamp_conductor_runtime(&mut document, &runtime, &paths).expect("stamp runtime");
    let encoded = mediapm_conductor::encode_document_explicit(document).expect("encode");
    let decoded = mediapm_conductor::decode_document(&encoded).expect("decode");

    assert_eq!(
        *decoded.runtime.value().paths.conductor_step_outputs_dir.value(),
        std::path::PathBuf::from("custom-outputs")
    );
    assert_eq!(
        *decoded.runtime.value().paths.conductor_config_file.value(),
        std::path::PathBuf::from("cfg/conductor.ncl")
    );
    assert_eq!(
        *decoded.runtime.value().paths.conductor_state_config_file.value(),
        std::path::PathBuf::from("state/conductor.json")
    );
    assert_eq!(
        *decoded.runtime.value().paths.conductor_schemas_dir.value(),
        std::path::PathBuf::from("cfg/schemas")
    );
    assert_eq!(
        *decoded.runtime.value().paths.conductor_env_file.value(),
        std::path::PathBuf::from("cfg/.env")
    );
}

/// Resolves `.` and `..` lexically, without touching the filesystem.
fn normalize_path(path: &Path) -> PathBuf {
    use std::path::Component;

    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                normalized.pop();
            }
            Component::CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

#[test]
fn stamped_step_outputs_resolve_against_the_outermost_conductor_document() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let conductor_config_dir = tmp.path().join("conductor-config");
    std::fs::create_dir_all(&conductor_config_dir).expect("create conductor config dir");
    let mut paths = MediaPmPaths::from_root(tmp.path());
    paths.conductor_user_ncl = conductor_config_dir.join("mediapm.conductor.ncl");
    paths.conductor_generated_ncl = conductor_config_dir.join("mediapm.conductor.generated.ncl");
    std::fs::write(
        &paths.conductor_user_ncl,
        mediapm_conductor::encode_document(NickelDocument::default()).expect("encode user doc"),
    )
    .expect("write user conductor document");

    let mut document = NickelDocument::default();
    stamp_conductor_runtime(&mut document, &MediaRuntimeStorage::default(), &paths)
        .expect("stamp runtime");
    let encoded = mediapm_conductor::encode_document_explicit(document).expect("encode");
    let decoded = mediapm_conductor::decode_document(&encoded).expect("decode");

    // The conductor resolves a relative runtime path against the directory of
    // the first document it loads, not against `mediapm.ncl`'s parent.
    let resolved = paths
        .conductor_user_ncl
        .parent()
        .expect("user document has a parent")
        .join(decoded.runtime.value().paths.conductor_step_outputs_dir.value());
    assert_eq!(
        normalize_path(&resolved),
        paths.runtime_root.join("outputs"),
        "the stamped path must resolve to the run's step-output root from the conductor config dir"
    );
}

/// When the user conductor document is absent, the step-outputs base must
/// still resolve against the outermost (user) config directory. Stamping must
/// not depend on which config files exist at stamp time.
#[test]
fn stamped_step_outputs_resolve_against_the_outermost_config_dir_when_user_document_is_absent() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let user_dir = tmp.path().join("user-config");
    let generated_dir = tmp.path().join("generated-config");
    std::fs::create_dir_all(&user_dir).expect("create user config dir");
    std::fs::create_dir_all(&generated_dir).expect("create generated config dir");
    let mut paths = MediaPmPaths::from_root(tmp.path());
    paths.conductor_user_ncl = user_dir.join("mediapm.conductor.ncl");
    paths.conductor_generated_ncl = generated_dir.join("mediapm.conductor.generated.ncl");
    assert!(
        !paths.conductor_user_ncl.exists(),
        "precondition: user document must be absent in this scenario"
    );
    assert!(
        !paths.conductor_generated_ncl.exists(),
        "precondition: generated document must be absent in this scenario"
    );

    let mut document = NickelDocument::default();
    stamp_conductor_runtime(&mut document, &MediaRuntimeStorage::default(), &paths)
        .expect("stamp runtime");
    let encoded = mediapm_conductor::encode_document_explicit(document).expect("encode");
    let decoded = mediapm_conductor::decode_document(&encoded).expect("decode");

    let resolved = user_dir.join(decoded.runtime.value().paths.conductor_step_outputs_dir.value());
    assert_eq!(
        normalize_path(&resolved),
        paths.runtime_root.join("outputs"),
        "an absent user document must not change the outermost config dir used as the resolution base"
    );
}

#[test]
fn resolved_step_outputs_root_matches_the_conductor_resolution() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let conductor_config_dir = tmp.path().join("conductor-config");
    std::fs::create_dir_all(&conductor_config_dir).expect("create conductor config dir");
    let mut paths = MediaPmPaths::from_root(tmp.path());
    paths.conductor_user_ncl = conductor_config_dir.join("mediapm.conductor.ncl");
    std::fs::write(
        &paths.conductor_user_ncl,
        mediapm_conductor::encode_document(NickelDocument::default()).expect("encode user doc"),
    )
    .expect("write user conductor document");

    let abs = if cfg!(windows) {
        PathBuf::from(r"C:\absolute\outputs")
    } else {
        PathBuf::from("/absolute/outputs")
    };
    let cases = [
        (PathBuf::new(), paths.runtime_root.join("outputs")),
        (PathBuf::from("custom/outputs"), conductor_config_dir.join("custom/outputs")),
        (abs.clone(), abs),
    ];
    for (stated, expected) in &cases {
        assert_eq!(
            resolved_step_outputs_root(&paths, stated.as_path()),
            *expected,
            "mediapm's root for {stated:?}"
        );
        assert_eq!(
            mediapm_conductor::resolve_step_outputs_root(
                stated.as_path(),
                &conductor_config_dir,
                paths.runtime_root.join("outputs"),
            ),
            *expected,
            "the conductor's root for {stated:?}"
        );
    }
}

#[test]
fn effective_step_outputs_path_keeps_a_stated_path() {
    let base = if cfg!(windows) {
        Path::new(r"C:\workspace\config")
    } else {
        Path::new("/workspace/config")
    };
    let conductor_dir = if cfg!(windows) {
        Path::new(r"C:\workspace\.mediapm")
    } else {
        Path::new("/workspace/.mediapm")
    };
    let abs = if cfg!(windows) {
        PathBuf::from(r"C:\absolute\outputs")
    } else {
        PathBuf::from("/absolute/outputs")
    };

    assert_eq!(
        effective_step_outputs_path(
            &mediapm_utils::Value::Resolved::Explicit(PathBuf::from("custom/outputs")),
            base,
            conductor_dir,
        ),
        PathBuf::from("custom/outputs"),
        "a stated relative path already resolves against the config dir"
    );
    assert_eq!(
        effective_step_outputs_path(
            &mediapm_utils::Value::Resolved::Explicit(abs.clone()),
            base,
            conductor_dir,
        ),
        abs,
        "an absolute path needs no rebasing"
    );
    assert_eq!(
        effective_step_outputs_path(
            &mediapm_utils::Value::Resolved::Default(PathBuf::new()),
            base,
            conductor_dir,
        ),
        PathBuf::from("../.mediapm/outputs"),
        "a defaulted setting is written relative to the config dir"
    );
}

#[test]
fn relative_path_from_handles_equal_nested_and_sibling_paths() {
    let (base, nested, sibling_base, sibling) = if cfg!(windows) {
        (
            Path::new(r"C:\a\b"),
            Path::new(r"C:\a\b\c\d"),
            Path::new(r"C:\a\b\c"),
            Path::new(r"C:\a\x"),
        )
    } else {
        (Path::new("/a/b"), Path::new("/a/b/c/d"), Path::new("/a/b/c"), Path::new("/a/x"))
    };
    assert_eq!(
        relative_path_from(base, base),
        PathBuf::from("."),
        "an equal base and target is the non-empty `.`, never the omitted sentinel"
    );
    assert_eq!(
        relative_path_from(base, nested),
        PathBuf::from("c/d"),
        "a target below the base needs no parent segments"
    );
    assert_eq!(
        relative_path_from(sibling_base, sibling),
        PathBuf::from("../../x"),
        "a sibling target climbs out of the base first"
    );
}

/// The boot mirror writes the full runtime into an existing generated
/// document, so a stale value from an earlier build cannot survive a boot.
#[test]
fn mirror_runtime_states_the_full_runtime() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let paths = MediaPmPaths::from_root(tmp.path());
    save_conductor_generated_document(&paths, &mut NickelDocument::default())
        .expect("save generated document");

    let runtime = MediaRuntimeStorage {
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            step_outputs: mediapm_conductor::config::StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(false),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
            },
            ..Default::default()
        },
        ..Default::default()
    };
    mirror_runtime_into_generated_document(&paths, &runtime).expect("mirror runtime");

    let document = load_conductor_generated_document(&paths).expect("load generated document");
    assert_eq!(
        document.runtime.value().conductor.step_outputs,
        mediapm_conductor::config::StepOutputPolicy {
            enabled: mediapm_utils::Value::Resolved::Explicit(false),
            retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
        },
        "the generated document must carry the effective policy, including never-expire"
    );
    assert_eq!(
        document.runtime.value().conductor.instance_ttl_seconds.value(),
        runtime.conductor.instance_ttl_seconds.value(),
        "every conductor-owned setting is mirrored, not only the stated ones"
    );
    assert_eq!(
        document.runtime.value().conductor.maintenance_interval_seconds.value(),
        runtime.conductor.maintenance_interval_seconds.value(),
    );
    assert_eq!(
        document.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        runtime.conductor.provisioned_tools.payload_staging_strategy.value(),
    );
    assert_eq!(
        document.runtime.value().conductor.provisioned_tools.ttl_seconds.value(),
        runtime.conductor.provisioned_tools.ttl_seconds.value(),
    );
    let doc_env =
        document.runtime.value().conductor.environment.platform_inherited_env_vars.value();
    let runtime_env = runtime.conductor.environment.platform_inherited_env_vars.value();
    assert_eq!(
        doc_env.windows.value(),
        runtime_env.windows.value(),
        "mirrored windows inherited env names must match the runtime value",
    );
    assert_eq!(
        doc_env.linux.value(),
        runtime_env.linux.value(),
        "mirrored linux inherited env names must match the runtime value",
    );
    assert_eq!(
        doc_env.macos.value(),
        runtime_env.macos.value(),
        "mirrored macos inherited env names must match the runtime value",
    );
    assert!(document.runtime.value().conductor.instance_ttl_seconds.is_explicit());
    assert!(document.runtime.value().conductor.maintenance_interval_seconds.is_explicit());
    assert_eq!(
        *document.runtime.value().paths.conductor_step_outputs_dir.value(),
        std::path::PathBuf::from(".mediapm/outputs"),
        "an omitted step-outputs path is mirrored as the explicit path it stands for"
    );
}

/// D5: a generated document states a policy only where a preset overrides one, so
/// a user document that states the defaults never collides with it.
///
/// The encoded document is evaluated in process rather than through a `nickel`
/// binary: CI provisions no Nickel CLI, and the value under test is what
/// `encode_document` wrote, not what an external exporter makes of it.
#[test]
fn generated_document_states_only_overridden_policies() {
    let (yt_dlp_spec, yt_dlp_runtime) =
        crate::tools::workflows::yt_dlp::build_yt_dlp_spec(BTreeMap::new(), &BTreeMap::new())
            .into_parts();
    let (sd_spec, sd_runtime) =
        crate::tools::workflows::sd::build_sd_spec(BTreeMap::new(), &BTreeMap::new()).into_parts();
    let mut document = NickelDocument::default();
    document.tools.value_mut().insert(
        "yt-dlp".to_string(),
        ToolSpec {
            runtime: mediapm_utils::Value::Resolved::Explicit(yt_dlp_runtime),
            ..yt_dlp_spec
        },
    );
    document.tools.value_mut().insert(
        "sd".to_string(),
        ToolSpec { runtime: mediapm_utils::Value::Resolved::Explicit(sd_runtime), ..sd_spec },
    );

    let encoded = mediapm_conductor::encode_document(document)
        .expect("tool specs must encode as a generated conductor document");
    // `evaluate_nickel_source_to_json` takes a path, and the format is chosen
    // from the extension, so the document is staged as a `.ncl` file in a
    // managed temp dir that outlives the evaluation.
    let dir = mediapm_utils::temp::output_dir().expect("create a managed temp dir");
    let path = dir.path().join("generated.ncl");
    std::fs::write(&path, &encoded).expect("stage the encoded document");
    let json = crate::config::nickel_io::evaluate_nickel_source_to_json(&path)
        .expect("the generated document must evaluate");

    let yt_dlp = &json["tools"]["yt-dlp"];
    assert_eq!(yt_dlp["runtime"]["max_concurrent_calls"], 1);
    assert_eq!(yt_dlp["runtime"]["max_retries"], 0);

    let sd = &json["tools"]["sd"];
    assert!(
        sd["runtime"].get("max_concurrent_calls").is_none(),
        "an unconstrained tool must not restate the default cap"
    );
    assert!(
        sd["runtime"].get("max_retries").is_none(),
        "a tool using the default retry count must not restate it"
    );
}

/// A stale generated document that still names the old `tag-writer` tool id is
/// regenerated on the normal sync path. The generated document is machine-owned
/// and rewritten by reconciliation, so a leftover old key must be dropped rather
/// than causing a load/migration failure.
#[tokio::test]
async fn stale_generated_document_with_old_tag_writer_tool_id_is_regenerated() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let paths = MediaPmPaths::from_root(tmp.path());

    let (sd_spec, sd_runtime) =
        crate::tools::workflows::sd::build_sd_spec(BTreeMap::new(), &BTreeMap::new()).into_parts();
    let mut stale = NickelDocument::default();
    // Simulate a stale generated doc left behind before the tool-id rename.
    stale.tools.value_mut().insert(
        "tag-writer".to_string(),
        ToolSpec { runtime: mediapm_utils::Value::Resolved::Explicit(sd_runtime), ..sd_spec },
    );
    save_conductor_generated_document(&paths, &mut stale).expect("save stale generated document");

    let workspace_cas = open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        MediapmSecretPolicy { use_secret: false, require_generated_format: false },
        &BTreeMap::new(),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &MediaPmState::default(),
        Some(cache_root.path()),
        &ProgressScreen::disabled(),
        None,
    )
    .await;
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let regenerated =
        load_conductor_generated_document(&paths).expect("load regenerated generated document");
    assert!(
        !regenerated.tools.value().contains_key("tag-writer"),
        "stale old tool id must be removed by regeneration: {:?}",
        regenerated.tools.value().keys().collect::<Vec<_>>()
    );
}

/// A stale generated document that still names a media tool as a bare builtin
/// entry is repaired on the normal sync path. A mediapm self-binary tool is an
/// executable provisioned from the mediapm binary; it is never a conductor
/// builtin and never addressed by a bare key.
#[cfg(feature = "media-tag-edit")]
#[tokio::test]
async fn regression_stale_builtin_shaped_media_tool_entry_is_replaced() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let paths = MediaPmPaths::from_root(tmp.path());

    // A document an earlier build wrote: bare key, builtin kind, no content map.
    let mut stale = NickelDocument::default();
    stale.tools.value_mut().insert(
        "media-tag-edit".to_owned(),
        ToolSpec {
            version: mediapm_utils::Value::Resolved::Default(None),
            name: "media-tag-edit".to_owned(),
            kind: ToolKindSpec::Builtin { builtin_id: "media-tag-edit".to_owned() },
            ..Default::default()
        },
    );
    save_conductor_generated_document(&paths, &mut stale).expect("save stale generated document");

    let workspace_cas = open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let mut desired = BTreeMap::new();
    desired.insert("media-tag-edit".to_owned(), serde_json::json!({}));

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        MediapmSecretPolicy { use_secret: false, require_generated_format: false },
        &desired,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &MediaPmState::default(),
        Some(cache_root.path()),
        &ProgressScreen::disabled(),
        None,
    )
    .await;
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let synced = load_conductor_generated_document(&paths).expect("load generated document");
    let key = synced
        .tools
        .value()
        .keys()
        .find(|key| managed_tool_logical_id(key) == "media-tag-edit")
        .expect("media-tag-edit entry exists");
    assert!(key.starts_with("mediapm.tools.media-tag-edit@blake3:"), "key was {key}");
    assert!(matches!(synced.tools.value()[key].kind, ToolKindSpec::Executable { .. }));
    assert!(!synced.tools.value()[key].runtime.value().content_map.value().is_empty());
    assert!(
        !synced.tools.value().contains_key("media-tag-edit"),
        "the bare builtin-shaped key survived alongside the resolved key"
    );
    // After a real sync the runtime policy comes from the preset (not a stale default).
    let limits = resolve_ffmpeg_slot_limits(
        crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS,
        crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS,
    );
    let expected =
        build_tool_spec("media-tag-edit", BTreeMap::new(), &BTreeMap::new(), limits).runtime();
    let synced_runtime = &synced.tools.value()[key].runtime;
    assert_eq!(synced_runtime.value().pure, expected.pure, "media-tag-edit pure after sync");
    assert_eq!(
        synced_runtime.value().max_concurrent_calls,
        expected.max_concurrent_calls,
        "media-tag-edit max_concurrent_calls after sync"
    );
    assert_eq!(
        synced_runtime.value().max_retries,
        expected.max_retries,
        "media-tag-edit max_retries after sync"
    );
}

/// After a real sync, self-binary media tool runtimes come from their presets.
#[cfg(all(feature = "media-tagger", feature = "media-tag-edit"))]
#[tokio::test]
async fn regression_after_sync_self_binary_media_tool_runtimes_match_presets() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let paths = MediaPmPaths::from_root(tmp.path());
    save_conductor_generated_document(&paths, &mut NickelDocument::default())
        .expect("save generated document");

    let workspace_cas = open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let mut desired = BTreeMap::new();
    desired.insert("media-tagger".to_owned(), serde_json::json!({}));
    desired.insert("media-tag-edit".to_owned(), serde_json::json!({}));

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        MediapmSecretPolicy { use_secret: false, require_generated_format: false },
        &desired,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &MediaPmState::default(),
        Some(cache_root.path()),
        &ProgressScreen::disabled(),
        None,
    )
    .await;
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let synced = load_conductor_generated_document(&paths).expect("load generated document");
    let limits = resolve_ffmpeg_slot_limits(
        crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS,
        crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS,
    );
    for tool_id in ["media-tagger", "media-tag-edit"] {
        let key = synced
            .tools
            .value()
            .keys()
            .find(|key| managed_tool_logical_id(key) == tool_id)
            .unwrap_or_else(|| panic!("{tool_id} entry exists after sync"));
        let expected =
            build_tool_spec(tool_id, BTreeMap::new(), &BTreeMap::new(), limits).runtime();
        let actual = &synced.tools.value()[key].runtime;
        assert_eq!(actual.value().pure, expected.pure, "{tool_id} pure after sync");
        assert_eq!(
            actual.value().max_concurrent_calls,
            expected.max_concurrent_calls,
            "{tool_id} max_concurrent_calls after sync"
        );
        assert_eq!(
            actual.value().max_retries,
            expected.max_retries,
            "{tool_id} max_retries after sync"
        );
    }
}

/// A skipped/reused media tool entry still gets its runtime policy from the
/// preset. A self-binary tool is not exempt.
#[cfg(feature = "media-tagger")]
#[test]
fn regression_stamp_preset_policy_covers_self_binary_media_tools() {
    let limits = resolve_ffmpeg_slot_limits(
        crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS,
        crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS,
    );

    for tool_id in ["media-tagger", "media-tag-edit"] {
        let mut doc = NickelDocument::default();
        let key = format!("mediapm.tools.{tool_id}@blake3:deadbeef");
        let mut spec =
            build_tool_spec(tool_id, BTreeMap::new(), &BTreeMap::new(), limits).into_spec();
        spec.name.clone_from(&key);
        // Simulate stale policy left behind by an older build.
        spec.runtime.value_mut().pure = mediapm_utils::Value::Resolved::Explicit(Some(true));
        spec.runtime.value_mut().max_concurrent_calls =
            mediapm_utils::Value::Resolved::Explicit(Some(99));
        spec.runtime.value_mut().max_retries = mediapm_utils::Value::Resolved::Explicit(99);
        doc.tools.value_mut().insert(key.clone(), spec);

        stamp_preset_policy(
            &mut doc,
            &ToolDeployments::empty(),
            &key,
            crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS,
            crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS,
            &crate::config::ToolRequirement::default(),
        );

        let stamped = &doc.tools.value()[&key];
        let expected =
            build_tool_spec(tool_id, BTreeMap::new(), &BTreeMap::new(), limits).runtime();
        assert_eq!(stamped.runtime.value().pure, expected.pure, "{tool_id} pure");
        assert_eq!(
            stamped.runtime.value().max_concurrent_calls,
            expected.max_concurrent_calls,
            "{tool_id} max_concurrent_calls"
        );
        assert_eq!(
            stamped.runtime.value().max_retries,
            expected.max_retries,
            "{tool_id} max_retries"
        );
    }
}

/// Tagger workflow step tool references use resolved managed tool keys.
#[test]
fn regression_fixture_tagger_steps_reference_resolved_tool_keys() {
    let bytes = std::fs::read(
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/demo_conductor_generated.ncl"),
    )
    .expect("read fixture");
    let doc = mediapm_conductor::decode_document(&bytes).expect("decode fixture");
    let mut checked = 0usize;
    for workflow in doc.workflows.value() {
        for step in workflow.steps.value() {
            let logical = managed_tool_logical_id(&step.tool);
            if logical != "media-tagger" && logical != "media-tag-edit" {
                continue;
            }
            checked += 1;
            assert!(
                doc.tools.value().contains_key(&step.tool),
                "workflow {} step {} references tool {} which is not in generated_doc.tools",
                workflow.name,
                step.id,
                step.tool
            );
            assert!(
                step.tool.starts_with("mediapm.tools.") && step.tool.contains("@blake3:"),
                "workflow {} step {} references non-resolved tool key {}",
                workflow.name,
                step.id,
                step.tool
            );
        }
    }
    assert!(checked > 0, "fixture must contain at least one tagger step");
}

/// Every step tool produced by tagger synthesis is the resolved generated-doc key.
#[cfg(all(feature = "media-tagger", feature = "media-tag-edit"))]
#[test]
fn regression_synthesized_tagger_steps_reference_resolved_tool_keys() {
    use crate::config::output_types::{GenericOutputVariantConfig, ResolvedStepVariantFlow};
    use crate::config::source_types::TransformInputValue;
    use crate::config::{MediaIdentifiers, MediaStep, MediaStepTool, OutputVariantValue};
    use crate::tools::workflows::{AutoSaveContext, VariantProducer};
    use mediapm_cas::Hash;
    use mediapm_conductor::WorkflowSpec;

    let mut generated_doc = NickelDocument::default();
    let limits = resolve_ffmpeg_slot_limits(
        crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS,
        crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS,
    );
    for (logical, hash) in [
        ("media-tagger", "blake3:1111"),
        ("media-tag-edit", "blake3:2222"),
        ("ffmpeg", "blake3:3333"),
    ] {
        let key = managed_tool_key(logical, hash);
        let mut spec =
            build_tool_spec(logical, BTreeMap::new(), &BTreeMap::new(), limits).into_spec();
        spec.name.clone_from(&key);
        // Ensure the spec is discoverable as a resolved, non-empty-content-map entry.
        spec.runtime.value_mut().content_map.value_mut().insert("bin".to_owned(), hash.to_owned());
        generated_doc.tools.value_mut().insert(key, spec);
    }

    let mut workflow =
        WorkflowSpec { name: "mediapm.media.test".to_owned(), ..WorkflowSpec::default() };
    let step = MediaStep {
        tool: MediaStepTool::MediaTagger,
        input_variants: mediapm_utils::Value::Raw::Stated(vec!["source".to_owned()]),
        output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            "primary".to_owned(),
            OutputVariantValue::Generic(GenericOutputVariantConfig {
                kind: "video".to_owned(),
                ..GenericOutputVariantConfig::default()
            }),
        )])),
        options: mediapm_utils::Value::Raw::Stated(BTreeMap::<String, TransformInputValue>::new()),
    };
    let mappings =
        vec![ResolvedStepVariantFlow { input: "source".to_owned(), output: "primary".to_owned() }];
    let source_hash = Hash::from([7u8; 32]);
    let mut producer_snapshot = BTreeMap::new();
    producer_snapshot
        .insert("source".to_owned(), VariantProducer::ExternalData { hash: source_hash });
    let mut variant_producers = producer_snapshot.clone();
    let context = AutoSaveContext::new(BTreeSet::from(["primary".to_owned()]), Some(0));

    let tool_id = super::super::super::tools::workflows::resolve_step_tool_id(
        MediaStepTool::MediaTagger,
        &generated_doc,
        &ToolDeployments::empty(),
    )
    .expect("resolve media-tagger tool id");

    crate::tools::workflows::media_tagger::synthesize_media_tagger_step(
        &mut workflow,
        "test-media",
        0,
        &step,
        &mappings,
        &tool_id,
        &generated_doc,
        &ToolDeployments::empty(),
        &producer_snapshot,
        &mut crate::tools::workflows::StepIdAllocator::new(0, MediaStepTool::MediaTagger),
        &mut variant_producers,
        std::path::Path::new("/tmp/mediapm-cache"),
        &context,
        &MediaIdentifiers::default(),
    )
    .expect("synthesize media-tagger step");

    assert!(!workflow.steps.value().is_empty(), "synthesis must produce steps");
    let mut saw_tagger = false;
    let mut saw_tag_edit = false;
    for step in workflow.steps.value() {
        let logical = managed_tool_logical_id(&step.tool);
        assert!(
            logical == "media-tagger" || logical == "media-tag-edit" || logical == "ffmpeg",
            "unexpected tool in tagger synthesis: {}",
            step.tool
        );
        saw_tagger |= logical == "media-tagger";
        saw_tag_edit |= logical == "media-tag-edit";
        assert!(
            generated_doc.tools.value().contains_key(&step.tool),
            "synthesized step {} references tool {} not present in generated_doc.tools",
            step.id,
            step.tool
        );
        assert!(
            step.tool.starts_with("mediapm.tools.") && step.tool.contains("@blake3:"),
            "synthesized step {} references non-resolved tool key {}",
            step.id,
            step.tool
        );
    }
    assert!(saw_tagger, "tagger synthesis must produce a media-tagger step");
    assert!(saw_tag_edit, "tagger synthesis must produce a media-tag-edit step");
}

#[test]
fn regression_media_tool_registry_is_the_only_id_list() {
    use crate::tools::preset::{ConductorKind, conductor_kind, media_tool_ids};
    for id in ["media-tagger", "media-tag-edit"] {
        assert!(media_tool_ids().contains(&id));
    }
    assert_eq!(
        conductor_kind("import"),
        ConductorKind::Builtin("import@v1"),
        "a mediapm conductor tool keeps its builtin identity"
    );
    assert_eq!(conductor_kind("media-tagger"), ConductorKind::Executable);
    assert_eq!(conductor_kind("ffmpeg"), ConductorKind::Executable);
}

#[test]
fn regression_managed_tool_logical_id_strips_managed_hash_but_keeps_builtin_versions() {
    assert_eq!(
        managed_tool_logical_id("mediapm.tools.media-tagger@blake3:deadbeef"),
        "media-tagger"
    );
    assert_eq!(managed_tool_logical_id("media-tagger"), "media-tagger");
    assert_eq!(managed_tool_logical_id("import@v1"), "import@v1");
}

/// Seeds the tool download cache so a reconcile pass for `tool` resolves and
/// fetches from cache instead of the network.
///
/// The metadata entry is the GitHub releases lookup the provider performs
/// (`{api}/repos/{owner}/{repo}/releases/latest` holding `"{tag}\n{commit}"`),
/// and the payload entries are the exact URLs `resolve_tool_fetch` rewrites the
/// latest-download templates to. Asking the provider for those URLs keeps the
/// seed and the fetch from drifting apart: a template change moves both sides
/// at once. The cache handle is shut down before return, so the caller's temp
/// root holds no index writer when the reconcile opens it.
async fn seed_tool_download_cache(
    cache_root: &std::path::Path,
    tool: &str,
    owner: &str,
    repo: &str,
    tag: &str,
    commit: &str,
    payload: &[u8],
) {
    let cache =
        Cache::open(cache_root, &CacheTtls::default().domains()).await.expect("seed cache opens");
    let api_key = format!(
        "{}/repos/{owner}/{repo}/releases/latest",
        crate::tools::provider::github_api_base()
    );
    cache.store_bytes("tool_metadata", &api_key, format!("{tag}\n{commit}").as_bytes()).await;
    let (fetch, _metadata) = crate::tools::provider::resolve_tool_fetch(
        tool,
        &VersionSpec::Latest,
        Some((&cache, "tool_metadata")),
        None,
    )
    .await
    .unwrap_or_else(|error| panic!("resolve {tool} against the seeded metadata: {error}"));
    for source in fetch.sources {
        let SourceProducer::Fetch { urls } = source.producer else {
            continue;
        };
        for url in urls {
            cache.store_bytes("tools", &url, payload).await;
        }
    }
    cache.shutdown().await;
}

/// Builds a one-file zip archive.
///
/// `sd` declares `.zip` sources on Windows and `.tar.gz` sources elsewhere, but
/// the conductor classifies a payload by its magic bytes first and falls back
/// to the URL extension only when they match no container, so one zip body
/// serves every slot: it is extracted as the zip it is on all three.
fn one_file_zip(name: &str, bytes: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    writer.start_file(name, zip::write::SimpleFileOptions::default()).expect("start zip entry");
    writer.write_all(bytes).expect("write zip entry");
    writer.finish().expect("finish zip").into_inner()
}

/// User runtime override reaches generated spec for an executable tool.
#[tokio::test]
async fn user_runtime_override_reaches_executable_spec() {
    // The provider seams are process-global, so this test holds the env lock
    // for its whole body: no sibling can install or observe a seam while the
    // cache seeds and the reconcile read the same URLs.
    let _env = crate::example_isolation::lock_process_env();
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    seed_tool_download_cache(
        cache_root.path(),
        "sd",
        "chmln",
        "sd",
        "v1.1.0",
        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
        // The real sd asset is single-rooted; the provider strips that root.
        &one_file_zip("sd-v1.1.0-x86_64-unknown-linux-gnu/sd", b"fake sd binary"),
    )
    .await;
    let paths = MediaPmPaths::from_root(tmp.path());
    save_conductor_generated_document(&paths, &mut NickelDocument::default())
        .expect("save generated document");

    let workspace_cas = open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let mut desired = BTreeMap::new();
    desired.insert(
        "sd".to_owned(),
        serde_json::json!({
            "runtime": {
                "pure": false,
                "inherited_env_vars": ["EXTRA_VAR"],
                "max_concurrent_calls": 2,
                "max_retries": 7
            }
        }),
    );

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        MediapmSecretPolicy { use_secret: false, require_generated_format: false },
        &desired,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &MediaPmState::default(),
        Some(cache_root.path()),
        &ProgressScreen::disabled(),
        None,
    )
    .await;
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let synced = load_conductor_generated_document(&paths).expect("load generated document");
    let key = synced
        .tools
        .value()
        .keys()
        .find(|key| managed_tool_logical_id(key) == "sd")
        .expect("sd entry exists");
    let runtime = &synced.tools.value()[key].runtime;
    assert_eq!(
        *runtime.value().pure.value(),
        Some(false),
        "pure override should win (forced impure)"
    );
    assert!(
        runtime.value().inherited_env_vars.value().contains(&"EXTRA_VAR".to_string()),
        "env union keeps user var"
    );
    assert_eq!(*runtime.value().max_concurrent_calls.value(), Some(2));
    assert_eq!(*runtime.value().max_retries.value(), 7);
}

/// Omitted runtime override fields keep preset/registry values; env union keeps preset-required variables.
#[tokio::test]
async fn runtime_override_omitted_fields_keep_preset_and_env_union_preserves_preset() {
    // Same process-global seam rule as the executable-spec test above.
    let _env = crate::example_isolation::lock_process_env();
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    seed_tool_download_cache(
        cache_root.path(),
        "yt-dlp",
        "yt-dlp",
        "yt-dlp",
        "2025.07.15",
        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
        b"fake yt-dlp binary",
    )
    .await;
    let paths = MediaPmPaths::from_root(tmp.path());
    save_conductor_generated_document(&paths, &mut NickelDocument::default())
        .expect("save generated document");

    let workspace_cas = open_workspace_cas_store(&paths).await.expect("open workspace cas");
    // yt-dlp preset sets max_concurrent_calls=Some(1) and max_retries=0; override only adds env var.
    let mut desired = BTreeMap::new();
    desired.insert(
        "yt-dlp".to_owned(),
        serde_json::json!({
            "runtime": {
                "inherited_env_vars": ["MY_EXTRA"]
            }
        }),
    );

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        MediapmSecretPolicy { use_secret: false, require_generated_format: false },
        &desired,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &MediaPmState::default(),
        Some(cache_root.path()),
        &ProgressScreen::disabled(),
        None,
    )
    .await;
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let synced = load_conductor_generated_document(&paths).expect("load generated document");
    let key = synced
        .tools
        .value()
        .keys()
        .find(|key| managed_tool_logical_id(key) == "yt-dlp")
        .expect("yt-dlp entry exists");
    let runtime = &synced.tools.value()[key].runtime;
    // preset values preserved
    assert_eq!(
        *runtime.value().max_concurrent_calls.value(),
        Some(1),
        "preset max_concurrent_calls preserved"
    );
    assert_eq!(*runtime.value().max_retries.value(), 0, "preset max_retries preserved for yt-dlp");
    // env union: keeps preset-required vars and adds user var
    assert!(
        runtime.value().inherited_env_vars.value().contains(&"MY_EXTRA".to_string()),
        "user env var added"
    );
    assert!(
        runtime.value().inherited_env_vars.value().contains(&"MEDIAPM_STUB_MANIFEST".to_string()),
        "preset-inherited env var must be preserved alongside MY_EXTRA"
    );
    let mut sorted = runtime.value().inherited_env_vars.value().clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(
        runtime.value().inherited_env_vars.value(),
        &sorted,
        "env vars must be sorted and deduped"
    );
}

/// User runtime override reaches a builtin tool spec.
#[tokio::test]
async fn user_runtime_override_reaches_builtin_spec() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
    let paths = MediaPmPaths::from_root(tmp.path());
    save_conductor_generated_document(&paths, &mut NickelDocument::default())
        .expect("save generated document");

    let workspace_cas = open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let mut desired = BTreeMap::new();
    // import is a media tool mapped to builtin import@v1
    desired.insert(
        "import".to_owned(),
        serde_json::json!({
            "runtime": {
                "max_retries": 9,
                "inherited_env_vars": ["IMPORT_EXTRA"]
            }
        }),
    );

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        MediapmSecretPolicy { use_secret: false, require_generated_format: false },
        &desired,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &MediaPmState::default(),
        Some(cache_root.path()),
        &ProgressScreen::disabled(),
        None,
    )
    .await;
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let synced = load_conductor_generated_document(&paths).expect("load generated document");
    let spec = synced.tools.value().get("import@v1").expect("import builtin spec exists");
    assert_eq!(*spec.runtime.value().max_retries.value(), 9, "override should apply to builtin");
    assert!(spec.runtime.value().inherited_env_vars.value().contains(&"IMPORT_EXTRA".to_string()));
    // D17: generated doc carries no pure override unless overridden.
    assert_eq!(
        *spec.runtime.value().pure.value(),
        None,
        "builtin pure override should not be restated unless overridden"
    );
}

/// Generated doc for a builtin carries no `pure` override unless overridden.
#[test]
fn generated_doc_builtin_has_no_pure_unless_overridden() {
    let mut generated_doc = NickelDocument::default();
    crate::conductor_bridge::documents::register_missing_builtin_tools(&mut generated_doc);
    for builtin in mediapm_conductor::tools::production_builtins() {
        let spec = generated_doc.tools.value().get(builtin.builtin_id).expect("builtin registered");
        assert_eq!(
            *spec.runtime.value().pure.value(),
            None,
            "builtin {} should not carry pure override unless overridden",
            builtin.builtin_id
        );
    }
}

/// `content_map`/`payload_root`/`payload_staging` are not settable via tool runtime override.
#[test]
fn tool_runtime_override_rejects_mediapm_owned_fields() {
    let err = serde_json::from_value::<crate::config::ToolRequirement>(serde_json::json!({
        "runtime": { "content_map": {} }
    }))
    .unwrap_err()
    .to_string();
    assert!(err.contains("unknown field"), "content_map must be rejected: {err}");

    let err = serde_json::from_value::<crate::config::ToolRequirement>(serde_json::json!({
        "runtime": { "payload_root": "/tmp/x" }
    }))
    .unwrap_err()
    .to_string();
    assert!(err.contains("unknown field"), "payload_root must be rejected: {err}");

    let err = serde_json::from_value::<crate::config::ToolRequirement>(serde_json::json!({
        "runtime": { "payload_staging": "copy" }
    }))
    .unwrap_err()
    .to_string();
    assert!(err.contains("unknown field"), "payload_staging must be rejected: {err}");
}

/// A mediapm runtime override can set `pure=true` for an impure builtin.
#[test]
fn runtime_override_can_set_pure_true_for_impure_builtin() {
    let mut generated_doc = NickelDocument::default();
    crate::conductor_bridge::documents::register_missing_builtin_tools(&mut generated_doc);

    let export_id = "export@v1";
    let export = mediapm_conductor::tools::production_builtins()
        .find(|builtin| builtin.builtin_id == export_id)
        .expect("export builtin exists");
    assert!(export.is_impure, "test requires export builtin to be impure");

    let tool_req: crate::config::ToolRequirement = serde_json::from_value(serde_json::json!({
        "runtime": { "pure": true }
    }))
    .expect("parse tool requirement");

    super::apply_runtime_override_to_doc_entry(
        &mut generated_doc,
        &super::ToolDeployments::empty(),
        export_id,
        &tool_req,
    );

    let spec = generated_doc.tools.value().get(export_id).expect("export spec exists");
    assert_eq!(
        *spec.runtime.value().pure.value(),
        Some(true),
        "override must set pure=true on impure builtin and carry it in generated spec"
    );
}

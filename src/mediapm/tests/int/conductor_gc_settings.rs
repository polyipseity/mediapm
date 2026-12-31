//! Pins the hop from a `mediapm.ncl` lifecycle group to the conductor
//! facade's GC knobs: the document is the user-facing knob, a stated
//! service override beats it, and an unset pair falls back to the
//! built-in defaults.

use mediapm::config::MediaRuntimeStorage;
use mediapm::{MediaPmPaths, MediaPmService, load_mediapm_document, save_mediapm_document};
use mediapm_conductor::instance_key_secret::{
    InstanceKeySecret, InstanceKeySecretPolicy, ResolvedSecretMode,
};

/// The policy a caller hands to the internal test constructor: keyed mode,
/// strict generated format, no forced transition.
fn keyed_policy() -> InstanceKeySecretPolicy {
    InstanceKeySecretPolicy {
        use_secret: true,
        require_generated_format: true,
        force_generate: false,
        force_disable: false,
    }
}

/// Reads the state file directly, so an assertion about a persisted verifier
/// cannot be satisfied by the facade's in-memory copy.
fn persisted_secret_verifier(
    path: &std::path::Path,
) -> Option<mediapm_conductor::keyed_hash::KeyedHash> {
    let bytes = std::fs::read(path).expect("read conductor state");
    mediapm_conductor::decode_state_json(&bytes)
        .expect("decode conductor state")
        .instance_key_secret_verifier
}

/// The service constructor resolves the policy before building the conductor,
/// writes the secret beside the conductor state, and persists its verifier.
#[tokio::test]
async fn mediapm_service_boots_keyed_and_persists_verifier() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let paths = MediaPmPaths::from_root(root.path());
    let service = MediaPmService::open_with_policy(&paths, &keyed_policy())
        .await
        .expect("keyed service opens");

    let secret_bytes =
        std::fs::read(paths.conductor_state_config.with_file_name("instance-key-secret.hex"))
            .expect("read generated secret");
    let secret =
        InstanceKeySecret::parse_generated(&secret_bytes).expect("generated secret parses");
    assert_eq!(
        service.conductor().instance_key_mode(),
        ResolvedSecretMode::Keyed(secret.clone()),
        "the service must derive instance keys with the generated secret"
    );
    assert_eq!(
        persisted_secret_verifier(&paths.conductor_state_config),
        Some(secret.verifier()),
        "the non-secret verifier must be on disk at boot"
    );

    service.shutdown().await.expect("service shutdown");
}

/// A V1 state envelope at the state file is migrated during boot. The
/// verifier is written after that CAS-backed decode, so the service must not
/// reread V1 bytes with the direct JSON decoder.
#[tokio::test]
async fn mediapm_service_boots_with_a_v1_state_envelope() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let paths = MediaPmPaths::from_root(root.path());
    std::fs::create_dir_all(paths.conductor_state_config.parent().expect("state file parent"))
        .expect("create state dir");
    std::fs::write(&paths.conductor_state_config, r#"{"version":1,"instances":{},"aux":{}}"#)
        .expect("write V1 state envelope");

    let policy = InstanceKeySecretPolicy { force_generate: true, ..keyed_policy() };
    let service =
        MediaPmService::open_with_policy(&paths, &policy).await.expect("V1 state must boot");
    assert!(
        persisted_secret_verifier(&paths.conductor_state_config).is_some(),
        "the boot verifier must survive the V1 migration"
    );
    service.shutdown().await.expect("service shutdown");
}

/// `mediapm.ncl` is the authority for the config half of the policy: an
/// explicit false there disables secrets even on the default service path.
#[tokio::test]
async fn mediapm_ncl_false_disables_the_service_secret() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let paths = MediaPmPaths::from_root(root.path());
    let unkeyed = InstanceKeySecretPolicy {
        use_secret: false,
        require_generated_format: true,
        force_generate: false,
        force_disable: false,
    };
    let service =
        MediaPmService::open_with_policy(&paths, &unkeyed).await.expect("unkeyed scaffold");
    service.shutdown().await.expect("scaffold shutdown");
    drop(service);

    let ncl = root.path().join("mediapm.ncl");
    let mut document = load_mediapm_document(&ncl).expect("scaffolded document loads");
    document.runtime_mut().conductor_mut().instance_key_secret.use_secret =
        mediapm_utils::Value::Resolved::Explicit(false);
    save_mediapm_document(&ncl, &document).expect("stated document saves");

    let service = MediaPmService::new_fs_at(root.path()).await.expect("reopen with false policy");
    assert_eq!(
        service.conductor().instance_key_mode(),
        ResolvedSecretMode::Unkeyed,
        "a documented false must keep the service unkeyed"
    );
    assert!(
        !root.path().join(".mediapm").join("instance-key-secret.hex").exists(),
        "an unkeyed boot must not write a secret"
    );
    service.shutdown().await.expect("service shutdown");
}

/// Document-stated lifecycle values reach the facade: the constructor
/// merges the document with the service overrides before the facade is
/// built, and this test proves the stated values arrive.
#[tokio::test]
async fn document_lifecycle_values_reach_the_conductor_facade() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let service = MediaPmService::new_fs_at(root.path()).await.expect("scaffold");
    service.shutdown().await.expect("scaffold shutdown");

    drop(service);
    let ncl = root.path().join("mediapm.ncl");
    let mut doc = load_mediapm_document(&ncl).expect("scaffolded document loads");
    doc.runtime_mut().conductor_mut().instance_ttl_seconds =
        mediapm_utils::Value::Resolved::Explicit(90_000);
    doc.runtime_mut().conductor_mut().maintenance_interval_seconds =
        mediapm_utils::Value::Resolved::Explicit(42);
    save_mediapm_document(&ncl, &doc).expect("stated document saves");
    let service = MediaPmService::new_fs_at(root.path()).await.expect("reopen");
    let resolved = mediapm::config::versions::resolve_runtime_storage(
        &doc.runtime_value(),
        &mediapm::config::RuntimeBasePaths {
            workspace_root: root.path().to_path_buf(),
            mediapm_dir: root.path().join(".mediapm"),
        },
    );
    let merged = mediapm::merge_runtime_storage(&resolved, &MediaRuntimeStorage::default());
    assert_eq!(
        (
            *merged.conductor.instance_ttl_seconds.value(),
            *merged.conductor.maintenance_interval_seconds.value(),
        ),
        (90_000, 42),
        "a document-stated lifecycle group must reach the resolved runtime"
    );
    service.shutdown().await.expect("service shutdown");

    drop(service);
}

/// A stated service override beats the document (green on both sides of
/// the change; guards the pick from over-correcting to config-only).
#[tokio::test]
async fn a_stated_override_beats_the_document() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let service = MediaPmService::new_fs_at(root.path()).await.expect("scaffold");
    service.shutdown().await.expect("scaffold shutdown");

    drop(service);
    let ncl = root.path().join("mediapm.ncl");
    let mut doc = load_mediapm_document(&ncl).expect("scaffolded document loads");
    doc.runtime_mut().conductor_mut().instance_ttl_seconds =
        mediapm_utils::Value::Resolved::Explicit(90_000);
    doc.runtime_mut().conductor_mut().maintenance_interval_seconds =
        mediapm_utils::Value::Resolved::Explicit(42);
    save_mediapm_document(&ncl, &doc).expect("stated document saves");
    let overrides = MediaRuntimeStorage {
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            instance_ttl_seconds: mediapm_utils::Value::Resolved::Explicit(77),
            maintenance_interval_seconds: mediapm_utils::Value::Resolved::Explicit(88),
            ..Default::default()
        },
        user_config_dir_override: Some(root.path().join("user-config")),
        ..MediaRuntimeStorage::default()
    };
    let service = MediaPmService::new_fs_at_with_runtime_storage_overrides(
        root.path().to_path_buf(),
        overrides.clone(),
    )
    .await
    .expect("reopen with overrides");
    let resolved = mediapm::config::versions::resolve_runtime_storage(
        &doc.runtime_value(),
        &mediapm::config::RuntimeBasePaths {
            workspace_root: root.path().to_path_buf(),
            mediapm_dir: root.path().join(".mediapm"),
        },
    );
    let merged = mediapm::merge_runtime_storage(&resolved, &overrides);
    assert_eq!(
        (
            *merged.conductor.instance_ttl_seconds.value(),
            *merged.conductor.maintenance_interval_seconds.value(),
        ),
        (77, 88),
        "a stated override must win over the document"
    );
    service.shutdown().await.expect("service shutdown");

    drop(service);
}

/// No lifecycle stated (the scaffold creates a `mediapm.ncl` without
/// lifecycle values): the built-in defaults (green both sides).
#[tokio::test]
async fn defaults_hold_when_nothing_states_a_value() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let service = MediaPmService::new_fs_at(root.path()).await.expect("scaffold");
    let merged = mediapm::merge_runtime_storage(
        &MediaRuntimeStorage::default(),
        &MediaRuntimeStorage::default(),
    );
    assert_eq!(
        (
            *merged.conductor.instance_ttl_seconds.value(),
            *merged.conductor.maintenance_interval_seconds.value(),
        ),
        (
            mediapm::config::defaults::default_instance_ttl_seconds(),
            mediapm_conductor::defaults::default_conductor_maintenance_interval_seconds()
        ),
        "an unstated pair resolves to the built-in defaults"
    );
    assert_eq!(
        *merged.conductor.provisioned_tools.ttl_seconds.value(),
        mediapm::config::defaults::default_provisioned_tool_ttl_seconds(),
        "an unstated provisioned-tool TTL resolves to the built-in default"
    );
    service.shutdown().await.expect("service shutdown");

    drop(service);
}

/// The provisioned-tool TTL is the one lifecycle knob whose override is an
/// explicit `Option` rather than a default-valued sentinel, so a CLI or env
/// value equal to the built-in default still beats a document that states
/// another value.
#[tokio::test]
async fn an_explicit_default_provisioned_tool_ttl_beats_the_document() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let service = MediaPmService::new_fs_at(root.path()).await.expect("scaffold");
    service.shutdown().await.expect("scaffold shutdown");

    drop(service);
    let ncl = root.path().join("mediapm.ncl");
    let mut doc = load_mediapm_document(&ncl).expect("scaffolded document loads");
    doc.runtime_mut().conductor_mut().provisioned_tools.ttl_seconds =
        mediapm_utils::Value::Resolved::Explicit(3_600);
    save_mediapm_document(&ncl, &doc).expect("stated document saves");

    let service = MediaPmService::new_fs_at(root.path()).await.expect("reopen");
    let resolved = mediapm::config::versions::resolve_runtime_storage(
        &doc.runtime_value(),
        &mediapm::config::RuntimeBasePaths {
            workspace_root: root.path().to_path_buf(),
            mediapm_dir: root.path().join(".mediapm"),
        },
    );
    let merged = mediapm::merge_runtime_storage(&resolved, &MediaRuntimeStorage::default());
    assert_eq!(
        *merged.conductor.provisioned_tools.ttl_seconds.value(),
        3_600,
        "a document-stated TTL must reach the resolved runtime"
    );
    service.shutdown().await.expect("service shutdown");

    drop(service);
    let overrides = MediaRuntimeStorage {
        provisioned_tool_ttl_override: Some(
            mediapm::config::defaults::default_provisioned_tool_ttl_seconds(),
        ),
        user_config_dir_override: Some(root.path().join("user-config")),
        ..MediaRuntimeStorage::default()
    };
    let service = MediaPmService::new_fs_at_with_runtime_storage_overrides(
        root.path().to_path_buf(),
        overrides.clone(),
    )
    .await
    .expect("reopen with overrides");
    let merged = mediapm::merge_runtime_storage(&resolved, &overrides);
    assert_eq!(
        *merged.conductor.provisioned_tools.ttl_seconds.value(),
        mediapm::config::defaults::default_provisioned_tool_ttl_seconds(),
        "an explicit default must win over the document's 3600"
    );
    service.shutdown().await.expect("service shutdown");
}

/// The merge keeps the document half when the override states nothing:
/// an unstated override field must not displace a stated document value.
#[test]
fn merge_keeps_document_lifecycle_when_the_override_states_nothing() {
    let mut config = MediaRuntimeStorage::default();
    config.conductor.instance_ttl_seconds = mediapm_utils::Value::Resolved::Explicit(90_000);
    config.conductor.maintenance_interval_seconds = mediapm_utils::Value::Resolved::Explicit(42);
    let merged = mediapm::merge_runtime_storage(&config, &MediaRuntimeStorage::default());
    assert_eq!(
        (
            *merged.conductor.instance_ttl_seconds.value(),
            *merged.conductor.maintenance_interval_seconds.value(),
        ),
        (90_000, 42),
        "the document half must survive the merge"
    );
}

/// An override equal to the built-in default is the unstated sentinel: the
/// document must still win (pins R-29-01's stated "cost if wrong" corner).
#[tokio::test]
async fn an_override_equal_to_the_default_does_not_usurp_a_stated_document() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let service = MediaPmService::new_fs_at(root.path()).await.expect("scaffold");
    service.shutdown().await.expect("scaffold shutdown");

    drop(service);
    let ncl = root.path().join("mediapm.ncl");
    let mut doc = load_mediapm_document(&ncl).expect("scaffolded document loads");
    doc.runtime_mut().conductor_mut().instance_ttl_seconds =
        mediapm_utils::Value::Resolved::Explicit(90_000);
    doc.runtime_mut().conductor_mut().maintenance_interval_seconds =
        mediapm_utils::Value::Resolved::Explicit(42);
    save_mediapm_document(&ncl, &doc).expect("stated document saves");
    let overrides = MediaRuntimeStorage {
        // Both equal to the built-in defaults: the unstated sentinel.
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            instance_ttl_seconds: mediapm_utils::Value::Resolved::Default(
                mediapm::config::defaults::default_instance_ttl_seconds(),
            ),
            maintenance_interval_seconds: mediapm_utils::Value::Resolved::Default(
                mediapm_conductor::defaults::default_conductor_maintenance_interval_seconds(),
            ),
            ..mediapm_conductor::config::RuntimeConductorConfig::default()
        },
        user_config_dir_override: Some(root.path().join("user-config")),
        ..MediaRuntimeStorage::default()
    };
    let service = MediaPmService::new_fs_at_with_runtime_storage_overrides(
        root.path().to_path_buf(),
        overrides.clone(),
    )
    .await
    .expect("reopen with overrides");
    let resolved = mediapm::config::versions::resolve_runtime_storage(
        &doc.runtime_value(),
        &mediapm::config::RuntimeBasePaths {
            workspace_root: root.path().to_path_buf(),
            mediapm_dir: root.path().join(".mediapm"),
        },
    );
    let merged = mediapm::merge_runtime_storage(&resolved, &overrides);
    assert_eq!(
        (
            *merged.conductor.instance_ttl_seconds.value(),
            *merged.conductor.maintenance_interval_seconds.value(),
        ),
        (90_000, 42),
        "an override equal to the built-in default is unstated; the document must win"
    );
    service.shutdown().await.expect("service shutdown");

    drop(service);
}

/// One override field is the unstated sentinel while the other states a
/// value: each lifecycle field resolves on its own terms — the sentinel
/// side falls back to the document, the stated side wins over it.
#[tokio::test]
async fn a_mixed_override_resolves_each_field_on_its_own_terms() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let service = MediaPmService::new_fs_at(root.path()).await.expect("scaffold");
    service.shutdown().await.expect("scaffold shutdown");

    drop(service);
    let ncl = root.path().join("mediapm.ncl");
    let mut doc = load_mediapm_document(&ncl).expect("scaffolded document loads");
    doc.runtime_mut().conductor_mut().instance_ttl_seconds =
        mediapm_utils::Value::Resolved::Explicit(90_000);
    doc.runtime_mut().conductor_mut().maintenance_interval_seconds =
        mediapm_utils::Value::Resolved::Explicit(42);
    save_mediapm_document(&ncl, &doc).expect("stated document saves");
    let overrides = MediaRuntimeStorage {
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            // Sentinel side: equal to the built-in default, so unstated.
            instance_ttl_seconds: mediapm_utils::Value::Resolved::Default(
                mediapm::config::defaults::default_instance_ttl_seconds(),
            ),
            // Stated side: not the default, so it wins over the document.
            maintenance_interval_seconds: mediapm_utils::Value::Resolved::Explicit(88),
            ..mediapm_conductor::config::RuntimeConductorConfig::default()
        },
        user_config_dir_override: Some(root.path().join("user-config")),
        ..MediaRuntimeStorage::default()
    };
    let service = MediaPmService::new_fs_at_with_runtime_storage_overrides(
        root.path().to_path_buf(),
        overrides.clone(),
    )
    .await
    .expect("reopen with overrides");
    let resolved = mediapm::config::versions::resolve_runtime_storage(
        &doc.runtime_value(),
        &mediapm::config::RuntimeBasePaths {
            workspace_root: root.path().to_path_buf(),
            mediapm_dir: root.path().join(".mediapm"),
        },
    );
    let merged = mediapm::merge_runtime_storage(&resolved, &overrides);
    assert_eq!(
        (
            *merged.conductor.instance_ttl_seconds.value(),
            *merged.conductor.maintenance_interval_seconds.value(),
        ),
        (90_000, 88),
        "the sentinel side falls back to the document; the stated side wins"
    );
    service.shutdown().await.expect("service shutdown");

    drop(service);
}

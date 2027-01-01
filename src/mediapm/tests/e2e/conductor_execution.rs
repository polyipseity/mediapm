//! Conductor execution end-to-end tests: `sync_library` runs the synthesized
//! managed workflows through the conductor and persists conductor state.

use std::collections::BTreeMap;

use crate::common::{
    read_generated_doc, seed_cas, service_at, service_with_cache, sync_library_with_test_terminal,
};
use bytes::Bytes;
use mediapm::{
    HierarchyNode, HierarchyNodeKind, HierarchyPath, MediaPmPaths, MediaPmService, MediaSourceSpec,
    MediaStep, MediaStepTool, OutputVariantValue, PlaylistFormat, SanitizeNamesConfig,
    TransformInputValue, YtDlpOutputVariantConfig, load_mediapm_document,
    load_mediapm_state_document, media_id_from_uri, save_mediapm_document,
};
use mediapm_conductor::instance_key_secret::{
    InstanceKeySecret, InstanceKeySecretPolicy, ResolvedSecretMode,
};
use url::Url;

/// One policy for the API half of a CLI/API parity pair.
#[expect(
    clippy::fn_params_excessive_bools,
    reason = "the helper mirrors the four-field conductor policy struct directly"
)]
fn secret_policy(
    use_secret: bool,
    require_generated_format: bool,
    force_generate: bool,
    force_disable: bool,
) -> InstanceKeySecretPolicy {
    InstanceKeySecretPolicy { use_secret, require_generated_format, force_generate, force_disable }
}

/// Returns the secret file's lowercase hex text, which is the byte sequence
/// no other artifact is allowed to carry.
fn secret_text(path: &std::path::Path) -> String {
    let bytes = std::fs::read(path).expect("read secret file");
    std::str::from_utf8(&bytes).expect("generated secret is UTF-8").trim().to_owned()
}

/// Asserts the generated secret stays in its own file: not in state, config,
/// generated Nickel, dotenv files, process arguments, environment values, or
/// the conductor's debug rendering.
fn assert_secret_stays_private(
    paths: &MediaPmPaths,
    service: &MediaPmService<mediapm_cas::FileSystemCas>,
    secret: &str,
) {
    assert_eq!(secret.len(), 64, "the secret fixture must be 64 hex characters");
    for path in [
        &paths.mediapm_ncl,
        &paths.conductor_user_ncl,
        &paths.conductor_generated_ncl,
        &paths.conductor_state_config,
        &paths.mediapm_state_json,
        &paths.env_file,
        &paths.env_generated_file,
        &paths.runtime_root.join(".gitignore"),
    ] {
        if !path.exists() {
            continue;
        }
        let content = std::fs::read_to_string(path).unwrap_or_default();
        assert!(!content.contains(secret), "secret bytes leaked into {}", path.display());
    }
    let debug = format!("{:?}", service.conductor().instance_key_mode());
    assert!(!debug.contains(secret), "secret bytes leaked into Debug output: {debug}");
    for argument in std::env::args() {
        assert!(!argument.contains(secret), "secret bytes leaked into argv");
    }
    for (name, value) in std::env::vars() {
        assert!(!value.contains(secret), "secret bytes leaked into the value of {name}");
    }
}

/// Builds a single-step `import` source spec that ingests one CAS payload
/// hash (`kind=cas_hash`, mirroring `local_source_default_steps`).
fn import_source_spec(hash: &str) -> MediaSourceSpec {
    MediaSourceSpec {
        identifiers: mediapm_utils::value::Raw::Stated(mediapm::config::MediaIdentifiers::default()),
        steps: mediapm_utils::Value::Raw::Stated(vec![MediaStep {
            tool: MediaStepTool::Import,
            input_variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
            output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "primary".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig::default()),
            )])),
            options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
                ("kind".to_string(), TransformInputValue::String("cas_hash".to_string())),
                ("hash".to_string(), TransformInputValue::String(hash.to_string())),
            ])),
        }]),
        ..MediaSourceSpec::default()
    }
}

/// Seeds the import fixture payload into the CAS and registers an import
/// source for `uri` in the service document.
async fn seed_and_add_import_source(
    service: &mut MediaPmService<mediapm_cas::FileSystemCas>,
    uri: &Url,
    payload: &[u8],
) -> Result<(), mediapm::MediaPmError> {
    let hash = seed_cas(service, Bytes::copy_from_slice(payload), "CAS").await?;
    service.add_media_source(
        &import_source_spec(&hash.to_string()),
        media_id_from_uri(uri),
        uri,
        None,
        None,
    )?;
    Ok(())
}

/// Decodes the conductor state file, failing with a Workflow error so `?`
/// works in test bodies.
fn read_conductor_state(
    path: &std::path::Path,
) -> Result<mediapm_conductor::ConductorState, mediapm::MediaPmError> {
    let bytes = std::fs::read(path).map_err(|source| mediapm::MediaPmError::Io {
        operation: "reading conductor state file".to_string(),
        path: path.to_path_buf(),
        source,
    })?;
    mediapm_conductor::decode_state_json(&bytes)
        .map_err(|e| mediapm::MediaPmError::Workflow(format!("decoding conductor state: {e}")))
}

/// Numeric run directories the conductor wrote under `outputs/`.
///
/// A missing root is an empty list: no run wrote anything yet. Any other read
/// error is a real failure and panics rather than reading as "no outputs".
fn run_output_dirs(paths: &MediaPmPaths) -> Vec<std::path::PathBuf> {
    let outputs_root = paths.runtime_root.join("outputs");
    let entries = match std::fs::read_dir(&outputs_root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => panic!("reading {}: {error}", outputs_root.display()),
    };
    let mut dirs: Vec<std::path::PathBuf> = entries
        .map(|entry| entry.expect("read step-output entry").path())
        .filter(|path| path.is_dir())
        .collect();
    dirs.sort();
    dirs
}

/// A full sync runs the synthesized `mediapm.media.*` import workflow through
/// the conductor: the CAS hash payload is ingested, an instance key lands in
/// the persisted state file, and the generated doc registers the workflow.
#[tokio::test]
async fn sync_executes_import_workflow() -> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let mut service = service_at(root.path(), None).await?;

    let uri = Url::parse("local:phase2-import").expect("url must parse");
    seed_and_add_import_source(&mut service, &uri, b"phase2 conductor execution fixture").await?;
    let media_id = media_id_from_uri(&uri);

    let summary = Box::pin(sync_library_with_test_terminal(&mut service)).await?;

    // The managed import workflow executed: at least one workflow step.
    assert!(
        summary.workflow.executed >= 1,
        "import workflow should execute at least one workflow step"
    );
    assert!(
        summary.warnings.iter().all(|warning| !warning.contains("failed step")),
        "expected no failed-step warnings, got: {:?}",
        summary.warnings
    );

    // The synthesized managed workflow is persisted in the generated doc.
    let generated_bytes = std::fs::read(&service.paths().conductor_generated_ncl).map_err(|e| {
        mediapm::MediaPmError::Io {
            operation: "read generated conductor doc".to_string(),
            path: service.paths().conductor_generated_ncl.clone(),
            source: e,
        }
    })?;
    let generated_doc = mediapm_conductor::decode_document(&generated_bytes)
        .map_err(|e| mediapm::MediaPmError::Workflow(format!("decode generated doc: {e}")))?;
    assert!(
        generated_doc
            .workflows
            .value()
            .iter()
            .any(|workflow| workflow.name == format!("mediapm.media.{media_id}")),
        "generated doc should contain the managed workflow for {media_id}"
    );

    // `run_workflow` persists conductor state after every run.
    let state_path = service.paths().conductor_state_config.clone();
    let state = read_conductor_state(&state_path)?;
    assert!(
        !state.tool_call_instances.is_empty(),
        "state file should record the executed import instance: {}",
        state_path.display()
    );

    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// Re-syncing the same workspace resumes from the persisted conductor state.
///
/// Under the time-free key scheme this is the sharpest persistence proof
/// available: the second sync's cache hit can only come from the first run's
/// instances having been persisted and re-loaded, so `executed_steps`
/// drops to zero, the cached count matches the first run, and the state file
/// keeps the same instances instead of accumulating fresh per-run copies.
#[tokio::test]
async fn sync_twice_conductor_state_persists() -> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");

    // First service: add the source and run a full sync.
    let first_executed;
    let state_path;
    {
        let mut service = service_at(root.path(), None).await?;
        let uri = Url::parse("local:phase2-import").expect("url must parse");
        seed_and_add_import_source(&mut service, &uri, b"phase2 conductor execution fixture")
            .await?;
        let summary = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
        assert!(summary.workflow.executed >= 1, "first sync should execute the import workflow");
        first_executed = summary.workflow.executed;
        state_path = service.paths().conductor_state_config.clone();
        service.shutdown().await.expect("service shutdown");
        drop(service);
    }

    let first_state = read_conductor_state(&state_path)?;

    // Second service on the same root: mediapm document and conductor state
    // persist across service instances; the re-run is served entirely from
    // the persisted instances.
    let mut service = service_at(root.path(), None).await?;
    let second_summary = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert_eq!(
        second_summary.workflow.executed, 0,
        "the second sync must be served from the persisted instance state: {second_summary:?}"
    );
    assert_eq!(
        second_summary.workflow.cached, first_executed,
        "every instance the first run executed must be a cache hit on the second sync: \
         {second_summary:?}"
    );
    assert!(
        second_summary.warnings.iter().all(|warning| !warning.contains("failed step")),
        "second sync should not report failed steps: {:?}",
        second_summary.warnings
    );

    let second_state = read_conductor_state(&state_path)?;
    assert_eq!(
        second_state.tool_call_instances.len(),
        first_state.tool_call_instances.len(),
        "a cache-hit re-run must not accumulate new instances in the state file"
    );

    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// A sync whose import step fails must still shut down cleanly. The failed
/// step exercises the graceful-failure path: the workflow runs, the step
/// fails, and the step worker exits normally while the workflow is still
/// supervised by the conductor actor.
#[tokio::test]
async fn sync_with_failed_step_then_shutdown_succeeds() -> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    {
        let mut service = service_at(root.path(), None).await?;

        // Seed the CAS with a real payload; the import step below references
        // an invalid hash, so the step fails instead of ingesting it.
        let _hash =
            seed_cas(&service, Bytes::from_static(b"phase2 conductor execution fixture"), "CAS")
                .await?;

        let uri = Url::parse("local:phase2-failed-import").expect("url must parse");
        let media_id = media_id_from_uri(&uri);
        service.add_media_source(&import_source_spec("x"), media_id.clone(), &uri, None, None)?;

        let err = Box::pin(sync_library_with_test_terminal(&mut service))
            .await
            .expect_err("a failed workflow must abort sync before materialization (R53)");
        let message = err.to_string();
        assert!(
            message.contains("step '") && message.contains("failed:"),
            "the workflow error must name the failed step: {message}"
        );
        assert!(
            message.contains("workflow failed before materialization"),
            "the error must make the R53 abort explicit: {message}"
        );

        // Regression: the conductor actor must survive linked step-worker
        // exits during Shutdown (handle_supervisor_evt override in
        // orchestration/node.rs). Before that override, the actor self-stopped
        // when its linked step worker exited inside the Shutdown handler's
        // `coordinator.shutdown()`, so the client's `stop_and_wait` failed with
        // `MessagingErr::ChannelClosed` ("Messaging failed because channel is
        // closed").
        service.shutdown().await.expect("service shutdown");
        drop(service);
    }

    // Sequential same-root opens must not deadlock on the CAS directory lock
    // after a clean shutdown released the first service's handle.
    let service = service_at(root.path(), None).await?;
    service.shutdown().await.expect("service shutdown");
    drop(service);

    Ok(())
}

/// Materialization records managed outputs in `state.json` when hierarchy
/// entries resolve workflow variant hashes from conductor state.
#[tokio::test]
async fn sync_populates_managed_files_from_conductor_state() -> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let mut service = service_at(root.path(), None).await?;

    let uri = Url::parse("local:phase3-managed-files").expect("url must parse");
    seed_and_add_import_source(&mut service, &uri, b"phase3 materializer managed_files fixture")
        .await?;
    let media_id = media_id_from_uri(&uri);

    let paths = service.paths().clone();
    let mut document = load_mediapm_document(&paths.mediapm_ncl)?;
    document.hierarchy_list_mut().push(HierarchyNode {
        path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple("imported_fixture")),
        kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media),
        id: mediapm_utils::Value::Raw::Missing,
        media_id: mediapm_utils::Value::Raw::Stated(media_id.clone()),
        variant: mediapm_utils::Value::Raw::Stated("primary".to_string()),
        variants: mediapm_utils::Value::Raw::Stated(vec![]),
        rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
        format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
        ids: mediapm_utils::Value::Raw::Stated(vec![]),
        sanitize_names: mediapm_utils::Value::Raw::Stated(SanitizeNamesConfig::Default),
        children: mediapm_utils::Value::Raw::Stated(vec![]),
    });
    save_mediapm_document(&paths.mediapm_ncl, &document)?;

    Box::pin(sync_library_with_test_terminal(&mut service)).await?;

    let state = load_mediapm_state_document(&paths.mediapm_state_json)?;
    assert!(
        !state.managed_files.is_empty(),
        "expected managed_files after hierarchy materialization"
    );
    // The variant hash the run resolved reaches the state through the record of
    // the file it produced, which is the thing a later run joins against. The
    // record names both the media and the variant, so the property the old
    // per-media map carried is asserted here rather than dropped with it.
    let record = state
        .managed_files
        .values()
        .find(|record| record.media_id == media_id && record.variant == "primary")
        .unwrap_or_else(|| {
            panic!(
                "expected a managed_files record for {media_id} variant 'primary': {:?}",
                state.managed_files
            )
        });
    assert!(
        record.hash.starts_with("blake3:"),
        "the record must carry the resolved content hash, got {:?}",
        record.hash
    );

    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// The generated conductor document mirrors `mediapm.ncl`'s policy after a
/// tool sync, so a stale generated value cannot outrank the user document on
/// the next boot.
#[tokio::test]
async fn generated_conductor_document_mirrors_mediapm_secret_policy()
-> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let mut service = service_at(root.path(), None).await?;
    let ncl = root.path().join("mediapm.ncl");
    let mut document = load_mediapm_document(&ncl)?;
    document.runtime_mut().conductor_mut().instance_key_secret =
        mediapm_conductor::config::InstanceKeySecretConfig {
            require_generated_format: mediapm_utils::Value::Resolved::Explicit(false),
            use_secret: mediapm_utils::Value::Resolved::Explicit(false),
        };
    save_mediapm_document(&ncl, &document)?;

    service.sync_tools().await?;

    let generated_bytes = std::fs::read(&service.paths().conductor_generated_ncl).map_err(|e| {
        mediapm::MediaPmError::Io {
            operation: "read generated conductor doc".to_string(),
            path: service.paths().conductor_generated_ncl.clone(),
            source: e,
        }
    })?;
    let generated = mediapm_conductor::decode_document(&generated_bytes)
        .map_err(|e| mediapm::MediaPmError::Workflow(format!("decode generated doc: {e}")))?;
    assert!(
        !*generated.runtime.value().conductor.instance_key_secret.use_secret.value(),
        "the generated document must mirror mediapm.ncl's false"
    );
    assert!(
        !*generated.runtime.value().conductor.instance_key_secret.require_generated_format.value(),
        "the generated document must mirror the relaxed format check"
    );

    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// The generated conductor document is optional until sync applies it. Boot
/// passes the config policy directly, so a fresh workspace stays free of a
/// generated document it has not earned.
#[tokio::test]
async fn boot_leaves_a_missing_generated_document_absent() -> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let paths = MediaPmPaths::from_root(root.path());

    let service = service_at(root.path(), None).await?;
    assert!(
        !paths.conductor_generated_ncl.exists(),
        "boot must not create the optional generated document"
    );

    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// A generated document that already exists is still refreshed from
/// `mediapm.ncl` on boot. A stale true must not outrank the user's false.
#[tokio::test]
async fn boot_refreshes_a_stale_generated_document_from_mediapm_config()
-> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let paths = MediaPmPaths::from_root(root.path());

    let mut config = mediapm::MediaPmDocument::default();
    config.runtime_mut().conductor_mut().instance_key_secret =
        mediapm_conductor::config::InstanceKeySecretConfig {
            use_secret: mediapm_utils::Value::Resolved::Explicit(false),
            require_generated_format: mediapm_utils::Value::Resolved::Explicit(false),
        };
    save_mediapm_document(&paths.mediapm_ncl, &config)?;

    let mut stale = mediapm_conductor::NickelDocument::default();
    stale.runtime.value_mut().conductor.instance_key_secret =
        mediapm_conductor::config::InstanceKeySecretConfig {
            use_secret: mediapm_utils::Value::Resolved::Explicit(true),
            require_generated_format: mediapm_utils::Value::Resolved::Explicit(true),
        };
    let encoded =
        mediapm_conductor::encode_document(stale).expect("stale generated document encodes");
    std::fs::write(&paths.conductor_generated_ncl, encoded).map_err(|source| {
        mediapm::MediaPmError::Io {
            operation: "seed stale generated document".to_string(),
            path: paths.conductor_generated_ncl.clone(),
            source,
        }
    })?;

    let service = service_at(root.path(), None).await?;
    let bytes = std::fs::read(&paths.conductor_generated_ncl).map_err(|source| {
        mediapm::MediaPmError::Io {
            operation: "read refreshed generated document".to_string(),
            path: paths.conductor_generated_ncl.clone(),
            source,
        }
    })?;
    let generated = mediapm_conductor::decode_document(&bytes)
        .map_err(|e| mediapm::MediaPmError::Workflow(format!("decode generated doc: {e}")))?;
    assert!(
        !*generated.runtime.value().conductor.instance_key_secret.use_secret.value(),
        "boot must refresh a stale generated use_secret"
    );
    assert!(
        !*generated.runtime.value().conductor.instance_key_secret.require_generated_format.value(),
        "boot must refresh a stale generated format requirement"
    );

    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// A library override that disables the secret also disables it at boot.
///
/// Tool provisioning already reads the merged runtime storage, so a boot that
/// reads only `mediapm.ncl` would provision one policy and then run under
/// another.
#[tokio::test]
async fn boot_uses_merged_secret_policy_for_keyed_mode() -> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let paths = MediaPmPaths::from_root(root.path());
    let runtime = mediapm::MediaRuntimeStorage {
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            instance_key_secret: mediapm_conductor::config::InstanceKeySecretConfig {
                use_secret: mediapm_utils::Value::Resolved::Explicit(false),
                require_generated_format: mediapm_utils::Value::Resolved::Explicit(true),
            },
            ..Default::default()
        },
        user_config_dir_override: Some(root.path().join("user-config")),
        user_cache_dir_override: Some(root.path().join("user-cache")),
        ..mediapm::MediaRuntimeStorage::default()
    };

    let service =
        MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime).await?;
    let secret_path = paths.conductor_state_config.with_file_name("instance-key-secret.hex");

    assert_eq!(
        service.conductor().instance_key_mode(),
        ResolvedSecretMode::Unkeyed,
        "the merged false must reach boot, not just provisioning"
    );
    assert!(!secret_path.exists(), "an unkeyed boot must not write a secret");
    assert_eq!(
        read_conductor_state(&paths.conductor_state_config)?.instance_key_secret_verifier,
        None,
        "an unkeyed boot must not record a secret verifier"
    );

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// The generated document mirror uses the same merged policy as boot.
///
/// A stale generated `true` would otherwise survive an override that turns the
/// secret off, leaving the machine-owned document out of step with the policy
/// the service actually runs.
#[tokio::test]
async fn boot_mirrors_merged_secret_policy_into_generated_document()
-> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let paths = MediaPmPaths::from_root(root.path());
    let mut stale = mediapm_conductor::NickelDocument::default();
    stale.runtime.value_mut().conductor.instance_key_secret =
        mediapm_conductor::config::InstanceKeySecretConfig {
            use_secret: mediapm_utils::Value::Resolved::Explicit(true),
            require_generated_format: mediapm_utils::Value::Resolved::Explicit(true),
        };
    let encoded =
        mediapm_conductor::encode_document(stale).expect("stale generated document encodes");
    std::fs::write(&paths.conductor_generated_ncl, encoded).map_err(|source| {
        mediapm::MediaPmError::Io {
            operation: "seed stale generated document".to_string(),
            path: paths.conductor_generated_ncl.clone(),
            source,
        }
    })?;
    let runtime = mediapm::MediaRuntimeStorage {
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            instance_key_secret: mediapm_conductor::config::InstanceKeySecretConfig {
                use_secret: mediapm_utils::Value::Resolved::Explicit(false),
                require_generated_format: mediapm_utils::Value::Resolved::Explicit(true),
            },
            ..Default::default()
        },
        user_config_dir_override: Some(root.path().join("user-config")),
        user_cache_dir_override: Some(root.path().join("user-cache")),
        ..mediapm::MediaRuntimeStorage::default()
    };

    let service =
        MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime).await?;
    let bytes = std::fs::read(&paths.conductor_generated_ncl).map_err(|source| {
        mediapm::MediaPmError::Io {
            operation: "read refreshed generated document".to_string(),
            path: paths.conductor_generated_ncl.clone(),
            source,
        }
    })?;
    let generated = mediapm_conductor::decode_document(&bytes)
        .map_err(|e| mediapm::MediaPmError::Workflow(format!("decode generated doc: {e}")))?;

    assert!(
        !*generated.runtime.value().conductor.instance_key_secret.use_secret.value(),
        "boot must mirror the merged use_secret into the generated document"
    );

    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// A fresh workspace's first sync writes a disabled step-output policy before
/// the conductor runs: the run writes no output directory, and the custom
/// retention still reaches it (a stale run directory is pruned).
///
/// Boot never creates the optional generated document, so this first write is
/// the only carrier of the policy. The policy is supplied as a library runtime
/// override, the same merged value a `mediapm.ncl` edit resolves to. Saving is
/// independent of pruning, so the pruned stale directory proves the retention
/// value travelled too, not just `save`.
#[tokio::test]
async fn first_sync_writes_a_disabled_step_output_policy_before_the_run()
-> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache) = service_with_cache(mediapm::MediaRuntimeStorage {
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            step_outputs: mediapm_conductor::config::StepOutputPolicy {
                enabled: mediapm_utils::Value::Resolved::Explicit(false),
                retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(3600)),
            },
            ..mediapm_conductor::config::RuntimeConductorConfig::default()
        },
        ..mediapm::MediaRuntimeStorage::default()
    })
    .await?;
    let paths = service.paths().clone();
    // Two hours old: older than the 3600s retention this workspace states, and
    // younger than the 604800s default, so only the custom value prunes it.
    let now_ms = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after the epoch")
            .as_millis(),
    )
    .expect("current time in milliseconds fits in u64");
    let stale_run = paths.runtime_root.join("outputs").join((now_ms - 7_200_000).to_string());
    std::fs::create_dir_all(&stale_run).expect("create stale run directory");

    let uri = Url::parse("local:step-output-disabled").expect("url must parse");
    seed_and_add_import_source(&mut service, &uri, b"step output policy fixture").await?;
    let summary = Box::pin(sync_library_with_test_terminal(&mut service)).await?;
    assert!(
        summary.workflow.executed >= 1,
        "the workflow must run for this test to prove anything: {summary:?}"
    );

    let generated = read_generated_doc(&service);
    assert_eq!(
        generated.runtime.value().conductor.step_outputs,
        mediapm_conductor::config::StepOutputPolicy {
            enabled: mediapm_utils::Value::Resolved::Explicit(false),
            retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(3600))
        },
        "the first written generated document must carry the resolved policy"
    );
    // The run folder is allocated before the run, so it exists even when the
    // policy saves nothing into it; the manifest is always written, but no
    // captured payload file is exported.
    assert_eq!(
        summary.step_outputs_dirs.len(),
        1,
        "the run reports its prepared directory even with saving disabled: {summary:?}"
    );
    assert!(
        !stale_run.exists(),
        "the custom retention must reach the run: the stale run directory survived"
    );
    assert_eq!(
        run_output_dirs(&paths),
        summary.step_outputs_dirs,
        "the prepared run directory is the only one left under the outputs root"
    );
    let entries: Vec<String> = std::fs::read_dir(&summary.step_outputs_dirs[0])
        .expect("read the prepared run directory")
        .map(|entry| entry.expect("dir entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        entries,
        vec!["manifest.json".to_owned()],
        "a disabled policy writes only the manifest, no captured payload file"
    );

    service.shutdown().await.expect("service shutdown");
    // Dropped explicitly so the service (and its CAS handles) release the
    // workspace before the temp roots bound above are removed at scope end.
    drop(service);
    Ok(())
}

/// The default enabled policy is written on the same first sync, and the run
/// writes exactly one output directory that the summary reports.
#[tokio::test]
async fn first_sync_writes_the_default_step_output_policy_and_one_run_directory()
-> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let paths = MediaPmPaths::from_root(root.path());

    let mut service = service_at(root.path(), None).await?;
    let uri = Url::parse("local:step-output-default").expect("url must parse");
    seed_and_add_import_source(&mut service, &uri, b"step output policy fixture").await?;
    let summary = Box::pin(sync_library_with_test_terminal(&mut service)).await?;

    let generated = read_generated_doc(&service);
    assert_eq!(
        generated.runtime.value().conductor.step_outputs,
        mediapm_conductor::config::StepOutputPolicy {
            enabled: mediapm_utils::Value::Resolved::Explicit(true),
            retention_seconds: mediapm_utils::Value::Resolved::Explicit(Some(604_800)),
        },
        "the first written generated document must carry the default policy values, explicitized"
    );
    let dirs = run_output_dirs(&paths);
    assert_eq!(dirs.len(), 1, "the default policy writes exactly one run directory: {summary:?}");
    assert_eq!(
        summary.step_outputs_dirs, dirs,
        "the summary must report the directory the run wrote"
    );

    service.shutdown().await.expect("service shutdown");
    drop(service);
    Ok(())
}

/// A persisted state with a null verifier needs force generation. The boot
/// replaces the verifier and keeps the secret out of every other artifact.
#[tokio::test]
async fn force_generation_replaces_a_null_verifier_without_leaking_bytes() {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let paths = MediaPmPaths::from_root(root.path());
    std::fs::create_dir_all(&paths.runtime_root).expect("create runtime root");
    let empty_state =
        mediapm_conductor::encode_state_json(&mediapm_conductor::ConductorState::new_empty(), None)
            .expect("encode empty state");
    std::fs::write(&paths.conductor_state_config, empty_state).expect("write empty state");

    let service = MediaPmService::open_with_policy(&paths, &secret_policy(true, true, true, false))
        .await
        .expect("force-generated keyed boot");
    let secret_path = paths.conductor_state_config.with_file_name("instance-key-secret.hex");
    let secret = secret_text(&secret_path);
    let secret_bytes = std::fs::read(&secret_path).expect("read generated secret bytes");
    let parsed = InstanceKeySecret::parse_generated(&secret_bytes).expect("strict secret parses");
    assert_eq!(
        service.conductor().instance_key_mode(),
        ResolvedSecretMode::Keyed(parsed.clone()),
        "force generation must leave the service keyed"
    );
    assert_eq!(
        read_conductor_state(&paths.conductor_state_config)
            .expect("decode persisted state")
            .instance_key_secret_verifier,
        Some(parsed.verifier()),
        "the replaced verifier must be persisted"
    );
    assert_secret_stays_private(&paths, &service, &secret);

    service.shutdown().await.expect("service shutdown");
}

/// Force-disable may drop a stored verifier, but only after the secret file is
/// gone; the resulting state carries no verifier.
#[tokio::test]
async fn force_disable_drops_a_stored_verifier_when_the_secret_is_removed() {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let paths = MediaPmPaths::from_root(root.path());
    let keyed = MediaPmService::open_with_policy(&paths, &secret_policy(true, true, false, false))
        .await
        .expect("keyed boot");
    keyed.shutdown().await.expect("keyed shutdown");
    drop(keyed);

    assert!(
        read_conductor_state(&paths.conductor_state_config)
            .expect("decode keyed state")
            .instance_key_secret_verifier
            .is_some(),
        "the keyed boot must persist its verifier"
    );
    let secret_path = paths.conductor_state_config.with_file_name("instance-key-secret.hex");
    std::fs::remove_file(&secret_path).expect("remove the secret before disabling");

    let unkeyed =
        MediaPmService::open_with_policy(&paths, &secret_policy(false, true, false, true))
            .await
            .expect("force-disabled boot");
    assert_eq!(
        unkeyed.conductor().instance_key_mode(),
        ResolvedSecretMode::Unkeyed,
        "force disable must proceed without a secret"
    );
    assert_eq!(
        read_conductor_state(&paths.conductor_state_config)
            .expect("decode disabled state")
            .instance_key_secret_verifier,
        None,
        "the stored verifier must be cleared"
    );

    unkeyed.shutdown().await.expect("unkeyed shutdown");
}

/// A secret that fails the generated format names every lever that can relax
/// it, so an operator is not left guessing at the config key or env name.
#[tokio::test]
async fn strict_secret_rejection_names_the_config_flag_and_env_relief() {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let paths = MediaPmPaths::from_root(root.path());
    let keyed = MediaPmService::open_with_policy(&paths, &secret_policy(true, true, false, false))
        .await
        .expect("keyed boot");
    keyed.shutdown().await.expect("keyed shutdown");
    drop(keyed);

    let secret_path = paths.conductor_state_config.with_file_name("instance-key-secret.hex");
    std::fs::write(&secret_path, "A".repeat(64)).expect("replace with an uppercase secret");

    let error =
        match MediaPmService::open_with_policy(&paths, &secret_policy(true, true, false, false))
            .await
        {
            Ok(service) => {
                service.shutdown().await.expect("unexpected boot still shuts down");
                panic!("strict format must reject uppercase hex");
            }
            Err(error) => error,
        };
    let message = error.to_string();
    assert!(
        message.contains("runtime.instance_key_secret.require_generated_format = false"),
        "the error must name the config key under runtime: {message}"
    );
    assert!(
        message.contains("--require-generated-instance-key-secret-format false"),
        "the error must name the flag: {message}"
    );
    assert!(
        message.contains("MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT=false"),
        "the error must name the environment switch: {message}"
    );
}

/// The binary's force flag reaches the same boot path the API test uses: a
/// state with no verifier stays unkeyed until the CLI asks for generation,
/// then the command writes the secret and its verifier.
#[test]
fn cli_force_generate_executes_the_keyed_service_boot() {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let run = |args: &[&str]| {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_mediapm"));
        command.arg("--root").arg(root.path()).args(args);
        for name in [
            "MEDIAPM_ENV_GENERATED_FILE",
            "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
            "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET",
        ] {
            command.env_remove(name);
        }
        command.output().expect("run mediapm binary")
    };

    let unkeyed = run(&["--no-use-instance-key-secret", "tool", "refresh-runtime"]);
    assert!(
        unkeyed.status.success(),
        "unkeyed CLI boot failed: {}",
        String::from_utf8_lossy(&unkeyed.stderr)
    );
    let paths = MediaPmPaths::from_root(root.path());
    let empty_state =
        mediapm_conductor::encode_state_json(&mediapm_conductor::ConductorState::new_empty(), None)
            .expect("encode empty state");
    std::fs::write(&paths.conductor_state_config, empty_state).expect("write null-verifier state");

    let keyed = run(&["--force-generate-instance-key-secret", "tool", "refresh-runtime"]);
    assert!(
        keyed.status.success(),
        "keyed CLI boot failed: {}",
        String::from_utf8_lossy(&keyed.stderr)
    );
    let secret =
        secret_text(&paths.conductor_state_config.with_file_name("instance-key-secret.hex"));
    assert_eq!(secret.len(), 64, "the command must publish a generated secret");
    assert!(
        read_conductor_state(&paths.conductor_state_config)
            .expect("decode CLI-written state")
            .instance_key_secret_verifier
            .is_some(),
        "the command must persist the verifier"
    );
    for stream in [&keyed.stdout, &keyed.stderr] {
        let output = String::from_utf8_lossy(stream);
        assert!(!output.contains(&secret), "the command printed secret bytes: {output}");
    }
}

/// Instances recorded by an unkeyed run remain a miss after force generation:
/// a keyed v9 derivation never adopts older unkeyed material.
#[tokio::test]
async fn force_generation_misses_instances_recorded_unkeyed() -> Result<(), mediapm::MediaPmError> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache tempdir");
    let paths = MediaPmPaths::from_root(root.path());
    let uri = Url::parse("local:keyed-cache-miss").expect("url must parse");
    let runtime = mediapm::MediaRuntimeStorage {
        user_cache_dir_override: Some(cache_root.path().to_path_buf()),
        user_config_dir_override: Some(cache_root.path().join("user-config")),
        ..mediapm::MediaRuntimeStorage::default()
    };

    let mut unkeyed = MediaPmService::new_fs_at_with_runtime_storage_overrides_and_policy(
        paths.root_dir.clone(),
        runtime.clone(),
        &secret_policy(false, true, false, false),
    )
    .await?;
    seed_and_add_import_source(&mut unkeyed, &uri, b"unkeyed instance fixture").await?;
    let first = Box::pin(sync_library_with_test_terminal(&mut unkeyed)).await?;
    assert!(first.workflow.executed >= 1, "the unkeyed run must record instances");
    unkeyed.shutdown().await.expect("unkeyed shutdown");
    drop(unkeyed);

    let mut keyed = MediaPmService::new_fs_at_with_runtime_storage_overrides_and_policy(
        paths.root_dir.clone(),
        runtime,
        &secret_policy(true, true, true, false),
    )
    .await?;
    assert!(
        matches!(keyed.conductor().instance_key_mode(), ResolvedSecretMode::Keyed(_)),
        "force generation must produce a keyed boot"
    );
    let second = Box::pin(sync_library_with_test_terminal(&mut keyed)).await?;
    assert!(
        second.workflow.executed >= 1,
        "keyed mode must miss the unkeyed instances: {second:?}"
    );

    keyed.shutdown().await.expect("keyed shutdown");
    drop(keyed);
    drop(cache_root);
    Ok(())
}

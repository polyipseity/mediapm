use mediapm::{
    MediaRuntimeStorage, ToolRegistryEntry, ToolRequirement, load_mediapm_document,
    save_mediapm_document,
};
use mediapm_conductor::{ToolKindSpec, ToolSpec};

use crate::common::stub_upstream::{STUB_COMMIT_SHA, mock_all_managed_tools};
use crate::common::{
    read_generated_doc, read_state, service_with_cache, test_sync_progress_overrides,
};

// ---------------------------------------------------------------------------
// Structural side-effect tests (no counter assertions)
// ---------------------------------------------------------------------------

/// Sync on a completely empty workspace completes without error.
#[tokio::test]
async fn sync_empty_workspace_succeeds() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;
    let _summary = service
        .sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides())
        .await?;
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Sync creates the expected runtime directories under `.mediapm/`.
#[tokio::test]
async fn sync_creates_runtime_directories() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;
    let paths = service.paths();
    assert!(paths.runtime_root.exists(), "runtime root .mediapm/ should exist");
    assert!(paths.tools_dir.exists(), "tools/ directory should exist");
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Sync creates `state.json` containing a version field.
#[tokio::test]
async fn sync_creates_state_document() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;
    let state_path = &service.paths().mediapm_state_json;
    assert!(state_path.exists(), "state.json should exist");
    let content = std::fs::read_to_string(state_path).expect("state.json should be readable");
    assert!(!content.is_empty(), "state.json must not be empty");
    assert!(content.contains("version"), "state.json must contain a version field");
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Sync creates `conductor.generated.ncl` with tools registered.
#[tokio::test]
async fn sync_creates_generated_document() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;
    let generated_path = &service.paths().conductor_generated_ncl;
    assert!(generated_path.exists(), "conductor.generated.ncl should exist");
    let doc = read_generated_doc(&service);
    assert!(!doc.tools.value().is_empty(), "generated doc must have tools");
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// The config's platform-inherited names reach the generated document.
///
/// `mediapm.ncl` declares which env var names a platform inherits
/// (`runtime.environment.platform_inherited_env_vars`, grouped by platform); the
/// generated conductor document carries that same fact as a closed platform
/// record under `runtime.environment.platform_inherited_env_vars`, which is
/// what the orchestration runtime's env fold reads. A platform the config
/// states explicitly wins as-is, even when empty; a platform it does not name
/// takes that platform's default list.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn sync_writes_platform_inherited_env_into_the_generated_document()
-> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;

    let paths = service.paths().clone();
    let mut document = load_mediapm_document(&paths.mediapm_ncl)?;
    {
        let runtime = document.runtime_mut();
        if runtime.conductor.is_missing() {
            runtime.conductor = mediapm_utils::Value::Raw::Stated(
                mediapm_conductor::config::RuntimeConductorConfig::default(),
            );
        }
        runtime
            .conductor
            .as_stated_mut()
            .expect("conductor stated")
            .environment
            .platform_inherited_env_vars = mediapm_utils::Value::Resolved::Explicit(
            mediapm_conductor::config::PlatformInheritedEnvVars {
                linux: mediapm_utils::Value::Resolved::Explicit(vec![
                    "ACOUSTID_API_KEY".to_string(),
                ]),
                ..Default::default()
            },
        );
    }
    save_mediapm_document(&paths.mediapm_ncl, &document)?;

    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;

    let generated = read_generated_doc(&service);
    assert_eq!(
        generated
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .linux
            .value(),
        &vec!["ACOUSTID_API_KEY".to_string()],
        "the generated document must carry the linux names the config declares",
    );
    assert_eq!(
        generated
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .windows
            .value()
            .len(),
        46,
        "a platform the config does not name takes the Windows defaults",
    );
    assert_eq!(
        generated
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .macos
            .value()
            .len(),
        40,
        "a platform the config does not name takes the macOS defaults",
    );

    // An explicitly empty platform list wins over the defaults.
    let mut document = load_mediapm_document(&paths.mediapm_ncl)?;
    {
        let runtime = document.runtime_mut();
        if runtime.conductor.is_missing() {
            runtime.conductor = mediapm_utils::Value::Raw::Stated(
                mediapm_conductor::config::RuntimeConductorConfig::default(),
            );
        }
        runtime
            .conductor
            .as_stated_mut()
            .expect("conductor stated")
            .environment
            .platform_inherited_env_vars = mediapm_utils::Value::Resolved::Explicit(
            mediapm_conductor::config::PlatformInheritedEnvVars {
                linux: mediapm_utils::Value::Resolved::Explicit(vec![
                    "ACOUSTID_API_KEY".to_string(),
                ]),
                macos: mediapm_utils::Value::Resolved::Explicit(Vec::new()),
                ..Default::default()
            },
        );
    }
    save_mediapm_document(&paths.mediapm_ncl, &document)?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;

    let generated = read_generated_doc(&service);
    assert!(
        generated
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .macos
            .value()
            .is_empty(),
        "an explicitly empty platform list in the config must reach the generated document as empty",
    );
    assert_eq!(
        generated
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .windows
            .value()
            .len(),
        46,
        "a platform still absent from the config keeps its defaults",
    );
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Platforms the mediapm config does not name take their document defaults in
/// the generated conductor document.
#[tokio::test]
async fn sync_writes_default_platform_inherited_env_when_config_names_none()
-> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;

    let paths = service.paths().clone();
    let mut document = load_mediapm_document(&paths.mediapm_ncl)?;
    {
        let runtime = document.runtime_mut();
        if runtime.conductor.is_missing() {
            runtime.conductor = mediapm_utils::Value::Raw::Stated(
                mediapm_conductor::config::RuntimeConductorConfig::default(),
            );
        }
        runtime
            .conductor
            .as_stated_mut()
            .expect("conductor stated")
            .environment
            .platform_inherited_env_vars = mediapm_utils::Value::Resolved::Explicit(
            mediapm_conductor::config::PlatformInheritedEnvVars::default(),
        );
    }
    save_mediapm_document(&paths.mediapm_ncl, &document)?;

    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;

    let generated = read_generated_doc(&service);
    assert_eq!(
        generated
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .linux
            .value()
            .len(),
        51
    );
    assert_eq!(
        generated
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .macos
            .value()
            .len(),
        40
    );
    assert_eq!(
        generated
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .windows
            .value()
            .len(),
        46
    );
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Sync creates `.env.generated` with a comment header.
#[tokio::test]
async fn sync_creates_env_generated() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;
    let env_path = &service.paths().env_generated_file;
    assert!(env_path.exists(), ".env.generated should exist");
    let content = std::fs::read_to_string(env_path).expect("env file should be readable");
    assert!(!content.is_empty(), "env file must not be empty");
    assert!(content.starts_with('#'), "env file must start with a comment header");
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Env var names in `.env.generated` must not contain the `@` character
/// (no content-addressed hash leakage into env var names).
///
/// Names derive from the plain mediapm tool id (`yt-dlp`, `ffmpeg`, ...)
/// after stripping the `@hash` suffix of the mediapm conductor tool id
/// (the generated doc `tools` map key). The `@hash` suffix lives only in
/// the *path values* (the sanitized provision-cache directory segment).
///
/// This integration test runs through the full sync pipeline. Without
/// network-provisioned payload tools there will be no content-map entries,
/// but the assertion guards against regression where `@` could appear in
/// generated header lines or future entries.
#[tokio::test]
async fn sync_env_has_no_hash_in_names() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;
    let env_path = &service.paths().env_generated_file;
    let content = std::fs::read_to_string(env_path).expect("env file should be readable");
    for line in content.lines() {
        if line.starts_with('#') {
            continue;
        }
        if let Some(name) = line.split('=').next() {
            assert!(!name.contains('@'), "env var name must not contain @: '{name}' in env file");
        }
    }
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Env var values in `.env.generated` must contain the `/payload/` path
/// segment, matching the `ProvisionCache` layout.
///
/// Path values point at
/// `<tools_dir>/<sanitize_tool_id(conductor_tool_id)>/payload/<key>` — the
/// path segment is the *mediapm conductor tool id* (the generated doc
/// `tools` map key, `{name}@{hash}`), sanitized for the filesystem, never
/// the bare mediapm tool id. See the dedicated
/// `sync_env_paths_use_conductor_tool_id` test for the full keyed-by-id
/// regression coverage.
///
/// Without network-provisioned payloads there will be no entries, so the
/// assertion only applies to non-comment, non-empty lines. The unit tests
/// in `tool_config.rs` verify the actual path construction with content
/// maps.
#[tokio::test]
async fn sync_env_paths_contain_payload_segment() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;
    let env_path = &service.paths().env_generated_file;
    let content = std::fs::read_to_string(env_path).expect("env file should be readable");
    for line in content.lines() {
        if line.starts_with('#') || line.trim().is_empty() {
            continue;
        }
        // Each non-comment line should be KEY=VALUE
        if let Some((_name, value)) = line.split_once('=') {
            let raw = value.trim_matches('"');
            assert!(
                std::path::Path::new(raw).components().any(|component| {
                    component.as_os_str() == mediapm_conductor::provision::PAYLOAD_DIR_NAME
                }),
                "env var value must include a payload directory component: {raw} in env file"
            );
            assert!(
                raw.starts_with('/') || raw.starts_with("\\\\") || raw.chars().nth(1) == Some(':'),
                "env var value must be absolute: {raw}"
            );
        }
    }
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Sync registers all five built-in tools in the generated conductor
/// document.
///
/// Uses an explicit `user_cache_dir_override` so the sync never touches the real
/// OS user cache, and asserts the real cache mtime is unchanged (hermetic
/// isolation regression guard).
#[tokio::test]
async fn sync_registers_builtins() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;

    // Record real cache state before the sync.
    let real_cache_mtime =
        mediapm_conductor::cache_user_level::default_mediapm_user_download_cache_root()
            .and_then(|p| std::fs::metadata(p.join("tools.json")).ok())
            .and_then(|m| m.modified().ok());

    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;
    let doc = read_generated_doc(&service);
    for id in &["echo@v1", "fs@v1", "import@v1", "export@v1", "archive@v1"] {
        let tool = doc
            .tools
            .value()
            .get(*id)
            .unwrap_or_else(|| panic!("builtin {id} should be registered"));
        assert!(
            matches!(tool.kind, ToolKindSpec::Builtin { .. }),
            "builtin {id} must have kind=builtin"
        );
    }

    // Verify the override path was used (cache files initialized there).
    assert!(
        cache_root.path().join("tools.json").exists() || cache_root.path().join("store").exists(),
        "override cache dir should have been initialized",
    );

    // Verify the real cache was not modified by the sync (mtime unchanged).
    let real_cache_mtime_after =
        mediapm_conductor::cache_user_level::default_mediapm_user_download_cache_root()
            .and_then(|p| std::fs::metadata(p.join("tools.json")).ok())
            .and_then(|m| m.modified().ok());
    assert_eq!(
        real_cache_mtime, real_cache_mtime_after,
        "real cache directory must not be modified when user_cache_dir_override is set",
    );
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Skipped tools (already at canonical version) still get entries in
/// `.env.generated` after re-sync.
#[tokio::test]
async fn sync_twice_env_generated_persists() -> Result<(), mediapm::MediaPmError> {
    let mut runtime = MediaRuntimeStorage::default();
    runtime.tools.insert("media-tagger".to_string(), ToolRequirement::default());
    let (mut service, _root, _cache_root) = service_with_cache(runtime).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;

    let env_path = service.paths().env_generated_file.clone();
    let content_after_first =
        std::fs::read_to_string(&env_path).expect("env file should be readable after first sync");

    // Second sync — media-tagger should be skipped (already at canonical version)
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;
    let content_after_second =
        std::fs::read_to_string(&env_path).expect("env file should be readable after second sync");

    // Env file persists across re-syncs with identical content.
    assert!(!content_after_second.is_empty(), "env file must not be empty after re-sync");
    assert!(
        content_after_second.starts_with('#'),
        "env file must start with a comment header after re-sync"
    );
    assert_eq!(
        content_after_first, content_after_second,
        "env content must be identical after re-sync"
    );
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

/// Re-syncing produces an identical state document (idempotency).
#[tokio::test]
async fn sync_is_idempotent() -> Result<(), mediapm::MediaPmError> {
    let (mut service, _root, _cache_root) =
        service_with_cache(MediaRuntimeStorage::default()).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;
    let state_after_first =
        std::fs::read(&service.paths().mediapm_state_json).expect("state.json should exist");
    let _ = service
        .sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides())
        .await?;
    let state_after_second =
        std::fs::read(&service.paths().mediapm_state_json).expect("state.json should exist");
    assert_eq!(state_after_first, state_after_second, "state.json must be identical after re-sync");
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

// ---------------------------------------------------------------------------
// Hermetic download-provider test
// ---------------------------------------------------------------------------

/// A sync that declares a download provider provisions a real payload, and that
/// payload reaches all three artifacts the structural tests above inspect.
///
/// Every test above syncs an empty workspace, so each assertion they make about
/// `.env.generated` content holds vacuously: with no payload there is no entry
/// to check, and a broken path or a leaked `@` in a name would go unnoticed.
/// This case supplies the upstream they lack, so the same guarantees are
/// checked against a populated file rather than an empty one.
///
/// The tool is `yt-dlp`, whose payload is downloaded and whose version comes
/// from the mocked GitHub API, unlike `media-tagger`, whose payload is a
/// launcher script generated per OS with no upstream to answer.
#[tokio::test]
async fn sync_provisions_downloaded_payload() -> Result<(), mediapm::MediaPmError> {
    /// The three OS slot labels a provisioned payload's content-map keys are
    /// prefixed by, walked so an unrecognized prefix fails rather than passing
    /// unexamined.
    const OS_LABELS: [&str; 3] = ["linux", "macos", "windows"];

    let mut runtime = MediaRuntimeStorage::default();
    runtime.tools.insert("yt-dlp".to_string(), ToolRequirement::default());

    let (_mock, _seams) = mock_all_managed_tools().await;
    let (mut service, _root, _cache_root) = service_with_cache(runtime).await?;
    service.sync_tools_with_progress_overrides(None, false, test_sync_progress_overrides()).await?;

    // state.json records a real resolved version and a real payload hash. The
    // tool declares no dependencies, so its stored version is bare rather than a
    // composite.
    let state = read_state(&service);
    let entries: Vec<&ToolRegistryEntry> =
        state.managed_tools.iter().filter(|entry| entry.tool_id == "yt-dlp").collect();
    assert_eq!(entries.len(), 1, "one sync must record exactly one yt-dlp entry");
    let entry = entries[0];
    assert_eq!(
        entry.canonical_version, STUB_COMMIT_SHA,
        "yt-dlp's canonical version is the commit hash the mocked API resolved",
    );
    assert!(
        !entry.content_map_hash.is_empty(),
        "a provisioned payload must record a content map hash",
    );

    // .env.generated is populated, and every entry obeys this module's rules.
    let env = std::fs::read_to_string(&service.paths().env_generated_file)
        .expect("env file should be readable");
    let vars: Vec<(&str, &str)> = env
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .map(|line| line.split_once('=').expect("every non-comment env line is KEY=VALUE"))
        .collect();
    assert!(
        !vars.is_empty(),
        "a provisioned download payload must produce env entries, or the content assertions in \
         this module are vacuous",
    );
    for (name, value) in &vars {
        assert!(!name.contains('@'), "env var name must not contain @: '{name}'");
        let raw = value.trim_matches('"');
        assert!(
            std::path::Path::new(raw).components().any(|component| {
                component.as_os_str() == mediapm_conductor::provision::PAYLOAD_DIR_NAME
            }),
            "env var value must include a payload directory component: {raw}"
        );
        assert!(
            raw.starts_with('/') || raw.starts_with("\\\\") || raw.chars().nth(1) == Some(':'),
            "env var value must be absolute: {raw}",
        );
    }

    // conductor.generated.ncl holds the active spec, and its content map is the
    // payload that was imported. Asset keys are prefixed by the OS slot label,
    // and the host's slot is among them, so the payload is usable here. The
    // payload README is the single root-level key, outside every OS slot.
    let doc = read_generated_doc(&service);
    let specs: Vec<&ToolSpec> = doc
        .tools
        .value()
        .values()
        .filter(|spec| {
            (spec.name == "yt-dlp" || spec.name.starts_with("mediapm.tools.yt-dlp@"))
                && !spec.runtime.value().content_map.value().is_empty()
        })
        .collect();
    assert_eq!(specs.len(), 1, "the generated doc must hold exactly one active yt-dlp spec");
    let content_map = specs[0].runtime.value().content_map.value();
    for key in content_map.keys() {
        assert!(
            key == "README.md"
                || OS_LABELS
                    .iter()
                    .any(|os| key.strip_prefix(os).is_some_and(|rest| rest.starts_with('/'))),
            "payload key must be prefixed by a supported OS slot label, or be the root \
             README.md: {key}",
        );
    }
    let host = std::env::consts::OS;
    assert!(
        content_map
            .keys()
            .any(|key| key.strip_prefix(host).is_some_and(|rest| rest.starts_with('/'))),
        "the host OS slot {host} must be provisioned: {:?}",
        content_map.keys().collect::<Vec<_>>(),
    );
    service.shutdown().await.expect("service shutdown");
    Ok(())
}

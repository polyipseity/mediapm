//! Guard against runtime settings that no consumer reads.
//!
//! `runtime.*` is the document's operator surface. A knob that is parsed,
//! merged, and then never read is worse than an absent one: it documents a
//! behaviour the run does not have. This test enumerates every leaf of the
//! runtime boundary value and requires each one to name either the code that
//! reads it or a recorded reason it is deliberately unread.

use std::collections::BTreeSet;

use crate::config::versions::{
    MediaRuntimeStorageLatest, RuntimeBoundaryDeviations, runtime_boundary,
};

/// One leaf of the runtime document, and what consumes it.
///
/// The second element is a consumer reference (a type, function, or module
/// that reads the value) or `unread: <reason>` for a value that is
/// deliberately unread. Adding a runtime field without adding a line here
/// fails [`every_runtime_field_names_a_consumer`].
const CONSUMERS: &[(&str, &str)] = &[
    (
        "runtime.cas.verify_on_read.always",
        "CasVerifyTriggerStrategy read by MediaRuntimeStorage::cas_open_options/to_verify_strategies (mediapm/src/config/mod.rs)",
    ),
    (
        "runtime.cas.verify_on_read.modified",
        "CasVerifyTriggerStrategy read by MediaRuntimeStorage::cas_open_options/to_verify_strategies (mediapm/src/config/mod.rs)",
    ),
    (
        "runtime.cas.verify_on_read.sample.denominator",
        "CasVerifyTriggerStrategy read by MediaRuntimeStorage::cas_open_options/to_verify_strategies (mediapm/src/config/mod.rs)",
    ),
    (
        "runtime.cas.verify_on_read.stale.timeout_seconds",
        "CasVerifyTriggerStrategy read by MediaRuntimeStorage::cas_open_options/to_verify_strategies (mediapm/src/config/mod.rs)",
    ),
    (
        "runtime.cas.maintenance_interval_seconds",
        "CasOpenOptions::maintenance_interval via MediaRuntimeStorage::cas_open_options (mediapm/src/config/mod.rs)",
    ),
    (
        "runtime.cas.reconstructed_cache_ttl_seconds",
        "CasOpenOptions cache_ttl via MediaRuntimeStorage::cas_open_options (mediapm/src/config/mod.rs)",
    ),
    (
        "runtime.conductor.environment.platform_inherited_env_vars.linux",
        "mediapm_utils::child_env::host_env_pairs via conductor runtime config consumers",
    ),
    (
        "runtime.conductor.environment.platform_inherited_env_vars.macos",
        "mediapm_utils::child_env::host_env_pairs via conductor runtime config consumers",
    ),
    (
        "runtime.conductor.environment.platform_inherited_env_vars.windows",
        "mediapm_utils::child_env::host_env_pairs via conductor runtime config consumers",
    ),
    (
        "runtime.conductor.instance_key_secret.require_generated_format",
        "boot_secret_mode through InstanceKeySecretPolicy (mediapm-conductor)",
    ),
    (
        "runtime.conductor.instance_key_secret.use_secret",
        "boot_secret_mode through InstanceKeySecretPolicy (mediapm-conductor)",
    ),
    (
        "runtime.conductor.instance_ttl_seconds",
        "Conductor::with_gc_settings / conductor runtime config",
    ),
    (
        "runtime.conductor.maintenance_interval_seconds",
        "Conductor::with_gc_settings / conductor runtime config",
    ),
    (
        "runtime.conductor.provisioned_tools.payload_staging_strategy",
        "effective_payload_staging (mediapm/src/conductor_bridge/sync) and conductor runtime config",
    ),
    (
        "runtime.conductor.provisioned_tools.ttl_seconds",
        "Conductor::with_provisioned_tool_ttl_seconds and tool provisioning",
    ),
    (
        "runtime.conductor.step_outputs.retention_seconds",
        "export_step_outputs (mediapm-conductor/src/outputs.rs)",
    ),
    (
        "runtime.conductor.step_outputs.enabled",
        "export_step_outputs (mediapm-conductor/src/outputs.rs)",
    ),
    (
        "runtime.mediapm.auth.cache_ttl_seconds",
        "resolve_auth_config (mediapm/src/config/versions/v_latest.rs)",
    ),
    (
        "runtime.mediapm.auth.refresh_expired_login",
        "resolve_auth_config (mediapm/src/config/versions/v_latest.rs)",
    ),
    (
        "runtime.mediapm.materialization.sanitize_paths",
        "resolve_runtime_storage/resolve_sanitize_paths feeds flatten_hierarchy_nodes_for_runtime",
    ),
    (
        "runtime.mediapm.materialization.strategy_order",
        "resolve_runtime_storage/resolve_strategy_order selects the materializer's method order",
    ),
    (
        "runtime.mediapm.metadata_cache_ttl_seconds",
        "resolve_runtime_storage and MetadataCache open (mediapm/src/service.rs)",
    ),
    ("runtime.paths.cas_store_dir", "MediaPmPaths::with_overrides / resolve_runtime_storage"),
    ("runtime.paths.conductor_cache_dir", "MediaPmPaths::with_overrides / resolve_runtime_storage"),
    (
        "runtime.paths.conductor_config_file",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    (
        "runtime.paths.conductor_env_example_file",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    ("runtime.paths.conductor_env_file", "MediaPmPaths::with_overrides / resolve_runtime_storage"),
    (
        "runtime.paths.conductor_gitignore_file",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    (
        "runtime.paths.conductor_provisioned_tools_dir",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    (
        "runtime.paths.conductor_schemas_dir",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    (
        "runtime.paths.conductor_state_config_file",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    (
        "runtime.paths.conductor_step_outputs_dir",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    ("runtime.paths.mediapm_auth_file", "MediaPmPaths::with_overrides / resolve_auth_config"),
    ("runtime.paths.mediapm_cache_dir", "MediaPmPaths::with_overrides / resolve_runtime_storage"),
    ("runtime.paths.mediapm_dir", "MediaPmPaths::with_overrides / resolve_runtime_storage"),
    (
        "runtime.paths.mediapm_env_generated_file",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    (
        "runtime.paths.mediapm_generated_conductor_config_file",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    (
        "runtime.paths.mediapm_hierarchy_root_dir",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
    ("runtime.paths.mediapm_schemas_dir", "MediaPmPaths::with_overrides / resolve_runtime_storage"),
    (
        "runtime.paths.mediapm_state_config_file",
        "MediaPmPaths::with_overrides / resolve_runtime_storage",
    ),
];

/// Collects every leaf path of `value`, using `null` and arrays as leaves.
fn leaf_paths(value: &serde_json::Value, prefix: &str, out: &mut BTreeSet<String>) {
    match value {
        serde_json::Value::Object(map) => {
            if map.is_empty() {
                out.insert(prefix.to_string());
            }
            for (key, child) in map {
                leaf_paths(child, &format!("{prefix}.{key}"), out);
            }
        }
        _ => {
            out.insert(prefix.to_string());
        }
    }
}

/// The boundary value with every optional knob set, so no field is hidden by
/// a `skip_serializing_if` when the enumeration runs.
fn fully_stated_boundary() -> MediaRuntimeStorageLatest {
    let mut boundary = runtime_boundary(RuntimeBoundaryDeviations::default());
    boundary.paths_mut().conductor_step_outputs_dir =
        mediapm_utils::Value::Raw::Stated("outputs".to_string());
    boundary.conductor_mut().provisioned_tools.payload_staging_strategy =
        mediapm_utils::Value::Resolved::Explicit(mediapm_conductor::PayloadStaging::InPlace);
    boundary.mediapm_mut().materialization.sanitize_paths =
        mediapm_utils::Value::Raw::Stated(crate::config::SanitizePathsConfig::Default);
    boundary.conductor_mut().environment.platform_inherited_env_vars =
        mediapm_utils::Value::Resolved::Explicit(
            mediapm_conductor::config::PlatformInheritedEnvVars {
                windows: mediapm_utils::Value::Resolved::Explicit(vec!["PATH".to_string()]),
                linux: mediapm_utils::Value::Resolved::Explicit(vec!["PATH".to_string()]),
                macos: mediapm_utils::Value::Resolved::Explicit(vec!["PATH".to_string()]),
            },
        );
    let cas = boundary.cas_mut();
    cas.verify_on_read = mediapm_utils::Value::Resolved::Explicit(
        cas.verify_on_read.clone().into_value().explicitized(),
    );
    boundary
}

#[test]
fn every_runtime_field_names_a_consumer() {
    let boundary = fully_stated_boundary();
    let value = serde_json::to_value(&boundary).expect("the runtime boundary serializes");
    let mut paths = BTreeSet::new();
    leaf_paths(&value, "runtime", &mut paths);

    let documented = CONSUMERS.iter().map(|(path, _)| *path).collect::<BTreeSet<_>>();
    let undocumented =
        paths.iter().filter(|path| !documented.contains(path.as_str())).collect::<Vec<_>>();
    assert!(
        undocumented.is_empty(),
        "runtime fields with no recorded consumer:\n{}",
        undocumented
            .iter()
            .map(|path| format!("  ({path:?}, \"\"),"))
            .collect::<Vec<_>>()
            .join("\n")
    );

    let stale = documented.iter().filter(|path| !paths.contains(**path)).collect::<Vec<_>>();
    assert!(stale.is_empty(), "recorded runtime fields that no longer exist: {stale:?}");
}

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
        "CasVerifyTriggerStrategy read by MediaRuntimeStorage::cas_open_policy and open_configured_cas (mediapm-conductor/src/cli.rs)",
    ),
    (
        "runtime.cas.verify_on_read.modified",
        "CasVerifyTriggerStrategy read by MediaRuntimeStorage::cas_open_policy and open_configured_cas (mediapm-conductor/src/cli.rs)",
    ),
    (
        "runtime.cas.verify_on_read.sample.denominator",
        "CasVerifyTriggerStrategy read by MediaRuntimeStorage::cas_open_policy and open_configured_cas (mediapm-conductor/src/cli.rs)",
    ),
    (
        "runtime.cas.verify_on_read.stale.timeout_seconds",
        "CasVerifyTriggerStrategy read by MediaRuntimeStorage::cas_open_policy and open_configured_cas (mediapm-conductor/src/cli.rs)",
    ),
    (
        "runtime.environment.platform_inherited_env_vars.windows",
        "mediapm_utils::child_env::host_env_pairs via mediapm/src/child_env.rs and Conductor::run_cas_passthrough",
    ),
    (
        "runtime.environment.platform_inherited_env_vars.linux",
        "mediapm_utils::child_env::host_env_pairs via mediapm/src/child_env.rs and Conductor::run_cas_passthrough",
    ),
    (
        "runtime.environment.platform_inherited_env_vars.macos",
        "mediapm_utils::child_env::host_env_pairs via mediapm/src/child_env.rs and Conductor::run_cas_passthrough",
    ),
    (
        "runtime.instance_key_secret.use_secret",
        "boot_secret_mode through InstanceKeySecretPolicy (mediapm-conductor)",
    ),
    (
        "runtime.instance_key_secret.require_generated_format",
        "boot_secret_mode through InstanceKeySecretPolicy (mediapm-conductor)",
    ),
    (
        "runtime.lifecycle.cas_maintenance_interval_seconds",
        "CasOpenOptions::maintenance_interval for FileSystemCas::open_with_options (mediapm/src/service.rs)",
    ),
    (
        "runtime.lifecycle.cas_reconstructed_cache_ttl_seconds",
        "Cas::open_with_strategies_and_cache_ttl (mediapm-conductor/src/cli.rs)",
    ),
    ("runtime.lifecycle.conductor_maintenance_interval_seconds", "Conductor::with_gc_settings"),
    ("runtime.lifecycle.instance_ttl_seconds", "Conductor::with_gc_settings"),
    (
        "runtime.lifecycle.mediapm_metadata_cache_ttl_seconds",
        "MetadataCache::open_with_ttl (MediaPmService::new_fs_at_with_runtime_storage_overrides)",
    ),
    (
        "runtime.lifecycle.provisioned_tool_ttl_seconds",
        "Conductor::with_provisioned_tool_ttl_seconds and tool provisioning",
    ),
    (
        "runtime.materialization.materialization_preference_order",
        "resolve_materialization_preference_order selects the materializer's method order",
    ),
    (
        "runtime.materialization.payload_staging",
        "stamp_payload_staging / effective_payload_staging (mediapm/src/conductor_bridge/sync)",
    ),
    (
        "runtime.materialization.verify_materialization",
        "main::sync_library_options feeds SyncLibraryOptions::verify_materialization",
    ),
    (
        "runtime.materialization.path_sanitization",
        "resolve_path_sanitization feeds flatten_hierarchy_nodes_for_runtime",
    ),
    ("runtime.paths.conductor_config", "MediaPmPaths::conductor_user_ncl"),
    ("runtime.paths.conductor_generated_config", "MediaPmPaths::conductor_generated_ncl"),
    ("runtime.paths.conductor_schema_dir", "MediaPmPaths::conductor_schema_dir"),
    ("runtime.paths.conductor_state_config", "MediaPmPaths::conductor_state_config"),
    ("runtime.paths.env_file", "MediaPmPaths::env_file"),
    ("runtime.paths.env_generated_file", "MediaPmPaths::env_generated_file"),
    ("runtime.paths.hierarchy_root_dir", "MediaPmPaths::hierarchy_root_dir"),
    ("runtime.paths.mediapm_dir", "MediaPmPaths::runtime_root"),
    ("runtime.paths.mediapm_schema_dir", "MediaPmPaths::schema_export_dir"),
    ("runtime.paths.mediapm_state_config", "MediaPmPaths::mediapm_state_json"),
    ("runtime.paths.step_outputs", "resolved_step_outputs_root and Conductor::step_outputs_root"),
    ("runtime.step_outputs.save", "export_step_outputs (mediapm-conductor/src/outputs.rs)"),
    (
        "runtime.step_outputs.retention_seconds",
        "export_step_outputs (mediapm-conductor/src/outputs.rs)",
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
    boundary.paths.step_outputs = Some("outputs".to_string());
    boundary.materialization.payload_staging = mediapm_conductor::PayloadStaging::InPlace;
    boundary.materialization.path_sanitization = Some(crate::config::SanitizeNamesConfig::Enabled);
    boundary.environment.platform_inherited_env_vars =
        Some(mediapm_conductor::config::PlatformInheritedEnvVars {
            windows: vec!["PATH".to_string()],
            linux: vec!["PATH".to_string()],
            macos: vec!["PATH".to_string()],
        });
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

//! Versioned `mediapm.ncl` config behavior around the v6 secret policy.

use mediapm::config::RuntimeBasePaths;
use mediapm::config::versions::{
    RuntimeBoundaryDeviations, resolve_runtime_storage, runtime_boundary,
};
use mediapm::{
    MediaPmDocument, MediaRuntimeStorage, evaluate_mod_ncl_expression, load_mediapm_document,
    merge_runtime_storage, validate_v6_document,
};

/// Loads a document through the same Nickel evaluation path production uses.
fn parse_v6_document(source: &str) -> Result<MediaPmDocument, mediapm::MediaPmError> {
    let dir = mediapm_utils::temp::output_dir().expect("create temp dir for decode helper");
    let path = dir.path().join("mediapm.ncl");
    std::fs::write(&path, source).expect("write temp mediapm.ncl");
    load_mediapm_document(&path)
}

/// A document that states no secret policy keeps both restrictive defaults.
#[test]
fn mediapm_v6_secret_policy_defaults_are_true() {
    let doc = parse_v6_document("{}").expect("parse v6 document");
    assert!(doc.runtime.instance_key_secret.use_secret);
    assert!(doc.runtime.instance_key_secret.require_generated_format);
}

/// Both policy booleans survive a strict v6 document as written.
#[test]
fn mediapm_v6_secret_policy_false_survives_load() {
    let doc = parse_v6_document(
        r"{
          version = 6,
          runtime = { instance_key_secret = { use_secret = false, require_generated_format = false } },
        }",
    )
    .expect("parse v6 document");
    assert!(!doc.runtime.instance_key_secret.use_secret);
    assert!(!doc.runtime.instance_key_secret.require_generated_format);
}

/// The v6 boundary is closed: a misspelt policy field is an error, not a field
/// silently dropped back to its default.
#[test]
fn mediapm_v6_secret_policy_rejects_unknown_field() {
    let error = parse_v6_document(
        r"{
          version = 6,
          runtime = { instance_key_secret = { use_secret = false, typo = true } },
        }",
    )
    .expect_err("unknown secret policy field must be rejected");
    let message = error.to_string();
    assert!(message.contains("typo"), "error must name the unknown field: {message}");
}

/// A v5 document migrates to v6 with the new policy inserted and its old
/// runtime settings left alone.
#[test]
fn mediapm_v5_document_migrates_to_v6_with_secret_defaults() {
    let doc = parse_v6_document(
        r"{
          version = 5,
          runtime = { lifecycle = { instance_ttl_seconds = 17 } },
        }",
    )
    .expect("v5 document migrates");
    assert_eq!(doc.version, 6);
    assert!(doc.runtime.instance_key_secret.use_secret);
    assert!(doc.runtime.instance_key_secret.require_generated_format);
    let resolved = resolve_runtime_storage(
        &doc.runtime,
        &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/w/.mediapm".into() },
    );
    assert_eq!(resolved.lifecycle.instance_ttl_seconds, 17);
}

/// The reverse edge drops the v6-only policy record and restores the v5 marker.
#[test]
fn mediapm_v6_document_migrates_down_to_v5_without_secret_fields() {
    let value = evaluate_mod_ncl_expression(
        "shared.migrate_to 5 ({ version = 6, runtime = { instance_key_secret = { use_secret = false } } })",
    )
    .expect("v6 document migrates down");
    assert_eq!(value["version"].as_f64(), Some(5.0));
    assert!(
        value["runtime"].get("instance_key_secret").is_none(),
        "v5 has no secret policy field: {value}"
    );
}

/// The v6 Nickel contract rejects a non-boolean policy value.
#[test]
fn mediapm_v6_contract_rejects_non_boolean_secret_policy() {
    let error = validate_v6_document(
        r#"{ version = 6, runtime = { instance_key_secret = { use_secret = "yes" } } }"#,
    )
    .expect_err("non-boolean policy must be rejected");
    assert!(error.to_string().contains("use_secret"), "error must name the policy field: {error}");
}

/// The write path spells out both policy defaults, so the generated document
/// records the policy instead of relying on a reader's defaults.
#[test]
fn mediapm_runtime_boundary_spells_out_secret_policy() {
    let boundary = runtime_boundary(RuntimeBoundaryDeviations::default());
    assert!(boundary.instance_key_secret.use_secret);
    assert!(boundary.instance_key_secret.require_generated_format);
}

/// The resolved model mirrors the boundary and its defaults.
#[test]
fn mediapm_v6_secret_policy_resolves_into_runtime_storage() {
    let doc = parse_v6_document("{}").expect("parse v6 document");
    let resolved = resolve_runtime_storage(
        &doc.runtime,
        &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/w/.mediapm".into() },
    );
    assert!(resolved.instance_key_secret.use_secret);
    assert!(resolved.instance_key_secret.require_generated_format);
}

/// A service override cannot widen what the document restricts: a `false`
/// from either side keeps the policy off.
#[test]
fn mediapm_secret_policy_merge_stays_restrictive() {
    let off = MediaRuntimeStorage {
        instance_key_secret: mediapm::config::InstanceKeySecretConfig {
            use_secret: false,
            require_generated_format: true,
        },
        ..MediaRuntimeStorage::default()
    };
    let on = MediaRuntimeStorage::default();
    let merged = merge_runtime_storage(&off, &on);
    assert!(!merged.instance_key_secret.use_secret);
    assert!(merged.instance_key_secret.require_generated_format);

    let merged_reverse = merge_runtime_storage(&on, &off);
    assert!(!merged_reverse.instance_key_secret.use_secret);
}

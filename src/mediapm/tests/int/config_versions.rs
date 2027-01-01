//! Versioned `mediapm.ncl` config behavior, including the v6 secret policy
//! and the v7 identity/identifier migration.

use std::path::PathBuf;

use mediapm::config::RuntimeBasePaths;
use mediapm::config::versions::{
    RuntimeBoundaryDeviations, resolve_runtime_storage, runtime_boundary,
};
use mediapm::{
    MediaPmDocument, MediaRuntimeStorage, evaluate_mod_ncl_expression, load_mediapm_document,
    merge_runtime_storage, validate_v6_document,
};

/// Loads a document through the same Nickel evaluation path production uses.
fn parse_document(source: &str) -> Result<MediaPmDocument, mediapm::MediaPmError> {
    let dir = mediapm_utils::temp::output_dir().expect("create temp dir for decode helper");
    let path = dir.path().join("mediapm.ncl");
    std::fs::write(&path, source).expect("write temp mediapm.ncl");
    load_mediapm_document(&path)
}

/// A document that states no secret policy keeps both restrictive defaults.
#[test]
fn mediapm_v6_secret_policy_defaults_are_true() {
    let doc = parse_document("{}").expect("parse document");
    assert!(*doc.runtime_value().conductor_value().instance_key_secret.use_secret.value());
    assert!(
        *doc.runtime_value().conductor_value().instance_key_secret.require_generated_format.value()
    );
}

/// Both policy booleans survive a strict v6 document as written.
#[test]
fn mediapm_v6_secret_policy_false_survives_load() {
    let doc = parse_document(
        r"{
          version = 6,
          runtime = { instance_key_secret = { use_secret = false, require_generated_format = false } },
        }",
    )
    .expect("parse v6 document");
    assert!(!*doc.runtime_value().conductor_value().instance_key_secret.use_secret.value());
    assert!(
        !*doc
            .runtime_value()
            .conductor_value()
            .instance_key_secret
            .require_generated_format
            .value()
    );
}

/// The v6 boundary is closed: a misspelt policy field is an error, not a field
/// silently dropped back to its default.
#[test]
fn mediapm_v6_secret_policy_rejects_unknown_field() {
    let error = validate_v6_document(
        r"{
          version = 6,
          runtime = { instance_key_secret = { use_secret = false, typo = true } },
        }",
    )
    .expect_err("unknown secret policy field must be rejected");
    let message = error.to_string();
    assert!(message.contains("typo"), "error must name the unknown field: {message}");
}

/// A v5 document migrates through the active version with the v6 secret policy
/// inserted and its old runtime settings left alone.
#[test]
fn mediapm_v5_document_migrates_to_active_with_secret_defaults() {
    let doc = parse_document(
        r"{
          version = 5,
          runtime = { lifecycle = { instance_ttl_seconds = 17 } },
        }",
    )
    .expect("v5 document migrates");
    assert_eq!(doc.version, mediapm::config::defaults::MEDIAPM_DOCUMENT_VERSION);
    assert!(*doc.runtime_value().conductor_value().instance_key_secret.use_secret.value());
    assert!(
        *doc.runtime_value().conductor_value().instance_key_secret.require_generated_format.value()
    );
    let resolved = resolve_runtime_storage(
        &doc.runtime_value(),
        &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/w/.mediapm".into() },
    );
    assert_eq!(*resolved.conductor.instance_ttl_seconds.value(), 17);
}

/// The reverse edge drops the v6-only policy record and restores the v5 marker.
#[test]
fn mediapm_v6_document_migrates_down_to_v5_without_secret_fields() {
    let value = evaluate_mod_ncl_expression(
        "shared.migrate_to 5 ({ version = 6, runtime = { instance_key_secret = { use_secret = false } } })",
    )
    .expect("v6 document migrates down");
    assert_eq!(value["version"].as_f64(), Some(5.0));
    let migrated_runtime = &value["runtime"];
    let has_secret = migrated_runtime.get("instance_key_secret").is_some()
        || migrated_runtime.get("conductor").and_then(|c| c.get("instance_key_secret")).is_some();
    assert!(!has_secret, "v5 has no secret policy field: {value}");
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
    assert!(*boundary.conductor_value().instance_key_secret.use_secret.value());
    assert!(*boundary.conductor_value().instance_key_secret.require_generated_format.value());
}

/// The resolved model mirrors the boundary and its defaults.
#[test]
fn mediapm_v6_secret_policy_resolves_into_runtime_storage() {
    let doc = parse_document("{}").expect("parse document");
    let resolved = resolve_runtime_storage(
        &doc.runtime_value(),
        &RuntimeBasePaths { workspace_root: "/w".into(), mediapm_dir: "/w/.mediapm".into() },
    );
    assert!(*resolved.conductor.instance_key_secret.use_secret.value());
    assert!(*resolved.conductor.instance_key_secret.require_generated_format.value());
}

/// A service override cannot widen what the document restricts: a `false`
/// from either side keeps the policy off.
#[test]
fn mediapm_secret_policy_merge_stays_restrictive() {
    let off = MediaRuntimeStorage {
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            instance_key_secret: mediapm_conductor::config::InstanceKeySecretConfig {
                use_secret: mediapm_utils::Value::Resolved::Explicit(false),
                require_generated_format: mediapm_utils::Value::Resolved::Explicit(true),
            },
            ..Default::default()
        },
        ..MediaRuntimeStorage::default()
    };
    let on = MediaRuntimeStorage::default();
    let merged = merge_runtime_storage(&off, &on);
    assert!(!*merged.conductor.instance_key_secret.use_secret.value());
    assert!(*merged.conductor.instance_key_secret.require_generated_format.value());

    let merged_reverse = merge_runtime_storage(&on, &off);
    assert!(!*merged_reverse.conductor.instance_key_secret.use_secret.value());
}

/// The provisioned-tool TTL precedence is document < env/CLI override, and
/// the override is an explicit `Option`: a stated default still wins over a
/// different document value, which the default-valued sentinel used by the
/// other lifecycle knobs cannot express.
#[test]
fn provisioned_tool_ttl_precedence_is_override_then_document() {
    let document = MediaRuntimeStorage {
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            provisioned_tools: mediapm_conductor::config::RuntimeConductorProvisionedToolsConfig {
                ttl_seconds: mediapm_utils::Value::Resolved::Explicit(3_600),
                ..Default::default()
            },
            ..Default::default()
        },
        ..MediaRuntimeStorage::default()
    };

    let no_override = merge_runtime_storage(&document, &MediaRuntimeStorage::default());
    assert_eq!(
        *no_override.conductor.provisioned_tools.ttl_seconds.value(),
        3_600,
        "the document's value applies when nothing overrides it"
    );

    for stated in [mediapm::config::defaults::default_provisioned_tool_ttl_seconds(), 0, 7] {
        let override_value = MediaRuntimeStorage {
            provisioned_tool_ttl_override: Some(stated),
            ..MediaRuntimeStorage::default()
        };
        assert_eq!(
            *merge_runtime_storage(&document, &override_value)
                .conductor
                .provisioned_tools
                .ttl_seconds
                .value(),
            stated,
            "an explicit {stated} wins over the document's 3600"
        );
    }
}

/// A document value survives the merge when the caller states no override,
/// for path and sanitization knobs whose default sentinel used to win by
/// accident.
#[test]
fn document_values_survive_an_empty_override() {
    let document = MediaRuntimeStorage {
        paths: mediapm::config::RuntimePathsConfig {
            mediapm_state_config_file: mediapm_utils::Value::Resolved::Explicit(PathBuf::from(
                "state/custom.json",
            )),
            ..Default::default()
        },
        materialization: mediapm::config::RuntimeMaterializationConfig {
            sanitize_paths: mediapm_utils::Value::Resolved::Explicit(
                mediapm::config::SanitizePathsConfig::Disabled,
            ),
            ..Default::default()
        },
        ..MediaRuntimeStorage::default()
    };

    let merged = merge_runtime_storage(&document, &MediaRuntimeStorage::default());
    assert_eq!(
        merged.paths.mediapm_state_config_file.value(),
        &PathBuf::from("state/custom.json"),
        "an unset override must not blank the document's state path"
    );
    assert_eq!(
        merged.materialization.sanitize_paths.value(),
        &mediapm::config::SanitizePathsConfig::Disabled,
        "an unset override must not drop the document's sanitization policy"
    );

    let override_value = MediaRuntimeStorage {
        paths: mediapm::config::RuntimePathsConfig {
            mediapm_state_config_file: mediapm_utils::Value::Resolved::Explicit(PathBuf::from(
                "cli/state.json",
            )),
            ..Default::default()
        },
        materialization: mediapm::config::RuntimeMaterializationConfig {
            sanitize_paths: mediapm_utils::Value::Resolved::Explicit(
                mediapm::config::SanitizePathsConfig::Custom(std::collections::BTreeMap::from([(
                    '/', '_',
                )])),
            ),
            ..Default::default()
        },
        ..MediaRuntimeStorage::default()
    };
    let merged = merge_runtime_storage(&document, &override_value);
    assert_eq!(
        merged.paths.mediapm_state_config_file.value(),
        &PathBuf::from("cli/state.json"),
        "a stated override still wins"
    );
    assert_eq!(
        merged.materialization.sanitize_paths.value(),
        &mediapm::config::SanitizePathsConfig::Custom(std::collections::BTreeMap::from([(
            '/', '_',
        )])),
        "a stated sanitization override still wins"
    );
}

/// A malformed identifier is rejected at deserialize and names the field/problem.
#[test]
fn mediapm_v7_malformed_identifier_rejected_naming_field() {
    let err = serde_json::from_value::<mediapm::config::MediaSourceSpec>(serde_json::json!({
        "identifiers": {
            "musicbrainz_recording_id": "not-a-mbid"
        }
    }))
    .expect_err("malformed MBID must be rejected");
    let message = err.to_string();
    assert!(
        message.contains("musicbrainz_recording_id")
            || message.contains("invalid MusicBrainz identifier"),
        "error must name the field or identifier problem: {message}"
    );
}

/// The old v7 `musicbrainz_identity = "explicit"` mode field is no longer
/// representable on the current `MediaSourceSpec` (v10 uses per-identifier
/// intents; `Explicit(T)` always carries a value). The removed field is rejected.
#[test]
fn mediapm_v7_explicit_without_identifier_rejected() {
    let err = serde_json::from_value::<mediapm::config::MediaSourceSpec>(serde_json::json!({
        "musicbrainz_identity": "explicit",
        "identifiers": {}
    }))
    .expect_err("legacy musicbrainz_identity must be rejected");
    let message = err.to_string();
    assert!(
        message.contains("unknown field") && message.contains("musicbrainz_identity"),
        "error must reject the removed musicbrainz_identity field: {message}"
    );
}

/// The old v7 `musicbrainz_identity = "none"` + identifier combination is no
/// longer representable (`IdentifierIntent::None` carries no value). The removed
/// mode field is rejected by the current `MediaSourceSpec`.
#[test]
fn mediapm_v7_none_with_identifier_rejected() {
    let err = serde_json::from_value::<mediapm::config::MediaSourceSpec>(serde_json::json!({
        "musicbrainz_identity": "none",
        "identifiers": {
            "musicbrainz_recording_id": "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae"
        }
    }))
    .expect_err("legacy musicbrainz_identity must be rejected");
    let message = err.to_string();
    assert!(
        message.contains("unknown field") && message.contains("musicbrainz_identity"),
        "error must reject the removed musicbrainz_identity field: {message}"
    );
}

/// The old v7 `musicbrainz_identity = "acoustid"` mode is no longer
/// representable (acoustid is not an `IdentifierIntent` keyword; per-field
/// `required`/`infer`/`none`/explicit are used instead). The removed mode field
/// is rejected by the current `MediaSourceSpec`.
#[test]
fn mediapm_v7_acoustid_with_identifier_rejected() {
    let err = serde_json::from_value::<mediapm::config::MediaSourceSpec>(serde_json::json!({
        "musicbrainz_identity": "acoustid",
        "identifiers": {
            "isrc": "USRC17607839"
        }
    }))
    .expect_err("legacy musicbrainz_identity must be rejected");
    let message = err.to_string();
    assert!(
        message.contains("unknown field") && message.contains("musicbrainz_identity"),
        "error must reject the removed musicbrainz_identity field: {message}"
    );
}

/// The Nickel v7 contract rejects bad `musicbrainz_identity` values.
#[test]
fn mediapm_v7_nickel_rejects_bad_identity() {
    let err = mediapm::config::versions::validate_v7_document(
        r#"{
          version = 7,
          media = {
            demo = {
              steps = [],
              musicbrainz_identity = "bogus",
            }
          }
        }"#,
    )
    .expect_err("bad identity must be rejected");
    let message = err.to_string();
    assert!(
        message.contains("musicbrainz_identity")
            || message.contains("bogus")
            || message.to_ascii_lowercase().contains("contract"),
        "error must indicate the bad identity: {message}"
    );
}

/// The Nickel v7 contract rejects malformed identifiers.
#[test]
fn mediapm_v7_nickel_rejects_malformed_identifier() {
    let err = mediapm::config::versions::validate_v7_document(
        r#"{
          version = 7,
          media = {
            demo = {
              steps = [],
              musicbrainz_identity = "explicit",
              identifiers = { musicbrainz_recording_id = "not-a-mbid" },
            }
          }
        }"#,
    )
    .expect_err("malformed identifier must be rejected");
    let message = err.to_string();
    assert!(
        message.contains("musicbrainz_recording_id")
            || message.contains("mbid")
            || message.to_ascii_lowercase().contains("contract"),
        "error must indicate the malformed identifier: {message}"
    );
}

/// v6→v7 migration: absent/empty `recording_mbid` -> acoustid.
#[test]
fn mediapm_v6_to_v7_migration_absent_or_empty_becomes_acoustid() {
    let doc = parse_document(
        r#"{
          version = 6,
          media = {
            a = { steps = [{ tool = "import", options = { uri = "file:///a.flac", kind = "audio" } }] },
            b = { steps = [{ tool = "media-tagger", options = { recording_mbid = "" } }] },
          }
        }"#,
    )
    .expect("v6 document should migrate");
    let a = doc.media_map().get("a").expect("media a");
    assert_eq!(
        a.identifiers.clone().resolve(mediapm::config::MediaIdentifiers::default).into_value(),
        mediapm::config::MediaIdentifiers::default()
    );
    let b = doc.media_map().get("b").expect("media b");
    assert_eq!(
        b.identifiers.clone().resolve(mediapm::config::MediaIdentifiers::default).into_value(),
        mediapm::config::MediaIdentifiers::default()
    );
}

/// v6→v7 migration: "auto" -> acoustid.
#[test]
fn mediapm_v6_to_v7_migration_auto_becomes_acoustid() {
    let doc = parse_document(
        r#"{
          version = 6,
          media = {
            demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "auto", release_mbid = "auto" } }] }
          }
        }"#,
    )
    .expect("v6 document should migrate");
    let demo = doc.media_map().get("demo").expect("demo");
    assert_eq!(
        demo.identifiers.clone().resolve(mediapm::config::MediaIdentifiers::default).into_value(),
        mediapm::config::MediaIdentifiers::default()
    );
}

/// v6→v7 migration: "none" -> none.
#[test]
fn mediapm_v6_to_v7_migration_none_becomes_none() {
    let doc = parse_document(
        r#"{
          version = 6,
          media = {
            demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "none" } }] }
          }
        }"#,
    )
    .expect("v6 document should migrate");
    let demo = doc.media_map().get("demo").expect("demo");
    assert_eq!(
        demo.identifiers,
        mediapm_utils::Value::Raw::Stated(mediapm::config::MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None
            ),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None
            ),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None
            ),
            isrc: mediapm_utils::Value::Raw::Stated(mediapm::config::IdentifierIntent::None),
            discid: mediapm_utils::Value::Raw::Stated(mediapm::config::IdentifierIntent::None),
            iswc: mediapm_utils::Value::Raw::Stated(mediapm::config::IdentifierIntent::None),
        })
    );
}

/// v6→v7 migration: valid MBID -> explicit with identifier.
#[test]
fn mediapm_v6_to_v7_migration_valid_mbid_becomes_explicit() {
    let doc = parse_document(
        r#"{
          version = 6,
          media = {
            demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae", release_mbid = "e2b7e8c6-7f8a-4f8e-9b1a-2b3c4d5e6f70" } }] }
          }
        }"#,
    )
    .expect("v6 document should migrate");
    let demo = doc.media_map().get("demo").expect("demo");
    assert_eq!(
        demo.identifiers
            .as_stated()
            .and_then(|ids| ids.musicbrainz_recording_id.as_stated())
            .and_then(|v| v.as_explicit())
            .map(mediapm::Mbid::as_str),
        Some("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae")
    );
    assert_eq!(
        demo.identifiers
            .as_stated()
            .and_then(|ids| ids.musicbrainz_release_id.as_stated())
            .and_then(|v| v.as_explicit())
            .map(mediapm::Mbid::as_str),
        Some("e2b7e8c6-7f8a-4f8e-9b1a-2b3c4d5e6f70")
    );
}

/// v6→v7 migration: anything else carried as explicit and typing rejects it.
#[test]
fn mediapm_v6_to_v7_migration_invalid_mbid_carried_as_explicit_and_rejected() {
    // The Nickel migration carries the value; loading through the typed
    // boundary must reject it because Mbid validation fails.
    let err = parse_document(
        r#"{
          version = 6,
          media = {
            demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "abc" } }] }
          }
        }"#,
    )
    .expect_err("invalid MBID carried as explicit must be rejected by typing");
    let message = err.to_string();
    assert!(
        message.contains("abc")
            || message.to_ascii_lowercase().contains("mbid")
            || message.to_ascii_lowercase().contains("invalid"),
        "error must indicate the invalid identifier: {message}"
    );

    // The raw Nickel migration should carry it as explicit (shape transform).
    let migrated = evaluate_mod_ncl_expression(
        r#"shared.migrate_to 7 ({
          version = 6,
          media = {
            demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "abc" } }] }
          }
        })"#,
    )
    .expect("nickel migration should produce a value");
    let demo = &migrated["media"]["demo"];
    assert_eq!(demo["musicbrainz_identity"].as_str(), Some("explicit"));
    assert_eq!(demo["identifiers"]["musicbrainz_recording_id"].as_str(), Some("abc"));
}

/// v6→v7→v6 round-trip preserves the five D8 migration rows at shape level.
#[test]
fn mediapm_v6_to_v7_round_trip_five_rows() {
    // Row 1: absent/empty -> acoustid
    let r1 = evaluate_mod_ncl_expression(
        r#"shared.migrate_to 6 (shared.migrate_to 7 ({
          version = 6,
          media = { demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "" } }] } }
        }))"#,
    )
    .expect("row 1 round-trip");
    assert_eq!(r1["version"].as_f64(), Some(6.0));
    assert!(r1["media"]["demo"].get("musicbrainz_identity").is_none());

    // Row 2: auto -> acoustid
    let r2 = evaluate_mod_ncl_expression(
        r#"shared.migrate_to 6 (shared.migrate_to 7 ({
          version = 6,
          media = { demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "auto" } }] } }
        }))"#,
    )
    .expect("row 2 round-trip");
    assert_eq!(r2["version"].as_f64(), Some(6.0));

    // Row 3: none -> none
    let r3 = evaluate_mod_ncl_expression(
        r#"shared.migrate_to 6 (shared.migrate_to 7 ({
          version = 6,
          media = { demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "none" } }] } }
        }))"#,
    )
    .expect("row 3 round-trip");
    let r3_opts = &r3["media"]["demo"]["steps"][0]["options"];
    assert_eq!(r3_opts["recording_mbid"].as_str(), Some("none"));

    // Row 4: valid MBID -> explicit
    let r4 = evaluate_mod_ncl_expression(
        r#"shared.migrate_to 6 (shared.migrate_to 7 ({
          version = 6,
          media = { demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae" } }] } }
        }))"#,
    )
    .expect("row 4 round-trip");
    let r4_opts = &r4["media"]["demo"]["steps"][0]["options"];
    assert_eq!(r4_opts["recording_mbid"].as_str(), Some("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae"));

    // Row 5: anything else carried as explicit (shape preserved through Nickel round-trip)
    let r5 = evaluate_mod_ncl_expression(
        r#"shared.migrate_to 6 (shared.migrate_to 7 ({
          version = 6,
          media = { demo = { steps = [{ tool = "media-tagger", options = { recording_mbid = "abc" } }] } }
        }))"#,
    )
    .expect("row 5 round-trip");
    let r5_opts = &r5["media"]["demo"]["steps"][0]["options"];
    assert_eq!(r5_opts["recording_mbid"].as_str(), Some("abc"));
}

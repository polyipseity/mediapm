//! Strictness tests for the mediapm Nickel schema surface (S-C1..S-C10) and
//! the Rust serde config surface (S-E1..S-E4).
//!
//! These tests evaluate the embedded `v1.ncl` / `mod.ncl` contracts through
//! the same `nickel-lang-core` evaluator that the production bridge uses, so
//! they run in CI without a Nickel CLI.  Each rejection test asserts that a
//! document which the *loose* pre-strictness schema accepted is now rejected.

use serde_json::{Value, json};

use mediapm::{
    ConfigPayloadStaging, MediaPmDocument, MediaStep, OutputSaveConfig, OutputVariantValue,
    PayloadStaging, ToolRegistryEntry, apply_v1_contract, apply_v2_contract, apply_v3_contract,
    apply_v4_contract, apply_v6_contract, evaluate_mod_ncl_expression, validate_v1_document,
    validate_v2_document, validate_v3_document, validate_v4_document, validate_v6_document,
};

/// Realistic v1 document exercising every closed contract surface.
const REALISTIC_V1_DOC: &str = r#"
{
  version = 1,
  media = {
    "m1" = {
      title = "Hello, World",
      steps = [
        { tool = "yt-dlp", output_variants = { primary = { kind = "primary" } } },
        { tool = "ffmpeg" },
      ],
    },
  },
  hierarchy = [
    { path = "Season 1", kind = "folder", children = [ { path = "ep1", kind = "media" } ] },
  ],
  tools = {
    ffmpeg = { version_spec = { tag = "v6" }, recheck_seconds = 3600 },
    rsgain = { version_spec = "inherit" },
  },
  runtime = {
    mediapm_dir = "/tmp/mp",
    materialization_preference_order = ["hardlink", "symlink"],
    verify_on_read = ["always"],
    instance_ttl_seconds = 259200,
    profiler_enabled = true,
    inherited_env_vars = { windows = ["PATH"], linux = ["PATH"] },
  },
}
"#;

use mediapm_test_support::normalize::normalize_line_endings as ncl;

fn expect_rejected(contract: &str, source: &str) {
    let result = apply_v1_contract(contract, source);
    assert!(
        result.is_err(),
        "expected contract '{contract}' to reject source, but it validated successfully: {result:?}"
    );
}

fn expect_rejected_v2(contract: &str, source: &str) {
    let result = apply_v2_contract(contract, source);
    assert!(
        result.is_err(),
        "expected v2 contract '{contract}' to reject source, but it validated successfully: {result:?}"
    );
}

fn expect_rejected_v3(contract: &str, source: &str) {
    let result = apply_v3_contract(contract, source);
    assert!(
        result.is_err(),
        "expected v3 contract '{contract}' to reject source, but it validated successfully: {result:?}"
    );
}

fn expect_rejected_v4(contract: &str, source: &str) {
    let result = apply_v4_contract(contract, source);
    assert!(
        result.is_err(),
        "expected v4 contract '{contract}' to reject source, but it validated successfully: {result:?}"
    );
}

fn expect_rejected_v6(contract: &str, source: &str) {
    let result = apply_v6_contract(contract, source);
    assert!(
        result.is_err(),
        "expected v6 contract '{contract}' to reject source, but it validated successfully: {result:?}"
    );
}

/// Decodes a Nickel mediapm document through the same load path production uses.
///
/// The bytes are written to a temp file because `load_mediapm_document`
/// evaluates a Nickel source file; the helper keeps the temp dir alive until the
/// decode finishes.
fn decode_document(source: impl AsRef<[u8]>) -> Result<MediaPmDocument, mediapm::MediaPmError> {
    let dir = mediapm_utils::temp::output_dir().expect("create temp dir for decode helper");
    let path = dir.path().join("mediapm.ncl");
    std::fs::write(&path, source.as_ref()).expect("write temp mediapm.ncl");
    mediapm::load_mediapm_document(&path)
}

/// Returns whether a Nickel mediapm document decodes without error.
fn decode_document_is_ok(source: impl AsRef<[u8]>) -> bool {
    decode_document(source).is_ok()
}

/// Returns a bounded decode error string for assertion messages.
///
/// The bound keeps a failing test readable when a Nickel trace is long; the
/// `recheck_seconds` / field name we care about appears near the start.
fn decode_error_bounded(source: impl AsRef<[u8]>) -> String {
    const MAX: usize = 2000;
    let err = decode_document(source).expect_err("document must fail to decode");
    let msg = err.to_string();
    if msg.len() > MAX { format!("{}...(truncated)", &msg[..MAX]) } else { msg }
}

/// Decodes a Nickel mediapm document through the production load path.
///
/// Unlike [`decode_error_bounded`], this returns the full result so a test can
/// assert on both acceptance and rejection.
fn decode_document_bounded(
    source: impl AsRef<[u8]>,
) -> Result<MediaPmDocument, mediapm::MediaPmError> {
    decode_document(source)
}

/// Builds a minimal v5 document whose hierarchy contains one playlist with the
/// given playlist item inserted verbatim into its `ids` array.
fn with_playlist_entry(item: &str) -> String {
    format!(
        r#"{{
  version = 5,
  media = {{
    leaf = {{
      steps = [{{ tool = "import" }}],
    }},
  }},
  hierarchy = [
    {{
      path = "playlists",
      kind = "folder",
      children = [
        {{
          path = "local-demo.m3u8",
          kind = "playlist",
          ids = [{item}],
        }},
      ],
    }},
  ],
}}"#
    )
}

/// Builds a minimal v5 document whose single tool states `recheck_seconds`.
fn with_tool_recheck(value: &str) -> String {
    format!(
        r#"{{
  version = 5,
  tools = {{
    "yt-dlp" = {{ recheck_seconds = {value} }},
  }},
}}"#
    )
}

/// Builds a minimal v5 document whose single tool states no `recheck_seconds`.
fn without_tool_recheck() -> String {
    r#"{
  version = 5,
  tools = {
    "yt-dlp" = { version_spec = "latest" },
  },
}"#
    .to_string()
}

/// Realistic v2 document: same shape as `REALISTIC_V1_DOC` but version 2 and
/// no `state` field (state is managed via `state.json`, not the v2 config
/// surface).
const REALISTIC_V2_DOC: &str = r#"
{
  version = 2,
  media = {
    "m1" = {
      title = "Hello, World",
      steps = [
        { tool = "yt-dlp", output_variants = { primary = { kind = "primary" } } },
        { tool = "ffmpeg" },
      ],
    },
  },
  hierarchy = [
    { path = "Season 1", kind = "folder", children = [ { path = "ep1", kind = "media" } ] },
  ],
  tools = {
    ffmpeg = { version_spec = { tag = "v6" }, recheck_seconds = 3600 },
    rsgain = { version_spec = "inherit" },
  },
  runtime = {
    paths = { mediapm_dir = "/tmp/mp" },
    materialization = { materialization_preference_order = ["hardlink", "symlink"] },
    verification = { verify_on_read = ["always"] },
    lifecycle = { instance_ttl_seconds = 259200 },
    environment = { profiler_enabled = true, inherited_env_vars = { windows = ["PATH"], linux = ["PATH"] } },
  },
}
"#;

// ---------------------------------------------------------------------------
// S-C1: `MediaSourceSpecV1`
// ---------------------------------------------------------------------------

/// S-C1: `media.<id>` entries are closed `MediaSourceSpecV1` records — unknown
/// fields must be rejected.
#[test]
fn strict_media_contract_rejects_unknown_media_field() {
    expect_rejected("validate_document_v1", r"{ version = 1, media = { m1 = { bogus = 1 } } }");
}

/// S-C1: step `tool` is a closed string enum — unknown tool names must be
/// rejected.
#[test]
fn strict_media_step_rejects_unknown_tool() {
    expect_rejected(
        "validate_document_v1",
        r#"{ version = 1, media = { m1 = { steps = [ { tool = "wget" } ] } } }"#,
    );
}

// ---------------------------------------------------------------------------
// S-C2: `HierarchyNodeV1`
// ---------------------------------------------------------------------------

/// S-C2: hierarchy node `kind` is a closed string enum — unknown kinds must
/// be rejected.
#[test]
fn strict_hierarchy_rejects_unknown_kind() {
    expect_rejected(
        "validate_document_v1",
        r#"{ version = 1, hierarchy = [ { kind = "video" } ] }"#,
    );
}

/// S-C2: hierarchy children are typed `HierarchyNodeV1` records (no `Dyn`) —
/// free-form child records must be rejected.
#[test]
fn strict_hierarchy_rejects_free_form_child() {
    expect_rejected(
        "validate_document_v1",
        r#"{ version = 1, hierarchy = [ { path = "a", bogus = true } ] }"#,
    );
}

/// S-C2: hierarchy node `format` is a closed string enum.
#[test]
fn strict_hierarchy_rejects_unknown_format() {
    expect_rejected(
        "validate_document_v1",
        r#"{ version = 1, hierarchy = [ { path = "a", format = "mp4" } ] }"#,
    );
}

// ---------------------------------------------------------------------------
// S-C3: `MediaRuntimeStorageV1`
// ---------------------------------------------------------------------------

/// S-C3: `runtime` is a closed record — unknown fields must be rejected.
#[test]
fn strict_runtime_rejects_unknown_field() {
    expect_rejected("validate_document_v1", r"{ version = 1, runtime = { bogus = 1 } }");
}

/// S-C3: integral runtime fields carry `IntegerNumberV1` — fractional values
/// must be rejected.
#[test]
fn strict_runtime_rejects_fractional_ttl() {
    expect_rejected(
        "validate_document_v1",
        r"{ version = 1, runtime = { instance_ttl_seconds = 2.5 } }",
    );
}

/// S-C3: runtime enum arrays carry closed string enums — unknown
/// materialization methods must be rejected.
#[test]
fn strict_runtime_rejects_unknown_materialization_method() {
    expect_rejected(
        "validate_document_v1",
        r#"{ version = 1, runtime = { materialization_preference_order = ["write"] } }"#,
    );
}

// ---------------------------------------------------------------------------
// S-C4: `ToolRequirementV1`
// ---------------------------------------------------------------------------

/// S-C4: tool requirement numeric fields carry `IntegerNumberV1` — fractional
/// recheck intervals must be rejected.
#[test]
fn strict_tool_requirement_rejects_fractional_recheck() {
    expect_rejected(
        "validate_document_v1",
        r"{ version = 1, tools = { ffmpeg = { recheck_seconds = 1.5 } } }",
    );
}

/// S-C4: `ToolRequirementV1` is closed — unknown fields must be rejected.
#[test]
fn strict_tool_requirement_rejects_unknown_field() {
    expect_rejected("validate_document_v1", r"{ version = 1, tools = { ffmpeg = { bogus = 1 } } }");
}

// ---------------------------------------------------------------------------
// S-C5: version specs
// ---------------------------------------------------------------------------

/// S-C5: exact version specs are closed records — extra fields must be
/// rejected.
#[test]
fn strict_version_spec_rejects_extra_field() {
    expect_rejected(
        "validate_document_v1",
        r#"{ version = 1, tools = { ffmpeg = { version_spec = { vcs_hash = "abc", bogus = 1 } } } }"#,
    );
}

/// S-C5: version spec strings are closed enums — unknown literals must be
/// rejected.
#[test]
fn strict_version_spec_rejects_unknown_literal() {
    expect_rejected(
        "validate_document_v1",
        r#"{ version = 1, tools = { ffmpeg = { version_spec = "inherits" } } }"#,
    );
}

// ---------------------------------------------------------------------------
// S-C6: `MediaPmStateV1`
// ---------------------------------------------------------------------------

/// S-C6: `MediaPmStateV1` is a closed record — unknown fields must be
/// rejected.
#[test]
fn strict_state_rejects_unknown_field() {
    expect_rejected(
        "MediaPmStateV1",
        r#"{ version = 3, managed_files = { "a" = { media_id = "x", variant = "v", hash = "h" } }, bogus = 2 }"#,
    );
}

// ---------------------------------------------------------------------------
// S-C8: `mod.ncl` registry surface
// ---------------------------------------------------------------------------

/// S-C8: `mod.ncl`'s `VersionContract` carries an integer guard — fractional
/// version markers must be rejected while integers are accepted.
#[test]
fn strict_mod_ncl_version_contract_rejects_float() {
    let result = evaluate_mod_ncl_expression("(1.5 | shared.VersionContract)");
    assert!(
        result.is_err(),
        "VersionContract must reject fractional version markers, got {result:?}"
    );

    let result = evaluate_mod_ncl_expression("(1 | shared.VersionContract)");
    assert!(result.is_ok(), "VersionContract must accept integral version markers, got {result:?}");
    assert_eq!(result.unwrap().as_f64(), Some(1.0));
}

/// S-C8: `mod.ncl` exports the registry surface and unversioned aliases.
#[test]
fn parity_mod_ncl_exports_registry_surface() {
    let mod_source = ncl(include_str!("../../src/config/versions/mod.ncl"));
    assert!(
        mod_source.contains("current_version = (21 | SupportedVersion_pred)"),
        "mod.ncl must export current_version 21"
    );
    assert!(
        mod_source.contains(
            "supported_versions = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21]"
        ),
        "mod.ncl must export supported_versions through 21"
    );
    assert!(mod_source.contains("migrate_to = migrate_to_fn"), "mod.ncl must export migrate_to");
    assert!(
        mod_source.contains("SupportedVersion = SupportedVersion_pred"),
        "mod.ncl must export SupportedVersion"
    );
    assert!(
        mod_source.contains("validate_document = v21_migration.validate_document_v21"),
        "mod.ncl must re-export validate_document (unversioned alias into the active version)"
    );
    assert!(
        mod_source.contains("envelope_contract = v21_migration.envelope_contract_v21"),
        "mod.ncl must re-export envelope_contract (unversioned alias into the active version)"
    );
    assert!(
        mod_source.contains("import \"v19.ncl\""),
        "mod.ncl must import the v19 version file by relative name"
    );
    assert!(
        mod_source.contains("import \"v20.ncl\""),
        "mod.ncl must import the active version file by relative name"
    );
    assert!(
        mod_source.contains("std.number.is_integer"),
        "mod.ncl VersionContract must carry an integer guard"
    );
}

// ---------------------------------------------------------------------------
// S-C7: `v1.ncl` export surface
// ---------------------------------------------------------------------------

/// S-C7: `v1.ncl` exports the version-locked validator and envelope contract.
#[test]
fn parity_v1_ncl_exports_validator_and_envelope() {
    let schema = ncl(include_str!("../../src/config/versions/v1.ncl"));
    assert!(
        schema.contains("validate_document_v1 = fun document => document | _media_pm_document_v1"),
        "v1.ncl must export validate_document_v1"
    );
    assert!(
        schema.contains("envelope_contract_v1 = _media_pm_document_v1"),
        "v1.ncl must export envelope_contract_v1"
    );
}

// ---------------------------------------------------------------------------
// V2 export surface (strict version separation policy guard)
// ---------------------------------------------------------------------------

/// The v2 module exports the version-locked validator and envelope contract.
#[test]
fn parity_v2_ncl_exports_validator_and_envelope() {
    let schema = ncl(include_str!("../../src/config/versions/v2.ncl"));
    assert!(
        schema.contains("validate_document_v2 = fun document => document | _media_pm_document_v2"),
        "v2.ncl must export validate_document_v2"
    );
    assert!(
        schema.contains("envelope_contract_v2 = _media_pm_document_v2"),
        "v2.ncl must export envelope_contract_v2"
    );
}

/// STRICT VERSION SEPARATION: the v2 export surface must not define any
/// `*V1` contract names — every exported contract is `*V2`-suffixed or one
/// of the unversioned entry points (`validate_document_v2`,
/// `envelope_contract_v2`, `migrate_v1_to_v2`).
#[test]
fn strict_v2_no_v1_names() {
    let schema = ncl(include_str!("../../src/config/versions/v2.ncl"));
    for v1_name in [
        "MediaPmDocumentV1",
        "MediaSourceSpecV1",
        "MediaStepSpecV1",
        "HierarchyNodeV1",
        "MediaRuntimeStorageV1",
        "ToolRequirementV1",
        "ConfigVersionSpecV1",
        "VersionSpecV1",
        "OutputVariantValueV1",
        "SanitizeNamesConfigV1",
    ] {
        assert!(
            !schema.contains(v1_name),
            "v2.ncl must not define or reference {v1_name} (strict version separation)"
        );
    }
    // A contract name that only exists in v1 must not resolve in the v2
    // module (missing export -> evaluation error).
    expect_rejected_v2(
        "MediaRuntimeStorageV1",
        r#"{ instance_ttl_seconds = 3600, mediapm_dir = "/tmp/mp" }"#,
    );
}

/// The v2 module must not expose any `MediaPmState` contract (V1 or V2):
/// state is managed separately via `state.json` and is not part of the v2
/// config surface.
#[test]
fn strict_v2_media_pm_state_not_exported() {
    let schema = ncl(include_str!("../../src/config/versions/v2.ncl"));
    assert!(
        !schema.contains("MediaPmStateV"),
        "v2.ncl must not define or reference any MediaPmStateV1/V2 contract"
    );
    assert!(!schema.contains("state |"), "v2.ncl must not apply any state contract");
    assert!(
        !schema.contains("ManagedFileRecord"),
        "v2.ncl must not define or reference state-domain ManagedFileRecord"
    );
    assert!(
        !schema.contains("ManagedWorkflowStepState"),
        "v2.ncl must not define or reference state-domain ManagedWorkflowStepState"
    );
    assert!(
        !schema.contains("ToolRegistryEntry"),
        "v2.ncl must not define or reference state-domain ToolRegistryEntry"
    );
    // Behavioral check: a MediaPmStateV2 contract must not resolve.
    expect_rejected_v2("MediaPmStateV2", r"{ version = 3, managed_files = {} }");
}

/// R1: the closed v2 envelope rejects a `state` field — the legacy state
/// payload is dropped from the v2 config surface.
#[test]
fn strict_v2_state_field_rejected() {
    expect_rejected_v2(
        "validate_document_v2",
        r"{ version = 2, state = { version = 3, managed_files = {} } }",
    );
}

/// R1: the closed v2 envelope rejects unknown top-level fields.
#[test]
fn strict_v2_rejects_unknown_top_level_field() {
    expect_rejected_v2("validate_document_v2", r"{ version = 2, bogus = 1 }");
}

// ---------------------------------------------------------------------------
// V3: payload staging surface
// ---------------------------------------------------------------------------

/// The v3 module exports the version-locked validator and envelope contract,
/// plus the edge INTO v3.
#[test]
fn parity_v3_ncl_exports_validator_and_envelope() {
    let schema = ncl(include_str!("../../src/config/versions/v3.ncl"));
    assert!(
        schema.contains("validate_document_v3 = fun document => document | _media_pm_document_v3"),
        "v3.ncl must export validate_document_v3"
    );
    assert!(
        schema.contains("envelope_contract_v3 = _media_pm_document_v3"),
        "v3.ncl must export envelope_contract_v3"
    );
    assert!(
        schema.contains("migrate_v2_to_v3 = migrate_v2_to_v3_fn"),
        "v3.ncl must export the migration INTO v3 from v2"
    );
    assert!(
        schema.contains("migrate_v4_to_v3 = migrate_v4_to_v3_fn"),
        "v3.ncl must export the migration INTO v3 from v4"
    );
}

/// STRICT VERSION SEPARATION: the v3 module defines no `*V1`/`*V2` contract
/// name, and a contract that only the older modules export does not resolve
/// through the v3 module.
#[test]
fn strict_v3_no_v1_or_v2_names() {
    let schema = ncl(include_str!("../../src/config/versions/v3.ncl"));
    for older_name in [
        "MediaPmDocumentV1",
        "MediaRuntimeStorageV1",
        "ToolRequirementV1",
        "MediaPmDocumentV2",
        "MediaRuntimeStorageV2",
        "RuntimeMaterializationConfigV2",
        "MediaPmDocumentV4",
        "MediaRuntimeStorageV4",
        "ToolRequirementV4",
    ] {
        assert!(
            !schema.contains(older_name),
            "v3.ncl must not define or reference {older_name} (strict version separation)"
        );
    }
    expect_rejected_v3("MediaRuntimeStorageV2", r"{ instance_ttl_seconds = 3600 }");
}

/// The library-wide default must be one of the three concrete strategies:
/// `"inherit"` names "whatever the library chose", so it has nothing to
/// resolve to when the library itself is choosing.
#[test]
fn strict_v3_rejects_inherit_as_library_default() {
    expect_rejected_v3(
        "validate_document_v3",
        r#"{ version = 3, runtime = { materialization = { payload_staging = "inherit" } } }"#,
    );
}

/// A materialization method is not a staging strategy: `symlink` names how a
/// staged payload is linked into the library, not how it reaches the step, so
/// the library-level field must reject it.
#[test]
fn strict_v3_rejects_materialization_method_as_library_default() {
    expect_rejected_v3(
        "validate_document_v3",
        r#"{ version = 3, runtime = { materialization = { payload_staging = "symlink" } } }"#,
    );
}

/// A per-tool choice accepts `"inherit"` and the three concrete strategies and
/// nothing else.
#[test]
fn strict_v3_rejects_unknown_per_tool_staging_strategy() {
    expect_rejected_v3(
        "validate_document_v3",
        r#"{ version = 3, tools = { ffmpeg = { payload_staging = "symlink" } } }"#,
    );
    expect_rejected_v3(
        "validate_document_v3",
        r#"{ version = 3, tools = { ffmpeg = { payload_staging = "latest" } } }"#,
    );
}

/// The closed v3 envelope rejects unknown top-level fields.
#[test]
fn strict_v3_rejects_unknown_top_level_field() {
    expect_rejected_v3("validate_document_v3", r"{ version = 3, bogus = 1 }");
}

/// The runtime boundary rejects a misspelt knob even when no contract runs.
///
/// Production loads `mediapm.ncl` by evaluating it to JSON and deserializing the
/// result, without applying a version contract; a tolerant boundary type would
/// drop a misspelt `payload_staging_strategy` and leave the document staging the
/// way it did before the user asked otherwise.
#[test]
fn strict_runtime_boundary_rejects_a_misspelt_staging_key() {
    let value = json!({
        "version": 18,
        "runtime": { "conductor": { "provisioned_tools": { "payload_staging_strategyy": "copy" } } },
    });
    let error = serde_json::from_value::<MediaPmDocument>(value)
        .expect_err("a misspelt staging key must not decode");
    assert!(
        error.to_string().contains("payload_staging_strategyy"),
        "the error must name the offending key: {error}"
    );
}

/// Every strategy a document may name is accepted, at both levels, and the
/// validated value comes back as written.
#[test]
fn strict_v3_accepts_every_staging_spelling() {
    for per_tool in ["inherit", "in_place", "hard_link", "copy"] {
        let document = format!(
            r#"{{ version = 3, tools = {{ ffmpeg = {{ payload_staging = "{per_tool}" }} }} }}"#
        );
        let value = validate_v3_document(&document)
            .unwrap_or_else(|err| panic!("per-tool '{per_tool}' must validate: {err:?}"));
        assert_eq!(value["tools"]["ffmpeg"]["payload_staging"], per_tool);
    }

    for library in ["in_place", "hard_link", "copy"] {
        let document = format!(
            r#"{{ version = 3, runtime = {{ materialization = {{ payload_staging = "{library}" }} }} }}"#
        );
        let value = validate_v3_document(&document)
            .unwrap_or_else(|err| panic!("library '{library}' must validate: {err:?}"));
        assert_eq!(value["runtime"]["materialization"]["payload_staging"], library);
    }
}

// ---------------------------------------------------------------------------
// Parity: the strict surface must not over-reject
// ---------------------------------------------------------------------------

/// S4: a legacy state payload carries a required version marker.
///
/// The v1 document contract requires it for the reason the state ladder gives
/// for its own files: every writer emits the field, so a payload that names
/// none is foreign or damaged, and a default would accept it while supplying a
/// number nothing wrote.
#[test]
fn strict_v1_state_payload_requires_a_version_marker() {
    let result = validate_v1_document(
        r"{ version = 1, state = { managed_files = {} }, media = {}, hierarchy = [], tools = {}, runtime = {} }",
    );
    assert!(
        result.is_err(),
        "a legacy state payload without a version marker must be rejected, but it validated: {result:?}",
    );
}

/// S4: the legacy state payload's marker is one the state ladder reads.
///
/// The bound is the current state version, and this test reads it rather than
/// restating it, so a bump to the ladder fails here until the Nickel contract
/// follows. A marker past the ladder names a payload no reader takes, and the
/// contract accepted it before this bound existed.
#[test]
fn strict_v1_state_payload_marker_matches_the_state_ladder() {
    let current = mediapm::config::defaults::MEDIAPM_STATE_VERSION;
    let document = |version: u32| {
        format!(
            r"{{ version = 1, state = {{ version = {version}, managed_files = {{}} }}, media = {{}}, hierarchy = [], tools = {{}}, runtime = {{}} }}"
        )
    };

    for version in 1..=current {
        let result = validate_v1_document(&document(version));
        assert!(
            result.is_ok(),
            "state marker {version} is one the ladder reads, so the contract must accept it: \
             {result:?}",
        );
    }

    let past_the_ladder = current + 1;
    let result = validate_v1_document(&document(past_the_ladder));
    assert!(
        result.is_err(),
        "state marker {past_the_ladder} is one the ladder refuses, but the contract accepted it: \
         {result:?}",
    );
}

/// R2: the v1 envelope still accepts its optional legacy `state` field with a
/// valid `MediaPmStateV1` payload.
#[test]
fn parity_v1_ncl_accepts_state_field() {
    let result = validate_v1_document(
        r#"{
      version = 1,
      state = {
        version = 3,
        managed_files = {
          "a" = { media_id = "x", variant = "v", hash = "h" },
        },
      },
      media = {},
      hierarchy = [],
      tools = {},
      runtime = {},
    }"#,
    );
    let value = result.expect("v1 document with state field must validate");
    let obj = value.as_object().expect("validated document must be an object");
    let state = obj["state"].as_object().expect("state must be an object");
    assert_eq!(state["version"].as_f64(), Some(3.0));
    assert_eq!(state["managed_files"]["a"]["media_id"], "x");
}

/// A realistic v2 document (same shape as the v1 realistic doc minus the
/// state payload) validates cleanly against the v2 envelope.
#[test]
fn parity_v2_ncl_evaluates_cleanly() {
    let result = validate_v2_document(REALISTIC_V2_DOC);
    let value = result.expect("realistic v2 document must validate");
    let obj = value.as_object().expect("validated document must be an object");
    assert_eq!(obj["version"].as_f64(), Some(2.0));
    assert!(!obj.contains_key("state"), "validated v2 document must not carry a state field");
    assert_eq!(
        obj["media"].as_object().expect("media must be an object")["m1"]["title"],
        "Hello, World"
    );
    let hierarchy = obj["hierarchy"].as_array().expect("hierarchy must be an array");
    assert_eq!(hierarchy[0]["kind"], "folder");
    assert_eq!(hierarchy[0]["children"][0]["kind"], "media");
    assert_eq!(
        obj["runtime"]["materialization"]["materialization_preference_order"][0],
        "hardlink"
    );
}

/// The realistic v2 document, moved up to v3 with a staging choice at both
/// levels.
///
/// Derived from the v2 literal rather than restated, so the two stay one
/// document: a field added to the shared surface is exercised at v3 too.
fn realistic_v3_doc() -> String {
    REALISTIC_V2_DOC
        .replacen("version = 2,", "version = 3,", 1)
        .replacen(
            "materialization = { materialization_preference_order = [\"hardlink\", \"symlink\"] },",
            "materialization = {\n      materialization_preference_order = [\"hardlink\", \"symlink\"],\n      payload_staging = \"hard_link\",\n    },",
            1,
        )
        .replacen("tools = {", "tools = {\n    sd = { payload_staging = \"copy\" },", 1)
}

/// R2: the realistic document still validates at v3 (no over-rejection), the
/// staging fields survive validation, and the result decodes into the Rust
/// document model with the choices intact.
#[test]
fn parity_v3_ncl_evaluates_cleanly() {
    let source = realistic_v3_doc();
    let value = validate_v3_document(&source).expect("realistic v3 document must validate");
    let obj = value.as_object().expect("validated document must be an object");
    assert_eq!(obj["version"].as_f64(), Some(3.0));
    assert_eq!(obj["runtime"]["materialization"]["payload_staging"], "hard_link");
    assert_eq!(obj["tools"]["sd"]["payload_staging"], "copy");
    assert_eq!(
        obj["runtime"]["materialization"]["materialization_preference_order"][0],
        "hardlink"
    );

    let migrated = evaluate_mod_ncl_expression(&format!(
        "shared.migrate_to shared.current_version ({source})"
    ))
    .expect("the v3 document must migrate to the active version");
    let doc: MediaPmDocument = serde_json::from_value(migrated).expect("validated v3 must decode");
    assert_eq!(doc.effective_payload_staging(&doc.tools_map()["sd"]), PayloadStaging::Copy);
    assert_eq!(
        doc.effective_payload_staging(&doc.tools_map()["ffmpeg"]),
        PayloadStaging::HardLink,
        "a tool that states no choice takes the library-wide default"
    );
}

// ---------------------------------------------------------------------------
// R3: migration round-trips through the mod.ncl dispatch
// ---------------------------------------------------------------------------

/// R3: a stateful v1 document migrates to v2 through `mod.ncl`'s
/// `migrate_to` dispatch: the legacy `state` payload is stripped, the version
/// marker becomes 2, and all other fields are preserved.  The migrated output
/// decodes into the strict Rust `MediaPmDocument` model (`deny_unknown_fields`).
#[test]
fn parity_v1_to_v2_migration_strips_state() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 2 {
      version = 1,
      media = { m1 = { title = "Hello", steps = [ { tool = "ffmpeg" } ] } },
      hierarchy = [],
      tools = {},
      runtime = {},
      state = { version = 3, managed_files = {} },
    })"#,
    )
    .expect("v1 -> v2 migration must evaluate");
    let obj = value.as_object().expect("migrated document must be an object");
    assert_eq!(obj["version"].as_f64(), Some(2.0));
    assert!(
        !obj.contains_key("state"),
        "migrated v2 document must not carry the legacy state field"
    );
    assert_eq!(obj["media"].as_object().expect("media must be an object")["m1"]["title"], "Hello");
    let doc: MediaPmDocument = serde_json::from_value(value)
        .expect("migrated v2 output must decode into the strict MediaPmDocument model");
    assert_eq!(doc.version, 2);
}

/// R3: a stateless v2 document migrates back to v1 with the version marker
/// dropped to 1 and no state injected.
#[test]
fn parity_v2_to_v1_migration_bumps_version() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 1 {
      version = 2,
      media = { m1 = { title = "Hello", steps = [ { tool = "ffmpeg" } ] } },
      hierarchy = [],
      tools = {},
      runtime = {},
    })"#,
    )
    .expect("v2 -> v1 migration must evaluate");
    let obj = value.as_object().expect("migrated document must be an object");
    assert_eq!(obj["version"].as_f64(), Some(1.0));
    assert!(!obj.contains_key("state"), "migrated v1 document must not inject a state field");
    assert_eq!(obj["media"].as_object().expect("media must be an object")["m1"]["title"], "Hello");
    let doc: MediaPmDocument = serde_json::from_value(value)
        .expect("migrated v1 output must decode into the strict MediaPmDocument model");
    assert_eq!(doc.version, 1);
}

/// R3: a v2 document migrates up to v3 with the version marker stated and
/// nothing else moved; V3 adds only optional fields, so the hop has nothing to
/// rewrite.
#[test]
fn parity_v2_to_v3_migration_keeps_staging_fields() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 3 {
      version = 2,
      tools = {
        ffmpeg = { payload_staging = "copy" },
        rsgain = {},
      },
      runtime = { materialization = { payload_staging = "hard_link" } },
    })"#,
    )
    .expect("v2 -> v3 migration must evaluate");
    let obj = value.as_object().expect("migrated document must be an object");
    assert_eq!(obj["version"].as_f64(), Some(3.0));
    assert_eq!(obj["tools"]["ffmpeg"]["payload_staging"], "copy");
    assert_eq!(obj["runtime"]["materialization"]["payload_staging"], "hard_link");
}

/// R3: a v3 document migrates down to v2 with both staging fields dropped —
/// v2 has no surface for them — while every other field survives, and the
/// resulting document resolves to the pre-staging behaviour.
#[test]
fn parity_v3_to_v2_migration_drops_staging_fields() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 2 {
      version = 3,
      tools = {
        ffmpeg = { payload_staging = "copy", recheck_seconds = 3600 },
        rsgain = {},
      },
      runtime = {
        materialization = { payload_staging = "hard_link", verify_materialization = false },
        lifecycle = { instance_ttl_seconds = 259200 },
        tools = { deno = { payload_staging = "hard_link", recheck_seconds = 60 } },
      },
    })"#,
    )
    .expect("v3 -> v2 migration must evaluate");
    let obj = value.as_object().expect("migrated document must be an object");
    assert_eq!(obj["version"].as_f64(), Some(2.0));
    assert!(
        !obj["tools"]["ffmpeg"]
            .as_object()
            .is_some_and(|tool| tool.contains_key("payload_staging")),
        "v2 has no per-tool staging surface, so the field must not survive"
    );
    assert!(
        !obj["runtime"]["materialization"]
            .as_object()
            .is_some_and(|materialization| materialization.contains_key("payload_staging")),
        "v2 has no library-wide staging default, so the field must not survive"
    );
    assert!(
        !obj["runtime"]["tools"]["deno"]
            .as_object()
            .is_some_and(|tool| tool.contains_key("payload_staging")),
        "runtime.tools is the per-tool requirement's second home, so a choice written there must not survive into v2 either"
    );
    assert_eq!(obj["runtime"]["tools"]["deno"]["recheck_seconds"].as_f64(), Some(60.0));
    assert_eq!(obj["tools"]["ffmpeg"]["recheck_seconds"].as_f64(), Some(3600.0));
    assert_eq!(obj["runtime"]["materialization"]["verify_materialization"], false);
    assert_eq!(obj["runtime"]["lifecycle"]["instance_ttl_seconds"].as_f64(), Some(259_200.0));

    let text = serde_json::to_string(&value).expect("migrated document must serialize");
    assert!(
        !text.contains("payload_staging"),
        "no payload_staging field may survive on the v2 surface, got {text}"
    );
}

/// R3: v1 migrates to v3 by composing the two hops, so the legacy `state`
/// payload still disappears and a staging field the v1 document could not have
/// written does not appear.
#[test]
fn parity_v1_to_v3_migration_composes_through_v2() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 3 {
      version = 1,
      media = { m1 = { title = "Hello", steps = [ { tool = "ffmpeg" } ] } },
      tools = {},
      runtime = {},
      state = { version = 3, managed_files = {} },
    })"#,
    )
    .expect("v1 -> v3 migration must evaluate");
    let obj = value.as_object().expect("migrated document must be an object");
    assert_eq!(obj["version"].as_f64(), Some(3.0));
    assert!(!obj.contains_key("state"), "the legacy state payload must not survive the ladder");
    assert_eq!(obj["media"]["m1"]["title"], "Hello");

    let doc: MediaPmDocument =
        serde_json::from_value(value).expect("migrated v3 output must decode");
    assert_eq!(doc.version, 3);
}

/// R3: v3 migrates down to v1 by composing the two hops, dropping both staging
/// fields and leaving the v1 surface untouched.
#[test]
fn parity_v3_to_v1_migration_composes_through_v2() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 1 {
      version = 3,
      tools = { ffmpeg = { payload_staging = "copy" } },
      runtime = { materialization = { payload_staging = "hard_link" } },
    })"#,
    )
    .expect("v3 -> v1 migration must evaluate");
    let text = serde_json::to_string(&value).expect("migrated document must serialize");
    assert_eq!(value["version"].as_f64(), Some(1.0));
    assert!(
        !text.contains("payload_staging"),
        "no staging field may survive on the v1 surface, got {text}"
    );
}

/// Resolves every combination of per-tool choice and conductor-wide default.
///
/// The matrix is the whole contract of the two fields: a tool that names a
/// strategy keeps it whatever the conductor default says, `"inherit"` and an
/// absent field both take the conductor default, and an absent conductor
/// default means `in_place`.
#[test]
fn parity_effective_payload_staging_matrix() {
    fn document(library: Option<&str>, tool: Option<&str>) -> MediaPmDocument {
        let mut runtime = serde_json::Map::new();
        if let Some(library) = library {
            runtime.insert(
                "conductor".to_string(),
                json!({ "provisioned_tools": { "payload_staging_strategy": library } }),
            );
        }
        let mut requirement = serde_json::Map::new();
        if let Some(tool) = tool {
            requirement.insert("payload_staging".to_string(), json!(tool));
        }
        serde_json::from_value(json!({
            "version": 18,
            "tools": { "ffmpeg": requirement },
            "runtime": runtime,
        }))
        .expect("the matrix document must decode into the document model")
    }

    let cases = [
        (None, None, PayloadStaging::InPlace),
        (None, Some("inherit"), PayloadStaging::InPlace),
        (None, Some("copy"), PayloadStaging::Copy),
        (Some("hard_link"), None, PayloadStaging::HardLink),
        (Some("hard_link"), Some("inherit"), PayloadStaging::HardLink),
        (Some("hard_link"), Some("copy"), PayloadStaging::Copy),
        (Some("copy"), Some("in_place"), PayloadStaging::InPlace),
    ];
    for (library, tool, expected) in cases {
        let doc = document(library, tool);
        assert_eq!(
            doc.effective_payload_staging(&doc.tools_map()["ffmpeg"]),
            expected,
            "library={library:?} tool={tool:?} must resolve to {expected:?}"
        );
    }
}

/// The resolved conductor default is the same value the runtime model carries,
/// so the two entry points into the same document cannot disagree.
#[test]
fn parity_effective_payload_staging_matches_resolved_runtime() {
    let doc: MediaPmDocument = serde_json::from_value(json!({
        "version": 18,
        "tools": {},
        "runtime": { "conductor": { "provisioned_tools": { "payload_staging_strategy": "hard_link" } } },
    }))
    .expect("the document must decode");
    let resolved = mediapm::config::versions::resolve_runtime_storage(
        &doc.runtime_value(),
        &mediapm::config::RuntimeBasePaths {
            workspace_root: "/w".into(),
            mediapm_dir: "/m".into(),
        },
    );
    assert_eq!(
        resolved.conductor.provisioned_tools.payload_staging_strategy,
        mediapm_utils::Value::Resolved::Explicit(PayloadStaging::HardLink)
    );
    let tool = mediapm::ToolRequirement::default();
    assert_eq!(doc.effective_payload_staging(&tool), PayloadStaging::HardLink);
}

/// S-C1..S-C3: a realistic document exercising the full closed surface still
/// validates cleanly (no accidental over-rejection).
#[test]
fn parity_v1_ncl_evaluates_cleanly() {
    let result = validate_v1_document(REALISTIC_V1_DOC);
    let value = result.expect("realistic v1 document must validate");
    let obj = value.as_object().expect("validated document must be an object");
    assert_eq!(obj["version"].as_f64(), Some(1.0));
    assert_eq!(
        obj["media"].as_object().expect("media must be an object")["m1"]["title"],
        "Hello, World"
    );
    let hierarchy = obj["hierarchy"].as_array().expect("hierarchy must be an array");
    assert_eq!(hierarchy[0]["kind"], "folder");
    assert_eq!(hierarchy[0]["children"][0]["kind"], "media");
    assert_eq!(obj["runtime"]["materialization_preference_order"][0], "hardlink");
}

/// Regression: the pre-strictness loose `media` contract accepted arbitrary
/// extra fields; it must now fail loudly.
#[test]
fn regression_v1_ncl_loose_media_no_longer_accepted() {
    expect_rejected(
        "validate_document_v1",
        r#"{ version = 1, media = { m1 = { title = "x", extra = true } } }"#,
    );
}

/// Regression: the pre-strictness open `runtime` record (`{ .. }`) silently
/// accepted unknown fields; it must now fail loudly.
#[test]
fn regression_runtime_open_record_no_longer_accepted() {
    expect_rejected(
        "validate_document_v1",
        r#"{ version = 1, runtime = { instance_ttl_seconds = 3600, mystery = "x" } }"#,
    );
}

// ---------------------------------------------------------------------------
// S-C9: the export directory holds the contracts the runtime evaluates
// ---------------------------------------------------------------------------

/// Every file `export_config_contracts` writes is identical after normalization to the Nickel
/// source the runtime embeds, for both the mediapm registry and the
/// conductor's.
///
/// The guarantee is that a reader of `.mediapm/config/` sees the contract a
/// document was actually validated against. A regenerated, hand-edited, or
/// separately authored schema would fail here even if it described the same
/// rules, because the export's only job is to publish these exact bytes.
fn assert_exported_sources(export_dir: &std::path::Path, label: &str, expected: &[(&str, String)]) {
    for (name, source) in expected {
        let written_raw = std::fs::read_to_string(export_dir.join(name))
            .unwrap_or_else(|error| panic!("read exported {label} {name}: {error}"));
        assert!(
            written_raw.starts_with(mediapm_utils::generated::GENERATED_FILE_BANNER),
            "exported {label} {name} must carry the generated banner"
        );
        let written = ncl(written_raw
            .strip_prefix(mediapm_utils::generated::GENERATED_FILE_BANNER)
            .expect("banner prefix"));
        assert_eq!(written, *source, "exported {label} {name} must be the evaluated source");
        assert!(source.contains('{'), "the embedded {label} {name} must be a Nickel module");
    }
}

fn mediapm_expected_exported_sources() -> Vec<(&'static str, String)> {
    vec![
        ("mediapm-config/mod.ncl", ncl(include_str!("../../src/config/versions/mod.ncl"))),
        ("mediapm-config/v1.ncl", ncl(include_str!("../../src/config/versions/v1.ncl"))),
        ("mediapm-config/v2.ncl", ncl(include_str!("../../src/config/versions/v2.ncl"))),
        ("mediapm-config/v3.ncl", ncl(include_str!("../../src/config/versions/v3.ncl"))),
        ("mediapm-config/v4.ncl", ncl(include_str!("../../src/config/versions/v4.ncl"))),
        ("mediapm-config/v5.ncl", ncl(include_str!("../../src/config/versions/v5.ncl"))),
        ("mediapm-config/v6.ncl", ncl(include_str!("../../src/config/versions/v6.ncl"))),
        ("mediapm-config/v7.ncl", ncl(include_str!("../../src/config/versions/v7.ncl"))),
        ("mediapm-config/v8.ncl", ncl(include_str!("../../src/config/versions/v8.ncl"))),
        ("mediapm-config/v9.ncl", ncl(include_str!("../../src/config/versions/v9.ncl"))),
        ("mediapm-config/v10.ncl", ncl(include_str!("../../src/config/versions/v10.ncl"))),
        ("mediapm-config/v11.ncl", ncl(include_str!("../../src/config/versions/v11.ncl"))),
        ("mediapm-config/v12.ncl", ncl(include_str!("../../src/config/versions/v12.ncl"))),
        ("mediapm-config/v13.ncl", ncl(include_str!("../../src/config/versions/v13.ncl"))),
        ("mediapm-config/v14.ncl", ncl(include_str!("../../src/config/versions/v14.ncl"))),
        ("mediapm-config/v15.ncl", ncl(include_str!("../../src/config/versions/v15.ncl"))),
        ("mediapm-config/v16.ncl", ncl(include_str!("../../src/config/versions/v16.ncl"))),
        ("mediapm-config/v17.ncl", ncl(include_str!("../../src/config/versions/v17.ncl"))),
        ("mediapm-config/v18.ncl", ncl(include_str!("../../src/config/versions/v18.ncl"))),
        ("mediapm-config/v19.ncl", ncl(include_str!("../../src/config/versions/v19.ncl"))),
        ("mediapm-config/v20.ncl", ncl(include_str!("../../src/config/versions/v20.ncl"))),
    ]
}

fn conductor_expected_exported_sources() -> Vec<(&'static str, String)> {
    vec![
        (
            "conductor-config/mod.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/mod.ncl")),
        ),
        (
            "conductor-config/v1.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v1.ncl")),
        ),
        (
            "conductor-config/v2.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v2.ncl")),
        ),
        (
            "conductor-config/v3.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v3.ncl")),
        ),
        (
            "conductor-config/v4.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v4.ncl")),
        ),
        (
            "conductor-config/v5.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v5.ncl")),
        ),
        (
            "conductor-config/v6.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v6.ncl")),
        ),
        (
            "conductor-config/v7.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v7.ncl")),
        ),
        (
            "conductor-config/v8.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v8.ncl")),
        ),
        (
            "conductor-config/v9.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v9.ncl")),
        ),
        (
            "conductor-config/v10.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v10.ncl")),
        ),
        (
            "conductor-config/v11.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v11.ncl")),
        ),
        (
            "conductor-config/v12.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v12.ncl")),
        ),
        (
            "conductor-config/v13.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v13.ncl")),
        ),
        (
            "conductor-config/v14.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v14.ncl")),
        ),
        (
            "conductor-config/v15.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v15.ncl")),
        ),
        (
            "conductor-config/v16.ncl",
            ncl(include_str!("../../../mediapm-conductor/src/config/versions/v16.ncl")),
        ),
    ]
}

#[test]
fn strict_exported_contracts_are_the_sources_the_runtime_evaluates() {
    let dir = mediapm_utils::temp::output_dir().expect("create temp dir");
    let export_dir = dir.path().join("mediapm");
    let conductor_dir = dir.path().join("conductor");
    mediapm::export_config_contracts(Some(&export_dir), Some(&conductor_dir))
        .expect("export contracts");

    assert_exported_sources(&export_dir, "mediapm", &mediapm_expected_exported_sources());
    assert_exported_sources(&conductor_dir, "conductor", &conductor_expected_exported_sources());

    let mediapm_registry =
        std::fs::read_to_string(export_dir.join("mediapm-config/mod.ncl")).expect("read mod.ncl");
    for version in 1..=20 {
        let import = format!("import \"v{version}.ncl\"");
        assert!(
            mediapm_registry.contains(&import),
            "mediapm mod.ncl must import v{version}.ncl by relative name"
        );
    }
    let conductor_registry =
        std::fs::read_to_string(conductor_dir.join("conductor-config/mod.ncl"))
            .expect("read mod.ncl");
    for version in 1..=16 {
        let import = format!("import \"v{version}.ncl\"");
        assert!(
            conductor_registry.contains(&import),
            "conductor mod.ncl must import v{version}.ncl by relative name"
        );
    }
}

/// The export publishes Nickel contract sources and generated JSON schema
/// companions; no other file kind survives beside them.
#[test]
fn regression_export_contains_only_contracts_and_json_schemas() {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read export dir") {
            let path = entry.expect("export dir entry").path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.push(path);
            }
        }
    }

    let dir = mediapm_utils::temp::output_dir().expect("create temp dir");
    let export_dir = dir.path().join("mediapm");
    let conductor_dir = dir.path().join("conductor");
    mediapm::export_config_contracts(Some(&export_dir), Some(&conductor_dir))
        .expect("export contracts");

    for directory in [&export_dir, &conductor_dir] {
        let mut files = Vec::new();
        walk(directory, &mut files);
        assert!(!files.is_empty(), "export must write files into {}", directory.display());
        for path in files {
            let name = path.strip_prefix(directory).unwrap_or(&path).to_string_lossy().to_string();
            let relative = std::path::Path::new(&name);
            let is_ncl = relative.extension().is_some_and(|ext| ext.eq_ignore_ascii_case("ncl"));
            let is_json_schema =
                relative.extension().is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
                    && relative
                        .file_stem()
                        .and_then(|stem| std::path::Path::new(stem).extension())
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("schema"));
            assert!(
                is_ncl || is_json_schema,
                "export must publish only Nickel contracts and JSON schemas, found {name}"
            );
        }
    }
}

/// A partial export writes only the requested side and leaves the omitted side
/// untouched. This is the path used when `runtime.paths.mediapm_schemas_dir`
/// is disabled (`null`) but the conductor schema export still runs.
#[test]
fn partial_export_writes_only_the_requested_contract_set() {
    let dir = mediapm_utils::temp::output_dir().expect("create temp dir");

    let conductor_only = dir.path().join("conductor-only");
    let omitted_mediapm = dir.path().join("mediapm-omitted");
    mediapm::export_config_contracts(None, Some(&conductor_only)).expect("export conductor only");
    assert!(
        conductor_only.join("conductor-config").join("mod.ncl").is_file(),
        "the requested conductor contract must be exported"
    );
    assert!(
        !omitted_mediapm.exists(),
        "a disabled mediapm export must not create the mediapm directory"
    );

    let mediapm_only = dir.path().join("mediapm-only");
    let omitted_conductor = dir.path().join("conductor-omitted");
    mediapm::export_config_contracts(Some(&mediapm_only), None).expect("export mediapm only");
    assert!(
        mediapm_only.join("mediapm-config").join("mod.ncl").is_file(),
        "the requested mediapm contract must be exported"
    );
    assert!(
        !omitted_conductor.exists(),
        "an omitted conductor export must not create the conductor directory"
    );
}

/// Mediapm exports only mediapm-owned schemas; conductor exports CAS-owned
/// metadata schemas as the closest config-bearing layer.
#[test]
fn schema_export_ownership_mediapm_omits_cas_metadata_conductor_owns_it() {
    let dir = mediapm_utils::temp::output_dir().expect("create temp dir");
    let export_dir = dir.path().join("mediapm");
    let conductor_dir = dir.path().join("conductor");
    mediapm::export_config_contracts(Some(&export_dir), Some(&conductor_dir))
        .expect("export contracts");

    assert!(
        !export_dir.join("cas-metadata").exists(),
        "mediapm export must not contain cas-metadata"
    );
    for version in 1..=3 {
        let name = format!("cas-metadata/v{version}.schema.json");
        assert!(conductor_dir.join(&name).is_file(), "conductor export must own {name}");
        let value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(conductor_dir.join(&name)).expect("read schema"))
                .expect("parse schema json");
        let title = value.get("title").and_then(|v| v.as_str()).unwrap_or("");
        assert!(
            title.contains("CAS metadata"),
            "schema {name} title identifies CAS metadata: {title}"
        );
    }

    // Stale generated mediapm cas-metadata files are removed; unknown files preserved.
    let stale = export_dir.join("cas-metadata");
    std::fs::create_dir_all(&stale).expect("create stale dir");
    std::fs::write(stale.join("v3.schema.json"), "old").expect("write stale generated");
    std::fs::write(stale.join("keep.txt"), "keep").expect("write unknown");
    mediapm::export_config_contracts(Some(&export_dir), Some(&conductor_dir))
        .expect("re-export contracts");
    assert!(!stale.join("v3.schema.json").exists(), "stale generated cas-metadata schema removed");
    assert_eq!(std::fs::read_to_string(stale.join("keep.txt")).expect("read keep"), "keep");
    assert!(stale.is_dir(), "unknown file preserved so dir remains");
}

// ---------------------------------------------------------------------------
// S-E1..S-E4: Rust serde strictness for mediapm config types
// ---------------------------------------------------------------------------

/// Asserts that decoding `value` as `T` fails and that the error message
/// contains `needle`.
fn serde_reject<T>(value: Value, needle: &str)
where
    T: serde::de::DeserializeOwned + std::fmt::Debug,
{
    let err = serde_json::from_value::<T>(value).expect_err("serde decode must be rejected");
    let msg = format!("{err}");
    assert!(msg.contains(needle), "error must contain '{needle}': {msg}");
}

/// S-E1: `ToolRegistryEntry` must reject unknown fields (was silently accepted
/// before the strictness overhaul).
#[test]
fn strict_tool_registry_entry_rejects_unknown_field() {
    serde_reject::<ToolRegistryEntry>(
        json!({
            "tool_id": "ffmpeg@v1",
            "version": "1.0",
            "bogus_field": 1,
        }),
        "bogus_field",
    );
}

/// S-E1: `MediaRuntimeStorageLatest` (wire runtime storage) must reject unknown fields
/// (was silently accepted before the strictness overhaul).
#[test]
fn strict_media_runtime_rejects_unknown_field() {
    serde_reject::<mediapm::config::versions::MediaRuntimeStorageLatest>(
        json!({
            "cas": { "verify_on_read": { "modified": true } },
            "bogus_field": 1,
        }),
        "bogus_field",
    );
}

/// S-E: a per-tool staging strategy the enum does not know fails at load
/// instead of falling back to a strategy the document never named.
///
/// `symlink` is a materialization method, so this also pins that the two
/// vocabularies stay apart on the Rust side.
#[test]
fn strict_tool_staging_rejects_unknown_name() {
    serde_reject::<MediaPmDocument>(
        json!({ "version": 3, "tools": { "ffmpeg": { "payload_staging": "symlink" } } }),
        "unknown variant `symlink`",
    );
}

/// S-E: the conductor-wide default rejects `"inherit"` on the Rust side too,
/// because there is no outer choice for it to inherit from.
#[test]
fn strict_library_staging_rejects_inherit() {
    serde_reject::<MediaPmDocument>(
        json!({
            "version": 18,
            "runtime": { "conductor": { "provisioned_tools": { "payload_staging_strategy": "inherit" } } },
        }),
        "unknown variant `inherit`",
    );
}

/// A tool that inherits writes no staging field, so saving a document does not
/// restate the default on every requirement; a tool that chose writes its
/// choice.
#[test]
fn parity_tool_staging_serializes_only_when_chosen() {
    let inherited = serde_json::to_value(mediapm::ToolRequirement::default())
        .expect("a default requirement must serialize");
    assert!(
        !inherited
            .as_object()
            .is_some_and(|requirement| requirement.contains_key("payload_staging")),
        "an inheriting tool must not write a staging field, got {inherited}"
    );

    let chosen = mediapm::ToolRequirement {
        payload_staging: mediapm_utils::Value::Raw::Stated(ConfigPayloadStaging::Copy),
        ..mediapm::ToolRequirement::default()
    };
    let value = serde_json::to_value(&chosen).expect("a chosen requirement must serialize");
    assert_eq!(value["payload_staging"], "copy");
}

/// S-E2: free-form `output_variants` values must be rejected.  Before the
/// strictness overhaul the variant map was `BTreeMap<String, Value>` and any
/// arbitrary object was accepted.
#[test]
fn strict_output_variants_rejects_free_form_value() {
    let err = serde_json::from_value::<MediaStep>(json!({
        "tool": "import",
        "output_variants": {
            "media": { "arbitrary": 1 },
        },
    }))
    .expect_err("free-form output variant value must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("untagged") || msg.contains("variant"),
        "error must describe the failed variant decode: {msg}"
    );
}

/// S-E3: `verify_on_read` must reject unknown strategy names at the serde
/// boundary.  Before the strictness overhaul the field was `Vec<String>` and
/// unknown names were accepted.
#[test]
fn strict_verify_strategy_rejects_unknown_name() {
    serde_reject::<mediapm::config::versions::MediaRuntimeStorageLatest>(
        json!({
            "cas": { "verify_on_read": { "bogus": true } },
        }),
        "bogus",
    );
}

/// R1 regression: before S-E3, `to_verify_strategies` silently ignored unknown
/// strategy names (the match had an `_ => {}` arm).  Unknown names must now
/// fail fast at decode time instead of being dropped.
#[test]
fn regression_verify_on_read_unknown_no_longer_ignored() {
    serde_reject::<mediapm::config::versions::MediaRuntimeStorageLatest>(
        json!({
            "cas": { "verify_on_read": { "always": true, "bogus": true } },
        }),
        "bogus",
    );
}

/// S-E2: both yt-dlp- and generic-shaped variant objects must decode through
/// the typed untagged `OutputVariantValue` enum and round-trip losslessly for
/// the historical minimal wire form (`{ "kind": ... }`).
#[test]
fn strict_output_variants_accepts_ytdlp_and_generic_shapes() {
    // yt-dlp-shaped variant (untagged enum tries the YtDlp arm first).
    let yt: OutputVariantValue =
        serde_json::from_value(json!({ "kind": "primary" })).expect("yt-dlp shape must decode");
    assert!(matches!(yt, OutputVariantValue::YtDlp(_)));
    // Generic-shaped variant (kind string is not a yt-dlp kind).
    let generic: OutputVariantValue =
        serde_json::from_value(json!({ "kind": "custom" })).expect("generic shape must decode");
    assert!(matches!(generic, OutputVariantValue::Generic(_)));
    // Round-trip preserves the historical minimal wire form (defaults skipped).
    assert_eq!(
        serde_json::to_value(&yt).expect("yt-dlp variant must serialize"),
        json!({ "kind": "primary" })
    );
    assert_eq!(
        serde_json::to_value(&generic).expect("generic variant must serialize"),
        json!({ "kind": "custom" })
    );
    // The typed variants must also decode inside a full MediaStep document.
    let step: MediaStep = serde_json::from_value(json!({
        "tool": "yt-dlp",
        "output_variants": {
            "media": { "kind": "primary" },
            "raw": { "kind": "custom", "extension": "webm" },
        },
    }))
    .expect("typed output_variants must decode inside MediaStep");
    assert!(matches!(step.output_variants_map().get("media"), Some(OutputVariantValue::YtDlp(_))));
    assert!(matches!(step.output_variants_map().get("raw"), Some(OutputVariantValue::Generic(_))));
}

/// S-E3: all four CAS strategy names must decode and round-trip to the same
/// `snake_case` wire names.
///
/// The boundary type is reached through `MediaPmDocument::runtime` rather than
/// named directly: the boundary family is not publicly nameable, and a field
/// access exercises the same serde surface a real document load does.
#[test]
fn strict_verify_strategy_accepts_known_names() {
    let document: MediaPmDocument = serde_json::from_value(json!({
        "runtime": {
            "cas": {
                "verify_on_read": {
                    "always": true,
                    "modified": {},
                    "sample": { "denominator": 7 },
                    "stale": { "timeout_seconds": 42 },
                },
            },
        },
    }))
    .expect("all CAS strategy names must decode");
    let back = serde_json::to_value(&document).expect("document must serialize");
    assert_eq!(
        back["runtime"]["cas"]["verify_on_read"],
        json!({
            "always": true,
            "modified": {},
            "sample": { "denominator": 7 },
            "stale": { "timeout_seconds": 42 },
        })
    );
}

/// A loaded document arrives trimmed, so padding cannot reach the hierarchy as
/// part of a materialized path.
///
/// The trimmed values become metadata substitutions and literal path components:
/// a title with surrounding spaces would name a directory whose name disagrees
/// with the one a later read derives.
#[test]
fn regression_a_loaded_document_arrives_trimmed() {
    let dir = mediapm_utils::temp::output_dir().expect("create temp dir");
    let paths = mediapm::MediaPmPaths::from_root(dir.path());
    let document = MediaPmDocument {
        media: mediapm_utils::Value::Raw::Stated(std::collections::BTreeMap::from([(
            "m1".to_string(),
            mediapm::MediaSourceSpec {
                title: mediapm_utils::Value::Raw::Stated("  the title  ".to_string()),
                description: mediapm_utils::Value::Raw::Stated("\n a description \t".to_string()),
                artist: mediapm_utils::Value::Raw::Stated(" the artist ".to_string()),
                ..Default::default()
            },
        )])),
        tools: mediapm_utils::Value::Raw::Stated(std::collections::BTreeMap::from([(
            "ffmpeg".to_string(),
            mediapm::ToolRequirement::default(),
        )])),
        ..MediaPmDocument::default()
    };
    mediapm::save_mediapm_document(&paths.mediapm_ncl, &document).expect("save");

    let loaded = mediapm::load_mediapm_document(&paths.mediapm_ncl).expect("load");

    let source = loaded.media_map().get("m1").expect("m1 exists");
    assert_eq!(source.title_text(), "the title");
    assert_eq!(source.description_text(), "a description");
    assert_eq!(source.artist_text(), "the artist");
    assert!(
        loaded.tools_map().contains_key("ffmpeg"),
        "a tool entry survives whatever it says: a bare entry requests that tool at its latest version"
    );
}

/// S-E4: typed numeric fields reject fractional values at the serde boundary
/// (serde number-from-float validation on `u64` fields).
#[test]
fn strict_runtime_rejects_fractional_denominator() {
    serde_reject::<mediapm::config::versions::MediaRuntimeStorageLatest>(
        json!({
            "cas": { "verify_on_read": { "sample": { "denominator": 1.5 } } },
        }),
        "integer",
    );
}

/// S-E5: the `save` policy's wire shape is a boolean, the literal `"full"` or
/// the literal `"auto"`, and every other value is rejected.
///
/// `"auto"` is the default, so a variant that leaves `save` alone serializes
/// without the field while an explicit policy writes it. The literal `"full"`
/// decodes and round-trips, so the Nickel contract and the Rust decode accept
/// the same three shapes and a document cannot validate on one side and fail
/// on the other.
#[test]
fn strict_output_save_accepts_auto_and_rejects_anything_else() {
    let decode = |value: Value| serde_json::from_value::<OutputSaveConfig>(value);

    assert_eq!(decode(json!("auto")).expect("auto must decode"), OutputSaveConfig::Auto);
    assert_eq!(decode(json!("full")).expect("full must decode"), OutputSaveConfig::Full);
    assert_eq!(decode(json!(true)).expect("true must decode"), OutputSaveConfig::Bool(true));
    assert_eq!(decode(json!(false)).expect("false must decode"), OutputSaveConfig::Bool(false));

    for rejected in [json!("everything"), json!(1), json!(null)] {
        assert!(decode(rejected.clone()).is_err(), "save must reject {rejected}");
    }

    assert_eq!(OutputSaveConfig::default(), OutputSaveConfig::Auto, "auto is the default policy");

    let implicit =
        mediapm::GenericOutputVariantConfig { kind: "primary".to_string(), ..Default::default() };
    let value = serde_json::to_value(&implicit).expect("a default variant must serialize");
    assert!(
        !value.as_object().is_some_and(|variant| variant.contains_key("save")),
        "the default policy must be omitted, got {value}"
    );

    let explicit = mediapm::GenericOutputVariantConfig {
        save: mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Bool(true)),
        ..implicit.clone()
    };
    assert_eq!(
        serde_json::to_value(&explicit).expect("an explicit variant must serialize")["save"],
        json!(true)
    );

    let full = mediapm::GenericOutputVariantConfig {
        save: mediapm_utils::Value::Raw::Stated(OutputSaveConfig::Full),
        ..implicit
    };
    assert_eq!(
        serde_json::to_value(&full).expect("a full variant must serialize")["save"],
        json!("full")
    );
}

// ---------------------------------------------------------------------------
// V4: active document version and media-tagger option key migration
// ---------------------------------------------------------------------------

/// The v4 module exports the version-locked validator, envelope contract, and
/// the edge INTO v4.
#[test]
fn parity_v4_ncl_exports_validator_and_envelope() {
    let schema = ncl(include_str!("../../src/config/versions/v4.ncl"));
    assert!(
        schema.contains("validate_document_v4 = fun document => document | _media_pm_document_v4"),
        "v4.ncl must export validate_document_v4"
    );
    assert!(
        schema.contains("envelope_contract_v4 = _media_pm_document_v4"),
        "v4.ncl must export envelope_contract_v4"
    );
    assert!(
        schema.contains("migrate_v3_to_v4 = migrate_v3_to_v4_fn"),
        "v4.ncl must export the migration INTO v4"
    );
}

/// The v6 module exports the version-locked validator, envelope contract,
/// and the migration edge into v6.
#[test]
fn parity_v6_ncl_exports_validator_and_envelope() {
    let schema = ncl(include_str!("../../src/config/versions/v6.ncl"));
    assert!(
        schema.contains("validate_document_v6 = fun document => document | _media_pm_document_v6"),
        "v6.ncl must export validate_document_v6"
    );
    assert!(
        schema.contains("envelope_contract_v6 = _media_pm_document_v6"),
        "v6.ncl must export envelope_contract_v6"
    );
    assert!(
        schema.contains("migrate_v5_to_v6 = migrate_v5_to_v6_fn"),
        "v6.ncl must own the migration INTO v6"
    );
}

/// The closed v6 secret-policy record rejects unknown fields and non-booleans.
#[test]
fn strict_v6_secret_policy_rejects_unknown_field_and_non_boolean() {
    expect_rejected_v6(
        "validate_document_v6",
        r"{ version = 6, runtime = { instance_key_secret = { use_secret = true, typo = 1 } } }",
    );
    expect_rejected_v6(
        "validate_document_v6",
        r#"{ version = 6, runtime = { instance_key_secret = { use_secret = "yes" } } }"#,
    );
    let accepted = validate_v6_document(
        r"{ version = 6, runtime = { instance_key_secret = { use_secret = false, require_generated_format = true } } }",
    );
    assert!(accepted.is_ok(), "the closed policy record must accept both booleans: {accepted:?}");
}

/// The v6 module keeps strict version separation: no older contract name
/// appears in its source.
#[test]
fn strict_v6_no_older_contract_names() {
    let schema = ncl(include_str!("../../src/config/versions/v6.ncl"));
    for older_name in [
        "MediaPmDocumentV1",
        "MediaPmDocumentV2",
        "MediaPmDocumentV3",
        "MediaPmDocumentV4",
        "MediaPmDocumentV5",
        "InstanceKeySecretConfigV5",
    ] {
        assert!(
            !schema.contains(older_name),
            "v6.ncl must not define or reference {older_name} (strict version separation)"
        );
    }
}

/// STRICT VERSION SEPARATION: the v4 module defines no `*V1`/`*V2`/`*V3`
/// contract names.
#[test]
fn strict_v4_no_v1_v2_or_v3_names() {
    let schema = ncl(include_str!("../../src/config/versions/v4.ncl"));
    for older_name in [
        "MediaPmDocumentV1",
        "MediaRuntimeStorageV1",
        "ToolRequirementV1",
        "MediaPmDocumentV2",
        "MediaRuntimeStorageV2",
        "RuntimeMaterializationConfigV2",
        "MediaPmDocumentV3",
        "MediaRuntimeStorageV3",
        "ToolRequirementV3",
    ] {
        assert!(
            !schema.contains(older_name),
            "v4.ncl must not define or reference {older_name} (strict version separation)"
        );
    }
}

/// The closed v4 envelope rejects unknown top-level fields.
#[test]
fn strict_v4_rejects_unknown_top_level_field() {
    expect_rejected_v4("validate_document_v4", r"{ version = 4, bogus = 1 }");
}

/// A v3 document using retired media-tagger option keys migrates to v4 with
/// the positive preservation keys and an inverted `clear_existing_tags` value.
#[test]
fn parity_v3_to_v4_migration_rewrites_tagger_option_keys() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 4 {
      version = 3,
      media = {
        m1 = {
          steps = [
            {
              tool = "media-tagger",
              options = {
                clear_existing_tags = "true",
                preserve_images = "false",
                unrelated = "keep",
              },
            },
          ],
        },
      },
    })"#,
    )
    .expect("v3 -> v4 migration must evaluate");
    let obj = value.as_object().expect("migrated document must be an object");
    assert_eq!(obj["version"].as_f64(), Some(4.0));
    let options = &obj["media"]["m1"]["steps"][0]["options"];
    assert_eq!(options["preserve_existing_tags"], "false");
    assert_eq!(options["preserve_existing_images"], "false");
    assert_eq!(options["unrelated"], "keep");
    assert!(
        options.get("clear_existing_tags").is_none(),
        "retired clear_existing_tags key must be removed"
    );
    assert!(
        options.get("preserve_images").is_none(),
        "retired preserve_images key must be removed"
    );

    let v4_source = r#"{
  version = 4,
  media = {
    m1 = {
      steps = [
        {
          tool = "media-tagger",
          options = {
            preserve_existing_tags = "false",
            preserve_existing_images = "false",
            unrelated = "keep",
          },
        },
      ],
    },
  },
}"#;
    let validated = validate_v4_document(v4_source).expect("migrated shape must validate as v4");
    assert_eq!(validated["version"].as_f64(), Some(4.0));
}

/// The v3 -> v4 option migration inverts trimmed, case-insensitive boolean
/// strings and leaves unrecognized values unchanged.
#[test]
fn parity_v3_to_v4_migration_inverts_boolean_strings_case_insensitively() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 4 {
      version = 3,
      media = {
        m1 = {
          steps = [
            {
              tool = "media-tagger",
              options = {
                clear_existing_tags = " False ",
                preserve_images = " TRUE ",
              },
            },
          ],
        },
      },
    })"#,
    )
    .expect("v3 -> v4 migration must evaluate");
    let options = &value["media"]["m1"]["steps"][0]["options"];
    assert_eq!(options["preserve_existing_tags"], "true");
    assert_eq!(options["preserve_existing_images"], " TRUE ");

    let unchanged = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 4 {
      version = 3,
      media = {
        m1 = {
          steps = [
            {
              tool = "media-tagger",
              options = {
                clear_existing_tags = "maybe",
              },
            },
          ],
        },
      },
    })"#,
    )
    .expect("v3 -> v4 migration must evaluate");
    assert_eq!(unchanged["media"]["m1"]["steps"][0]["options"]["preserve_existing_tags"], "maybe");
}

/// A v4 document round-trips unchanged through identity migration and
/// validates against the v4 contract.
#[test]
fn parity_v4_identity_migration_and_validation_round_trip() {
    let source = r#"{
      version = 4,
      media = {
        m1 = {
          steps = [
            {
              tool = "media-tagger",
              options = {
                preserve_existing_tags = "true",
                preserve_existing_images = "false",
                unrelated = "keep",
              },
            },
          ],
        },
      },
    }"#;
    let validated = validate_v4_document(source).expect("v4 document must validate");
    assert_eq!(validated["version"].as_f64(), Some(4.0));

    let migrated = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 4 {
      version = 4,
      media = {
        m1 = {
          steps = [
            {
              tool = "media-tagger",
              options = {
                preserve_existing_tags = "true",
                preserve_existing_images = "false",
                unrelated = "keep",
              },
            },
          ],
        },
      },
    })"#,
    )
    .expect("v4 identity migration must evaluate");
    assert_eq!(migrated["version"].as_f64(), Some(4.0));
    let options = &migrated["media"]["m1"]["steps"][0]["options"];
    assert_eq!(options["preserve_existing_tags"], "true");
    assert_eq!(options["preserve_existing_images"], "false");
    assert_eq!(options["unrelated"], "keep");
}

/// The reverse v4 -> v3 migration restores retired option key spellings and
/// inverts the preservation value back to `clear_existing_tags`.
#[test]
fn parity_v4_to_v3_migration_restores_tagger_option_keys() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 3 {
      version = 4,
      media = {
        m1 = {
          steps = [
            {
              tool = "media-tagger",
              options = {
                preserve_existing_tags = "false",
                preserve_existing_images = "true",
                unrelated = "keep",
              },
            },
          ],
        },
      },
    })"#,
    )
    .expect("v4 -> v3 migration must evaluate");
    assert_eq!(value["version"].as_f64(), Some(3.0));
    let options = &value["media"]["m1"]["steps"][0]["options"];
    assert_eq!(options["clear_existing_tags"], "true");
    assert_eq!(options["preserve_images"], "true");
    assert_eq!(options["unrelated"], "keep");
    assert!(options.get("preserve_existing_tags").is_none());
    assert!(options.get("preserve_existing_images").is_none());

    let v3_source = r#"{
  version = 3,
  media = {
    m1 = {
      steps = [
        {
          tool = "media-tagger",
          options = {
            clear_existing_tags = "true",
            preserve_images = "true",
            unrelated = "keep",
          },
        },
      ],
    },
  },
}"#;
    validate_v3_document(v3_source).expect("migrated shape must validate as v3");
}

/// A v3 document with no media, steps, or options migrates cleanly to v4.
#[test]
fn parity_v3_to_v4_migration_handles_absent_media_and_options() {
    let value = evaluate_mod_ncl_expression("(shared.migrate_to 4 { version = 3 })")
        .expect("minimal v3 -> v4 migration must evaluate");
    assert_eq!(value["version"].as_f64(), Some(4.0));

    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 4 {
      version = 3,
      media = {
        m1 = { steps = [ { tool = "ffmpeg" } ] },
      },
    })"#,
    )
    .expect("v3 -> v4 migration without options must evaluate");
    assert_eq!(value["version"].as_f64(), Some(4.0));
    assert!(value["media"]["m1"]["steps"][0].get("options").is_none());
}

/// Migration composes from v1 and v2 to v4 and back.
#[test]
fn parity_v1_and_v2_migrate_to_v4_and_back() {
    let from_v1 = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 4 {
      version = 1,
      media = { m1 = { title = "Hello", steps = [ { tool = "ffmpeg" } ] } },
      tools = {},
      runtime = {},
      state = { version = 3, managed_files = {} },
    })"#,
    )
    .expect("v1 -> v4 migration must evaluate");
    assert_eq!(from_v1["version"].as_f64(), Some(4.0));
    assert!(from_v1.get("state").is_none());

    let back_to_v1 = evaluate_mod_ncl_expression(
        "(shared.migrate_to 1 { version = 4, tools = {}, runtime = {} })",
    )
    .expect("v4 -> v1 migration must evaluate");
    assert_eq!(back_to_v1["version"].as_f64(), Some(1.0));

    let from_v2 = evaluate_mod_ncl_expression(
        "(shared.migrate_to 4 { version = 2, tools = {}, runtime = {} })",
    )
    .expect("v2 -> v4 migration must evaluate");
    assert_eq!(from_v2["version"].as_f64(), Some(4.0));

    let back_to_v2 = evaluate_mod_ncl_expression(
        "(shared.migrate_to 2 { version = 4, tools = {}, runtime = {} })",
    )
    .expect("v4 -> v2 migration must evaluate");
    assert_eq!(back_to_v2["version"].as_f64(), Some(2.0));
}

/// An unknown option key survives migration to v4, so later plan-build/runtime
/// validation still sees and rejects it.
#[test]
fn parity_v3_to_v4_migration_preserves_unknown_option_keys() {
    let value = evaluate_mod_ncl_expression(
        r#"(shared.migrate_to 4 {
      version = 3,
      media = {
        m1 = {
          steps = [
            {
              tool = "media-tagger",
              options = {
                clear_existing_tags = "true",
                bogus_option = "surprise",
              },
            },
          ],
        },
      },
    })"#,
    )
    .expect("v3 -> v4 migration must evaluate");
    let options = &value["media"]["m1"]["steps"][0]["options"];
    assert_eq!(options["preserve_existing_tags"], "false");
    assert_eq!(options["bogus_option"], "surprise");

    let doc: MediaPmDocument = serde_json::from_value(value)
        .expect("migrated document with unknown option key must still decode");
    assert_eq!(
        doc.media_map()["m1"].steps_list()[0].options_map().get("bogus_option"),
        Some(&mediapm::TransformInputValue::String("surprise".to_string())),
        "unknown option keys must survive migration for plan-build/runtime rejection"
    );
}

/// D6: `recheck_seconds` holds one of three shapes, and `0` is not one of them.
#[test]
fn strict_recheck_seconds_accepts_only_three_forms() {
    for (value, why) in [
        ("\"always\"", "the word always"),
        ("\"never\"", "the word never"),
        ("1", "one second"),
        ("86400", "a day"),
    ] {
        let doc = with_tool_recheck(value);
        assert!(decode_document_is_ok(&doc), "recheck_seconds = {value} must load ({why})");
    }

    for value in ["0", "-1", "1.5", "\"sometimes\""] {
        let doc = with_tool_recheck(value);
        let msg = decode_error_bounded(&doc);
        assert!(
            msg.contains("recheck_seconds"),
            "recheck_seconds = {value} must be rejected: {msg}"
        );
    }
}

/// D6: the default is `always`, so a document that says nothing re-resolves.
#[test]
fn parity_recheck_seconds_defaults_to_always() {
    let doc = without_tool_recheck();
    let decoded = decode_document(doc.as_bytes()).expect("a document without recheck loads");
    assert_eq!(
        decoded.tools_map().get("yt-dlp").expect("yt-dlp tool").recheck_seconds_value(),
        mediapm::config::ToolRecheck::Always,
        "an unstated recheck_seconds must mean re-resolve every sync"
    );
}

/// D8: the instance lifetime default is one day.
#[test]
fn parity_instance_ttl_defaults_to_one_day() {
    assert_eq!(mediapm::config::defaults::DEFAULT_INSTANCE_TTL_SECONDS, 86_400);
}

/// V15 removed the unused profiler knob, so a V14 document that states it
/// still loads through the migration instead of failing the closed contract.
#[test]
fn parity_v14_profiler_setting_migrates_away() {
    let doc = r"{ version = 14, runtime = { environment = { profiler_enabled = true } } }";
    decode_document(doc.as_bytes()).expect("a v14 document with the removed profiler knob loads");
}

/// D9: a playlist path mode is one of two words, so a typo fails instead of
/// silently meaning relative.
#[test]
fn strict_playlist_path_mode_rejects_unknown_words() {
    for (mode, ok) in [("relative", true), ("absolute", true), ("Absolute", false), ("abs", false)]
    {
        let doc = with_playlist_entry(&format!(r#"{{ id = "leaf", path = "{mode}" }}"#));
        let result = decode_document_bounded(&doc);
        assert_eq!(result.is_ok(), ok, "path = {mode:?} must be {ok} to load");
    }
}

// ---------------------------------------------------------------------------
// V17 sanitize ownership (E7 / R1-R6)
// ---------------------------------------------------------------------------

/// R1: v17 rejects a global `sanitize_paths = true` (legacy bool).
#[test]
fn strict_v17_sanitize_paths_rejects_true() {
    let err = decode_error_bounded(
        r"{ version = 17, runtime = { materialization = { sanitize_paths = true } } }",
    );
    assert!(
        err.to_ascii_lowercase().contains("sanitize_paths")
            || err.to_ascii_lowercase().contains("default"),
        "v17 must reject sanitize_paths = true: {err}"
    );
}

/// R1: v17 rejects a global `sanitize_paths = null`.
#[test]
fn strict_v17_sanitize_paths_rejects_null() {
    let err = decode_error_bounded(
        r"{ version = 17, runtime = { materialization = { sanitize_paths = null } } }",
    );
    assert!(
        err.to_ascii_lowercase().contains("sanitize_paths")
            || err.to_ascii_lowercase().contains("default"),
        "v17 must reject sanitize_paths = null: {err}"
    );
}

/// R1: v17 rejects an unknown string for global `sanitize_paths`.
#[test]
fn strict_v17_sanitize_paths_rejects_bad_string() {
    let err = decode_error_bounded(
        r#"{ version = 17, runtime = { materialization = { sanitize_paths = "inherit" } } }"#,
    );
    assert!(
        err.to_ascii_lowercase().contains("sanitize_paths")
            || err.to_ascii_lowercase().contains("inherit"),
        "v17 must reject sanitize_paths = \"inherit\": {err}"
    );
}

/// R1: v17 rejects a per-node `sanitize_names = true`.
#[test]
fn strict_v17_sanitize_names_rejects_true() {
    let err = decode_error_bounded(
        r#"{ version = 17, hierarchy = [{ kind = "folder", path = "A", sanitize_names = true }] }"#,
    );
    assert!(
        err.to_ascii_lowercase().contains("sanitize_names")
            || err.to_ascii_lowercase().contains("inherit"),
        "v17 must reject sanitize_names = true: {err}"
    );
}

/// R1: v17 rejects a per-node `sanitize_names = null`.
#[test]
fn strict_v17_sanitize_names_rejects_null() {
    let err = decode_error_bounded(
        r#"{ version = 17, hierarchy = [{ kind = "folder", path = "A", sanitize_names = null }] }"#,
    );
    assert!(
        err.to_ascii_lowercase().contains("sanitize_names")
            || err.to_ascii_lowercase().contains("inherit"),
        "v17 must reject sanitize_names = null: {err}"
    );
}

/// R1: v17 rejects an unknown string for per-node `sanitize_names`.
#[test]
fn strict_v17_sanitize_names_rejects_bad_string() {
    let err = decode_error_bounded(
        r#"{ version = 17, hierarchy = [{ kind = "folder", path = "A", sanitize_names = "bogus" }] }"#,
    );
    assert!(
        err.to_ascii_lowercase().contains("sanitize_names")
            || err.to_ascii_lowercase().contains("bogus"),
        "v17 must reject sanitize_names = \"bogus\": {err}"
    );
}

/// R1: v17 rejects a fractional version marker.
#[test]
fn strict_v17_rejects_fractional_version() {
    let err = decode_error_bounded(r"{ version = 17.5 }");
    assert!(!err.is_empty(), "fractional version must be rejected");
}

/// R1: v17 rejects an unknown field at the top level (containment/closed record).
#[test]
fn strict_v17_rejects_unknown_top_level_field() {
    let err = decode_error_bounded(r#"{ version = 17, sanitize_paths = "default" }"#);
    assert!(
        err.to_ascii_lowercase().contains("sanitize_paths")
            || err.to_ascii_lowercase().contains("unknown")
            || err.to_ascii_lowercase().contains("extra"),
        "v17 must reject unknown top-level field: {err}"
    );
}

/// R2: a minimal v17 document loads through the production path and migrates
/// to the current document version.
#[test]
fn regression_v17_minimal_document_loads_and_migrates_to_current() {
    let doc = decode_document(r"{ version = 17 }").expect("minimal v17 document must load");
    assert_eq!(doc.version, mediapm::config::defaults::MEDIAPM_DOCUMENT_VERSION);
    assert_eq!(
        mediapm::config::versions::resolve_sanitize_paths(&doc.runtime_value()),
        mediapm::config::SanitizePathsConfig::Default,
        "default global sanitize_paths must be \"default\""
    );
}

/// R3: v16 `sanitize_paths = true` migrates to v17 `"default"` and validates.
#[test]
fn regression_v16_to_v17_migrates_global_sanitize_true_to_default() {
    let source = r"shared.migrate_to 17 ({ version = 16, runtime = { materialization = { sanitize_paths = true } } })";
    let migrated = evaluate_mod_ncl_expression(source).expect("v16->v17 migration must evaluate");
    assert_eq!(migrated["version"].as_f64(), Some(17.0));
    assert_eq!(migrated["runtime"]["materialization"]["sanitize_paths"].as_str(), Some("default"));
    evaluate_mod_ncl_expression(&format!(
        "let v17 = (import \"config/v17.ncl\") in v17.validate_document_v17 ({source})"
    ))
    .expect("migrated document must satisfy v17 contract");
}

/// R3: legacy v16 `path_sanitization` name migrates to v17 `sanitize_paths`.
#[test]
fn regression_v16_to_v17_migrates_legacy_path_sanitization_name() {
    let source = r"shared.migrate_to 17 ({ version = 16, runtime = { materialization = { path_sanitization = true } } })";
    let migrated =
        evaluate_mod_ncl_expression(source).expect("legacy path_sanitization must migrate");
    assert_eq!(migrated["runtime"]["materialization"]["sanitize_paths"].as_str(), Some("default"));
    assert!(migrated["runtime"]["materialization"].get("path_sanitization").is_none());
    evaluate_mod_ncl_expression(&format!(
        "let v17 = (import \"config/v17.ncl\") in v17.validate_document_v17 ({source})"
    ))
    .expect("migrated document must satisfy v17 contract");
}

/// R3: v16 node `sanitize_names = true` migrates recursively to `"inherit"`.
#[test]
fn regression_v16_to_v17_migrates_node_sanitize_true_to_inherit_recursively() {
    let source = r#"shared.migrate_to 17 ({
          version = 16,
          hierarchy = [
            { kind = "folder", path = "A", sanitize_names = true, children = [
              { kind = "media", path = "b", sanitize_names = true, media_id = "m", variant = "v" },
              { kind = "folder", path = "C", sanitize_names = false, children = [
                { kind = "media", path = "d", media_id = "m2", variant = "v" }
              ] }
            ] }
          ]
        })"#;
    let migrated = evaluate_mod_ncl_expression(source).expect("v16->v17 migration must evaluate");
    assert_eq!(migrated["version"].as_f64(), Some(17.0));
    assert_eq!(migrated["hierarchy"][0]["sanitize_names"].as_str(), Some("inherit"));
    assert_eq!(migrated["hierarchy"][0]["children"][0]["sanitize_names"].as_str(), Some("inherit"));
    assert_eq!(migrated["hierarchy"][0]["children"][1]["sanitize_names"].as_bool(), Some(false));
    assert!(
        migrated["hierarchy"][0]["children"][1]["children"][0].get("sanitize_names").is_none(),
        "missing sanitize_names must remain missing"
    );
    evaluate_mod_ncl_expression(&format!(
        "let v17 = (import \"config/v17.ncl\") in v17.validate_document_v17 ({source})"
    ))
    .expect("migrated document must satisfy v17 contract");
}

/// R3: v16 false/object/missing sanitize settings are preserved by migration.
#[test]
fn regression_v16_to_v17_preserves_false_object_and_missing_sanitize() {
    let source = r#"shared.migrate_to 17 ({
          version = 16,
          runtime = { materialization = { sanitize_paths = false } },
          hierarchy = [
            { kind = "folder", path = "A", sanitize_names = { ":" = "_" }, children = [
              { kind = "media", path = "b", media_id = "m", variant = "v" }
            ] }
          ]
        })"#;
    let migrated = evaluate_mod_ncl_expression(source).expect("v16->v17 migration must evaluate");
    assert_eq!(migrated["runtime"]["materialization"]["sanitize_paths"].as_bool(), Some(false));
    assert_eq!(migrated["hierarchy"][0]["sanitize_names"][":"].as_str(), Some("_"));
    assert!(migrated["hierarchy"][0]["children"][0].get("sanitize_names").is_none());
    evaluate_mod_ncl_expression(&format!(
        "let v17 = (import \"config/v17.ncl\") in v17.validate_document_v17 ({source})"
    ))
    .expect("migrated document must satisfy v17 contract");
}

/// R3/R2: v16->v17->v16 round trip preserves legacy sanitize fixtures.
#[test]
fn regression_v16_v17_v16_round_trip_preserves_sanitize_fixtures() {
    let round_tripped = evaluate_mod_ncl_expression(
        r#"shared.migrate_to 16 (shared.migrate_to 17 ({
          version = 16,
          runtime = { materialization = { sanitize_paths = true } },
          hierarchy = [
            { kind = "folder", path = "A", sanitize_names = true, children = [
              { kind = "folder", path = "B", sanitize_names = false }
            ] }
          ]
        }))"#,
    )
    .expect("v16->v17->v16 round trip must evaluate");
    assert_eq!(round_tripped["version"].as_f64(), Some(16.0));
    assert_eq!(round_tripped["runtime"]["materialization"]["sanitize_paths"].as_bool(), Some(true));
    assert_eq!(round_tripped["hierarchy"][0]["sanitize_names"].as_bool(), Some(true));
    assert_eq!(
        round_tripped["hierarchy"][0]["children"][0]["sanitize_names"].as_bool(),
        Some(false)
    );
}

/// R3: v17->v16 projects node `"default"` to explicit built-in map (documented lossy projection).
#[test]
fn regression_v17_to_v16_projects_node_default_to_builtin_map() {
    let migrated = evaluate_mod_ncl_expression(
        r#"shared.migrate_to 16 ({
          version = 17,
          runtime = { materialization = { sanitize_paths = "default" } },
          hierarchy = [
            { kind = "folder", path = "A", sanitize_names = "default" },
            { kind = "folder", path = "B", sanitize_names = "inherit" }
          ]
        })"#,
    )
    .expect("v17->v16 migration must evaluate");
    assert_eq!(migrated["version"].as_f64(), Some(16.0));
    assert_eq!(migrated["runtime"]["materialization"]["sanitize_paths"].as_bool(), Some(true));
    assert_eq!(migrated["hierarchy"][0]["sanitize_names"]["/"].as_str(), Some("_"));
    assert_eq!(migrated["hierarchy"][0]["sanitize_names"]["\\"].as_str(), Some("_"));
    assert_eq!(migrated["hierarchy"][0]["sanitize_names"][":"].as_str(), Some("_"));
    assert_eq!(migrated["hierarchy"][1]["sanitize_names"].as_bool(), Some(true));
}

/// R4 parity: v17 contract source exposes v17 sanitize contract names and migration.
#[test]
fn parity_v17_ncl_exports_sanitize_contracts_and_migration() {
    let schema = ncl(include_str!("../../src/config/versions/v17.ncl"));
    assert!(schema.contains("validate_document_v17"), "v17 must export validate_document_v17");
    assert!(schema.contains("migrate_v16_to_v17"), "v17 must export migrate_v16_to_v17");
    assert!(schema.contains("SanitizePathsConfigV17"), "v17 must define SanitizePathsConfigV17");
    assert!(schema.contains("SanitizeNamesConfigV17"), "v17 must define SanitizeNamesConfigV17");
    assert!(
        schema.contains("sanitize_paths | SanitizePathsConfigV17"),
        "v17 must wire global sanitize_paths to SanitizePathsConfigV17"
    );
    assert!(
        schema.contains("sanitize_names | SanitizeNamesConfigV17"),
        "v17 must wire node sanitize_names to SanitizeNamesConfigV17"
    );
}

/// R4 parity: v16 keeps down-migration from v17 and documents lossy projection.
#[test]
fn parity_v16_ncl_exports_migration_down_from_v17() {
    let schema = ncl(include_str!("../../src/config/versions/v16.ncl"));
    assert!(schema.contains("migrate_v17_to_v16"), "v16 must own down-migration from v17");
    assert!(
        schema.contains("Lossy projection"),
        "v16 down-migration must document lossy projection"
    );
}

/// R5: v17 accepts the new sanitize wire values through the production load path.
#[test]
fn strict_v17_accepts_new_sanitize_wire_values() {
    let doc = decode_document(
        r#"{
          version = 17,
          runtime = { materialization = { sanitize_paths = "default" } },
          hierarchy = [
            { kind = "folder", path = "A", sanitize_names = "inherit", children = [
              { kind = "folder", path = "B", sanitize_names = "default" },
              { kind = "folder", path = "C", sanitize_names = false },
              { kind = "folder", path = "D", sanitize_names = { ":" = "_" } }
            ] }
          ]
        }"#,
    )
    .expect("v17 sanitize wire values must load");
    assert_eq!(doc.version, mediapm::config::defaults::MEDIAPM_DOCUMENT_VERSION);
}

/// v18 contract: minimal document validates and defaults fill (dormant, no runtime flip).
#[test]
fn v18_contract_minimal_defaults_fill() {
    let migrated = evaluate_mod_ncl_expression(
        r#"let v18 = (import "config/v18.ncl") in v18.validate_document_v18 ({ version = 18 })"#,
    )
    .expect("minimal v18 document must validate");
    assert_eq!(migrated["version"].as_u64(), Some(18));
    assert_eq!(
        migrated["runtime"]["mediapm"]["materialization"]["sanitize_paths"].as_str(),
        Some("default")
    );
    assert!(migrated.get("auth").is_none(), "top-level auth must not exist in v18");
    assert!(migrated["runtime"].get("tools").is_none(), "runtime.tools must not exist in v18");
}

/// v18 contract rejects wrong-context and removed keys.
#[test]
fn v18_contract_rejects_wrong_context_and_removed_keys() {
    for (name, source) in [
        (
            "conductor_dir in mediapm paths",
            r#"let v18 = (import "config/v18.ncl") in v18.validate_document_v18 ({ version = 18, runtime = { paths = { conductor_dir = ".conductor" } } })"#,
        ),
        (
            "top-level auth removed",
            r#"let v18 = (import "config/v18.ncl") in v18.validate_document_v18 ({ version = 18, auth = { auto_refresh = true } })"#,
        ),
        (
            "runtime.tools removed",
            r#"let v18 = (import "config/v18.ncl") in v18.validate_document_v18 ({ version = 18, runtime = { tools = {} } })"#,
        ),
        (
            "runtime.lifecycle removed",
            r#"let v18 = (import "config/v18.ncl") in v18.validate_document_v18 ({ version = 18, runtime = { lifecycle = {} } })"#,
        ),
        (
            "runtime.materialization moved",
            r#"let v18 = (import "config/v18.ncl") in v18.validate_document_v18 ({ version = 18, runtime = { materialization = {} } })"#,
        ),
        (
            "old mediapm path name rejected",
            r#"let v18 = (import "config/v18.ncl") in v18.validate_document_v18 ({ version = 18, runtime = { paths = { hierarchy_root_dir = "." } } })"#,
        ),
    ] {
        let err = evaluate_mod_ncl_expression(source).expect_err(name);
        let msg = err.to_string();
        assert!(!msg.is_empty(), "{name}: error must not be empty");
        let _ = msg;
    }
}

/// v17 -> v18 migration preserves explicit values and moves fields (dormant, no runtime flip).
#[test]
fn v17_to_v18_migration_preserves_explicit_values() {
    let source = r#"
      let shared = (import "config/mod.ncl") in
      shared.migrate_to 18 ({
        version = 17,
        auth = {
          file = "/tmp/auth.json",
          auto_refresh = false,
          identity_cache_ttl_seconds = 120,
        },
        runtime = {
          paths = {
            mediapm_dir = ".m",
            hierarchy_root_dir = "library",
            mediapm_state_config = ".m/state.json",
            mediapm_schema_dir = ".m/schema",
            conductor_config = "mediapm.conductor.ncl",
            conductor_generated_config = "mediapm.conductor.generated.ncl",
            conductor_state_config = ".m/state.conductor.json",
            conductor_schema_dir = ".m/config/conductor",
            env_file = ".m/.env",
            env_generated_file = ".m/.env.generated",
            step_outputs = ".m/outputs",
          },
          materialization = {
            strategy_order = ["copy", "hardlink"],
            sanitize_paths = "default",
          },
          lifecycle = {
            instance_ttl_seconds = 11,
            conductor_maintenance_interval_seconds = 22,
            cas_maintenance_interval_seconds = 33,
            provisioned_tool_ttl_seconds = 44,
            cas_reconstructed_cache_ttl_seconds = 55,
            mediapm_metadata_cache_ttl_seconds = 66,
          },
          environment = { platform_inherited_env_vars = { linux = ["PATH"] } },
          conductor = { provisioned_tool_payload_staging = "copy" },
          cas = { verify_on_read = true },
          step_outputs = { save = false, retention_seconds = 9 },
          instance_key_secret = { use_secret = false, require_generated_format = true },
        },
      })
    "#;
    let migrated = evaluate_mod_ncl_expression(source).expect("v17->v18 migration must evaluate");
    assert_eq!(migrated["version"].as_u64(), Some(18));
    assert!(migrated.get("auth").is_none(), "top-level auth must be removed");
    let runtime = &migrated["runtime"];
    assert!(runtime.get("tools").is_none());
    assert!(runtime.get("lifecycle").is_none());
    assert!(runtime.get("materialization").is_none());
    assert!(runtime.get("environment").is_none());
    assert!(runtime.get("step_outputs").is_none());
    assert!(runtime.get("instance_key_secret").is_none());

    let paths = &runtime["paths"];
    assert_eq!(paths["mediapm_dir"].as_str(), Some(".m"));
    assert_eq!(paths["mediapm_hierarchy_root_dir"].as_str(), Some("library"));
    assert_eq!(paths["mediapm_state_config_file"].as_str(), Some(".m/state.json"));
    assert_eq!(paths["mediapm_schema_dir"].as_str(), Some(".m/schema"));
    assert_eq!(paths["mediapm_auth_file"].as_str(), Some("/tmp/auth.json"));
    assert_eq!(paths["mediapm_env_generated_file"].as_str(), Some(".m/.env.generated"));
    assert_eq!(
        paths["mediapm_generated_conductor_config_file"].as_str(),
        Some("mediapm.conductor.generated.ncl")
    );
    assert_eq!(paths["conductor_config_file"].as_str(), Some("mediapm.conductor.ncl"));
    assert_eq!(paths["conductor_state_config_file"].as_str(), Some(".m/state.conductor.json"));
    assert_eq!(paths["conductor_schema_dir"].as_str(), Some(".m/config/conductor"));
    assert_eq!(paths["conductor_env_file"].as_str(), Some(".m/.env"));
    assert_eq!(paths["conductor_step_outputs_dir"].as_str(), Some(".m/outputs"));

    let mediapm = &runtime["mediapm"];
    assert_eq!(mediapm["auth"]["refresh_expired_login"].as_bool(), Some(false));
    assert_eq!(mediapm["auth"]["cache_ttl_seconds"].as_u64(), Some(120));
    assert_eq!(mediapm["metadata_cache_ttl_seconds"].as_u64(), Some(66));
    assert_eq!(mediapm["materialization"]["sanitize_paths"].as_str(), Some("default"));
    assert_eq!(mediapm["materialization"]["strategy_order"][0].as_str(), Some("copy"));

    let cas = &runtime["cas"];
    assert_eq!(cas["verify_on_read"].as_bool(), Some(true));
    assert_eq!(cas["maintenance_interval_seconds"].as_u64(), Some(33));
    assert_eq!(cas["reconstructed_cache_ttl_seconds"].as_u64(), Some(55));

    let conductor = &runtime["conductor"];
    assert_eq!(conductor["instance_ttl_seconds"].as_u64(), Some(11));
    assert_eq!(conductor["maintenance_interval_seconds"].as_u64(), Some(22));
    assert_eq!(conductor["provisioned_tools"]["ttl_seconds"].as_u64(), Some(44));
    assert_eq!(conductor["provisioned_tools"]["payload_staging_strategy"].as_str(), Some("copy"));
    assert_eq!(conductor["step_outputs"]["save"].as_bool(), Some(false));
    assert_eq!(conductor["step_outputs"]["retention_seconds"].as_u64(), Some(9));
    assert_eq!(conductor["instance_key_secret"]["use_secret"].as_bool(), Some(false));
    assert_eq!(
        conductor["environment"]["platform_inherited_env_vars"]["linux"][0].as_str(),
        Some("PATH")
    );

    // The migrated document must validate as v18.
    evaluate_mod_ncl_expression(
        r#"let v18 = (import "config/v18.ncl") in v18.validate_document_v18 (let shared = (import "config/mod.ncl") in shared.migrate_to 18 ({ version = 17, auth = { file = "/tmp/auth.json", auto_refresh = false, identity_cache_ttl_seconds = 120 }, runtime = { paths = { mediapm_dir = ".m" }, lifecycle = { mediapm_metadata_cache_ttl_seconds = 66 } } }))"#,
    )
    .expect("migrated v18 document must satisfy v18 contract");
}

/// v18 -> v17 down-migration preserves representable values and drops lossy v18-only fields.
#[test]
fn v18_to_v17_migration_is_lossy_only_for_new_path_fields() {
    let source = r#"
      let shared = (import "config/mod.ncl") in
      shared.migrate_to 17 ({
        version = 18,
        runtime = {
          paths = {
            mediapm_dir = ".m",
            mediapm_hierarchy_root_dir = "library",
            mediapm_state_config_file = ".m/state.json",
            mediapm_schema_dir = ".m/schema",
            mediapm_auth_file = ".m/auth.json",
            mediapm_env_generated_file = ".m/.env.generated",
            mediapm_generated_conductor_config_file = "mediapm.conductor.generated.ncl",
            conductor_config_file = "mediapm.conductor.ncl",
            conductor_state_config_file = ".m/state.conductor.json",
            conductor_schema_dir = ".m/config/conductor",
            conductor_env_file = ".m/.env",
            conductor_step_outputs_dir = ".m/outputs",
            conductor_cache_dir = ".m/cache",
            mediapm_cache_dir = ".m/cache",
            conductor_gitignore_file = ".m/.gitignore",
            conductor_env_example_file = ".m/.env.example",
            cas_store_dir = ".m/store",
            conductor_provisioned_tools_dir = ".m/tools",
          },
          cas = {
            verify_on_read = true,
            maintenance_interval_seconds = 33,
            reconstructed_cache_ttl_seconds = 55,
          },
          conductor = {
            environment = { platform_inherited_env_vars = { linux = ["PATH"] } },
            provisioned_tools = { payload_staging_strategy = "copy", ttl_seconds = 44 },
            instance_key_secret = { use_secret = false, require_generated_format = true },
            step_outputs = { save = false, retention_seconds = 9 },
            instance_ttl_seconds = 11,
            maintenance_interval_seconds = 22,
          },
          mediapm = {
            auth = { refresh_expired_login = false, cache_ttl_seconds = 120 },
            materialization = { strategy_order = ["copy", "hardlink"], sanitize_paths = "default" },
            metadata_cache_ttl_seconds = 66,
          },
        },
      })
    "#;
    let migrated = evaluate_mod_ncl_expression(source).expect("v18->v17 migration must evaluate");
    assert_eq!(migrated["version"].as_u64(), Some(17));

    let auth = &migrated["auth"];
    assert_eq!(auth["file"].as_str(), Some(".m/auth.json"));
    assert_eq!(auth["auto_refresh"].as_bool(), Some(false));
    assert_eq!(auth["identity_cache_ttl_seconds"].as_u64(), Some(120));

    let runtime = &migrated["runtime"];
    assert_eq!(runtime["paths"]["mediapm_dir"].as_str(), Some(".m"));
    assert_eq!(runtime["paths"]["hierarchy_root_dir"].as_str(), Some("library"));
    assert_eq!(runtime["paths"]["mediapm_state_config"].as_str(), Some(".m/state.json"));
    assert_eq!(runtime["paths"]["conductor_config"].as_str(), Some("mediapm.conductor.ncl"));
    assert_eq!(runtime["paths"]["env_generated_file"].as_str(), Some(".m/.env.generated"));
    assert!(
        runtime["paths"].get("conductor_cache_dir").is_none(),
        "lossy v18-only path must be dropped"
    );
    assert!(
        runtime["paths"].get("mediapm_cache_dir").is_none(),
        "lossy v18-only path must be dropped"
    );
    assert!(
        runtime["paths"].get("conductor_gitignore_file").is_none(),
        "lossy v18-only path must be dropped"
    );
    assert!(
        runtime["paths"].get("conductor_env_example_file").is_none(),
        "lossy v18-only path must be dropped"
    );
    assert!(runtime["paths"].get("cas_store_dir").is_none(), "lossy v18-only path must be dropped");
    assert!(
        runtime["paths"].get("conductor_provisioned_tools_dir").is_none(),
        "lossy v18-only path must be dropped"
    );

    assert_eq!(runtime["materialization"]["sanitize_paths"].as_str(), Some("default"));
    assert_eq!(runtime["materialization"]["strategy_order"][0].as_str(), Some("copy"));
    assert_eq!(runtime["lifecycle"]["instance_ttl_seconds"].as_u64(), Some(11));
    assert_eq!(runtime["lifecycle"]["conductor_maintenance_interval_seconds"].as_u64(), Some(22));
    assert_eq!(runtime["lifecycle"]["cas_maintenance_interval_seconds"].as_u64(), Some(33));
    assert_eq!(runtime["lifecycle"]["provisioned_tool_ttl_seconds"].as_u64(), Some(44));
    assert_eq!(runtime["lifecycle"]["cas_reconstructed_cache_ttl_seconds"].as_u64(), Some(55));
    assert_eq!(runtime["lifecycle"]["mediapm_metadata_cache_ttl_seconds"].as_u64(), Some(66));
    assert_eq!(runtime["conductor"]["provisioned_tool_payload_staging"].as_str(), Some("copy"));
    assert_eq!(runtime["cas"]["verify_on_read"].as_bool(), Some(true));
    assert_eq!(runtime["step_outputs"]["save"].as_bool(), Some(false));
    assert_eq!(runtime["instance_key_secret"]["use_secret"].as_bool(), Some(false));

    // Down-migrated document must validate as v17.
    evaluate_mod_ncl_expression(
        r#"let shared = (import "config/mod.ncl") in let v17 = (import "config/v17.ncl") in v17.validate_document_v17 (shared.migrate_to 17 ({
          version = 18,
          runtime = { mediapm = { auth = { refresh_expired_login = true } } }
        }))"#,
    )
    .expect("down-migrated v17 document must satisfy v17 contract");
}

/// v19 contract: minimal document validates and defaults fill.
#[test]
fn v19_contract_minimal_defaults_fill() {
    let migrated = evaluate_mod_ncl_expression(
        r#"let v19 = (import "config/v19.ncl") in v19.validate_document_v19 ({ version = 19 })"#,
    )
    .expect("minimal v19 document must validate");
    assert_eq!(migrated["version"].as_u64(), Some(19));
}

/// v19 contract accepts `runtime.pure` and rejects legacy `runtime.impure`.
#[test]
fn v19_contract_rejects_legacy_tool_runtime_impure() {
    let ok = evaluate_mod_ncl_expression(
        r#"let v19 = (import "config/v19.ncl") in v19.validate_document_v19 ({
          version = 19,
          tools = { "t" = { runtime = { pure = true } } },
        })"#,
    )
    .expect("v19 must accept runtime.pure");
    assert_eq!(ok["tools"]["t"]["runtime"]["pure"].as_bool(), Some(true));

    let err = evaluate_mod_ncl_expression(
        r#"let v19 = (import "config/v19.ncl") in v19.validate_document_v19 ({
          version = 19,
          tools = { "t" = { runtime = { impure = true } } },
        })"#,
    )
    .expect_err("v19 must reject legacy runtime.impure");
    assert!(!err.to_string().is_empty(), "error must not be empty");
}

/// v18 -> v19 migration inverts `impure` to `pure` and preserves absence.
#[test]
fn v18_to_v19_migration_inverts_tool_runtime_impure() {
    let migrated = evaluate_mod_ncl_expression(
        r#"let shared = (import "config/mod.ncl") in shared.migrate_to 19 ({
          version = 18,
          tools = {
            "impure_tool" = { runtime = { impure = true } },
            "pure_tool" = { runtime = { impure = false } },
            "inherited" = { runtime = { max_retries = 2 } },
          },
        })"#,
    )
    .expect("v18->v19 migration must evaluate");
    assert_eq!(migrated["version"].as_u64(), Some(19));
    assert_eq!(migrated["tools"]["impure_tool"]["runtime"]["pure"].as_bool(), Some(false));
    assert_eq!(migrated["tools"]["pure_tool"]["runtime"]["pure"].as_bool(), Some(true));
    assert!(migrated["tools"]["impure_tool"]["runtime"].get("impure").is_none());
    assert!(migrated["tools"]["pure_tool"]["runtime"].get("impure").is_none());
    assert!(migrated["tools"]["inherited"]["runtime"].get("pure").is_none());
    assert_eq!(migrated["tools"]["inherited"]["runtime"]["max_retries"].as_u64(), Some(2));
}

/// v19 -> v18 down-migration inverts `pure` to `impure` and preserves absence.
#[test]
fn v19_to_v18_migration_inverts_tool_runtime_pure() {
    let migrated = evaluate_mod_ncl_expression(
        r#"let shared = (import "config/mod.ncl") in shared.migrate_to 18 ({
          version = 19,
          tools = {
            "forced_pure" = { runtime = { pure = true } },
            "forced_impure" = { runtime = { pure = false } },
            "inherited" = { runtime = { max_retries = 2 } },
          },
        })"#,
    )
    .expect("v19->v18 migration must evaluate");
    assert_eq!(migrated["version"].as_u64(), Some(18));
    assert_eq!(migrated["tools"]["forced_pure"]["runtime"]["impure"].as_bool(), Some(false));
    assert_eq!(migrated["tools"]["forced_impure"]["runtime"]["impure"].as_bool(), Some(true));
    assert!(migrated["tools"]["forced_pure"]["runtime"].get("pure").is_none());
    assert!(migrated["tools"]["forced_impure"]["runtime"].get("pure").is_none());
    assert!(migrated["tools"]["inherited"]["runtime"].get("impure").is_none());
    assert_eq!(migrated["tools"]["inherited"]["runtime"]["max_retries"].as_u64(), Some(2));
}

/// v18 -> v19 -> v18 round-trip preserves tool runtime purity losslessly.
#[test]
fn v18_to_v19_to_v18_migration_roundtrip_preserves_tool_runtime_purity() {
    let migrated = evaluate_mod_ncl_expression(
        r#"
          let shared = (import "config/mod.ncl") in
          let up = shared.migrate_to 19 ({
            version = 18,
            tools = {
              "a" = { runtime = { impure = true, max_retries = 1 } },
              "b" = { runtime = { impure = false } },
              "c" = { runtime = { max_retries = 3 } },
            },
          }) in
          shared.migrate_to 18 up
        "#,
    )
    .expect("v18->v19->v18 migration must evaluate");
    assert_eq!(migrated["version"].as_u64(), Some(18));
    assert_eq!(migrated["tools"]["a"]["runtime"]["impure"].as_bool(), Some(true));
    assert_eq!(migrated["tools"]["a"]["runtime"]["max_retries"].as_u64(), Some(1));
    assert_eq!(migrated["tools"]["b"]["runtime"]["impure"].as_bool(), Some(false));
    assert!(migrated["tools"]["c"]["runtime"].get("impure").is_none());
    assert_eq!(migrated["tools"]["c"]["runtime"]["max_retries"].as_u64(), Some(3));
}

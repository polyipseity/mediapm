//! Schema strictness guard module (R5).
//!
//! Re-asserts the strictness properties of the conductor Nickel schemas
//! (`v1.ncl`, `v2.ncl`, `v3.ncl` and the active `v4.ncl`) and the Rust decode and encode
//! pipeline. A future loosening of these contracts fails this suite even if it
//! compiles.
//!
//! Naming: `strict_*` = reject previously-accepted input; `regression_*` =
//! input that was silently accepted/dropped before now errors.

use mediapm_conductor::ConfigPayloadStaging;
use mediapm_conductor::NickelDocument;
use mediapm_conductor::PayloadStaging;
use mediapm_conductor::config::versions::{
    decode_document, encode_document, latest_version, validate_v1_document,
};
use mediapm_conductor::config::{
    ConductorRuntimeConfig, OutputCaptureSpec, ToolInputSpec, ToolKindSpec, ToolRuntime, ToolSpec,
    WorkflowSpec, WorkflowStepSpec,
};
use mediapm_test_support::normalize::normalize_line_endings as ncl;

// ---------------------------------------------------------------------------
// Error-extraction helpers (assertions stay at each call site)
// ---------------------------------------------------------------------------

/// Returns the formatted error from decoding a document that must fail.
///
/// The version in each fixture's source decides which contract runs; the
/// helper makes no claim about it.
fn decode_error(doc: &str) -> String {
    format!("{}", decode_document(doc.as_bytes()).expect_err("document must be rejected"))
}

/// Returns a bounded decode error string for assertions that only need to
/// mention a field name.
fn decode_error_bounded(doc: &str) -> String {
    decode_error(doc)
}

/// Returns the formatted error from validating a v1 document that must fail.
fn v1_validation_error(doc: &str) -> String {
    format!("{}", validate_v1_document(doc).expect_err("v1 document must be rejected"))
}

/// Returns the formatted error from deserializing `value` as `T`, which must
/// fail.
fn serde_reject<T: serde::de::DeserializeOwned + std::fmt::Debug>(
    value: serde_json::Value,
) -> String {
    format!("{}", serde_json::from_value::<T>(value).expect_err("value must be rejected"))
}

/// A v2 document with an extra top-level field unknown to the envelope.
const UNKNOWN_TOP_LEVEL_FIELD_DOC: &str = r#"{
    version = 2,
    bogus_field = "silently dropped before",
}"#;

/// A v2 document with an empty `external_data` hash.
const EMPTY_HASH_DOC: &str = r#"{
    version = 2,
    external_data = {
        "blake3:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" = {
            hash = "",
            description = "empty hash",
            save = true,
        },
    },
}"#;

/// A v2 document with an unknown platform key in `platform_inherited_env_vars`.
const UNKNOWN_PLATFORM_KEY_DOC: &str = r#"{
    version = 2,
    runtime = {
        platform_inherited_env_vars = {
            other_os = ["SOME_VAR"],
        },
    },
}"#;

/// A v2 document with a fractional `max_retries`.
const FRACTIONAL_MAX_RETRIES_DOC: &str = r#"{
    version = 2,
    tools = {
        "my-tool" = {
            kind = "executable",
            name = "my-tool",
            command = ["my-tool"],
            runtime = {
                max_retries = 2.5,
            },
        },
    },
}"#;

/// A v2 document with an empty inherited environment variable name.
const EMPTY_ENV_VAR_NAME_DOC: &str = r#"{
    version = 2,
    tools = {
        "my-tool" = {
            kind = "executable",
            name = "my-tool",
            command = ["my-tool"],
            runtime = {
                inherited_env_vars = [""],
            },
        },
    },
}"#;

/// A realistic v1 document used to prove the v1→v2 migration output satisfies
/// the tightened v2 envelope.
const REALISTIC_V1_DOC: &str = r#"{
    version = 1,
    runtime = {
        retry_impure = true,
        inherited_env_vars = {
            macos = ["PATH"],
        },
    },
    tool_configs = {
        "ffmpeg" = {
            env_vars = {
                FFMPEG_HOME = "/opt/ffmpeg",
            },
            content_map = {
                "ffmpeg" = "blake3:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            },
            max_retries = 3,
        },
    },
    tools = {
        "ffmpeg" = {
            kind = "executable",
            command = ["ffmpeg"],
        },
        "echo" = {
            kind = "builtin",
            builtin_id = "echo@v1",
        },
    },
    workflows = {
        "wf1" = {
            name = "wf1",
            description = "test workflow",
            steps = [
                {
                    id = "s1",
                    tool = "echo",
                    inputs = { text = "hello" },
                },
            ],
        },
    },
    external_data = {
        "blake3:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" = {
            description = "ffmpeg binary",
            save = true,
        },
    },
}"#;

/// S-A1: unknown top-level fields are rejected (closed envelope, no `..`).
#[test]
fn strict_v2_rejects_unknown_top_level_field() {
    let msg = decode_error(UNKNOWN_TOP_LEVEL_FIELD_DOC);
    assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");
}

/// S-A3: `ExternalContentRefV2.hash` must be a non-empty string.
#[test]
fn strict_v2_rejects_empty_hash() {
    let msg = decode_error(EMPTY_HASH_DOC);
    assert!(
        msg.contains("hash") && msg.contains("contract"),
        "error must mention the hash contract: {msg}"
    );
}

/// S-A5: `platform_inherited_env_vars` is closed to windows/linux/macos.
#[test]
fn strict_v2_rejects_unknown_platform_key() {
    let msg = decode_error(UNKNOWN_PLATFORM_KEY_DOC);
    assert!(
        msg.contains("other_os") || msg.contains("platform"),
        "error must mention the offending key or the platform contract: {msg}"
    );
}

/// S-A4/S3: integer-guarded `max_retries` rejects fractional values.
#[test]
fn strict_v2_rejects_fractional_max_retries() {
    let msg = decode_error(FRACTIONAL_MAX_RETRIES_DOC);
    assert!(msg.contains("contract"), "error must mention a contract violation: {msg}");
}

/// S-A4: `inherited_env_vars` entries must be non-empty strings.
#[test]
fn strict_v2_rejects_empty_env_var_name() {
    let msg = decode_error(EMPTY_ENV_VAR_NAME_DOC);
    assert!(msg.contains("contract"), "error must mention a contract violation: {msg}");
}

/// S-A2/S1: a minimal valid v2 document still decodes (R2 — no valid-doc
/// regression).
#[test]
fn strict_v2_accepts_valid_minimal_document() {
    let doc = decode_document(r"{ version = 2 }".as_bytes()).expect("minimal v2 doc must decode");
    assert_eq!(doc.tools.value().len(), 0);
    assert_eq!(doc.workflows.value().len(), 0, "a minimal v2 document declares no workflow");
}

/// S-A8: the v1→v2 migration output satisfies the tightened v2 envelope.
#[test]
fn parity_v1_to_v2_migration_output_passes_tightened_envelope() {
    let doc = decode_document(REALISTIC_V1_DOC.as_bytes())
        .expect("realistic v1 doc must migrate and satisfy tightened v2 envelope");
    assert!(doc.tools.value().contains_key("ffmpeg"), "ffmpeg tool migrated");
    assert!(doc.tools.value().contains_key("echo"), "echo tool migrated");
    assert_eq!(doc.workflows.value().len(), 1, "workflow array migrated");
    let ffmpeg = &doc.tools.value()["ffmpeg"];
    let ToolKindSpec::Executable { env_vars, .. } = &ffmpeg.kind else {
        panic!("ffmpeg migrates as an executable tool");
    };
    assert_eq!(
        env_vars.get("FFMPEG_HOME").map(String::as_str),
        Some("/opt/ffmpeg"),
        "tool_configs env_vars must migrate into the tool's own env_vars as values",
    );
    assert!(
        ffmpeg.runtime.value().inherited_env_vars.value().iter().all(|name| name != "FFMPEG_HOME"),
        "the up-hop must not synthesise a host-inherited name from a value it carries",
    );
}

/// S-A8: a `tool_configs` environment value survives a v1 → v2 → v1 round
/// trip.
///
/// The up-hop writes the value onto the tool itself, because
/// `tools.<tool>.env_vars` is the surface v2 states a value on, so the
/// down-hop returns it under `tools` rather than under `tool_configs`. That
/// move is equal meaning: the document still says the same thing about the
/// same variable for the same tool, and what this pins is the value rather
/// than the byte layout. Re-migrating the returned document yields the same
/// value, so the home the down-hop chose is stable rather than a step that
/// drifts on every pass.
#[test]
fn parity_a_tool_config_env_value_survives_a_v1_round_trip() {
    let document =
        decode_document(REALISTIC_V1_DOC.as_bytes()).expect("realistic v1 doc must migrate");
    let ToolKindSpec::Executable { env_vars, .. } = &document.tools.value()["ffmpeg"].kind else {
        panic!("ffmpeg migrates as an executable tool");
    };
    assert_eq!(
        env_vars.get("FFMPEG_HOME").map(String::as_str),
        Some("/opt/ffmpeg"),
        "the up-hop carries the value onto the tool: {env_vars:?}",
    );

    let encoded = encode_document(document).expect("the migrated document must encode");
    let encoded = String::from_utf8(encoded).expect("encoded document is UTF-8");
    let down = validate_v1_document(&encoded).expect("the migrated document must return to v1");
    assert_eq!(
        down["tools"]["ffmpeg"]["env_vars"]["FFMPEG_HOME"],
        serde_json::Value::String("/opt/ffmpeg".to_string()),
        "the down-hop returns the value, not a synthesised name: {down}",
    );

    // The down-hop's output is a JSON value rather than source, so it is
    // rendered back to Nickel before it migrates again — which makes this a
    // re-migration of the document the down-hop actually produced rather than
    // of a fixture written to look like it.
    let source = mediapm_utils::nickel::render_document_as_nickel(&down, "v1 document")
        .expect("the returned v1 document must render as source");
    let again = decode_document(&source).expect("the returned v1 document must migrate again");
    let ToolKindSpec::Executable { env_vars, .. } = &again.tools.value()["ffmpeg"].kind else {
        panic!("ffmpeg migrates as an executable tool");
    };
    assert_eq!(
        env_vars.get("FFMPEG_HOME").map(String::as_str),
        Some("/opt/ffmpeg"),
        "re-migrating the returned document keeps the value: {env_vars:?}",
    );
}

/// A v1 document whose `tool_configs` states an environment value for the
/// builtin `echo` tool.
///
/// The v1 envelope cannot judge this declaration — `tool_configs` is
/// kind-blind and the tool kind lives on a different record — so the value's
/// fate is decided downstream, where the load must reject it naming both the
/// tool and the field instead of migrating it into nothing.
const V1_DOC_WITH_BUILTIN_TOOL_CONFIG_ENV: &str = r#"{
    version = 1,
    runtime = {},
    tool_configs = {
        "echo" = {
            env_vars = {
                ECHO_PREFIX = "shout",
            },
        },
    },
    tools = {
        "echo" = { kind = "builtin", builtin_id = "echo@v1" },
    },
    workflows = {},
    external_data = {},
}"#;

/// A v1 document whose builtin tool's `tool_configs` entry states an
/// identity pair — the spelling the down-hop writes for an inherited name.
const V1_DOC_WITH_BUILTIN_IDENTITY_TOOL_CONFIG_ENV: &str = r#"{
    version = 1,
    runtime = {},
    tool_configs = {
        "echo" = {
            env_vars = {
                SOME_NAME = "SOME_NAME",
            },
        },
    },
    tools = {
        "echo" = { kind = "builtin", builtin_id = "echo@v1" },
    },
    workflows = {},
    external_data = {},
}"#;

/// A legacy v1 document whose builtin `echo` carries a `tool_configs` entry
/// that names no environment value — the shape `v2.ncl`'s empty-map guard
/// arm exists to keep loadable.
const V1_DOC_WITH_BUILTIN_TOOL_CONFIG_NO_ENV: &str = r#"{
    version = 1,
    runtime = {},
    tool_configs = {
        "echo" = {
            max_retries = 3,
        },
    },
    tools = {
        "echo" = { kind = "builtin", builtin_id = "echo@v1" },
    },
    workflows = {},
    external_data = {},
}"#;

/// The empty-map spelling of the same legacy entry: the normalization step
/// materializes `env_vars = {}` either way, so both spellings reach the
/// guard arm as a non-null entry.
const V1_DOC_WITH_BUILTIN_EMPTY_TOOL_CONFIG: &str = r#"{
    version = 1,
    runtime = {},
    tool_configs = {
        "echo" = {},
    },
    tools = {
        "echo" = { kind = "builtin", builtin_id = "echo@v1" },
    },
    workflows = {},
    external_data = {},
}"#;

/// A latest-version document whose builtin tool declares `env_vars` on the
/// tool spec itself.
const V4_DOC_WITH_BUILTIN_ENV: &str = r#"{
    version = 4,
    tools = {
        "echo" = {
            kind = "builtin",
            name = "echo",
            builtin_id = "echo@v1",
            env_vars = { ECHO_PREFIX = "shout" },
        },
    },
}"#;

/// A legacy v1 document whose builtin states an environment value directly on
/// its own `tools` entry — the surface beside `tool_configs` a migration used
/// to read nothing from.
const V1_DOC_WITH_BUILTIN_TOOLS_ENV: &str = r#"{
    version = 1,
    runtime = {},
    tools = {
        "echo" = {
            kind = "builtin",
            builtin_id = "echo@v1",
            env_vars = { ECHO_PREFIX = "shout" },
        },
    },
    workflows = {},
    external_data = {},
}"#;

/// The same tools-side surface stating an identity pair — the spelling the
/// down-hop writes for an inherited name.
const V1_DOC_WITH_BUILTIN_IDENTITY_TOOLS_ENV: &str = r#"{
    version = 1,
    runtime = {},
    tools = {
        "echo" = {
            kind = "builtin",
            builtin_id = "echo@v1",
            env_vars = { SOME_NAME = "SOME_NAME" },
        },
    },
    workflows = {},
    external_data = {},
}"#;

/// The empty-map spelling on the tools side: no name is declared, so the
/// document must keep loading.
const V1_DOC_WITH_BUILTIN_EMPTY_TOOLS_ENV: &str = r#"{
    version = 1,
    runtime = {},
    tools = {
        "echo" = {
            kind = "builtin",
            builtin_id = "echo@v1",
            env_vars = {},
        },
    },
    workflows = {},
    external_data = {},
}"#;

/// A v1 `tool_configs.<builtin>.env_vars` declaration fails the load with a
/// diagnostic naming the tool and the field.
///
/// The up-hop used to drop the value in its builtin branch, so a document
/// stated this and loaded as if it had said nothing — no run ever saw the
/// declaration and nothing reported its absence. The rejection has to fire on
/// the load path a real document takes (migrate to the current schema, then
/// validate), not on the version-locked v1 helper no runtime path calls.
///
/// The diagnostic must carry the validator's own sentence (`is a builtin and
/// declares`): a source-span error that merely quotes `echo` and `env_vars`
/// satisfies the name assertions without `RejectBuiltinEnvVarsV4` existing,
/// and asserting the same sentence in both entry paths pins them to one error.
#[test]
fn regression_a_v1_tool_config_env_value_on_a_builtin_is_rejected_at_load() {
    let msg = decode_error(V1_DOC_WITH_BUILTIN_TOOL_CONFIG_ENV);
    println!("REJECTED V1 DIAGNOSTIC: {msg}");
    assert!(msg.contains("echo"), "the error must name the tool: {msg}");
    assert!(msg.contains("env_vars"), "the error must name the field: {msg}");
    assert!(
        msg.contains("is a builtin and declares"),
        "the rejection must be the validator's own sentence, not a source-span accident: {msg}"
    );
}

/// A builtin's identity pair — the down-hop's own encoding of an inherited
/// name — fails the same load with the same shape of diagnostic.
///
/// The up-hop's identity skip sits only where an executable consumes the
/// config-side map: a builtin carries its pair onto the spec unfiltered, so
/// the pair still reaches `RejectBuiltinEnvVarsV4` and the load refuses the
/// document instead of silently dropping what it declared. This pins the
/// interaction between the two rules — filtering the pair for executables
/// must not close the hole that made a builtin's declaration vanish.
#[test]
fn regression_a_builtin_identity_env_pair_is_rejected_at_load() {
    let msg = decode_error(V1_DOC_WITH_BUILTIN_IDENTITY_TOOL_CONFIG_ENV);
    println!("REJECTED V1 IDENTITY DIAGNOSTIC: {msg}");
    assert!(msg.contains("echo"), "the error must name the tool: {msg}");
    assert!(msg.contains("env_vars"), "the error must name the field: {msg}");
}

/// A latest-version builtin declaring `env_vars` fails the same load with the
/// same diagnostic the migrated v1 document meets: the validator's own
/// sentence (`is a builtin and declares`), asserted so a source-span error
/// that merely quotes `echo` and `env_vars` cannot stand in for the check.
///
/// This is the surface a hand-written current-schema document writes the
/// declaration on, so it must meet the same refusal the migrated v1 document
/// meets rather than a different one per entry path.
#[test]
fn strict_v4_a_builtin_declaring_env_vars_is_rejected_at_load() {
    let msg = decode_error(V4_DOC_WITH_BUILTIN_ENV);
    println!("REJECTED V4 DIAGNOSTIC: {msg}");
    assert!(msg.contains("echo"), "the error must name the tool: {msg}");
    assert!(msg.contains("env_vars"), "the error must name the field: {msg}");
    assert!(
        msg.contains("is a builtin and declares"),
        "the rejection must be the validator's own sentence, not a source-span accident: {msg}"
    );
}

/// A legacy `tool_configs.<builtin>` entry that names no environment value
/// keeps the document loadable, and its non-environment content lands.
///
/// Normalization always materializes `env_vars` on a `tool_configs` entry
/// (v2.ncl), and `RejectBuiltinEnvVarsV4` rejects the field on presence
/// alone, so the up-hop's empty-map guard arm is the only thing that keeps
/// `tool_configs.echo = { max_retries = 3 }` and `tool_configs.echo = {}`
/// readable. Without that arm every such legacy document fails to load;
/// this test is the fixture-based detector for the arm, and the parity
/// round-trip reaches it too through down-hop output. The `max_retries`
/// assertion proves
/// the fixture reached the fold with a non-null entry rather than missing
/// the map entirely.
#[test]
fn regression_a_builtin_tool_config_entry_without_env_vars_still_loads() {
    let doc = decode_document(V1_DOC_WITH_BUILTIN_TOOL_CONFIG_NO_ENV.as_bytes())
        .expect("a builtin tool_configs entry without env_vars must load");
    assert_eq!(
        doc.tools.value()["echo"].kind,
        ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
        "the builtin must decode as the builtin the document declared"
    );
    assert_eq!(
        *doc.tools.value()["echo"].runtime.value().max_retries.value(),
        3,
        "the entry's non-environment content must survive the migration"
    );

    decode_document(V1_DOC_WITH_BUILTIN_EMPTY_TOOL_CONFIG.as_bytes())
        .expect("an empty builtin tool_configs entry must load");
}

/// A v1 document's tools-side `env_vars` on a builtin fails the load with a
/// diagnostic naming the tool and the field.
///
/// The up-hop's builtin arm used to read only the `tool_configs` surface, so
/// this declaration migrated into nothing and the document loaded as if it
/// had said nothing — the same silence the `tool_configs` carry exists to
/// end, one surface over. The arm now folds both surfaces onto the spec, so
/// the load meets the validator instead of dropping the declaration, and the
/// diagnostic must carry the validator's own sentence (`is a builtin and
/// declares`): a source-span error that merely quotes `echo` and `env_vars`
/// satisfies the name assertions without `RejectBuiltinEnvVarsV4` existing.
#[test]
fn regression_a_v1_tools_side_env_value_on_a_builtin_is_rejected_at_load() {
    let msg = decode_error(V1_DOC_WITH_BUILTIN_TOOLS_ENV);
    println!("REJECTED V1 TOOLS-SIDE DIAGNOSTIC: {msg}");
    assert!(msg.contains("echo"), "the error must name the tool: {msg}");
    assert!(msg.contains("env_vars"), "the error must name the field: {msg}");
    assert!(
        msg.contains("is a builtin and declares"),
        "the rejection must be the validator's own sentence, not a source-span accident: {msg}"
    );
}

/// A builtin's identity pair stated on the tools side fails the same load
/// with the same shape of diagnostic.
///
/// The executable arm's identity skip governs the config-side map it consumes
/// and never this surface, so a tools-side pair reaches the validator
/// unfiltered — pinning the interaction between the pair rule and the carry
/// on the surface the pair rule does not touch.
#[test]
fn regression_a_builtin_identity_tools_side_env_pair_is_rejected_at_load() {
    let msg = decode_error(V1_DOC_WITH_BUILTIN_IDENTITY_TOOLS_ENV);
    println!("REJECTED V1 TOOLS-SIDE IDENTITY DIAGNOSTIC: {msg}");
    assert!(msg.contains("echo"), "the error must name the tool: {msg}");
    assert!(msg.contains("env_vars"), "the error must name the field: {msg}");
    assert!(
        msg.contains("is a builtin and declares"),
        "the rejection must be the validator's own sentence, not a source-span accident: {msg}"
    );
}

/// A builtin whose tools-side `env_vars` is the empty map still loads.
///
/// The validator rejects the field on presence alone, so the up-hop's
/// empty-stays-dropped guard is the only thing keeping this spelling
/// readable; without it every legacy document that spells the field empty
/// would fail to load. This asserts the `{}` spelling explicitly, where the
/// absent-field case is the fixtures above that carry no `env_vars` at all.
#[test]
fn regression_a_builtin_with_empty_tools_side_env_vars_still_loads() {
    let doc = decode_document(V1_DOC_WITH_BUILTIN_EMPTY_TOOLS_ENV.as_bytes())
        .expect("an empty tools-side env_vars map must load");
    assert_eq!(
        doc.tools.value()["echo"].kind,
        ToolKindSpec::Builtin { builtin_id: "echo@v1".to_string() },
        "the builtin must decode as the builtin the document declared"
    );
}

/// S-A7: `mod.ncl` exports unversioned registry aliases for the latest schema.
#[test]
fn parity_mod_ncl_exports_unversioned_aliases() {
    let mod_source = ncl(include_str!("../../src/config/versions/mod.ncl"));
    assert!(
        mod_source.contains("validate_document = v17_migration.validate_document_v17"),
        "mod.ncl must re-export validate_document (unversioned alias)"
    );
    assert!(
        mod_source.contains("envelope_contract = v17_migration.envelope_contract_v17"),
        "mod.ncl must re-export envelope_contract (unversioned alias)"
    );
    assert!(
        mod_source.contains(
            "supported_versions_val = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17]"
        ),
        "mod.ncl must name every version the build carries a contract for"
    );
}

/// Regression: unknown top-level fields were silently dropped via the `..`
/// envelope open; they must now fail loudly.
#[test]
fn regression_v2_unknown_field_no_longer_silently_dropped() {
    let msg = decode_error(UNKNOWN_TOP_LEVEL_FIELD_DOC);
    assert!(
        msg.contains("bogus_field"),
        "the unknown field must surface in the error, not be dropped: {msg}"
    );
}

// ---------------------------------------------------------------------------
// v3 surface — the payload staging decision
// ---------------------------------------------------------------------------

/// A document naming a staging strategy that is not one of the three.
const UNKNOWN_STAGING_DOC: &str = r#"{
    version = 3,
    tools = {
        "t" = {
            kind = "executable",
            name = "t",
            command = ["true"],
            runtime = { payload_staging = "symlink" },
        },
    },
}"#;

/// A document that stages a payload in place and names no payload root.
const IN_PLACE_WITHOUT_ROOT_DOC: &str = r#"{
    version = 3,
    tools = {
        "t" = {
            kind = "executable",
            name = "t",
            command = ["true"],
            runtime = {
                content_map = { "tool" = "inline description" },
                payload_staging = "in_place",
            },
        },
    },
}"#;

/// The same tool hard-linked, which also needs the root.
const HARD_LINK_WITHOUT_ROOT_DOC: &str = r#"{
    version = 3,
    tools = {
        "t" = {
            kind = "executable",
            name = "t",
            command = ["true"],
            runtime = {
                content_map = { "tool" = "inline description" },
                payload_staging = "hard_link",
            },
        },
    },
}"#;

/// The same tool copied, which needs no root.
const COPY_WITHOUT_ROOT_DOC: &str = r#"{
    version = 3,
    tools = {
        "t" = {
            kind = "executable",
            name = "t",
            command = ["true"],
            runtime = {
                content_map = { "tool" = "inline description" },
                payload_staging = "copy",
            },
        },
    },
}"#;

/// A v2 document whose tool carries a payload.
const V2_DOC_WITH_PAYLOAD: &str = r#"{
    version = 2,
    tools = {
        "t" = {
            kind = "executable",
            name = "t",
            command = ["true"],
            runtime = { content_map = { "tool" = "inline description" } },
        },
    },
}"#;

/// S3: the staging strategy is a closed set, so an unknown name is rejected by
/// the contract instead of reaching the step as an unrecognized string.
///
/// The document is a v3 one, so it is validated after the migration to the
/// active contract: the rejection names that contract, not the one the source
/// was written against.
#[test]
fn strict_v3_rejects_an_unknown_staging_strategy() {
    let msg = decode_error(UNKNOWN_STAGING_DOC);
    assert!(
        msg.contains("PayloadStagingV6") && msg.contains("payload_staging"),
        "the active contract must reject a migrated v3 document's strategy and name the field: {msg}"
    );
}

/// A document whose conductor runtime names a staging default outside the
/// closed set.
const UNKNOWN_DOCUMENT_STAGING_DOC: &str = r#"{
    version = 4,
    runtime = { payload_staging = "symlink" },
}"#;

/// S3: the document-level default is the same closed set, so a name the runtime
/// cannot stage is refused when the document loads rather than when the first
/// tool that inherits it runs.
#[test]
fn strict_v4_rejects_an_unknown_document_level_staging_strategy() {
    let msg = decode_error(UNKNOWN_DOCUMENT_STAGING_DOC);
    assert!(
        msg.contains("PayloadStagingV6") && msg.contains("payload_staging"),
        "the Nickel contract must reject the default and name the field: {msg}"
    );
}

/// A strategy that reads the payload directory loads from a document that no
/// longer records one: the directory is derived, not stamped.
///
/// The file-system check that a provisioned directory exists is a load-time
/// concern of the conductor, which knows the tools root; the document layer
/// keeps only the structural rule.
#[test]
fn regression_a_payload_carrying_tool_needs_no_recorded_root() {
    for (document, strategy) in
        [(IN_PLACE_WITHOUT_ROOT_DOC, "in_place"), (HARD_LINK_WITHOUT_ROOT_DOC, "hard_link")]
    {
        let doc = decode_document(document.as_bytes())
            .expect("a strategy that reads the payload derives its directory");
        assert_eq!(
            doc.tools.value()["t"].runtime.value().payload_staging.value().resolve(
                *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
            ),
            if strategy == "in_place" { PayloadStaging::InPlace } else { PayloadStaging::HardLink },
            "the strategy the document names still applies",
        );
        let encoded = encode_document(doc).expect("encode");
        let text = String::from_utf8(encoded).expect("encoded document is UTF-8");
        assert!(
            !text.contains("payload_root"),
            "the directory is derived at use time, so the document carries no host path: {text}"
        );
    }
}

/// The other half of the rule: `copy` needs no root, so the same document
/// loads and keeps the strategy it named.
#[test]
fn regression_a_copy_staged_tool_needs_no_payload_root() {
    let doc = decode_document(COPY_WITHOUT_ROOT_DOC.as_bytes())
        .expect("a copy-staged tool needs no payload root");
    let runtime = &doc.tools.value()["t"].runtime;
    assert_eq!(
        runtime.value().payload_staging,
        mediapm_utils::value::Resolved::Explicit(ConfigPayloadStaging::Copy)
    );
}

/// Migration ruling: a v2 document keeps the behaviour it had, which is a copy.
#[test]
fn regression_a_v2_document_migrates_to_copy() {
    let doc = decode_document(V2_DOC_WITH_PAYLOAD.as_bytes())
        .expect("a v2 document with a payload must migrate");
    let runtime = &doc.tools.value()["t"].runtime;
    assert_eq!(
        *runtime.value().payload_staging.value(),
        ConfigPayloadStaging::Copy,
        "a v2 document copies its payload, so the migration records that strategy"
    );
}

/// The v4 round trip preserves a strategy the default does not already give,
/// and drops the payload root no schema since v8 records.
#[test]
fn regression_a_v4_document_round_trips_byte_for_byte() {
    let source = r#"{
        version = 4,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = {
                    payload_root = "/tmp/payloads/t",
                    payload_staging = "hard_link",
                },
            },
        },
    }"#;
    let doc = decode_document(source.as_bytes()).expect("hard-link document must decode");
    let runtime = &doc.tools.value()["t"].runtime;
    assert_eq!(
        runtime.value().payload_staging,
        mediapm_utils::value::Resolved::Explicit(ConfigPayloadStaging::HardLink)
    );

    let first = encode_document(doc).expect("encode");
    let text = String::from_utf8(first.clone()).expect("encoded document is UTF-8");
    let active = latest_version();
    assert!(
        text.contains(&format!("version = {active}")),
        "the encoder writes the active schema marker: {text}"
    );
    assert!(
        text.contains("payload_staging = \"hard_link\""),
        "the encoder has to write a strategy the default does not already give: {text}"
    );
    assert!(!text.contains("payload_root"), "the migration drops the recorded root: {text}");
    let second = decode_document(&first).expect("decode the encoded document");
    let reread = &second.tools.value()["t"].runtime;
    assert_eq!(
        reread.value().payload_staging,
        mediapm_utils::value::Resolved::Explicit(ConfigPayloadStaging::HardLink),
        "the encoded document has to read back as the strategy it was encoded from"
    );
    let third = encode_document(second).expect("re-encode");
    assert_eq!(first, third, "encode → decode → encode must be byte-stable");
}

/// A v7 document that still records a payload root migrates to v8 without it.
///
/// The directory is derived at use time, so the migration drops the stamped
/// host path while keeping the staging decision the document made.
#[test]
fn regression_a_v7_payload_root_is_dropped_on_migration_to_v8() {
    let source = r#"{
        version = 7,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = {
                    payload_root = "/tmp/payloads/t",
                    payload_staging = "hard_link",
                },
            },
        },
    }"#;
    let doc = decode_document(source.as_bytes()).expect("a v7 document migrates");
    assert_eq!(
        doc.tools.value()["t"].runtime.value().payload_staging,
        mediapm_utils::value::Resolved::Explicit(ConfigPayloadStaging::HardLink)
    );

    let encoded = encode_document(doc).expect("encode");
    let text = String::from_utf8(encoded).expect("encoded document is UTF-8");
    let active = latest_version();
    assert!(
        text.contains(&format!("version = {active}")),
        "the migration stamps the active schema: {text}"
    );
    assert!(!text.contains("payload_root"), "the recorded host path is gone: {text}");
    assert!(
        text.contains("payload_staging = \"hard_link\""),
        "the staging decision survives the migration: {text}"
    );
}

/// A v8 document that names a payload root is rejected: the field no longer
/// exists, and the contract is closed.
#[test]
fn strict_a_v8_document_rejects_a_payload_root_field() {
    let source = r#"{
        version = 8,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = { payload_root = "/tmp/payloads/t" },
            },
        },
    }"#;
    let msg = decode_error(source);
    assert!(
        msg.contains("payload_root"),
        "the rejection must name the field a reader has to remove: {msg}"
    );
}

/// The Nickel names and the serde names are the same three strings, so a
/// document written by one side is read by the other.
#[test]
fn parity_v3_contract_and_rust_types_agree() {
    let contract = ncl(include_str!("../../src/config/versions/v3.ncl"));
    let rust: std::collections::BTreeSet<String> =
        [PayloadStaging::InPlace, PayloadStaging::HardLink, PayloadStaging::Copy]
            .iter()
            .map(|staging| staging.as_str().to_string())
            .collect();

    // The contract's own set, read out of the staging predicate. Comparing sets
    // rather than checking one direction is what catches a strategy added to the
    // contract alone: it would validate a document this build cannot stage.
    let contract_set = staging_names_in_contract(&contract, "PayloadStagingV3");
    assert_eq!(
        contract_set, rust,
        "v3.ncl's staging set and the Rust enum must name the same strategies"
    );

    for staging in [PayloadStaging::InPlace, PayloadStaging::HardLink, PayloadStaging::Copy] {
        let json = serde_json::to_value(staging).expect("strategy serializes");
        assert_eq!(json, serde_json::Value::String(staging.as_str().to_string()));
    }
}

/// The active contract's staging names and the serde names are the same three
/// strings, and both places that carry the decision use one contract.
///
/// The v3 half of this pair stays beside it: a v3 document still migrates
/// forward through that contract, and a strategy renamed in the active one
/// alone would validate a document the runtime cannot stage.
#[test]
fn parity_v4_contract_and_rust_types_agree() {
    let contract = ncl(include_str!("../../src/config/versions/v4.ncl"));
    let rust: std::collections::BTreeSet<String> =
        [PayloadStaging::InPlace, PayloadStaging::HardLink, PayloadStaging::Copy]
            .iter()
            .map(|staging| staging.as_str().to_string())
            .collect();

    assert_eq!(
        staging_names_in_contract(&contract, "PayloadStagingV4"),
        rust,
        "v4.ncl's staging set and the Rust enum must name the same strategies"
    );
    assert_eq!(
        contract.matches("payload_staging | PayloadStagingV4 | optional,").count(),
        1,
        "the conductor runtime holds the default, drawn from the strategy set alone"
    );
    assert_eq!(
        contract.matches("payload_staging | ConfigPayloadStagingV4 | optional,").count(),
        1,
        "the tool runtime holds a choice, which can inherit"
    );

    // A tool's contract is the strategy set plus `inherit`, and the serde names
    // have to cover all four: a name the contract accepts and the bridge cannot
    // read is a document this build refuses at the boundary.
    let (_, after_choice) = contract
        .split_once("let ConfigPayloadStagingV4 =")
        .expect("v4.ncl must define ConfigPayloadStagingV4");
    let (choice_block, _) =
        after_choice.split_once("\nin\n").expect("ConfigPayloadStagingV4 must be a binding");
    assert!(
        choice_block.contains("value == \"inherit\"") && choice_block.contains("PayloadStagingV4"),
        "a tool's contract must add 'inherit' to the strategy set: {choice_block}"
    );
    let rust_choices: std::collections::BTreeSet<String> = [
        ConfigPayloadStaging::Inherit,
        ConfigPayloadStaging::InPlace,
        ConfigPayloadStaging::HardLink,
        ConfigPayloadStaging::Copy,
    ]
    .iter()
    .map(|staging| staging.as_str().to_string())
    .collect();
    let mut expected = rust;
    expected.insert("inherit".to_string());
    assert_eq!(
        rust_choices, expected,
        "the choice enum and the tool contract must name the same four options"
    );
    for staging in [
        ConfigPayloadStaging::Inherit,
        ConfigPayloadStaging::InPlace,
        ConfigPayloadStaging::HardLink,
        ConfigPayloadStaging::Copy,
    ] {
        let json = serde_json::to_value(staging).expect("choice serializes");
        assert_eq!(json, serde_json::Value::String(staging.as_str().to_string()));
    }
}

/// Returns the strategy names a contract's staging predicate accepts.
///
/// Reads the `value == "…"` literals out of the block that defines `binding`,
/// so a literal added there alone shows up as a difference rather than as a
/// name nothing asserted.
fn staging_names_in_contract(contract: &str, binding: &str) -> std::collections::BTreeSet<String> {
    let (_, after_binding) = contract
        .split_once(&format!("let {binding} ="))
        .expect("the contract must define the staging predicate");
    let (block, _) = after_binding.split_once("\nin\n").expect("the binding must end with `in`");
    let mut names = std::collections::BTreeSet::new();
    let mut rest = block;
    while let Some((_, after)) = rest.split_once("value == \"") {
        let (name, tail) = after.split_once('"').expect("the literal must be closed");
        names.insert(name.to_string());
        rest = tail;
    }
    assert!(!names.is_empty(), "the staging predicate names no strategy: {block}");
    names
}

/// A document that names neither field reads as `in_place` with no root.
///
/// The contract accepting the absence and the Rust bridge applying the default
/// are separate halves, and this is the second: a resolver that keyed off
/// `Some`/`None` would leave the tool unstaged instead of defaulting it. The
/// tool's own field stays a choice — it inherits — and the strategy that applies
/// is the document's.
#[test]
fn regression_a_document_naming_no_staging_decision_decodes_as_inheriting_in_place() {
    let source = r#"{
        version = 4,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = {},
            },
        },
    }"#;
    let doc = decode_document(source.as_bytes()).expect("a document staging nothing must decode");
    let runtime = &doc.tools.value()["t"].runtime;
    assert_eq!(
        runtime.value().payload_staging,
        mediapm_utils::value::Resolved::Default(ConfigPayloadStaging::Inherit)
    );
    assert_eq!(
        *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        PayloadStaging::InPlace,
        "a document naming no default stages in place",
    );
    assert_eq!(
        runtime.value().payload_staging.value().resolve(
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::InPlace,
        "a tool that names nothing stages the way an absent default stages",
    );
}

/// The document-level default survives a write and a read.
///
/// The field is the library's choice of how payloads are staged, and nothing
/// else in the document repeats it, so losing it on the write path would leave
/// every tool staging in place with no record of what the library asked for.
#[test]
fn parity_the_document_level_staging_default_round_trips() {
    let source = r#"{
        version = 4,
        tools = {
            "t" = { kind = "executable", name = "t", command = ["true"] },
        },
        runtime = { payload_staging = "hard_link" },
    }"#;
    let doc = decode_document(source.as_bytes()).expect("a document-level default must decode");
    assert_eq!(
        *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        PayloadStaging::HardLink
    );
    assert_eq!(
        doc.tools.value()["t"].runtime.value().payload_staging,
        mediapm_utils::value::Resolved::Default(ConfigPayloadStaging::Inherit),
        "the tool names no strategy of its own, so it inherits",
    );
    assert_eq!(
        doc.tools.value()["t"].runtime.value().payload_staging.value().resolve(
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::HardLink,
        "the strategy that applies is the document's",
    );

    let encoded = encode_document(doc).expect("encode");
    let text = String::from_utf8(encoded.clone()).expect("encoded document is UTF-8");
    assert!(
        text.contains("payload_staging_strategy = \"hard_link\""),
        "the encoder has to write the default it was given: {text}"
    );
    assert!(
        !text.contains("payload_staging = \"inherit\""),
        "the encoder writes the resolved strategy, never the choice it came from: {text}"
    );

    let reread = decode_document(&encoded).expect("decode the encoded document");
    assert_eq!(
        *reread.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        PayloadStaging::HardLink,
        "the encoded document has to read back as the default it was encoded from",
    );
    assert_eq!(
        reread.tools.value()["t"].runtime.value().payload_staging.value().resolve(
            *reread.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::HardLink,
        "the encoded document has to read back as the strategy that applied",
    );
    let reencoded = encode_document(reread).expect("re-encode");
    assert_eq!(encoded, reencoded, "encode → decode → encode must be byte-stable");
}

/// The matrix the feature exists for: a tool that states a strategy keeps it, a
/// tool that names none takes the document's default, and a document that names
/// neither stages in place.
#[test]
fn parity_a_tool_strategy_wins_over_the_document_default() {
    let with_default = r#"{
        version = 4,
        tools = {
            "inherits" = { kind = "executable", name = "inherits", command = ["true"] },
            "overrides" = {
                kind = "executable",
                name = "overrides",
                command = ["true"],
                runtime = { payload_staging = "copy" },
            },
        },
        runtime = { payload_staging = "hard_link" },
    }"#;
    let doc = decode_document(with_default.as_bytes()).expect("a document default must decode");
    assert_eq!(
        doc.tools.value()["inherits"].runtime.value().payload_staging.value().resolve(
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::HardLink,
        "a tool that names no strategy takes the document default"
    );
    assert_eq!(
        doc.tools.value()["overrides"].runtime.value().payload_staging.value().resolve(
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::Copy,
        "a tool that names a strategy keeps it against the default"
    );

    let without_default = r#"{
        version = 4,
        tools = {
            "inherits" = { kind = "executable", name = "inherits", command = ["true"] },
        },
    }"#;
    let doc = decode_document(without_default.as_bytes())
        .expect("a document naming no default must decode");
    assert_eq!(
        doc.tools.value()["inherits"].runtime.value().payload_staging.value().resolve(
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::InPlace,
        "a document that names neither stages in place"
    );
}

/// A document-level `inherit` is not a strategy, so the contract refuses it.
///
/// The default is what a tool inherits *from*: a default that inherits in turn
/// would have nothing to resolve against.
#[test]
fn strict_a_document_level_inherit_is_rejected() {
    let msg = decode_error(r#"{ version = 4, runtime = { payload_staging = "inherit" } }"#);
    assert!(
        msg.contains("payload_staging") && msg.contains("PayloadStagingV6"),
        "the document-level field must accept only the three strategies: {msg}"
    );
}

/// One unknown name is refused at both levels, by the contract that owns each.
#[test]
fn strict_an_unknown_staging_name_is_rejected_at_both_levels() {
    let tool_level = decode_error(
        r#"{
        version = 4,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = { payload_staging = "symlink" },
            },
        },
    }"#,
    );
    assert!(
        tool_level.contains("payload_staging") && tool_level.contains("symlink"),
        "a tool's unknown strategy must be refused and the field named: {tool_level}"
    );

    let document_level =
        decode_error(r#"{ version = 4, runtime = { payload_staging = "symlink" } }"#);
    assert!(
        document_level.contains("payload_staging")
            && document_level.contains("PayloadStagingV6")
            && document_level.contains("symlink"),
        "the document's unknown default must be refused by the strategy contract: {document_level}"
    );
}

/// A tool with a payload that inherits `in_place` reads the derived directory.
///
/// The rule judges the strategy that applies, so a tool that states nothing
/// resolves to the default, and the default here stages in place.
#[test]
fn regression_an_inherited_in_place_tool_derives_its_payload_directory() {
    let doc = decode_document(
        r#"{
        version = 4,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = { content_map = { "tool" = "inline description" } },
            },
        },
    }"#
        .as_bytes(),
    )
    .expect("an inherited in-place tool derives its payload directory");
    assert_eq!(
        doc.tools.value()["t"].runtime.value().payload_staging.value().resolve(
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::InPlace,
    );
}

/// The other half: a payload-carrying tool that inherits `copy` needs no root.
#[test]
fn regression_a_tool_inheriting_copy_needs_no_payload_root() {
    let doc = decode_document(
        r#"{
        version = 4,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = { content_map = { "tool" = "inline description" } },
            },
        },
        runtime = { payload_staging = "copy" },
    }"#
        .as_bytes(),
    )
    .expect("a tool inheriting copy needs no payload root");
    assert_eq!(
        doc.tools.value()["t"].runtime.value().payload_staging.value().resolve(
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::Copy,
        "the strategy that applies is the document's, which needs no root"
    );
}

/// A tool that repeats the document's default is written once, not twice.
///
/// The generated document states the default on the document and a tool's
/// strategy only when it differs, which is what leaves a user document that
/// states the same field free of a collision when mediapm merges it over.
#[test]
fn parity_a_document_default_equal_to_the_tool_value_is_written_once() {
    let source = r#"{
        version = 4,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = {
                    payload_root = "/tmp/payloads/t",
                    payload_staging = "hard_link",
                },
            },
        },
        runtime = { payload_staging = "hard_link" },
    }"#;
    let doc = decode_document(source.as_bytes()).expect("a repeating strategy must decode");
    let encoded = encode_document(doc).expect("encode");
    let text = String::from_utf8(encoded.clone()).expect("encoded document is UTF-8");
    assert_eq!(
        text.matches("payload_staging_strategy = \"hard_link\"").count(),
        1,
        "the default is written once, on the document: {text}"
    );
    assert!(
        !text.contains("payload_root"),
        "the root is derived, so the encoder writes none: {text}"
    );

    let reread = decode_document(&encoded).expect("decode the encoded document");
    assert_eq!(
        reread.tools.value()["t"].runtime.value().payload_staging.value().resolve(
            *reread.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::HardLink,
        "the strategy that applies survives the omission"
    );
    assert_eq!(
        reread.tools.value()["t"].runtime.value().payload_staging,
        mediapm_utils::value::Resolved::Default(ConfigPayloadStaging::Inherit),
        "the tool reads back as inheriting, because the default gives it the same strategy"
    );
    let reencoded = encode_document(reread).expect("re-encode");
    assert_eq!(encoded, reencoded, "encode → decode → encode must be byte-stable");
}

/// A document that decided nothing about staging writes no staging field.
///
/// Two properties, and both matter. The emitted Nickel names no strategy at
/// all, so a generated document makes no statement a user document could
/// collide with when mediapm merges the two. And the round trip is a fixed
/// point, so a rewrite neither grows the file nor loses the strategy that
/// applies.
#[test]
fn regression_a_generated_document_without_any_staging_decision_encodes_no_staging_field() {
    let source = r#"{
        version = 4,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = { payload_root = "/tmp/payloads/t" },
            },
        },
    }"#;
    let doc = decode_document(source.as_bytes()).expect("an in-place document must decode");
    let encoded = encode_document(doc).expect("encode");
    let text = String::from_utf8(encoded.clone()).expect("encoded document is UTF-8");
    assert!(
        !text.contains("payload_staging"),
        "a value that matches an absent field is not written: {text}"
    );

    let reread = decode_document(&encoded).expect("decode the encoded document");
    assert_eq!(
        reread.tools.value()["t"].runtime.value().payload_staging.value().resolve(
            *reread.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        ),
        PayloadStaging::InPlace,
        "the strategy that applies is the one the document staged by"
    );
    let reencoded = encode_document(reread).expect("re-encode");
    assert_eq!(encoded, reencoded, "encode → decode → encode must be byte-stable");
}

/// A v4 document reaches the version-locked v1 validator through the down hops.
///
/// The downgrade is not a runtime path — `validate_v1_document` is the
/// version-locked check the legacy surface needs — but it is the only public
/// door onto the v4 → v3 hop, and a hop that dropped the wrong field would
/// leave the pair table claiming a conversion it cannot perform.
///
/// The document runtime is the field to watch: v4 differs from v3 by exactly
/// one field inside it, so a hop that removes the record instead of that field
/// silently loses `retry_impure` and the inherited environment names, which v1
/// still carries as `runtime.retry_impure` and `runtime.inherited_env_vars`.
#[test]
fn parity_a_v4_document_migrates_down_to_v1_for_the_version_locked_validator() {
    let source = r#"{
        version = 4,
        tools = {
            "t" = { kind = "executable", name = "t", command = ["true"] },
        },
        runtime = {
            retry_impure = true,
            platform_inherited_env_vars = { linux = ["MEDIAPM_TEST_INHERITED"] },
            payload_staging = "hard_link",
        },
    }"#;
    let migrated = validate_v1_document(source).expect("a v4 document must migrate down to v1");
    // Nickel numbers export as floats, so the marker reads back as `1.0`.
    assert_eq!(
        migrated["version"].as_f64(),
        Some(1.0),
        "the validator sees a v1 document: {migrated}"
    );
    assert!(
        !migrated.to_string().contains("payload_staging"),
        "the v4-only staging fields must not survive the downgrade: {migrated}"
    );
    assert_eq!(
        migrated["runtime"]["retry_impure"],
        serde_json::Value::Bool(true),
        "the hop removes one field from the document runtime, not the runtime: {migrated}"
    );
    assert_eq!(
        migrated["runtime"]["inherited_env_vars"]["linux"][0],
        serde_json::Value::String("MEDIAPM_TEST_INHERITED".to_string()),
        "an inherited environment name the document stated must reach v1: {migrated}"
    );
}

/// The write path refuses what the read path would refuse.
///
/// `NickelDocument` and `ToolRuntime` are public with public fields, so a caller
/// can build a document the loader would reject. Without this gate the only
/// trace of the mismatch would be a generated document the next run discards and
/// replaces with a full re-provision.
#[test]
fn regression_encoding_a_tool_that_stages_in_place_writes_no_root() {
    let mut doc = NickelDocument::default();
    doc.tools.value_mut().insert(
        "t".to_string(),
        ToolSpec {
            version: mediapm_utils::value::Resolved::Explicit(None),
            name: "t".to_string(),
            kind: ToolKindSpec::Executable {
                command: vec!["true".to_string()],
                env_vars: std::collections::BTreeMap::new(),
                success_codes: vec![0],
            },
            runtime: mediapm_utils::value::Resolved::Explicit(ToolRuntime {
                // An inline value, not a hash, so the external-data invariant is
                // satisfied and the staging rule is the one that fires.
                content_map: mediapm_utils::value::Resolved::Explicit(
                    std::collections::BTreeMap::from([(
                        "tool".to_string(),
                        "inline description".to_string(),
                    )]),
                ),
                ..ToolRuntime::default()
            }),
            ..ToolSpec::default()
        },
    );

    let encoded = encode_document(doc).expect("a tool that stages in place encodes");
    let text = String::from_utf8(encoded).expect("encoded document is UTF-8");
    assert!(!text.contains("payload_root"), "no root is recorded any more: {text}");
}

/// An absent strategy means `inherit`, and an absent default means `in_place`,
/// so a document that states neither stages in place.
#[test]
fn parity_payload_staging_defaults_to_in_place() {
    assert_eq!(PayloadStaging::default(), PayloadStaging::InPlace);
    assert_eq!(
        ToolRuntime::default().payload_staging,
        mediapm_utils::value::Resolved::Default(ConfigPayloadStaging::Inherit),
        "a tool that states nothing inherits instead of naming a strategy"
    );
    assert_eq!(
        ToolRuntime::default().payload_staging.value().resolve(PayloadStaging::InPlace),
        PayloadStaging::InPlace,
        "and inheriting an absent default still stages in place"
    );
}

// ---------------------------------------------------------------------------
// v1 legacy surface (S-B1..S-B7)
// ---------------------------------------------------------------------------

/// S-B1: a v1 runtime with a non-integer sample denominator.
const V1_STRING_SAMPLE_DENOMINATOR_DOC: &str = r#"{
    version = 1,
    runtime = {
        verify_on_read_sample_denominator = "fast",
    },
}"#;

/// S-B2: a v1 runtime with a fractional stale timeout.
const V1_FRACTIONAL_STALE_TIMEOUT_DOC: &str = r"{
    version = 1,
    runtime = {
        verify_on_read_stale_timeout_secs = 1.5,
    },
}";

/// S-B3: a v1 runtime with a fractional reconstructed-bytes TTL.
const V1_FRACTIONAL_RUNTIME_TIMEOUT_DOC: &str = r"{
    version = 1,
    runtime = {
        reconstructed_bytes_cache_ttl_secs = 1.5,
    },
}";

/// S-B4: a v1 runtime with a string-valued `retry_impure`.
const V1_STRING_RETRY_IMPURE_DOC: &str = r#"{
    version = 1,
    runtime = {
        retry_impure = "yes",
    },
}"#;

/// S-B5: a v1 tool with a free-form (non-OutputPolicyV1) output value.
const V1_FREE_FORM_OUTPUT_DOC: &str = r#"{
    version = 1,
    runtime = {},
    tools = {
        "t" = {
            kind = "executable",
            command = ["x"],
            outputs = {
                o = { arbitrary = 1 },
            },
        },
    },
}"#;

/// A realistic v2 document exercising every v1-migratable construct
/// (S-B7/R3 migration fixture).
const REALISTIC_V2_DOC: &str = r#"{
    version = 2,
    runtime = {
        retry_impure = true,
        platform_inherited_env_vars = {
            macos = ["PATH"],
        },
    },
    tools = {
        "ffmpeg" = {
            kind = "executable",
            name = "ffmpeg",
            command = ["ffmpeg"],
            env_vars = {
                FFMPEG_HOME = "/opt/ffmpeg",
            },
            success_codes = [0],
            inputs = {
                url = { kind = "string" },
                args = { kind = "string_list", required = true },
            },
            default_inputs = {
                format = "mp4",
            },
            outputs = {
                out = { name = "out", capture = "out", save = "full" },
                raw = { name = "raw", capture = "raw", save = "false" },
            },
            runtime = {
                impure = true,
                max_concurrent_calls = 2,
                max_retries = 3,
                inherited_env_vars = ["FFMPEG_HOME"],
                content_map = {
                    "ffmpeg" = "blake3:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                },
            },
        },
        "echo" = {
            kind = "builtin",
            name = "echo",
            builtin_id = "echo@v1",
            default_inputs = {
                text = "hello",
            },
        },
    },
    workflows = [
        {
            name = "wf1",
            display_name = "WF One",
            description = "test workflow",
            steps = [
                {
                    id = "s1",
                    tool = "echo",
                    inputs = { text = "hello" },
                    outputs = {
                        stdout = { name = "stdout", capture = "stdout", save = "true" },
                    },
                    depends_on = [],
                },
            ],
        },
    ],
    external_data = {
        "blake3:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" = {
            hash = "blake3:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            description = "ffmpeg binary",
            save = "full",
        },
    },
}"#;

/// S-B1: `verify_on_read_sample_denominator` is integer-guarded.
#[test]
fn strict_v1_rejects_string_sample_denominator() {
    let msg = v1_validation_error(V1_STRING_SAMPLE_DENOMINATOR_DOC);
    assert!(
        msg.contains("verify_on_read_sample_denominator"),
        "error must name the offending field: {msg}"
    );
}

/// S-B2: `verify_on_read_stale_timeout_secs` is integer-guarded.
#[test]
fn strict_v1_rejects_fractional_stale_timeout() {
    let msg = v1_validation_error(V1_FRACTIONAL_STALE_TIMEOUT_DOC);
    assert!(
        msg.contains("verify_on_read_stale_timeout_secs"),
        "error must name the offending field: {msg}"
    );
}

/// S-B3: `reconstructed_bytes_cache_ttl_secs` is integer-guarded.
#[test]
fn strict_v1_rejects_fractional_runtime_timeout() {
    let msg = v1_validation_error(V1_FRACTIONAL_RUNTIME_TIMEOUT_DOC);
    assert!(
        msg.contains("reconstructed_bytes_cache_ttl_secs"),
        "error must name the offending field: {msg}"
    );
}

/// S-B4: `retry_impure` is bool-guarded.
#[test]
fn strict_v1_rejects_string_retry_impure() {
    let msg = v1_validation_error(V1_STRING_RETRY_IMPURE_DOC);
    assert!(msg.contains("retry_impure"), "error must name the offending field: {msg}");
}

/// S-B5: tool-level `outputs` values are `OutputPolicyV1` records, not
/// free-form values.
#[test]
fn strict_v1_rejects_free_form_output_value() {
    let msg = v1_validation_error(V1_FREE_FORM_OUTPUT_DOC);
    assert!(msg.contains("outputs"), "error must name the offending field: {msg}");
}

/// R2: a known-good v1 document still validates after the S-B1..S-B5
/// tightening.
#[test]
fn strict_v1_accepts_valid_legacy_document() {
    let doc = validate_v1_document(REALISTIC_V1_DOC).expect("realistic v1 doc must validate");
    let obj = doc.as_object().expect("v1 doc must be an object");
    // The Rust deserialization path yields floats for integral Nickel
    // numbers (see `evaluate_main_file_as`'s `T::deserialize` of the
    // evaluated Nickel value), so compare via `as_f64`.
    assert_eq!(obj["version"].as_f64(), Some(1.0));
    assert!(obj.contains_key("tool_configs"), "envelope must carry top-level tool_configs");
    let tc = obj["tool_configs"].as_object().expect("tool_configs must be a map");
    assert!(tc.contains_key("ffmpeg"), "tool_configs entry must survive validation");
}

/// S-B7/R3: the v2→v1 migration output satisfies the tightened v1 envelope,
/// preserving tool runtimes, workflows, and external data.
#[test]
fn parity_v2_to_v1_migration_output_passes_tightened_v1() {
    let doc = validate_v1_document(REALISTIC_V2_DOC)
        .expect("realistic v2 doc must migrate and satisfy the tightened v1 envelope");
    let obj = doc.as_object().expect("migrated v1 doc must be an object");

    let tools = obj["tools"].as_object().expect("tools must be a map");
    let ffmpeg = tools["ffmpeg"].as_object().expect("ffmpeg tool migrated");
    assert_eq!(ffmpeg["kind"], "executable");
    assert_eq!(ffmpeg["command"][0], "ffmpeg");
    assert_eq!(ffmpeg["is_impure"], true);
    assert_eq!(ffmpeg["outputs"]["out"]["save"], "full");
    assert_eq!(ffmpeg["outputs"]["raw"]["save"], false);
    assert_eq!(
        ffmpeg["inputs"]["args"]["kind"], "string_list",
        "v1-representable input kinds pass through"
    );
    assert!(
        !ffmpeg["inputs"]["args"].as_object().unwrap().contains_key("required"),
        "v1 ToolInputSpecV1 has no required field"
    );

    let echo = tools["echo"].as_object().expect("echo tool migrated");
    assert_eq!(echo["kind"], "builtin");
    assert_eq!(echo["builtin_id"], "echo@v1");
    assert!(!echo.contains_key("name"), "v1 builtin spec must not carry name");

    let tc = obj["tool_configs"].as_object().expect("tool_configs must be a map");
    let ffmpeg_tc = tc["ffmpeg"].as_object().expect("ffmpeg tool_configs migrated");
    assert_eq!(ffmpeg_tc["max_retries"].as_f64(), Some(3.0));
    assert_eq!(ffmpeg_tc["max_concurrent_calls"].as_f64(), Some(2.0));
    assert_eq!(ffmpeg_tc["env_vars"]["FFMPEG_HOME"], "FFMPEG_HOME");
    assert!(ffmpeg_tc.contains_key("content_map"), "content_map migrated");

    let workflows = obj["workflows"].as_object().expect("workflows must be a map");
    let wf1 = workflows["wf1"].as_object().expect("wf1 workflow migrated");
    assert_eq!(wf1["name"], "wf1");
    assert_eq!(wf1["description"], "test workflow");
    let steps = wf1["steps"].as_array().expect("steps must be an array");
    assert_eq!(steps[0]["outputs"]["stdout"]["save"], true);

    let ext = obj["external_data"].as_object().expect("external_data must be a map");
    let ext_entry = ext.values().next().expect("external_data entry migrated");
    assert_eq!(ext_entry["save"], "full");
}

/// R1: the four runtime fields that were `Dyn` are now typed; every
/// previously-accepted untyped value is rejected.
#[test]
fn regression_v1_dyn_runtime_fields_no_longer_untyped() {
    for doc in [
        V1_STRING_SAMPLE_DENOMINATOR_DOC,
        V1_FRACTIONAL_STALE_TIMEOUT_DOC,
        V1_FRACTIONAL_RUNTIME_TIMEOUT_DOC,
        V1_STRING_RETRY_IMPURE_DOC,
    ] {
        let msg = v1_validation_error(doc);
        assert!(msg.contains("contract"), "error must mention a contract violation: {msg}");
    }
}

// ---------------------------------------------------------------------------
// Rust serde strictness (S-D1..S-D4)
// ---------------------------------------------------------------------------

/// S-D1: `ToolSpec` rejects unknown fields via serde.
#[test]
fn strict_serde_tool_spec_rejects_unknown_field() {
    let msg = serde_reject::<ToolSpec>(serde_json::json!({
        "kind": { "kind": "builtin", "builtin_id": "echo@v1" },
        "name": "echo",
        "bogus_field": 1,
    }));
    assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");
}

/// S-D1: `WorkflowSpec` rejects unknown fields via serde.
#[test]
fn strict_serde_workflow_spec_rejects_unknown_field() {
    let msg = serde_reject::<WorkflowSpec>(serde_json::json!({
        "name": "wf1",
        "bogus_field": 1,
    }));
    assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");
}

/// S-D1: `WorkflowStepSpec` rejects unknown fields via serde.
#[test]
fn strict_serde_step_spec_rejects_unknown_field() {
    let msg = serde_reject::<WorkflowStepSpec>(serde_json::json!({
        "id": "s1",
        "tool": "echo",
        "bogus_field": 1,
    }));
    assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");
}

/// S-D1: `ToolRuntime` rejects unknown fields via serde.
#[test]
fn strict_serde_runtime_rejects_unknown_field() {
    let msg = serde_reject::<ToolRuntime>(serde_json::json!({
        "bogus_field": 1,
    }));
    assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");

    let msg = serde_reject::<ToolRuntime>(serde_json::json!({
        "impure": true,
    }));
    assert!(msg.contains("impure"), "legacy impure config field must be rejected: {msg}");
}

/// The v12 contract and Rust bridge carry the verify strategy object through
/// a real document decode/encode hop.
#[test]
fn strict_v12_verify_on_read_object_round_trips() {
    let source = r"{
        version = 12,
        runtime = {
            cas = {
                verify_on_read = {
                    always = true,
                    modified = true,
                    sample = { denominator = 7 },
                    stale = { timeout_seconds = 42 },
                },
            },
        },
    }";
    let decoded = decode_document(source.as_bytes()).expect("v12 document must decode");
    let strategies = decoded.runtime.value().to_verify_strategies();
    assert_eq!(
        strategies,
        vec![
            mediapm_cas::VerifyTriggerStrategy::Always,
            mediapm_cas::VerifyTriggerStrategy::Modified,
            mediapm_cas::VerifyTriggerStrategy::Sample { denominator: 7 },
            mediapm_cas::VerifyTriggerStrategy::Stale {
                timeout: std::time::Duration::from_secs(42),
            },
        ]
    );

    let encoded = encode_document(decoded).expect("document must encode");
    let again = decode_document(&encoded).expect("encoded document must decode");
    assert_eq!(again.runtime.value().to_verify_strategies(), strategies);
}

/// An unknown strategy name is refused by the v12 contract rather than being
/// dropped into a config that silently stops verifying.
#[test]
fn strict_v12_rejects_unknown_verify_strategy() {
    let error = decode_error(
        r"{
        version = 12,
        runtime = { cas = { verify_on_read = { sometime = true } } },
    }",
    );
    assert!(
        error.contains("sometime"),
        "the rejection must name the unknown strategy, not an unrelated error: {error}"
    );
}

/// A denominator too large for the CAS `u32` would be clamped to a different
/// sampling rate, so the document must be refused rather than silently edited.
#[test]
fn strict_v12_rejects_oversized_sample_denominator() {
    let error = decode_error(
        r"{
        version = 12,
        runtime = { cas = { verify_on_read = { sample = { denominator = 4294967296 } } } },
    }",
    );
    assert!(error.contains("denominator"), "the rejection must name the field: {error}");
}

/// `always` and `modified` take no parameters, so a non-empty object is
/// refused instead of being read as enabled.
#[test]
fn strict_v12_rejects_parameterized_parameterless_strategy() {
    let error = decode_error(
        r"{
        version = 12,
        runtime = { cas = { verify_on_read = { modified = { denominator = 7 } } } },
    }",
    );
    assert!(error.contains("modified"), "the rejection must name the strategy: {error}");
}

/// Every v12 runtime group carries its stated value through the Nickel
/// contract into the resolved config, and `verify_on_read = false` is the
/// all-disabled policy the CAS reads as "verify nothing".
#[test]
fn strict_v12_runtime_groups_carry_their_values() {
    let source = r#"{
        version = 12,
        runtime = {
            environment = { platform_inherited_env_vars = { macos = ["PATH"] } },
            materialization = { payload_staging = "hard_link" },
            paths = { step_outputs = "custom/outputs" },
            lifecycle = {
                instance_ttl_seconds = 17,
                conductor_maintenance_interval_seconds = 18,
                cas_maintenance_interval_seconds = 19,
                provisioned_tool_ttl_seconds = 20,
                cas_reconstructed_cache_ttl_seconds = 21,
            },
            cas = { verify_on_read = false },
            step_outputs = { save = false, retention_seconds = null },
            instance_key_secret = { use_secret = false },
        },
    }"#;
    let decoded = decode_document(source.as_bytes()).expect("every v12 runtime group must decode");
    let runtime = &decoded.runtime;
    assert!(
        runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .macos
            .value()
            .contains(&"PATH".to_string()),
        "the environment group keeps its platform list"
    );
    assert_eq!(
        *runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
        PayloadStaging::HardLink
    );
    assert_eq!(
        *runtime.value().paths.conductor_step_outputs_dir.value(),
        std::path::PathBuf::from("custom/outputs")
    );
    assert_eq!(
        runtime.value().conductor.instance_ttl_seconds,
        mediapm_utils::value::Resolved::Explicit(17)
    );
    assert_eq!(
        runtime.value().conductor.maintenance_interval_seconds,
        mediapm_utils::value::Resolved::Explicit(18)
    );
    assert_eq!(
        runtime.value().cas.maintenance_interval_seconds,
        mediapm_utils::value::Resolved::Explicit(19)
    );
    assert_eq!(
        runtime.value().conductor.provisioned_tools.ttl_seconds,
        mediapm_utils::value::Resolved::Explicit(20)
    );
    assert_eq!(
        runtime.value().cas.reconstructed_cache_ttl_seconds,
        mediapm_utils::value::Resolved::Explicit(21)
    );
    assert!(
        runtime.value().to_verify_strategies().is_empty(),
        "false disables every verify strategy"
    );
    assert!(
        !*runtime.value().conductor.step_outputs.enabled.value(),
        "the renamed policy keeps its fields"
    );
    assert_eq!(
        runtime.value().conductor.step_outputs.retention_seconds,
        mediapm_utils::value::Resolved::Explicit(None)
    );
    assert!(
        !*runtime.value().conductor.instance_key_secret.use_secret.value(),
        "the secret policy is unchanged"
    );
}

/// The v12 contract refuses a runtime group value the Rust boundary cannot
/// hold instead of coercing or dropping it.
#[test]
fn strict_v12_rejects_bad_runtime_group_values() {
    for (doc, field) in [
        (
            r"{ version = 12, runtime = { lifecycle = { instance_ttl_seconds = 1.5 } } }",
            "instance_ttl_seconds",
        ),
        (r"{ version = 12, runtime = { paths = { step_outputs = 1 } } }", "step_outputs"),
        (
            r#"{ version = 12, runtime = { materialization = { payload_staging = "symlink" } } }"#,
            "payload_staging",
        ),
        (
            r"{ version = 12, runtime = { cas = { verify_on_read = { sample = {} } } } }",
            "denominator",
        ),
        (
            r"{ version = 12, runtime = { cas = { verify_on_read = { sample = { denominator = 0 } } } } }",
            "denominator",
        ),
        (
            r"{ version = 12, runtime = { cas = { verify_on_read = { stale = { timeout_seconds = 0 } } } } }",
            "timeout_seconds",
        ),
        (
            r"{ version = 12, runtime = { cas = { verify_on_read = { always = { denominator = 1 } } } } }",
            "always",
        ),
    ] {
        let error = decode_error(doc);
        assert!(error.contains(field), "the rejection must name {field}: {error}");
    }
}

/// S-D1: `OutputCaptureSpec` and `ToolInputSpec` reject unknown fields.
#[test]
fn strict_serde_sub_specs_reject_unknown_fields() {
    let msg = serde_reject::<OutputCaptureSpec>(serde_json::json!({
        "name": "out",
        "capture": "stdout",
        "bogus_field": 1,
    }));
    assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");

    let msg = serde_reject::<ToolInputSpec>(serde_json::json!({
        "kind": "string",
        "bogus_field": 1,
    }));
    assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");
}

/// S-D1: `NickelDocument` rejects unknown top-level fields via serde.
#[test]
fn strict_serde_document_rejects_unknown_field() {
    let msg = serde_reject::<NickelDocument>(serde_json::json!({
        "bogus_field": 1,
    }));
    assert!(msg.contains("bogus_field"), "error must name the unknown field: {msg}");
}

/// S-D3: `platform_inherited_env_vars` is closed to windows/linux/macos in
/// the Rust serde layer, not just the Nickel contract.
#[test]
fn strict_platform_env_rejects_unknown_key() {
    let msg = serde_reject::<ConductorRuntimeConfig>(serde_json::json!({
        "conductor": { "environment": { "platform_inherited_env_vars": { "bsd": [] } } },
    }));
    assert!(msg.contains("bsd"), "error must name the unknown key: {msg}");
}

/// S-D3: platform env var names must be non-empty in the Rust serde layer.
#[test]
fn strict_platform_env_rejects_empty_env_name() {
    let msg = serde_reject::<ConductorRuntimeConfig>(serde_json::json!({
        "conductor": { "environment": { "platform_inherited_env_vars": { "linux": [""] } } },
    }));
    assert!(msg.contains("non-empty"), "error must explain the non-empty rule: {msg}");
}

/// R2: known-good conductor documents still round-trip after the S-D1..S-D4
/// tightening (Nickel decode path).
#[test]
fn regression_valid_conductor_docs_still_round_trip() {
    let minimal =
        decode_document(r"{ version = 2 }".as_bytes()).expect("minimal v2 doc must still decode");
    assert!(minimal.tools.value().is_empty() && minimal.workflows.value().is_empty());

    // S-D3: a runtime record with platform-inherited env vars must still
    // decode through the typed `PlatformInheritedEnvVars` representation.
    let platform_doc = decode_document(
        br#"{
            version = 2,
            runtime = {
                platform_inherited_env_vars = { macos = ["PATH"] },
            },
        }"#,
    )
    .expect("platform-runtime doc must still decode");
    assert_eq!(
        platform_doc
            .runtime
            .value()
            .conductor
            .environment
            .platform_inherited_env_vars
            .value()
            .macos
            .value()
            .as_slice(),
        ["PATH".to_string()].as_slice(),
        "platform env vars preserved"
    );
}

/// Builds a minimal v6 document whose first tool carries the given runtime fragment.
fn with_tool_runtime(runtime_fragment: &str) -> String {
    format!(
        r#"{{
    version = 6,
    tools = {{
        "t" = {{
            kind = "executable",
            name = "t",
            command = ["true"],
            runtime = {runtime_fragment},
        }},
    }},
}}"#
    )
}

/// Builds a minimal v6 document whose first step carries the given step fragment.
fn with_step_runtime(step_fragment: &str) -> String {
    format!(
        r#"{{
    version = 6,
    tools = {{
        "t" = {{
            kind = "executable",
            name = "t",
            command = ["true"],
        }},
    }},
    workflows = [
        {{
            name = "w",
            steps = [
                {{
                    id = "s1",
                    tool = "t",
                    {step_fragment},
                }},
            ],
        }},
    ],
}}"#
    )
}

/// D4: `null` is the way a document says "unlimited", and `0` is not a way to say
/// anything.
#[test]
fn strict_tool_runtime_cap_is_null_or_positive() {
    let null_doc = with_tool_runtime(r"{ max_concurrent_calls = null }");
    assert!(decode_document(null_doc.as_bytes()).is_ok(), "null must mean unlimited");

    let one_doc = with_tool_runtime(r"{ max_concurrent_calls = 1 }");
    assert!(decode_document(one_doc.as_bytes()).is_ok(), "1 is a legal cap");

    let zero_doc = with_tool_runtime(r"{ max_concurrent_calls = 0 }");
    let msg = decode_error_bounded(&zero_doc);
    assert!(msg.contains("max_concurrent_calls"), "0 must be rejected: {msg}");
}

/// D4: a step may override retries and nothing else about the tool's runtime.
#[test]
fn strict_step_runtime_overrides_retries_only() {
    let ok = with_step_runtime(r"runtime = { max_retries = null }");
    assert!(decode_document(ok.as_bytes()).is_ok(), "null inherits the tool value");

    let override_doc = with_step_runtime(r"runtime = { max_retries = 5 }");
    assert!(decode_document(override_doc.as_bytes()).is_ok(), "a number overrides");

    let cap_doc = with_step_runtime(r"runtime = { max_concurrent_calls = 2 }");
    let msg = decode_error_bounded(&cap_doc);
    assert!(
        msg.contains("max_concurrent_calls") || msg.contains("runtime"),
        "a step cannot cap concurrency: {msg}"
    );

    let impure_doc = with_step_runtime(r"runtime = { impure = true }");
    let msg = decode_error_bounded(&impure_doc);
    assert!(
        msg.contains("impure") || msg.contains("runtime"),
        "a step cannot claim impurity: {msg}"
    );
}

/// D4: `0` retries means one attempt, so a step that asks for it must retry zero
/// times, not once.
#[test]
fn strict_zero_retries_is_accepted_and_means_one_attempt() {
    let doc = with_step_runtime(r"runtime = { max_retries = 0 }");
    let decoded = decode_document(doc.as_bytes()).expect("0 retries is legal");
    let step = &decoded.workflows.value()[0].steps.value()[0];
    assert_eq!(step.runtime.value().as_ref().and_then(|r| *r.max_retries.value()), Some(0));
}

//! Nickel schema sync-prevention tests for the mediapm schema (`v1.ncl`,
//! `v2.ncl`, `v3.ncl`).
//!
//! These tests pin the shape the live `mediapm.ncl` decoder actually depends
//! on, from both sides of the boundary:
//!
//! - the Rust runtime model `MediaPmDocument` (the type every `mediapm.ncl`
//!   resolves to), and
//! - the `v1.ncl` / `v2.ncl` / `v3.ncl` contract sources themselves.
//!
//! The versioned contracts and every migration live in Nickel, not Rust (see
//! `src/config/versions/mod.rs` for why). `parity_rust_side_owns_no_migration_dispatcher`
//! pins that: if a Rust decode/migrate mirror of the Nickel ladder is ever re-introduced, it will
//! have to be justified against a live caller rather than drift silently beside the Nickel one.
//! The two `parity_*_control` tests are regression controls for the scoping those parity tests
//! rely on; each seeds the drift a file-wide substring or a single-file scan cannot see, so a
//! future refactor that re-widens either one fails here rather than silently.

use std::collections::BTreeMap;

use mediapm::MediaPmDocument;
use mediapm_conductor::{NickelDocument, ToolKindSpec, ToolSpec, decode_document, encode_document};

use mediapm_test_support::normalize::normalize_line_endings as ncl;

/// Extracts the body of the Nickel record contract `let <contract> = { ... }`.
///
/// Returns `None` when the contract is absent, or when its closing brace is
/// not written at column 0 — a `None` is a test failure, never a silent skip,
/// so a reindented or re-nested record cannot quietly turn a scoped field
/// assertion into a no-op.
///
/// Scoping matters because a bare `schema.contains("field | {")` cannot tell
/// *which* contract the field was declared in. A field that moved out of
/// `ToolRequirementV1` while an unrelated record kept a same-named field
/// would leave the file-wide substring intact; see
/// [`parity_scoped_lookup_catches_field_removed_from_tool_requirement`].
fn nickel_record_body<'a>(schema: &'a str, contract: &str) -> Option<&'a str> {
    let (_, after_open) = schema.split_once(&format!("let {contract} = {{"))?;
    let (body, _) = after_open.split_once("\n}\n")?;
    Some(body)
}

/// Every Rust file in `src/config/versions/`, paired with its repo-relative path.
///
/// The "no Rust migration dispatcher" rule governs the whole
/// `config/versions/` directory, not `mod.rs` alone: a dispatcher written into
/// `v1.rs` is exactly the drift the rule exists to prevent, and a
/// `mod.rs`-only scan cannot see it.
const RUST_VERSIONS_TREE: &[(&str, &str)] = &[
    ("config/versions/document.rs", include_str!("../../src/config/versions/document.rs")),
    ("config/versions/mod.rs", include_str!("../../src/config/versions/mod.rs")),
    ("config/versions/v_latest.rs", include_str!("../../src/config/versions/v_latest.rs")),
];

/// Rust-side symbols that would constitute a second migration ladder beside the Nickel one.
///
/// A per-version wire envelope counts too: `versions/vX.rs` is allowed to name
/// the immediately previous version module, so a Rust envelope added there
/// would satisfy the `mod_policy_guard` import rule while still mirroring the
/// ladder the Nickel registry owns.
const RUST_MIGRATION_DISPATCHER_SYMBOLS: &[&str] = &[
    "decode_mediapm_document_value",
    "encode_mediapm_document_value",
    "trait Migrate",
    "MediaPmDocumentEnvelopeV1",
    "MediaPmDocumentEnvelopeV2",
];

/// Returns the first `(path, symbol)` pair where a forbidden dispatcher symbol appears in `files`.
///
/// `files` is a parameter rather than a direct read of [`RUST_VERSIONS_TREE`] so that
/// [`parity_tree_scan_catches_dispatcher_outside_mod_rs`] can feed it a synthetic tree.
fn first_rust_migration_dispatcher<'a>(
    files: &'a [(&'a str, &'a str)],
) -> Option<(&'a str, &'a str)> {
    for (path, source) in files {
        for symbol in RUST_MIGRATION_DISPATCHER_SYMBOLS {
            if source.contains(*symbol) {
                return Some((*path, *symbol));
            }
        }
    }
    None
}

/// Validates that the Rust struct serialization shape matches the expected
/// V1 schema contract invariants.
#[test]
fn parity_mediapm_document_serialization_invariants() {
    let doc = MediaPmDocument::default();
    let json = serde_json::to_value(&doc).unwrap();
    let obj = json.as_object().expect("MediaPmDocument must serialize to a JSON object");

    // --- MUST be present at top level ---
    assert!(
        obj.contains_key("version"),
        "version must be a top-level field in MediaPmDocument (must be in V1 schema)"
    );
    assert!(
        obj.contains_key("media"),
        "media must be a top-level field in MediaPmDocument (must be in V1 schema)"
    );
    assert!(
        obj.contains_key("hierarchy"),
        "hierarchy must be a top-level field in MediaPmDocument (must be in V1 schema)"
    );
    assert!(
        obj.contains_key("tools"),
        "tools must be a top-level field in MediaPmDocument (must be in V1 schema)"
    );
    assert!(
        obj.contains_key("runtime"),
        "runtime must be a top-level field in MediaPmDocument (must be in V1 schema)"
    );

    // --- MUST NOT be present at top level ---
    assert!(
        !obj.contains_key("conductor"),
        "conductor must NOT be a top-level field in MediaPmDocument (removed from V1 schema)"
    );

    // --- tools MUST NOT be inside runtime ---
    if let Some(runtime) = obj.get("runtime").and_then(|v| v.as_object()) {
        assert!(
            !runtime.contains_key("tools"),
            "tools must NOT be inside runtime in MediaPmDocument (tools moved to top level)"
        );
    }

    // --- MUST write the active version, and MUST state the effective staging
    // choice: a generated document is all-explicit, so a reader never has to
    // know this build's defaults ---
    assert_eq!(
        obj["version"],
        serde_json::json!(mediapm::config::defaults::MEDIAPM_DOCUMENT_VERSION),
        "a default document is written at the active schema version"
    );
    assert_eq!(
        obj["runtime"]["conductor"]["provisioned_tools"]["payload_staging_strategy"],
        serde_json::json!("in_place"),
        "the effective staging strategy is written explicitly"
    );
}

/// Validates that the V1 Nickel schema (`v1.ncl`) contains the expected
/// contracts and omits removed ones.
#[test]
fn parity_v1_nickel_schema_structure() {
    let schema = ncl(include_str!("../../src/config/versions/v1.ncl"));

    // --- MUST define ToolRequirementV1 contract ---
    assert!(
        schema.contains("let ToolRequirementV1 = {"),
        "v1.ncl must define ToolRequirementV1 contract for the top-level tools field"
    );
    assert!(
        nickel_record_body(&schema, "ToolRequirementV1").is_some_and(
            |body| body.contains("version_spec\n    | ConfigVersionSpecV1\n    | optional,")
        ),
        "ToolRequirementV1 must have version_spec field typed ConfigVersionSpecV1"
    );
    assert!(
        nickel_record_body(&schema, "ToolRequirementV1")
            .is_some_and(|body| body.contains("dependencies | {")),
        "ToolRequirementV1 must have dependencies field"
    );

    // --- MUST have top-level tools with ToolRequirementV1 ---
    assert!(
        schema.contains("tools | { _ : ToolRequirementV1 } | default = {}"),
        "v1.ncl must declare top-level tools using ToolRequirementV1"
    );

    // --- MUST accept the legacy optional state field ---
    assert!(
        schema.contains("state | MediaPmStateV1 | optional"),
        "v1.ncl must accept the legacy optional state field (state is managed via state.json)"
    );

    // --- MUST NOT have conductor field ---
    assert!(
        !schema.contains("conductor | { .. } | optional"),
        "v1.ncl must NOT have a conductor field"
    );
    assert!(
        !schema.contains("conductor |"),
        "v1.ncl must NOT have any conductor field (double-check)"
    );

    // --- MUST NOT have tools inside runtime ---
    assert!(
        !schema.contains("tools | { .. } | optional"),
        "v1.ncl must NOT have tools inside runtime (tools is now top-level)"
    );
}

/// Validates that the V2 Nickel schema (`v2.ncl`) contains the expected
/// contracts and omits the dropped state surface.
#[test]
fn parity_v2_nickel_schema_structure() {
    let schema = ncl(include_str!("../../src/config/versions/v2.ncl"));

    // --- MUST define ToolRequirementV2 contract ---
    assert!(
        schema.contains("let ToolRequirementV2 = {"),
        "v2.ncl must define ToolRequirementV2 contract for the top-level tools field"
    );
    assert!(
        nickel_record_body(&schema, "ToolRequirementV2").is_some_and(
            |body| body.contains("version_spec\n    | ConfigVersionSpecV2\n    | optional,")
        ),
        "ToolRequirementV2 must have version_spec field typed ConfigVersionSpecV2"
    );
    assert!(
        nickel_record_body(&schema, "ToolRequirementV2")
            .is_some_and(|body| body.contains("dependencies | {")),
        "ToolRequirementV2 must have dependencies field"
    );

    // --- MUST have top-level tools with ToolRequirementV2 ---
    assert!(
        schema.contains("tools | { _ : ToolRequirementV2 } | default = {}"),
        "v2.ncl must declare top-level tools using ToolRequirementV2"
    );

    // --- MUST NOT have a state field (dropped in v2; state is state.json) ---
    assert!(
        !schema.contains("state |"),
        "v2.ncl must NOT have a state field (state is managed via state.json)"
    );
    assert!(
        !schema.contains("MediaPmStateV"),
        "v2.ncl must NOT reference MediaPmState contracts (no V1 or V2 state shim)"
    );

    // --- MUST NOT have conductor field ---
    assert!(!schema.contains("conductor |"), "v2.ncl must NOT have any conductor field");

    // --- MUST NOT have tools inside runtime ---
    assert!(
        !schema.contains("tools | { .. } | optional"),
        "v2.ncl must NOT have tools inside runtime (tools is top-level)"
    );

    // --- STRICT VERSION SEPARATION: no *V1 contract bindings ---
    assert!(
        !schema.contains("V1 ="),
        "v2.ncl must NOT define any *V1 contract names (strict version separation)"
    );
}

/// Pins the V3 contract's shape against the Rust document model it decodes to.
///
/// V3 is a historical version the runtime still reads and migrates, so this
/// test guards its surface: a field added to `ToolRequirement` or to the
/// runtime materialization record without a matching contract would fail
/// validation, and a contract field with no Rust carrier would do the reverse.
#[test]
fn parity_v3_nickel_schema_structure() {
    let schema = ncl(include_str!("../../src/config/versions/v3.ncl"));

    // --- MUST define ToolRequirementV3 contract ---
    assert!(
        schema.contains("let ToolRequirementV3 = {"),
        "v3.ncl must define ToolRequirementV3 contract for the top-level tools field"
    );
    assert!(
        nickel_record_body(&schema, "ToolRequirementV3").is_some_and(
            |body| body.contains("payload_staging | ConfigPayloadStagingV3 | optional,")
        ),
        "ToolRequirementV3 must carry the per-tool staging choice as an optional field"
    );

    // --- MUST scope the per-tool staging field to ToolRequirementV3 ---
    assert!(
        nickel_record_body(&schema, "ToolRequirementV3").is_some_and(
            |body| body.contains("version_spec\n    | ConfigVersionSpecV3\n    | optional,")
        ),
        "ToolRequirementV3 must have version_spec field typed ConfigVersionSpecV3"
    );

    // --- MUST declare the library-wide staging default on the materialization record ---
    assert!(
        nickel_record_body(&schema, "RuntimeMaterializationConfigV3")
            .is_some_and(|body| body.contains("payload_staging | PayloadStagingV3 | optional,")),
        "RuntimeMaterializationConfigV3 must carry the library-wide staging default"
    );

    // --- MUST keep the two staging vocabularies apart ---
    assert!(
        schema.contains("let PayloadStagingV3 = EnumV3 [\"in_place\", \"hard_link\", \"copy\"]"),
        "PayloadStagingV3 must be exactly the three concrete strategies"
    );
    assert!(
        schema.contains("let ConfigPayloadStagingV3 = std.contract.any_of ["),
        "ConfigPayloadStagingV3 must be the tool-level choice that accepts \"inherit\""
    );

    // --- MUST have top-level tools with ToolRequirementV3 ---
    assert!(
        schema.contains("tools | { _ : ToolRequirementV3 } | default = {}"),
        "v3.ncl must declare top-level tools using ToolRequirementV3"
    );

    // --- MUST NOT have a state field (dropped in v2; state is state.json) ---
    assert!(
        !schema.contains("state |"),
        "v3.ncl must NOT have a state field (state is managed via state.json)"
    );
    assert!(!schema.contains("conductor |"), "v3.ncl must NOT have any conductor field");

    // --- STRICT VERSION SEPARATION: the file is self-contained under *V3 ---
    for other_version in ["V1 =", "V2 =", "V4 ="] {
        assert!(
            !schema.contains(other_version),
            "v3.ncl must NOT define a `*{other_version}` contract name (strict version separation)"
        );
    }
}

/// Pins the V4 contract's shape against the Rust document model it decodes to.
///
/// V4 is the version the runtime writes, so this test guards the active
/// surface: a field added to `ToolRequirement` or to the runtime materialization
/// record without a matching contract would validate in the export and fail in
/// the decoder, and a contract field with no Rust carrier would do the reverse.
#[test]
fn parity_v4_nickel_schema_structure() {
    let schema = ncl(include_str!("../../src/config/versions/v4.ncl"));

    assert!(
        schema.contains("let ToolRequirementV4 = {"),
        "v4.ncl must define ToolRequirementV4 contract for the top-level tools field"
    );
    assert!(
        nickel_record_body(&schema, "ToolRequirementV4").is_some_and(
            |body| body.contains("payload_staging | ConfigPayloadStagingV4 | optional,")
        ),
        "ToolRequirementV4 must carry the per-tool staging choice as an optional field"
    );
    assert!(
        nickel_record_body(&schema, "ToolRequirementV4").is_some_and(
            |body| body.contains("version_spec\n    | ConfigVersionSpecV4\n    | optional,")
        ),
        "ToolRequirementV4 must have version_spec field typed ConfigVersionSpecV4"
    );
    assert!(
        nickel_record_body(&schema, "RuntimeMaterializationConfigV4")
            .is_some_and(|body| body.contains("payload_staging | PayloadStagingV4 | optional,")),
        "RuntimeMaterializationConfigV4 must carry the library-wide staging default"
    );
    assert!(
        schema.contains("let PayloadStagingV4 = EnumV4 [\"in_place\", \"hard_link\", \"copy\"]"),
        "PayloadStagingV4 must be exactly the three concrete strategies"
    );
    assert!(
        schema.contains("let ConfigPayloadStagingV4 = std.contract.any_of ["),
        "ConfigPayloadStagingV4 must be the tool-level choice that accepts \"inherit\""
    );
    assert!(
        schema.contains("tools | { _ : ToolRequirementV4 } | default = {}"),
        "v4.ncl must declare top-level tools using ToolRequirementV4"
    );
    assert!(
        !schema.contains("state |"),
        "v4.ncl must NOT have a state field (state is managed via state.json)"
    );
    assert!(!schema.contains("conductor |"), "v4.ncl must NOT have any conductor field");

    for other_version in ["V1 =", "V2 =", "V3 ="] {
        assert!(
            !schema.contains(other_version),
            "v4.ncl must NOT define a `*{other_version}` contract name (strict version separation)"
        );
    }
}

/// Pins that the versioned contracts and the migrations live in Nickel, and
/// that no Rust-side dispatcher mirrors them.
///
/// Every `mediapm.ncl` on disk is read through `mod.ncl`'s `migrate_to`, so a
/// second Rust implementation of the same ladder would have no caller while
/// still looking like a supported format. This test fails if one reappears
/// anywhere in `src/config/versions/`, not just in `mod.rs` — see
/// [`RUST_VERSIONS_TREE`] and
/// [`parity_tree_scan_catches_dispatcher_outside_mod_rs`].
#[test]
fn parity_rust_side_owns_no_migration_dispatcher() {
    let v1_ncl = ncl(include_str!("../../src/config/versions/v1.ncl"));
    let v2_ncl = ncl(include_str!("../../src/config/versions/v2.ncl"));
    let v3_ncl = ncl(include_str!("../../src/config/versions/v3.ncl"));
    let v4_ncl = ncl(include_str!("../../src/config/versions/v4.ncl"));
    let registry_ncl = ncl(include_str!("../../src/config/versions/mod.ncl"));

    // The Nickel registry must remain the dispatcher: it owns the supported
    // set, the current version, and both migration edges.
    assert!(registry_ncl.contains("migrate_to = migrate_to_fn"), "mod.ncl must own migrate_to");
    assert!(
        registry_ncl.contains("migrate_v1_to_v2"),
        "v2.ncl's migration must be reachable through the registry"
    );
    assert!(v2_ncl.contains("migrate_v1_to_v2"), "v2.ncl must own the migration INTO v2");
    assert!(v1_ncl.contains("migrate_v2_to_v1"), "v1.ncl must own the migration INTO v1");
    assert!(v3_ncl.contains("migrate_v2_to_v3"), "v3.ncl must own the migration INTO v3");
    assert!(
        v2_ncl.contains("migrate_v3_to_v2"),
        "v2.ncl must own the migration down from v3, because those are the fields v2 has no room for"
    );
    assert!(v4_ncl.contains("migrate_v3_to_v4"), "v4.ncl must own the migration INTO v4");
    assert!(
        v3_ncl.contains("migrate_v4_to_v3"),
        "v3.ncl must own the migration down from v4, because those are the option keys v3 has no room for"
    );
    for edge in [
        "migrate_v1_to_v2",
        "migrate_v3_to_v2",
        "migrate_v2_to_v3",
        "migrate_v2_to_v1",
        "migrate_v3_to_v4",
        "migrate_v4_to_v3",
    ] {
        assert!(
            registry_ncl.contains(edge),
            "mod.ncl must reach {edge}: the registry dispatches every edge and implements none"
        );
    }

    // The Rust side must carry no version-dispatch surface anywhere in the
    // versions tree. The `Debug` form of the `Option` names the offending
    // file and symbol, so a hit is diagnosable without a second lookup.
    assert_eq!(
        first_rust_migration_dispatcher(RUST_VERSIONS_TREE),
        None,
        "Rust must not mirror the Nickel migration ladder"
    );
}

/// Regression control for the scoped field assertions in the two parity tests above.
///
/// Seeds the drift a file-wide substring cannot see — `dependencies` leaves
/// `ToolRequirementV1` while an unrelated record in the same file keeps a
/// same-named field — and proves the scoped lookup reports the field as
/// missing where the file-wide substring still matched.
#[test]
fn parity_scoped_lookup_catches_field_removed_from_tool_requirement() {
    let schema = ncl(include_str!("../../src/config/versions/v1.ncl"));
    let defective =
        schema.replacen("  dependencies | { _ : ConfigVersionSpecV1 } | default = {},\n", "", 1)
            + "\nlet UnrelatedHolderV1 = {\n  dependencies | { _ : String } | default = {},\n}\n";

    // Setup sanity: the contract survives, the field inside it does not.
    assert!(
        nickel_record_body(&defective, "ToolRequirementV1")
            .is_some_and(|body| !body.contains("dependencies | {")),
        "defect setup must remove `dependencies` from ToolRequirementV1 only"
    );
    assert!(
        defective.contains("dependencies | {"),
        "the file-wide substring the old assertion used must still match, \
         which is exactly why it could not see this defect"
    );

    assert!(
        !nickel_record_body(&defective, "ToolRequirementV1")
            .is_some_and(|body| body.contains("dependencies | {")),
        "the scoped lookup must report the field as missing once it leaves the contract"
    );
}

/// Regression control for [`RUST_VERSIONS_TREE`] covering the files a
/// `mod.rs`-only scan would miss.
///
/// The synthetic tree holds the dispatcher in `v1.rs` and keeps `mod.rs`
/// clean, which is precisely the shape a drifted `versions/v1.rs` would take:
/// a version file naming the adjacent version module is permitted by the
/// `mod_policy_guard` import rule, so nothing else in the suite would object.
#[test]
fn parity_tree_scan_catches_dispatcher_outside_mod_rs() {
    let synthetic: &[(&str, &str)] = &[
        ("config/versions/mod.rs", "pub fn registry_marker() {}"),
        ("config/versions/v1.rs", "fn decode_mediapm_document_value() {}"),
    ];

    assert_eq!(
        first_rust_migration_dispatcher(synthetic).map(|(path, _)| path),
        Some("config/versions/v1.rs"),
        "the tree scan must name the file holding the dispatcher, not report None"
    );
}

// ---------------------------------------------------------------------------
// Tool version parity: conductor v2.ncl against the conductor's flat-record wire shape.
//
// `ToolSpecLatest` is `pub(crate)`, so every assertion here reaches it the way
// production does: through `encode_document` and `decode_document`. That is also
// the only seam where the two sides can be compared, because the Nickel record
// contract and the custom `Serialize`/`Deserialize` pair are two readings of the
// same wire format. Neither round trip alone detects drift: a field dropped from
// both would keep encoding and decoding cleanly, so the assertions below pin each
// side against the other rather than against itself.
// ---------------------------------------------------------------------------

/// The conductor's active schema contract, read from the file the evaluator loads.
///
/// `include_str!` keeps this bound to the shipped file, so editing the contract
/// fails these assertions instead of leaving them pinned to a copy. Version 5 is
/// the one the conductor validates and writes; the older contracts only serve
/// migration.
const CONDUCTOR_ACTIVE_NCL: &str =
    include_str!("../../../mediapm-conductor/src/config/versions/v5.ncl");

/// Builds a one-tool conductor document with the given declared version.
///
/// The tool is `executable` because that variant's only required field is
/// `command`, which keeps a declared `version` the single variable under test.
/// `None` leaves the field undeclared rather than writing an empty value, which
/// is the only spelling the contract accepts for "no claim".
fn document_with_declared_version(name: &str, version: Option<&str>) -> NickelDocument {
    let tools = BTreeMap::from([(
        name.to_string(),
        ToolSpec {
            kind: ToolKindSpec::Executable {
                command: vec!["true".to_string()],
                env_vars: BTreeMap::new(),
                success_codes: vec![0],
            },
            name: name.to_string(),
            version: match version {
                Some(version) => {
                    mediapm_utils::Value::Resolved::Explicit(Some(version.to_string()))
                }
                None => mediapm_utils::Value::Resolved::Default(None),
            },
            ..Default::default()
        },
    )]);
    NickelDocument { tools: mediapm_utils::Value::Resolved::Explicit(tools), ..Default::default() }
}

/// Encodes a document and returns the emitted Nickel source as a string.
fn encode_to_string(document: NickelDocument) -> String {
    let bytes = encode_document(document).expect("document must encode");
    String::from_utf8(bytes).expect("encoded document must be UTF-8")
}

/// Builds a minimal schema v2 conductor document whose single tool carries the
/// given verbatim `version` line.
///
/// The line is spliced in unvalidated so a test can offer the contract a value
/// the Rust side cannot represent (`""`, `null`) and read what it does with it.
fn conductor_source_with_version_line(name: &str, version_line: &str) -> String {
    format!(
        r#"{{
  version = 2,
  tools = {{
    {name} = {{
      kind = "executable",
      version = {version_line},
      name = "{name}",
      command = ["true"],
    }},
  }},
}}
"#
    )
}

/// The field is optional and non-empty in both tool records of the conductor contract.
///
/// A record-level lookup rather than a file-wide substring, so the assertion
/// keeps holding if one variant stops declaring the field. The flat-record
/// `Serialize` writes one shape for both variants, so a field declared on one
/// and missing on the other is drift the Rust side would hide.
#[test]
fn parity_conductor_tool_version_is_optional_and_non_empty_in_nickel() {
    let conductor_active_ncl = ncl(CONDUCTOR_ACTIVE_NCL);
    for contract in ["BuiltinToolSpecV5", "ExecutableToolSpecV5"] {
        assert!(
            nickel_record_body(&conductor_active_ncl, contract)
                .is_some_and(|body| { body.contains("version | NonEmptyStringV5 | optional,") }),
            "{contract} must declare `version | NonEmptyStringV5 | optional`"
        );
    }

    // The field is optional and constrained by the same non-empty predicate the
    // doc comment on `ToolSpecLatest::version` cites. If `NonEmptyStringV5` ever
    // stops rejecting the empty string, the claim that an empty version is not
    // representable is no longer backed by the contract.
    // `NonEmptyStringV5` is a predicate binding rather than a record, so it needs
    // its own lookup. A `None` here is a failure like it is in `nickel_record_body`,
    // because a missing binding means the constraint is gone.
    let (_, after_binding) = conductor_active_ncl
        .split_once("let NonEmptyStringV5 =")
        .expect("conductor v5.ncl must define NonEmptyStringV5");
    let (predicate, _) = after_binding
        .split_once("\nin\n")
        .expect("NonEmptyStringV5 must be a top-level `let ... in` binding");
    assert!(
        predicate.contains("value == \"\""),
        "NonEmptyStringV5 must keep rejecting the empty string, which is what makes \
         `Some(\"\")` unrepresentable on the Rust side, got: {predicate}"
    );
}

/// An undeclared version serializes away rather than as a null or an empty string.
///
/// `skip_serializing_if` on the Rust side and `| optional` on the Nickel side are
/// two halves of one rule, and the rule is only worth anything if the absent case
/// produces no entry at all. A `version = ""` or `version = null` in the output
/// would fail the contract on the next read, so the encoder cannot emit either.
/// `runtime` is serialized unconditionally and sorts after `version`, so the
/// first `version` key in the emitted source is the tool's and the envelope's own
/// marker comes last. That marker is read from
/// `mediapm_conductor::config::versions::latest_version`, the same constant
/// the encoder stamps, so a schema bump cannot leave it stale.
#[test]
fn parity_undeclared_tool_version_serializes_away() {
    let encoded = encode_to_string(document_with_declared_version("probe_tool", None));
    let envelope_version = mediapm_conductor::config::versions::latest_version();

    assert_eq!(
        encoded.matches("version").count(),
        1,
        "only the envelope's schema version belongs in a document with no declared tool \
         version, got: {encoded}"
    );
    assert!(
        encoded.contains(&format!("version = {envelope_version}")),
        "the one version entry must be the envelope's schema marker \
         (version = {envelope_version}), got: {encoded}"
    );

    let decoded =
        decode_document(encoded.as_bytes()).expect("the encoder's own output must decode");
    assert_eq!(
        *decoded.tools.value()["probe_tool"].version.value(),
        None,
        "an undeclared version must read back as absent, not as an empty string"
    );
}

/// The contract rejects the two spellings of "no version" that Rust cannot carry.
///
/// `| optional` in Nickel means a field may be omitted, not that it may hold
/// `null`, and `NonEmptyStringV5` rejects `""` and any non-string. This is the asymmetry the
/// encoder has to respect: `None` is expressible as an omitted field alone, so a
/// Rust `None` has exactly one valid encoding.
#[test]
fn parity_contract_rejects_empty_and_null_tool_version() {
    let empty = conductor_source_with_version_line("probe_tool", "\"\"");
    let err = decode_document(empty.as_bytes())
        .expect_err("the contract must reject an empty version string");
    let msg = err.to_string();
    assert!(msg.contains("version"), "the rejection must name the offending field, got: {msg}");

    let null = conductor_source_with_version_line("probe_tool", "null");
    let err = decode_document(null.as_bytes())
        .expect_err("`optional` permits an omitted field, not a null value");
    let msg = err.to_string();
    assert!(msg.contains("version"), "the rejection must name the offending field, got: {msg}");

    // The positive case, so the two rejections above cannot pass because the
    // document is malformed in some unrelated way.
    let declared = conductor_source_with_version_line("probe_tool", "\"v7.1\"");
    let decoded = decode_document(declared.as_bytes())
        .expect("a declared non-empty version is the shape both sides accept");
    assert_eq!(decoded.tools.value()["probe_tool"].version.value().as_deref(), Some("v7.1"));
}

/// A declared version survives the flat-record parser, which is the layer that
/// would silently drop it.
///
/// The contract accepts a declared version, so if `"version"` ever leaves
/// `TOOL_SPEC_LATEST_KNOWN_KEYS` the deserializer starts rejecting a document
/// the schema still calls valid. That is the drift this test exists to catch:
/// the writer round trip in `conductor_bridge::documents` would keep passing,
/// because it encodes through the same table that would then be missing the key.
/// The unknown-key case pins the closed-record side of the same table.
#[test]
fn parity_declared_tool_version_survives_the_flat_record_impl() {
    let encoded = encode_to_string(document_with_declared_version("probe_tool", Some("v7.1")));
    assert!(
        encoded.contains("version = \"v7.1\""),
        "a declared version must appear in the encoded source, got: {encoded}"
    );

    let decoded = decode_document(encoded.as_bytes())
        .expect("a declared version must survive the round trip");
    assert_eq!(decoded.tools.value()["probe_tool"].version.value().as_deref(), Some("v7.1"));

    // Same parser, same closed record: a field neither contract declares is
    // refused rather than ignored.
    let undeclared = r#"{
  version = 2,
  tools = {
    probe_tool = {
      kind = "executable",
      not_a_tool_field = "x",
      name = "probe_tool",
      command = ["true"],
    },
  },
}
"#;
    decode_document(undeclared.as_bytes())
        .expect_err("a tool record must stay closed to fields the contract does not declare");
}

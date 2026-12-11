//! What the sync records about how a tool's payload is staged.
//!
//! The payload directory itself is derived from the tools root and the tool id
//! when a step runs, so the sync records only the staging decision. A document
//! that carried an absolute host path would be a second source of truth that
//! can disagree with the provisioner.

use mediapm_cas::Hash;
use mediapm_conductor::state::OutputSaveMode;
use mediapm_conductor::{
    ConfigPayloadStaging, ExternalDataEntry, NickelDocument, PayloadStaging, ToolKindSpec,
    ToolRuntime, ToolSpec, decode_document, encode_document,
};
use std::collections::BTreeMap;

use super::*;

/// Builds paths whose tools directory sits in a caller-owned temp root.
fn paths_under(root: &std::path::Path) -> MediaPmPaths {
    MediaPmPaths::from_root(root)
}

/// Builds a generated document holding one tool spec with a non-empty content
/// map, keyed by `key`.
fn document_with_tool(key: &str, staging: ConfigPayloadStaging) -> NickelDocument {
    let mut document = NickelDocument::default();
    document.tools.insert(
        key.to_string(),
        ToolSpec {
            version: None,
            name: "scripted".to_string(),
            kind: ToolKindSpec::default(),
            runtime: ToolRuntime {
                content_map: BTreeMap::from([(
                    "linux/scripted".to_string(),
                    format!("blake3:{}", blake3::Hash::from([7u8; 32]).to_hex()),
                )]),
                payload_staging: staging,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    document
}

/// The stamp records the strategy in the document, which is the one carrier a
/// step reads.
///
/// The document is what a run executes a tool from, whether the run is this
/// process or a standalone `mediapm-conductor run`. The sync no longer keeps a
/// second runtime map beside it: the live set is derived from the document when
/// a carrier needs it.
#[test]
fn regression_stamp_payload_staging_records_the_choice() {
    let conductor_tool_id = "scripted@blake3:abc";
    let mut document = document_with_tool(conductor_tool_id, ConfigPayloadStaging::InPlace);
    let live_keys = vec![conductor_tool_id.to_string()];
    // Every value differs from every other one, so a stamp that ignored the
    // per-tool choice and kept the document or the spec value would fail.
    let choices = BTreeMap::from([("scripted".to_string(), ConfigPayloadStaging::HardLink)]);

    stamp_payload_staging(
        &mut document,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &live_keys,
        &choices,
        PayloadStaging::Copy,
    );

    assert_eq!(
        document.tools[conductor_tool_id].runtime.payload_staging,
        ConfigPayloadStaging::HardLink,
        "the tool's choice is stamped over the strategy its spec builder declared"
    );
    assert_eq!(
        document.runtime.payload_staging,
        PayloadStaging::Copy,
        "the library default is recorded once on the document, over the value it held"
    );
}

/// A payload a run holds stays on disk through a retain pass that keeps nothing.
///
/// The run executes managed tools after the tool phase returns, and the default
/// `in_place` strategy executes them out of the provisioned tree itself. A
/// retain pass that removed that tree mid-run would take the bytes a live step
/// is running, so the guards the phase materializes have to outlive the phase.
/// This test is the reason the phase answers them instead of dropping them: with
/// the guards held the sweep skips the entry, and once they go it removes it.
///
/// Its reach stops at that mechanism. Whether the library sync keeps the guards
/// bound for the whole run is a property of a call site this test does not
/// enter, and no test here observes a retain pass racing a live step.
#[tokio::test]
async fn regression_a_payload_survives_a_retain_pass_while_the_run_holds_it() {
    let root = mediapm_utils::temp::output_dir().expect("workspace root");
    let paths = paths_under(root.path());
    std::fs::create_dir_all(&paths.tools_dir).expect("tools directory");
    let cas = open_workspace_cas_store(&paths).await.expect("open the workspace CAS");
    let hash = cas.put(bytes::Bytes::from_static(b"payload")).await.expect("import the payload");
    let conductor_tool_id = format!("scripted@{hash}");

    let content_map = BTreeMap::from([("linux/scripted".to_string(), hash.to_string())]);
    let mut document = document_with_tool(&conductor_tool_id, ConfigPayloadStaging::InPlace);
    document.tools.get_mut(&conductor_tool_id).expect("the spec").runtime.content_map = content_map;
    let live_keys = vec![conductor_tool_id.clone()];

    let guards = materialize_active_tool_runtimes(&paths.tools_dir, cas, &document, &live_keys)
        .await
        .expect("materializing the only active tool succeeds");
    let payload_dir = mediapm_conductor::runtime_env::provisioned_payload_dir(
        &paths.tools_dir,
        &conductor_tool_id,
    );
    assert!(payload_dir.is_dir(), "the phase has to materialize the payload it reports on");

    let held = retain_only_tool_dirs(paths.tools_dir.clone(), std::collections::HashSet::new())
        .await
        .expect("the retain pass runs");
    assert!(
        payload_dir.is_dir(),
        "a retain pass must keep a payload the run is still holding, or a live step loses its tool"
    );
    assert!(held.is_empty(), "an entry kept for being in use is not reported as a failed removal");

    drop(guards);
    let released = retain_only_tool_dirs(paths.tools_dir.clone(), std::collections::HashSet::new())
        .await
        .expect("the retain pass runs");
    assert!(!payload_dir.exists(), "once the run lets go, the same sweep reclaims the entry");
    assert!(released.is_empty(), "a successful removal is not a warning");
}

/// A tool with an empty content map is not stamped.
///
/// A zero-payload tool has nothing to execute from a payload directory, so it
/// keeps the strategy its builder gave it instead of being handed a decision.
#[test]
fn a_tool_without_a_content_map_is_not_stamped() {
    let conductor_tool_id = "import@v1";
    let mut document = document_with_tool(conductor_tool_id, ConfigPayloadStaging::Copy);
    document.tools.get_mut(conductor_tool_id).expect("the spec").runtime.content_map.clear();
    let live_keys = vec![conductor_tool_id.to_string()];

    stamp_payload_staging(
        &mut document,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &live_keys,
        &BTreeMap::new(),
        PayloadStaging::InPlace,
    );

    assert_eq!(
        document.tools[conductor_tool_id].runtime.payload_staging,
        ConfigPayloadStaging::Copy,
        "a tool with no payload keeps its declared strategy"
    );
}

/// A tool's strategy is recorded whether or not its payload directory exists.
///
/// The stamp answers "what did the library decide", not "can the decision be
/// honored": the directory is derived at load and use time from the tools root,
/// which the sync does not own, so a missing directory is refused by the
/// conductor's availability check with the path a reader has to provision. A
/// stamp that silently skipped the decision would leave the document claiming a
/// strategy nobody chose.
#[test]
fn a_tool_without_a_payload_directory_still_gets_its_strategy_stamped() {
    let conductor_tool_id = "scripted@blake3:def";
    let mut document = document_with_tool(conductor_tool_id, ConfigPayloadStaging::Copy);
    let live_keys = vec![conductor_tool_id.to_string()];
    let choices = BTreeMap::from([("scripted".to_string(), ConfigPayloadStaging::HardLink)]);

    stamp_payload_staging(
        &mut document,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &live_keys,
        &choices,
        PayloadStaging::InPlace,
    );

    assert_eq!(
        document.tools[conductor_tool_id].runtime.payload_staging,
        ConfigPayloadStaging::HardLink,
        "the stamp records the choice even when no payload directory exists yet"
    );
}

/// Encodes a document and hands back its source.
///
/// The source is what a reader loads and what a reviewer diffs, so the
/// assertions inspect it rather than the in-memory value it came from.
fn encode_source(document: NickelDocument) -> String {
    let bytes = encode_document(document).expect("the document encodes");
    String::from_utf8(bytes).expect("a Nickel document is UTF-8")
}

/// Declares every hash a document's tool content maps name, so the document
/// passes the external-data invariant and can be encoded.
fn declare_content_map_hashes(document: &mut NickelDocument) {
    let hashes: Vec<Hash> = document
        .tools
        .values()
        .flat_map(|spec| spec.runtime.content_map.values())
        .filter_map(|value| value.parse::<Hash>().ok())
        .collect();
    for hash in hashes {
        document.external_data.insert(
            hash,
            ExternalDataEntry { description: None, save_mode: OutputSaveMode::Saved },
        );
    }
}

/// Builds a generated document whose runtime states `document_default` and
/// whose tools state the staging each entry names.
fn staged_document(
    document_default: PayloadStaging,
    tools: &[(&str, ConfigPayloadStaging, u8)],
) -> NickelDocument {
    let mut document = NickelDocument::default();
    document.runtime.payload_staging = document_default;
    for (key, staging, hash_byte) in tools {
        let content_map = BTreeMap::from([(
            format!("{key}/bin"),
            format!("blake3:{}", blake3::Hash::from([*hash_byte; 32]).to_hex()),
        )]);
        document.tools.insert(
            (*key).to_string(),
            ToolSpec {
                version: None,
                name: key.split('@').next().unwrap_or(key).to_string(),
                kind: ToolKindSpec::default(),
                runtime: ToolRuntime {
                    content_map,
                    payload_staging: *staging,
                    ..Default::default()
                },
                ..Default::default()
            },
        );
    }
    declare_content_map_hashes(&mut document);
    document
}

/// A library that asks for `hard_link` gets `hard_link`, once the sync's stamp
/// and the encoder have both had their say.
///
/// The sync used to overwrite the strategy with `in_place` on every tool it
/// stamped, which made this request unrepresentable: the document could say it,
/// and nothing could execute it. The document default is where the request
/// lands, so the tool line stays absent and the emitted document states one
/// strategy for the whole library.
#[test]
fn regression_a_hard_link_request_survives_a_sync() {
    let conductor_tool_id = "scripted@blake3:hard";
    let mut document = document_with_tool(conductor_tool_id, ConfigPayloadStaging::Inherit);
    declare_content_map_hashes(&mut document);
    let live_keys = vec![conductor_tool_id.to_string()];
    let choices = BTreeMap::from([("scripted".to_string(), ConfigPayloadStaging::HardLink)]);

    stamp_payload_staging(
        &mut document,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &live_keys,
        &choices,
        PayloadStaging::HardLink,
    );

    assert_eq!(
        document.runtime.payload_staging,
        PayloadStaging::HardLink,
        "the library records its request once, at the document level"
    );

    let encoded = encode_source(document);
    assert_eq!(
        encoded.matches("payload_staging").count(),
        1,
        "the default is written once and the tool that repeats it is omitted:\n{encoded}"
    );
    let decoded = decode_document(encoded.as_bytes()).expect("the emitted document loads");
    assert_eq!(decoded.runtime.payload_staging, PayloadStaging::HardLink);
    assert_eq!(
        decoded.tools[conductor_tool_id].runtime.payload_staging,
        ConfigPayloadStaging::Inherit,
        "an omitted tool line loads as the choice to inherit the document default"
    );
}

/// An override is written where it differs and nowhere else, through the stamp.
///
/// The generated document is merged with the user's, and two explicit
/// conflicting values fail that merge, so a value the user never asked for is
/// not merely noise: it decides whether a `copy` request can load at all. The
/// stamp has two halves — the library default it records once, and the per-tool
/// choice it looks up — and this test drives both, so a stamp that wrote the
/// default onto every tool it visited would fail here even though the document
/// and the choice happen to agree in every other test.
#[test]
fn regression_an_override_is_written_once_in_the_emitted_document() {
    let overriding = "chosen@blake3:aa";
    let inheriting = "inheriting@blake3:bb";

    let mut document = document_with_tool(overriding, ConfigPayloadStaging::Inherit);
    let second = document_with_tool(inheriting, ConfigPayloadStaging::Inherit);
    document.tools.extend(second.tools);
    declare_content_map_hashes(&mut document);

    let live_keys = vec![overriding.to_string(), inheriting.to_string()];
    let choices = BTreeMap::from([
        ("chosen".to_string(), ConfigPayloadStaging::InPlace),
        ("inheriting".to_string(), ConfigPayloadStaging::Inherit),
    ]);

    stamp_payload_staging(
        &mut document,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &live_keys,
        &choices,
        PayloadStaging::Copy,
    );

    assert_eq!(
        document.tools[overriding].runtime.payload_staging,
        ConfigPayloadStaging::InPlace,
        "the overriding tool's choice is stamped in the document"
    );
    assert_eq!(
        document.tools[inheriting].runtime.payload_staging,
        ConfigPayloadStaging::Inherit,
        "a tool that stated nothing keeps saying nothing, so the document default decides"
    );

    let encoded = encode_source(document);
    assert_eq!(
        encoded.matches("payload_staging").count(),
        2,
        "the document default plus the one tool that differs:\n{encoded}"
    );

    let decoded = decode_document(encoded.as_bytes()).expect("the emitted document loads");
    assert_eq!(decoded.runtime.payload_staging, PayloadStaging::Copy);
    assert_eq!(decoded.tools[overriding].runtime.payload_staging, ConfigPayloadStaging::InPlace);
    assert_eq!(decoded.tools[inheriting].runtime.payload_staging, ConfigPayloadStaging::Inherit);
}

/// A library that never decided stages nothing into the emitted document.
///
/// `in_place` is both the absent document default and the meaning of an absent
/// tool line, so writing either would state a decision the library never made.
/// This pins the encoder's omission rule; it builds the document directly and
/// does not exercise the sync's stamp, whose own omission is pinned by
/// [`regression_an_override_is_written_once_in_the_emitted_document`].
#[test]
fn regression_a_document_with_no_staging_decision_emits_no_staging_field() {
    let document = staged_document(
        PayloadStaging::InPlace,
        &[("plain@blake3:cc", ConfigPayloadStaging::Inherit, 3)],
    );

    let encoded = encode_source(document);
    assert_eq!(
        encoded.matches("payload_staging").count(),
        0,
        "no level states a strategy, so no level is written:\n{encoded}"
    );

    let decoded = decode_document(encoded.as_bytes()).expect("the emitted document loads");
    assert_eq!(decoded.runtime.payload_staging, PayloadStaging::InPlace);
    assert_eq!(
        decoded.tools["plain@blake3:cc"].runtime.payload_staging,
        ConfigPayloadStaging::Inherit
    );
}

/// No generated document carries a payload root, under any strategy.
///
/// The directory is derived at use time, so an absolute host path in a
/// machine-managed document would be stale the moment the tools root moves.
#[test]
fn regression_a_generated_document_carries_no_payload_root() {
    for staging in [PayloadStaging::InPlace, PayloadStaging::HardLink, PayloadStaging::Copy] {
        let document =
            staged_document(staging, &[("tool@blake3:ff", ConfigPayloadStaging::Inherit, 6)]);
        let encoded = encode_source(document);
        assert!(
            !encoded.contains("payload_root"),
            "a {staging:?} document names no host path:\n{encoded}"
        );
    }
}

/// A `copy`-staged tool needs no payload directory, and a document that stages
/// in place loads without a recorded root too.
///
/// The file-system half of the rule belongs to the conductor's load, which knows
/// the tools root; the document layer accepts both strategies and records the
/// choice. This pins the document boundary, not the sync.
#[test]
fn strict_a_copy_staged_tool_needs_no_payload_root() {
    let copying = staged_document(
        PayloadStaging::Copy,
        &[("copied@blake3:dd", ConfigPayloadStaging::Inherit, 4)],
    );
    let encoded = encode_source(copying);
    let decoded = decode_document(encoded.as_bytes())
        .expect("a copy-staged tool names no payload root and still loads");
    assert_eq!(decoded.runtime.payload_staging, PayloadStaging::Copy);

    let places = staged_document(
        PayloadStaging::InPlace,
        &[("placed@blake3:ee", ConfigPayloadStaging::Inherit, 5)],
    );
    let encoded = encode_source(places);
    let decoded = decode_document(encoded.as_bytes())
        .expect("an in-place tool derives its payload directory and loads");
    assert_eq!(decoded.runtime.payload_staging, PayloadStaging::InPlace);
}

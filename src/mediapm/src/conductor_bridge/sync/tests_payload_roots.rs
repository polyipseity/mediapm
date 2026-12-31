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

/// Builds a generated document holding one tool spec with a non-empty content
/// map, keyed by `key`.
fn document_with_tool(key: &str, staging: ConfigPayloadStaging) -> NickelDocument {
    let mut document = NickelDocument::default();
    document.tools.value_mut().insert(
        key.to_string(),
        ToolSpec {
            version: mediapm_utils::Value::Resolved::Default(None),
            name: "scripted".to_string(),
            kind: ToolKindSpec::default(),
            runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                content_map: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
                    "linux/scripted".to_string(),
                    format!("blake3:{}", blake3::Hash::from([7u8; 32]).to_hex()),
                )])),
                payload_staging: mediapm_utils::Value::Resolved::Explicit(staging),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    // T2: top-level fields keep origin; promote so encoding preserves content.
    document.tools = document.tools.clone().materialized();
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
        document.tools.value()[conductor_tool_id].runtime.value().payload_staging.value().clone(),
        ConfigPayloadStaging::HardLink,
        "the tool's choice is stamped over the strategy its spec builder declared"
    );
    assert_eq!(
        document.runtime.value().conductor.provisioned_tools.payload_staging_strategy.into_value(),
        PayloadStaging::Copy,
        "the library default is recorded once on the document, over the value it held"
    );
}

/// A tool with an empty content map is not stamped.
///
/// A zero-payload tool has nothing to execute from a payload directory, so it
/// keeps the strategy its builder gave it instead of being handed a decision.
#[test]
fn a_tool_without_a_content_map_is_not_stamped() {
    let conductor_tool_id = "import@v1";
    let mut document = document_with_tool(conductor_tool_id, ConfigPayloadStaging::Copy);
    document
        .tools
        .value_mut()
        .get_mut(conductor_tool_id)
        .expect("the spec")
        .runtime
        .value_mut()
        .content_map
        .value_mut()
        .clear();
    let live_keys = vec![conductor_tool_id.to_string()];

    stamp_payload_staging(
        &mut document,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        &live_keys,
        &BTreeMap::new(),
        PayloadStaging::InPlace,
    );

    assert_eq!(
        document.tools.value()[conductor_tool_id].runtime.value().payload_staging.value().clone(),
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
        document.tools.value()[conductor_tool_id].runtime.value().payload_staging.value().clone(),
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
        .value()
        .values()
        .flat_map(|spec| spec.runtime.value().content_map.value().values())
        .filter_map(|value| value.parse::<Hash>().ok())
        .collect();
    for hash in hashes {
        document.external_data.value_mut().insert(
            hash,
            ExternalDataEntry {
                description: mediapm_utils::Value::Resolved::Default(None),
                save_mode: mediapm_utils::Value::Resolved::Explicit(OutputSaveMode::Saved),
            },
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
    let is_default = document_default == PayloadStaging::default();
    document.runtime.value_mut().conductor.provisioned_tools.payload_staging_strategy =
        if is_default {
            mediapm_utils::Value::Resolved::Default(document_default)
        } else {
            mediapm_utils::Value::Resolved::Explicit(document_default)
        };
    for (key, staging, hash_byte) in tools {
        let content_map = BTreeMap::from([(
            format!("{key}/bin"),
            format!("blake3:{}", blake3::Hash::from([*hash_byte; 32]).to_hex()),
        )]);
        let is_default_staging = *staging == ConfigPayloadStaging::Inherit;
        document.tools.value_mut().insert(
            (*key).to_string(),
            ToolSpec {
                version: mediapm_utils::Value::Resolved::Default(None),
                name: key.split('@').next().unwrap_or(key).to_string(),
                kind: ToolKindSpec::default(),
                runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
                    content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
                    payload_staging: if is_default_staging {
                        mediapm_utils::Value::Resolved::Default(*staging)
                    } else {
                        mediapm_utils::Value::Resolved::Explicit(*staging)
                    },
                    ..Default::default()
                }),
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
        document.runtime.value().conductor.provisioned_tools.payload_staging_strategy.into_value(),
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
    assert_eq!(
        decoded
            .runtime
            .value()
            .conductor
            .provisioned_tools
            .payload_staging_strategy
            .value()
            .clone(),
        PayloadStaging::HardLink
    );
    assert_eq!(
        decoded.tools.value()[conductor_tool_id].runtime.value().payload_staging.value().clone(),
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
    document.tools.value_mut().extend(second.tools.into_value());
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
        document.tools.value()[overriding].runtime.value().payload_staging.value().clone(),
        ConfigPayloadStaging::InPlace,
        "the overriding tool's choice is stamped in the document"
    );
    assert_eq!(
        document.tools.value()[inheriting].runtime.value().payload_staging.value().clone(),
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
    assert_eq!(
        decoded
            .runtime
            .value()
            .conductor
            .provisioned_tools
            .payload_staging_strategy
            .value()
            .clone(),
        PayloadStaging::Copy
    );
    assert_eq!(
        decoded.tools.value()[overriding].runtime.value().payload_staging.value().clone(),
        ConfigPayloadStaging::InPlace
    );
    assert_eq!(
        decoded.tools.value()[inheriting].runtime.value().payload_staging.value().clone(),
        ConfigPayloadStaging::Inherit
    );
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
    assert_eq!(
        decoded
            .runtime
            .value()
            .conductor
            .provisioned_tools
            .payload_staging_strategy
            .value()
            .clone(),
        PayloadStaging::InPlace
    );
    assert_eq!(
        decoded.tools.value()["plain@blake3:cc"].runtime.value().payload_staging.value().clone(),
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
    assert_eq!(
        decoded
            .runtime
            .value()
            .conductor
            .provisioned_tools
            .payload_staging_strategy
            .value()
            .clone(),
        PayloadStaging::Copy
    );

    let places = staged_document(
        PayloadStaging::InPlace,
        &[("placed@blake3:ee", ConfigPayloadStaging::Inherit, 5)],
    );
    let encoded = encode_source(places);
    let decoded = decode_document(encoded.as_bytes())
        .expect("an in-place tool derives its payload directory and loads");
    assert_eq!(
        decoded
            .runtime
            .value()
            .conductor
            .provisioned_tools
            .payload_staging_strategy
            .value()
            .clone(),
        PayloadStaging::InPlace
    );
}

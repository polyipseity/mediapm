//! `Conductor::add_tool_config` declares the content-map hashes it imports.
//!
//! The import path writes a tool content map into a config document. Every
//! content-map hash must be declared in that document's `external_data`, or
//! save-time validation refuses the document the import just built. These
//! tests cover the library API path; the CLI path is in `cli_entry_point`.

use std::collections::BTreeMap;

use mediapm_cas::Hash;
use mediapm_conductor::{ExternalDataEntry, OutputSaveMode, decode_document};

use crate::TestConductor;

/// The document `add_tool_config` saved at `file`, decoded through the same
/// path a later run reads it, so a decode proves the invariant holds.
fn saved_document(tc: &TestConductor, file: &str) -> mediapm_conductor::NickelDocument {
    let bytes = std::fs::read(tc.path().join(file)).expect("read the saved document");
    decode_document(&bytes).expect("the saved document satisfies the external-data invariant")
}

/// One content map from `(relative path, hash)` pairs.
fn content_map(entries: &[(&str, Hash)]) -> BTreeMap<String, String> {
    entries.iter().map(|(path, hash)| ((*path).to_string(), hash.to_string())).collect()
}

/// An import into a document that declared nothing succeeds and declares each
/// imported hash with the default save policy.
#[tokio::test]
async fn add_tool_config_declares_imported_content_map_hashes() {
    let tc = TestConductor::new();
    let a = Hash::from_content(b"a");
    let b = Hash::from_content(b"b");

    tc.conductor()
        .add_tool_config("acme", Some("acme"), content_map(&[("a.txt", a), ("b.txt", b)]))
        .expect("the import declares what it writes");

    let document = saved_document(&tc, "conductor.ncl");
    assert_eq!(
        *document.tools.value()["acme"].runtime.value().content_map.value(),
        content_map(&[("a.txt", a), ("b.txt", b)])
    );
    assert_eq!(
        document.external_data,
        mediapm_utils::value::Resolved::Explicit(BTreeMap::from([
            (
                a,
                ExternalDataEntry {
                    description: mediapm_utils::value::Resolved::Explicit(None),
                    save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Saved)
                }
            ),
            (
                b,
                ExternalDataEntry {
                    description: mediapm_utils::value::Resolved::Explicit(None),
                    save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Saved)
                }
            ),
        ]))
    );
    tc.shutdown().await;
}

/// An already-declared hash keeps its entry: the import does not overwrite the
/// description or the save policy a document already stated.
#[tokio::test]
async fn add_tool_config_preserves_existing_external_data_entries() {
    let tc = TestConductor::new();
    let declared = Hash::from_content(b"declared");
    let imported = Hash::from_content(b"imported");
    tc.write_config(mediapm_conductor::NickelDocument {
        external_data: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
            declared,
            ExternalDataEntry {
                description: mediapm_utils::value::Resolved::Explicit(Some(
                    "kept description".to_string(),
                )),
                save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Full),
            },
        )])),
        ..mediapm_conductor::NickelDocument::default()
    });

    tc.conductor()
        .add_tool_config(
            "acme",
            Some("acme"),
            content_map(&[("declared.bin", declared), ("imported.bin", imported)]),
        )
        .expect("the import merges with the existing declaration");

    let document = saved_document(&tc, "conductor.ncl");
    assert_eq!(
        document.external_data.value().get(&declared),
        Some(&ExternalDataEntry {
            description: mediapm_utils::value::Resolved::Explicit(Some(
                "kept description".to_string()
            )),
            save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Full),
        })
    );
    assert_eq!(
        document.external_data.value().get(&imported),
        Some(&ExternalDataEntry {
            description: mediapm_utils::value::Resolved::Explicit(None),
            save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Saved)
        })
    );
    tc.shutdown().await;
}

/// A second import of the same hash leaves one declaration, not a duplicate or
/// an error: the hash is already declared, so the entry is kept as it was.
#[tokio::test]
async fn add_tool_config_is_idempotent_for_repeat_imports() {
    let tc = TestConductor::new();
    let hash = Hash::from_content(b"shared");

    tc.conductor()
        .add_tool_config("first", Some("first"), content_map(&[("payload.bin", hash)]))
        .expect("first import");
    tc.conductor()
        .add_tool_config("second", Some("second"), content_map(&[("payload.bin", hash)]))
        .expect("second import of the same hash");

    let document = saved_document(&tc, "conductor.ncl");
    assert_eq!(document.tools.value().len(), 2);
    assert_eq!(document.external_data.value().len(), 1);
    assert_eq!(
        document.external_data.value().get(&hash),
        Some(&ExternalDataEntry {
            description: mediapm_utils::value::Resolved::Explicit(None),
            save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Saved)
        })
    );
    tc.shutdown().await;
}

/// A project that still has the legacy `config.ncl` keeps it as its user
/// document: the import edits it and creates no `conductor.ncl` beside it.
#[tokio::test]
async fn add_tool_config_updates_a_legacy_config_ncl_instead_of_creating_a_new_document() {
    let tc = TestConductor::new();
    let legacy = tc.path().join("config.ncl");
    let legacy_bytes =
        mediapm_conductor::encode_document(mediapm_conductor::NickelDocument::default())
            .expect("encode the legacy document");
    std::fs::write(&legacy, &legacy_bytes).expect("write legacy config.ncl");

    tc.conductor()
        .add_tool_config("acme", Some("acme"), content_map(&[("a.txt", Hash::from_content(b"a"))]))
        .expect("the import edits the legacy document");

    assert!(
        !tc.path().join("conductor.ncl").exists(),
        "a legacy user document is never shadowed by a newly created conductor.ncl"
    );
    let document = saved_document(&tc, "config.ncl");
    assert!(document.tools.value().contains_key("acme"), "the import reached the legacy document");
    tc.shutdown().await;
}

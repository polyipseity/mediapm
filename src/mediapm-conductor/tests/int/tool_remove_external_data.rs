//! `Conductor::remove_tool_config` retires the declarations its tool owned.
//!
//! An import declares every content-map hash it writes
//! (`add_tool_config`), so a removal must retire them or an import/remove
//! cycle keeps bytes rooted forever. A hash another tool still names stays
//! declared: the document, not the removed tool, is the judge of sharing.
//! The CLI path is in `cli_entry_point`.
//!
//! Each test ends by stopping the fixture before its directory goes, so the
//! background maintenance pass is settled instead of being abandoned to
//! `Drop` while the tempdir is removed.

use std::collections::BTreeMap;

use mediapm_cas::Hash;
use mediapm_conductor::{ExternalDataEntry, OutputSaveMode, decode_document};

use crate::TestConductor;

/// The document saved at `file`, decoded through the path a later run reads.
fn saved_document(tc: &TestConductor, file: &str) -> mediapm_conductor::NickelDocument {
    let bytes = std::fs::read(tc.path().join(file)).expect("read the saved document");
    decode_document(&bytes).expect("the saved document satisfies the external-data invariant")
}

/// One content map from `(relative path, hash)` pairs.
fn content_map(entries: &[(&str, Hash)]) -> BTreeMap<String, String> {
    entries.iter().map(|(path, hash)| ((*path).to_string(), hash.to_string())).collect()
}

/// Removing a tool retires the declarations its content map owned, while
/// another tool's declarations stay.
#[tokio::test]
async fn remove_tool_config_retires_its_external_data_declarations() {
    let tc = TestConductor::new();
    let removed = Hash::from_content(b"removed");
    let kept = Hash::from_content(b"kept");

    tc.conductor()
        .add_tool_config("acme", Some("acme"), content_map(&[("a.txt", removed)]))
        .expect("import acme");
    tc.conductor()
        .add_tool_config("other", Some("other"), content_map(&[("b.txt", kept)]))
        .expect("import other");

    tc.conductor().remove_tool_config("acme", false).expect("remove acme");
    let document = saved_document(&tc, "conductor.ncl");
    assert!(!document.tools.value().contains_key("acme"));
    assert_eq!(document.external_data.value().keys().copied().collect::<Vec<_>>(), vec![kept]);
    tc.shutdown().await;
}

/// A hash two tools share stays declared until the last tool naming it is
/// removed.
#[tokio::test]
async fn remove_tool_config_keeps_a_shared_external_data_hash() {
    let tc = TestConductor::new();
    let shared = Hash::from_content(b"shared");

    tc.conductor()
        .add_tool_config("first", Some("first"), content_map(&[("payload.bin", shared)]))
        .expect("import first");
    tc.conductor()
        .add_tool_config("second", Some("second"), content_map(&[("payload.bin", shared)]))
        .expect("import second");

    tc.conductor().remove_tool_config("first", false).expect("remove first");
    let document = saved_document(&tc, "conductor.ncl");
    assert!(document.external_data.value().contains_key(&shared), "second still names the hash");
    assert_eq!(
        document.external_data.value().get(&shared),
        Some(&ExternalDataEntry {
            description: mediapm_utils::value::Resolved::Explicit(None),
            save_mode: mediapm_utils::value::Resolved::Explicit(OutputSaveMode::Saved)
        })
    );

    tc.conductor().remove_tool_config("second", false).expect("remove second");
    let document = saved_document(&tc, "conductor.ncl");
    assert!(document.external_data.value().is_empty(), "the last owner retired the declaration");
    tc.shutdown().await;
}

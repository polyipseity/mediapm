//! Wording guards for agent-facing instruction files.
//!
//! These tests pin small, load-bearing phrases whose meaning is easy to blur
//! during doc trims. They are not a docs-budget gate; the combined size budget
//! lives in the `test-runner` docs-budget gate.

use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("tests crate lives under the repository root")
        .to_path_buf()
}

#[test]
fn d8_wording_names_migration_into_itself() {
    let root = repo_root();
    let doc = fs::read_to_string(
        root.join(".agents").join("instructions").join("state-and-versioning.instructions.md"),
    )
    .expect("read state-and-versioning instructions");
    assert!(
        doc.contains("each version file owns the migration")
            && doc.contains("into")
            && doc.contains("itself")
            && doc.contains("v6.ncl")
            && doc.contains("migrate_v7_to_v6"),
        "D8 wording must say each version file owns the migration into itself, naming v6.ncl's migrate_v7_to_v6"
    );
}

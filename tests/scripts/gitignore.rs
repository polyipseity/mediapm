//! Repository ignore rule for credentials.
//!
//! Break caught: dropping `/.mediapm/` from the repository `.gitignore` would
//! let `<repo>/.mediapm/auth.json` be committed with the next change.

use std::path::Path;
use std::process::Command;

/// Repo root: the parent of this crate's manifest directory.
fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("tests crate must sit directly under the repository root")
}

#[test]
fn repo_local_auth_file_is_ignored_by_the_repository() {
    let output = Command::new("git")
        .args(["check-ignore", "-v", ".mediapm/auth.json"])
        .current_dir(repo_root())
        .output()
        .expect("run git check-ignore");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "git must ignore the repo-local credentials file; status={}, stdout={stdout}, stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stdout.starts_with(".gitignore:") && stdout.contains(".mediapm/auth.json"),
        "the repository .gitignore must ignore this file, not a global rule: {stdout}"
    );
}

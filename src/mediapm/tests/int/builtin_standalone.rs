//! Standalone `mediapm builtin ...` command tests (no conductor, no store).

#[cfg(feature = "media-tag-edit")]
#[test]
fn media_tag_edit_runs_as_a_standalone_command() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fixture =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/media/demo.mkv");
    let input = dir.path().join("input.mkv");
    std::fs::copy(&fixture, &input).expect("copy fixture");
    let payload = dir.path().join("payload.ffmeta");
    std::fs::write(&payload, ";FFMETADATA1\ntitle=Standalone\n").expect("write payload");
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_mediapm"))
        .args(["builtin", "media-tag-edit", "--sandbox", dir.path().to_str().expect("utf8")])
        .args(["--input-content", "input.mkv", "--ffmetadata-content", "payload.ffmeta"])
        .status()
        .expect("run the builtin");
    assert!(status.success(), "a builtin must run without a conductor or a store");
    assert_ne!(std::fs::read(&input).expect("read back"), Vec::<u8>::new());
}

#[cfg(feature = "media-tagger")]
#[test]
fn media_tagger_runs_as_a_standalone_sandbox_command() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fixture =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/media/demo.mkv");
    let input = dir.path().join("input.mkv");
    std::fs::copy(&fixture, &input).expect("copy fixture");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_mediapm"))
        .args([
            "builtin",
            "media-tagger",
            "--sandbox",
            dir.path().to_str().expect("utf8"),
            "--output",
            "metadata/output.ffmeta",
            "--input",
            "input.mkv",
            "--musicbrainz-identity",
            "none",
            "--preserve-existing-tags",
            "false",
            "--use-cache",
            "false",
        ])
        .output()
        .expect("run the builtin");
    assert!(
        output.status.success(),
        "media-tagger sandbox must run without a conductor or a store: status={:?}\nstdout={}\nstderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    let ffmetadata = dir.path().join("metadata/output.ffmeta");
    assert!(ffmetadata.is_file(), "sandbox must write the ffmetadata output file");
    let contents = std::fs::read_to_string(&ffmetadata).expect("read ffmetadata");
    assert!(!contents.trim().is_empty(), "ffmetadata output must not be empty");
}

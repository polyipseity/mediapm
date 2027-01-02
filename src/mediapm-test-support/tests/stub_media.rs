//! The offline stub fixture and generated payload bytes.

use std::path::{Path, PathBuf};

use mediapm_test_support::media_fixture_path;
use mediapm_test_support::stub_media::{
    INVOCATION_RECORD_ENV, MANIFEST_ENV, mount_stub_fixture, stub_payload_bytes_for,
};

/// Resolves the committed media fixture from the sibling mediapm crate.
fn fixture() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    media_fixture_path(&manifest_dir.join("..").join("mediapm"))
}

#[test]
fn mount_stub_fixture_writes_manifest_invocations_and_ffprobe_copy() {
    let dir = mediapm_utils::temp::output_dir().expect("tempdir");
    let fixture = mount_stub_fixture(dir.path(), &fixture());

    assert!(fixture.manifest_path().is_file(), "manifest must exist");
    assert!(fixture.invocations_path().is_file(), "invocations file must exist");
    let ffprobe = dir.path().join(format!("ffprobe{}", std::env::consts::EXE_SUFFIX));
    assert!(ffprobe.is_file(), "ffprobe copy must exist");

    let manifest = std::fs::read_to_string(fixture.manifest_path()).expect("read manifest");
    assert!(manifest.contains("Never Gonna Give You Up [dQw4w9WgXcQ]__mediapm__.mkv"));

    let pairs = fixture.env_pairs();
    assert!(pairs.iter().any(|(name, _)| *name == MANIFEST_ENV));
    assert!(pairs.iter().any(|(name, _)| *name == INVOCATION_RECORD_ENV));
    assert!(
        pairs
            .iter()
            .any(|(name, value)| *name == MANIFEST_ENV
                && Path::new(value) == fixture.manifest_path())
    );
}

#[test]
fn stub_fixture_invocations_are_empty_before_use() {
    let dir = mediapm_utils::temp::output_dir().expect("tempdir");
    let fixture = mount_stub_fixture(dir.path(), &fixture());
    assert_eq!(fixture.invocations().as_slice(), []);
}

#[test]
fn stub_payload_bytes_for_returns_bytes_for_known_tools() {
    for tool in ["yt-dlp", "ffmpeg", "deno", "rsgain", "sd", "media-tagger", "media-tag-edit"] {
        let bytes = stub_payload_bytes_for(tool, "linux", "x86_64")
            .unwrap_or_else(|e| panic!("{tool} linux x86_64: {e}"));
        assert!(!bytes.is_empty(), "{tool} must produce bytes");
    }
}

/// The same generator must serve both mediapm builtins and external tools, and it must
/// distinguish targets so a wrong-platform payload cannot satisfy a different slot.
#[test]
fn stub_generator_is_generic_for_builtin_and_external_tools() {
    let builtin = stub_payload_bytes_for("media-tagger", "linux", "x86_64").expect("builtin");
    let external = stub_payload_bytes_for("yt-dlp", "linux", "x86_64").expect("external");
    assert!(!builtin.is_empty(), "builtin tool must produce bytes");
    assert!(!external.is_empty(), "external tool must produce bytes");

    let other_arch =
        stub_payload_bytes_for("media-tagger", "linux", "aarch64").expect("other arch");
    let other_os = stub_payload_bytes_for("yt-dlp", "windows", "x86_64").expect("other os");
    assert_ne!(builtin, other_arch, "bytes must differ per arch");
    assert_ne!(external, other_os, "bytes must differ per os");
}

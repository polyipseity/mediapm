use std::path::PathBuf;
use std::process::Command;

fn ffprobe(args: &[&str]) -> String {
    let mut cmd = Command::new("ffprobe");
    let env = fixture_generator::host_env_pairs();
    mediapm_utils::child_env::apply_std(&mut cmd, &env);
    let out = cmd.args(args).output().expect("ffprobe");
    assert!(out.status.success(), "ffprobe failed: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn regenerate_local_fixtures_match_pinned_facts() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let env = fixture_generator::host_env_pairs();

    // sample-av.mp4 (local/lavfi, no network)
    let sample = tmp.path().join("sample-av.mp4");
    fixture_generator::write_sample_av_mp4(&sample, &env);
    let bytes = std::fs::read(&sample).unwrap();
    assert!(bytes.len() > 1000);
    let fmt = ffprobe(&[
        "-v",
        "error",
        "-show_entries",
        "format=format_name,duration",
        "-show_entries",
        "stream=codec_name,codec_type,width,height",
        "-of",
        "default=nw=1",
        sample.to_str().unwrap(),
    ]);
    assert!(fmt.contains("format_name=mov,mp4,m4a,3gp,3g2,mj2"), "{fmt}");
    assert!(fmt.contains("codec_name=h264"), "{fmt}");
    assert!(fmt.contains("codec_name=aac"), "{fmt}");
    assert!(fmt.contains("width=160"), "{fmt}");
    assert!(fmt.contains("height=120"), "{fmt}");

    // crc-tags.mkv (local, no network)
    let crc = tmp.path().join("crc-tags.mkv");
    fixture_generator::write_crc_tags_mkv(&crc, &env).unwrap();
    let bytes = std::fs::read(&crc).unwrap();
    assert!(bytes.len() < 1_048_576);
    let fmt = ffprobe(&[
        "-v",
        "error",
        "-show_entries",
        "format=format_name",
        "-show_entries",
        "format_tags=TITLE",
        "-of",
        "default=nw=1",
        crc.to_str().unwrap(),
    ]);
    assert!(fmt.contains("matroska"), "{fmt}");
    assert!(fmt.contains("TAG:TITLE=CRC Fixture"), "{fmt}");
}

#[test]
fn committed_fixtures_match_pinned_facts() {
    // demo.mkv is lavfi-generated (local, no network); committed-fact assertion here avoids a slow veryslow encode.
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let demo = root.join("src/mediapm/tests/fixtures/media/demo.mkv");
    let bytes = std::fs::read(&demo).expect("demo.mkv");
    assert!(bytes.len() <= 1_048_576, "demo.mkv exceeds 1 MiB");
    assert!(bytes.len() > 10_000, "demo.mkv unexpectedly small");
    let fmt = ffprobe(&[
        "-v",
        "error",
        "-show_entries",
        "format=format_name",
        "-show_entries",
        "stream=codec_name,codec_type",
        "-show_entries",
        "format_tags=title,ARTIST",
        "-of",
        "default=nw=1",
        demo.to_str().unwrap(),
    ]);
    assert!(fmt.contains("matroska"), "{fmt}");
    assert!(fmt.contains("codec_name=h264"), "{fmt}");
    assert!(fmt.contains("codec_name=aac"), "{fmt}");

    let sample = root.join("src/mediapm/tests/fixtures/media/sample-av.mp4");
    let bytes = std::fs::read(&sample).expect("sample-av.mp4");
    assert!(bytes.len() <= 1_048_576);

    let crc = root.join("src/mediapm/tests/fixtures/media/crc-tags.mkv");
    let bytes = std::fs::read(&crc).expect("crc-tags.mkv");
    assert!(bytes.len() <= 1_048_576);
    let fmt = ffprobe(&[
        "-v",
        "error",
        "-show_entries",
        "format_tags=TITLE",
        "-of",
        "default=nw=1",
        crc.to_str().unwrap(),
    ]);
    assert!(fmt.contains("TAG:TITLE=CRC Fixture"), "{fmt}");
}

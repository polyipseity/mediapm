//! Shared builders for committed and test-time media fixtures.
//!
//! This crate is the one place that knows how to build each fixture medium.
//! Test helpers delegate here instead of shelling out to `ffmpeg` inline.

use std::path::Path;
use std::process::Command;

use anyhow::Context as _;

/// Runs `ffmpeg` with `args` and writes the output to `path`.
/// Builds an `ffmpeg` command with the standard test/fixture environment.
#[must_use]
pub fn ffmpeg_command(env_pairs: &[(String, String)]) -> Command {
    let mut cmd = Command::new("ffmpeg");
    mediapm_utils::child_env::apply_std(&mut cmd, env_pairs);
    cmd
}

/// Builds an `ffprobe` command with the standard test/fixture environment.
#[must_use]
pub fn ffprobe_command(env_pairs: &[(String, String)]) -> Command {
    let mut cmd = Command::new("ffprobe");
    mediapm_utils::child_env::apply_std(&mut cmd, env_pairs);
    cmd
}

fn run_ffmpeg(args: &[&str], path: &Path, env_pairs: &[(String, String)]) {
    let status = ffmpeg_command(env_pairs)
        .args(args)
        .arg(path)
        .status()
        .expect("ffmpeg available for fixture generation");
    assert!(status.success(), "ffmpeg failed to create fixture {}", path.display());
}

/// Writes a minimal valid silent FLAC file.
pub fn write_silent_flac(path: &Path, env_pairs: &[(String, String)]) {
    run_ffmpeg(
        &[
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=44100:cl=mono",
            "-t",
            "0.1",
            "-c:a",
            "flac",
        ],
        path,
        env_pairs,
    );
}

/// Writes a minimal valid silent MP3 file.
pub fn write_silent_mp3(path: &Path, env_pairs: &[(String, String)]) {
    run_ffmpeg(
        &[
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=44100:cl=mono",
            "-t",
            "0.1",
            "-c:a",
            "libmp3lame",
            "-b:a",
            "32k",
        ],
        path,
        env_pairs,
    );
}

/// Writes a minimal valid silent M4A file.
pub fn write_silent_m4a(path: &Path, env_pairs: &[(String, String)]) {
    run_ffmpeg(
        &[
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=44100:cl=mono",
            "-t",
            "0.1",
            "-c:a",
            "aac",
            "-b:a",
            "32k",
        ],
        path,
        env_pairs,
    );
}

/// Writes a minimal valid silent Matroska file.
pub fn write_silent_mkv(path: &Path, env_pairs: &[(String, String)]) {
    run_ffmpeg(
        &[
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=44100:cl=mono",
            "-t",
            "0.1",
            "-c:a",
            "flac",
        ],
        path,
        env_pairs,
    );
}

/// Writes the committed `demo.mkv` fixture (synthetic lavfi, pinned facts).
///
/// Source: ffmpeg lavfi (`testsrc2` + `anullsrc`), no network.
/// Pinned facts: Matroska, 320x180 H.264 + AAC mono 44.1kHz ~10s, title/ARTIST tags.
pub fn write_demo_mkv(path: &Path, env_pairs: &[(String, String)]) {
    run_ffmpeg(
        &[
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=320x180:rate=15:duration=10",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=44100:cl=mono",
            "-shortest",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-preset",
            "veryslow",
            "-crf",
            "40",
            "-c:a",
            "aac",
            "-b:a",
            "24k",
            "-metadata",
            "title=mediapm fixture",
            "-metadata",
            "artist=mediapm",
        ],
        path,
        env_pairs,
    );
}

/// Writes the committed `sample-av.mp4` fixture.
///
/// Source: ffmpeg lavfi synthetic sources (no network).
/// Pinned facts: MP4, 160x120 H.264 yuv420p 24fps + AAC mono 44.1kHz ~1s.
pub fn write_sample_av_mp4(path: &Path, env_pairs: &[(String, String)]) {
    run_ffmpeg(
        &[
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=1:size=160x120:rate=24",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=1",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-metadata",
            "comment=mediapm sample fixture",
            "-shortest",
        ],
        path,
        env_pairs,
    );
}

/// Collects a minimal host env for running ffmpeg/ffprobe.
#[must_use]
pub fn host_env_pairs() -> Vec<(String, String)> {
    [
        "PATH",
        "HOME",
        "TMPDIR",
        "TEMP",
        "TMP",
        "SystemRoot",
        "WINDIR",
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
    ]
    .into_iter()
    .filter_map(|k| std::env::var(k).ok().map(|v| (k.to_owned(), v)))
    .collect()
}

fn encode_id(id: u32) -> Vec<u8> {
    if id > 0x00FF_FFFF {
        id.to_be_bytes().to_vec()
    } else if id > 0x0000_FFFF {
        id.to_be_bytes()[1..].to_vec()
    } else if id > 0x0000_00FF {
        id.to_be_bytes()[2..].to_vec()
    } else {
        vec![u8::try_from(id).expect("id fits one byte")]
    }
}

fn encode_size(size: u64) -> Vec<u8> {
    for width in 1u32..=8 {
        let max = (1u64 << (7 * width)) - 2; // reserve all-ones for unknown
        if size <= max {
            let mut out = size.to_be_bytes()[(8 - width as usize)..].to_vec();
            out[0] |= 1u8 << (8 - width);
            return out;
        }
    }
    panic!("size too large")
}

fn element(id: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = encode_id(id);
    out.extend(encode_size(payload.len() as u64));
    out.extend_from_slice(payload);
    out
}

fn crc32_element(children_after_crc: &[u8]) -> Vec<u8> {
    let crc = crc32fast::hash(children_after_crc);
    element(0xBF, &crc.to_le_bytes())
}

/// Writes a small Matroska file that carries a Tags element with a valid
/// Tags-level CRC32 and a nested Tag with its own valid CRC32.
///
/// Pinned facts: contains Tags > (CRC-32, Tag > (CRC-32, Targets, `SimpleTag`
/// TITLE="CRC Fixture")), both CRCs valid; under 1 MiB.
///
/// # Errors
///
/// Returns an error if ffmpeg fails or the generated file cannot be read or written.
pub fn write_crc_tags_mkv(path: &Path, env_pairs: &[(String, String)]) -> anyhow::Result<()> {
    // Build a silent mkv base, then append a Tags element into the Segment.
    let base = path.with_extension("base.mkv");
    write_silent_mkv(&base, env_pairs);
    let mut bytes = std::fs::read(&base).with_context(|| format!("read {}", base.display()))?;
    let _ = std::fs::remove_file(&base);

    // Find Segment element.
    let seg_id: &[u8] = &[0x18, 0x53, 0x80, 0x67];
    let Some(seg_pos) = bytes.windows(seg_id.len()).position(|w| w == seg_id) else {
        anyhow::bail!("segment not found in generated mkv");
    };
    let size_pos = seg_pos + seg_id.len();
    let first = bytes[size_pos];
    let width = (8 - first.leading_zeros()) as usize;
    anyhow::ensure!((1..=8).contains(&width), "invalid segment size vint");
    let mut size: u64 = u64::from(first & ((1u8 << (8 - width)) - 1));
    for b in &bytes[size_pos + 1..size_pos + width] {
        size = (size << 8) | u64::from(*b);
    }
    let unknown = size == (1u64 << (7 * width)) - 1;
    let data_start = size_pos + width;
    let data_end = if unknown {
        bytes.len()
    } else {
        data_start + usize::try_from(size).context("segment size does not fit usize")?
    };

    // Build nested Tag with its own CRC32.
    let title = element(0x67C8, &{
        let mut p = Vec::new();
        p.extend(element(0x45A3, b"TITLE")); // TagName
        p.extend(element(0x4487, b"CRC Fixture")); // TagString
        p
    });
    let targets = element(0x63C0, &[]); // Targets (empty = whole file)
    let mut tag_children = Vec::new();
    tag_children.extend(targets);
    tag_children.extend(title);
    let mut one_tag = Vec::new();
    one_tag.extend(crc32_element(&tag_children));
    one_tag.extend(tag_children);
    let tag = element(0x7373, &one_tag);

    // Build Tags with its own CRC32.
    let mut all_tags = Vec::new();
    all_tags.extend(crc32_element(&tag));
    all_tags.extend(tag);
    let tags = element(0x1254_C367, &all_tags);

    // Append Tags into Segment.
    let insert_at = data_end.min(bytes.len());
    bytes.splice(insert_at..insert_at, tags.iter().copied());

    // Fix segment size if it was known.
    if !unknown {
        let new_size =
            usize::try_from(size).context("segment size does not fit usize")? + tags.len();
        let mut out = (new_size as u64).to_be_bytes()[(8 - width)..].to_vec();
        out[0] |= 1u8 << (8 - width);
        bytes[size_pos..size_pos + width].copy_from_slice(&out);
    }

    std::fs::write(path, &bytes).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

//! Shared builders for committed and test-time media fixtures.
//!
//! This crate is the one place that knows how to build each fixture medium.
//! Test helpers delegate here instead of shelling out to `ffmpeg` inline.

use std::path::Path;
use std::process::Command;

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

/// Writes the committed `demo.mkv` fixture (public-domain video+audio, pinned facts).
///
/// Source: Internet Archive item `NeverGonnaGiveYouUp` (`NeverGonnaGiveYouUp4K.mp4`).
/// Pinned facts: 61330 bytes, Matroska, 640x360 H.264 + AAC stereo 44.1kHz ~3s.
pub fn write_demo_mkv(path: &Path, env_pairs: &[(String, String)]) {
    run_ffmpeg(
        &[
            "-v",
            "error",
            "-y",
            "-ss",
            "0",
            "-i",
            "https://archive.org/download/NeverGonnaGiveYouUp/NeverGonnaGiveYouUp4K.mp4",
            "-t",
            "3",
            "-map",
            "0:v:0",
            "-map",
            "0:a:0",
            "-vf",
            "scale=640:-2",
            "-c:v",
            "libx264",
            "-crf",
            "35",
            "-preset",
            "veryfast",
            "-c:a",
            "aac",
            "-b:a",
            "96k",
        ],
        path,
        env_pairs,
    );
}

/// Writes the committed `sample-av.mp4` fixture.
///
/// Source: ffmpeg lavfi synthetic sources (no network).
/// Pinned facts: 25000 bytes, MP4, 320x240 H.264 yuv420p + AAC mono 48kHz ~1s.
pub fn write_sample_av_mp4(path: &Path, env_pairs: &[(String, String)]) {
    run_ffmpeg(
        &[
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=1:size=320x240:rate=30",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=1:sample_rate=48000",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-b:a",
            "64k",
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

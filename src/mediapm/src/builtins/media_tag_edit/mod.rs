//! Media-tag-edit builtin: a typed, list-preserving hand-off from the media tagger
//! to a container-aware writer.

pub mod cover_art;
pub mod ffmetadata;
pub mod host;
pub mod id3;
pub mod matroska;
pub mod mp4;
pub mod payload;
pub mod report;
pub mod vorbis;

use std::path::{Path, PathBuf};

use anyhow::{Context as _, anyhow, bail};
use lofty::file::FileType;
use lofty::probe::Probe;

use self::cover_art::CoverImage;
use self::payload::TagPayload;
use self::report::TagEditReport;

/// Options for one media-tag-edit invocation.
#[derive(Debug, Clone, Default)]
pub struct MediaTagEditOptions {
    /// Media file to write tags into.
    pub input: PathBuf,
    /// Typed, list-preserving tag payload to apply.
    pub payload: TagPayload,
    /// Cover images to embed. An empty list preserves existing cover art.
    pub cover_images: Vec<CoverImage>,
}

/// Writes tags and cover art to `options.input` using the appropriate
/// container backend.
///
/// The payload is validated before any write is attempted.
///
/// # Errors
///
/// Returns an error if the payload is invalid, the container is unsupported,
/// or any backend write fails.
pub async fn run_media_tag_edit(
    options: MediaTagEditOptions,
    _env_pairs: &[(String, String)],
) -> anyhow::Result<TagEditReport> {
    options.payload.validate().map_err(|message| anyhow!(message))?;

    let input = options.input.clone();
    let payload = options.payload.clone();
    let cover_images = options.cover_images.clone();

    tokio::task::spawn_blocking(move || {
        run_media_tag_edit_blocking(&input, &payload, &cover_images)
    })
    .await
    .context("media-tag-edit blocking task panicked")?
}

/// Synchronous media-tag-edit implementation used by the blocking wrapper and tests.
fn run_media_tag_edit_blocking(
    input: &Path,
    payload: &TagPayload,
    cover_images: &[CoverImage],
) -> anyhow::Result<TagEditReport> {
    let kind = container_kind(input)?;
    let report = match kind {
        ContainerKind::Vorbis => vorbis::write(input, payload)?,
        ContainerKind::Id3 => id3::write(input, payload)?,
        ContainerKind::Mp4 => mp4::write(input, payload)?,
        ContainerKind::Matroska => matroska::write(input, payload)?,
    };

    if !cover_images.is_empty() {
        cover_art::write(input, cover_images)
            .with_context(|| format!("writing cover art to {}", input.display()))?;
    }

    Ok(report)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContainerKind {
    Vorbis,
    Id3,
    Mp4,
    Matroska,
}

fn container_kind(path: &Path) -> anyhow::Result<ContainerKind> {
    if is_matroska(path)? {
        return Ok(ContainerKind::Matroska);
    }

    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let file_type =
        probe.file_type().ok_or_else(|| anyhow!("unrecognised file type: {}", path.display()))?;
    match file_type {
        FileType::Flac | FileType::Vorbis | FileType::Opus => Ok(ContainerKind::Vorbis),
        FileType::Mpeg => Ok(ContainerKind::Id3),
        FileType::Mp4 => Ok(ContainerKind::Mp4),
        other => bail!("unsupported media-tag-edit container: {other:?}"),
    }
}

fn is_matroska(path: &Path) -> anyhow::Result<bool> {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path)
        .with_context(|| format!("failed to open {} for container detection", path.display()))?;
    let mut buf = [0_u8; 4];
    let read = file.read(&mut buf)?;
    Ok(read == 4 && buf == [0x1A, 0x45, 0xDF, 0xA3])
}

#[cfg(test)]
pub(crate) mod testutil {
    use std::path::Path;
    use std::process::Command;

    /// Writes a minimal valid silent FLAC file for media-tag-edit tests.
    pub(crate) fn write_silent_flac(path: &Path) {
        let env_pairs = crate::child_env::default_host_inherited_env_pairs();
        let mut cmd = Command::new("ffmpeg");
        mediapm_utils::child_env::apply_std(&mut cmd, &env_pairs);
        let status = cmd
            .args([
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
            ])
            .arg(path)
            .status()
            .expect("ffmpeg available for silent flac fixture");
        assert!(status.success(), "ffmpeg failed to create silent flac fixture");
    }

    /// Writes a minimal valid silent MP3 file for media-tag-edit tests.
    pub(crate) fn write_silent_mp3(path: &Path) {
        let env_pairs = crate::child_env::default_host_inherited_env_pairs();
        let mut cmd = Command::new("ffmpeg");
        mediapm_utils::child_env::apply_std(&mut cmd, &env_pairs);
        let status = cmd
            .args([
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
            ])
            .arg(path)
            .status()
            .expect("ffmpeg available for silent mp3 fixture");
        assert!(status.success(), "ffmpeg failed to create silent mp3 fixture");
    }

    /// Writes a minimal valid silent M4A file for media-tag-edit tests.
    pub(crate) fn write_silent_m4a(path: &Path) {
        let env_pairs = crate::child_env::default_host_inherited_env_pairs();
        let mut cmd = Command::new("ffmpeg");
        mediapm_utils::child_env::apply_std(&mut cmd, &env_pairs);
        let status = cmd
            .args([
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
            ])
            .arg(path)
            .status()
            .expect("ffmpeg available for silent m4a fixture");
        assert!(status.success(), "ffmpeg failed to create silent m4a fixture");
    }

    /// Writes a minimal valid silent Matroska file for media-tag-edit tests.
    pub(crate) fn write_silent_mkv(path: &Path) {
        let env_pairs = crate::child_env::default_host_inherited_env_pairs();
        let mut cmd = Command::new("ffmpeg");
        mediapm_utils::child_env::apply_std(&mut cmd, &env_pairs);
        let status = cmd
            .args([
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
            ])
            .arg(path)
            .status()
            .expect("ffmpeg available for silent mkv fixture");
        assert!(status.success(), "ffmpeg failed to create silent mkv fixture");
    }
}

#[cfg(test)]
mod tests {
    use super::{MediaTagEditOptions, cover_art, payload, run_media_tag_edit, testutil, vorbis};

    #[tokio::test]
    async fn existing_cover_art_is_preserved_when_no_new_cover_art_is_produced() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let input = dir.path().join("in.flac");
        testutil::write_silent_flac(&input);

        cover_art::write(&input, &[cover_art::CoverImage::front_png(b"png-bytes")])
            .expect("seed cover art");

        let payload =
            payload::TagPayload::from_pairs(vec![("ARTIST".to_string(), "X".to_string())]);
        run_media_tag_edit(
            MediaTagEditOptions { input: input.clone(), payload, ..Default::default() },
            &[],
        )
        .await
        .expect("writer");

        assert_eq!(
            cover_art::read_front(&input).expect("read cover art"),
            Some(b"png-bytes".to_vec()),
            "empty cover-art input means no cover-art mutation"
        );
    }

    /// Proves the tagger-to-writer hand-off preserves list-valued tags.
    ///
    /// The tagger emits repeated ffmetadata keys for multi-value tags; the
    /// payload conversion keeps them as typed list values, and the writer
    /// stores every value in the container.
    #[tokio::test]
    async fn the_tagger_hands_lists_to_the_writer_and_the_written_file_keeps_them() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let input = dir.path().join("in.flac");
        testutil::write_silent_flac(&input);

        let ffmetadata_pairs = vec![
            ("ARTIST".to_string(), "Sonny Rollins".to_string()),
            ("ARTIST".to_string(), "Sonny Stitt".to_string()),
            ("GENRE".to_string(), "Jazz".to_string()),
            ("GENRE".to_string(), "Bebop".to_string()),
        ];
        let payload = payload::TagPayload::from_pairs(ffmetadata_pairs);
        assert_eq!(
            payload.get("ARTIST").map(<[String]>::len),
            Some(2),
            "tagger must emit every artist value as a list element"
        );

        run_media_tag_edit(
            MediaTagEditOptions {
                input: input.clone(),
                payload: payload.clone(),
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("writer");

        let written = vorbis::read(&input).expect("read");
        assert_eq!(
            written.get("ARTIST"),
            payload.get("ARTIST"),
            "what the tagger emitted must be what the container holds"
        );
        assert_eq!(written.get("GENRE"), payload.get("GENRE"));
    }
}

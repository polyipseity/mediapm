//! Media-tag-edit builtin: a typed, list-preserving hand-off from the media tagger
//! to a container-aware writer.

pub mod cover_art;
pub(crate) mod ebml_crc32;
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

/// How `SimpleTag` names are normalized when writing Matroska tags.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TagNamePolicy {
    /// Normalize assigned tag names to the Matroska-conformant form.
    #[default]
    Strict,
    /// Preserve existing on-disk names and normalize only names this write creates.
    Preserve,
}

impl TagNamePolicy {
    /// Parses a policy name.
    ///
    /// # Errors
    ///
    /// Returns an error naming the accepted values when `value` is unknown.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "strict" => Ok(Self::Strict),
            "preserve" => Ok(Self::Preserve),
            other => {
                Err(format!("unknown tag_name_policy '{other}' (expected strict or preserve)"))
            }
        }
    }

    /// Returns the stable config/CLI name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Preserve => "preserve",
        }
    }
}

impl std::fmt::Display for TagNamePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TagNamePolicy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Options for one media-tag-edit invocation.
#[derive(Debug, Clone, Default)]
pub struct MediaTagEditOptions {
    /// Media file to write tags into.
    pub input: PathBuf,
    /// Typed, list-preserving tag payload to apply.
    pub payload: TagPayload,
    /// Cover images to embed. An empty list preserves existing cover art.
    pub cover_images: Vec<CoverImage>,
    /// How Matroska `SimpleTag` names are normalized.
    pub tag_name_policy: TagNamePolicy,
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
    let tag_name_policy = options.tag_name_policy;

    tokio::task::spawn_blocking(move || {
        run_media_tag_edit_blocking(&input, &payload, &cover_images, tag_name_policy)
    })
    .await
    .context("media-tag-edit blocking task panicked")?
}

/// Synchronous media-tag-edit implementation used by the blocking wrapper and tests.
fn run_media_tag_edit_blocking(
    input: &Path,
    payload: &TagPayload,
    cover_images: &[CoverImage],
    tag_name_policy: TagNamePolicy,
) -> anyhow::Result<TagEditReport> {
    let kind = container_kind(input)?;
    let report = match kind {
        ContainerKind::Vorbis => vorbis::write(input, payload)?,
        ContainerKind::Id3 => id3::write(input, payload)?,
        ContainerKind::Mp4 => mp4::write(input, payload)?,
        ContainerKind::Matroska => matroska::write_with_policy(input, payload, tag_name_policy)?,
    };

    if !cover_images.is_empty() {
        cover_art::write(input, cover_images)
            .with_context(|| format!("writing cover art to {}", input.display()))?;
    }

    Ok(report)
}

/// Reads the container's tags as a list-preserving payload.
///
/// # Errors
///
/// Returns an error if the file cannot be read or its container is unsupported.
pub fn read_tag_payload(input: &Path) -> anyhow::Result<TagPayload> {
    let kind = container_kind(input)?;
    match kind {
        ContainerKind::Vorbis => vorbis::read(input),
        ContainerKind::Id3 => id3::read(input),
        ContainerKind::Mp4 => mp4::read(input),
        ContainerKind::Matroska => matroska::read(input),
    }
}

/// Exports the container's tags as a lossless ffmetadata document.
///
/// The document preserves repeated keys as repeated entries and escapes
/// metadata values in ffmetadata format.
///
/// # Errors
///
/// Returns an error if the file cannot be read or its container is unsupported.
pub fn export_ffmetadata(input: &Path) -> anyhow::Result<String> {
    let payload = read_tag_payload(input)?;
    let pairs: Vec<(String, String)> = payload
        .entries
        .iter()
        .flat_map(|entry| entry.values.iter().map(move |value| (entry.name.clone(), value.clone())))
        .collect();
    Ok(ffmetadata::render(&pairs))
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
    use super::{
        MediaTagEditOptions, TagNamePolicy, cover_art, payload, run_media_tag_edit, testutil,
        vorbis,
    };

    #[test]
    fn tag_name_policy_parses_displays_and_rejects_unknown_values() {
        assert_eq!("strict".parse::<TagNamePolicy>().unwrap(), TagNamePolicy::Strict);
        assert_eq!("preserve".parse::<TagNamePolicy>().unwrap(), TagNamePolicy::Preserve);
        assert_eq!(" STRICT ".parse::<TagNamePolicy>().unwrap(), TagNamePolicy::Strict);
        assert_eq!(TagNamePolicy::Strict.to_string(), "strict");
        assert_eq!(TagNamePolicy::Preserve.to_string(), "preserve");

        let err = "AlBUm".parse::<TagNamePolicy>().unwrap_err();
        assert!(
            err.contains("strict") && err.contains("preserve"),
            "rejection names the accepted values: {err}"
        );
        assert!(err.contains("album"), "rejection names the bad value: {err}");
    }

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

    /// I9: the export -> sd-style rewrite -> apply-ffmetadata chain preserves
    /// multi-value tags. The real ffmetadata export/apply code runs; the sd
    /// rewrite is the same text substitution the chain configures.
    #[tokio::test]
    async fn i9_rsgain_tag_chain_preserves_multi_value_tags_end_to_end() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");

        // Source media with multi-value tags that must survive the chain.
        let source = dir.path().join("source.flac");
        testutil::write_silent_flac(&source);
        let source_payload = payload::TagPayload::from_pairs(vec![
            ("ARTIST".to_string(), "Sonny Rollins".to_string()),
            ("ARTIST".to_string(), "Sonny Stitt".to_string()),
            ("GENRE".to_string(), "Jazz".to_string()),
            ("GENRE".to_string(), "Bebop".to_string()),
            ("ENGINEER".to_string(), "Alice".to_string()),
            ("ENGINEER".to_string(), "Bob".to_string()),
            ("TITLE".to_string(), "Eternal Triangle".to_string()),
        ]);
        run_media_tag_edit(
            MediaTagEditOptions {
                input: source.clone(),
                payload: source_payload.clone(),
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("write source tags");

        // rsgain-tagged extracted audio (analysis output carries ReplayGain tags).
        let rsgain_output = dir.path().join("rsgain.flac");
        testutil::write_silent_flac(&rsgain_output);
        let rg_payload = payload::TagPayload::from_pairs(vec![
            ("REPLAYGAIN_TRACK_GAIN".to_string(), "-7.20 dB".to_string()),
            ("REPLAYGAIN_TRACK_PEAK".to_string(), "0.987654".to_string()),
            ("R128_TRACK_GAIN".to_string(), "123".to_string()),
        ]);
        run_media_tag_edit(
            MediaTagEditOptions {
                input: rsgain_output.clone(),
                payload: rg_payload,
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("write replaygain tags");

        // Export (media-tag-edit export_ffmetadata).
        let exported = super::export_ffmetadata(&rsgain_output).expect("export ffmetadata");

        // sd rewrites (same patterns as the rsgain workflow): REPLAYGAIN_ lowercased;
        // R128_ stays canonical.
        let rewritten = exported.replace("REPLAYGAIN_", "replaygain_");

        // Apply merged ffmetadata to the source (media-tag-edit apply_ffmetadata logic).
        let existing = super::read_tag_payload(&source).expect("read source");
        let existing_pairs: Vec<(String, String)> = existing
            .entries
            .iter()
            .flat_map(|entry| entry.values.iter().map(move |v| (entry.name.clone(), v.clone())))
            .collect();
        let mut generated =
            super::ffmetadata::parse_global_only(&rewritten).expect("parse rewritten");
        let extra = super::ffmetadata::parse_global_only(
            ";FFMETADATA1\nreplaygain_reference_loudness=89.0 dB\n",
        )
        .expect("parse extra");
        generated.extend(extra);
        let merged = super::ffmetadata::merge_maps(existing_pairs, generated);
        let merged_payload = payload::TagPayload::from_pairs(merged);

        run_media_tag_edit(
            MediaTagEditOptions {
                input: source.clone(),
                payload: merged_payload,
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("apply merged ffmetadata");

        // Read back with our own reader and compare against lists.
        let written = super::read_tag_payload(&source).expect("read back");
        assert_eq!(
            written.get("ARTIST"),
            Some(&["Sonny Rollins".to_string(), "Sonny Stitt".to_string()][..]),
            "artist list must survive"
        );
        assert_eq!(
            written.get("GENRE"),
            Some(&["Jazz".to_string(), "Bebop".to_string()][..]),
            "genre list must survive"
        );
        assert_eq!(
            written.get("ENGINEER"),
            Some(&["Alice".to_string(), "Bob".to_string()][..]),
            "engineer list must survive"
        );
        assert_eq!(written.get("TITLE"), Some(&["Eternal Triangle".to_string()][..]));
        assert_eq!(written.get("replaygain_TRACK_GAIN"), Some(&["-7.20 dB".to_string()][..]));
        assert_eq!(written.get("replaygain_TRACK_PEAK"), Some(&["0.987654".to_string()][..]));
        assert_eq!(written.get("R128_TRACK_GAIN"), Some(&["123".to_string()][..]));
        assert_eq!(
            written.get("replaygain_reference_loudness"),
            Some(&["89.0 dB".to_string()][..])
        );
    }
}

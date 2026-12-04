//! Cover-art types and per-container cover-art writes for the media tag edit.

use std::path::Path;

use anyhow::{Context as _, anyhow, bail};
use lofty::config::{ParseOptions, WriteOptions};
use lofty::file::{AudioFile, FileType};
use lofty::flac::FlacFile;
use lofty::id3::v2::{AttachedPictureFrame, Frame, Id3v2Tag};
use lofty::mp4::Mp4File;
use lofty::mpeg::MpegFile;
use lofty::ogg::OggPictureStorage;
use lofty::picture::{MimeType, Picture, PictureType};
use lofty::probe::Probe;
use lofty::tag::TagExt;

use super::matroska;

/// The semantic role of an embedded cover image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoverKind {
    /// Front cover image.
    Front,
}

/// One cover image to embed in a container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverImage {
    /// Semantic role of the image.
    pub kind: CoverKind,
    /// Human-readable description carried by containers that support it.
    pub description: String,
    /// MIME type, for example `image/png`.
    pub mime: String,
    /// Raw image bytes.
    pub data: Vec<u8>,
}

impl CoverImage {
    /// Builds a front-cover PNG image.
    #[must_use]
    pub fn front_png(data: impl Into<Vec<u8>>) -> Self {
        Self {
            kind: CoverKind::Front,
            description: String::new(),
            mime: "image/png".to_string(),
            data: data.into(),
        }
    }
}

/// Writes cover art to a supported container.
///
/// The managed cover set becomes exactly `images`. For FLAC and MP3, managed
/// `CoverFront` pictures are replaced. For MP4, `covr` pictures are replaced.
/// For Matroska, managed cover `AttachedFile` entries are replaced via the EBML
/// attachments writer while other attachments are preserved.
///
/// # Errors
///
/// Returns an error if the container is unsupported or the write fails.
pub fn write(path: &Path, images: &[CoverImage]) -> anyhow::Result<()> {
    match container_kind(path)? {
        ContainerKind::Flac => write_flac(path, images),
        ContainerKind::Mp3 => write_mp3(path, images),
        ContainerKind::Mp4 => write_mp4(path, images),
        ContainerKind::Matroska => matroska::write_attachments(path, images),
    }
}

/// Reads the front cover image bytes from a supported container.
///
/// # Errors
///
/// Returns an error if the container is unsupported or the read fails.
pub fn read_front(path: &Path) -> anyhow::Result<Option<Vec<u8>>> {
    match container_kind(path)? {
        ContainerKind::Flac => read_front_flac(path),
        ContainerKind::Mp3 => read_front_mp3(path),
        ContainerKind::Mp4 => read_front_mp4(path),
        ContainerKind::Matroska => matroska::read_front_attachment(path),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContainerKind {
    Flac,
    Mp3,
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
    let file_type = probe
        .file_type()
        .ok_or_else(|| anyhow!("unrecognised cover-art container: {}", path.display()))?;
    match file_type {
        FileType::Flac => Ok(ContainerKind::Flac),
        FileType::Mpeg => Ok(ContainerKind::Mp3),
        FileType::Mp4 => Ok(ContainerKind::Mp4),
        other => bail!("unsupported cover-art container: {other:?}"),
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

fn picture_type(kind: CoverKind) -> PictureType {
    match kind {
        CoverKind::Front => PictureType::CoverFront,
    }
}

fn build_picture(image: &CoverImage) -> Picture {
    let mut picture = Picture::unchecked(image.data.clone())
        .pic_type(picture_type(image.kind))
        .mime_type(MimeType::from_str(&image.mime));
    if !image.description.is_empty() {
        picture = picture.description(image.description.clone());
    }
    picture.build()
}

fn write_flac(path: &Path, images: &[CoverImage]) -> anyhow::Result<()> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let mut reader = probe.into_inner();
    let mut file = FlacFile::read_from(&mut reader, ParseOptions::default())
        .with_context(|| format!("failed to read flac {}", path.display()))?;
    drop(reader);

    // Replace the managed cover kinds this writer owns. Removing unconditionally
    // keeps empty writes consistent across containers: "write these images" means
    // the managed cover set becomes exactly `images`.
    file.remove_picture_type(PictureType::CoverFront);
    for image in images {
        let picture = build_picture(image);
        file.insert_picture(picture, None)
            .map_err(|e| anyhow!("failed to insert FLAC picture: {e}"))?;
    }

    file.save_to_path(path, WriteOptions::default())
        .with_context(|| format!("failed to write flac {}", path.display()))?;
    Ok(())
}

fn read_front_flac(path: &Path) -> anyhow::Result<Option<Vec<u8>>> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let mut reader = probe.into_inner();
    let file = FlacFile::read_from(&mut reader, ParseOptions::default())
        .with_context(|| format!("failed to read flac {}", path.display()))?;

    Ok(file
        .pictures()
        .iter()
        .find(|(picture, _)| picture.pic_type() == PictureType::CoverFront)
        .map(|(picture, _)| picture.data().to_vec()))
}

fn write_mp3(path: &Path, images: &[CoverImage]) -> anyhow::Result<()> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let mut reader = probe.into_inner();
    let file = MpegFile::read_from(&mut reader, ParseOptions::default())
        .with_context(|| format!("failed to read mpeg {}", path.display()))?;
    drop(reader);

    let mut tag = file.id3v2().cloned().unwrap_or_else(Id3v2Tag::new);
    // Replace managed cover kinds unconditionally so an empty write clears stale
    // front cover art, matching MP4/Matroska semantics.
    tag.remove_picture_type(PictureType::CoverFront);
    for image in images {
        let picture = build_picture(image);
        tag.insert_picture(picture);
    }

    tag.save_to_path(path, WriteOptions::default())
        .with_context(|| format!("failed to write mp3 id3v2 tag {}", path.display()))?;
    Ok(())
}

fn read_front_mp3(path: &Path) -> anyhow::Result<Option<Vec<u8>>> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let mut reader = probe.into_inner();
    let file = MpegFile::read_from(&mut reader, ParseOptions::default())
        .with_context(|| format!("failed to read mpeg {}", path.display()))?;
    let Some(tag) = file.id3v2() else {
        return Ok(None);
    };

    for frame in tag {
        if let Frame::Picture(AttachedPictureFrame { picture, .. }) = frame
            && picture.pic_type() == PictureType::CoverFront
        {
            return Ok(Some(picture.data().to_vec()));
        }
    }

    Ok(None)
}

fn write_mp4(path: &Path, images: &[CoverImage]) -> anyhow::Result<()> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let mut reader = probe.into_inner();
    let mut file = Mp4File::read_from(&mut reader, ParseOptions::default())
        .with_context(|| format!("failed to read mp4 {}", path.display()))?;
    drop(reader);

    if file.ilst_mut().is_none() {
        file.set_ilst(lofty::mp4::Ilst::new());
    }
    // Replace all cover-art pictures for the kinds we manage. MP4 covr has no
    // pic_type, so replacing all pictures is the container-accurate managed set.
    let ilst = file.ilst_mut().expect("ilst was just inserted");
    ilst.remove_pictures();
    for image in images {
        let picture = build_picture(image);
        ilst.insert_picture(picture);
    }

    file.save_to_path(path, WriteOptions::default())
        .with_context(|| format!("failed to write mp4 {}", path.display()))?;
    Ok(())
}

fn read_front_mp4(path: &Path) -> anyhow::Result<Option<Vec<u8>>> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let mut reader = probe.into_inner();
    let file = Mp4File::read_from(&mut reader, ParseOptions::default())
        .with_context(|| format!("failed to read mp4 {}", path.display()))?;
    let Some(ilst) = file.ilst() else {
        return Ok(None);
    };

    Ok(ilst.pictures().and_then(|mut pictures| pictures.next().map(|p| p.data().to_vec())))
}

#[cfg(test)]
mod tests {
    use super as cover_art;
    use super::CoverImage;
    use crate::builtins::media_tag_edit::testutil::{
        write_silent_flac, write_silent_m4a, write_silent_mkv, write_silent_mp3,
    };

    #[test]
    fn flac_carries_a_front_picture_block() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.flac");
        write_silent_flac(&path);
        cover_art::write(&path, &[CoverImage::front_png(b"png-bytes")]).expect("write");
        assert_eq!(cover_art::read_front(&path).expect("read"), Some(b"png-bytes".to_vec()));
    }

    #[test]
    fn mkv_carries_a_front_attachment() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);
        cover_art::write(&path, &[CoverImage::front_png(b"png-bytes")]).expect("write");
        assert_eq!(cover_art::read_front(&path).expect("read"), Some(b"png-bytes".to_vec()));
    }

    #[test]
    fn mp3_carries_a_front_apic() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mp3");
        write_silent_mp3(&path);
        cover_art::write(&path, &[CoverImage::front_png(b"png-bytes")]).expect("write");
        assert_eq!(cover_art::read_front(&path).expect("read"), Some(b"png-bytes".to_vec()));
    }

    #[test]
    fn mp4_carries_a_front_covr() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.m4a");
        write_silent_m4a(&path);
        cover_art::write(&path, &[CoverImage::front_png(b"png-bytes")]).expect("write");
        assert_eq!(cover_art::read_front(&path).expect("read"), Some(b"png-bytes".to_vec()));
    }
}

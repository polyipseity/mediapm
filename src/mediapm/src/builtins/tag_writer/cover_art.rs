//! Cover-art types and per-container cover-art writes for the tag writer.

use std::path::Path;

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
/// # Errors
///
/// Returns an error if the container is unsupported or the write fails.
pub fn write(_path: &Path, _images: &[CoverImage]) -> anyhow::Result<()> {
    anyhow::bail!("tag-writer cover art write is not implemented yet")
}

/// Reads the front cover image bytes from a supported container.
///
/// # Errors
///
/// Returns an error if the container is unsupported or the read fails.
pub fn read_front(_path: &Path) -> anyhow::Result<Option<Vec<u8>>> {
    anyhow::bail!("tag-writer cover art read is not implemented yet")
}

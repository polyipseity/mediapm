//! `media-tag-edit` as a host builtin.
//!
//! The writer applies a typed [`TagPayload`] (and optional cover art) to a
//! staged media file in the step sandbox. It runs in-process as a host builtin
//! like the `media-tagger`.

use std::collections::BTreeMap;
use std::io::Read as _;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use mediapm_conductor::error::ConductorError;
use mediapm_conductor::tools::{
    HostBuiltin, HostBuiltinCas, HostBuiltinOutput, HostBuiltinRequest,
};

use crate::conductor_bridge::constants::INPUT_CONTENT;
use crate::tools::workflows::media_tag_edit::{
    INPUT_COVER_ART_CONTENT, INPUT_TAG_PAYLOAD_CONTENT, MEDIA_TAG_EDIT_BUILTIN_ID,
    MEDIA_TAG_EDIT_OUTPUT_FILE,
};

use super::cover_art::{CoverImage, CoverKind};
use super::payload::TagPayload;
use super::{MediaTagEditOptions, run_media_tag_edit};

/// The `media-tag-edit` builtin runner mediapm registers on every run.
#[derive(Debug, Clone, Default)]
pub(crate) struct MediaTagEditBuiltin;

#[async_trait]
impl HostBuiltin for MediaTagEditBuiltin {
    fn id(&self) -> &str {
        MEDIA_TAG_EDIT_BUILTIN_ID
    }

    async fn run(
        &self,
        request: HostBuiltinRequest<'_>,
    ) -> Result<HostBuiltinOutput, ConductorError> {
        let input_path =
            stage_content(request.args, request.cas, request.sandbox_dir, INPUT_CONTENT, "input")
                .await?;
        let payload = read_payload(request.args, request.cas).await?;
        let cover_images = read_cover_art(request.args, request.cas).await?;

        let output_path = request.sandbox_dir.join(MEDIA_TAG_EDIT_OUTPUT_FILE);
        if let Some(parent) = output_path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|error| {
                ConductorError::Workflow(format!(
                    "media-tag-edit could not create output directory '{}': {error}",
                    parent.display()
                ))
            })?;
        }
        tokio::fs::copy(&input_path, &output_path).await.map_err(|error| {
            ConductorError::Workflow(format!(
                "media-tag-edit could not stage output '{}' from '{}': {error}",
                output_path.display(),
                input_path.display()
            ))
        })?;

        run_media_tag_edit(MediaTagEditOptions { input: output_path, payload, cover_images }, &[])
            .await
            .map_err(|error| {
                ConductorError::Workflow(format!("media-tag-edit failed: {error:#}"))
            })?;

        Ok(HostBuiltinOutput::default())
    }
}

async fn stage_content(
    args: &BTreeMap<String, String>,
    cas: &dyn HostBuiltinCas,
    sandbox_dir: &Path,
    key: &str,
    file_name: &str,
) -> Result<PathBuf, ConductorError> {
    let hash_text = args.get(key).map(String::as_str).map(str::trim).unwrap_or_default();
    if hash_text.is_empty() {
        return Err(ConductorError::Workflow(format!(
            "media-tag-edit missing required input '{key}'"
        )));
    }

    let hash = hash_text.parse::<mediapm_cas::Hash>().map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit input '{key}' is not a content hash ('{hash_text}'): {error}"
        ))
    })?;
    let bytes = cas.get(hash).await.map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not read input '{key}' from the store ('{hash}'): {error}"
        ))
    })?;

    let staged = sandbox_dir.join("inputs").join(file_name);
    if let Some(parent) = staged.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|error| {
            ConductorError::Workflow(format!(
                "media-tag-edit could not create staging directory '{}': {error}",
                parent.display()
            ))
        })?;
    }
    tokio::fs::write(&staged, &bytes).await.map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not stage '{key}' at '{}': {error}",
            staged.display()
        ))
    })?;
    Ok(staged)
}

async fn read_payload(
    args: &BTreeMap<String, String>,
    cas: &dyn HostBuiltinCas,
) -> Result<TagPayload, ConductorError> {
    let hash_text =
        args.get(INPUT_TAG_PAYLOAD_CONTENT).map(String::as_str).map(str::trim).unwrap_or_default();
    if hash_text.is_empty() {
        return Err(ConductorError::Workflow(format!(
            "media-tag-edit missing required input '{INPUT_TAG_PAYLOAD_CONTENT}'"
        )));
    }

    let hash = hash_text.parse::<mediapm_cas::Hash>().map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit input '{INPUT_TAG_PAYLOAD_CONTENT}' is not a content hash ('{hash_text}'): {error}"
        ))
    })?;
    let bytes = cas.get(hash).await.map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not read input '{INPUT_TAG_PAYLOAD_CONTENT}' from the store ('{hash}'): {error}"
        ))
    })?;

    serde_json::from_slice::<TagPayload>(&bytes).map_err(|error| {
        ConductorError::Workflow(format!("media-tag-edit could not parse tag payload: {error}"))
    })
}

async fn read_cover_art(
    args: &BTreeMap<String, String>,
    cas: &dyn HostBuiltinCas,
) -> Result<Vec<CoverImage>, ConductorError> {
    let Some(hash_text) = args.get(INPUT_COVER_ART_CONTENT).map(String::as_str).map(str::trim)
    else {
        return Ok(Vec::new());
    };
    if hash_text.is_empty() {
        return Ok(Vec::new());
    }

    let hash = hash_text.parse::<mediapm_cas::Hash>().map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit input '{INPUT_COVER_ART_CONTENT}' is not a content hash ('{hash_text}'): {error}"
        ))
    })?;
    let bytes = cas.get(hash).await.map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not read input '{INPUT_COVER_ART_CONTENT}' from the store ('{hash}'): {error}"
        ))
    })?;

    decode_cover_art_zip(&bytes)
}

fn decode_cover_art_zip(bytes: &[u8]) -> Result<Vec<CoverImage>, ConductorError> {
    let reader = std::io::Cursor::new(bytes);
    let mut archive = zip::ZipArchive::new(reader).map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not read cover-art archive: {error}"
        ))
    })?;

    let mut images = Vec::new();
    for slot_index in 1..=archive.len() {
        let flag_name = format!("coverart/coverart-slot-{slot_index}.flag");
        let image_name = format!("coverart/coverart-slot-{slot_index}.bin");

        let flag = match archive.by_name(&flag_name) {
            Ok(mut entry) => {
                let mut buf = Vec::new();
                entry.read_to_end(&mut buf).map_err(|error| {
                    ConductorError::Workflow(format!(
                        "media-tag-edit could not read '{flag_name}' from cover-art archive: {error}"
                    ))
                })?;
                buf
            }
            Err(zip::result::ZipError::FileNotFound) => break,
            Err(error) => {
                return Err(ConductorError::Workflow(format!(
                    "media-tag-edit could not read '{flag_name}' from cover-art archive: {error}"
                )));
            }
        };

        if flag.is_empty() {
            continue;
        }

        let mut entry = archive.by_name(&image_name).map_err(|error| {
            ConductorError::Workflow(format!(
                "media-tag-edit could not read '{image_name}' from cover-art archive: {error}"
            ))
        })?;
        let mut data = Vec::new();
        entry.read_to_end(&mut data).map_err(|error| {
            ConductorError::Workflow(format!(
                "media-tag-edit could not read '{image_name}' from cover-art archive: {error}"
            ))
        })?;
        if data.is_empty() {
            continue;
        }
        let mime = guess_image_mime(&data).to_string();
        images.push(CoverImage { kind: CoverKind::Front, description: String::new(), mime, data });
    }

    Ok(images)
}

fn guess_image_mime(data: &[u8]) -> &'static str {
    if data.starts_with(b"\x89PNG\r\n\x1a\n") {
        "image/png"
    } else if data.starts_with(&[0xFF, 0xD8, 0xFF]) {
        "image/jpeg"
    } else if data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a") {
        "image/gif"
    } else if data.len() >= 12 && &data[0..4] == b"RIFF" && &data[8..12] == b"WEBP" {
        "image/webp"
    } else if data.starts_with(b"BM") {
        "image/bmp"
    } else {
        "application/octet-stream"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_cover_art_zip_reads_true_slots() {
        let mut buf = std::io::Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut buf);
            let options = zip::write::SimpleFileOptions::default();
            writer.start_file("coverart/coverart-slot-1.flag", options).unwrap();
            std::io::Write::write_all(&mut writer, b"true").unwrap();
            writer.start_file("coverart/coverart-slot-1.bin", options).unwrap();
            std::io::Write::write_all(&mut writer, b"\x89PNG\r\n\x1a\nabc").unwrap();
            writer.start_file("coverart/coverart-slot-2.flag", options).unwrap();
            std::io::Write::write_all(&mut writer, b"").unwrap();
            writer.start_file("coverart/coverart-slot-2.bin", options).unwrap();
            std::io::Write::write_all(&mut writer, b"").unwrap();
            writer.finish().unwrap();
        }
        let images = decode_cover_art_zip(buf.get_ref()).expect("decode");
        assert_eq!(images.len(), 1);
        assert_eq!(images[0].mime, "image/png");
    }
}

//! `media-tag-edit` as a host builtin.
//!
//! The writer applies tags from an ffmetadata document (and optional cover art)
//! to a staged media file in the step sandbox. It parses the ffmetadata into a
//! typed [`TagPayload`] internally. It runs in-process as a host builtin like
//! the `media-tagger`.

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
    INPUT_ACTION, INPUT_COVER_ART_CONTENT, INPUT_FFMETADATA_CONTENT, INPUT_METADATA,
    INPUT_TAG_NAME_POLICY, MEDIA_TAG_EDIT_BUILTIN_ID, MEDIA_TAG_EDIT_OUTPUT_FILE,
    MEDIA_TAG_EDIT_REPORT_FILE,
};

use super::cover_art::{CoverImage, CoverKind};
use super::ffmetadata;
use super::payload::TagPayload;
use super::report::TagEditReport;
use super::{
    MediaTagEditOptions, TagNamePolicy, export_ffmetadata, read_tag_payload, run_media_tag_edit,
};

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
        let action = request
            .args
            .get(INPUT_ACTION)
            .map(String::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("apply");
        match action {
            "apply" => run_apply(&request).await,
            "export_ffmetadata" | "export" => run_export_ffmetadata(&request).await,
            "apply_ffmetadata" => run_apply_ffmetadata(&request).await,
            other => Err(ConductorError::Workflow(format!(
                "media-tag-edit unknown action '{other}' (expected apply, export_ffmetadata, or apply_ffmetadata)"
            ))),
        }
    }
}

fn read_tag_name_policy(args: &BTreeMap<String, String>) -> Result<TagNamePolicy, ConductorError> {
    let Some(value) = args.get(INPUT_TAG_NAME_POLICY).map(String::as_str).map(str::trim) else {
        return Ok(TagNamePolicy::default());
    };
    if value.is_empty() {
        return Ok(TagNamePolicy::default());
    }
    TagNamePolicy::parse(value)
        .map_err(|error| ConductorError::Workflow(format!("media-tag-edit {error}")))
}

async fn run_apply(request: &HostBuiltinRequest<'_>) -> Result<HostBuiltinOutput, ConductorError> {
    let tag_name_policy = read_tag_name_policy(request.args)?;
    let input_path =
        stage_content(request.args, request.cas, request.sandbox_dir, INPUT_CONTENT, "input")
            .await?;
    let payload = read_ffmetadata_payload(request.args, request.cas).await?;
    let cover_images = read_cover_art(request.args, request.cas).await?;

    let output_path = request.sandbox_dir.join(MEDIA_TAG_EDIT_OUTPUT_FILE);
    prepare_output(&input_path, &output_path).await?;

    let report = run_media_tag_edit(
        MediaTagEditOptions { input: output_path, payload, cover_images, tag_name_policy },
        &[],
    )
    .await
    .map_err(|error| ConductorError::Workflow(format!("media-tag-edit failed: {error:#}")))?;
    write_report(request.sandbox_dir, &report).await?;

    Ok(HostBuiltinOutput::default())
}

async fn run_export_ffmetadata(
    request: &HostBuiltinRequest<'_>,
) -> Result<HostBuiltinOutput, ConductorError> {
    let input_path =
        stage_content(request.args, request.cas, request.sandbox_dir, INPUT_CONTENT, "input")
            .await?;
    let document = tokio::task::spawn_blocking(move || export_ffmetadata(&input_path))
        .await
        .map_err(|error| {
            ConductorError::Workflow(format!("media-tag-edit export task panicked: {error}"))
        })?
        .map_err(|error| {
            ConductorError::Workflow(format!("media-tag-edit export failed: {error:#}"))
        })?;

    let output_path = request.sandbox_dir.join(MEDIA_TAG_EDIT_OUTPUT_FILE);
    if let Some(parent) = output_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|error| {
            ConductorError::Workflow(format!(
                "media-tag-edit could not create output directory '{}': {error}",
                parent.display()
            ))
        })?;
    }
    tokio::fs::write(&output_path, document).await.map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not write ffmetadata output '{}': {error}",
            output_path.display()
        ))
    })?;
    write_report(request.sandbox_dir, &TagEditReport::default()).await?;

    Ok(HostBuiltinOutput::default())
}

async fn run_apply_ffmetadata(
    request: &HostBuiltinRequest<'_>,
) -> Result<HostBuiltinOutput, ConductorError> {
    let input_path =
        stage_content(request.args, request.cas, request.sandbox_dir, INPUT_CONTENT, "input")
            .await?;
    let ffmetadata_text = read_cas_text(request.args, request.cas, INPUT_FFMETADATA_CONTENT, true)
        .await?
        .unwrap_or_default();
    let extra_metadata = request
        .args
        .get(INPUT_METADATA)
        .map(String::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or_default()
        .to_string();
    let cover_images = read_cover_art(request.args, request.cas).await?;

    let input_for_read = input_path.clone();
    let merged_payload = tokio::task::spawn_blocking(move || {
        let existing_payload = read_tag_payload(&input_for_read)?;
        let existing_pairs: Vec<(String, String)> = existing_payload
            .entries
            .iter()
            .flat_map(|entry| {
                entry.values.iter().map(move |value| (entry.name.clone(), value.clone()))
            })
            .collect();

        let mut generated_pairs = ffmetadata::parse_global_only(&ffmetadata_text)?;
        if !extra_metadata.trim().is_empty() {
            let extra_doc = format!(";FFMETADATA1\n{extra_metadata}\n");
            let extra_pairs = ffmetadata::parse_global_only(&extra_doc)?;
            generated_pairs.extend(extra_pairs);
        }

        let merged = ffmetadata::merge_maps(existing_pairs, generated_pairs);
        Ok::<TagPayload, anyhow::Error>(TagPayload::from_pairs(merged))
    })
    .await
    .map_err(|error| {
        ConductorError::Workflow(format!("media-tag-edit apply_ffmetadata task panicked: {error}"))
    })?
    .map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not prepare ffmetadata payload: {error:#}"
        ))
    })?;

    let output_path = request.sandbox_dir.join(MEDIA_TAG_EDIT_OUTPUT_FILE);
    prepare_output(&input_path, &output_path).await?;

    let tag_name_policy = read_tag_name_policy(request.args)?;
    let report = run_media_tag_edit(
        MediaTagEditOptions {
            input: output_path,
            payload: merged_payload,
            cover_images,
            tag_name_policy,
        },
        &[],
    )
    .await
    .map_err(|error| ConductorError::Workflow(format!("media-tag-edit failed: {error:#}")))?;
    write_report(request.sandbox_dir, &report).await?;

    Ok(HostBuiltinOutput::default())
}

async fn prepare_output(input_path: &Path, output_path: &Path) -> Result<(), ConductorError> {
    if let Some(parent) = output_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|error| {
            ConductorError::Workflow(format!(
                "media-tag-edit could not create output directory '{}': {error}",
                parent.display()
            ))
        })?;
    }
    tokio::fs::copy(input_path, output_path).await.map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not stage output '{}' from '{}': {error}",
            output_path.display(),
            input_path.display()
        ))
    })?;
    Ok(())
}

async fn write_report(sandbox_dir: &Path, report: &TagEditReport) -> Result<(), ConductorError> {
    let output_path = sandbox_dir.join(MEDIA_TAG_EDIT_REPORT_FILE);
    if let Some(parent) = output_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|error| {
            ConductorError::Workflow(format!(
                "media-tag-edit could not create report directory '{}': {error}",
                parent.display()
            ))
        })?;
    }
    let bytes = serde_json::to_vec_pretty(report).map_err(|error| {
        ConductorError::Workflow(format!("media-tag-edit could not serialize report: {error}"))
    })?;
    tokio::fs::write(&output_path, bytes).await.map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not write report '{}': {error}",
            output_path.display()
        ))
    })?;
    Ok(())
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

async fn read_cas_text(
    args: &BTreeMap<String, String>,
    cas: &dyn HostBuiltinCas,
    key: &str,
    required: bool,
) -> Result<Option<String>, ConductorError> {
    let Some(hash_text) = args.get(key).map(String::as_str).map(str::trim) else {
        if required {
            return Err(ConductorError::Workflow(format!(
                "media-tag-edit missing required input '{key}'"
            )));
        }
        return Ok(None);
    };
    if hash_text.is_empty() {
        if required {
            return Err(ConductorError::Workflow(format!(
                "media-tag-edit missing required input '{key}'"
            )));
        }
        return Ok(None);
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
    let text = String::from_utf8(bytes.to_vec()).map_err(|error| {
        ConductorError::Workflow(format!("media-tag-edit input '{key}' is not UTF-8 text: {error}"))
    })?;
    Ok(Some(text))
}

async fn read_ffmetadata_payload(
    args: &BTreeMap<String, String>,
    cas: &dyn HostBuiltinCas,
) -> Result<TagPayload, ConductorError> {
    let hash_text =
        args.get(INPUT_FFMETADATA_CONTENT).map(String::as_str).map(str::trim).unwrap_or_default();
    if hash_text.is_empty() {
        return Err(ConductorError::Workflow(format!(
            "media-tag-edit missing required input '{INPUT_FFMETADATA_CONTENT}'"
        )));
    }

    let hash = hash_text.parse::<mediapm_cas::Hash>().map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit input '{INPUT_FFMETADATA_CONTENT}' is not a content hash ('{hash_text}'): {error}"
        ))
    })?;
    let bytes = cas.get(hash).await.map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit could not read input '{INPUT_FFMETADATA_CONTENT}' from the store ('{hash}'): {error}"
        ))
    })?;
    let text = String::from_utf8(bytes.to_vec()).map_err(|error| {
        ConductorError::Workflow(format!(
            "media-tag-edit input '{INPUT_FFMETADATA_CONTENT}' is not UTF-8 text: {error}"
        ))
    })?;
    let pairs = ffmetadata::parse(&text)
        .map_err(|error| {
            ConductorError::Workflow(format!(
                "media-tag-edit could not parse ffmetadata input '{INPUT_FFMETADATA_CONTENT}': {error:#}"
            ))
        })?
        .into_iter()
        // Lowercase is the pipeline's canonical spelling; see
        // `ffmetadata::sanitize_metadata_key` for the Vorbis/FFmpeg/Matroska
        // casing rationale (R11).
        .map(|(key, value)| (ffmetadata::sanitize_metadata_key(&key), value))
        .collect::<Vec<_>>();
    Ok(TagPayload::from_pairs(pairs))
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

    /// Host action dispatch (`export_ffmetadata` -> `apply_ffmetadata`) preserves
    /// multi-value tags and exercises the workflow arg keys.
    #[tokio::test]
    async fn host_dispatch_export_and_apply_ffmetadata_preserves_multi_value_tags() {
        struct MockCas {
            objects: std::collections::BTreeMap<mediapm_cas::Hash, bytes::Bytes>,
        }

        #[async_trait::async_trait]
        impl HostBuiltinCas for MockCas {
            async fn get(
                &self,
                hash: mediapm_cas::Hash,
            ) -> Result<bytes::Bytes, mediapm_cas::CasError> {
                self.objects.get(&hash).cloned().ok_or(mediapm_cas::CasError::NotFound(hash))
            }
        }

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let source = dir.path().join("source.flac");
        crate::builtins::media_tag_edit::testutil::write_silent_flac(&source);

        // Seed multi-value tags on the source (real file, no ffprobe).
        let source_payload =
            crate::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
                ("ARTIST".to_string(), "Sonny Rollins".to_string()),
                ("ARTIST".to_string(), "Sonny Stitt".to_string()),
                ("GENRE".to_string(), "Jazz".to_string()),
                ("GENRE".to_string(), "Bebop".to_string()),
                ("ENGINEER".to_string(), "Alice".to_string()),
                ("ENGINEER".to_string(), "Bob".to_string()),
                ("TITLE".to_string(), "Eternal Triangle".to_string()),
            ]);
        crate::builtins::media_tag_edit::run_media_tag_edit(
            crate::builtins::media_tag_edit::MediaTagEditOptions {
                input: source.clone(),
                payload: source_payload.clone(),
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("seed source tags");

        let source_bytes = std::fs::read(&source).expect("read source");
        let source_hash = mediapm_cas::Hash::from_content(&source_bytes);

        let mut cas = MockCas { objects: std::collections::BTreeMap::new() };
        cas.objects.insert(source_hash, bytes::Bytes::from(source_bytes));

        let builtin = MediaTagEditBuiltin;

        // Export through host action dispatch (workflow arg keys).
        let export_sandbox = dir.path().join("sandbox-export");
        std::fs::create_dir_all(&export_sandbox).expect("export sandbox");
        let export_args = std::collections::BTreeMap::from([
            (INPUT_ACTION.to_string(), "export_ffmetadata".to_string()),
            (INPUT_CONTENT.to_string(), source_hash.to_string()),
        ]);
        builtin
            .run(HostBuiltinRequest {
                args: &export_args,
                cas: &cas,
                outermost_config_dir: dir.path(),
                sandbox_dir: &export_sandbox,
            })
            .await
            .expect("export_ffmetadata dispatch");

        let exported = std::fs::read_to_string(export_sandbox.join(MEDIA_TAG_EDIT_OUTPUT_FILE))
            .expect("exported ffmetadata");

        // Simulate the sd rewrite step: mutate TITLE only, keep repeated keys.
        let rewritten = exported.replace("Eternal Triangle", "Eternal Triangle (remastered)");
        let rewritten_hash = mediapm_cas::Hash::from_content(rewritten.as_bytes());
        cas.objects.insert(rewritten_hash, bytes::Bytes::from(rewritten));

        // Apply through host action dispatch (workflow arg keys).
        let apply_sandbox = dir.path().join("sandbox-apply");
        std::fs::create_dir_all(&apply_sandbox).expect("apply sandbox");
        let apply_args = std::collections::BTreeMap::from([
            (INPUT_ACTION.to_string(), "apply_ffmetadata".to_string()),
            (INPUT_CONTENT.to_string(), source_hash.to_string()),
            (INPUT_FFMETADATA_CONTENT.to_string(), rewritten_hash.to_string()),
            (INPUT_METADATA.to_string(), "replaygain_reference_loudness=89.0 dB".to_string()),
        ]);
        builtin
            .run(HostBuiltinRequest {
                args: &apply_args,
                cas: &cas,
                outermost_config_dir: dir.path(),
                sandbox_dir: &apply_sandbox,
            })
            .await
            .expect("apply_ffmetadata dispatch");

        let output = apply_sandbox.join(MEDIA_TAG_EDIT_OUTPUT_FILE);
        let written = crate::builtins::media_tag_edit::vorbis::read(&output).expect("read output");
        assert_eq!(
            written.get("ARTIST"),
            Some(&["Sonny Rollins".to_string(), "Sonny Stitt".to_string()][..])
        );
        assert_eq!(written.get("GENRE"), Some(&["Jazz".to_string(), "Bebop".to_string()][..]));
        assert_eq!(written.get("ENGINEER"), Some(&["Alice".to_string(), "Bob".to_string()][..]));
        assert_eq!(written.get("TITLE"), Some(&["Eternal Triangle (remastered)".to_string()][..]));
    }

    /// The editor applies a hand-written ffmetadata document without a tagger or
    /// `TagPayload` JSON, proving the ffmetadata contract is decoupled (D2, D3).
    #[tokio::test]
    async fn apply_action_consumes_hand_written_ffmetadata() {
        struct MockCas {
            objects: std::collections::BTreeMap<mediapm_cas::Hash, bytes::Bytes>,
        }

        #[async_trait::async_trait]
        impl HostBuiltinCas for MockCas {
            async fn get(
                &self,
                hash: mediapm_cas::Hash,
            ) -> Result<bytes::Bytes, mediapm_cas::CasError> {
                self.objects.get(&hash).cloned().ok_or(mediapm_cas::CasError::NotFound(hash))
            }
        }

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let source = dir.path().join("source.flac");
        crate::builtins::media_tag_edit::testutil::write_silent_flac(&source);
        let source_bytes = std::fs::read(&source).expect("read source");
        let source_hash = mediapm_cas::Hash::from_content(&source_bytes);

        let ffmetadata = concat!(
            ";FFMETADATA1\n",
            "TITLE=Hand Written\n",
            "ARTIST=First Artist\n",
            "ARTIST=Second Artist\n",
            "GENRE=Rock\n",
            "GENRE=Pop\n",
        );
        let ffmetadata_hash = mediapm_cas::Hash::from_content(ffmetadata.as_bytes());

        let mut cas = MockCas { objects: std::collections::BTreeMap::new() };
        cas.objects.insert(source_hash, bytes::Bytes::from(source_bytes));
        cas.objects.insert(ffmetadata_hash, bytes::Bytes::from_static(ffmetadata.as_bytes()));

        let sandbox = dir.path().join("sandbox");
        std::fs::create_dir_all(&sandbox).expect("sandbox");
        let args = std::collections::BTreeMap::from([
            (INPUT_ACTION.to_string(), "apply".to_string()),
            (INPUT_CONTENT.to_string(), source_hash.to_string()),
            (INPUT_FFMETADATA_CONTENT.to_string(), ffmetadata_hash.to_string()),
        ]);

        MediaTagEditBuiltin
            .run(HostBuiltinRequest {
                args: &args,
                cas: &cas,
                outermost_config_dir: dir.path(),
                sandbox_dir: &sandbox,
            })
            .await
            .expect("apply hand-written ffmetadata");

        let output = sandbox.join(MEDIA_TAG_EDIT_OUTPUT_FILE);
        let written = crate::builtins::media_tag_edit::vorbis::read(&output).expect("read output");
        assert_eq!(written.get("title"), Some(&["Hand Written".to_string()][..]));
        assert_eq!(
            written.get("artist"),
            Some(&["First Artist".to_string(), "Second Artist".to_string()][..])
        );
        assert_eq!(written.get("genre"), Some(&["Rock".to_string(), "Pop".to_string()][..]));
    }

    #[test]
    fn read_tag_name_policy_defaults_and_rejects_invalid_values() {
        let absent = std::collections::BTreeMap::new();
        assert_eq!(read_tag_name_policy(&absent).expect("absent defaults"), TagNamePolicy::Strict);

        let explicit = |value: &str| {
            std::collections::BTreeMap::from([(
                INPUT_TAG_NAME_POLICY.to_string(),
                value.to_string(),
            )])
        };
        assert_eq!(
            read_tag_name_policy(&explicit("preserve")).expect("preserve parses"),
            TagNamePolicy::Preserve
        );
        assert_eq!(
            read_tag_name_policy(&explicit("strict")).expect("strict parses"),
            TagNamePolicy::Strict
        );
        assert_eq!(
            read_tag_name_policy(&explicit("")).expect("empty defaults"),
            TagNamePolicy::Strict
        );

        let err = read_tag_name_policy(&explicit("ALBUM")).expect_err("unknown value must fail");
        let msg = err.to_string();
        assert!(msg.contains("strict") && msg.contains("preserve"), "names accepted values: {msg}");
        assert!(msg.contains("album"), "names the bad value: {msg}");
    }
}

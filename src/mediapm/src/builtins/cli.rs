//! Sandbox-mode entry point for `mediapm tool <id>`.
//!
//! This is the command the conductor invokes when a self-binary tool is provisioned as a
//! payload tool. It reads declared inputs from files inside the sandbox and
//! writes declared outputs into the sandbox. It does not load mediapm
//! configuration, open a store, or touch a progress terminal.

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};

#[cfg(feature = "media-tag-edit")]
use super::media_tag_edit::{self, ffmetadata, payload::TagPayload, report::TagEditReport};

#[cfg(feature = "media-tag-edit")]
use crate::tools::workflows::media_tag_edit::{
    MEDIA_TAG_EDIT_OUTPUT_FILE, MEDIA_TAG_EDIT_REPORT_FILE,
};

fn resolve_sandbox_file(sandbox: &Path, raw: &str, name: &str) -> anyhow::Result<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("{name} must not be empty");
    }
    let path = PathBuf::from(trimmed);
    let resolved = if path.is_absolute() { path } else { sandbox.join(path) };
    Ok(resolved)
}

async fn write_report(sandbox: &Path, report: &TagEditReport) -> anyhow::Result<()> {
    let path = sandbox.join(MEDIA_TAG_EDIT_REPORT_FILE);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("creating report directory '{}'", parent.display()))?;
    }
    let bytes = serde_json::to_vec_pretty(report).context("encoding media-tag-edit report")?;
    tokio::fs::write(&path, bytes)
        .await
        .with_context(|| format!("writing media-tag-edit report '{}'", path.display()))?;
    Ok(())
}

/// Runs `media-tag-edit` in sandbox mode.
///
/// # Errors
///
/// Returns an error when required sandbox arguments are missing, input files
/// cannot be read, the ffmetadata payload is invalid, or the underlying
/// media-tag-edit operation fails.
#[cfg(feature = "media-tag-edit")]
pub async fn run_media_tag_edit_sandbox(
    args: &mediapm_cli::InternalMediaTagEditArgs,
) -> anyhow::Result<()> {
    let sandbox = PathBuf::from(
        args.sandbox
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("--sandbox is required in sandbox mode"))?,
    );
    let action = args.action.as_deref().map(str::trim).filter(|v| !v.is_empty()).unwrap_or("apply");
    let tag_name_policy = args
        .tag_name_policy
        .parse::<media_tag_edit::TagNamePolicy>()
        .map_err(|error| anyhow::anyhow!("media-tag-edit {error}"))?;
    let delete_tags = args
        .delete_tags
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(media_tag_edit::DeleteTags::parse)
        .transpose()?
        .unwrap_or_default();
    let delete_stream_tags = args
        .delete_stream_tags
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(media_tag_edit::DeleteStreamTags::parse)
        .transpose()?
        .unwrap_or_default();
    let input_rel = args
        .input_content
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("--input-content is required"))?;
    let input_path = resolve_sandbox_file(&sandbox, input_rel, "input_content")?;

    match action {
        "apply" => {
            sandbox_apply(
                &sandbox,
                &input_path,
                args,
                tag_name_policy,
                delete_tags,
                delete_stream_tags,
            )
            .await
        }
        "export_ffmetadata" | "export" => sandbox_export_ffmetadata(&sandbox, input_path).await,
        "apply_ffmetadata" => {
            sandbox_apply_ffmetadata(
                &sandbox,
                &input_path,
                args,
                tag_name_policy,
                delete_tags,
                delete_stream_tags,
            )
            .await
        }
        other => bail!(
            "media-tag-edit unknown action '{other}' (expected apply, export_ffmetadata, or apply_ffmetadata)"
        ),
    }
}

#[cfg(feature = "media-tag-edit")]
async fn sandbox_apply(
    sandbox: &Path,
    input_path: &Path,
    args: &mediapm_cli::InternalMediaTagEditArgs,
    tag_name_policy: media_tag_edit::TagNamePolicy,
    delete_tags: media_tag_edit::DeleteTags,
    delete_stream_tags: media_tag_edit::DeleteStreamTags,
) -> anyhow::Result<()> {
    let ffmetadata_rel = args
        .ffmetadata_content
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("--ffmetadata-content is required for apply"))?;
    let ffmetadata_path = resolve_sandbox_file(sandbox, ffmetadata_rel, "ffmetadata_content")?;
    let ffmetadata_text = tokio::fs::read_to_string(&ffmetadata_path)
        .await
        .with_context(|| format!("reading ffmetadata '{}'", ffmetadata_path.display()))?;
    let payload = ffmetadata::parse_global_only(&ffmetadata_text)
        .map(TagPayload::from_pairs)
        .with_context(|| format!("parsing ffmetadata payload '{}'", ffmetadata_path.display()))?;

    let cover_images = read_cover_images(sandbox, args.cover_art_content.as_deref()).await?;
    let output_path = sandbox.join(MEDIA_TAG_EDIT_OUTPUT_FILE);
    prepare_output(input_path, &output_path).await?;

    let env_pairs = crate::child_env::default_host_inherited_env_pairs();
    let report = media_tag_edit::run_media_tag_edit(
        media_tag_edit::MediaTagEditOptions {
            input: output_path,
            payload,
            cover_images,
            tag_name_policy,
            delete_tags,
            delete_stream_tags,
        },
        &env_pairs,
    )
    .await
    .context("media-tag-edit failed")?;
    write_report(sandbox, &report).await?;
    Ok(())
}

#[cfg(feature = "media-tag-edit")]
async fn sandbox_export_ffmetadata(sandbox: &Path, input_path: PathBuf) -> anyhow::Result<()> {
    let exported =
        tokio::task::spawn_blocking(move || media_tag_edit::export_ffmetadata(&input_path))
            .await
            .map_err(|error| anyhow::anyhow!("media-tag-edit export task panicked: {error}"))??;
    let output_path = sandbox.join(MEDIA_TAG_EDIT_OUTPUT_FILE);
    if let Some(parent) = output_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("creating output directory '{}'", parent.display()))?;
    }
    tokio::fs::write(&output_path, exported.document)
        .await
        .with_context(|| format!("writing ffmetadata output '{}'", output_path.display()))?;
    let report = TagEditReport { written: exported.written, ..TagEditReport::default() };
    write_report(sandbox, &report).await?;
    Ok(())
}

#[cfg(feature = "media-tag-edit")]
async fn sandbox_apply_ffmetadata(
    sandbox: &Path,
    input_path: &Path,
    args: &mediapm_cli::InternalMediaTagEditArgs,
    tag_name_policy: media_tag_edit::TagNamePolicy,
    delete_tags: media_tag_edit::DeleteTags,
    delete_stream_tags: media_tag_edit::DeleteStreamTags,
) -> anyhow::Result<()> {
    let ffmetadata_text = match args.ffmetadata_content.as_deref() {
        Some(raw) if !raw.trim().is_empty() => {
            let path = resolve_sandbox_file(sandbox, raw, "ffmetadata_content")?;
            tokio::fs::read_to_string(&path)
                .await
                .with_context(|| format!("reading ffmetadata '{}'", path.display()))?
        }
        _ => String::new(),
    };
    let extra_metadata = args
        .metadata
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or_default()
        .to_owned();
    let cover_images = read_cover_images(sandbox, args.cover_art_content.as_deref()).await?;
    let input_for_read = input_path.to_path_buf();
    let merged_payload = tokio::task::spawn_blocking(move || {
        let existing_payload = media_tag_edit::read_tag_payload(&input_for_read)?;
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
    .map_err(|error| anyhow::anyhow!("media-tag-edit apply_ffmetadata task panicked: {error}"))??;

    let output_path = sandbox.join(MEDIA_TAG_EDIT_OUTPUT_FILE);
    prepare_output(input_path, &output_path).await?;
    let env_pairs = crate::child_env::default_host_inherited_env_pairs();
    let report = media_tag_edit::run_media_tag_edit(
        media_tag_edit::MediaTagEditOptions {
            input: output_path,
            payload: merged_payload,
            cover_images,
            tag_name_policy,
            delete_tags,
            delete_stream_tags,
        },
        &env_pairs,
    )
    .await
    .context("media-tag-edit failed")?;
    write_report(sandbox, &report).await?;
    Ok(())
}

#[cfg(feature = "media-tag-edit")]
async fn read_cover_images(
    sandbox: &Path,
    cover_art_content: Option<&str>,
) -> anyhow::Result<Vec<media_tag_edit::cover_art::CoverImage>> {
    let Some(raw) = cover_art_content.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(Vec::new());
    };
    let path = resolve_sandbox_file(sandbox, raw, "cover_art_content")?;
    let bytes = tokio::fs::read(&path)
        .await
        .with_context(|| format!("reading cover_art_content '{}'", path.display()))?;
    decode_cover_art_zip(&bytes)
}

#[cfg(feature = "media-tag-edit")]
fn decode_cover_art_zip(
    bytes: &[u8],
) -> anyhow::Result<Vec<media_tag_edit::cover_art::CoverImage>> {
    use media_tag_edit::cover_art::{CoverImage, CoverKind};
    use std::io::Read as _;

    let reader = std::io::Cursor::new(bytes);
    let mut archive =
        zip::ZipArchive::new(reader).context("cover_art_content is not a readable zip archive")?;
    let mut images = Vec::new();
    for slot_index in 1..=archive.len() {
        let flag_name = format!("coverart/coverart-slot-{slot_index}.flag");
        let image_name = format!("coverart/coverart-slot-{slot_index}.bin");

        let flag = match archive.by_name(&flag_name) {
            Ok(mut entry) => {
                let mut buf = Vec::new();
                entry.read_to_end(&mut buf)?;
                buf
            }
            Err(zip::result::ZipError::FileNotFound) => break,
            Err(error) => return Err(error.into()),
        };
        if flag.is_empty() {
            continue;
        }

        let mut entry = archive.by_name(&image_name)?;
        let mut data = Vec::new();
        entry.read_to_end(&mut data)?;
        if data.is_empty() {
            continue;
        }
        let mime = guess_image_mime(&data).to_string();
        images.push(CoverImage { kind: CoverKind::Front, description: String::new(), mime, data });
    }
    Ok(images)
}

#[cfg(feature = "media-tag-edit")]
fn guess_image_mime(data: &[u8]) -> &'static str {
    if data.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        "image/png"
    } else if data.starts_with(&[0xFF, 0xD8, 0xFF]) {
        "image/jpeg"
    } else if data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a") {
        "image/gif"
    } else if data.len() >= 12 && &data[0..4] == b"RIFF" && &data[8..12] == b"WEBP" {
        "image/webp"
    } else {
        "application/octet-stream"
    }
}

#[cfg(feature = "media-tag-edit")]
async fn prepare_output(input: &Path, output: &Path) -> anyhow::Result<()> {
    if let Some(parent) = output.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("creating output directory '{}'", parent.display()))?;
    }
    if input == output {
        return Ok(());
    }
    tokio::fs::copy(input, output)
        .await
        .with_context(|| format!("copying '{}' to '{}'", input.display(), output.display()))?;
    Ok(())
}

/// Runs the `media-tagger` payload-tool sandbox command.
///
/// # Errors
///
/// Returns an error when sandbox argument decoding fails or the underlying
/// media-tagger run fails.
#[cfg(feature = "media-tagger")]
#[expect(
    clippy::too_many_lines,
    reason = "linear argument-to-string-map plumbing; each option is one mapping"
)]
pub async fn run_media_tagger_sandbox(
    args: &mediapm_cli::InternalMediaTaggerArgs,
    paths: &crate::MediaPmPaths,
) -> anyhow::Result<()> {
    use std::collections::BTreeMap;
    let sandbox = args.sandbox.as_deref().unwrap_or(".");
    let sandbox_dir = std::path::Path::new(sandbox);
    let mut map = BTreeMap::new();
    let set = |m: &mut BTreeMap<String, String>, k: &str, v: String| {
        if !v.is_empty() {
            m.insert(k.to_string(), v);
        }
    };
    let set_bool = |m: &mut BTreeMap<String, String>, k: &str, v: bool| {
        m.insert(k.to_string(), v.to_string());
    };
    let set_u64 = |m: &mut BTreeMap<String, String>, k: &str, v: u64| {
        m.insert(k.to_string(), v.to_string());
    };
    set(&mut map, "acoustid_endpoint", args.acoustid_endpoint.clone());
    set(&mut map, "musicbrainz_endpoint", args.musicbrainz_endpoint.clone());
    set(&mut map, "caa_endpoint", args.caa_endpoint.clone());
    if let Some(v) = &args.cache_dir {
        set(&mut map, "cache_dir", v.clone());
    }
    set_u64(&mut map, "cache_expiry_seconds", args.cache_expiry_seconds);
    set_bool(&mut map, "use_cache", args.use_cache);
    set(&mut map, "write_tags", args.write_tags.clone());
    set(&mut map, "write_images", args.write_images.clone());
    set_bool(&mut map, "save_images_to_tags", args.save_images_to_tags);
    set_bool(&mut map, "embed_only_one_front_image", args.embed_only_one_front_image);
    set(&mut map, "ca_providers", args.ca_providers.clone());
    set_bool(&mut map, "caa_approved_only", args.caa_approved_only);
    set(&mut map, "caa_image_size", args.caa_image_size.clone());
    set_u64(&mut map, "cover_art_slot_count", args.cover_art_slot_count as u64);
    set_bool(&mut map, "enable_tag_saving", args.enable_tag_saving);
    if let Some(v) = &args.delete_tags {
        set(&mut map, "delete_tags", v.clone());
    }
    set_bool(&mut map, "preserve_existing_images", args.preserve_existing_images);
    if let Some(v) = &args.delete_stream_tags {
        set(&mut map, "delete_stream_tags", v.clone());
    }
    set_bool(&mut map, "use_genres", args.use_genres);
    set_bool(&mut map, "artists_genres", args.artists_genres);
    set_bool(&mut map, "standalone_artist_genres", args.standalone_artist_genres);
    set_bool(&mut map, "folksonomy_tags", args.folksonomy_tags);
    set(&mut map, "min_genre_usage", args.min_genre_usage.to_string());
    set(&mut map, "max_genres", args.max_genres.to_string());
    set(&mut map, "join_genres", args.join_genres.clone());
    set(&mut map, "genres_filter", args.genres_filter.clone());
    set_bool(&mut map, "only_my_genres", args.only_my_genres);
    set_bool(
        &mut map,
        "enable_logged_in_features_musicbrainz",
        args.enable_logged_in_features_musicbrainz,
    );
    set_bool(
        &mut map,
        "enable_logged_in_features_acoustid",
        args.enable_logged_in_features_acoustid,
    );
    set_bool(&mut map, "include_user_genres", args.include_user_genres);
    set_bool(&mut map, "include_user_ratings", args.include_user_ratings);
    set_bool(&mut map, "include_user_collections", args.include_user_collections);
    set_bool(&mut map, "include_user_tags", args.include_user_tags);
    set_bool(&mut map, "enable_ratings", args.enable_ratings);
    if let Some(v) = &args.musicbrainz_recording_id {
        set(&mut map, "musicbrainz_recording_id", v.clone());
    }
    if let Some(v) = &args.musicbrainz_release_id {
        set(&mut map, "musicbrainz_release_id", v.clone());
    }
    if let Some(v) = &args.musicbrainz_release_group_id {
        set(&mut map, "musicbrainz_release_group_id", v.clone());
    }
    if let Some(v) = &args.musicbrainz_track_id {
        set(&mut map, "musicbrainz_track_id", v.clone());
    }
    if let Some(v) = &args.isrc {
        set(&mut map, "isrc", v.clone());
    }
    if let Some(v) = &args.discid {
        set(&mut map, "discid", v.clone());
    }
    if let Some(v) = &args.iswc {
        set(&mut map, "iswc", v.clone());
    }
    set_bool(&mut map, "release_ars", args.release_ars);
    set_bool(&mut map, "track_ars", args.track_ars);
    if let Some(v) = &args.ffmpeg_bin {
        set(&mut map, "ffmpeg_bin", v.clone());
    }
    if let Some(v) = &args.ffmpeg_version {
        set(&mut map, "ffmpeg_version", v.clone());
    }
    if let Some(v) = &args.output_container {
        set(&mut map, "output_container", v.clone());
    }
    if !args.input.is_empty() {
        set(&mut map, crate::conductor_bridge::constants::INPUT_CONTENT, args.input.clone());
    }
    if !args.output.is_empty() {
        set(&mut map, "output", args.output.clone());
    }
    let env_pairs = crate::child_env::default_host_inherited_env_pairs();
    // R51: the host credential path comes from the step input / exported env,
    // or the top-level-resolved host path main passes through `paths.auth_file`.
    // Never invent a sandbox-cwd default.
    let auth_file = args
        .auth_file
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(std::path::PathBuf::from)
        .or_else(|| {
            std::env::var_os("MEDIAPM_AUTH_FILE").and_then(|value| {
                let value = std::path::PathBuf::from(value);
                let text = value.to_string_lossy();
                (!text.trim().is_empty()).then_some(value)
            })
        })
        .or_else(|| {
            let value = paths.auth_file.as_path();
            let text = value.to_string_lossy();
            (!text.trim().is_empty()).then(|| value.to_path_buf())
        });
    crate::builtins::media_tagger::sandbox::run_sandbox_media_tagger(
        &map,
        sandbox_dir,
        &env_pairs,
        auth_file,
    )
    .await
    .map_err(anyhow::Error::from)
}

#[cfg(test)]
mod tests {
    #[test]
    fn builtin_runners_do_not_take_conductor_cas() {
        // R44: sandbox runners receive file paths, not a conductor CAS handle.
        let cli = include_str!("cli.rs");
        let forbidden = ["HostBuiltin".to_owned() + "Cas", "Cas".to_owned() + "Api"];
        for needle in &forbidden {
            assert!(!cli.contains(needle.as_str()), "sandbox CLI must not reference {needle}");
        }
        let tagger_sandbox = include_str!("media_tagger/sandbox.rs");
        for needle in &forbidden {
            assert!(
                !tagger_sandbox.contains(needle.as_str()),
                "media-tagger sandbox must not reference {needle}"
            );
        }
    }
}

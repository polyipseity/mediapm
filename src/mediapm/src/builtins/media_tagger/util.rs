//! Shared utility helpers for media-tagger metadata normalization and output.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::Context;
use musicbrainz_rs::entity::release::Release;
use serde_json::Value;

use super::{
    FFMPEG_EXECUTABLE, MAX_FLATTENED_METADATA_ENTRIES, MAX_FLATTENED_VALUE_LEN,
    MEDIA_TAGGER_FFMPEG_BIN_ENV,
};

/// Track-position metadata resolved from release media structure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TrackPosition {
    /// MusicBrainz track MBID (release-track id), not the recording MBID.
    pub(super) track_id: String,
    /// Human-facing track number from the release tracklist.
    pub(super) track_number: String,
    /// One-based disc index in release media ordering.
    pub(super) disc_number: u32,
    /// Optional total track count for the current disc.
    pub(super) total_tracks: Option<u32>,
    /// Optional total disc count for the release.
    pub(super) total_discs: Option<u32>,
    /// Optional medium title (Picard `discsubtitle`, mbjson.py _MEDIUM_TO_METADATA).
    pub(super) disc_subtitle: Option<String>,
}

/// Resolves track/disc position metadata by matching recording MBID.
pub(super) fn resolve_track_position(
    recording_mbid: &str,
    release: &Release,
) -> Option<TrackPosition> {
    let medias = release.media.as_ref()?;

    for media in medias {
        let Some(tracks) = media.tracks.as_ref() else {
            continue;
        };
        for track in tracks {
            let Some(recording) = track.recording.as_ref() else {
                continue;
            };
            if recording.id != recording_mbid {
                continue;
            }

            let disc_subtitle = media
                .title
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned);

            return Some(TrackPosition {
                track_id: track.id.clone(),
                track_number: track.number.clone(),
                disc_number: media.position.unwrap_or(1),
                total_tracks: Some(media.track_count),
                total_discs: media.disc_count,
                disc_subtitle,
            });
        }
    }

    None
}

/// Resolves every medium position where `recording_mbid` appears in `release`.
///
/// A medium without tracks is skipped rather than aborting the scan, so one
/// incomplete medium cannot hide the recording on the others.
///
/// The result is a membership set, not an ordering: the `BTreeSet` gives
/// deterministic iteration for diagnostics and tests, but every consumer only
/// asks `contains`, so no code may read medium order out of it.
pub(super) fn resolve_recording_medium_positions(
    recording_mbid: &str,
    release: &Release,
) -> BTreeSet<u32> {
    let Some(medias) = release.media.as_ref() else {
        return BTreeSet::new();
    };

    let mut positions = BTreeSet::new();
    for media in medias {
        let Some(tracks) = media.tracks.as_ref() else {
            continue;
        };
        if tracks.iter().any(|track| {
            track.recording.as_ref().is_some_and(|recording| recording.id == recording_mbid)
        }) {
            positions.insert(media.position.unwrap_or(1));
        }
    }

    positions
}

/// Converts artist-credit list into stable display string.
pub(super) fn artist_credit_text(
    artist_credit: Option<&[musicbrainz_rs::entity::artist_credit::ArtistCredit]>,
) -> Option<String> {
    let artist_credit = artist_credit?;
    if artist_credit.is_empty() {
        return None;
    }

    let mut combined = String::new();
    for credit in artist_credit {
        combined.push_str(&credit.name);
        if let Some(join_phrase) = credit.joinphrase.as_deref() {
            combined.push_str(join_phrase);
        }
    }

    if combined.trim().is_empty() { None } else { Some(combined) }
}

/// Collects string values while preserving first-seen order and uniqueness.
pub(super) fn unique_values<'a>(values: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut ordered = Vec::new();

    for value in values {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            continue;
        }
        if seen.insert(trimmed.to_string()) {
            ordered.push(trimmed.to_string());
        }
    }

    ordered
}

/// Joins string values while preserving first-seen order and uniqueness.
pub(super) fn join_unique<'a>(values: impl IntoIterator<Item = &'a str>) -> String {
    unique_values(values).join("; ")
}

/// Flattens one arbitrary JSON tree into FFmetadata-safe key/value pairs.
pub(super) fn flatten_entity_json(prefix: &str, value: &Value, out: &mut BTreeMap<String, String>) {
    fn walk(prefix: &str, value: &Value, out: &mut BTreeMap<String, String>) {
        if out.len() >= MAX_FLATTENED_METADATA_ENTRIES {
            return;
        }

        match value {
            Value::Object(map) => {
                let mut entries = map.iter().collect::<Vec<_>>();
                entries.sort_by_key(|(key, _)| *key);
                for (key, nested) in entries {
                    let nested_prefix = format!("{prefix}_{key}");
                    walk(&nested_prefix, nested, out);
                }
            }
            Value::Array(items) => {
                if items.iter().all(is_scalar_json_value) {
                    let joined = items
                        .iter()
                        .filter_map(json_scalar_to_string)
                        .collect::<Vec<_>>()
                        .join("; ");
                    let key = sanitize_metadata_key(prefix);
                    if !joined.is_empty() {
                        out.insert(key, truncate_metadata_value(&joined));
                    }
                } else {
                    for (index, nested) in items.iter().enumerate() {
                        walk(&format!("{prefix}_{index}"), nested, out);
                    }
                }
            }
            _ => {
                if let Some(rendered) = json_scalar_to_string(value)
                    && !rendered.is_empty()
                {
                    out.insert(sanitize_metadata_key(prefix), truncate_metadata_value(&rendered));
                }
            }
        }
    }

    walk(prefix, value, out);
}

/// Returns true when one JSON value can be represented as scalar metadata text.
pub(super) fn is_scalar_json_value(value: &Value) -> bool {
    matches!(value, Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_))
}

/// Converts one scalar JSON value into metadata text.
pub(super) fn json_scalar_to_string(value: &Value) -> Option<String> {
    match value {
        Value::Bool(flag) => Some(flag.to_string()),
        Value::Number(number) => Some(number.to_string()),
        Value::String(text) => normalize_optional_text(Some(text)),
        _ => None,
    }
}

/// Truncates one metadata value to the byte-bounded maximum length.
///
/// The bound is on bytes, the same unit the length check uses: truncating on
/// characters alone would let a value of four-byte characters grow to four
/// times the limit. The cut lands on a character boundary, so the result stays
/// valid UTF-8 and never exceeds [`MAX_FLATTENED_VALUE_LEN`] bytes.
pub(super) fn truncate_metadata_value(value: &str) -> String {
    if value.len() <= MAX_FLATTENED_VALUE_LEN {
        return value.to_string();
    }
    let mut end = MAX_FLATTENED_VALUE_LEN;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_string()
}

pub(super) use crate::builtins::media_tag_edit::ffmetadata::{
    merge_maps as merge_ffmetadata_maps, sanitize_metadata_key,
    write_document as write_ffmetadata_document,
};

/// Writes the typed, list-preserving tag payload consumed by media-tag-edit.
///
/// The payload preserves repeated metadata keys as list values, which is the
/// contract the editor needs for container-correct multi-value tags.
pub(super) fn write_tag_payload_document(
    output_path: &Path,
    metadata_map: &[(String, String)],
) -> anyhow::Result<()> {
    let payload =
        crate::builtins::media_tag_edit::payload::TagPayload::from_pairs(metadata_map.to_vec());
    if let Some(parent) = output_path.parent() {
        fs::create_dir_all(parent).with_context(|| {
            format!("creating tag-payload output directory '{}'", parent.display())
        })?;
    }
    let bytes = serde_json::to_vec_pretty(&payload).context("serializing tag-payload document")?;
    mediapm_utils::fs::write_bytes_if_changed(output_path, &bytes)
        .with_context(|| format!("writing tag-payload file '{}'", output_path.display()))?;
    Ok(())
}

/// Rejects a merged ffmetadata map that exceeds the configured entry cap.
///
/// The cap is enforced after merge so preserved existing tags plus generated
/// tags cannot produce an unbounded final document.
pub(super) fn ensure_ffmetadata_entry_count_within_limit(
    entries: &[(String, String)],
) -> anyhow::Result<()> {
    if entries.len() > MAX_FLATTENED_METADATA_ENTRIES {
        anyhow::bail!(
            "merged ffmetadata map contains {} entries, exceeding the {MAX_FLATTENED_METADATA_ENTRIES}-entry limit",
            entries.len()
        );
    }
    Ok(())
}

/// Returns normalized, non-empty optional string value.
pub(super) fn normalize_optional_text(value: Option<&str>) -> Option<String> {
    value.map(str::trim).filter(|value| !value.is_empty()).map(ToString::to_string)
}

/// Resolves ffmpeg executable path for internal tagger operations.
///
/// Managed sync injects a host-specific relative executable path through
/// `MEDIA_TAGGER_FFMPEG_BIN_ENV` so the internal ffmpeg calls can run without relying
/// on ambient PATH state.
pub(super) fn resolve_ffmpeg_executable() -> String {
    resolve_ffmpeg_executable_from_configured_path(
        std::env::var(MEDIA_TAGGER_FFMPEG_BIN_ENV).ok().as_deref(),
    )
}

/// Resolves one ffmpeg executable path from an optional configured override.
///
/// Managed runtime paths are expected to already target the conductor
/// `payload/` layout. The configured value is preserved as-is for diagnostics;
/// no alternate layout rewrite is attempted.
#[must_use]
pub(super) fn resolve_ffmpeg_executable_from_configured_path(
    configured_path: Option<&str>,
) -> String {
    let configured = normalize_optional_text(configured_path)
        .map(|value| value.trim_matches('"').trim_matches('\'').to_string());

    let Some(configured) = configured else {
        return FFMPEG_EXECUTABLE.to_string();
    };

    if Path::new(&configured).is_file() {
        return configured;
    }

    configured
}

#[cfg(test)]
mod tests {
    use super::{merge_ffmetadata_maps, sanitize_metadata_key, write_ffmetadata_document};
    use crate::builtins::media_tag_edit::ffmetadata;

    /// An internal metadata key stays lowercase and becomes a valid name.
    ///
    /// The casing is deliberately not the wire format: these keys are looked up
    /// inside the pipeline, so they keep one stable spelling. The rest of the rule
    /// keeps the name valid — punctuation becomes underscores, runs collapse, and
    /// a leading digit takes a prefix.
    #[test]
    fn an_internal_metadata_key_is_sanitized() {
        assert_eq!(sanitize_metadata_key("artist"), "artist");
        assert_eq!(sanitize_metadata_key("MusicBrainz Recording Id"), "musicbrainz_recording_id");
        assert_eq!(sanitize_metadata_key("replaygain-track_gain"), "replaygain_track_gain");
        assert_eq!(sanitize_metadata_key("..."), "metadata");
        assert_eq!(sanitize_metadata_key("7digital"), "meta_7digital");
    }

    /// The document is written under the tag names the specification assigns.
    ///
    /// This is the boundary the format lives at: the map is keyed by internal
    /// lowercase names, and a document written with those would apply private tags
    /// that no player looks up, so the capitals are asserted on the bytes rather
    /// than on the map. The title is the exception the assertion pins separately,
    /// because ffmpeg reads that key as the Title element rather than as a tag.
    #[test]
    fn a_written_document_carries_matroska_tag_names() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = dir.path().join("output.ffmetadata");
        let map = vec![
            ("title".to_string(), "A Title".to_string()),
            ("musicbrainz_recordingid".to_string(), "an-mbid".to_string()),
            ("replaygain-track_gain".to_string(), "-3.5 dB".to_string()),
        ];

        write_ffmetadata_document(&path, &map).expect("write the document");

        let written = std::fs::read_to_string(&path).expect("read the document");
        assert!(
            written.contains("MUSICBRAINZ_RECORDINGID=an-mbid"),
            "a MusicBrainz key must be written in capitals: {written}",
        );
        assert!(
            written.contains("REPLAYGAIN_TRACK_GAIN=-3.5 dB"),
            "a ReplayGain key must be written in capitals: {written}",
        );
        assert!(
            written.contains("title=A Title"),
            "the title must stay the key ffmpeg reads as the Title element: {written}",
        );
        assert!(
            !written.contains("TITLE="),
            "a TITLE tag would leave the container's Title element empty: {written}",
        );
    }

    /// Generated lowercase genres replace parsed uppercase genres without losing repeats.
    #[test]
    fn generated_genres_replace_parsed_genres_without_losing_repeats() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let merged_path = dir.path().join("merged.ffmetadata");
        let existing = ffmetadata::parse(";FFMETADATA1\nARTIST=Example Artist\nGENRE=old\n")
            .expect("parse ffmetadata");
        assert!(
            existing.iter().any(|(key, value)| key == "GENRE" && value == "old"),
            "the existing genre must be parsed as an uppercase ffmetadata key",
        );
        let generated = vec![
            ("genre".to_string(), "Rock".to_string()),
            ("genre".to_string(), "Jazz".to_string()),
        ];

        let merged = merge_ffmetadata_maps(existing, generated);
        write_ffmetadata_document(&merged_path, &merged).expect("write merged document");

        let written = std::fs::read_to_string(&merged_path).expect("read merged document");
        assert!(written.contains("ARTIST=Example Artist"), "unrelated tags are preserved");
        assert!(
            !written.lines().any(|line| line == "GENRE=old"),
            "the old genre must be overwritten: {written}",
        );
        let genre_lines =
            written.lines().filter(|line| line.starts_with("GENRE=")).collect::<Vec<_>>();
        assert_eq!(
            genre_lines,
            vec!["GENRE=Rock", "GENRE=Jazz"],
            "both generated genre values must survive: {written}",
        );
        let parsed = ffmetadata::parse(&written).expect("parse ffmetadata");
        assert_eq!(
            parsed
                .iter()
                .filter(|(key, _)| key == "GENRE")
                .map(|(_, value)| value.as_str())
                .collect::<Vec<_>>(),
            vec!["Rock", "Jazz"],
        );
    }

    #[test]
    fn flattened_entity_metadata_entries_are_capped_at_the_entry_limit() {
        use std::collections::BTreeMap;
        let limit = crate::builtins::media_tagger::MAX_FLATTENED_METADATA_ENTRIES;
        let mut map = serde_json::Map::new();
        for i in 0..limit * 2 {
            map.insert(format!("k{i:04}"), serde_json::Value::String("v".to_string()));
        }
        let mut out = BTreeMap::new();
        super::flatten_entity_json("prefix", &serde_json::Value::Object(map), &mut out);
        assert_eq!(
            out.len(),
            limit,
            "flatten_entity_json must cap flattened entity metadata at the defined ceiling",
        );
    }

    #[test]
    fn merged_ffmetadata_map_is_bounded_after_merge() {
        let limit = crate::builtins::media_tagger::MAX_FLATTENED_METADATA_ENTRIES;
        let existing = (0..limit - 4)
            .map(|index| (format!("existing_{index}"), "value".to_string()))
            .collect::<Vec<_>>();
        let generated = (0..10)
            .map(|index| (format!("generated_{index}"), "value".to_string()))
            .collect::<Vec<_>>();
        let merged = merge_ffmetadata_maps(existing, generated);
        let error = super::ensure_ffmetadata_entry_count_within_limit(&merged)
            .expect_err("preserved plus generated entries must exceed the ffmetadata entry limit");
        assert!(
            error.to_string().contains(&limit.to_string()),
            "entry-limit error must name the limit, got: {error:#}"
        );

        let at_limit = merge_ffmetadata_maps(
            (0..limit - 10)
                .map(|index| (format!("existing_{index}"), "value".to_string()))
                .collect::<Vec<_>>(),
            (0..10).map(|index| (format!("generated_{index}"), "value".to_string())).collect(),
        );
        assert_eq!(at_limit.len(), limit);
        super::ensure_ffmetadata_entry_count_within_limit(&at_limit)
            .expect("merged entries at the limit should pass the ffmetadata entry limit");
    }

    #[test]
    fn truncate_metadata_value_keeps_the_limit_and_truncates_beyond_it() {
        let limit = super::MAX_FLATTENED_VALUE_LEN;
        let at_limit = "v".repeat(limit);
        assert_eq!(
            super::truncate_metadata_value(&at_limit),
            at_limit,
            "a value exactly at the length limit is kept verbatim",
        );

        let over_limit = "v".repeat(limit + 1);
        let truncated = super::truncate_metadata_value(&over_limit);
        assert_eq!(
            truncated,
            "v".repeat(limit),
            "a value beyond the length limit is truncated to it",
        );
    }

    #[test]
    fn truncate_metadata_value_bounds_multibyte_values_by_bytes() {
        let limit = super::MAX_FLATTENED_VALUE_LEN;
        // Two bytes per character: a char-based bound would keep `limit`
        // characters and produce 2 * limit bytes.
        let multibyte = "é".repeat(limit);
        let truncated = super::truncate_metadata_value(&multibyte);
        assert_eq!(truncated.len(), limit, "the truncated value stays within the byte limit");
        assert_eq!(truncated.chars().count(), limit / 2, "whole characters only");

        // A character straddling the limit is dropped whole, never split.
        let straddling = format!("{}{}", "a".repeat(limit - 1), "é");
        assert_eq!(super::truncate_metadata_value(&straddling), "a".repeat(limit - 1));
    }

    /// A medium without a tracklist is skipped, so a track on a later medium is
    /// still found and keeps that medium's disc number.
    #[test]
    fn resolve_track_position_skips_a_traceless_medium() {
        let release: musicbrainz_rs::entity::release::Release =
            serde_json::from_value(serde_json::json!({
                "id": "release-id",
                "title": "Album",
                "media": [
                    { "id": "medium-1", "position": 1, "track-count": 0 },
                    {
                        "id": "medium-2",
                        "position": 2,
                        "track-count": 1,
                        "tracks": [{
                            "id": "track-id",
                            "number": "1",
                            "position": 1,
                            "title": "Song",
                            "recording": { "id": "rec-id", "title": "Song" }
                        }]
                    }
                ]
            }))
            .expect("release json");

        let position = super::resolve_track_position("rec-id", &release).expect("track found");
        assert_eq!(position.disc_number, 2, "the disc number is the medium's own position");
        assert_eq!(position.track_number, "1");
        assert_eq!(position.total_tracks, Some(1));
    }
}

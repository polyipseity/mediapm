//! Vorbis-comment read/write backend for FLAC, Ogg Vorbis, and Opus.

use std::path::Path;

use anyhow::{Context as _, anyhow, bail};
use lofty::config::{ParseOptions, WriteOptions};
use lofty::file::{AudioFile, FileType};
use lofty::flac::FlacFile;
use lofty::ogg::tag::VorbisComments;
use lofty::ogg::{OpusFile, VorbisFile};
use lofty::probe::Probe;

use super::payload::TagPayload;
use super::report::TagEditReport;

/// Writes a list-preserving tag payload to a Vorbis-comment container.
///
/// Deletion runs before payload application (delete-then-write): names selected
/// by `delete_tags` are removed first, then payload entries are written, so a
/// tag named in both the deletion and the payload keeps the payload value.
/// Names not selected by deletion and not present in the payload are left
/// untouched.
///
/// # Errors
///
/// Returns an error if the file cannot be read, is not a supported
/// Vorbis-comment container, or cannot be written back.
pub fn write(
    path: &Path,
    payload: &TagPayload,
    delete_tags: &super::DeleteTags,
) -> anyhow::Result<TagEditReport> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let file_type =
        probe.file_type().ok_or_else(|| anyhow!("unrecognised file type: {}", path.display()))?;
    let mut reader = probe.into_inner();
    let mut report = TagEditReport::default();

    match file_type {
        FileType::Flac => {
            let mut file = FlacFile::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read flac {}", path.display()))?;
            drop(reader);
            let tag = ensure_flac_vorbis_comments(&mut file);
            apply_deletions(tag, delete_tags);
            apply_payload(tag, payload, &mut report);
            file.save_to_path(path, WriteOptions::default())
                .with_context(|| format!("failed to write flac {}", path.display()))?;
        }
        FileType::Vorbis => {
            let mut file = VorbisFile::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read ogg vorbis {}", path.display()))?;
            drop(reader);
            let tag = file.vorbis_comments_mut();
            apply_deletions(tag, delete_tags);
            apply_payload(tag, payload, &mut report);
            file.save_to_path(path, WriteOptions::default())
                .with_context(|| format!("failed to write ogg vorbis {}", path.display()))?;
        }
        FileType::Opus => {
            let mut file = OpusFile::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read opus {}", path.display()))?;
            drop(reader);
            let tag = file.vorbis_comments_mut();
            apply_deletions(tag, delete_tags);
            apply_payload(tag, payload, &mut report);
            file.save_to_path(path, WriteOptions::default())
                .with_context(|| format!("failed to write opus {}", path.display()))?;
        }
        other => bail!("unsupported vorbis container: {other:?}"),
    }

    Ok(report)
}

/// Reads Vorbis comments from a supported container as a list-preserving payload.
///
/// # Errors
///
/// Returns an error if the file cannot be read or is not a supported
/// Vorbis-comment container.
pub fn read(path: &Path) -> anyhow::Result<TagPayload> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let file_type =
        probe.file_type().ok_or_else(|| anyhow!("unrecognised file type: {}", path.display()))?;
    let mut reader = probe.into_inner();

    let pairs = match file_type {
        FileType::Flac => {
            let file = FlacFile::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read flac {}", path.display()))?;
            vorbis_pairs(file.vorbis_comments())
        }
        FileType::Vorbis => {
            let file = VorbisFile::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read ogg vorbis {}", path.display()))?;
            vorbis_pairs(Some(file.vorbis_comments()))
        }
        FileType::Opus => {
            let file = OpusFile::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read opus {}", path.display()))?;
            vorbis_pairs(Some(file.vorbis_comments()))
        }
        other => bail!("unsupported vorbis container: {other:?}"),
    };

    Ok(TagPayload::from_pairs(pairs))
}

fn ensure_flac_vorbis_comments(file: &mut FlacFile) -> &mut VorbisComments {
    if file.vorbis_comments_mut().is_none() {
        file.set_vorbis_comments(VorbisComments::new());
    }
    file.vorbis_comments_mut().expect("vorbis comments were just inserted")
}

fn apply_deletions(tag: &mut VorbisComments, delete_tags: &super::DeleteTags) {
    if delete_tags.is_empty() {
        return;
    }
    if delete_tags.all {
        // Remove every comment. Collect keys first to avoid mutation during iteration.
        let keys: Vec<String> = tag.items().map(|(k, _)| k.to_string()).collect();
        let mut seen = std::collections::BTreeSet::new();
        for key in keys {
            let lower = key.to_ascii_lowercase();
            if seen.insert(lower) {
                tag.remove(&key).for_each(drop);
            }
        }
        return;
    }
    let keys: Vec<String> = tag
        .items()
        .filter_map(|(k, _)| {
            let key = k.to_string();
            delete_tags.matches(&key).then_some(key)
        })
        .collect();
    let mut seen = std::collections::BTreeSet::new();
    for key in keys {
        let lower = key.to_ascii_lowercase();
        if seen.insert(lower) {
            tag.remove(&key).for_each(drop);
        }
    }
}

fn apply_payload(tag: &mut VorbisComments, payload: &TagPayload, report: &mut TagEditReport) {
    let payload = super::TagNameRule::VorbisComment.canonicalize(payload);
    for entry in &payload.entries {
        // Replace existing values for this name, then insert every value as a
        // repeated Vorbis comment (xiph 5.2.2.1).
        tag.remove(&entry.name).for_each(drop);
        if entry.values.len() > 1 {
            report.repeated.push(entry.name.clone());
        }
        for value in &entry.values {
            tag.push(entry.name.clone(), value.clone());
            report.written += 1;
        }
    }
}

fn vorbis_pairs(tag: Option<&VorbisComments>) -> Vec<(String, String)> {
    let Some(tag) = tag else {
        return Vec::new();
    };
    tag.items().map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

#[cfg(test)]
mod tests {
    use super as vorbis;
    use crate::builtins::media_tag_edit::payload::TagPayload;
    use crate::builtins::media_tag_edit::testutil::write_silent_flac;

    #[test]
    fn flac_round_trips_three_artist_values() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.flac");
        write_silent_flac(&path);
        let payload = TagPayload::from_pairs(vec![
            ("ARTIST".into(), "Sonny Rollins".into()),
            ("ARTIST".into(), "Sonny Stitt".into()),
            ("ARTIST".into(), "Dizzy Gillespie".into()),
            ("ISRC".into(), "USX1".into()),
            ("ISRC".into(), "USX2".into()),
        ]);
        let report =
            vorbis::write(&path, &payload, &super::super::DeleteTags::default()).expect("write");
        assert_eq!(report.joined, Vec::<String>::new(), "FLAC holds lists, so nothing is joined");
        assert_eq!(
            report.repeated,
            vec!["ARTIST".to_string(), "ISRC".to_string()],
            "FLAC writes multi-value entries as repeated Vorbis comments"
        );
        assert!(report.dropped.is_empty(), "lossless FLAC write drops nothing");
        assert_eq!(report.written, 5, "three ARTIST and two ISRC values are written");
        let read_back = vorbis::read(&path).expect("read");
        assert_eq!(
            read_back.get("ARTIST"),
            Some(
                &[
                    "Sonny Rollins".to_string(),
                    "Sonny Stitt".to_string(),
                    "Dizzy Gillespie".to_string()
                ][..]
            )
        );
        assert_eq!(read_back.get("ISRC"), Some(&["USX1".to_string(), "USX2".to_string()][..]));
    }

    #[test]
    fn delete_tags_removes_upstream_tag_then_payload_wins() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.flac");
        write_silent_flac(&path);
        // Seed existing tags.
        let seed = TagPayload::from_pairs(vec![
            ("DATE".into(), "20091025".into()),
            ("ENCODER".into(), "Lavf".into()),
            ("ALBUM".into(), "Keep".into()),
        ]);
        vorbis::write(&path, &seed, &super::super::DeleteTags::default()).expect("seed");

        // Delete ENCODER and also delete DATE but then write DATE back (delete-then-write).
        let payload = TagPayload::from_pairs(vec![("DATE".into(), "2024".into())]);
        let deletion = super::super::DeleteTags::parse("encoder,date").expect("parse");
        vorbis::write(&path, &payload, &deletion).expect("write");

        let read_back = vorbis::read(&path).expect("read");
        assert_eq!(read_back.get("ENCODER"), None, "deleted tag removed");
        assert_eq!(
            read_back.get("DATE"),
            Some(&["2024".to_string()][..]),
            "delete runs before payload application, so payload value survives"
        );
        assert_eq!(
            read_back.get("ALBUM"),
            Some(&["Keep".to_string()][..]),
            "untouched tag preserved"
        );
    }

    #[test]
    fn delete_tags_all_removes_every_global_tag() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.flac");
        write_silent_flac(&path);
        let seed = TagPayload::from_pairs(vec![
            ("DATE".into(), "20091025".into()),
            ("ENCODER".into(), "Lavf".into()),
        ]);
        vorbis::write(&path, &seed, &super::super::DeleteTags::default()).expect("seed");

        let deletion = super::super::DeleteTags::parse("all").expect("parse");
        vorbis::write(&path, &TagPayload::default(), &deletion).expect("clear");

        let read_back = vorbis::read(&path).expect("read");
        assert!(read_back.entries.is_empty(), "all global tags removed: {:?}", read_back.entries);
    }
}

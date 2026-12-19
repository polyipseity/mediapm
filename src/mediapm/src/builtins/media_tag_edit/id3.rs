//! `ID3v2` read/write backend.

use std::borrow::Cow;
use std::path::Path;

use anyhow::{Context as _, anyhow, bail};
use lofty::TextEncoding;
use lofty::config::{ParseOptions, WriteOptions};
use lofty::file::{AudioFile, FileType};
use lofty::id3::v2::{Frame, FrameId, Id3v2Tag, TextInformationFrame};
use lofty::mpeg::MpegFile;
use lofty::probe::Probe;
use lofty::tag::TagExt;

use super::payload::TagPayload;
use super::report::TagEditReport;

/// Supported `ID3v2` write versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Id3Version {
    /// `ID3v2.3`.
    V23,
    /// `ID3v2.4`.
    V24,
}

/// Writes a list-preserving tag payload to an `ID3v2` container using `ID3v2.4`.
///
/// Deletion runs before payload application (delete-then-write): names selected
/// by `delete_tags` are removed first, then payload entries are written, so a
/// tag named in both the deletion and the payload keeps the payload value.
/// Names not selected by deletion and not present in the payload are left
/// untouched.
///
/// # Errors
///
/// Returns an error if the file cannot be read, is not a supported ID3
/// container, or cannot be written back.
pub fn write(
    path: &Path,
    payload: &TagPayload,
    delete_tags: &super::DeleteTags,
) -> anyhow::Result<TagEditReport> {
    write_versioned(path, payload, Id3Version::V24, delete_tags)
}

/// Writes a list-preserving tag payload to an `ID3v2` container using a specific
/// `ID3v2` version.
///
/// Deletion runs before payload application (delete-then-write). For `ID3v2.3`,
/// multiple values for one frame are joined with `"; "` and the frame name is
/// recorded in [`TagEditReport::joined`].
///
/// # Errors
///
/// Returns an error if the file cannot be read, is not a supported ID3
/// container, or cannot be written back.
pub fn write_versioned(
    path: &Path,
    payload: &TagPayload,
    version: Id3Version,
    delete_tags: &super::DeleteTags,
) -> anyhow::Result<TagEditReport> {
    let mut tag = read_or_create_id3v2(path)?;
    let mut report = TagEditReport::default();
    apply_deletions(&mut tag, delete_tags);
    apply_payload(&mut tag, payload, version, &mut report)?;
    let write_options = write_options_for_version(version);
    tag.save_to_path(path, write_options)
        .with_context(|| format!("failed to write id3 tag to {}", path.display()))?;
    Ok(report)
}

/// Reads `ID3v2` text frames from a supported container as a list-preserving payload.
///
/// # Errors
///
/// Returns an error if the file cannot be read or is not a supported ID3
/// container.
pub fn read(path: &Path) -> anyhow::Result<TagPayload> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let file_type =
        probe.file_type().ok_or_else(|| anyhow!("unrecognised file type: {}", path.display()))?;
    let mut reader = probe.into_inner();

    match file_type {
        FileType::Mpeg => {
            let file = MpegFile::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read mpeg {}", path.display()))?;
            drop(reader);
            let Some(tag) = file.id3v2() else {
                return Ok(TagPayload::default());
            };
            Ok(read_tag(tag))
        }
        other => bail!("unsupported id3 container: {other:?}"),
    }
}

fn read_or_create_id3v2(path: &Path) -> anyhow::Result<Id3v2Tag> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let file_type =
        probe.file_type().ok_or_else(|| anyhow!("unrecognised file type: {}", path.display()))?;
    let mut reader = probe.into_inner();

    match file_type {
        FileType::Mpeg => {
            let file = MpegFile::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read mpeg {}", path.display()))?;
            drop(reader);
            Ok(file.id3v2().cloned().unwrap_or_default())
        }
        other => bail!("unsupported id3 container: {other:?}"),
    }
}

fn apply_deletions(tag: &mut Id3v2Tag, delete_tags: &super::DeleteTags) {
    if delete_tags.is_empty() {
        return;
    }
    if delete_tags.all {
        let ids: Vec<FrameId<'static>> = tag
            .iter()
            .filter_map(|frame| {
                if matches!(frame, Frame::Text(_)) {
                    Some(FrameId::Valid(Cow::Owned(frame.id().as_str().to_string())))
                } else {
                    None
                }
            })
            .collect();
        let mut seen = std::collections::BTreeSet::new();
        for id in ids {
            let key = id.as_str().to_ascii_uppercase();
            if seen.insert(key) {
                tag.remove(&id).for_each(drop);
            }
        }
        return;
    }

    // Collect matching text frame ids (case-insensitive match on name).
    let ids: Vec<FrameId<'static>> = tag
        .iter()
        .filter_map(|frame| {
            let name = frame.id().as_str();
            if delete_tags.matches(name) {
                Some(FrameId::Valid(Cow::Owned(name.to_string())))
            } else {
                None
            }
        })
        .collect();
    let mut seen = std::collections::BTreeSet::new();
    for id in ids {
        let key = id.as_str().to_ascii_uppercase();
        if seen.insert(key) {
            tag.remove(&id).for_each(drop);
        }
    }
}

/// Returns true when `id` is a well-formed `ID3v2` frame id: four ASCII
/// uppercase alphanumeric bytes.
///
/// Lofty accepts any string as a frame id and writes it verbatim, so an id such
/// as `T:GA` would produce malformed frame bytes on disk. The writer validates
/// the shape itself instead of trusting the library.
fn is_valid_frame_id(id: &str) -> bool {
    id.len() == 4 && id.bytes().all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

fn apply_payload(
    tag: &mut Id3v2Tag,
    payload: &TagPayload,
    version: Id3Version,
    report: &mut TagEditReport,
) -> anyhow::Result<()> {
    let payload = super::TagNameRule::Id3FrameId.canonicalize(payload);
    for entry in &payload.entries {
        if !is_valid_frame_id(&entry.name) {
            bail!(
                "invalid ID3v2 frame id '{}': expected four uppercase ASCII alphanumeric characters",
                entry.name
            );
        }
        let id = FrameId::Valid(Cow::Owned(entry.name.clone()));
        tag.remove(&id).for_each(drop);

        if entry.values.is_empty() {
            continue;
        }

        let is_v23 = version == Id3Version::V23;
        if is_v23 && entry.values.len() > 1 {
            let joined = entry.values.join("; ");
            report.joined.push(entry.name.clone());
            let frame = TextInformationFrame::new(
                FrameId::Valid(Cow::Owned(entry.name.clone())),
                TextEncoding::UTF8,
                joined,
            );
            tag.insert(Frame::Text(frame));
            report.written += 1;
        } else {
            if entry.values.len() > 1 {
                report.repeated.push(entry.name.clone());
            }
            // ID3v2.4 text frames encode multiple values as NUL-separated strings. This relies on
            // lofty preserving embedded NUL bytes in `TextInformationFrame` value text and on the
            // matching split in `read_tag`; the round-trip test pins that behavior.
            let value = entry.values.join("\0");
            let frame = TextInformationFrame::new(
                FrameId::Valid(Cow::Owned(entry.name.clone())),
                TextEncoding::UTF8,
                value,
            );
            tag.insert(Frame::Text(frame));
            report.written += entry.values.len();
        }
    }
    Ok(())
}

fn write_options_for_version(version: Id3Version) -> WriteOptions {
    let mut options = WriteOptions::new();
    if version == Id3Version::V23 {
        options.use_id3v23(true);
    }
    options
}

fn read_tag(tag: &Id3v2Tag) -> TagPayload {
    let mut pairs = Vec::new();
    for frame in tag {
        if let Frame::Text(tif) = frame {
            let name = tif.id().as_str().to_string();
            for value in tif.value.split('\0') {
                pairs.push((name.clone(), value.to_string()));
            }
        }
    }
    TagPayload::from_pairs(pairs)
}

#[cfg(test)]
mod tests {
    use super as id3;
    use super::Id3Version;
    use crate::builtins::media_tag_edit::payload::TagPayload;
    use crate::builtins::media_tag_edit::testutil::write_silent_mp3;

    #[test]
    fn id3v24_keeps_multiple_values_in_one_frame() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mp3");
        write_silent_mp3(&path);
        let payload = TagPayload::from_pairs(vec![
            ("TPE1".into(), "Sonny Rollins".into()),
            ("TPE1".into(), "Sonny Stitt".into()),
        ]);
        let report =
            id3::write(&path, &payload, &super::super::DeleteTags::default()).expect("write");
        assert_eq!(report.joined, Vec::<String>::new(), "ID3v2.4 holds lists natively");
        assert_eq!(
            report.repeated,
            vec!["TPE1".to_string()],
            "ID3v2.4 writes multi-value entries as native null-separated lists"
        );
        assert!(report.dropped.is_empty(), "lossless ID3v2.4 write drops nothing");
        assert_eq!(report.written, 2, "both TPE1 values are written");
        assert_eq!(
            id3::read(&path).expect("read").get("TPE1"),
            Some(&["Sonny Rollins".to_string(), "Sonny Stitt".to_string()][..])
        );
    }

    /// A name that is not a well-formed frame id fails before anything is
    /// written: lofty would otherwise store it as malformed frame bytes.
    #[test]
    fn id3_rejects_a_name_that_is_not_a_frame_id() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("invalid.mp3");
        write_silent_mp3(&path);
        let payload = TagPayload::from_pairs(vec![("performer:guitar".into(), "X".into())]);
        let before = id3::read(&path).expect("read before");
        let error = id3::write(&path, &payload, &super::super::DeleteTags::default())
            .expect_err("an invalid frame id is rejected");
        let message = error.to_string();
        assert!(
            message.contains("invalid ID3v2 frame id") && message.contains("PERFORMER:GUITAR"),
            "the error names the id and the expected shape: {message}"
        );
        assert_eq!(id3::read(&path).expect("read after"), before, "a rejected id writes nothing");
    }

    #[test]
    fn id3v23_reports_the_join_it_performed() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t23.mp3");
        write_silent_mp3(&path);
        let payload = TagPayload::from_pairs(vec![
            ("TPE1".into(), "Sonny Rollins".into()),
            ("TPE1".into(), "Sonny Stitt".into()),
        ]);
        let report = id3::write_versioned(
            &path,
            &payload,
            Id3Version::V23,
            &super::super::DeleteTags::default(),
        )
        .expect("write");
        assert_eq!(report.joined, vec!["TPE1".to_string()]);
        assert_eq!(
            report.repeated,
            Vec::<String>::new(),
            "ID3v2.3 joins multi-value entries instead of repeating them"
        );
        assert!(report.dropped.is_empty(), "ID3v2.3 join drops nothing");
        assert_eq!(report.written, 1, "the joined frame is one written entry");
        assert_eq!(
            id3::read(&path).expect("read").get("TPE1"),
            Some(&["Sonny Rollins; Sonny Stitt".to_string()][..])
        );
    }
}

//! MP4/iTunes metadata read/write backend.

use std::borrow::Cow;
use std::path::Path;

use anyhow::{Context as _, anyhow, bail};
use lofty::config::{ParseOptions, WriteOptions};
use lofty::file::{AudioFile, FileType};
use lofty::mp4::{Atom, AtomData, AtomIdent, Ilst, Mp4File};
use lofty::probe::Probe;

use super::payload::TagPayload;
use super::report::TagEditReport;

/// Writes a list-preserving tag payload to an MP4 container.
///
/// Deletion runs before payload application (delete-then-write): names selected
/// by `delete_tags` are removed first, then payload entries are written, so a
/// tag named in both the deletion and the payload keeps the payload value.
/// Names not selected by deletion and not present in the payload are left
/// untouched. MP4 ilst atoms hold value lists natively, so no values are
/// joined.
///
/// # Errors
///
/// Returns an error if the file cannot be read, is not an MP4 container, or
/// cannot be written back.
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
        FileType::Mp4 => {
            let mut file = Mp4File::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read mp4 {}", path.display()))?;
            drop(reader);
            let ilst = ensure_ilst(&mut file);
            apply_deletions(ilst, delete_tags);
            apply_payload(ilst, payload, &mut report)?;
            file.save_to_path(path, WriteOptions::default())
                .with_context(|| format!("failed to write mp4 {}", path.display()))?;
        }
        other => bail!("unsupported mp4 container: {other:?}"),
    }

    Ok(report)
}

/// Reads MP4 ilst atoms from an MP4 container as a list-preserving payload.
///
/// # Errors
///
/// Returns an error if the file cannot be read or is not an MP4 container.
pub fn read(path: &Path) -> anyhow::Result<TagPayload> {
    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let file_type =
        probe.file_type().ok_or_else(|| anyhow!("unrecognised file type: {}", path.display()))?;
    let mut reader = probe.into_inner();

    match file_type {
        FileType::Mp4 => {
            let file = Mp4File::read_from(&mut reader, ParseOptions::default())
                .with_context(|| format!("failed to read mp4 {}", path.display()))?;
            drop(reader);
            Ok(read_ilst(file.ilst()))
        }
        other => bail!("unsupported mp4 container: {other:?}"),
    }
}

fn ensure_ilst(file: &mut Mp4File) -> &mut Ilst {
    if file.ilst_mut().is_none() {
        file.set_ilst(Ilst::new());
    }
    file.ilst_mut().expect("ilst was just inserted")
}

fn is_cover_art_ident(ident: &AtomIdent<'_>) -> bool {
    matches!(ident, AtomIdent::Fourcc(fourcc) if fourcc == b"covr")
}

fn apply_deletions(ilst: &mut Ilst, delete_tags: &super::DeleteTags) {
    if delete_tags.is_empty() {
        return;
    }
    if delete_tags.all {
        let idents: Vec<AtomIdent<'static>> = (&*ilst)
            .into_iter()
            .filter_map(|atom| {
                let ident = atom.ident();
                if is_cover_art_ident(ident) {
                    return None;
                }
                Some(atom_ident_owned(ident))
            })
            .collect();
        for ident in idents {
            ilst.remove(&ident).for_each(drop);
        }
        return;
    }

    let idents: Vec<AtomIdent<'static>> = (&*ilst)
        .into_iter()
        .filter_map(|atom| {
            let ident = atom.ident();
            let name = ident_name(ident);
            if delete_tags.matches(&name) { Some(atom_ident_owned(ident)) } else { None }
        })
        .collect();
    for ident in idents {
        ilst.remove(&ident).for_each(drop);
    }
}

fn atom_ident_owned(ident: &AtomIdent<'_>) -> AtomIdent<'static> {
    match ident {
        AtomIdent::Fourcc(fourcc) => AtomIdent::Fourcc(*fourcc),
        AtomIdent::Freeform { mean, name } => AtomIdent::Freeform {
            mean: Cow::Owned(mean.to_string()),
            name: Cow::Owned(name.to_string()),
        },
    }
}

fn apply_payload(
    ilst: &mut Ilst,
    payload: &TagPayload,
    report: &mut TagEditReport,
) -> anyhow::Result<()> {
    let payload = super::TagNameRule::Mp4Atom.canonicalize(payload);
    for entry in &payload.entries {
        let ident = atom_ident(&entry.name)?;
        if entry.values.is_empty() {
            // Match vorbis/id3: an empty value list removes the tag instead of erroring.
            ilst.remove(&ident).for_each(drop);
            continue;
        }
        if entry.values.len() > 1 {
            report.repeated.push(entry.name.clone());
        }
        let data: Vec<AtomData> =
            entry.values.iter().map(|value| AtomData::UTF8(value.clone())).collect();
        let atom = Atom::from_collection(ident, data)
            .ok_or_else(|| anyhow!("tag '{}' has no values", entry.name))?;
        ilst.replace_atom(atom);
        report.written += entry.values.len();
    }
    Ok(())
}

fn read_ilst(ilst: Option<&Ilst>) -> TagPayload {
    let Some(ilst) = ilst else {
        return TagPayload::default();
    };

    let mut pairs = Vec::new();
    for atom in ilst {
        let name = ident_name(atom.ident());
        for data in atom.data() {
            match data {
                AtomData::UTF8(value) | AtomData::UTF16(value) => {
                    pairs.push((name.clone(), value.clone()));
                }
                AtomData::Picture(_)
                | AtomData::SignedInteger(_)
                | AtomData::UnsignedInteger(_)
                | AtomData::Bool(_)
                | AtomData::Unknown { .. } => {}
            }
        }
    }
    TagPayload::from_pairs(pairs)
}

fn atom_ident(name: &str) -> anyhow::Result<AtomIdent<'static>> {
    if let Some(rest) = name.strip_prefix("----:") {
        let Some((mean, atom_name)) = rest.split_once(':') else {
            bail!("invalid freeform mp4 atom name: {name}");
        };
        return Ok(AtomIdent::Freeform {
            mean: Cow::Owned(mean.to_string()),
            name: Cow::Owned(atom_name.to_string()),
        });
    }

    let mut bytes = [0_u8; 4];
    let mut count = 0_usize;
    for ch in name.chars() {
        if count >= 4 {
            bail!("invalid mp4 atom name: {name}");
        }
        let codepoint = u32::from(ch);
        let byte = u8::try_from(codepoint).map_err(|_| anyhow!("invalid mp4 atom name: {name}"))?;
        bytes[count] = byte;
        count += 1;
    }
    if count != 4 {
        bail!("invalid mp4 atom name: {name}");
    }
    Ok(AtomIdent::Fourcc(bytes))
}

fn ident_name(ident: &AtomIdent<'_>) -> String {
    match ident {
        AtomIdent::Fourcc(fourcc) => fourcc.iter().map(|&byte| char::from(byte)).collect(),
        AtomIdent::Freeform { mean, name } => format!("----:{mean}:{name}"),
    }
}

#[cfg(test)]
mod tests {
    use super as mp4;
    use crate::builtins::media_tag_edit::payload::TagPayload;
    use crate::builtins::media_tag_edit::testutil::write_silent_m4a;

    #[test]
    fn m4a_round_trips_two_artist_values() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.m4a");
        write_silent_m4a(&path);
        let payload = TagPayload::from_pairs(vec![
            ("\u{a9}ART".into(), "Sonny Rollins".into()),
            ("\u{a9}ART".into(), "Sonny Stitt".into()),
            ("\u{a9}gen".into(), "Jazz".into()),
            ("\u{a9}gen".into(), "Bebop".into()),
        ]);
        let report =
            mp4::write(&path, &payload, &super::super::DeleteTags::default()).expect("write");
        assert_eq!(report.joined, Vec::<String>::new(), "MP4 holds lists natively");
        assert_eq!(
            report.repeated,
            vec!["\u{a9}ART".to_string(), "\u{a9}gen".to_string()],
            "MP4 writes multi-value entries as repeated ilst data atoms"
        );
        assert!(report.dropped.is_empty(), "lossless MP4 write drops nothing");
        assert_eq!(report.written, 4, "two \u{a9}ART and two \u{a9}gen values are written");
        let read_back = mp4::read(&path).expect("read");
        assert_eq!(
            read_back.get("\u{a9}ART"),
            Some(&["Sonny Rollins".to_string(), "Sonny Stitt".to_string()][..])
        );
        assert_eq!(
            read_back.get("\u{a9}gen"),
            Some(&["Jazz".to_string(), "Bebop".to_string()][..])
        );
    }

    #[test]
    fn m4a_empty_value_list_removes_the_atom_like_other_backends() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.m4a");
        write_silent_m4a(&path);
        let payload = TagPayload::from_pairs(vec![("\u{a9}nam".into(), "Title".into())]);
        mp4::write(&path, &payload, &super::super::DeleteTags::default()).expect("write title");
        assert_eq!(
            mp4::read(&path).expect("read").get("\u{a9}nam"),
            Some(&["Title".to_string()][..])
        );

        let remove = TagPayload {
            entries: vec![crate::builtins::media_tag_edit::payload::TagEntry {
                name: "\u{a9}nam".into(),
                values: vec![],
            }],
        };
        let report = mp4::write(&path, &remove, &super::super::DeleteTags::default())
            .expect("empty list removes");
        assert!(report.dropped.is_empty(), "removal is intentional, not a lossy drop");
        assert_eq!(mp4::read(&path).expect("read after remove").get("\u{a9}nam"), None);
    }
}

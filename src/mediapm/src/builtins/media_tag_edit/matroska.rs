//! Matroska (EBML) tag read/write backend.
//!
//! Matroska is not supported by lofty 0.25.5, so this module implements the
//! small EBML subset needed for Tags/SimpleTag and Attachments/AttachedFile.
//! The writer follows the in-place rewrite strategy from the media-tag-edit plan:
//! if an existing `Tags` element is large enough, overwrite it and Void-pad the
//! remainder; otherwise append a new `Tags` element at the segment end.
//!
//! The tag vocabulary's element IDs and leaf value codecs come from
//! `mkv-element`; see the "Tag element codec" section for what that crate owns
//! and what this module keeps in its own walk.

use std::io::Write as _;
use std::path::Path;

use anyhow::{Context as _, anyhow, bail};
use mkv_element::prelude::{
    Element as MkvElement, TagDefault, TagLanguage, TagName, TagString, TargetTypeValue,
};

use super::cover_art::CoverImage;
use super::payload::TagPayload;
use super::report::TagEditReport;

const EBML_ID: u32 = 0x1A45_DFA3;
const SEGMENT_ID: u32 = 0x1853_8067;
const SEEK_HEAD_ID: u32 = 0x114D_9B74;
const SEEK_ID: u32 = 0x4DBB;
const SEEK_ID_ID: u32 = 0x53AB;
const SEEK_POSITION_ID: u32 = 0x53AC;
const TAGS_ID: u32 = 0x1254_C367;
const ATTACHMENTS_ID: u32 = 0x1941_A469;
const ATTACHED_FILE_ID: u32 = 0x61A7;
const FILE_DESCRIPTION_ID: u32 = 0x467E;
const FILE_NAME_ID: u32 = 0x466E;
const FILE_MEDIA_TYPE_ID: u32 = 0x4660;
const FILE_DATA_ID: u32 = 0x465C;
const FILE_UID_ID: u32 = 0x46AE;
const TAG_ID: u32 = 0x7373;
const TARGETS_ID: u32 = 0x63C0;
const TARGET_TYPE_VALUE_ID: u32 = 0x68CA;
const SIMPLE_TAG_ID: u32 = 0x67C8;
const TAG_NAME_ID: u32 = 0x45A3;
const TAG_STRING_ID: u32 = 0x4487;
const TAG_LANGUAGE_ID: u32 = 0x447A;
const TAG_DEFAULT_ID: u32 = 0x4484;
const VOID_ID: u32 = 0xEC;
/// EBML CRC-32 element ID; `super::ebml_crc32` maintains the value it holds.
pub(super) const CRC32_ID: u32 = 0xBF;

/// Default tag target type for per-track metadata (Matroska `TargetTypeValue` 30).
///
/// The media-tag-edit payload does not carry tag levels, so we emit track-level
/// tags by default. This keeps emitted tags readable and matches per-track
/// tagging use.
const DEFAULT_TARGET_TYPE_VALUE: u64 = 30;

/// One parsed EBML element header, shared with the CRC-32 maintenance module.
///
/// `pub(crate)` rather than `pub(super)` because `super::ebml_crc32`'s
/// signatures take `&ElementHeader` and are `pub(crate)` themselves; the
/// `private_interfaces` lint rejects the narrower type there.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ElementHeader {
    offset: usize,
    pub(super) id: u32,
    id_len: usize,
    size: u64,
    size_len: usize,
    pub(super) data_start: usize,
    pub(super) data_end: usize,
    pub(super) unknown_size: bool,
}

impl ElementHeader {
    fn id_len_offset(&self) -> usize {
        self.offset
    }
}

#[derive(Debug, Clone)]
struct Element {
    id: u32,
    data: Vec<u8>,
}

impl Element {
    fn master(id: u32, children: &[Element]) -> Self {
        let mut data = Vec::new();
        for child in children {
            child.write_to(&mut data);
        }
        Self { id, data }
    }

    fn uint(id: u32, value: u64) -> Self {
        let mut bytes = value.to_be_bytes().to_vec();
        while bytes.len() > 1 && bytes[0] == 0 {
            bytes.remove(0);
        }
        Self { id, data: bytes }
    }

    fn string(id: u32, value: &str) -> Self {
        Self { id, data: value.as_bytes().to_vec() }
    }

    fn binary(id: u32, value: Vec<u8>) -> Self {
        Self { id, data: value }
    }

    fn write_to(&self, out: &mut Vec<u8>) {
        write_element_id(out, self.id);
        write_element_size(out, self.data.len() as u64);
        out.extend_from_slice(&self.data);
    }
}

#[derive(Debug, Clone)]
struct TagElement {
    targets: Vec<Element>,
    simple_tags: Vec<SimpleTagElement>,
    other_children: Vec<Element>,
}

#[derive(Debug, Clone)]
struct SimpleTagElement {
    name: String,
    value: String,
    language: Option<String>,
    default_flag: Option<u64>,
    other_children: Vec<Element>,
}

impl SimpleTagElement {
    fn to_element(&self) -> Element {
        let mut children = vec![Element::string(TAG_NAME_ID, &self.name)];
        if let Some(language) = &self.language
            && language != "und"
        {
            children.push(Element::string(TAG_LANGUAGE_ID, language));
        }
        if let Some(default_flag) = self.default_flag
            && default_flag != 1
        {
            children.push(Element::uint(TAG_DEFAULT_ID, default_flag));
        }
        children.push(Element::string(TAG_STRING_ID, &self.value));
        for child in &self.other_children {
            children.push(child.clone());
        }
        Element::master(SIMPLE_TAG_ID, &children)
    }
}

enum ParsedSimpleTag {
    Text(SimpleTagElement),
    Raw(Element),
}

impl TagElement {
    fn target_type_value(&self) -> anyhow::Result<u64> {
        for element in &self.targets {
            if element.id == TARGET_TYPE_VALUE_ID {
                return Ok(decode_leaf::<TargetTypeValue>(&element.data, "TargetTypeValue")?.0);
            }
        }
        Ok(50)
    }

    fn to_element(&self) -> Element {
        let mut children = Vec::new();
        children.push(Element::master(TARGETS_ID, &self.targets));
        for simple_tag in &self.simple_tags {
            children.push(simple_tag.to_element());
        }
        for child in &self.other_children {
            children.push(child.clone());
        }
        Element::master(TAG_ID, &children)
    }
}

/// Writes a list-preserving tag payload to a Matroska container.
///
/// Existing `SimpleTag` names present in `payload` are replaced only within the
/// track-level `Tag` element (`TargetTypeValue` 30); other `Tag` elements,
/// including same-named `SimpleTag`s at different target levels, and other
/// `SimpleTag`s in the target element are left untouched. One `SimpleTag` is
/// written per payload value.
///
/// # Errors
///
/// Returns an error if the file cannot be read, is not a Matroska EBML file,
/// or cannot be written back.
pub fn write(path: &Path, payload: &TagPayload) -> anyhow::Result<TagEditReport> {
    let mut file_bytes = std::fs::read(path)
        .with_context(|| format!("failed to read matroska file {}", path.display()))?;
    let segment = find_segment(&file_bytes)
        .with_context(|| format!("failed to locate EBML segment in {}", path.display()))?;

    let existing_tags = find_top_level_element(&file_bytes, &segment, TAGS_ID);
    let mut tags = if let Some(existing) = existing_tags.as_ref() {
        parse_tags_element(&file_bytes[existing.data_start..existing.data_end])
            .with_context(|| format!("failed to parse existing Tags in {}", path.display()))?
    } else {
        Vec::new()
    };

    let mut report = TagEditReport::default();
    apply_payload(&mut tags, payload, &mut report)?;
    let new_tags_bytes = build_tags_element(&tags);
    replace_or_append_segment_element(
        &mut file_bytes,
        &segment,
        TAGS_ID,
        existing_tags.as_ref(),
        &new_tags_bytes,
    )?;

    write_file_bytes(path, &file_bytes)?;
    Ok(report)
}

/// Reads Matroska Tags as a list-preserving payload.
///
/// Repeated `TagName` values are folded into one payload entry in emission order.
///
/// # Errors
///
/// Returns an error if the file cannot be read or is not a Matroska EBML file.
pub fn read(path: &Path) -> anyhow::Result<TagPayload> {
    let file_bytes = std::fs::read(path)
        .with_context(|| format!("failed to read matroska file {}", path.display()))?;
    let segment = find_segment(&file_bytes)
        .with_context(|| format!("failed to locate EBML segment in {}", path.display()))?;
    let Some(tags_element) = find_top_level_element(&file_bytes, &segment, TAGS_ID) else {
        return Ok(TagPayload::default());
    };
    let tags = parse_tags_element(&file_bytes[tags_element.data_start..tags_element.data_end])
        .with_context(|| format!("failed to parse Tags in {}", path.display()))?;
    let mut pairs = Vec::new();
    for tag in tags {
        for simple in tag.simple_tags {
            pairs.push((simple.name, simple.value));
        }
    }
    Ok(TagPayload::from_pairs(pairs))
}

/// Writes cover-art attachments to a Matroska container.
///
/// Managed cover `AttachedFile` entries (file names matching the cover naming
/// scheme produced by this writer: `cover.<ext>` or `cover-N.<ext>`) are
/// replaced by the provided images; other existing `AttachedFile` entries are
/// preserved.
///
/// # Errors
///
/// Returns an error if the file cannot be read, is not a Matroska EBML file,
/// or cannot be written back.
pub fn write_attachments(path: &Path, images: &[CoverImage]) -> anyhow::Result<()> {
    let mut file_bytes = std::fs::read(path)
        .with_context(|| format!("failed to read matroska file {}", path.display()))?;
    let segment = find_segment(&file_bytes)
        .with_context(|| format!("failed to locate EBML segment in {}", path.display()))?;
    let existing = find_top_level_element(&file_bytes, &segment, ATTACHMENTS_ID);
    let preserved = if let Some(existing) = existing.as_ref() {
        collect_preserved_attached_files(&file_bytes[existing.data_start..existing.data_end])
    } else {
        Vec::new()
    };
    let attachments_bytes = build_attachments_element(&preserved, images);
    replace_or_append_segment_element(
        &mut file_bytes,
        &segment,
        ATTACHMENTS_ID,
        existing.as_ref(),
        &attachments_bytes,
    )?;
    write_file_bytes(path, &file_bytes)?;
    Ok(())
}

/// Reads the front cover image bytes from a Matroska Attachments element.
///
/// Returns the first managed cover attachment named `cover.<ext>` (the front
/// cover slot written by [`write_attachments`]). Other managed cover names such
/// as `cover-N.<ext>` are ignored so a non-front managed cover is not mistaken
/// for the front.
///
/// # Errors
///
/// Returns an error if the file cannot be read or is not a Matroska EBML file.
pub fn read_front_attachment(path: &Path) -> anyhow::Result<Option<Vec<u8>>> {
    let file_bytes = std::fs::read(path)
        .with_context(|| format!("failed to read matroska file {}", path.display()))?;
    let segment = find_segment(&file_bytes)
        .with_context(|| format!("failed to locate EBML segment in {}", path.display()))?;
    let Some(attachments) = find_top_level_element(&file_bytes, &segment, ATTACHMENTS_ID) else {
        return Ok(None);
    };

    let mut cursor = attachments.data_start;
    while cursor < attachments.data_end {
        let Some(header) = read_element_header(&file_bytes, cursor, attachments.data_end) else {
            break;
        };
        if header.id == ATTACHED_FILE_ID {
            let attached = &file_bytes[header.data_start..header.data_end];
            let mut file_name: Option<String> = None;
            let mut file_data: Option<Vec<u8>> = None;
            let mut inner = 0usize;
            while inner < attached.len() {
                let Some(child) = read_element_header(attached, inner, attached.len()) else {
                    break;
                };
                let payload = &attached[child.data_start..child.data_end];
                match child.id {
                    FILE_NAME_ID => {
                        // A non-UTF-8 name cannot match the managed cover naming scheme.
                        file_name = std::str::from_utf8(payload).ok().map(str::to_owned);
                    }
                    FILE_DATA_ID => {
                        file_data = Some(payload.to_vec());
                    }
                    _ => {}
                }
                inner = child.data_end;
            }
            let is_front = file_name.as_deref().is_some_and(is_front_cover_file_name);
            if is_front && let Some(data) = file_data {
                return Ok(Some(data));
            }
        }
        cursor = header.data_end;
    }

    Ok(None)
}

fn is_front_cover_file_name(file_name: &str) -> bool {
    // Matroska attachments have no picture-type field; the managed cover name is the only
    // stable signal available.
    let lower = file_name.to_ascii_lowercase();
    let Some(rest) = lower.strip_prefix("cover.") else {
        return false;
    };
    !rest.is_empty()
}

fn raw_simple_tag_name(data: &[u8]) -> Option<String> {
    let mut cursor = 0usize;
    while cursor < data.len() {
        let Some(header) = read_element_header(data, cursor, data.len()) else {
            break;
        };
        if header.id == TAG_NAME_ID {
            return std::str::from_utf8(&data[header.data_start..header.data_end])
                .ok()
                .map(str::to_owned);
        }
        cursor = header.data_end;
    }
    None
}

fn apply_payload(
    tags: &mut Vec<TagElement>,
    payload: &TagPayload,
    report: &mut TagEditReport,
) -> anyhow::Result<()> {
    let mut target_index = None;
    for (index, tag) in tags.iter().enumerate() {
        if tag.target_type_value()? == DEFAULT_TARGET_TYPE_VALUE {
            target_index = Some(index);
            break;
        }
    }
    let target_index = target_index.unwrap_or_else(|| {
        tags.push(TagElement {
            targets: vec![Element::uint(TARGET_TYPE_VALUE_ID, DEFAULT_TARGET_TYPE_VALUE)],
            simple_tags: Vec::new(),
            other_children: Vec::new(),
        });
        tags.len() - 1
    });

    let payload_names: std::collections::BTreeSet<&str> =
        payload.entries.iter().map(|entry| entry.name.as_str()).collect();
    tags[target_index].simple_tags.retain(|simple| !payload_names.contains(simple.name.as_str()));
    tags[target_index].other_children.retain(|child| {
        if child.id != SIMPLE_TAG_ID {
            return true;
        }
        let Some(name) = raw_simple_tag_name(&child.data) else {
            return true;
        };
        !payload_names.contains(name.as_str())
    });

    for entry in &payload.entries {
        if entry.values.len() > 1 {
            report.repeated.push(entry.name.clone());
        }
        for value in &entry.values {
            tags[target_index].simple_tags.push(SimpleTagElement {
                name: entry.name.clone(),
                value: value.clone(),
                language: None,
                default_flag: None,
                other_children: Vec::new(),
            });
        }
    }
    Ok(())
}

fn build_tags_element(tags: &[TagElement]) -> Vec<u8> {
    let mut children = Vec::new();
    for tag in tags {
        children.push(tag.to_element());
    }
    let element = Element::master(TAGS_ID, &children);
    let mut bytes = Vec::new();
    element.write_to(&mut bytes);
    bytes
}

fn build_attachments_element(preserved: &[Element], images: &[CoverImage]) -> Vec<u8> {
    let mut children = Vec::new();
    for element in preserved {
        children.push(element.clone());
    }
    for (index, image) in images.iter().enumerate() {
        let file_name = attachment_file_name(image, index);
        let uid = attachment_uid(image, index);
        let mut file_children = vec![
            Element::string(FILE_NAME_ID, &file_name),
            Element::string(FILE_MEDIA_TYPE_ID, &image.mime),
            Element::binary(FILE_DATA_ID, image.data.clone()),
            Element::uint(FILE_UID_ID, uid),
        ];
        if !image.description.is_empty() {
            file_children.push(Element::string(FILE_DESCRIPTION_ID, &image.description));
        }
        children.push(Element::master(ATTACHED_FILE_ID, &file_children));
    }
    let element = Element::master(ATTACHMENTS_ID, &children);
    let mut bytes = Vec::new();
    element.write_to(&mut bytes);
    bytes
}

fn collect_preserved_attached_files(data: &[u8]) -> Vec<Element> {
    let mut preserved = Vec::new();
    let mut cursor = 0usize;
    while cursor < data.len() {
        let Some(header) = read_element_header(data, cursor, data.len()) else {
            break;
        };
        if header.id == ATTACHED_FILE_ID {
            let attached = &data[header.data_start..header.data_end];
            let file_name = attached_file_name(attached);
            let is_managed = file_name.as_deref().is_some_and(is_managed_cover_file_name);
            if !is_managed {
                preserved.push(Element { id: ATTACHED_FILE_ID, data: attached.to_vec() });
            }
        }
        cursor = header.data_end;
    }
    preserved
}

fn attached_file_name(data: &[u8]) -> Option<String> {
    let mut cursor = 0usize;
    while cursor < data.len() {
        let Some(header) = read_element_header(data, cursor, data.len()) else {
            break;
        };
        if header.id == FILE_NAME_ID {
            let bytes = &data[header.data_start..header.data_end];
            // A non-UTF-8 name cannot match the managed cover naming scheme; treat it as
            // not-managed so preservation keeps the attachment instead of failing the write.
            return std::str::from_utf8(bytes).ok().map(str::to_owned);
        }
        cursor = header.data_end;
    }
    None
}

fn is_managed_cover_file_name(file_name: &str) -> bool {
    // Matroska attachments have no picture-type field; the managed cover name is the only
    // stable signal available. Match case-insensitively to catch common `Cover.jpg` names.
    let lower = file_name.to_ascii_lowercase();
    let Some(rest) = lower.strip_prefix("cover") else {
        return false;
    };
    if let Some(ext) = rest.strip_prefix('.') {
        return !ext.is_empty();
    }
    let Some(rest) = rest.strip_prefix('-') else {
        return false;
    };
    let Some((digits, ext)) = rest.split_once('.') else {
        return false;
    };
    !digits.is_empty() && digits.chars().all(|ch| ch.is_ascii_digit()) && !ext.is_empty()
}

fn attachment_file_name(image: &CoverImage, index: usize) -> String {
    let ext = match image.mime.as_str() {
        "image/png" => "png",
        "image/jpeg" | "image/jpg" => "jpg",
        "image/webp" => "webp",
        "image/gif" => "gif",
        "image/bmp" => "bmp",
        _ => "bin",
    };
    let base = match image.kind {
        super::cover_art::CoverKind::Front => "cover",
    };
    if index == 0 { format!("{base}.{ext}") } else { format!("{base}-{index}.{ext}") }
}

fn attachment_uid(image: &CoverImage, index: usize) -> u64 {
    // Deterministic UID derived from content so repeated writes are stable.
    let mut hasher = blake3::Hasher::new();
    hasher.update(image.mime.as_bytes());
    hasher.update(&[0]);
    hasher.update(image.description.as_bytes());
    hasher.update(&[0]);
    hasher.update(&image.data);
    hasher.update(&index.to_le_bytes());
    let bytes = hasher.finalize();
    let mut uid_bytes = [0_u8; 8];
    uid_bytes.copy_from_slice(&bytes.as_bytes()[..8]);
    let uid = u64::from_be_bytes(uid_bytes);
    if uid == 0 { 1 } else { uid }
}

fn replace_or_append_segment_element(
    file_bytes: &mut Vec<u8>,
    segment: &ElementHeader,
    element_id: u32,
    existing: Option<&ElementHeader>,
    new_element_bytes: &[u8],
) -> anyhow::Result<()> {
    if let Some(existing) = existing {
        let existing_total = existing.data_end.saturating_sub(existing.id_len_offset());
        if new_element_bytes.len() <= existing_total {
            overwrite_in_place(file_bytes, existing, new_element_bytes);
            return Ok(());
        }
        void_element(file_bytes, existing);
    }

    append_element_to_segment(file_bytes, segment, element_id, new_element_bytes)
}

fn overwrite_in_place(file_bytes: &mut [u8], existing: &ElementHeader, new_element_bytes: &[u8]) {
    let start = existing.id_len_offset();
    let end = existing.data_end;
    let total = end.saturating_sub(start);
    let remainder = total.saturating_sub(new_element_bytes.len());
    if remainder == 1 {
        // Cannot form a valid Void element in 1 byte. Expand the new element's
        // size VINT by one byte so the element fills the space exactly.
        if let Some(expanded) = expand_element_size_vint_by_one(new_element_bytes) {
            debug_assert_eq!(expanded.len(), total);
            file_bytes[start..end].copy_from_slice(&expanded);
            return;
        }
        // Fallback: write the element and pad the last byte as 0 inside an impossible case.
        // This should not happen for normal Matroska elements.
        file_bytes[start..start + new_element_bytes.len()].copy_from_slice(new_element_bytes);
        file_bytes[end - 1] = 0;
        return;
    }
    file_bytes[start..start + new_element_bytes.len()].copy_from_slice(new_element_bytes);
    if remainder > 0 {
        write_void_padding(&mut file_bytes[start + new_element_bytes.len()..end]);
    }
}

fn void_element(file_bytes: &mut [u8], existing: &ElementHeader) {
    let start = existing.id_len_offset();
    let end = existing.data_end;
    write_void_padding(&mut file_bytes[start..end]);
}

fn append_element_to_segment(
    file_bytes: &mut Vec<u8>,
    segment: &ElementHeader,
    element_id: u32,
    new_element_bytes: &[u8],
) -> anyhow::Result<()> {
    let segment_data_start = segment.data_start;
    let append_offset = if segment.unknown_size { file_bytes.len() } else { segment.data_end };

    // Ensure we append at the end of the segment (which may be end of file).
    if append_offset > file_bytes.len() {
        bail!("segment data end {} is beyond file length {}", append_offset, file_bytes.len());
    }

    // If appending before file end, we need to move trailing bytes? No - segment end should be EOF
    // or there should be nothing after. For known-size segments, appending means extending segment.
    let trailing: Vec<u8> = if append_offset < file_bytes.len() {
        file_bytes[append_offset..].to_vec()
    } else {
        Vec::new()
    };
    file_bytes.truncate(append_offset);
    let new_element_offset = file_bytes.len();
    file_bytes.extend_from_slice(new_element_bytes);
    file_bytes.extend_from_slice(&trailing);

    let new_element_pos_in_segment = new_element_offset.saturating_sub(segment_data_start);

    if !segment.unknown_size {
        let current_size = usize::try_from(segment.size)
            .map_err(|_| anyhow!("segment size is too large for this platform"))?;
        let new_segment_size = current_size
            .checked_add(new_element_bytes.len())
            .ok_or_else(|| anyhow!("segment size overflow"))?;
        patch_segment_size(file_bytes, segment, new_segment_size as u64)?;
    }

    // Update SeekHead if present.
    if let Some(seek_head) = find_top_level_element(file_bytes, segment, SEEK_HEAD_ID) {
        update_seek_head_position(
            file_bytes,
            &seek_head,
            element_id,
            new_element_pos_in_segment as u64,
        )?;
    }

    Ok(())
}

fn patch_segment_size(
    file_bytes: &mut [u8],
    segment: &ElementHeader,
    new_size: u64,
) -> anyhow::Result<()> {
    let size_offset = segment.id_len_offset() + segment.id_len;
    let width = segment.size_len;
    if !vint_value_fits(new_size, width) {
        bail!(
            "new segment size {new_size} does not fit in existing segment size VINT width {width}"
        );
    }
    write_vint_at(file_bytes, size_offset, width, new_size);
    Ok(())
}

fn update_seek_head_position(
    file_bytes: &mut [u8],
    seek_head: &ElementHeader,
    element_id: u32,
    new_position: u64,
) -> anyhow::Result<()> {
    let mut cursor = seek_head.data_start;
    while cursor < seek_head.data_end {
        let Some(child) = read_element_header(file_bytes, cursor, seek_head.data_end) else {
            break;
        };
        if child.id == SEEK_ID
            && let Some(pos_info) = find_seek_position_element(file_bytes, &child, element_id)?
        {
            if !uint_value_fits(new_position, pos_info.value_len) {
                // Try to rebuild SeekHead if the position grew beyond the existing width.
                return rebuild_seek_head_with_wider_position(
                    file_bytes,
                    seek_head,
                    element_id,
                    new_position,
                );
            }
            write_uint_at(file_bytes, pos_info.value_offset, pos_info.value_len, new_position);
            return Ok(());
        }
        cursor = child.data_end;
    }
    // No Seek entry for this element id - acceptable; SeekHead is advisory.
    Ok(())
}

struct SeekPositionInfo {
    value_offset: usize,
    value_len: usize,
}

fn find_seek_position_element(
    file_bytes: &[u8],
    seek_element: &ElementHeader,
    target_id: u32,
) -> anyhow::Result<Option<SeekPositionInfo>> {
    let mut cursor = seek_element.data_start;
    let mut found_id = false;
    let mut position_info = None;
    while cursor < seek_element.data_end {
        let Some(child) = read_element_header(file_bytes, cursor, seek_element.data_end) else {
            break;
        };
        if child.id == SEEK_ID_ID {
            let id_bytes = &file_bytes[child.data_start..child.data_end];
            if read_uint(id_bytes).with_context(|| "reading Matroska SeekID")?
                == u64::from(target_id)
            {
                found_id = true;
            }
        } else if child.id == SEEK_POSITION_ID {
            position_info = Some(SeekPositionInfo {
                value_offset: child.data_start,
                value_len: child.data_end.saturating_sub(child.data_start),
            });
        }
        cursor = child.data_end;
    }
    if found_id { Ok(position_info) } else { Ok(None) }
}

fn rebuild_seek_head_with_wider_position(
    file_bytes: &mut [u8],
    seek_head: &ElementHeader,
    element_id: u32,
    new_position: u64,
) -> anyhow::Result<()> {
    // Rebuild SeekHead, widening the target SeekPosition to 8 bytes if needed.
    let mut new_children: Vec<Element> = Vec::new();
    let mut cursor = seek_head.data_start;
    while cursor < seek_head.data_end {
        let Some(child) = read_element_header(file_bytes, cursor, seek_head.data_end) else {
            break;
        };
        if child.id == SEEK_ID {
            let mut seek_children: Vec<Element> = Vec::new();
            let mut is_target = false;
            let mut inner = child.data_start;
            while inner < child.data_end {
                let Some(grandchild) = read_element_header(file_bytes, inner, child.data_end)
                else {
                    break;
                };
                let data = file_bytes[grandchild.data_start..grandchild.data_end].to_vec();
                if grandchild.id == SEEK_ID_ID
                    && read_uint(&data).with_context(|| "reading Matroska SeekID")?
                        == u64::from(element_id)
                {
                    is_target = true;
                }
                if grandchild.id == SEEK_POSITION_ID && is_target {
                    // Widen to 8 bytes to be safe.
                    seek_children.push(Element::binary(
                        SEEK_POSITION_ID,
                        new_position.to_be_bytes().to_vec(),
                    ));
                } else {
                    seek_children.push(Element { id: grandchild.id, data });
                }
                inner = grandchild.data_end;
            }
            // If we saw the target ID but haven't written position yet (shouldn't happen), fix up.
            if is_target && !seek_children.iter().any(|e| e.id == SEEK_POSITION_ID) {
                seek_children
                    .push(Element::binary(SEEK_POSITION_ID, new_position.to_be_bytes().to_vec()));
            }
            new_children.push(Element::master(SEEK_ID, &seek_children));
        } else if child.id == VOID_ID || child.id == CRC32_ID {
            // Drop Void/CRC32; we may need the space and CRC32 would be invalidated.
        } else {
            let data = file_bytes[child.data_start..child.data_end].to_vec();
            new_children.push(Element { id: child.id, data });
        }
        cursor = child.data_end;
    }

    let new_seek_head = Element::master(SEEK_HEAD_ID, &new_children);
    let mut new_bytes = Vec::new();
    new_seek_head.write_to(&mut new_bytes);

    let old_total = seek_head.data_end.saturating_sub(seek_head.id_len_offset());
    if new_bytes.len() <= old_total {
        let start = seek_head.id_len_offset();
        let remainder = old_total.saturating_sub(new_bytes.len());
        if remainder == 1 {
            if let Some(expanded) = expand_element_size_vint_by_one(&new_bytes)
                && expanded.len() == old_total
            {
                file_bytes[start..start + old_total].copy_from_slice(&expanded);
                return Ok(());
            }
            file_bytes[start..start + new_bytes.len()].copy_from_slice(&new_bytes);
            file_bytes[start + old_total - 1] = 0;
            return Ok(());
        }
        file_bytes[start..start + new_bytes.len()].copy_from_slice(&new_bytes);
        if remainder > 0 {
            write_void_padding(&mut file_bytes[start + new_bytes.len()..start + old_total]);
        }
        Ok(())
    } else {
        bail!(
            "cannot update SeekHead: rebuilt SeekHead needs {} bytes but only {} available; \
             refusing to corrupt the file",
            new_bytes.len(),
            old_total
        )
    }
}

fn write_file_bytes(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(path)
        .with_context(|| format!("failed to open {} for writing", path.display()))?;
    file.write_all(bytes).with_context(|| format!("failed to write {}", path.display()))?;
    file.flush().with_context(|| format!("failed to flush {}", path.display()))?;
    Ok(())
}

fn find_segment(file_bytes: &[u8]) -> anyhow::Result<ElementHeader> {
    let mut cursor = 0usize;
    while cursor < file_bytes.len() {
        let Some(header) = read_element_header(file_bytes, cursor, file_bytes.len()) else {
            break;
        };
        if header.id == SEGMENT_ID {
            return Ok(header);
        }
        if header.id == EBML_ID {
            cursor = header.data_end;
            continue;
        }
        cursor = header.data_end;
    }
    bail!("Matroska Segment element not found")
}

fn find_top_level_element(
    file_bytes: &[u8],
    segment: &ElementHeader,
    element_id: u32,
) -> Option<ElementHeader> {
    let mut cursor = segment.data_start;
    let end = segment.data_end.min(file_bytes.len());
    while cursor < end {
        let Some(header) = read_element_header(file_bytes, cursor, end) else {
            break;
        };
        if header.id == element_id {
            return Some(header);
        }
        cursor = header.data_end;
        if header.unknown_size {
            break;
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Tag element codec
// ---------------------------------------------------------------------------
//
// `mkv-element` owns the leaf codecs of the Matroska tag vocabulary this module
// speaks: `TagName`, `TagString`, `TagLanguage`, `TagDefault`, and
// `TargetTypeValue` decode the element bodies, including the NUL padding each
// of them may carry and the specification defaults they fall back to.
// `tag_element_ids_match_mkv_element` binds every tag ID constant used here to
// the crate type that defines it.
//
// The master elements (`Tags`, `Tag`, `Targets`, `SimpleTag`) stay in this
// module's walk, because the crate's generated master codec cannot hold this
// module's contract: `mkv_element::Tag` requires a `Targets` child and so
// rejects the untargeted `Tag` elements real files carry, which this module
// reads as `TargetTypeValue` 50, and the generated codec drops child elements
// it does not know, while this module keeps them so a binary `SimpleTag`
// survives a rewrite.
//
// Invariant: payload names are replaced only at `TargetTypeValue` 30; every
// other level and SimpleTag is preserved verbatim.

fn parse_tags_element(data: &[u8]) -> anyhow::Result<Vec<TagElement>> {
    let mut tags = Vec::new();
    let mut cursor = 0usize;
    while cursor < data.len() {
        let Some(header) = read_element_header(data, cursor, data.len()) else {
            break;
        };
        if header.id == TAG_ID {
            tags.push(parse_tag_element(&data[header.data_start..header.data_end])?);
        }
        cursor = header.data_end;
    }
    Ok(tags)
}

fn parse_tag_element(data: &[u8]) -> anyhow::Result<TagElement> {
    let mut targets = Vec::new();
    let mut simple_tags = Vec::new();
    let mut other_children = Vec::new();
    let mut cursor = 0usize;
    while cursor < data.len() {
        let Some(header) = read_element_header(data, cursor, data.len()) else {
            break;
        };
        match header.id {
            TARGETS_ID => {
                let mut tcursor = header.data_start;
                while tcursor < header.data_end {
                    let Some(child) = read_element_header(data, tcursor, header.data_end) else {
                        break;
                    };
                    let child_data = data[child.data_start..child.data_end].to_vec();
                    targets.push(Element { id: child.id, data: child_data });
                    tcursor = child.data_end;
                }
            }
            SIMPLE_TAG_ID => match parse_simple_tag(&data[header.data_start..header.data_end])? {
                Some(ParsedSimpleTag::Text(simple)) => simple_tags.push(simple),
                Some(ParsedSimpleTag::Raw(raw)) => other_children.push(raw),
                None => {}
            },
            CRC32_ID | VOID_ID => {}
            other => {
                let child_data = data[header.data_start..header.data_end].to_vec();
                other_children.push(Element { id: other, data: child_data });
            }
        }
        cursor = header.data_end;
    }
    Ok(TagElement { targets, simple_tags, other_children })
}

fn parse_simple_tag(data: &[u8]) -> anyhow::Result<Option<ParsedSimpleTag>> {
    let mut name = None;
    let mut value = None;
    let mut language = None;
    let mut default_flag = None;
    let mut other_children = Vec::new();
    let mut cursor = 0usize;
    while cursor < data.len() {
        let Some(header) = read_element_header(data, cursor, data.len()) else {
            break;
        };
        let payload = &data[header.data_start..header.data_end];
        match header.id {
            TAG_NAME_ID => name = Some(read_text_leaf::<TagName>(payload, "TagName")?),
            TAG_STRING_ID => value = Some(read_text_leaf::<TagString>(payload, "TagString")?),
            TAG_LANGUAGE_ID => {
                language = Some(read_text_leaf::<TagLanguage>(payload, "TagLanguage")?);
            }
            TAG_DEFAULT_ID => {
                default_flag = Some(decode_leaf::<TagDefault>(payload, "TagDefault")?.0);
            }
            other => {
                other_children.push(Element { id: other, data: payload.to_vec() });
            }
        }
        cursor = header.data_end;
    }
    let Some(name) = name else {
        return Ok(Some(ParsedSimpleTag::Raw(Element { id: SIMPLE_TAG_ID, data: data.to_vec() })));
    };
    let Some(value) = value else {
        // TagBinary or missing string - preserve the original SimpleTag losslessly.
        return Ok(Some(ParsedSimpleTag::Raw(Element { id: SIMPLE_TAG_ID, data: data.to_vec() })));
    };
    Ok(Some(ParsedSimpleTag::Text(SimpleTagElement {
        name,
        value,
        language,
        default_flag,
        other_children,
    })))
}

/// Decodes one element body with the codec `mkv-element` provides for `T`.
///
/// The crate's leaf types own the value semantics the tag codec has to match: a
/// text element stops at the first NUL pad byte, and an integer element that
/// omits its value decodes as the specification's default.
fn decode_leaf<T>(payload: &[u8], what: &str) -> anyhow::Result<T>
where
    T: MkvElement,
{
    let mut body = payload;
    T::decode_body(&mut body).with_context(|| format!("reading Matroska {what}"))
}

/// Decodes a Matroska text element, rejecting invalid UTF-8.
///
/// `mkv-element` replaces invalid UTF-8 lossily. For a tag editor that would
/// silently rewrite a malformed value on the next write, so the bytes up to the
/// first NUL pad are validated before the crate decodes them.
fn read_text_leaf<T>(payload: &[u8], what: &str) -> anyhow::Result<String>
where
    T: MkvElement + std::ops::Deref<Target = str>,
{
    let end = payload.iter().position(|&byte| byte == 0).unwrap_or(payload.len());
    std::str::from_utf8(&payload[..end])
        .with_context(|| format!("Matroska {what} is not valid UTF-8"))?;
    Ok(decode_leaf::<T>(payload, what)?.to_string())
}

fn read_uint(bytes: &[u8]) -> anyhow::Result<u64> {
    if bytes.is_empty() {
        bail!("Matroska unsigned integer element is empty");
    }
    if bytes.len() > 8 {
        bail!("Matroska unsigned integer element is too large: {} bytes", bytes.len());
    }
    let mut value = 0u64;
    for &b in bytes {
        value = (value << 8) | u64::from(b);
    }
    Ok(value)
}

fn uint_value_fits(value: u64, width: usize) -> bool {
    if width == 0 || width > 8 {
        return false;
    }
    if width == 8 {
        return true;
    }
    value < (1u64 << (width * 8))
}

fn write_uint_at(file_bytes: &mut [u8], offset: usize, width: usize, value: u64) {
    for i in 0..width {
        let shift = (width - 1 - i) * 8;
        file_bytes[offset + i] = ((value >> shift) & 0xFF) as u8;
    }
}

pub(super) fn read_element_header(
    data: &[u8],
    offset: usize,
    limit: usize,
) -> Option<ElementHeader> {
    if offset >= limit || offset >= data.len() {
        return None;
    }
    let (id, id_len) = read_element_id(data, offset)?;
    let size_offset = offset + id_len;
    if size_offset >= limit || size_offset >= data.len() {
        return None;
    }
    let (size, size_len, unknown_size) = read_vint_size(data, size_offset)?;
    let data_start = size_offset + size_len;
    let data_end = if unknown_size {
        limit.min(data.len())
    } else {
        let end = data_start.saturating_add(usize::try_from(size).unwrap_or(usize::MAX));
        end.min(limit).min(data.len())
    };
    Some(ElementHeader { offset, id, id_len, size, size_len, data_start, data_end, unknown_size })
}

fn read_element_id(data: &[u8], offset: usize) -> Option<(u32, usize)> {
    let first = *data.get(offset)?;
    let len = if first & 0x80 != 0 {
        1
    } else if first & 0x40 != 0 {
        2
    } else if first & 0x20 != 0 {
        3
    } else if first & 0x10 != 0 {
        4
    } else {
        return None;
    };
    if offset + len > data.len() {
        return None;
    }
    let mut id = 0u32;
    for &b in &data[offset..offset + len] {
        id = (id << 8) | u32::from(b);
    }
    Some((id, len))
}

fn read_vint_size(data: &[u8], offset: usize) -> Option<(u64, usize, bool)> {
    let first = *data.get(offset)?;
    let (len, mask) = if first & 0x80 != 0 {
        (1, 0x7Fu8)
    } else if first & 0x40 != 0 {
        (2, 0x3Fu8)
    } else if first & 0x20 != 0 {
        (3, 0x1Fu8)
    } else if first & 0x10 != 0 {
        (4, 0x0Fu8)
    } else if first & 0x08 != 0 {
        (5, 0x07u8)
    } else if first & 0x04 != 0 {
        (6, 0x03u8)
    } else if first & 0x02 != 0 {
        (7, 0x01u8)
    } else if first & 0x01 != 0 {
        (8, 0x00u8)
    } else {
        return None;
    };
    if offset + len > data.len() {
        return None;
    }
    let mut value = u64::from(first & mask);
    for &b in &data[offset + 1..offset + len] {
        value = (value << 8) | u64::from(b);
    }
    let unknown = value == unknown_size_sentinel(len);
    Some((value, len, unknown))
}

fn unknown_size_sentinel(len: usize) -> u64 {
    (1u64 << (7 * len)) - 1
}

fn element_id_len(id: u32) -> usize {
    if id >= 0x1000_0000 {
        4
    } else if id >= 0x0020_0000 {
        3
    } else if id >= 0x4000 {
        2
    } else {
        1
    }
}

fn element_size_len(value: u64) -> usize {
    if value <= 126 {
        1
    } else if value <= 16_382 {
        2
    } else if value <= 2_097_150 {
        3
    } else if value <= 268_435_454 {
        4
    } else if value <= 34_359_738_366 {
        5
    } else if value <= 4_398_046_511_102 {
        6
    } else if value <= 562_949_953_421_310 {
        7
    } else {
        8
    }
}

fn write_element_id(out: &mut Vec<u8>, id: u32) {
    let len = element_id_len(id);
    for i in (0..len).rev() {
        out.push(((id >> (i * 8)) & 0xFF) as u8);
    }
}

fn write_element_size(out: &mut Vec<u8>, value: u64) {
    let len = element_size_len(value);
    let mut bytes = vec![0u8; len];
    let mut remaining = value;
    for i in (0..len).rev() {
        bytes[i] = (remaining & 0xFF) as u8;
        remaining >>= 8;
    }
    let marker = 1u8 << (8 - len);
    bytes[0] |= marker;
    out.extend_from_slice(&bytes);
}

fn vint_value_fits(value: u64, width: usize) -> bool {
    if width == 0 || width > 8 {
        return false;
    }
    value <= unknown_size_sentinel(width).saturating_sub(1)
}

fn write_vint_at(file_bytes: &mut [u8], offset: usize, width: usize, value: u64) {
    let mut bytes = vec![0u8; width];
    let mut remaining = value;
    for i in (0..width).rev() {
        bytes[i] = (remaining & 0xFF) as u8;
        remaining >>= 8;
    }
    let marker = 1u8 << (8 - width);
    bytes[0] |= marker;
    file_bytes[offset..offset + width].copy_from_slice(&bytes);
}

fn write_void_padding(buf: &mut [u8]) {
    let mut remaining = buf.len();
    let mut offset = 0usize;
    while remaining > 0 {
        if remaining == 1 {
            // Cannot encode a 1-byte Void element (minimum is 2 bytes: id + size).
            // This should be rare; fill with 0 as a last resort (not a valid element),
            // but callers should avoid this situation. Better: overwrite as part of a
            // larger Void on a previous iteration by adjusting.
            // In practice, we prevent this by ensuring callers give us >=2 or 0.
            buf[offset] = 0;
            return;
        }
        // Void element: id 0xEC (1 byte) + size VINT + payload.
        // Choose size length such that total fits.
        let (size_len, payload_len) = choose_void_size(remaining);
        let total = 1 + size_len + payload_len;
        debug_assert_eq!(total, remaining.min(total));
        buf[offset] = 0xEC;
        write_vint_at(buf, offset + 1, size_len, payload_len as u64);
        // payload is already zeroed? No - buf may have old data. Zero it.
        for b in &mut buf[offset + 1 + size_len..offset + 1 + size_len + payload_len] {
            *b = 0;
        }
        // If we didn't fill everything (shouldn't happen with our choice), loop.
        offset += 1 + size_len + payload_len;
        remaining = buf.len().saturating_sub(offset);
        if remaining == 0 {
            break;
        }
        // If remaining is 1, absorb it into the previous void by growing it.
        if remaining == 1 {
            // Backtrack: grow the previous void's payload by 1 if its size vint can hold it.
            // Simpler: just fill the last byte as 0 - but it's inside nothing. Instead,
            // make the previous void one byte larger in payload by rewriting its size.
            // Our previous void was written at (offset - prev_total). Easier to handle by
            // planning ahead. Let's handle by special-casing above.
            buf[offset] = 0;
            return;
        }
    }
}

fn choose_void_size(available: usize) -> (usize, usize) {
    // We need 1 (id) + size_len + payload_len == available.
    // Try size_len from 1 upward to 8; payload_len = available - 1 - size_len must be >=0
    // and payload_len must fit in size_len VINT.
    for size_len in 1..=8 {
        if available < 1 + size_len {
            continue;
        }
        let payload_len = available - 1 - size_len;
        if vint_value_fits(payload_len as u64, size_len) {
            // Also ensure we don't leave remainder of 1 on next iteration - but we consume all.
            return (size_len, payload_len);
        }
    }
    // Fallback: should not happen for reasonable sizes. Use 8-byte size len.
    let size_len = 8usize;
    let payload_len = available.saturating_sub(1 + size_len);
    (size_len, payload_len)
}

fn expand_element_size_vint_by_one(element_bytes: &[u8]) -> Option<Vec<u8>> {
    let (id, id_len) = read_element_id(element_bytes, 0)?;
    let (size, size_len, unknown) = read_vint_size(element_bytes, id_len)?;
    if unknown || size_len >= 8 {
        return None;
    }
    let new_size_len = size_len + 1;
    let data_start = id_len + size_len;
    if data_start > element_bytes.len() {
        return None;
    }
    let mut out = Vec::with_capacity(element_bytes.len() + 1);
    write_element_id(&mut out, id);
    write_vint_with_len(&mut out, size, new_size_len);
    out.extend_from_slice(&element_bytes[data_start..]);
    Some(out)
}

fn write_vint_with_len(out: &mut Vec<u8>, value: u64, len: usize) {
    let mut bytes = vec![0u8; len];
    let mut remaining = value;
    for i in (0..len).rev() {
        bytes[i] = (remaining & 0xFF) as u8;
        remaining >>= 8;
    }
    let marker = 1u8 << (8 - len);
    bytes[0] |= marker;
    out.extend_from_slice(&bytes);
}

#[cfg(test)]
mod tests {
    use super as matroska;
    use crate::builtins::media_tag_edit::payload::TagPayload;
    use crate::builtins::media_tag_edit::testutil::write_silent_mkv;

    /// Binds this module's tag element ID literals to the `mkv-element` types
    /// that define them, so the codec and the walk cannot drift apart.
    #[test]
    fn tag_element_ids_match_mkv_element() {
        use mkv_element::prelude::{
            Crc32, Element as MkvElement, SimpleTag, Tag, TagDefault, TagLanguage, TagName,
            TagString, Tags, TargetTypeValue, Targets, Void,
        };

        assert_eq!(u64::from(matroska::TAGS_ID), Tags::ID.as_encoded());
        assert_eq!(u64::from(matroska::TAG_ID), Tag::ID.as_encoded());
        assert_eq!(u64::from(matroska::TARGETS_ID), Targets::ID.as_encoded());
        assert_eq!(u64::from(matroska::SIMPLE_TAG_ID), SimpleTag::ID.as_encoded());
        assert_eq!(u64::from(matroska::TARGET_TYPE_VALUE_ID), TargetTypeValue::ID.as_encoded());
        assert_eq!(u64::from(matroska::TAG_NAME_ID), TagName::ID.as_encoded());
        assert_eq!(u64::from(matroska::TAG_STRING_ID), TagString::ID.as_encoded());
        assert_eq!(u64::from(matroska::TAG_LANGUAGE_ID), TagLanguage::ID.as_encoded());
        assert_eq!(u64::from(matroska::TAG_DEFAULT_ID), TagDefault::ID.as_encoded());
        assert_eq!(u64::from(matroska::CRC32_ID), Crc32::ID.as_encoded());
        assert_eq!(u64::from(matroska::VOID_ID), Void::ID.as_encoded());
    }

    #[test]
    fn mkv_round_trips_repeated_simple_tags() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);
        let payload = TagPayload::from_pairs(vec![
            ("ARTIST".into(), "Sonny Rollins".into()),
            ("ARTIST".into(), "Sonny Stitt".into()),
            ("ISRC".into(), "USX1".into()),
            ("ISRC".into(), "USX2".into()),
        ]);
        let report = matroska::write(&path, &payload).expect("write");
        assert_eq!(report.joined, Vec::<String>::new(), "Matroska uses one SimpleTag per value");
        assert_eq!(
            report.repeated,
            vec!["ARTIST".to_string(), "ISRC".to_string()],
            "Matroska writes multi-value entries as repeated SimpleTags"
        );
        assert!(report.dropped.is_empty(), "lossless Matroska write drops nothing");
        assert_eq!(
            matroska::read(&path).expect("read").get("ARTIST"),
            Some(&["Sonny Rollins".to_string(), "Sonny Stitt".to_string()][..])
        );
    }

    #[test]
    fn rewriting_tags_does_not_append_a_second_tag_set() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);
        let payload = TagPayload::from_pairs(vec![("ARTIST".into(), "A".into())]);
        matroska::write(&path, &payload).expect("first write");
        let first = std::fs::metadata(&path).expect("stat").len();
        matroska::write(&path, &payload).expect("second write");
        let second = std::fs::metadata(&path).expect("stat").len();
        assert_eq!(first, second, "an idempotent write must not grow the file");
        assert_eq!(
            matroska::read(&path).expect("read").get("ARTIST"),
            Some(&["A".to_string()][..])
        );
    }

    #[test]
    fn track_level_payload_write_preserves_same_named_album_level_simple_tag() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);

        let mut file_bytes = std::fs::read(&path).expect("read");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let tags = vec![
            matroska::TagElement {
                targets: vec![matroska::Element::uint(matroska::TARGET_TYPE_VALUE_ID, 50)],
                simple_tags: vec![matroska::SimpleTagElement {
                    name: "ARTIST".to_string(),
                    value: "Album Artist".to_string(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                }],
                other_children: Vec::new(),
            },
            matroska::TagElement {
                targets: vec![matroska::Element::uint(matroska::TARGET_TYPE_VALUE_ID, 30)],
                simple_tags: vec![matroska::SimpleTagElement {
                    name: "TITLE".to_string(),
                    value: "Track Title".to_string(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                }],
                other_children: Vec::new(),
            },
        ];
        let tags_bytes = matroska::build_tags_element(&tags);
        let existing_tags =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::TAGS_ID);
        matroska::replace_or_append_segment_element(
            &mut file_bytes,
            &segment,
            matroska::TAGS_ID,
            existing_tags.as_ref(),
            &tags_bytes,
        )
        .expect("seed tags");
        matroska::write_file_bytes(&path, &file_bytes).expect("write seeded");

        let payload = TagPayload::from_pairs(vec![("ARTIST".into(), "Track Artist".into())]);
        matroska::write(&path, &payload).expect("write payload");

        let file_bytes = std::fs::read(&path).expect("read back");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let tags_el = matroska::find_top_level_element(&file_bytes, &segment, matroska::TAGS_ID)
            .expect("tags");
        let parsed =
            matroska::parse_tags_element(&file_bytes[tags_el.data_start..tags_el.data_end])
                .expect("parse");

        let album = parsed
            .iter()
            .find(|tag| tag.target_type_value().expect("ttv") == 50)
            .expect("album tag");
        let album_artists: Vec<&str> = album
            .simple_tags
            .iter()
            .filter(|simple| simple.name == "ARTIST")
            .map(|simple| simple.value.as_str())
            .collect();
        assert_eq!(album_artists, vec!["Album Artist"]);

        let track = parsed
            .iter()
            .find(|tag| tag.target_type_value().expect("ttv") == 30)
            .expect("track tag");
        let track_artists: Vec<&str> = track
            .simple_tags
            .iter()
            .filter(|simple| simple.name == "ARTIST")
            .map(|simple| simple.value.as_str())
            .collect();
        assert_eq!(track_artists, vec!["Track Artist"]);
        let track_titles: Vec<&str> = track
            .simple_tags
            .iter()
            .filter(|simple| simple.name == "TITLE")
            .map(|simple| simple.value.as_str())
            .collect();
        assert_eq!(track_titles, vec!["Track Title"]);
    }

    #[test]
    fn rewriting_tags_preserves_non_text_and_unknown_simple_tag_children() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);

        let binary_simple_tag = matroska::Element::master(
            matroska::SIMPLE_TAG_ID,
            &[
                matroska::Element::string(matroska::TAG_NAME_ID, "COVER_DATA"),
                matroska::Element::binary(0x4485, vec![0x89, 0x50, 0x4E, 0x47]),
            ],
        );
        let text_with_unknown_child = matroska::SimpleTagElement {
            name: "ENCODER".to_string(),
            value: "Lavf".to_string(),
            language: None,
            default_flag: None,
            other_children: vec![matroska::Element::binary(0x4485, vec![0x01, 0x02])],
        };

        let mut file_bytes = std::fs::read(&path).expect("read");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let tags = vec![matroska::TagElement {
            targets: vec![matroska::Element::uint(matroska::TARGET_TYPE_VALUE_ID, 30)],
            simple_tags: vec![text_with_unknown_child],
            other_children: vec![binary_simple_tag],
        }];
        let tags_bytes = matroska::build_tags_element(&tags);
        let existing_tags =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::TAGS_ID);
        matroska::replace_or_append_segment_element(
            &mut file_bytes,
            &segment,
            matroska::TAGS_ID,
            existing_tags.as_ref(),
            &tags_bytes,
        )
        .expect("seed tags");
        matroska::write_file_bytes(&path, &file_bytes).expect("write seeded");

        let payload = TagPayload::from_pairs(vec![("ARTIST".into(), "Track Artist".into())]);
        matroska::write(&path, &payload).expect("write payload");

        let file_bytes = std::fs::read(&path).expect("read back");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let tags_el = matroska::find_top_level_element(&file_bytes, &segment, matroska::TAGS_ID)
            .expect("tags");
        let parsed =
            matroska::parse_tags_element(&file_bytes[tags_el.data_start..tags_el.data_end])
                .expect("parse");
        let track = parsed
            .iter()
            .find(|tag| tag.target_type_value().expect("ttv") == 30)
            .expect("track tag");

        let encoder = track
            .simple_tags
            .iter()
            .find(|simple| simple.name == "ENCODER")
            .expect("encoder simple tag preserved");
        assert_eq!(encoder.value, "Lavf");
        assert!(
            encoder
                .other_children
                .iter()
                .any(|child| child.id == 0x4485 && child.data == vec![0x01, 0x02]),
            "unknown child inside text SimpleTag must survive rewrite"
        );

        assert!(
            track.other_children.iter().any(|child| {
                if child.id != matroska::SIMPLE_TAG_ID {
                    return false;
                }
                let mut cursor = 0usize;
                let mut has_name = false;
                let mut has_binary = false;
                while cursor < child.data.len() {
                    let Some(header) =
                        matroska::read_element_header(&child.data, cursor, child.data.len())
                    else {
                        break;
                    };
                    let payload = &child.data[header.data_start..header.data_end];
                    if header.id == matroska::TAG_NAME_ID {
                        has_name = payload == b"COVER_DATA";
                    }
                    if header.id == 0x4485 {
                        has_binary = payload == [0x89, 0x50, 0x4E, 0x47];
                    }
                    cursor = header.data_end;
                }
                has_name && has_binary
            }),
            "binary/non-text SimpleTag must survive rewrite losslessly"
        );
    }

    #[test]
    fn write_attachments_preserves_non_cover_attached_files() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);

        let font = matroska::Element::master(
            matroska::ATTACHED_FILE_ID,
            &[
                matroska::Element::string(matroska::FILE_NAME_ID, "Noto.ttf"),
                matroska::Element::string(matroska::FILE_MEDIA_TYPE_ID, "font/ttf"),
                matroska::Element::binary(matroska::FILE_DATA_ID, vec![0x00, 0x01, 0x02, 0x03]),
                matroska::Element::uint(matroska::FILE_UID_ID, 42),
            ],
        );
        let old_cover = matroska::Element::master(
            matroska::ATTACHED_FILE_ID,
            &[
                matroska::Element::string(matroska::FILE_NAME_ID, "cover.jpg"),
                matroska::Element::string(matroska::FILE_MEDIA_TYPE_ID, "image/jpeg"),
                matroska::Element::binary(matroska::FILE_DATA_ID, vec![0xFF, 0xD8, 0x00]),
                matroska::Element::uint(matroska::FILE_UID_ID, 7),
            ],
        );

        let mut file_bytes = std::fs::read(&path).expect("read");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let attachments = matroska::Element::master(matroska::ATTACHMENTS_ID, &[font, old_cover]);
        let mut attachments_bytes = Vec::new();
        attachments.write_to(&mut attachments_bytes);
        let existing_attachments =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::ATTACHMENTS_ID);
        matroska::replace_or_append_segment_element(
            &mut file_bytes,
            &segment,
            matroska::ATTACHMENTS_ID,
            existing_attachments.as_ref(),
            &attachments_bytes,
        )
        .expect("seed attachments");
        matroska::write_file_bytes(&path, &file_bytes).expect("write seeded");

        let new_cover =
            crate::builtins::media_tag_edit::cover_art::CoverImage::front_png(vec![0x89, 0x50]);
        matroska::write_attachments(&path, &[new_cover]).expect("write attachments");

        let file_bytes = std::fs::read(&path).expect("read back");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let attachments_el =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::ATTACHMENTS_ID)
                .expect("attachments");
        let mut attached_files = Vec::new();
        let mut cursor = attachments_el.data_start;
        while cursor < attachments_el.data_end {
            let Some(header) =
                matroska::read_element_header(&file_bytes, cursor, attachments_el.data_end)
            else {
                break;
            };
            if header.id == matroska::ATTACHED_FILE_ID {
                let mut name = String::new();
                let mut data = Vec::new();
                let mut inner = header.data_start;
                while inner < header.data_end {
                    let Some(child) =
                        matroska::read_element_header(&file_bytes, inner, header.data_end)
                    else {
                        break;
                    };
                    let payload = &file_bytes[child.data_start..child.data_end];
                    if child.id == matroska::FILE_NAME_ID {
                        name = std::str::from_utf8(payload).expect("utf8 name").to_string();
                    }
                    if child.id == matroska::FILE_DATA_ID {
                        data = payload.to_vec();
                    }
                    inner = child.data_end;
                }
                attached_files.push((name, data));
            }
            cursor = header.data_end;
        }

        assert!(
            attached_files
                .iter()
                .any(|(name, data)| name == "Noto.ttf" && data == &vec![0x00, 0x01, 0x02, 0x03]),
            "non-cover attached file must survive cover write"
        );
        assert!(
            attached_files
                .iter()
                .any(|(name, data)| name == "cover.png" && data == &vec![0x89, 0x50]),
            "new managed cover must be written"
        );
        assert!(
            !attached_files.iter().any(|(name, _)| name == "cover.jpg"),
            "old managed cover must be replaced"
        );
    }

    #[test]
    fn read_front_attachment_accepts_case_insensitive_cover_name() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);

        let old_cover = matroska::Element::master(
            matroska::ATTACHED_FILE_ID,
            &[
                matroska::Element::string(matroska::FILE_NAME_ID, "Cover.PNG"),
                matroska::Element::string(matroska::FILE_MEDIA_TYPE_ID, "image/png"),
                matroska::Element::binary(matroska::FILE_DATA_ID, vec![0x89, 0x50]),
                matroska::Element::uint(matroska::FILE_UID_ID, 7),
            ],
        );

        let mut file_bytes = std::fs::read(&path).expect("read");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let attachments = matroska::Element::master(matroska::ATTACHMENTS_ID, &[old_cover]);
        let mut attachments_bytes = Vec::new();
        attachments.write_to(&mut attachments_bytes);
        let existing_attachments =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::ATTACHMENTS_ID);
        matroska::replace_or_append_segment_element(
            &mut file_bytes,
            &segment,
            matroska::ATTACHMENTS_ID,
            existing_attachments.as_ref(),
            &attachments_bytes,
        )
        .expect("seed attachments");
        matroska::write_file_bytes(&path, &file_bytes).expect("write seeded");

        assert_eq!(matroska::read_front_attachment(&path).expect("read"), Some(vec![0x89, 0x50]));
    }

    #[test]
    fn write_attachments_replaces_case_insensitive_managed_cover_name() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);

        let old_cover = matroska::Element::master(
            matroska::ATTACHED_FILE_ID,
            &[
                matroska::Element::string(matroska::FILE_NAME_ID, "Cover.JPG"),
                matroska::Element::string(matroska::FILE_MEDIA_TYPE_ID, "image/jpeg"),
                matroska::Element::binary(matroska::FILE_DATA_ID, vec![0xFF, 0xD8, 0x00]),
                matroska::Element::uint(matroska::FILE_UID_ID, 7),
            ],
        );

        let mut file_bytes = std::fs::read(&path).expect("read");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let attachments = matroska::Element::master(matroska::ATTACHMENTS_ID, &[old_cover]);
        let mut attachments_bytes = Vec::new();
        attachments.write_to(&mut attachments_bytes);
        let existing_attachments =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::ATTACHMENTS_ID);
        matroska::replace_or_append_segment_element(
            &mut file_bytes,
            &segment,
            matroska::ATTACHMENTS_ID,
            existing_attachments.as_ref(),
            &attachments_bytes,
        )
        .expect("seed attachments");
        matroska::write_file_bytes(&path, &file_bytes).expect("write seeded");

        let new_cover =
            crate::builtins::media_tag_edit::cover_art::CoverImage::front_png(vec![0x89, 0x50]);
        matroska::write_attachments(&path, &[new_cover]).expect("write attachments");

        let file_bytes = std::fs::read(&path).expect("read back");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let attachments_el =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::ATTACHMENTS_ID)
                .expect("attachments");
        let mut names = Vec::new();
        let mut cursor = attachments_el.data_start;
        while cursor < attachments_el.data_end {
            let Some(header) =
                matroska::read_element_header(&file_bytes, cursor, attachments_el.data_end)
            else {
                break;
            };
            if header.id == matroska::ATTACHED_FILE_ID {
                let mut inner = header.data_start;
                while inner < header.data_end {
                    let Some(child) =
                        matroska::read_element_header(&file_bytes, inner, header.data_end)
                    else {
                        break;
                    };
                    let payload = &file_bytes[child.data_start..child.data_end];
                    if child.id == matroska::FILE_NAME_ID {
                        names.push(std::str::from_utf8(payload).expect("utf8 name").to_string());
                    }
                    inner = child.data_end;
                }
            }
            cursor = header.data_end;
        }
        assert!(
            !names.iter().any(|name| name == "Cover.JPG"),
            "case-insensitive managed cover name must be replaced"
        );
        assert!(names.iter().any(|name| name == "cover.png"), "new cover must be present");
    }

    #[test]
    fn writing_text_tag_replaces_raw_non_text_simple_tag_with_same_name() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);

        let binary_artist = matroska::Element::master(
            matroska::SIMPLE_TAG_ID,
            &[
                matroska::Element::string(matroska::TAG_NAME_ID, "ARTIST"),
                matroska::Element::binary(0x4485, vec![0x00, 0x01]), // TagBinary, no TagString
            ],
        );

        let mut file_bytes = std::fs::read(&path).expect("read");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let tags = vec![matroska::TagElement {
            targets: vec![matroska::Element::uint(matroska::TARGET_TYPE_VALUE_ID, 30)],
            simple_tags: Vec::new(),
            other_children: vec![binary_artist],
        }];
        let tags_bytes = matroska::build_tags_element(&tags);
        let existing_tags =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::TAGS_ID);
        matroska::replace_or_append_segment_element(
            &mut file_bytes,
            &segment,
            matroska::TAGS_ID,
            existing_tags.as_ref(),
            &tags_bytes,
        )
        .expect("seed tags");
        matroska::write_file_bytes(&path, &file_bytes).expect("write seeded");

        let payload = TagPayload::from_pairs(vec![("ARTIST".into(), "Track Artist".into())]);
        matroska::write(&path, &payload).expect("write payload");

        let file_bytes = std::fs::read(&path).expect("read back");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let tags_el = matroska::find_top_level_element(&file_bytes, &segment, matroska::TAGS_ID)
            .expect("tags");
        let parsed =
            matroska::parse_tags_element(&file_bytes[tags_el.data_start..tags_el.data_end])
                .expect("parse");
        let track = parsed
            .iter()
            .find(|tag| tag.target_type_value().expect("ttv") == 30)
            .expect("track tag");

        let artist_values: Vec<&str> = track
            .simple_tags
            .iter()
            .filter(|simple| simple.name == "ARTIST")
            .map(|simple| simple.value.as_str())
            .collect();
        assert_eq!(artist_values, vec!["Track Artist"]);

        let raw_artist_count = track
            .other_children
            .iter()
            .filter(|child| {
                child.id == matroska::SIMPLE_TAG_ID
                    && matroska::raw_simple_tag_name(&child.data).as_deref() == Some("ARTIST")
            })
            .count();
        assert_eq!(
            raw_artist_count, 0,
            "stale raw non-text ARTIST tag must be removed when writing text values"
        );
    }

    #[test]
    fn write_attachments_preserves_attachment_with_non_utf8_file_name() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("t.mkv");
        write_silent_mkv(&path);

        let non_utf8_name = vec![0x66, 0x6F, 0xFF, 0x6F]; // "fo\xFFo"
        let weird = matroska::Element::master(
            matroska::ATTACHED_FILE_ID,
            &[
                matroska::Element::binary(matroska::FILE_NAME_ID, non_utf8_name.clone()),
                matroska::Element::string(matroska::FILE_MEDIA_TYPE_ID, "application/octet-stream"),
                matroska::Element::binary(matroska::FILE_DATA_ID, vec![0xDE, 0xAD]),
                matroska::Element::uint(matroska::FILE_UID_ID, 99),
            ],
        );

        let mut file_bytes = std::fs::read(&path).expect("read");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let attachments = matroska::Element::master(matroska::ATTACHMENTS_ID, &[weird]);
        let mut attachments_bytes = Vec::new();
        attachments.write_to(&mut attachments_bytes);
        let existing_attachments =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::ATTACHMENTS_ID);
        matroska::replace_or_append_segment_element(
            &mut file_bytes,
            &segment,
            matroska::ATTACHMENTS_ID,
            existing_attachments.as_ref(),
            &attachments_bytes,
        )
        .expect("seed attachments");
        matroska::write_file_bytes(&path, &file_bytes).expect("write seeded");

        let new_cover =
            crate::builtins::media_tag_edit::cover_art::CoverImage::front_png(vec![0x89, 0x50]);
        matroska::write_attachments(&path, &[new_cover]).expect("write attachments");

        let file_bytes = std::fs::read(&path).expect("read back");
        let segment = matroska::find_segment(&file_bytes).expect("segment");
        let attachments_el =
            matroska::find_top_level_element(&file_bytes, &segment, matroska::ATTACHMENTS_ID)
                .expect("attachments");

        let mut saw_non_utf8 = false;
        let mut cursor = attachments_el.data_start;
        while cursor < attachments_el.data_end {
            let Some(header) =
                matroska::read_element_header(&file_bytes, cursor, attachments_el.data_end)
            else {
                break;
            };
            if header.id == matroska::ATTACHED_FILE_ID {
                let mut name_bytes: Option<Vec<u8>> = None;
                let mut data = Vec::new();
                let mut inner = header.data_start;
                while inner < header.data_end {
                    let Some(child) =
                        matroska::read_element_header(&file_bytes, inner, header.data_end)
                    else {
                        break;
                    };
                    let payload = &file_bytes[child.data_start..child.data_end];
                    if child.id == matroska::FILE_NAME_ID {
                        name_bytes = Some(payload.to_vec());
                    }
                    if child.id == matroska::FILE_DATA_ID {
                        data = payload.to_vec();
                    }
                    inner = child.data_end;
                }
                if name_bytes.as_deref() == Some(non_utf8_name.as_slice())
                    && data == vec![0xDE, 0xAD]
                {
                    saw_non_utf8 = true;
                }
            }
            cursor = header.data_end;
        }
        assert!(saw_non_utf8, "non-UTF-8 attachment filename must be preserved");
    }
}

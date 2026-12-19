//! Matroska (EBML) tag read/write backend.
//!
//! Matroska is not supported by lofty 0.25.5, so this module implements the
//! small EBML subset needed for Tags/SimpleTag, `Info\Title`, and
//! Attachments/AttachedFile.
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
    Element as MkvElement, TagDefault, TagLanguage, TagName, TagString, TargetTypeValue, Title,
};

use super::cover_art::CoverImage;
use super::ebml_crc32;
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
/// `Segment\Info` master element ID.
const INFO_ID: u32 = 0x1549_A966;
/// `Segment\Info\Title` element ID.
const TITLE_ID: u32 = 0x7BA9;
/// EBML CRC-32 element ID; `super::ebml_crc32` maintains the value it holds.
pub(super) const CRC32_ID: u32 = 0xBF;

/// Default Matroska target type for album-level metadata (`TargetTypeValue` 50).
///
/// Matroska defaults an absent `TargetTypeValue` to 50 (album). The payload carries
/// no tag levels, so editing targets the album-level block and a new block is
/// created at 50 when none exists.
const DEFAULT_TARGET_TYPE_VALUE: u64 = 50;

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
    /// Whether this Tag carried a CRC-32 child. Preserved and recomputed on
    /// rebuild (RFC 8794 §14.2).
    crc_present: bool,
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
        let mut content_children = Vec::new();
        content_children.push(Element::master(TARGETS_ID, &self.targets));
        for simple_tag in &self.simple_tags {
            content_children.push(simple_tag.to_element());
        }
        for child in &self.other_children {
            content_children.push(child.clone());
        }
        let mut children = Vec::new();
        if self.crc_present {
            children.push(crc32_element_for_children(&content_children));
        }
        children.extend(content_children);
        Element::master(TAG_ID, &children)
    }
}

/// Returns the first block whose effective target is album level (50).
///
/// Matroska treats a missing `TargetTypeValue` as 50, so an untargeted block is
/// an album-level block.
fn album_level_tag_index(tags: &[TagElement]) -> anyhow::Result<Option<usize>> {
    for (index, tag) in tags.iter().enumerate() {
        if tag.target_type_value()? == DEFAULT_TARGET_TYPE_VALUE {
            return Ok(Some(index));
        }
    }
    Ok(None)
}

pub(super) fn normalize_assigned_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_uppercase());
        } else {
            out.push('_');
        }
    }
    if out.is_empty() { "_".to_owned() } else { out }
}

fn assigned_tag_name(name: &str, policy: super::TagNamePolicy, is_new: bool) -> String {
    match (policy, is_new) {
        (super::TagNamePolicy::Strict, _) | (super::TagNamePolicy::Preserve, true) => {
            normalize_assigned_name(name)
        }
        (super::TagNamePolicy::Preserve, false) => name.to_owned(),
    }
}

/// Writes a list-preserving tag payload to a Matroska container using strict name policy.
///
/// # Errors
///
/// Returns an error if the file cannot be read, is not a Matroska EBML file,
/// carries a stale `Info` CRC-32, or cannot be written back.
pub fn write(path: &Path, payload: &TagPayload) -> anyhow::Result<TagEditReport> {
    write_with_policy(
        path,
        payload,
        super::TagNamePolicy::Strict,
        &super::DeleteTags::default(),
        &super::DeleteStreamTags::default(),
    )
}

/// Writes a list-preserving tag payload to a Matroska container.
///
/// Deletion runs before payload application (delete-then-write). Global deletion
/// (`delete_tags`) targets only the album-level `Tag` element (effective
/// `TargetTypeValue` 50, the Matroska default when absent): `all` removes every
/// global `SimpleTag` there, while a name list removes only matching names.
/// Pictures/attachments and per-track `Tag` blocks are untouched by global
/// deletion. Stream deletion (`delete_stream_tags`) targets non-album-level
/// `Tag` blocks: `all` drops every per-track block, while a name list drops only
/// matching names inside those blocks. A tag named in both deletion and the
/// payload keeps the payload value because payload application runs after
/// deletion.
///
/// Existing `SimpleTag` names present in `payload` are replaced only within the
/// album-level `Tag` element; other `Tag` elements and other `SimpleTag`s in the
/// target element are left untouched. One `SimpleTag` is written per payload value.
///
/// A payload `title` is also written to `Segment\Info\Title`, from the same
/// value that becomes the `TITLE` `SimpleTag`, and the `Info` CRC-32 is
/// recomputed. A file without `Info` keeps its title only in the `SimpleTag`,
/// because this writer never invents a master element the file did not have.
///
/// Tag names follow `policy`: strict normalizes assigned names to Matroska form;
/// preserve keeps retained existing names and normalizes names created by this
/// write.
///
/// # Errors
///
/// Returns an error if the file cannot be read, is not a Matroska EBML file,
/// carries a stale `Info` CRC-32, or cannot be written back.
pub fn write_with_policy(
    path: &Path,
    payload: &TagPayload,
    policy: super::TagNamePolicy,
    delete_tags: &super::DeleteTags,
    delete_stream_tags: &super::DeleteStreamTags,
) -> anyhow::Result<TagEditReport> {
    let mut file_bytes = std::fs::read(path)
        .with_context(|| format!("failed to read matroska file {}", path.display()))?;
    let segment = find_segment(&file_bytes)
        .with_context(|| format!("failed to locate EBML segment in {}", path.display()))?;

    let existing_tags = find_top_level_element(&file_bytes, &segment, TAGS_ID);
    let mut stale_crc_elements = Vec::new();
    let tags_crc_present = if let Some(existing) = existing_tags.as_ref() {
        let status = ebml_crc32::crc32_status(&file_bytes, existing)?;
        if status.present && !status.valid {
            tracing::warn!(
                path = %path.display(),
                element = "Tags",
                "Matroska Tags CRC-32 did not match contents; recomputed"
            );
            stale_crc_elements.push("Tags".to_owned());
        }
        status.present
    } else {
        false
    };
    let mut tags = if let Some(existing) = existing_tags.as_ref() {
        parse_tags_element(
            &file_bytes[existing.data_start..existing.data_end],
            &mut stale_crc_elements,
        )
        .with_context(|| format!("failed to parse existing Tags in {}", path.display()))?
    } else {
        Vec::new()
    };

    let mut report = TagEditReport { stale_crc_elements, ..TagEditReport::default() };
    apply_payload_with_deletions(
        &mut tags,
        payload,
        policy,
        delete_tags,
        delete_stream_tags,
        &mut report,
    )?;

    let title = first_title_value(payload);
    if title.is_some()
        && let Some(info) = find_top_level_element(&file_bytes, &segment, INFO_ID)
    {
        ensure_info_writable(&file_bytes, &info)?;
    }

    let new_tags_bytes = build_tags_element(&tags, tags_crc_present);
    replace_or_append_segment_element(
        &mut file_bytes,
        &segment,
        TAGS_ID,
        existing_tags.as_ref(),
        &new_tags_bytes,
    )?;

    if let Some(title) = title {
        // `apply_payload` derived the `TITLE` SimpleTag from this same payload
        // entry, so the two copies cannot diverge. The `Tags` write above may
        // have resized the segment, so the header is located again.
        let segment = find_segment(&file_bytes)
            .with_context(|| format!("failed to locate EBML segment in {}", path.display()))?;
        write_info_title(&mut file_bytes, &segment, title)?;
    }

    write_file_bytes(path, &file_bytes)?;
    Ok(report)
}

/// Reads Matroska Tags as a list-preserving payload.
///
/// Repeated `TagName` values are folded into one payload entry in emission order.
/// When no `TITLE` `SimpleTag` exists, `Segment\Info\Title` supplies the
/// `title` entry, so a file that carries only the segment title does not read
/// back empty.
///
/// # Errors
///
/// Returns an error if the file cannot be read, is not a Matroska EBML file, or
/// its `Info\Title` is not valid UTF-8.
pub fn read(path: &Path) -> anyhow::Result<TagPayload> {
    let file_bytes = std::fs::read(path)
        .with_context(|| format!("failed to read matroska file {}", path.display()))?;
    let segment = find_segment(&file_bytes)
        .with_context(|| format!("failed to locate EBML segment in {}", path.display()))?;
    let mut pairs = Vec::new();
    if let Some(tags_element) = find_top_level_element(&file_bytes, &segment, TAGS_ID) {
        let mut stale_crc_elements = Vec::new();
        let tags = parse_tags_element(
            &file_bytes[tags_element.data_start..tags_element.data_end],
            &mut stale_crc_elements,
        )
        .with_context(|| format!("failed to parse Tags in {}", path.display()))?;
        for tag in tags {
            for simple in tag.simple_tags {
                pairs.push((simple.name, simple.value));
            }
        }
    }
    if !pairs.iter().any(|(name, _)| name.eq_ignore_ascii_case("title"))
        && let Some(title) = read_info_title(&file_bytes, &segment)?
    {
        pairs.push(("title".to_string(), title));
    }
    Ok(TagPayload::from_pairs(pairs))
}

/// Reads `Segment\Info\Title`, returning `None` when it is absent.
///
/// The segment title has no tag level, so this fallback is level-agnostic and
/// only consulted when no `TITLE` `SimpleTag` exists.
///
/// # Errors
///
/// Returns an error when the `Info` children cannot be walked or the stored
/// title is not valid UTF-8.
fn read_info_title(file_bytes: &[u8], segment: &ElementHeader) -> anyhow::Result<Option<String>> {
    let Some(info) = find_top_level_element(file_bytes, segment, INFO_ID) else {
        return Ok(None);
    };
    let Some(title) = find_child_element(file_bytes, &info, TITLE_ID)? else {
        return Ok(None);
    };
    read_text_leaf::<Title>(&file_bytes[title.data_start..title.data_end], "Info Title").map(Some)
}

/// Writes `value` to `Segment\Info\Title`, preserving every other `Info` child.
///
/// The `Info` CRC-32 is verified before the change and recomputed afterwards.
/// A title that does not fit its current slot voids the old `Title` and appends
/// a new one inside `Info`; an `Info` that no longer fits its own slot is voided
/// and re-appended at the segment end, which the caller can detect from the
/// returned flag and use to repair offsets recorded elsewhere.
///
/// Returns `true` when the segment's element layout changed.
///
/// # Errors
///
/// Returns an error when `Info` carries a stale CRC-32, when it has an unknown
/// size that cannot be rewritten in place, or when a child header is malformed.
fn ensure_info_writable(
    file_bytes: &[u8],
    info: &ElementHeader,
) -> anyhow::Result<ebml_crc32::Crc32Status> {
    if info.unknown_size {
        bail!("Matroska Info element has an unknown size and cannot be rewritten in place");
    }
    let crc_status = ebml_crc32::crc32_status(file_bytes, info)?;
    if crc_status.present && !crc_status.valid {
        bail!(
            "refusing to edit matroska Info: its stored CRC-32 does not match its contents \
             (Info element 0x{INFO_ID:X} at offset {})",
            info.id_len_offset()
        );
    }
    Ok(crc_status)
}

fn write_info_title(
    file_bytes: &mut Vec<u8>,
    segment: &ElementHeader,
    value: &str,
) -> anyhow::Result<bool> {
    let Some(info) = find_top_level_element(file_bytes, segment, INFO_ID) else {
        // Without an `Info` element there is no segment title to set, and the
        // `TITLE` SimpleTag still carries the value.
        return Ok(false);
    };
    let crc_status = ensure_info_writable(file_bytes, &info)?;

    let old_total = info.data_end.saturating_sub(info.id_len_offset());
    let mut new_title_bytes = Vec::new();
    Element::string(TITLE_ID, value).write_to(&mut new_title_bytes);

    let existing_title = find_child_element(file_bytes, &info, TITLE_ID)?;
    if let Some(existing_title) = existing_title {
        let slot = existing_title.data_end.saturating_sub(existing_title.id_len_offset());
        if new_title_bytes.len() <= slot {
            overwrite_in_place(file_bytes, &existing_title, &new_title_bytes);
            rewrite_info_crc(file_bytes, &info, crc_status.present)?;
            return Ok(false);
        }
    }

    let body = rebuild_info_body(file_bytes, &info, crc_status.present, &new_title_bytes)?;
    let mut new_info_bytes = Vec::new();
    Element { id: INFO_ID, data: body }.write_to(&mut new_info_bytes);

    if new_info_bytes.len() <= old_total {
        overwrite_in_place(file_bytes, &info, &new_info_bytes);
        let rewritten = read_element_header(file_bytes, info.id_len_offset(), file_bytes.len())
            .ok_or_else(|| anyhow!("rewritten matroska Info header cannot be read"))?;
        rewrite_info_crc(file_bytes, &rewritten, crc_status.present)?;
        return Ok(false);
    }

    void_element(file_bytes, &info);
    append_element_to_segment(file_bytes, segment, INFO_ID, &new_info_bytes)?;
    let fresh_segment = find_segment(file_bytes)?;
    let appended = find_top_level_element(file_bytes, &fresh_segment, INFO_ID)
        .ok_or_else(|| anyhow!("appended matroska Info element cannot be located"))?;
    rewrite_info_crc(file_bytes, &appended, crc_status.present)?;
    Ok(true)
}

/// Returns the first payload value named `title`, ignoring ASCII case.
///
/// `Info\Title` holds one value, so a repeated `title` entry mirrors its first
/// value; every value still becomes a `TITLE` `SimpleTag`.
fn first_title_value(payload: &TagPayload) -> Option<&str> {
    payload
        .entries
        .iter()
        .find(|entry| entry.name.eq_ignore_ascii_case("title"))
        .and_then(|entry| entry.values.first())
        .map(String::as_str)
}

/// Returns the first direct child of `parent` carrying `element_id`.
///
/// # Errors
///
/// Returns an error when a child header cannot be read, because a truncated
/// child means the element is corrupt.
fn find_child_element(
    file_bytes: &[u8],
    parent: &ElementHeader,
    element_id: u32,
) -> anyhow::Result<Option<ElementHeader>> {
    let mut cursor = parent.data_start;
    while cursor < parent.data_end {
        let header = read_element_header(file_bytes, cursor, parent.data_end).ok_or_else(|| {
            anyhow!(
                "matroska element 0x{:X} has a child header at offset {cursor} that cannot be read",
                parent.id
            )
        })?;
        if header.id == element_id {
            return Ok(Some(header));
        }
        cursor = header.data_end;
    }
    Ok(None)
}

/// Rebuilds an `Info` body with `new_title` replacing every existing `Title`.
///
/// Every other child keeps its original bytes, including the leading CRC-32
/// element that [`ebml_crc32::rewrite_crc32`] updates afterwards.
///
/// # Errors
///
/// Returns an error when a child header cannot be read, because a truncated
/// child means the element is corrupt and silently dropping it would destroy
/// data.
fn rebuild_info_body(
    file_bytes: &[u8],
    info: &ElementHeader,
    crc_present: bool,
    new_title_bytes: &[u8],
) -> anyhow::Result<Vec<u8>> {
    let mut body = Vec::new();
    let mut cursor = info.data_start;
    let mut first = true;
    while cursor < info.data_end {
        let child = read_element_header(file_bytes, cursor, info.data_end).ok_or_else(|| {
            anyhow!("matroska Info child header at offset {cursor} cannot be read")
        })?;
        let raw = &file_bytes[cursor..child.data_end];
        let is_crc = first && crc_present && child.id == CRC32_ID;
        if is_crc || child.id != TITLE_ID {
            body.extend_from_slice(raw);
        }
        first = false;
        cursor = child.data_end;
    }
    body.extend_from_slice(new_title_bytes);
    Ok(body)
}

/// Recomputes `Info`'s CRC-32 when it carries one.
///
/// An element without a checksum is left without one: adding a child would move
/// every offset the element records.
fn rewrite_info_crc(
    file_bytes: &mut [u8],
    info: &ElementHeader,
    crc_present: bool,
) -> anyhow::Result<()> {
    if crc_present {
        ebml_crc32::rewrite_crc32(file_bytes, info)?;
    }
    Ok(())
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

fn apply_payload_with_deletions(
    tags: &mut Vec<TagElement>,
    payload: &TagPayload,
    policy: super::TagNamePolicy,
    delete_tags: &super::DeleteTags,
    delete_stream_tags: &super::DeleteStreamTags,
    report: &mut TagEditReport,
) -> anyhow::Result<()> {
    // Canonicalize once so aliases that normalize to the same on-disk name
    // ("replaygain track gain" and "REPLAYGAIN_TRACK_GAIN") merge into one
    // entry instead of writing duplicate SimpleTags.
    let payload = super::TagNameRule::MatroskaSimpleTag.canonicalize(payload);
    // Stream-tag deletion first (block-level operations), then global deletion,
    // then payload application (delete-then-write).
    if !delete_stream_tags.is_empty() {
        if delete_stream_tags.all {
            tags.retain(|tag| tag.target_type_value().ok() == Some(DEFAULT_TARGET_TYPE_VALUE));
        } else {
            for tag in tags.iter_mut() {
                if tag.target_type_value()? == DEFAULT_TARGET_TYPE_VALUE {
                    continue;
                }
                tag.simple_tags.retain(|simple| !delete_stream_tags.matches(&simple.name));
                tag.other_children.retain(|child| {
                    if child.id != SIMPLE_TAG_ID {
                        return true;
                    }
                    let Some(name) = raw_simple_tag_name(&child.data) else {
                        return true;
                    };
                    !delete_stream_tags.matches(&name)
                });
            }
        }
    }

    // Global (album-level) deletion.
    if !delete_tags.is_empty()
        && let Some(index) = album_level_tag_index(tags)?
    {
        if delete_tags.all {
            tags[index].simple_tags.clear();
            tags[index].other_children.retain(|child| child.id != SIMPLE_TAG_ID);
        } else {
            tags[index].simple_tags.retain(|simple| !delete_tags.matches(&simple.name));
            tags[index].other_children.retain(|child| {
                if child.id != SIMPLE_TAG_ID {
                    return true;
                }
                let Some(name) = raw_simple_tag_name(&child.data) else {
                    return true;
                };
                !delete_tags.matches(&name)
            });
        }
        // If no album-level tag exists, there is nothing to delete.
    }

    let target_index = if let Some(index) = album_level_tag_index(tags)? {
        index
    } else {
        tags.push(TagElement {
            targets: vec![Element::uint(TARGET_TYPE_VALUE_ID, DEFAULT_TARGET_TYPE_VALUE)],
            simple_tags: Vec::new(),
            other_children: Vec::new(),
            crc_present: false,
        });
        tags.len() - 1
    };

    let payload_names: std::collections::BTreeSet<String> =
        payload.entries.iter().map(|entry| entry.name.to_ascii_lowercase()).collect();
    tags[target_index]
        .simple_tags
        .retain(|simple| !payload_names.contains(simple.name.to_ascii_lowercase().as_str()));
    for simple in &mut tags[target_index].simple_tags {
        simple.name = assigned_tag_name(&simple.name, policy, false);
    }
    tags[target_index].other_children.retain(|child| {
        if child.id != SIMPLE_TAG_ID {
            return true;
        }
        let Some(name) = raw_simple_tag_name(&child.data) else {
            return true;
        };
        !payload_names.contains(name.to_ascii_lowercase().as_str())
    });

    for entry in &payload.entries {
        if entry.values.len() > 1 {
            report.repeated.push(entry.name.clone());
        }
        let name = assigned_tag_name(&entry.name, policy, true);
        for value in &entry.values {
            tags[target_index].simple_tags.push(SimpleTagElement {
                name: name.clone(),
                value: value.clone(),
                language: None,
                default_flag: None,
                other_children: Vec::new(),
            });
            report.written += 1;
        }
    }
    Ok(())
}

fn crc32_element_for_children(children: &[Element]) -> Element {
    let mut content_bytes = Vec::new();
    for child in children {
        child.write_to(&mut content_bytes);
    }
    Element::binary(CRC32_ID, ebml_crc32::crc32_of(&content_bytes).to_le_bytes().to_vec())
}

fn build_tags_element(tags: &[TagElement], crc_present: bool) -> Vec<u8> {
    let content_children: Vec<Element> = tags.iter().map(TagElement::to_element).collect();
    let mut children = Vec::new();
    if crc_present {
        children.push(crc32_element_for_children(&content_children));
    }
    children.extend(content_children);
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
                    let full = new_position.to_be_bytes();
                    let first = full.iter().position(|&b| b != 0).unwrap_or(full.len() - 1);
                    seek_children.push(Element::binary(SEEK_POSITION_ID, full[first..].to_vec()));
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

    let start = seek_head.id_len_offset();
    let old_total = seek_head.data_end.saturating_sub(start);
    let mut available = old_total;
    // A Void immediately after the SeekHead can be absorbed into its slot.
    if new_bytes.len() > available
        && let Some(next) = read_element_header(file_bytes, seek_head.data_end, file_bytes.len())
        && next.id == VOID_ID
    {
        available = available.saturating_add(next.data_end.saturating_sub(next.id_len_offset()));
    }
    if new_bytes.len() > available {
        bail!(
            "cannot update SeekHead: rebuilt SeekHead needs {} bytes but only {} available; \
             refusing to corrupt the file",
            new_bytes.len(),
            available
        );
    }
    let remainder = available.saturating_sub(new_bytes.len());
    if remainder == 1 {
        if let Some(expanded) = expand_element_size_vint_by_one(&new_bytes)
            && expanded.len() == available
        {
            file_bytes[start..start + available].copy_from_slice(&expanded);
            return Ok(());
        }
        file_bytes[start..start + new_bytes.len()].copy_from_slice(&new_bytes);
        file_bytes[start + available - 1] = 0;
        return Ok(());
    }
    file_bytes[start..start + new_bytes.len()].copy_from_slice(&new_bytes);
    if remainder > 0 {
        write_void_padding(&mut file_bytes[start + new_bytes.len()..start + available]);
    }
    Ok(())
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
// Invariant: payload names are replaced only at effective `TargetTypeValue` 50
// (album level, also the default for an absent target); every other level and
// SimpleTag is preserved verbatim.

fn parse_tags_element(
    data: &[u8],
    stale_crc_elements: &mut Vec<String>,
) -> anyhow::Result<Vec<TagElement>> {
    let mut tags = Vec::new();
    let mut cursor = 0usize;
    while cursor < data.len() {
        let Some(header) = read_element_header(data, cursor, data.len()) else {
            break;
        };
        if header.id == TAG_ID {
            let (tag, stale) = parse_tag_element(&data[header.data_start..header.data_end])?;
            if stale {
                let name = tag
                    .simple_tags
                    .first()
                    .map_or_else(|| "Tag".to_owned(), |simple| format!("Tag({})", simple.name));
                tracing::warn!(element = %name, "Matroska Tag CRC-32 did not match contents; recomputed");
                stale_crc_elements.push(name);
            }
            tags.push(tag);
        }
        cursor = header.data_end;
    }
    Ok(tags)
}

fn crc32_status_for_data(data: &[u8]) -> anyhow::Result<ebml_crc32::Crc32Status> {
    let header = ElementHeader {
        offset: 0,
        id: 0,
        id_len: 0,
        size: data.len() as u64,
        size_len: 0,
        data_start: 0,
        data_end: data.len(),
        unknown_size: false,
    };
    ebml_crc32::crc32_status(data, &header)
}

fn parse_tag_element(data: &[u8]) -> anyhow::Result<(TagElement, bool)> {
    let crc_status = crc32_status_for_data(data)?;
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
    Ok((
        TagElement { targets, simple_tags, other_children, crc_present: crc_status.present },
        crc_status.present && !crc_status.valid,
    ))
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
    use crate::builtins::media_tag_edit::ebml_crc32::crc32_of;
    use crate::builtins::media_tag_edit::payload::TagPayload;
    use crate::builtins::media_tag_edit::testutil::write_silent_mkv;

    /// Binds this module's tag element ID literals to the `mkv-element` types
    /// that define them, so the codec and the walk cannot drift apart.
    #[test]
    fn tag_element_ids_match_mkv_element() {
        use mkv_element::prelude::{
            Crc32, Element as MkvElement, Info, SimpleTag, Tag, TagDefault, TagLanguage, TagName,
            TagString, Tags, TargetTypeValue, Targets, Title, Void,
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
        assert_eq!(u64::from(matroska::INFO_ID), Info::ID.as_encoded());
        assert_eq!(u64::from(matroska::TITLE_ID), Title::ID.as_encoded());
    }

    // -----------------------------------------------------------------------
    // Hand-built fixtures for the `Info\Title` contract
    // -----------------------------------------------------------------------
    //
    // `ffmpeg` cannot produce the "`Info\Title` but no `TITLE` SimpleTag"
    // shape deterministically, so the fixtures encode the EBML directly with
    // this module's own writers.

    /// EBML `TimestampScale` child of `Info`, so a fixture carries a realistic
    /// non-title child that the rewrite has to preserve.
    const TIMESTAMP_SCALE_ID: u32 = 0x002A_D7B1;

    /// Encodes one complete element with the minimal size VINT.
    fn encode_element(id: u32, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        matroska::Element { id, data: body.to_vec() }.write_to(&mut out);
        out
    }

    /// Encodes a `Segment` header with an eight-byte size VINT.
    ///
    /// The wide VINT leaves room for a fixture to grow without re-encoding the
    /// segment header, which [`matroska::append_element_to_segment`] requires.
    fn encode_segment(body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        matroska::write_element_id(&mut out, matroska::SEGMENT_ID);
        matroska::write_vint_with_len(
            &mut out,
            u64::try_from(body.len()).expect("fixture fits in u64"),
            8,
        );
        out.extend_from_slice(body);
        out
    }

    /// Builds an `Info` element body with an optional title and CRC-32.
    fn info_body(title: Option<&str>, with_crc: bool) -> Vec<u8> {
        let mut body = encode_element(TIMESTAMP_SCALE_ID, &[0x0F, 0x42, 0x40]);
        if let Some(title) = title {
            body.extend_from_slice(&encode_element(matroska::TITLE_ID, title.as_bytes()));
        }
        if with_crc {
            let mut crc = encode_element(matroska::CRC32_ID, &crc32_of(&body).to_le_bytes());
            crc.extend_from_slice(&body);
            body = crc;
        }
        body
    }

    /// Builds an `Info` element body whose CRC-32 is deliberately wrong.
    fn info_body_with_stale_crc(title: Option<&str>) -> Vec<u8> {
        let mut body = encode_element(matroska::CRC32_ID, &0_u32.to_le_bytes());
        body.extend_from_slice(&info_body(title, false));
        body
    }

    /// Builds a `Tags` element carrying one album-level `Tag`.
    fn tags_with(pairs: &[(&str, &str)]) -> Vec<u8> {
        let simple_tags = pairs
            .iter()
            .map(|(name, value)| matroska::SimpleTagElement {
                name: (*name).to_string(),
                value: (*value).to_string(),
                language: None,
                default_flag: None,
                other_children: Vec::new(),
            })
            .collect();
        let tags = vec![matroska::TagElement {
            targets: vec![matroska::Element::uint(
                matroska::TARGET_TYPE_VALUE_ID,
                matroska::DEFAULT_TARGET_TYPE_VALUE,
            )],
            simple_tags,
            other_children: Vec::new(),
            crc_present: false,
        }];
        matroska::build_tags_element(&tags, false)
    }

    /// Builds a complete EBML stream from optional `Info` and `Tags` bodies.
    fn mkv_stream(info: Option<&[u8]>, tags: Option<&[u8]>) -> Vec<u8> {
        let mut segment_body = Vec::new();
        if let Some(info) = info {
            segment_body.extend_from_slice(&encode_element(matroska::INFO_ID, info));
        }
        if let Some(tags) = tags {
            segment_body.extend_from_slice(tags);
        }
        let mut file = encode_element(matroska::EBML_ID, b"");
        file.extend_from_slice(&encode_segment(&segment_body));
        file
    }

    /// Reads the `Info` header out of complete file bytes.
    fn info_header(bytes: &[u8]) -> matroska::ElementHeader {
        let segment = matroska::find_segment(bytes).expect("segment");
        matroska::find_top_level_element(bytes, &segment, matroska::INFO_ID).expect("info")
    }

    /// Writes fixture bytes to `path`.
    fn write_fixture(path: &std::path::Path, bytes: &[u8]) {
        std::fs::write(path, bytes).expect("write fixture");
    }

    #[test]
    fn read_returns_the_info_title_when_no_title_simple_tag_exists() {
        // Owner ruling R1: read falls back to `Info\Title`.
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("info-title.mkv");
        write_fixture(
            &path,
            &mkv_stream(
                Some(&info_body(Some("Provider Title"), true)),
                Some(&tags_with(&[("ARTIST", "Rick Astley")])),
            ),
        );

        let payload = matroska::read(&path).expect("read");

        assert_eq!(payload.get("title"), Some(&["Provider Title".to_string()][..]));
        assert_eq!(payload.get("ARTIST"), Some(&["Rick Astley".to_string()][..]));
    }

    #[test]
    fn read_returns_the_info_title_when_no_tags_element_exists() {
        // The production failure: a file carrying only the segment title must
        // not read back as an empty payload.
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("info-only.mkv");
        write_fixture(&path, &mkv_stream(Some(&info_body(Some("Provider Title"), true)), None));

        let payload = matroska::read(&path).expect("read");

        assert_eq!(payload.get("title"), Some(&["Provider Title".to_string()][..]));
        assert_eq!(payload.entries.len(), 1);
    }

    #[test]
    fn read_returns_an_empty_payload_when_neither_tags_nor_info_title_exists() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("no-tags.mkv");
        write_fixture(&path, &mkv_stream(Some(&info_body(None, false)), None));

        let payload = matroska::read(&path).expect("read");

        assert_eq!(
            payload.entries,
            Vec::new(),
            "no Tags element and no Info title must read as an empty payload"
        );
    }

    #[test]
    fn read_prefers_the_title_simple_tag_over_the_info_title() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("both-titles.mkv");
        write_fixture(
            &path,
            &mkv_stream(
                Some(&info_body(Some("Segment Title"), true)),
                Some(&tags_with(&[("TITLE", "Tag Title")])),
            ),
        );

        let payload = matroska::read(&path).expect("read");

        assert_eq!(payload.get("TITLE"), Some(&["Tag Title".to_string()][..]));
        assert_eq!(
            payload.get("title"),
            None,
            "the Info fallback must not add a second title when a TITLE SimpleTag exists"
        );
    }

    #[test]
    fn write_sets_the_info_title_and_a_matching_title_simple_tag() {
        // Owner ruling R1: co-written from one value, so they cannot diverge.
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("co-write.mkv");
        write_fixture(
            &path,
            &mkv_stream(
                Some(&info_body(Some("Old Segment Title"), true)),
                Some(&tags_with(&[("ARTIST", "Rick Astley")])),
            ),
        );
        let payload =
            TagPayload::from_pairs(vec![("TITLE".into(), "Never Gonna Give You Up".into())]);

        matroska::write(&path, &payload).expect("write");

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        assert_eq!(
            matroska::read_info_title(&bytes, &segment).expect("info title").as_deref(),
            Some("Never Gonna Give You Up")
        );
        assert_eq!(
            matroska::read(&path).expect("read").get("TITLE"),
            Some(&["Never Gonna Give You Up".to_string()][..])
        );
    }

    #[test]
    fn write_replaces_a_title_that_fits_its_slot_in_place() {
        // The retained demo artifact's shape: a long provider title replaced by
        // a shorter canonical one must keep the Info element at its offset.
        let provider_title = "Rick Astley - Never Gonna Give You Up (Official Video) (4K Remaster)";
        let canonical_title = "Rick Astley - Never Gonna Give You Up";
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("shrink.mkv");
        let fixture = mkv_stream(
            Some(&info_body(Some(provider_title), true)),
            Some(&tags_with(&[("ARTIST", "Rick Astley")])),
        );
        write_fixture(&path, &fixture);
        let before_info = info_header(&fixture);

        matroska::write(
            &path,
            &TagPayload::from_pairs(vec![("TITLE".into(), canonical_title.into())]),
        )
        .expect("write");

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        assert_eq!(
            matroska::read_info_title(&bytes, &segment).expect("info title").as_deref(),
            Some(canonical_title)
        );
        let after_info = info_header(&bytes);
        assert_eq!(
            after_info.id_len_offset(),
            before_info.id_len_offset(),
            "a title that fits its slot must not move the Info element"
        );
        assert_eq!(
            after_info.data_end, before_info.data_end,
            "a title that fits its slot must not resize the Info element"
        );
        let status = crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes, &after_info)
            .expect("status");
        assert!(status.present && status.valid, "the shortened title must leave a valid CRC-32");
    }

    #[test]
    fn write_rebuilds_info_in_place_when_the_new_title_fits_the_info_slot() {
        // Two old Title children leave a large Info slot; the replacement is
        // larger than either title but the rebuilt Info (one title, no dupes)
        // still fits. The Info must stay in place and keep a valid CRC-32.
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("rebuild-info.mkv");
        let title_a = matroska::Element::string(matroska::TITLE_ID, "A");
        let title_b = matroska::Element::string(matroska::TITLE_ID, "B");
        let timescale = matroska::Element::uint(TIMESTAMP_SCALE_ID, 1_000_000);
        let void_child = matroska::Element::binary(matroska::VOID_ID, vec![0_u8; 100]);
        let mut children_without_crc = Vec::new();
        for child in [&title_a, &title_b, &timescale, &void_child] {
            let mut bytes = Vec::new();
            child.write_to(&mut bytes);
            children_without_crc.extend_from_slice(&bytes);
        }
        let crc = crate::builtins::media_tag_edit::ebml_crc32::crc32_of(&children_without_crc)
            .to_le_bytes();
        let mut body = Vec::new();
        matroska::Element::binary(matroska::CRC32_ID, crc.to_vec()).write_to(&mut body);
        body.extend_from_slice(&children_without_crc);
        let fixture = mkv_stream(Some(&body), None);
        write_fixture(&path, &fixture);
        let before_info = info_header(&fixture);

        matroska::write(&path, &TagPayload::from_pairs(vec![("TITLE".into(), "Hi".into())]))
            .expect("write");

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        assert_eq!(
            matroska::read_info_title(&bytes, &segment).expect("info title").as_deref(),
            Some("Hi")
        );
        let after_info = info_header(&bytes);
        assert_eq!(
            after_info.id_len_offset(),
            before_info.id_len_offset(),
            "a rebuilt Info that fits its slot must not move"
        );
        let status = crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes, &after_info)
            .expect("status");
        assert!(status.present && status.valid, "rebuilt Info must keep a valid CRC-32");
        let timecode = matroska::find_child_element(&bytes, &after_info, TIMESTAMP_SCALE_ID)
            .expect("find timecode")
            .expect("timecode child must survive");
        assert_eq!(timecode.data_end - timecode.data_start, 3);
    }

    #[test]
    fn write_co_writes_info_title_when_info_has_no_crc32() {
        // A file with Info but no CRC-32 must still gain a matching title.
        // The missing checksum is not invented by the write.
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("no-crc.mkv");
        write_fixture(
            &path,
            &mkv_stream(Some(&info_body(Some("Old"), false)), Some(&tags_with(&[("ARTIST", "X")]))),
        );

        matroska::write(&path, &TagPayload::from_pairs(vec![("TITLE".into(), "New Title".into())]))
            .expect("write");

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        assert_eq!(
            matroska::read_info_title(&bytes, &segment).expect("info title").as_deref(),
            Some("New Title")
        );
        let info =
            matroska::find_top_level_element(&bytes, &segment, matroska::INFO_ID).expect("info");
        let status = crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes, &info)
            .expect("status");
        assert!(!status.present, "a missing CRC-32 must not be invented");
        assert!(!status.valid);
    }

    #[test]
    fn write_leaves_a_valid_crc32_behind() {
        // Owner ruling R7 and RFC 8794 §14.2.
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("crc.mkv");
        write_fixture(
            &path,
            &mkv_stream(
                Some(&info_body(Some("Old"), true)),
                Some(&tags_with(&[("ARTIST", "Rick Astley")])),
            ),
        );

        matroska::write(
            &path,
            &TagPayload::from_pairs(vec![(
                "TITLE".into(),
                "A Much Longer Title Than Before".into(),
            )]),
        )
        .expect("write");

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        assert_eq!(
            matroska::read_info_title(&bytes, &segment).expect("info title").as_deref(),
            Some("A Much Longer Title Than Before"),
            "the checksum case is only meaningful once the title really changed"
        );
        let status =
            crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes, &info_header(&bytes))
                .expect("status");
        assert!(status.present, "the fixture's checksum must survive the rewrite");
        assert!(status.valid, "the rewrite must leave a checksum matching its contents");
    }

    fn tags_with_crc(pairs: &[(&str, &str)], with_crc: bool, stale_crc: bool) -> Vec<u8> {
        let simple_tags = pairs
            .iter()
            .map(|(name, value)| matroska::SimpleTagElement {
                name: (*name).to_string(),
                value: (*value).to_string(),
                language: None,
                default_flag: None,
                other_children: Vec::new(),
            })
            .collect();
        let tags = vec![matroska::TagElement {
            targets: vec![matroska::Element::uint(
                matroska::TARGET_TYPE_VALUE_ID,
                matroska::DEFAULT_TARGET_TYPE_VALUE,
            )],
            simple_tags,
            other_children: Vec::new(),
            crc_present: with_crc,
        }];
        let mut bytes = matroska::build_tags_element(&tags, with_crc);
        if stale_crc {
            let header = matroska::read_element_header(&bytes, 0, bytes.len()).expect("header");
            // CRC child is first inside Tags data: id(1) + size(1) + 4-byte value.
            bytes[header.data_start + 2] ^= 0xFF;
        }
        bytes
    }

    #[test]
    fn write_preserves_and_recomputes_a_valid_tags_crc() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("tags-crc.mkv");
        let tags_bytes = tags_with_crc(&[("TITLE", "Old")], true, false);
        write_fixture(&path, &mkv_stream(Some(&info_body(Some("Old"), false)), Some(&tags_bytes)));

        let bytes0 = std::fs::read(&path).expect("read");
        let seg0 = matroska::find_segment(&bytes0).expect("segment");
        let tags0 =
            matroska::find_top_level_element(&bytes0, &seg0, matroska::TAGS_ID).expect("tags");
        let mut cursor = tags0.data_start;
        while cursor < tags0.data_end {
            let Some(child) = matroska::read_element_header(&bytes0, cursor, tags0.data_end) else {
                break;
            };
            eprintln!("child id=0x{:X}", child.id);
            if child.id == matroska::TAG_ID {
                let st = crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes0, &child)
                    .expect("status");
                eprintln!("tag crc: present={} valid={}", st.present, st.valid);
            }
            cursor = child.data_end;
        }

        let report =
            matroska::write(&path, &TagPayload::from_pairs(vec![("TITLE".into(), "New".into())]))
                .expect("write");
        assert_eq!(report.stale_crc_elements, [] as [std::string::String; 0]);

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        let tags =
            matroska::find_top_level_element(&bytes, &segment, matroska::TAGS_ID).expect("tags");
        let status = crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes, &tags)
            .expect("status");
        assert!(status.present, "Tags CRC must be preserved");
        assert!(status.valid, "Tags CRC must be recomputed after rewrite");
    }

    #[test]
    fn write_recomputes_a_stale_tags_crc_and_reports_it() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("tags-stale-crc.mkv");
        let tags_bytes = tags_with_crc(&[("TITLE", "Old")], true, true);
        write_fixture(&path, &mkv_stream(Some(&info_body(Some("Old"), false)), Some(&tags_bytes)));

        let report =
            matroska::write(&path, &TagPayload::from_pairs(vec![("TITLE".into(), "New".into())]))
                .expect("write");
        assert_eq!(report.stale_crc_elements, vec!["Tags".to_owned()]);

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        let tags =
            matroska::find_top_level_element(&bytes, &segment, matroska::TAGS_ID).expect("tags");
        let status = crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes, &tags)
            .expect("status");
        assert!(status.present, "Tags CRC must be preserved");
        assert!(status.valid, "stale Tags CRC must be recomputed");
    }

    #[test]
    fn write_preserves_and_recomputes_a_nested_tag_crc() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("tag-crc.mkv");
        let simple_tags = vec![matroska::SimpleTagElement {
            name: "TITLE".to_string(),
            value: "Old".to_string(),
            language: None,
            default_flag: None,
            other_children: Vec::new(),
        }];
        let tags = vec![matroska::TagElement {
            targets: vec![matroska::Element::uint(
                matroska::TARGET_TYPE_VALUE_ID,
                matroska::DEFAULT_TARGET_TYPE_VALUE,
            )],
            simple_tags,
            other_children: Vec::new(),
            crc_present: true,
        }];
        let tags_bytes = matroska::build_tags_element(&tags, false);
        write_fixture(&path, &mkv_stream(Some(&info_body(Some("Old"), false)), Some(&tags_bytes)));

        let report =
            matroska::write(&path, &TagPayload::from_pairs(vec![("TITLE".into(), "New".into())]))
                .expect("write");
        assert_eq!(report.stale_crc_elements, [] as [std::string::String; 0]);

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        let tags_el =
            matroska::find_top_level_element(&bytes, &segment, matroska::TAGS_ID).expect("tags");
        let mut cursor = tags_el.data_start;
        let mut nested_tag_header = None;
        while cursor < tags_el.data_end {
            let Some(child) = matroska::read_element_header(&bytes, cursor, tags_el.data_end)
            else {
                break;
            };
            if child.id == matroska::TAG_ID {
                nested_tag_header = Some(child);
                break;
            }
            cursor = child.data_end;
        }
        let nested_tag_header = nested_tag_header.expect("tag child");
        let status =
            crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes, &nested_tag_header)
                .expect("status");
        assert!(status.present, "nested Tag CRC must be preserved");
        assert!(status.valid, "nested Tag CRC must be recomputed");
    }

    #[test]
    fn write_recomputes_a_stale_nested_tag_crc_and_reports_it() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("tag-stale-crc.mkv");
        let simple_tags = vec![matroska::SimpleTagElement {
            name: "TITLE".to_string(),
            value: "Old".to_string(),
            language: None,
            default_flag: None,
            other_children: Vec::new(),
        }];
        let tags = vec![matroska::TagElement {
            targets: vec![matroska::Element::uint(
                matroska::TARGET_TYPE_VALUE_ID,
                matroska::DEFAULT_TARGET_TYPE_VALUE,
            )],
            simple_tags,
            other_children: Vec::new(),
            crc_present: true,
        }];
        let mut tags_bytes = matroska::build_tags_element(&tags, false);
        let tags_header =
            matroska::read_element_header(&tags_bytes, 0, tags_bytes.len()).expect("tags header");
        let mut cursor = tags_header.data_start;
        while cursor < tags_header.data_end {
            let Some(child) =
                matroska::read_element_header(&tags_bytes, cursor, tags_header.data_end)
            else {
                break;
            };
            if child.id == matroska::TAG_ID {
                tags_bytes[child.data_start + 2] ^= 0xFF;
                break;
            }
            cursor = child.data_end;
        }
        write_fixture(&path, &mkv_stream(Some(&info_body(Some("Old"), false)), Some(&tags_bytes)));

        let report =
            matroska::write(&path, &TagPayload::from_pairs(vec![("TITLE".into(), "New".into())]))
                .expect("write");
        assert_eq!(report.stale_crc_elements, vec!["Tag(TITLE)".to_owned()]);

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        let tags_el =
            matroska::find_top_level_element(&bytes, &segment, matroska::TAGS_ID).expect("tags");
        let mut cursor = tags_el.data_start;
        let mut nested_tag_header = None;
        while cursor < tags_el.data_end {
            let Some(child) = matroska::read_element_header(&bytes, cursor, tags_el.data_end)
            else {
                break;
            };
            if child.id == matroska::TAG_ID {
                nested_tag_header = Some(child);
                break;
            }
            cursor = child.data_end;
        }
        let nested_tag_header = nested_tag_header.expect("tag child");
        let status =
            crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes, &nested_tag_header)
                .expect("status");
        assert!(status.present && status.valid, "stale nested Tag CRC must be recomputed");
    }

    #[test]
    fn write_grows_info_past_its_in_place_slot_without_corrupting_the_file() {
        // The grow path: void the old `Info` and append a complete new one.
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("grow.mkv");
        let fixture = mkv_stream(
            Some(&info_body(Some("Old"), true)),
            Some(&tags_with(&[("ARTIST", "Keep Me")])),
        );
        write_fixture(&path, &fixture);
        let before_info = info_header(&fixture);
        let long_title = "x".repeat(512);

        matroska::write(&path, &TagPayload::from_pairs(vec![("TITLE".into(), long_title.clone())]))
            .expect("write");

        let payload = matroska::read(&path).expect("read");
        let title = payload.get("TITLE").expect("title");
        assert_eq!(title.len(), 1);
        assert_eq!(title[0], long_title);
        assert_eq!(
            payload.get("ARTIST"),
            Some(&["Keep Me".to_string()][..]),
            "growing Info must not disturb the Tags element"
        );
        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        assert_eq!(
            matroska::read_info_title(&bytes, &segment).expect("info title").as_deref(),
            Some(long_title.as_str())
        );
        let after_info = info_header(&bytes);
        assert_ne!(
            after_info.id_len_offset(),
            before_info.id_len_offset(),
            "a title past its slot must void the old Info and append a new one"
        );
        let status = crate::builtins::media_tag_edit::ebml_crc32::crc32_status(&bytes, &after_info)
            .expect("status");
        assert!(status.valid, "the appended Info must carry a valid CRC-32");
    }

    #[test]
    fn read_and_write_tolerate_a_file_with_no_info_element() {
        // A stream without `Info` has nowhere to store a segment title, so the
        // write must not invent one and the SimpleTag alone carries the value.
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("no-info.mkv");
        write_fixture(&path, &mkv_stream(None, Some(&tags_with(&[("ARTIST", "Rick Astley")]))));

        let existing = matroska::read(&path).expect("read");
        assert_eq!(existing.get("ARTIST"), Some(&["Rick Astley".to_string()][..]));

        matroska::write(
            &path,
            &TagPayload::from_pairs(vec![("TITLE".into(), "No Info Title".into())]),
        )
        .expect("write");

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        assert!(
            matroska::find_top_level_element(&bytes, &segment, matroska::INFO_ID).is_none(),
            "write must not invent an Info element"
        );
        assert_eq!(
            matroska::read(&path).expect("read").get("TITLE"),
            Some(&["No Info Title".to_string()][..])
        );
    }

    #[test]
    fn write_refuses_an_info_with_a_stale_crc32() {
        // RFC 8794 §14.2: the checksum is verified before the change, and a
        // refused edit leaves the file untouched.
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("stale-crc.mkv");
        write_fixture(
            &path,
            &mkv_stream(
                Some(&info_body_with_stale_crc(Some("Provider Title"))),
                Some(&tags_with(&[("ARTIST", "Rick Astley")])),
            ),
        );
        let before = std::fs::read(&path).expect("fixture bytes");

        let error = matroska::write(
            &path,
            &TagPayload::from_pairs(vec![("TITLE".into(), "New Title".into())]),
        )
        .expect_err("a stale Info CRC-32 must refuse the edit");

        assert!(format!("{error:#}").contains("CRC-32"), "got {error:#}");
        assert_eq!(
            std::fs::read(&path).expect("bytes"),
            before,
            "a refused edit must not touch the file"
        );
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
        assert_eq!(report.written, 4, "two ARTIST and two ISRC SimpleTags are written");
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
    fn album_level_payload_write_preserves_same_named_track_level_simple_tag() {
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
                crc_present: false,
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
                crc_present: false,
            },
        ];
        let tags_bytes = matroska::build_tags_element(&tags, false);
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
        let parsed = matroska::parse_tags_element(
            &file_bytes[tags_el.data_start..tags_el.data_end],
            &mut Vec::new(),
        )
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
        assert_eq!(
            album_artists,
            vec!["Track Artist"],
            "album-level payload edits the album block"
        );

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
        assert!(
            track_artists.is_empty(),
            "album-level payload must not leak into the track-level block"
        );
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
            crc_present: false,
        }];
        let tags_bytes = matroska::build_tags_element(&tags, false);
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
        let parsed = matroska::parse_tags_element(
            &file_bytes[tags_el.data_start..tags_el.data_end],
            &mut Vec::new(),
        )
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
            targets: vec![matroska::Element::uint(matroska::TARGET_TYPE_VALUE_ID, 50)],
            simple_tags: Vec::new(),
            other_children: vec![binary_artist],
            crc_present: false,
        }];
        let tags_bytes = matroska::build_tags_element(&tags, false);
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
        let parsed = matroska::parse_tags_element(
            &file_bytes[tags_el.data_start..tags_el.data_end],
            &mut Vec::new(),
        )
        .expect("parse");
        let album = parsed
            .iter()
            .find(|tag| tag.target_type_value().expect("ttv") == 50)
            .expect("album tag");

        let artist_values: Vec<&str> = album
            .simple_tags
            .iter()
            .filter(|simple| simple.name == "ARTIST")
            .map(|simple| simple.value.as_str())
            .collect();
        assert_eq!(artist_values, vec!["Track Artist"]);

        let raw_artist_count = album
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

    #[test]
    fn growing_info_keeps_seekhead_pointing_at_the_right_offsets() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("seekhead-grow.mkv");
        let info = info_body(Some("Old"), true);
        let tags = tags_with(&[("ARTIST", "Rick Astley")]);

        let make_seek = |id: u32, pos: u64| -> Vec<u8> {
            let id_bytes = id.to_be_bytes();
            let id_start = id_bytes.iter().position(|b| *b != 0).unwrap_or(3);
            let pos_bytes = pos.to_be_bytes();
            let pos_start = pos_bytes.iter().position(|b| *b != 0).unwrap_or(7);
            let mut entry = encode_element(matroska::SEEK_ID_ID, &id_bytes[id_start..]);
            entry.extend_from_slice(&encode_element(
                matroska::SEEK_POSITION_ID,
                &pos_bytes[pos_start..],
            ));
            encode_element(matroska::SEEK_ID, &entry)
        };
        let seek_head_body =
            [make_seek(matroska::INFO_ID, 0), make_seek(matroska::TAGS_ID, 0)].concat();
        let mut segment_body = encode_element(matroska::SEEK_HEAD_ID, &seek_head_body);
        segment_body.extend_from_slice(&encode_element(matroska::INFO_ID, &info));
        segment_body.extend_from_slice(&tags);
        let mut file = encode_element(matroska::EBML_ID, b"");
        file.extend_from_slice(&encode_segment(&segment_body));

        let segment = matroska::find_segment(&file).expect("segment");
        let seek = matroska::find_top_level_element(&file, &segment, matroska::SEEK_HEAD_ID)
            .expect("seek");
        let info_hdr =
            matroska::find_top_level_element(&file, &segment, matroska::INFO_ID).expect("info");
        let tags_hdr =
            matroska::find_top_level_element(&file, &segment, matroska::TAGS_ID).expect("tags");
        let info_pos = u64::try_from(info_hdr.id_len_offset().saturating_sub(segment.data_start))
            .expect("info pos");
        let tags_pos = u64::try_from(tags_hdr.id_len_offset().saturating_sub(segment.data_start))
            .expect("tags pos");
        matroska::update_seek_head_position(&mut file, &seek, matroska::INFO_ID, info_pos)
            .expect("patch info pos");
        let segment = matroska::find_segment(&file).expect("segment");
        let seek = matroska::find_top_level_element(&file, &segment, matroska::SEEK_HEAD_ID)
            .expect("seek");
        matroska::update_seek_head_position(&mut file, &seek, matroska::TAGS_ID, tags_pos)
            .expect("patch tags pos");
        write_fixture(&path, &file);

        matroska::write(
            &path,
            &TagPayload::from_pairs(vec![(
                "TITLE".into(),
                "A Much Longer Title Than Before".into(),
            )]),
        )
        .expect("write");

        let bytes = std::fs::read(&path).expect("bytes");
        let segment = matroska::find_segment(&bytes).expect("segment");
        let seek = matroska::find_top_level_element(&bytes, &segment, matroska::SEEK_HEAD_ID)
            .expect("seek");
        for (id, name) in [(matroska::INFO_ID, "Info"), (matroska::TAGS_ID, "Tags")] {
            let pos = find_seek_position(&bytes, &seek, id).unwrap_or_else(|| panic!("{name} pos"));
            let abs = segment.data_start + usize::try_from(pos).expect("pos fits usize");
            let hdr = matroska::read_element_header(&bytes, abs, bytes.len())
                .unwrap_or_else(|| panic!("{name} header"));
            assert_eq!(hdr.id, id, "{name} SeekPosition must resolve to {name}");
        }
    }

    fn find_seek_position(
        file_bytes: &[u8],
        seek_head: &matroska::ElementHeader,
        element_id: u32,
    ) -> Option<u64> {
        let mut cursor = seek_head.data_start;
        while cursor < seek_head.data_end {
            let child = matroska::read_element_header(file_bytes, cursor, seek_head.data_end)?;
            if child.id == matroska::SEEK_ID {
                let mut inner = child.data_start;
                let mut seek_id = None;
                let mut seek_position = None;
                while inner < child.data_end {
                    let gc = matroska::read_element_header(file_bytes, inner, child.data_end)?;
                    if gc.id == matroska::SEEK_ID_ID {
                        let mut v = 0_u64;
                        for b in &file_bytes[gc.data_start..gc.data_end] {
                            v = (v << 8) | u64::from(*b);
                        }
                        seek_id = Some(u32::try_from(v).ok()?);
                    } else if gc.id == matroska::SEEK_POSITION_ID {
                        let mut v = 0_u64;
                        for b in &file_bytes[gc.data_start..gc.data_end] {
                            v = (v << 8) | u64::from(*b);
                        }
                        seek_position = Some(v);
                    }
                    inner = gc.data_end;
                }
                if seek_id == Some(element_id) {
                    return seek_position;
                }
            }
            cursor = child.data_end;
        }
        None
    }

    #[test]
    fn apply_payload_edits_an_untargeted_block_in_place() {
        let mut tags = vec![super::TagElement {
            targets: Vec::new(),
            simple_tags: vec![super::SimpleTagElement {
                name: "DATE".to_owned(),
                value: "20091025".to_owned(),
                language: None,
                default_flag: None,
                other_children: Vec::new(),
            }],
            other_children: Vec::new(),
            crc_present: false,
        }];
        let payload = TagPayload::from_pairs(vec![("date".to_owned(), "1987-07-27".to_owned())]);
        super::apply_payload_with_deletions(
            &mut tags,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &crate::builtins::media_tag_edit::DeleteTags::default(),
            &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
            &mut super::super::report::TagEditReport::default(),
        )
        .expect("apply");
        assert_eq!(tags.len(), 1, "no second tag block may be appended");
        assert_eq!(tags[0].simple_tags.len(), 1);
        assert_eq!(tags[0].simple_tags[0].value, "1987-07-27");
    }

    #[test]
    fn apply_payload_is_idempotent_for_the_same_payload() {
        let mut tags = Vec::new();
        let payload = TagPayload::from_pairs(vec![
            ("date".to_owned(), "1987-07-27".to_owned()),
            ("title".to_owned(), "Never Gonna Give You Up".to_owned()),
        ]);
        for _ in 0..2 {
            super::apply_payload_with_deletions(
                &mut tags,
                &payload,
                crate::builtins::media_tag_edit::TagNamePolicy::Strict,
                &crate::builtins::media_tag_edit::DeleteTags::default(),
                &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
                &mut super::super::report::TagEditReport::default(),
            )
            .expect("apply");
        }
        assert_eq!(tags.len(), 1, "same payload must not append a second block");
        assert_eq!(
            tags[0].simple_tags.len(),
            2,
            "same payload applied twice must not duplicate simple tags"
        );
    }

    #[test]
    fn apply_payload_folds_case_variant_names_into_one_entry() {
        let mut tags = Vec::new();
        let payload = TagPayload::from_pairs(vec![
            ("ARTIST".to_owned(), "Rick Astley".to_owned()),
            ("artist".to_owned(), "Rick Astley".to_owned()),
        ]);
        super::apply_payload_with_deletions(
            &mut tags,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &crate::builtins::media_tag_edit::DeleteTags::default(),
            &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
            &mut super::super::report::TagEditReport::default(),
        )
        .expect("apply");
        assert_eq!(tags.len(), 1);
        assert_eq!(
            tags[0].simple_tags.len(),
            1,
            "case-variant names in the payload must not produce duplicate simple tags"
        );
    }

    #[test]
    fn apply_payload_replaces_repeated_simple_tags_once() {
        // Precondition (Task 3): a tag block that already contains repeated
        // SimpleTags is the problematic state the idempotent re-apply must fix.
        let mut duplicated = vec![super::TagElement {
            targets: vec![super::Element::uint(
                super::TARGET_TYPE_VALUE_ID,
                super::DEFAULT_TARGET_TYPE_VALUE,
            )],
            simple_tags: vec![
                super::SimpleTagElement {
                    name: "ARTIST".to_owned(),
                    value: "Rick Astley".to_owned(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                },
                super::SimpleTagElement {
                    name: "ARTIST".to_owned(),
                    value: "Rick Astley".to_owned(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                },
            ],
            other_children: Vec::new(),
            crc_present: false,
        }];
        let artist_payload =
            TagPayload::from_pairs(vec![("ARTIST".to_owned(), "Rick Astley".to_owned())]);
        let pre_artist_count =
            duplicated[0].simple_tags.iter().filter(|tag| tag.name == "ARTIST").count();
        assert_eq!(
            pre_artist_count, 2,
            "precondition: repeated ARTIST SimpleTags exist before the re-apply"
        );
        super::apply_payload_with_deletions(
            &mut duplicated,
            &artist_payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &crate::builtins::media_tag_edit::DeleteTags::default(),
            &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
            &mut super::super::report::TagEditReport::default(),
        )
        .expect("apply collapses duplicated precondition");
        let collapsed_artist_count =
            duplicated[0].simple_tags.iter().filter(|tag| tag.name == "ARTIST").count();
        assert_eq!(
            collapsed_artist_count, 1,
            "idempotent re-apply must collapse a pre-existing duplicate to one"
        );

        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("demo.mkv");
        let fixture = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/media/demo.mkv");
        std::fs::copy(&fixture, &path).expect("copy fixture");

        matroska::write(&path, &artist_payload).expect("write artist");
        matroska::write(&path, &artist_payload).expect("write artist again");

        let read_back = matroska::read(&path).expect("read");
        let artists = read_back.get("ARTIST").unwrap_or_default().to_vec();
        assert_eq!(
            artists,
            vec!["Rick Astley".to_owned()],
            "single-valued ARTIST must not duplicate"
        );

        let genre_payload = TagPayload::from_pairs(vec![
            ("GENRE".to_owned(), "Pop".to_owned()),
            ("GENRE".to_owned(), "Synth-pop".to_owned()),
            ("GENRE".to_owned(), "Dance-pop".to_owned()),
        ]);
        matroska::write(&path, &genre_payload).expect("write genres");
        matroska::write(&path, &genre_payload).expect("write genres again");

        let read_back = matroska::read(&path).expect("read after genres");
        let genres = read_back.get("GENRE").unwrap_or_default().to_vec();
        assert_eq!(
            genres,
            vec!["Pop".to_owned(), "Synth-pop".to_owned(), "Dance-pop".to_owned(),],
            "multi-valued GENRE must keep one tag per value and no duplicates after reapply"
        );
    }

    #[test]
    fn apply_payload_replaces_differently_cased_names_without_duplicating() {
        let mut tags = vec![super::TagElement {
            targets: vec![super::Element::uint(
                super::TARGET_TYPE_VALUE_ID,
                super::DEFAULT_TARGET_TYPE_VALUE,
            )],
            simple_tags: vec![super::SimpleTagElement {
                name: "album".to_owned(),
                value: "Old".to_owned(),
                language: None,
                default_flag: None,
                other_children: Vec::new(),
            }],
            other_children: Vec::new(),
            crc_present: false,
        }];
        let payload = TagPayload::from_pairs(vec![(
            "ALBUM".to_owned(),
            "Never Gonna Give You Up".to_owned(),
        )]);
        let mut report = super::super::report::TagEditReport::default();

        super::apply_payload_with_deletions(
            &mut tags,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &super::super::DeleteTags::default(),
            &super::super::DeleteStreamTags::default(),
            &mut report,
        )
        .expect("apply payload");

        let names: Vec<String> =
            tags[0].simple_tags.iter().map(|simple| simple.name.clone()).collect();
        assert_eq!(names, vec!["ALBUM".to_owned()]);
        let values: Vec<String> =
            tags[0].simple_tags.iter().map(|simple| simple.value.clone()).collect();
        assert_eq!(values, vec!["Never Gonna Give You Up".to_owned()]);
    }

    #[test]
    fn tag_name_policy_controls_existing_and_new_names() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let strict_path = dir.path().join("strict.mkv");
        let preserve_path = dir.path().join("preserve.mkv");
        let fixture = mkv_stream(
            Some(&info_body(Some("Old"), true)),
            Some(&tags_with(&[("album", "Old Album"), ("artist", "Artist"), ("Title", "Mixed")])),
        );
        write_fixture(&strict_path, &fixture);
        write_fixture(&preserve_path, &fixture);

        let payload = TagPayload::from_pairs(vec![("date".into(), "2024".into())]);

        matroska::write_with_policy(
            &strict_path,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &crate::builtins::media_tag_edit::DeleteTags::default(),
            &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
        )
        .expect("strict write");
        matroska::write_with_policy(
            &preserve_path,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Preserve,
            &crate::builtins::media_tag_edit::DeleteTags::default(),
            &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
        )
        .expect("preserve write");

        let strict = matroska::read(&strict_path).expect("read strict");
        let preserve = matroska::read(&preserve_path).expect("read preserve");

        assert!(strict.entries.iter().any(|e| e.name == "ALBUM"));
        assert!(strict.entries.iter().any(|e| e.name == "DATE"));
        assert!(strict.entries.iter().any(|e| e.name == "TITLE"));
        assert!(!strict.entries.iter().any(|e| e.name == "album"));
        assert!(!strict.entries.iter().any(|e| e.name == "date"));
        assert!(!strict.entries.iter().any(|e| e.name == "Title"));

        assert!(preserve.entries.iter().any(|e| e.name == "album"));
        assert!(preserve.entries.iter().any(|e| e.name == "DATE"));
        assert!(
            preserve.entries.iter().any(|e| e.name == "Title"),
            "preserve keeps an existing mixed-case name: {preserve:?}"
        );
        assert!(!preserve.entries.iter().any(|e| e.name == "ALBUM"));
        assert!(!preserve.entries.iter().any(|e| e.name == "date"));
        assert!(!preserve.entries.iter().any(|e| e.name == "TITLE"));
    }

    /// A ffmetadata ALBUM key must land as a Matroska `SimpleTag` named ALBUM.
    #[test]
    fn ffmetadata_album_name_becomes_uppercase_matroska_simple_tag() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("album.mkv");
        write_fixture(
            &path,
            &mkv_stream(Some(&info_body(Some("Old"), true)), Some(&tags_with(&[]))),
        );

        let pairs = crate::builtins::media_tag_edit::ffmetadata::parse(
            ";FFMETADATA1\nALBUM=Never Gonna Give You Up\n",
        )
        .expect("parse");
        let payload = TagPayload::from_pairs(pairs);
        matroska::write_with_policy(
            &path,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &crate::builtins::media_tag_edit::DeleteTags::default(),
            &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
        )
        .expect("write");

        let read_back = matroska::read(&path).expect("read");
        assert_eq!(
            read_back.get_canonical("ALBUM").expect("one match"),
            ["Never Gonna Give You Up".to_string()].as_slice()
        );
        assert!(read_back.entries.iter().any(|entry| entry.name == "ALBUM"));
        assert!(!read_back.entries.iter().any(|entry| entry.name == "album"));
    }

    #[test]
    fn delete_tags_removes_an_upstream_tag_before_applying() {
        let mut tags = vec![super::TagElement {
            targets: vec![super::Element::uint(
                super::TARGET_TYPE_VALUE_ID,
                super::DEFAULT_TARGET_TYPE_VALUE,
            )],
            simple_tags: vec![
                super::SimpleTagElement {
                    name: "DATE".to_owned(),
                    value: "20091025".to_owned(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                },
                super::SimpleTagElement {
                    name: "ENCODER".to_owned(),
                    value: "Lavf".to_owned(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                },
            ],
            other_children: Vec::new(),
            crc_present: false,
        }];
        let payload = TagPayload::from_pairs(vec![("TITLE".to_owned(), "Hi".to_owned())]);
        let deletion =
            crate::builtins::media_tag_edit::DeleteTags::parse("encoder").expect("parse");
        let mut report = super::super::report::TagEditReport::default();
        super::apply_payload_with_deletions(
            &mut tags,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &deletion,
            &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
            &mut report,
        )
        .expect("apply");
        let names: Vec<String> =
            tags[0].simple_tags.iter().map(|simple| simple.name.clone()).collect();
        assert!(names.iter().all(|name| name != "ENCODER"), "deleted tag removed: {names:?}");
        assert!(names.iter().any(|name| name == "DATE"), "untouched tag preserved: {names:?}");
        assert!(names.iter().any(|name| name == "TITLE"), "payload applied: {names:?}");
    }

    #[test]
    fn delete_tags_delete_then_write_keeps_payload_value() {
        let mut tags = vec![super::TagElement {
            targets: vec![super::Element::uint(
                super::TARGET_TYPE_VALUE_ID,
                super::DEFAULT_TARGET_TYPE_VALUE,
            )],
            simple_tags: vec![super::SimpleTagElement {
                name: "DATE".to_owned(),
                value: "old".to_owned(),
                language: None,
                default_flag: None,
                other_children: Vec::new(),
            }],
            other_children: Vec::new(),
            crc_present: false,
        }];
        let payload = TagPayload::from_pairs(vec![("DATE".to_owned(), "new".to_owned())]);
        let deletion = crate::builtins::media_tag_edit::DeleteTags::parse("date").expect("parse");
        let mut report = super::super::report::TagEditReport::default();
        super::apply_payload_with_deletions(
            &mut tags,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &deletion,
            &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
            &mut report,
        )
        .expect("apply");
        let values: Vec<String> = tags[0]
            .simple_tags
            .iter()
            .filter(|simple| simple.name.eq_ignore_ascii_case("DATE"))
            .map(|simple| simple.value.clone())
            .collect();
        assert_eq!(values, vec!["new".to_owned()], "delete first, then write payload");
    }

    #[test]
    fn delete_tags_all_removes_only_global_simple_tags() {
        let mut tags = vec![
            super::TagElement {
                targets: vec![super::Element::uint(
                    super::TARGET_TYPE_VALUE_ID,
                    super::DEFAULT_TARGET_TYPE_VALUE,
                )],
                simple_tags: vec![super::SimpleTagElement {
                    name: "DATE".to_owned(),
                    value: "20091025".to_owned(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                }],
                other_children: vec![super::Element::binary(super::CRC32_ID, vec![0, 0, 0, 0])],
                crc_present: false,
            },
            super::TagElement {
                targets: vec![super::Element::uint(super::TARGET_TYPE_VALUE_ID, 30)],
                simple_tags: vec![super::SimpleTagElement {
                    name: "TITLE".to_owned(),
                    value: "Track title".to_owned(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                }],
                other_children: Vec::new(),
                crc_present: false,
            },
        ];
        let payload = TagPayload::default();
        let deletion = crate::builtins::media_tag_edit::DeleteTags::parse("all").expect("parse");
        let mut report = super::super::report::TagEditReport::default();
        super::apply_payload_with_deletions(
            &mut tags,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &deletion,
            &crate::builtins::media_tag_edit::DeleteStreamTags::default(),
            &mut report,
        )
        .expect("apply");
        let global = tags
            .iter()
            .find(|tag| tag.target_type_value().ok() == Some(super::DEFAULT_TARGET_TYPE_VALUE))
            .expect("global tag block remains");
        assert!(global.simple_tags.is_empty(), "all global simple tags removed");
        assert!(
            tags.iter().any(|tag| {
                tag.target_type_value().ok() == Some(30)
                    && tag.simple_tags.iter().any(|s| s.name == "TITLE" && s.value == "Track title")
            }),
            "per-track block untouched by delete_tags"
        );
    }

    #[test]
    fn delete_stream_tags_all_removes_per_track_blocks_only() {
        let mut tags = vec![
            super::TagElement {
                targets: vec![super::Element::uint(
                    super::TARGET_TYPE_VALUE_ID,
                    super::DEFAULT_TARGET_TYPE_VALUE,
                )],
                simple_tags: vec![super::SimpleTagElement {
                    name: "ALBUM".to_owned(),
                    value: "Album".to_owned(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                }],
                other_children: Vec::new(),
                crc_present: false,
            },
            super::TagElement {
                targets: vec![super::Element::uint(super::TARGET_TYPE_VALUE_ID, 30)],
                simple_tags: vec![super::SimpleTagElement {
                    name: "TITLE".to_owned(),
                    value: "Track".to_owned(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                }],
                other_children: Vec::new(),
                crc_present: false,
            },
        ];
        let payload = TagPayload::default();
        let deletion = crate::builtins::media_tag_edit::DeleteTags::default();
        let stream_deletion =
            crate::builtins::media_tag_edit::DeleteStreamTags::parse("all").expect("parse");
        let mut report = super::super::report::TagEditReport::default();
        super::apply_payload_with_deletions(
            &mut tags,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &deletion,
            &stream_deletion,
            &mut report,
        )
        .expect("apply");
        assert_eq!(tags.len(), 1, "only global block remains");
        assert_eq!(tags[0].target_type_value().ok(), Some(super::DEFAULT_TARGET_TYPE_VALUE));
        assert_eq!(tags[0].simple_tags[0].name, "ALBUM");
    }

    #[test]
    fn delete_stream_tags_name_list_removes_only_named_tags_in_per_track_blocks() {
        let mut tags = vec![
            super::TagElement {
                targets: vec![super::Element::uint(
                    super::TARGET_TYPE_VALUE_ID,
                    super::DEFAULT_TARGET_TYPE_VALUE,
                )],
                simple_tags: vec![super::SimpleTagElement {
                    name: "TITLE".to_owned(),
                    value: "Global".to_owned(),
                    language: None,
                    default_flag: None,
                    other_children: Vec::new(),
                }],
                other_children: Vec::new(),
                crc_present: false,
            },
            super::TagElement {
                targets: vec![super::Element::uint(super::TARGET_TYPE_VALUE_ID, 30)],
                simple_tags: vec![
                    super::SimpleTagElement {
                        name: "TITLE".to_owned(),
                        value: "Track".to_owned(),
                        language: None,
                        default_flag: None,
                        other_children: Vec::new(),
                    },
                    super::SimpleTagElement {
                        name: "ENCODER".to_owned(),
                        value: "Lavf".to_owned(),
                        language: None,
                        default_flag: None,
                        other_children: Vec::new(),
                    },
                ],
                other_children: Vec::new(),
                crc_present: false,
            },
        ];
        let payload = TagPayload::default();
        let deletion = crate::builtins::media_tag_edit::DeleteTags::default();
        let stream_deletion =
            crate::builtins::media_tag_edit::DeleteStreamTags::parse("title").expect("parse");
        let mut report = super::super::report::TagEditReport::default();
        super::apply_payload_with_deletions(
            &mut tags,
            &payload,
            crate::builtins::media_tag_edit::TagNamePolicy::Strict,
            &deletion,
            &stream_deletion,
            &mut report,
        )
        .expect("apply");
        let global = tags
            .iter()
            .find(|tag| tag.target_type_value().ok() == Some(super::DEFAULT_TARGET_TYPE_VALUE))
            .expect("global");
        assert!(global.simple_tags.iter().any(|s| s.name == "TITLE" && s.value == "Global"));
        let track = tags
            .iter()
            .find(|tag| tag.target_type_value().ok() == Some(30))
            .expect("track block remains");
        assert!(track.simple_tags.iter().all(|s| s.name != "TITLE"));
        assert!(track.simple_tags.iter().any(|s| s.name == "ENCODER"));
    }
}

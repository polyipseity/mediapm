//! Lossless ffmetadata document I/O.
//!
//! This module owns the ffmetadata format for the media-tag-edit hand-off.
//! The format follows ffmpeg's documented rules: a file starts with
//! `;FFMETADATA1`, each metadata line is `key=value`, `=`, `;`, `#`, `\`,
//! and newline inside keys or values are escaped with a backslash, and
//! whitespace is part of the tag. A backslash before a newline continues the
//! value on the next line. Lines starting with `;` or `#` are comments.
//!
//! Tag payloads have no stream or chapter dimension, so section headers are
//! rejected rather than silently dropped.

use std::fs;
use std::path::Path;

use anyhow::{Context as _, bail};

/// Maximum number of entries one ffmetadata document may carry.
///
/// The tag payload is a line-oriented transport consumed by ffmpeg's metadata
/// demuxer, so the document is bounded by entry count. A document above this
/// ceiling is rejected rather than truncated, which would silently drop tags.
/// Every boundary that renders a document enforces the limit.
pub const MAX_FFMETADATA_ENTRIES: usize = 1_024;

/// Parses a global ffmetadata document into ordered `(key, value)` pairs.
///
/// Entries are returned in document order and repeated keys are preserved.
/// Keys and values are unescaped but otherwise kept verbatim — whitespace is
/// part of the tag, and empty values are preserved — so a round trip is
/// lossless.
///
/// # Errors
///
/// Returns an error when the document is malformed, or when it contains a
/// section (`[STREAM]`, `[CHAPTER]`, or any other). Sections are rejected
/// because the tag payload has no stream or chapter dimension; accepting them
/// would silently drop data.
pub fn parse(document: &str) -> anyhow::Result<Vec<(String, String)>> {
    parse_inner(document, true)
}

/// Parses only the global entries from an ffmetadata document.
///
/// ffmpeg metadata exports can include `[CHAPTER]` or `[STREAM]` sections.
/// Those sections are outside the tag payload's dimension. This helper reads
/// the global prefix so callers that only need global metadata can ignore the
/// section tail explicitly.
///
/// # Errors
///
/// Returns an error when the document is missing the ffmetadata header or when
/// a global entry cannot be parsed.
pub fn parse_global_only(document: &str) -> anyhow::Result<Vec<(String, String)>> {
    parse_inner(document, false)
}

fn parse_inner(document: &str, reject_sections: bool) -> anyhow::Result<Vec<(String, String)>> {
    if !reject_sections && document.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut chars = document.chars().peekable();

    skip_header(&mut chars)?;

    let mut entries = Vec::new();
    loop {
        match chars.peek().copied() {
            None => break,
            Some('\n' | '\r') => {
                consume_line_ending(&mut chars);
            }
            Some(';' | '#') => {
                skip_comment_line(&mut chars);
            }
            Some('[') => {
                let name = read_section_name(&mut chars)?;
                if reject_sections {
                    bail!(
                        "ffmetadata section [{name}] is not supported: the tag payload has no stream or chapter dimension"
                    );
                }
                break;
            }
            Some(_) => {
                entries.push(parse_pair(&mut chars)?);
            }
        }
    }

    Ok(entries)
}

/// Renders ordered `(key, value)` pairs as an ffmetadata document.
///
/// The output starts with `;FFMETADATA1`, escapes `=`, `;`, `#`, `\`, and
/// newline in keys and values, and preserves pair order and repeated keys.
#[must_use]
pub fn render(pairs: &[(String, String)]) -> String {
    let mut out = String::from(";FFMETADATA1\n");
    for (key, value) in pairs {
        write_escaped_key(&mut out, key);
        out.push('=');
        out.push_str(&escape(value));
        out.push('\n');
    }
    out
}

fn write_escaped_key(out: &mut String, key: &str) {
    for (index, ch) in key.chars().enumerate() {
        if matches!(ch, '=' | ';' | '#' | '\\' | '\n') || (index == 0 && ch == '[') {
            out.push('\\');
        }
        out.push(ch);
    }
}

/// Writes an ffmetadata document to `output_path`.
///
/// Keys are converted to the Matroska tag name spelling used by this
/// pipeline so the written document carries the names a reader looks up.
///
/// # Errors
///
/// Returns an error when the document would exceed [`MAX_FFMETADATA_ENTRIES`]
/// entries, or when the output directory or file cannot be created.
pub fn write_document(output_path: &Path, metadata_map: &[(String, String)]) -> anyhow::Result<()> {
    ensure_entry_count_within_limit(metadata_map)?;

    let rendered = render(
        &metadata_map
            .iter()
            .map(|(key, value)| (matroska_tag_name(key), value.clone()))
            .collect::<Vec<_>>(),
    );

    if let Some(parent) = output_path.parent() {
        fs::create_dir_all(parent).with_context(|| {
            format!("creating ffmetadata output directory '{}'", parent.display())
        })?;
    }

    mediapm_utils::fs::write_bytes_if_changed(output_path, rendered.as_bytes())
        .with_context(|| format!("writing ffmetadata file '{}'", output_path.display()))?;

    Ok(())
}

/// Rejects a document that carries more than [`MAX_FFMETADATA_ENTRIES`] entries.
///
/// Every boundary that renders a document calls this, so the write path and the
/// export path are bounded by the same limit.
///
/// # Errors
///
/// Returns an error naming the limit and the actual entry count when exceeded.
pub(crate) fn ensure_entry_count_within_limit(entries: &[(String, String)]) -> anyhow::Result<()> {
    if entries.len() > MAX_FFMETADATA_ENTRIES {
        bail!(
            "ffmetadata document contains {} entries, exceeding the {MAX_FFMETADATA_ENTRIES}-entry limit",
            entries.len()
        );
    }
    Ok(())
}

/// Canonicalises one metadata key into this pipeline's internal tag key.
///
/// Keys stay lowercase because they are lookup keys inside the pipeline, so
/// their case is a stable internal convention rather than a wire format.
/// Vorbis comment field names are case-insensitive (Xiph `v-comment.html`,
/// `A=a..Z=z`); ffmpeg's vorbis/ogg parser kept key case for that reason
/// (ffmpeg-devel thread 242729, issue #7784). Matroska on-disk `SimpleTag`
/// `TagName` casing is owned by `matroska::assigned_tag_name` per the
/// Matroska tagging rules (`tagging.html` / `draft-ietf-cellar-tags`).
/// Every character outside the alphanumeric set becomes an underscore, runs
/// of underscores collapse, and a leading digit gets a prefix so the result
/// stays a valid name.
#[must_use]
pub fn sanitize_metadata_key(input: &str) -> String {
    let mut key =
        input
            .chars()
            .map(|character| {
                if character.is_ascii_alphanumeric() { character.to_ascii_lowercase() } else { '_' }
            })
            .collect::<String>();

    while key.contains("__") {
        key = key.replace("__", "_");
    }
    key = key.trim_matches('_').to_string();

    if key.is_empty() {
        return "metadata".to_string();
    }
    if key.starts_with(|character: char| character.is_ascii_digit()) {
        return format!("meta_{key}");
    }

    key
}

/// Converts one internal tag key into the name the ffmetadata transport document carries.
///
/// The ffmetadata document is ffmpeg's text transport; `title` stays lowercase
/// because ffmpeg reads that key as the container Title element. Matroska
/// on-disk `SimpleTag` casing is decided by `matroska::assigned_tag_name`.
#[must_use]
pub fn matroska_tag_name(internal_key: &str) -> String {
    if internal_key == "title" {
        return "title".to_string();
    }

    sanitize_metadata_key(internal_key).to_ascii_uppercase()
}

/// Merges generated global metadata into preserved existing metadata.
///
/// Keys are compared in the pipeline's canonical spelling, so a generated
/// entry replaces existing entries that name the same tag regardless of case
/// or separator spelling. Every other entry and every repeated generated value
/// keeps its order.
#[must_use]
pub fn merge_maps(
    existing: Vec<(String, String)>,
    generated: Vec<(String, String)>,
) -> Vec<(String, String)> {
    let overwritten_keys = generated
        .iter()
        .map(|(key, _)| sanitize_metadata_key(key))
        .collect::<std::collections::BTreeSet<_>>();
    let mut merged = existing
        .into_iter()
        .filter(|(key, _)| !overwritten_keys.contains(&sanitize_metadata_key(key)))
        .collect::<Vec<_>>();
    merged.extend(generated);
    merged
}

fn skip_header(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> anyhow::Result<()> {
    let mut line = String::new();
    loop {
        match chars.next() {
            Some('\n') => break,
            Some('\r') => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                break;
            }
            Some(ch) => line.push(ch),
            None => {
                if line.is_empty() {
                    bail!("ffmetadata document is empty");
                }
                break;
            }
        }
    }
    if line != ";FFMETADATA1" {
        bail!("ffmetadata document must start with ';FFMETADATA1', got {line:?}");
    }
    Ok(())
}

fn skip_comment_line(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) {
    while let Some(ch) = chars.next() {
        if ch == '\n' {
            break;
        }
        if ch == '\r' {
            if chars.peek() == Some(&'\n') {
                chars.next();
            }
            break;
        }
    }
}

fn read_section_name(
    chars: &mut std::iter::Peekable<std::str::Chars<'_>>,
) -> anyhow::Result<String> {
    // consume '['
    let Some('[') = chars.next() else {
        bail!("expected ffmetadata section header");
    };
    let mut name = String::new();
    let mut closed = false;
    for ch in chars.by_ref() {
        if ch == ']' {
            closed = true;
            break;
        }
        if ch == '\n' || ch == '\r' {
            bail!("unterminated ffmetadata section header");
        }
        name.push(ch);
    }
    if !closed {
        bail!("unterminated ffmetadata section header");
    }
    // consume rest of line
    if let Some('\n' | '\r') = chars.peek().copied() {
        consume_line_ending(chars);
    }
    if name.is_empty() {
        bail!("ffmetadata section header name is empty");
    }
    Ok(name)
}

fn parse_pair(
    chars: &mut std::iter::Peekable<std::str::Chars<'_>>,
) -> anyhow::Result<(String, String)> {
    let key = parse_component(chars, true)?;
    let value = parse_component(chars, false)?;
    Ok((key, value))
}

fn parse_component(
    chars: &mut std::iter::Peekable<std::str::Chars<'_>>,
    is_key: bool,
) -> anyhow::Result<String> {
    let mut out = String::new();
    loop {
        let Some(ch) = chars.next() else {
            if is_key {
                bail!("unterminated ffmetadata key: missing '='");
            }
            return Ok(out);
        };

        match ch {
            '\\' => {
                let Some(next) = chars.next() else {
                    bail!("ffmetadata escape at end of document");
                };
                match next {
                    '\n' => {
                        // Escaped newline: line continuation.
                        out.push('\n');
                    }
                    '\r' => {
                        // Escaped CR or CRLF line continuation.
                        if chars.peek() == Some(&'\n') {
                            chars.next();
                        }
                        out.push('\n');
                    }
                    other => out.push(other),
                }
            }
            '=' if is_key => return Ok(out),
            '\n' => {
                if is_key {
                    bail!("ffmetadata key without '=': {out:?}");
                }
                return Ok(out);
            }
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                if is_key {
                    bail!("ffmetadata key without '=': {out:?}");
                }
                return Ok(out);
            }
            _ => out.push(ch),
        }
    }
}

fn consume_line_ending(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) {
    if chars.next() == Some('\r') && chars.peek() == Some(&'\n') {
        chars.next();
    }
}

fn escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        if matches!(ch, '=' | ';' | '#' | '\\' | '\n') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Round-trip preserves repeats, empty values, spaces, and special characters.
    #[test]
    fn round_trip_preserves_repeats_empty_values_spaces_and_special_chars() {
        let pairs = vec![
            ("artist".to_owned(), " A  B ".to_owned()),
            ("title".to_owned(), String::new()),
            ("comment".to_owned(), "hello=world;#\\\nnext".to_owned()),
            ("genre".to_owned(), "Rock".to_owned()),
            ("genre".to_owned(), "Jazz".to_owned()),
            ("empty".to_owned(), String::new()),
            ("spaced key".to_owned(), " spaced value ".to_owned()),
        ];
        let rendered = render(&pairs);
        let parsed = parse(&rendered).expect("parse rendered ffmetadata");
        assert_eq!(parsed, pairs);
    }

    /// A `[STREAM]` section is rejected because the tag payload has no stream or
    /// chapter dimension. Silently dropping it would lose data, so the parser
    /// fails with a clear error instead.
    #[test]
    fn stream_section_is_rejected() {
        let err = parse(";FFMETADATA1\ntitle=ok\n[STREAM]\nindex=0\n")
            .expect_err("stream section must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("STREAM") && msg.contains("not supported"),
            "error must name the rejected section: {msg}"
        );
    }

    /// A `[CHAPTER]` section is also rejected for the same reason.
    #[test]
    fn chapter_section_is_rejected() {
        let err = parse(";FFMETADATA1\n[CHAPTER]\nTIMEBASE=1/1000\n")
            .expect_err("chapter section must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("CHAPTER") && msg.contains("not supported"),
            "error must name the rejected section: {msg}"
        );
    }

    /// Empty values survive a round trip.
    #[test]
    fn empty_values_are_preserved() {
        let pairs = vec![("a".to_owned(), String::new()), ("b".to_owned(), "x".to_owned())];
        assert_eq!(parse(&render(&pairs)).expect("parse"), pairs);
    }

    /// Whitespace in keys and values is preserved verbatim.
    #[test]
    fn whitespace_is_preserved() {
        let pairs = vec![
            (" key ".to_owned(), " value ".to_owned()),
            ("t".to_owned(), "  leading and trailing  ".to_owned()),
        ];
        assert_eq!(parse(&render(&pairs)).expect("parse"), pairs);
    }

    /// Repeated keys keep their order across a round trip.
    #[test]
    fn repeated_keys_keep_order() {
        let pairs = vec![
            ("genre".to_owned(), "Rock".to_owned()),
            ("artist".to_owned(), "A".to_owned()),
            ("genre".to_owned(), "Jazz".to_owned()),
            ("genre".to_owned(), "Blues".to_owned()),
        ];
        assert_eq!(parse(&render(&pairs)).expect("parse"), pairs);
    }

    /// The five ffmetadata special characters round-trip through escaping.
    #[test]
    fn escapes_special_characters() {
        let pairs = vec![
            ("k=ey".to_owned(), "v;al#ue".to_owned()),
            ("back\\slash".to_owned(), "line\nbreak".to_owned()),
        ];
        let rendered = render(&pairs);
        assert!(
            rendered.contains("k\\=ey=v\\;al\\#ue"),
            "special chars must be escaped: {rendered}"
        );
        assert!(
            rendered.contains("back\\\\slash=line\\\nbreak"),
            "backslash/newline must be escaped: {rendered}"
        );
        assert_eq!(parse(&rendered).expect("parse"), pairs);
    }

    /// Global-only parsing stops at the first section header.
    #[test]
    fn parse_global_only_stops_at_section() {
        let parsed =
            parse_global_only(";FFMETADATA1\na=b\n[CHAPTER]\nx=y\n").expect("parse global only");
        assert_eq!(parsed, vec![("a".to_owned(), "b".to_owned())]);
    }

    /// A merged map above the entry ceiling fails at the write boundary
    /// instead of being truncated silently.
    #[test]
    fn write_document_rejects_a_merge_above_the_entry_limit() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = dir.path().join("too-many.ffmetadata");
        let existing = (0..1_020)
            .map(|index| (format!("existing_{index}"), "value".to_owned()))
            .collect::<Vec<_>>();
        let generated = (0..10)
            .map(|index| (format!("generated_{index}"), "value".to_owned()))
            .collect::<Vec<_>>();
        let merged = merge_maps(existing, generated);
        assert_eq!(merged.len(), 1_030);

        let error = write_document(&path, &merged)
            .expect_err("a merge above the entry limit must fail the write");
        assert!(
            error.to_string().contains(&MAX_FFMETADATA_ENTRIES.to_string()),
            "the entry-limit error must name the limit, got: {error:#}"
        );
        assert!(!path.exists(), "the oversized document must not be written");
    }

    /// Exactly the entry ceiling is still writable.
    #[test]
    fn write_document_accepts_exactly_the_entry_limit() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = dir.path().join("at-limit.ffmetadata");
        let at_limit = (0..MAX_FFMETADATA_ENTRIES)
            .map(|index| (format!("k{index}"), "value".to_owned()))
            .collect::<Vec<_>>();

        write_document(&path, &at_limit).expect("exactly the entry limit must be writable");
        assert!(path.exists(), "the at-limit document must be written");
    }

    /// A generated value displaces an existing differently cased key.
    #[test]
    fn merge_maps_replaces_a_differently_cased_existing_key() {
        let existing =
            vec![("album".to_owned(), "Old".to_owned()), ("ARTIST".to_owned(), "Keep".to_owned())];
        let generated = vec![("ALBUM".to_owned(), "New".to_owned())];
        let merged = merge_maps(existing, generated);
        assert_eq!(
            merged,
            vec![("ARTIST".to_owned(), "Keep".to_owned()), ("ALBUM".to_owned(), "New".to_owned())]
        );
    }
}

#[cfg(feature = "proptest")]
#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    fn arb_text() -> impl Strategy<Value = String> {
        prop::collection::vec(
            prop_oneof![
                Just('='),
                Just(';'),
                Just('#'),
                Just('\\'),
                Just('\n'),
                Just(' '),
                Just('\t'),
                Just('['),
                Just(']'),
                any::<char>().prop_filter("no NUL or CR", |c| *c != '\0' && *c != '\r'),
            ],
            0..24,
        )
        .prop_map(|chars| chars.into_iter().collect())
    }

    fn arb_key() -> impl Strategy<Value = String> {
        prop::collection::vec(
            prop_oneof![
                Just('a'),
                Just('b'),
                Just(' '),
                Just('='),
                Just(';'),
                Just('#'),
                Just('\\'),
                Just('\n'),
                Just('1'),
                Just('_'),
                Just('-'),
                Just('['),
                Just(']'),
            ],
            1..16,
        )
        .prop_map(|chars| chars.into_iter().collect())
    }

    proptest! {
        /// Any ordered `(key, value)` pairs round-trip through ffmetadata
        /// without losing repeats, empty values, spaces, or special characters.
        #[test]
        fn ffmetadata_round_trip_is_lossless(
            pairs in prop::collection::vec((arb_key(), arb_text()), 0..32),
        ) {
            let rendered = render(&pairs);
            let parsed = parse(&rendered).expect("parse rendered ffmetadata");
            prop_assert_eq!(parsed, pairs);
        }
    }
}

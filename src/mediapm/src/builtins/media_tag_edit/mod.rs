//! Media-tag-edit builtin: a typed, list-preserving hand-off from the media tagger
//! to a container-aware writer.

pub mod cover_art;
pub(crate) mod ebml_crc32;
pub mod ffmetadata;
pub mod id3;
pub mod matroska;
pub mod mp4;
pub mod payload;
pub mod report;
pub mod vorbis;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, anyhow, bail};
use lofty::file::FileType;
use lofty::probe::Probe;

use self::cover_art::CoverImage;
use self::payload::TagPayload;
use self::report::TagEditReport;

/// How `SimpleTag` names are normalized when writing Matroska tags.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TagNamePolicy {
    /// Normalize assigned tag names to the Matroska-conformant form.
    #[default]
    Strict,
    /// Preserve existing on-disk names and normalize only names this write creates.
    Preserve,
}

impl TagNamePolicy {
    /// Parses a policy name.
    ///
    /// # Errors
    ///
    /// Returns an error naming the accepted values when `value` is unknown.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "strict" => Ok(Self::Strict),
            "preserve" => Ok(Self::Preserve),
            other => {
                Err(format!("unknown tag_name_policy '{other}' (expected strict or preserve)"))
            }
        }
    }

    /// Returns the stable config/CLI name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Preserve => "preserve",
        }
    }
}

impl std::fmt::Display for TagNamePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TagNamePolicy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// A tag name in a deletion list: a known tagger key or a validated passthrough.
///
/// Known keys are resolved through the tagger vocabulary (`TagKey`) when the
/// `media-tagger` feature is enabled, so the canonical token is stored. Names
/// outside the known vocabulary are accepted as validated passthroughs so a
/// deletion can target any tag the file carries.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TagName {
    /// A known key from the tagger vocabulary (canonical token).
    Known(String),
    /// A validated passthrough name outside the known vocabulary.
    Passthrough(String),
}

impl TagName {
    /// Parses one tag name token.
    ///
    /// # Errors
    ///
    /// Returns an error when the token is empty.
    pub fn parse_token(token: &str) -> Result<Self, String> {
        let trimmed = token.trim();
        if trimmed.is_empty() {
            return Err("tag name must not be empty".to_owned());
        }
        #[cfg(feature = "media-tagger")]
        if let Some(key) = crate::builtins::media_tagger::tags::TagKey::from_token(trimmed)
            && key.as_str().eq_ignore_ascii_case(trimmed)
        {
            return Ok(Self::Known(key.as_str().to_owned()));
        }
        Ok(Self::Passthrough(trimmed.to_owned()))
    }

    /// Returns the name token for matching.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Known(name) | Self::Passthrough(name) => name,
        }
    }
}

impl std::fmt::Display for TagName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A selection of global tags to delete before applying a payload.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteTags {
    /// When true, delete every global tag.
    pub all: bool,
    /// Specific tag names to delete (ignored when `all` is true).
    pub names: BTreeSet<TagName>,
}

impl DeleteTags {
    /// Parses a delete-tags expression.
    ///
    /// Accepts `all` or a comma-separated list of tag names. Exclusion syntax
    /// (`-name`) is rejected because deletion has no "all except" baseline.
    ///
    /// # Errors
    ///
    /// Returns an error when the expression is empty, contains an exclusion, or
    /// contains an empty/invalid name.
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err(anyhow!("delete_tags must not be empty"));
        }
        if trimmed.eq_ignore_ascii_case("all") {
            return Ok(Self { all: true, names: BTreeSet::new() });
        }
        let mut names = BTreeSet::new();
        for raw in trimmed.split(',') {
            let token = raw.trim();
            if token.is_empty() {
                return Err(anyhow!("delete_tags contains an empty name"));
            }
            if token.starts_with('-') {
                return Err(anyhow!(
                    "delete_tags does not support exclusion syntax ('{token}'); use an explicit name list, or 'all' to delete every global tag"
                ));
            }
            if token.eq_ignore_ascii_case("all") {
                return Err(anyhow!("delete_tags: 'all' must not be combined with other names"));
            }
            let name =
                TagName::parse_token(token).map_err(|error| anyhow!("delete_tags: {error}"))?;
            names.insert(name);
        }
        if names.is_empty() {
            return Err(anyhow!("delete_tags must not be empty"));
        }
        Ok(Self { all: false, names })
    }

    /// Returns true when this selection deletes nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.all && self.names.is_empty()
    }

    /// Returns true when `name` should be deleted.
    #[must_use]
    pub fn matches(&self, name: &str) -> bool {
        if self.all {
            return true;
        }
        self.names.iter().any(|candidate| candidate.as_str().eq_ignore_ascii_case(name))
    }
}

/// A selection of per-stream Matroska tags to delete before applying a payload.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteStreamTags {
    /// When true, delete every per-track Tag block.
    pub all: bool,
    /// Specific tag names to delete inside per-track Tag blocks.
    pub names: BTreeSet<TagName>,
}

impl DeleteStreamTags {
    /// Parses a delete-stream-tags expression.
    ///
    /// Accepts `all` or a comma-separated list of tag names. Exclusion syntax
    /// (`-name`) is rejected because deletion has no "all except" baseline.
    ///
    /// # Errors
    ///
    /// Returns an error when the expression is empty, contains an exclusion, or
    /// contains an empty/invalid name.
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err(anyhow!("delete_stream_tags must not be empty"));
        }
        if trimmed.eq_ignore_ascii_case("all") {
            return Ok(Self { all: true, names: BTreeSet::new() });
        }
        let mut names = BTreeSet::new();
        for raw in trimmed.split(',') {
            let token = raw.trim();
            if token.is_empty() {
                return Err(anyhow!("delete_stream_tags contains an empty name"));
            }
            if token.starts_with('-') {
                return Err(anyhow!(
                    "delete_stream_tags does not support exclusion syntax ('{token}'); use an explicit name list, or 'all' to delete every per-track block"
                ));
            }
            if token.eq_ignore_ascii_case("all") {
                return Err(anyhow!(
                    "delete_stream_tags: 'all' must not be combined with other names"
                ));
            }
            let name = TagName::parse_token(token)
                .map_err(|error| anyhow!("delete_stream_tags: {error}"))?;
            names.insert(name);
        }
        if names.is_empty() {
            return Err(anyhow!("delete_stream_tags must not be empty"));
        }
        Ok(Self { all: false, names })
    }

    /// Returns true when this selection deletes nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.all && self.names.is_empty()
    }

    /// Returns true when `name` should be deleted from a per-track block.
    #[must_use]
    pub fn matches(&self, name: &str) -> bool {
        if self.all {
            return true;
        }
        self.names.iter().any(|candidate| candidate.as_str().eq_ignore_ascii_case(name))
    }
}

/// Options for one media-tag-edit invocation.
#[derive(Debug, Clone, Default)]
pub struct MediaTagEditOptions {
    /// Media file to write tags into.
    pub input: PathBuf,
    /// Typed, list-preserving tag payload to apply.
    pub payload: TagPayload,
    /// Cover images to embed. An empty list preserves existing cover art.
    pub cover_images: Vec<CoverImage>,
    /// How Matroska `SimpleTag` names are normalized.
    pub tag_name_policy: TagNamePolicy,
    /// Global tags to delete before applying the payload.
    pub delete_tags: DeleteTags,
    /// Per-stream Matroska tags to delete before applying the payload.
    pub delete_stream_tags: DeleteStreamTags,
}

/// Writes tags and cover art to `options.input` using the appropriate
/// container backend.
///
/// The payload is validated before any write is attempted. When deletion is
/// requested, matching existing tags are removed before the payload is applied
/// (delete-then-write), so a tag named in both the deletion and the payload
/// keeps the payload value.
///
/// # Errors
///
/// Returns an error if the payload is invalid, the container is unsupported,
/// a per-stream deletion is requested for a non-Matroska container, or any
/// backend write fails.
pub async fn run_media_tag_edit(
    options: MediaTagEditOptions,
    _env_pairs: &[(String, String)],
) -> anyhow::Result<TagEditReport> {
    options.payload.validate().map_err(|message| anyhow!(message))?;

    let input = options.input.clone();
    let payload = options.payload.clone();
    let cover_images = options.cover_images.clone();
    let tag_name_policy = options.tag_name_policy;
    let delete_tags = options.delete_tags.clone();
    let delete_stream_tags = options.delete_stream_tags.clone();

    tokio::task::spawn_blocking(move || {
        run_media_tag_edit_blocking(
            &input,
            &payload,
            &cover_images,
            tag_name_policy,
            &delete_tags,
            &delete_stream_tags,
        )
    })
    .await
    .context("media-tag-edit blocking task panicked")?
}

/// Synchronous media-tag-edit implementation used by the blocking wrapper and tests.
fn run_media_tag_edit_blocking(
    input: &Path,
    payload: &TagPayload,
    cover_images: &[CoverImage],
    tag_name_policy: TagNamePolicy,
    delete_tags: &DeleteTags,
    delete_stream_tags: &DeleteStreamTags,
) -> anyhow::Result<TagEditReport> {
    let kind = container_kind(input)?;
    if !delete_stream_tags.is_empty() && kind != ContainerKind::Matroska {
        bail!("delete_stream_tags is only supported for Matroska containers (input is {kind:?})");
    }
    let report = match kind {
        ContainerKind::Vorbis => vorbis::write(input, payload, delete_tags)?,
        ContainerKind::Id3 => id3::write(input, payload, delete_tags)?,
        ContainerKind::Mp4 => mp4::write(input, payload, delete_tags)?,
        ContainerKind::Matroska => matroska::write_with_policy(
            input,
            payload,
            tag_name_policy,
            delete_tags,
            delete_stream_tags,
        )?,
    };

    if !cover_images.is_empty() {
        cover_art::write(input, cover_images)
            .with_context(|| format!("writing cover art to {}", input.display()))?;
    }

    Ok(report)
}

/// Reads the container's tags as a list-preserving payload.
///
/// # Errors
///
/// Returns an error if the file cannot be read or its container is unsupported.
pub fn read_tag_payload(input: &Path) -> anyhow::Result<TagPayload> {
    let kind = container_kind(input)?;
    match kind {
        ContainerKind::Vorbis => vorbis::read(input),
        ContainerKind::Id3 => id3::read(input),
        ContainerKind::Mp4 => mp4::read(input),
        ContainerKind::Matroska => matroska::read(input),
    }
}

/// An exported ffmetadata document and the number of tag entries it holds.
///
/// The count is the number of (key, value) pairs rendered into the document, so
/// a report can state what the export actually wrote instead of a placeholder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedFfmetadata {
    /// Rendered ffmetadata document.
    pub document: String,
    /// Number of (key, value) tag entries rendered into the document.
    pub written: usize,
}

/// Exports the container's tags as a lossless ffmetadata document.
///
/// The document preserves repeated keys as repeated entries and escapes
/// metadata values in ffmetadata format. The returned count is the number of
/// entries rendered, one per (key, value) pair.
///
/// # Errors
///
/// Returns an error if the file cannot be read, its container is unsupported,
/// or the document would exceed [`ffmetadata::MAX_FFMETADATA_ENTRIES`].
pub fn export_ffmetadata(input: &Path) -> anyhow::Result<ExportedFfmetadata> {
    let rule = TagNameRule::for_kind(container_kind(input)?);
    let payload = rule.canonicalize(&read_tag_payload(input)?);
    let pairs: Vec<(String, String)> = payload
        .entries
        .iter()
        .flat_map(|entry| entry.values.iter().map(move |value| (entry.name.clone(), value.clone())))
        .collect();
    // The exported document is consumed by ffmpeg's metadata demuxer, so the
    // same transport limit the write path enforces applies here as well.
    ffmetadata::ensure_entry_count_within_limit(&pairs)?;
    Ok(ExportedFfmetadata { document: ffmetadata::render(&pairs), written: pairs.len() })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContainerKind {
    Vorbis,
    Id3,
    Mp4,
    Matroska,
}

/// Canonical tag-name spelling for one container family.
///
/// This is the single normalization point shared by the export path and every
/// writer: the same rule that spells a name on export also spells it on apply,
/// so an exported document round trips through `apply_ffmetadata` unchanged.
///
/// Rules and their edge cases:
///
/// - [`Self::VorbisComment`]: Vorbis comment field names are ASCII
///   case-insensitive, so the canonical spelling is uppercase. Passthrough /
///   unknown names are uppercased too; that is lossless because the container
///   itself compares names case-insensitively.
/// - [`Self::Id3FrameId`]: `ID3v2` frame ids are four uppercase ASCII
///   alphanumeric characters, so names are uppercased. The ID3 writer validates
///   that shape and rejects any other name with an error naming it, so an
///   invalid id is never stored as malformed frame bytes.
/// - [`Self::Mp4Atom`]: MP4 atom ids are case-sensitive four-character codes
///   (`©nam` is not `©Nam`), and freeform atoms keep `mean`/`name` verbatim
///   (`----:com.apple.iTunes:replaygain_track_gain`). Names are therefore kept
///   exactly as given. Case-variant aliases were already folded, keeping the
///   first-seen spelling, when the payload was built by
///   [`payload::TagPayload::from_pairs`]; this rule never re-cases them.
/// - [`Self::MatroskaSimpleTag`]: Matroska `SimpleTag` names use uppercase ASCII
///   alphanumerics with every other character replaced by `_` (the Matroska
///   tagging form). `TargetTypeValue` is a `Targets` element, not a `SimpleTag`
///   name, so it is never normalized here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TagNameRule {
    VorbisComment,
    Id3FrameId,
    Mp4Atom,
    MatroskaSimpleTag,
}

impl TagNameRule {
    fn for_kind(kind: ContainerKind) -> Self {
        match kind {
            ContainerKind::Vorbis => Self::VorbisComment,
            ContainerKind::Id3 => Self::Id3FrameId,
            ContainerKind::Mp4 => Self::Mp4Atom,
            ContainerKind::Matroska => Self::MatroskaSimpleTag,
        }
    }

    /// Returns the canonical spelling of one tag name.
    fn canonical(self, name: &str) -> String {
        match self {
            Self::VorbisComment | Self::Id3FrameId => name.to_ascii_uppercase(),
            Self::Mp4Atom => name.to_owned(),
            Self::MatroskaSimpleTag => matroska::normalize_assigned_name(name),
        }
    }

    /// Canonicalizes every entry name and folds entries that collide.
    ///
    /// Colliding aliases are merged deterministically: entries keep first-seen
    /// order, a merged entry keeps the first entry's position, and values keep
    /// emission order with later aliases appended. A value already present in
    /// the merged entry is not added again (the same rule
    /// [`payload::TagPayload::insert`] uses), so no distinct value is lost.
    fn canonicalize(self, payload: &TagPayload) -> TagPayload {
        let mut entries: Vec<payload::TagEntry> = Vec::new();
        for entry in &payload.entries {
            let name = self.canonical(&entry.name);
            if let Some(target) = entries.iter_mut().find(|target| target.name == name) {
                for value in &entry.values {
                    if !target.values.contains(value) {
                        target.values.push(value.clone());
                    }
                }
            } else {
                entries.push(payload::TagEntry { name, values: entry.values.clone() });
            }
        }
        TagPayload { entries }
    }
}

fn container_kind(path: &Path) -> anyhow::Result<ContainerKind> {
    if is_matroska(path)? {
        return Ok(ContainerKind::Matroska);
    }

    let probe = Probe::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?
        .guess_file_type()
        .with_context(|| format!("failed to detect file type for {}", path.display()))?;
    let file_type =
        probe.file_type().ok_or_else(|| anyhow!("unrecognised file type: {}", path.display()))?;
    match file_type {
        FileType::Flac | FileType::Vorbis | FileType::Opus => Ok(ContainerKind::Vorbis),
        FileType::Mpeg => Ok(ContainerKind::Id3),
        FileType::Mp4 => Ok(ContainerKind::Mp4),
        other => bail!("unsupported media-tag-edit container: {other:?}"),
    }
}

fn is_matroska(path: &Path) -> anyhow::Result<bool> {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path)
        .with_context(|| format!("failed to open {} for container detection", path.display()))?;
    let mut buf = [0_u8; 4];
    let read = file.read(&mut buf)?;
    Ok(read == 4 && buf == [0x1A, 0x45, 0xDF, 0xA3])
}

#[cfg(test)]
pub(crate) mod testutil {
    use std::path::Path;

    fn env_pairs() -> Vec<(String, String)> {
        crate::child_env::default_host_inherited_env_pairs()
    }

    /// Writes a minimal valid silent FLAC file for media-tag-edit tests.
    pub(crate) fn write_silent_flac(path: &Path) {
        fixture_generator::write_silent_flac(path, &env_pairs());
    }

    /// Writes a minimal valid silent MP3 file for media-tag-edit tests.
    pub(crate) fn write_silent_mp3(path: &Path) {
        fixture_generator::write_silent_mp3(path, &env_pairs());
    }

    /// Writes a minimal valid silent M4A file for media-tag-edit tests.
    pub(crate) fn write_silent_m4a(path: &Path) {
        fixture_generator::write_silent_m4a(path, &env_pairs());
    }

    /// Writes a minimal valid silent Matroska file for media-tag-edit tests.
    pub(crate) fn write_silent_mkv(path: &Path) {
        fixture_generator::write_silent_mkv(path, &env_pairs());
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MediaTagEditOptions, TagNamePolicy, TagNameRule, cover_art, payload, run_media_tag_edit,
        testutil, vorbis,
    };

    /// An export above the transport entry ceiling fails loudly instead of
    /// returning an unbounded ffmetadata document.
    #[test]
    fn export_rejects_a_payload_above_the_entry_limit() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let input = dir.path().join("over-limit.flac");
        testutil::write_silent_flac(&input);
        let pairs = (0..=super::ffmetadata::MAX_FFMETADATA_ENTRIES)
            .map(|index| (format!("KEY_{index}"), "value".to_owned()))
            .collect::<Vec<_>>();
        vorbis::write(
            &input,
            &payload::TagPayload::from_pairs(pairs),
            &super::DeleteTags::default(),
        )
        .expect("seed tags");
        let seeded: usize = super::read_tag_payload(&input)
            .expect("read seeded tags")
            .entries
            .iter()
            .map(|entry| entry.values.len())
            .sum();
        assert!(seeded > super::ffmetadata::MAX_FFMETADATA_ENTRIES, "the seed is over the limit");

        let error =
            super::export_ffmetadata(&input).expect_err("an export above the entry limit fails");
        let message = format!("{error:#}");
        assert!(
            message.contains(&format!("{seeded} entries")),
            "the error names the entry count: {message}"
        );
        assert!(
            message.contains(&super::ffmetadata::MAX_FFMETADATA_ENTRIES.to_string()),
            "the error names the entry limit: {message}"
        );
    }

    /// One rule canonicalizes every container family by its own contract.
    #[test]
    fn tag_name_rules_canonicalize_each_container() {
        let cases = [
            (TagNameRule::VorbisComment, "replaygain_track_gain", "REPLAYGAIN_TRACK_GAIN"),
            (TagNameRule::VorbisComment, "R128_TRACK_GAIN", "R128_TRACK_GAIN"),
            (TagNameRule::VorbisComment, "Title", "TITLE"),
            (TagNameRule::VorbisComment, "some custom name", "SOME CUSTOM NAME"),
            (TagNameRule::Id3FrameId, "tpe1", "TPE1"),
            (TagNameRule::Id3FrameId, "tit2", "TIT2"),
            (TagNameRule::Mp4Atom, "\u{a9}nam", "\u{a9}nam"),
            (TagNameRule::Mp4Atom, "\u{a9}ART", "\u{a9}ART"),
            (
                TagNameRule::Mp4Atom,
                "----:com.apple.iTunes:replaygain_track_gain",
                "----:com.apple.iTunes:replaygain_track_gain",
            ),
            (TagNameRule::MatroskaSimpleTag, "title", "TITLE"),
            (TagNameRule::MatroskaSimpleTag, "ReplayGain Track Gain", "REPLAYGAIN_TRACK_GAIN"),
            (TagNameRule::MatroskaSimpleTag, "replaygain_track_gain", "REPLAYGAIN_TRACK_GAIN"),
        ];
        for (rule, input, expected) in cases {
            assert_eq!(rule.canonical(input), expected, "{rule:?} canonicalizes {input:?}");
        }
    }

    /// Aliases that canonicalize to one name merge deterministically: first-seen
    /// entry order, emission-order values, duplicate values not repeated.
    #[test]
    fn tag_name_rules_merge_aliases_without_losing_values() {
        let payload = payload::TagPayload::from_pairs(vec![
            ("replaygain track gain".into(), "-7.20 dB".into()),
            ("REPLAYGAIN_TRACK_GAIN".into(), "-7.20 dB".into()),
            ("ReplayGain Track Gain".into(), "-1.00 dB".into()),
            ("artist".into(), "A".into()),
            ("ARTIST".into(), "B".into()),
        ]);
        let merged = TagNameRule::MatroskaSimpleTag.canonicalize(&payload);
        assert_eq!(merged.entries.len(), 2, "two canonical names: {merged:?}");
        assert_eq!(merged.entries[0].name, "REPLAYGAIN_TRACK_GAIN");
        assert_eq!(
            merged.entries[0].values,
            vec!["-7.20 dB".to_string(), "-1.00 dB".to_string()],
            "first-seen value order, duplicate value not repeated"
        );
        assert_eq!(merged.entries[1].name, "ARTIST");
        assert_eq!(merged.entries[1].values, vec!["A".to_string(), "B".to_string()]);
    }

    /// Every container writes canonical names, reports the write, and survives
    /// an export -> apply -> export round trip.
    #[tokio::test]
    async fn strict_names_round_trip_through_export_and_apply_for_every_container() {
        type Case<'a> = (
            &'a str,
            &'a str,
            fn(&std::path::Path),
            Vec<(&'a str, &'a str)>,
            &'a str,
            &'a [&'a str],
        );
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        // (label, extension, fixture, mixed-case aliases, canonical name, merged values)
        let cases: [Case<'_>; 4] = [
            (
                "vorbis",
                "flac",
                testutil::write_silent_flac,
                vec![
                    ("replaygain_track_gain", "-7.20 dB"),
                    ("REPLAYGAIN_TRACK_GAIN", "-7.20 dB"),
                    ("ReplayGain_Track_Gain", "-1.00 dB"),
                ],
                "REPLAYGAIN_TRACK_GAIN",
                &["-7.20 dB", "-1.00 dB"],
            ),
            (
                "id3",
                "mp3",
                testutil::write_silent_mp3,
                vec![("tpe1", "A"), ("TPE1", "A"), ("Tpe1", "B")],
                "TPE1",
                &["A", "B"],
            ),
            (
                "mp4",
                "m4a",
                testutil::write_silent_m4a,
                vec![("\u{a9}ART", "A"), ("\u{a9}ART", "A"), ("\u{a9}ART", "B")],
                "\u{a9}ART",
                &["A", "B"],
            ),
            (
                "matroska",
                "mkv",
                testutil::write_silent_mkv,
                vec![
                    ("replaygain track gain", "-7.20 dB"),
                    ("REPLAYGAIN_TRACK_GAIN", "-7.20 dB"),
                    ("ReplayGain Track Gain", "-1.00 dB"),
                ],
                "REPLAYGAIN_TRACK_GAIN",
                &["-7.20 dB", "-1.00 dB"],
            ),
        ];

        for (label, extension, make_fixture, aliases, canonical, expected) in cases {
            let input = dir.path().join(format!("{label}.{extension}"));
            make_fixture(&input);
            let payload = payload::TagPayload::from_pairs(
                aliases
                    .into_iter()
                    .map(|(name, value)| (name.to_owned(), value.to_owned()))
                    .collect(),
            );
            let report = run_media_tag_edit(
                MediaTagEditOptions { input: input.clone(), payload, ..Default::default() },
                &[],
            )
            .await
            .unwrap_or_else(|error| panic!("{label}: write failed: {error:#}"));
            assert_eq!(report.written, expected.len(), "{label}: every value is written");
            assert_eq!(report.repeated, vec![canonical.to_owned()], "{label}: repeats reported");
            assert!(report.joined.is_empty(), "{label}: no container joins by default");
            assert!(report.dropped.is_empty(), "{label}: no value is dropped");

            let read_back = super::read_tag_payload(&input).expect("read back");
            assert!(
                read_back.entries.iter().any(|entry| entry.name == canonical),
                "{label}: on-disk spelling is exactly {canonical}: {read_back:?}"
            );
            let values = read_back
                .get_canonical(canonical)
                .unwrap_or_else(|| panic!("{label}: {canonical} missing: {read_back:?}"));
            assert_eq!(values, expected, "{label}: container holds the merged aliases");

            let first = super::export_ffmetadata(&input).expect("export").document;
            let pairs = super::ffmetadata::parse_global_only(&first).expect("parse export");
            assert!(
                pairs.iter().any(|(name, _)| name == canonical),
                "{label}: export carries canonical {canonical}: {first}"
            );

            let reapplied = payload::TagPayload::from_pairs(pairs);
            run_media_tag_edit(
                MediaTagEditOptions {
                    input: input.clone(),
                    payload: reapplied,
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap_or_else(|error| panic!("{label}: reapply failed: {error:#}"));
            let second = super::export_ffmetadata(&input).expect("re-export").document;
            assert_eq!(first, second, "{label}: export -> apply -> export is stable");
        }
    }

    #[test]
    fn tag_name_policy_parses_displays_and_rejects_unknown_values() {
        assert_eq!("strict".parse::<TagNamePolicy>().unwrap(), TagNamePolicy::Strict);
        assert_eq!("preserve".parse::<TagNamePolicy>().unwrap(), TagNamePolicy::Preserve);
        assert_eq!(" STRICT ".parse::<TagNamePolicy>().unwrap(), TagNamePolicy::Strict);
        assert_eq!(TagNamePolicy::Strict.to_string(), "strict");
        assert_eq!(TagNamePolicy::Preserve.to_string(), "preserve");

        let err = "AlBUm".parse::<TagNamePolicy>().unwrap_err();
        assert!(
            err.contains("strict") && err.contains("preserve"),
            "rejection names the accepted values: {err}"
        );
        assert!(err.contains("album"), "rejection names the bad value: {err}");
    }

    #[tokio::test]
    async fn existing_cover_art_is_preserved_when_no_new_cover_art_is_produced() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let input = dir.path().join("in.flac");
        testutil::write_silent_flac(&input);

        cover_art::write(&input, &[cover_art::CoverImage::front_png(b"png-bytes")])
            .expect("seed cover art");

        let payload =
            payload::TagPayload::from_pairs(vec![("ARTIST".to_string(), "X".to_string())]);
        run_media_tag_edit(
            MediaTagEditOptions { input: input.clone(), payload, ..Default::default() },
            &[],
        )
        .await
        .expect("writer");

        assert_eq!(
            cover_art::read_front(&input).expect("read cover art"),
            Some(b"png-bytes".to_vec()),
            "empty cover-art input means no cover-art mutation"
        );
    }

    /// Proves the tagger-to-writer hand-off preserves list-valued tags.
    ///
    /// The tagger emits repeated ffmetadata keys for multi-value tags; the
    /// payload conversion keeps them as typed list values, and the writer
    /// stores every value in the container.
    #[tokio::test]
    async fn the_tagger_hands_lists_to_the_writer_and_the_written_file_keeps_them() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let input = dir.path().join("in.flac");
        testutil::write_silent_flac(&input);

        let ffmetadata_pairs = vec![
            ("ARTIST".to_string(), "Sonny Rollins".to_string()),
            ("ARTIST".to_string(), "Sonny Stitt".to_string()),
            ("GENRE".to_string(), "Jazz".to_string()),
            ("GENRE".to_string(), "Bebop".to_string()),
        ];
        let payload = payload::TagPayload::from_pairs(ffmetadata_pairs);
        assert_eq!(
            payload.get("ARTIST").map(<[String]>::len),
            Some(2),
            "tagger must emit every artist value as a list element"
        );

        run_media_tag_edit(
            MediaTagEditOptions {
                input: input.clone(),
                payload: payload.clone(),
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("writer");

        let written = vorbis::read(&input).expect("read");
        assert_eq!(
            written.get("ARTIST"),
            payload.get("ARTIST"),
            "what the tagger emitted must be what the container holds"
        );
        assert_eq!(written.get("GENRE"), payload.get("GENRE"));
    }

    /// The report a real write returns survives the step-output JSON round trip.
    ///
    /// `counts_survive_the_captured_report_json_round_trip` in `report.rs`
    /// builds its report by hand, so it cannot catch a field no backend ever
    /// fills. This drives a real multi-value FLAC write and round-trips the
    /// returned report instead.
    #[tokio::test]
    async fn a_real_write_report_round_trips_through_its_captured_json() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let input = dir.path().join("in.flac");
        testutil::write_silent_flac(&input);
        let payload = payload::TagPayload::from_pairs(vec![
            ("ARTIST".to_string(), "Sonny Rollins".to_string()),
            ("ARTIST".to_string(), "Sonny Stitt".to_string()),
        ]);

        let report =
            run_media_tag_edit(MediaTagEditOptions { input, payload, ..Default::default() }, &[])
                .await
                .expect("writer");
        assert_eq!(report.repeated, vec!["ARTIST".to_string()]);
        assert_eq!(report.written, 2, "Vorbis stores each value as its own entry");

        let captured = serde_json::to_vec(&report).expect("serialize the captured report");
        let read_back: super::report::TagEditReport =
            serde_json::from_slice(&captured).expect("read the captured report back");
        assert_eq!(read_back, report, "the step output must round-trip faithfully");
    }

    /// I9: the export -> apply-ffmetadata chain preserves multi-value tags.
    /// The real ffmetadata export/apply code runs, and apply canonicalizes names
    /// with the same rule as export, so no text rewrite is needed in between.
    #[tokio::test]
    async fn i9_rsgain_tag_chain_preserves_multi_value_tags_end_to_end() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");

        // Source media with multi-value tags that must survive the chain.
        let source = dir.path().join("source.flac");
        testutil::write_silent_flac(&source);
        let source_payload = payload::TagPayload::from_pairs(vec![
            ("ARTIST".to_string(), "Sonny Rollins".to_string()),
            ("ARTIST".to_string(), "Sonny Stitt".to_string()),
            ("GENRE".to_string(), "Jazz".to_string()),
            ("GENRE".to_string(), "Bebop".to_string()),
            ("ENGINEER".to_string(), "Alice".to_string()),
            ("ENGINEER".to_string(), "Bob".to_string()),
            ("TITLE".to_string(), "Eternal Triangle".to_string()),
        ]);
        run_media_tag_edit(
            MediaTagEditOptions {
                input: source.clone(),
                payload: source_payload.clone(),
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("write source tags");

        // rsgain-tagged extracted audio (analysis output carries ReplayGain tags).
        let rsgain_output = dir.path().join("rsgain.flac");
        testutil::write_silent_flac(&rsgain_output);
        let rg_payload = payload::TagPayload::from_pairs(vec![
            ("REPLAYGAIN_TRACK_GAIN".to_string(), "-7.20 dB".to_string()),
            ("REPLAYGAIN_TRACK_PEAK".to_string(), "0.987654".to_string()),
            ("R128_TRACK_GAIN".to_string(), "123".to_string()),
        ]);
        run_media_tag_edit(
            MediaTagEditOptions {
                input: rsgain_output.clone(),
                payload: rg_payload,
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("write replaygain tags");

        // Export (media-tag-edit export_ffmetadata).
        let exported =
            super::export_ffmetadata(&rsgain_output).expect("export ffmetadata").document;

        // Apply the exported document. Names are already canonical (uppercase
        // Vorbis comment names), so no manual case rewriting is needed: apply
        // canonicalizes with the same rule as export.
        let rewritten = exported;

        // Apply merged ffmetadata to the source (media-tag-edit apply_ffmetadata logic).
        let existing = super::read_tag_payload(&source).expect("read source");
        let existing_pairs: Vec<(String, String)> = existing
            .entries
            .iter()
            .flat_map(|entry| entry.values.iter().map(move |v| (entry.name.clone(), v.clone())))
            .collect();
        let mut generated =
            super::ffmetadata::parse_global_only(&rewritten).expect("parse rewritten");
        let extra = super::ffmetadata::parse_global_only(
            ";FFMETADATA1\nreplaygain_reference_loudness=89.0 dB\n",
        )
        .expect("parse extra");
        generated.extend(extra);
        let merged = super::ffmetadata::merge_maps(existing_pairs, generated);
        let merged_payload = payload::TagPayload::from_pairs(merged);

        run_media_tag_edit(
            MediaTagEditOptions {
                input: source.clone(),
                payload: merged_payload,
                ..Default::default()
            },
            &[],
        )
        .await
        .expect("apply merged ffmetadata");

        // Read back with our own reader and compare against lists.
        let written = super::read_tag_payload(&source).expect("read back");
        assert_eq!(
            written.get("ARTIST"),
            Some(&["Sonny Rollins".to_string(), "Sonny Stitt".to_string()][..]),
            "artist list must survive"
        );
        assert_eq!(
            written.get("GENRE"),
            Some(&["Jazz".to_string(), "Bebop".to_string()][..]),
            "genre list must survive"
        );
        assert_eq!(
            written.get("ENGINEER"),
            Some(&["Alice".to_string(), "Bob".to_string()][..]),
            "engineer list must survive"
        );
        assert_eq!(written.get("TITLE"), Some(&["Eternal Triangle".to_string()][..]));
        assert_eq!(written.get("REPLAYGAIN_TRACK_GAIN"), Some(&["-7.20 dB".to_string()][..]));
        assert_eq!(written.get("REPLAYGAIN_TRACK_PEAK"), Some(&["0.987654".to_string()][..]));
        assert_eq!(written.get("R128_TRACK_GAIN"), Some(&["123".to_string()][..]));
        assert_eq!(
            written.get("REPLAYGAIN_REFERENCE_LOUDNESS"),
            Some(&["89.0 dB".to_string()][..])
        );
    }

    /// The export action's captured report counts the entries it wrote, so a
    /// reader of the step output never sees a placeholder zero.
    #[tokio::test]
    async fn export_action_reports_the_entries_it_wrote() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let sandbox = dir.path();
        let input = sandbox.join("input/content.flac");
        std::fs::create_dir_all(input.parent().expect("input parent")).expect("input dir");
        testutil::write_silent_flac(&input);
        let seeded = payload::TagPayload::from_pairs(vec![
            ("ARTIST".into(), "Sonny Rollins".into()),
            ("ARTIST".into(), "Sonny Stitt".into()),
            ("TITLE".into(), "Eternal Triangle".into()),
        ]);
        vorbis::write(&input, &seeded, &super::DeleteTags::default()).expect("seed tags");
        let expected: usize = super::read_tag_payload(&input)
            .expect("read seeded tags")
            .entries
            .iter()
            .map(|entry| entry.values.len())
            .sum();
        assert!(expected >= 3, "the seed wrote at least its three values: {expected}");

        let args = mediapm_cli::InternalMediaTagEditArgs {
            sandbox: Some(sandbox.display().to_string()),
            input_content: Some("input/content.flac".to_string()),
            cover_art_content: None,
            action: Some("export_ffmetadata".to_string()),
            ffmetadata_content: None,
            metadata: None,
            input: None,
            payload: None,
            ffmetadata: None,
            output: None,
            export: false,
            tag_name_policy: "strict".to_string(),
            delete_tags: None,
            delete_stream_tags: None,
        };
        crate::builtins::cli::run_media_tag_edit_sandbox(&args).await.expect("export runs");

        let report_json = std::fs::read_to_string(sandbox.join("output/report.json"))
            .expect("the export writes a report");
        let report: super::report::TagEditReport =
            serde_json::from_str(&report_json).expect("the report is readable JSON");
        let document = std::fs::read_to_string(sandbox.join("output/tagged"))
            .expect("the export writes its document");
        let exported = super::ffmetadata::parse_global_only(&document).expect("parse export");
        assert_eq!(
            report.written, expected,
            "every (key, value) entry was exported, not a placeholder zero: {report_json}"
        );
        assert_eq!(report.written, exported.len(), "the report counts what the document holds");
    }
}

#[cfg(test)]
mod delete_tags_tests {
    use super::{DeleteStreamTags, DeleteTags, TagName};

    #[test]
    fn delete_tags_parses_all_and_names_and_rejects_exclusions() {
        let all = DeleteTags::parse("all").expect("all");
        assert!(all.all);
        assert!(all.matches("DATE"));
        assert!(all.matches("anything"));

        let names = DeleteTags::parse("encoder,DATE").expect("names");
        assert!(!names.all);
        assert!(names.matches("encoder"));
        assert!(names.matches("ENCODER"));
        assert!(names.matches("date"));
        assert!(!names.matches("album"));

        let err = DeleteTags::parse("all,-date").expect_err("exclusion has no meaning here");
        let msg = err.to_string();
        assert!(
            msg.contains("all") || msg.contains("-date") || msg.contains("exclusion"),
            "rejection names the problem: {msg}"
        );

        let err = DeleteTags::parse("-date").expect_err("exclusion rejected");
        assert!(err.to_string().contains("-date") || err.to_string().contains("exclusion"));

        let err = DeleteTags::parse("").expect_err("empty rejected");
        assert_ne!(err.to_string(), "");
    }

    #[test]
    fn delete_stream_tags_parses_all_and_names_and_rejects_exclusions() {
        let all = DeleteStreamTags::parse("all").expect("all");
        assert!(all.all);
        assert!(all.matches("title"));

        let names = DeleteStreamTags::parse("title,encoder").expect("names");
        assert!(!names.all);
        assert!(names.matches("TITLE"));
        assert!(!names.matches("album"));

        let err = DeleteStreamTags::parse("all,-title").expect_err("exclusion rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("exclusion") || msg.contains("-title") || msg.contains("all"),
            "message: {msg}"
        );
    }

    #[test]
    fn tag_name_parses_known_and_passthrough_tokens() {
        // "title" is a known tagger key when the media-tagger feature is enabled.
        let name = TagName::parse_token("title").expect("token");
        assert!(name.as_str().eq_ignore_ascii_case("title"));

        let passthrough = TagName::parse_token("SOMETHING_CUSTOM").expect("passthrough");
        assert_eq!(passthrough.as_str(), "SOMETHING_CUSTOM");
    }

    #[test]
    fn delete_tags_dynamic_performer_key_matches_itself() {
        // `performer:guitar` belongs to the dynamic performer family; it must
        // stay a passthrough so exact-name deletion still matches the real key.
        let name = TagName::parse_token("performer:guitar").expect("token");
        assert_eq!(name.as_str(), "performer:guitar");

        let names = DeleteTags::parse("performer:guitar").expect("dynamic performer key");
        assert!(names.matches("performer:guitar"));
        assert!(!names.matches("performer:piano"));
    }

    #[tokio::test]
    async fn delete_stream_tags_is_rejected_for_non_matroska_container() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let input = dir.path().join("in.flac");
        super::testutil::write_silent_flac(&input);

        let err = super::run_media_tag_edit(
            super::MediaTagEditOptions {
                input,
                delete_stream_tags: DeleteStreamTags::parse("all").expect("parse"),
                ..Default::default()
            },
            &[],
        )
        .await
        .expect_err("per-stream delete must fail on non-matroska");
        let msg = err.to_string();
        assert!(
            msg.contains("delete_stream_tags") && msg.contains("Matroska"),
            "error must name the option and the limitation: {msg}"
        );
    }
}

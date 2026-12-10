//! Typed tag-key vocabulary and `write_tags` selection for the media-tagger.
//!
//! Every global tag the tagger can emit has exactly one [`TagKey`] variant. Emission
//! is filtered through [`WriteTags`]; a `match` on `TagKey` is exhaustive so a new
//! tag cannot be added without a vocabulary entry.

use std::collections::BTreeSet;
use std::fmt;

use anyhow::{Context, bail};

/// One emitted global tag key.
///
/// Relation tags are individual variants. `coverart_*` link tags are handled by
/// `write_images` (Task 5), not here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TagKey {
    // Core (always-emitted candidates, filtered by WriteTags)
    Title,
    MusicbrainzRecordingId,
    Artist,
    /// Picard `artists` (multi-value): individual track artist names from recording artist credits.
    /// (`mbjson.py artist_credit_to_metadata: m['artists'].append(artist['name'])`)
    Artists,
    OriginalDate,
    /// Picard `originalyear`: year component of originaldate.
    /// (`mbjson.py release_group_to_metadata: m['originalyear'] = m['originaldate'][:4]`)
    OriginalYear,
    Isrc,
    Album,
    /// Album sort-order title. Plan R24/Task 10 names this key; no
    /// `albumsort` mapping exists in vendored Picard 3.0.4 mbjson.py and no
    /// MusicBrainz payload field is mapped to it by this codebase.
    AlbumSort,
    MusicbrainzAlbumId,
    /// MusicBrainz original-release (album) MBID. Plan R24/Task 12 names this key.
    MusicbrainzOriginalAlbumId,
    Date,
    Barcode,
    ReleaseCountry,
    Label,
    CatalogNumber,
    MusicbrainzReleaseGroupId,
    ReleaseGroup,
    AlbumArtist,
    MusicbrainzTrackId,
    /// MusicBrainz release-track MBID (same track.id value as `MusicbrainzTrackId`);
    /// named by plan R24/Task 10. Picard 3.0.4 emits this value as `musicbrainz_trackid`
    /// (scripts/picard-parity/vendored/picard/mbjson.py:814).
    MusicbrainzReleaseTrackId,
    TrackNumber,
    DiscNumber,
    /// Picard `discsubtitle`: medium title for the disc containing the track.
    /// (mbjson.py _MEDIUM_TO_METADATA: 'title' -> 'discsubtitle')
    DiscSubtitle,
    TrackTotal,
    TotalTracks,
    DiscTotal,
    TotalDiscs,
    /// Combined track length for the matched medium, in milliseconds (sum of
    /// `track.length` values when all are present). Plan R24 names this key as
    /// `combinedlength`; Picard 3.0.4 vendored mbjson.py defines `~length` as the
    /// per-track length (mbjson.py:824,869) and no `combinedlength` key.
    CombinedLength,
    /// `~rating`
    Rating,
    MusicbrainzCollectionId,
    /// `~usertags`
    UserTags,
    Genre,
    // Extended (aliases/extra tags requiring extended fetch data)
    AlbumArtistSort,
    ArtistSort,
    ArtistCredit,
    AlbumArtistCredit,
    ReleaseStatus,
    ReleaseType,
    SecondaryReleaseType,
    PrimaryReleaseType,
    MusicbrainzArtistId,
    MusicbrainzAlbumArtistId,
    /// MusicBrainz original-artist MBID. Plan R24/Task 12 names this key.
    MusicbrainzOriginalArtistId,
    RecordingTitle,
    RecordingComment,
    ReleaseComment,
    ReleaseGroupComment,
    ReleaseLanguage,
    Script,
    ReleaseAnnotation,
    RecordingAnnotation,
    ReleaseDate,
    Media,
    Asin,
    // Work (recording->work relationship; requires work-rels)
    /// Picard `musicbrainz_workid` (mbjson.py work_to_metadata:873).
    MusicbrainzWorkId,
    /// Picard `work` title (mbjson.py work_to_metadata:885-886).
    Work,
    /// Picard `language` (work lyrics language; mbjson.py work_to_metadata:878-885).
    Language,
    /// Picard `~iswc` (mbjson.py add_iswcs_to_metadata:1031-1033).
    Iswc,
    /// Picard `~workcomment` (mbjson.py work_to_metadata:886-887).
    WorkComment,
    // Relations
    Composer,
    Lyricist,
    Writer,
    Arranger,
    Producer,
    Remixer,
    Conductor,
    Mixer,
    Engineer,
    DjMixer,
    Director,
    /// Dynamic Picard `performer:<attributes>` family (`mbjson.py:238-241`). The
    /// suffix comes from relation attributes; render the full key with
    /// [`TagKey::performer_key`].
    Performer,
    /// Picard `composersort` companion of a composer relation (`mbjson.py:264-266`).
    ComposerSort,
    /// Picard `musicbrainz_composerid` companion of a composer relation (`mbjson.py:264-266`).
    MusicbrainzComposerId,
    /// Picard `~lyricistsort` companion of a lyricist relation (`mbjson.py:267-268`).
    LyricistSort,
    /// Picard `~writersort` companion of a writer relation (`mbjson.py:269-270`).
    WriterSort,
}

impl TagKey {
    /// All tag keys in declaration order.
    pub const ALL: &'static [TagKey] = &[
        TagKey::Title,
        TagKey::MusicbrainzRecordingId,
        TagKey::Artist,
        TagKey::Artists,
        TagKey::OriginalDate,
        TagKey::OriginalYear,
        TagKey::Isrc,
        TagKey::Album,
        TagKey::AlbumSort,
        TagKey::MusicbrainzAlbumId,
        TagKey::MusicbrainzOriginalAlbumId,
        TagKey::Date,
        TagKey::Barcode,
        TagKey::ReleaseCountry,
        TagKey::Label,
        TagKey::CatalogNumber,
        TagKey::MusicbrainzReleaseGroupId,
        TagKey::ReleaseGroup,
        TagKey::AlbumArtist,
        TagKey::MusicbrainzTrackId,
        TagKey::MusicbrainzReleaseTrackId,
        TagKey::TrackNumber,
        TagKey::DiscNumber,
        TagKey::DiscSubtitle,
        TagKey::TrackTotal,
        TagKey::TotalTracks,
        TagKey::DiscTotal,
        TagKey::TotalDiscs,
        TagKey::CombinedLength,
        TagKey::Rating,
        TagKey::MusicbrainzCollectionId,
        TagKey::UserTags,
        TagKey::Genre,
        TagKey::AlbumArtistSort,
        TagKey::ArtistSort,
        TagKey::ArtistCredit,
        TagKey::AlbumArtistCredit,
        TagKey::ReleaseStatus,
        TagKey::ReleaseType,
        TagKey::SecondaryReleaseType,
        TagKey::PrimaryReleaseType,
        TagKey::MusicbrainzArtistId,
        TagKey::MusicbrainzAlbumArtistId,
        TagKey::MusicbrainzOriginalArtistId,
        TagKey::RecordingTitle,
        TagKey::RecordingComment,
        TagKey::ReleaseComment,
        TagKey::ReleaseGroupComment,
        TagKey::ReleaseLanguage,
        TagKey::Script,
        TagKey::ReleaseAnnotation,
        TagKey::RecordingAnnotation,
        TagKey::ReleaseDate,
        TagKey::Media,
        TagKey::Asin,
        TagKey::MusicbrainzWorkId,
        TagKey::Work,
        TagKey::Language,
        TagKey::Iswc,
        TagKey::WorkComment,
        TagKey::Composer,
        TagKey::Lyricist,
        TagKey::Writer,
        TagKey::Arranger,
        TagKey::Producer,
        TagKey::Remixer,
        TagKey::Conductor,
        TagKey::Mixer,
        TagKey::Engineer,
        TagKey::DjMixer,
        TagKey::Director,
        TagKey::Performer,
        TagKey::ComposerSort,
        TagKey::MusicbrainzComposerId,
        TagKey::LyricistSort,
        TagKey::WriterSort,
    ];

    /// Parses a tag key token (case-insensitive where appropriate; we match the exact ffmetadata key strings).
    #[must_use]
    pub fn from_token(token: &str) -> Option<TagKey> {
        match token {
            "title" => Some(TagKey::Title),
            "musicbrainz_recordingid" => Some(TagKey::MusicbrainzRecordingId),
            "artist" => Some(TagKey::Artist),
            "artists" => Some(TagKey::Artists),
            "originaldate" => Some(TagKey::OriginalDate),
            "originalyear" => Some(TagKey::OriginalYear),
            "isrc" => Some(TagKey::Isrc),
            "album" => Some(TagKey::Album),
            "albumsort" => Some(TagKey::AlbumSort),
            "musicbrainz_albumid" => Some(TagKey::MusicbrainzAlbumId),
            "musicbrainz_originalalbumid" => Some(TagKey::MusicbrainzOriginalAlbumId),
            "date" => Some(TagKey::Date),
            "barcode" => Some(TagKey::Barcode),
            "releasecountry" => Some(TagKey::ReleaseCountry),
            "label" => Some(TagKey::Label),
            "catalognumber" => Some(TagKey::CatalogNumber),
            "musicbrainz_releasegroupid" => Some(TagKey::MusicbrainzReleaseGroupId),
            "releasegroup" => Some(TagKey::ReleaseGroup),
            "albumartist" => Some(TagKey::AlbumArtist),
            "musicbrainz_trackid" => Some(TagKey::MusicbrainzTrackId),
            "musicbrainz_releasetrackid" => Some(TagKey::MusicbrainzReleaseTrackId),
            "tracknumber" => Some(TagKey::TrackNumber),
            "discnumber" => Some(TagKey::DiscNumber),
            "discsubtitle" => Some(TagKey::DiscSubtitle),
            "tracktotal" => Some(TagKey::TrackTotal),
            "totaltracks" => Some(TagKey::TotalTracks),
            "disctotal" => Some(TagKey::DiscTotal),
            "totaldiscs" => Some(TagKey::TotalDiscs),
            "combinedlength" => Some(TagKey::CombinedLength),
            "~rating" => Some(TagKey::Rating),
            "musicbrainz_collectionid" => Some(TagKey::MusicbrainzCollectionId),
            "~usertags" => Some(TagKey::UserTags),
            "genre" => Some(TagKey::Genre),
            "albumartistsort" => Some(TagKey::AlbumArtistSort),
            "artistsort" => Some(TagKey::ArtistSort),
            "artistcredit" => Some(TagKey::ArtistCredit),
            "albumartistcredit" => Some(TagKey::AlbumArtistCredit),
            "releasestatus" => Some(TagKey::ReleaseStatus),
            "releasetype" => Some(TagKey::ReleaseType),
            "secondaryreleasetype" => Some(TagKey::SecondaryReleaseType),
            "primaryreleasetype" => Some(TagKey::PrimaryReleaseType),
            "musicbrainz_artistid" => Some(TagKey::MusicbrainzArtistId),
            "musicbrainz_albumartistid" => Some(TagKey::MusicbrainzAlbumArtistId),
            "musicbrainz_originalartistid" => Some(TagKey::MusicbrainzOriginalArtistId),
            "recordingtitle" => Some(TagKey::RecordingTitle),
            "recordingcomment" => Some(TagKey::RecordingComment),
            "releasecomment" => Some(TagKey::ReleaseComment),
            "releasegroupcomment" => Some(TagKey::ReleaseGroupComment),
            "releaselanguage" => Some(TagKey::ReleaseLanguage),
            "script" => Some(TagKey::Script),
            "releaseannotation" => Some(TagKey::ReleaseAnnotation),
            "recordingannotation" => Some(TagKey::RecordingAnnotation),
            "releasedate" => Some(TagKey::ReleaseDate),
            "media" => Some(TagKey::Media),
            "asin" => Some(TagKey::Asin),
            "musicbrainz_workid" => Some(TagKey::MusicbrainzWorkId),
            "work" => Some(TagKey::Work),
            "language" => Some(TagKey::Language),
            "~iswc" => Some(TagKey::Iswc),
            "~workcomment" => Some(TagKey::WorkComment),
            "composer" => Some(TagKey::Composer),
            "lyricist" => Some(TagKey::Lyricist),
            "writer" => Some(TagKey::Writer),
            "arranger" => Some(TagKey::Arranger),
            "producer" => Some(TagKey::Producer),
            "remixer" => Some(TagKey::Remixer),
            "conductor" => Some(TagKey::Conductor),
            "mixer" => Some(TagKey::Mixer),
            "engineer" => Some(TagKey::Engineer),
            "djmixer" => Some(TagKey::DjMixer),
            "director" => Some(TagKey::Director),
            "composersort" => Some(TagKey::ComposerSort),
            "musicbrainz_composerid" => Some(TagKey::MusicbrainzComposerId),
            "~lyricistsort" => Some(TagKey::LyricistSort),
            "~writersort" => Some(TagKey::WriterSort),
            token if token == "performer" || token.starts_with("performer:") => {
                Some(TagKey::Performer)
            }
            _ => None,
        }
    }

    /// Renders the dynamic Picard performer key for one attribute suffix.
    ///
    /// The suffix is Picard's `_parse_attributes` result (`mbjson.py:188-210`), so
    /// `guitar` becomes `performer:guitar` and an empty suffix keeps Picard's
    /// literal trailing colon (`performer:`).
    #[must_use]
    pub fn performer_key(suffix: &str) -> String {
        format!("{}:{suffix}", TagKey::Performer.as_str())
    }

    /// Returns the ffmetadata tag key string for this variant.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            TagKey::Title => "title",
            TagKey::MusicbrainzRecordingId => "musicbrainz_recordingid",
            TagKey::Artist => "artist",
            TagKey::Artists => "artists",
            TagKey::OriginalDate => "originaldate",
            TagKey::OriginalYear => "originalyear",
            TagKey::Isrc => "isrc",
            TagKey::Album => "album",
            TagKey::AlbumSort => "albumsort",
            TagKey::MusicbrainzAlbumId => "musicbrainz_albumid",
            TagKey::MusicbrainzOriginalAlbumId => "musicbrainz_originalalbumid",
            TagKey::Date => "date",
            TagKey::Barcode => "barcode",
            TagKey::ReleaseCountry => "releasecountry",
            TagKey::Label => "label",
            TagKey::CatalogNumber => "catalognumber",
            TagKey::MusicbrainzReleaseGroupId => "musicbrainz_releasegroupid",
            TagKey::ReleaseGroup => "releasegroup",
            TagKey::AlbumArtist => "albumartist",
            TagKey::MusicbrainzTrackId => "musicbrainz_trackid",
            TagKey::MusicbrainzReleaseTrackId => "musicbrainz_releasetrackid",
            TagKey::TrackNumber => "tracknumber",
            TagKey::DiscNumber => "discnumber",
            TagKey::DiscSubtitle => "discsubtitle",
            TagKey::TrackTotal => "tracktotal",
            TagKey::TotalTracks => "totaltracks",
            TagKey::DiscTotal => "disctotal",
            TagKey::TotalDiscs => "totaldiscs",
            TagKey::CombinedLength => "combinedlength",
            TagKey::Rating => "~rating",
            TagKey::MusicbrainzCollectionId => "musicbrainz_collectionid",
            TagKey::UserTags => "~usertags",
            TagKey::Genre => "genre",
            TagKey::AlbumArtistSort => "albumartistsort",
            TagKey::ArtistSort => "artistsort",
            TagKey::ArtistCredit => "artistcredit",
            TagKey::AlbumArtistCredit => "albumartistcredit",
            TagKey::ReleaseStatus => "releasestatus",
            TagKey::ReleaseType => "releasetype",
            TagKey::SecondaryReleaseType => "secondaryreleasetype",
            TagKey::PrimaryReleaseType => "primaryreleasetype",
            TagKey::MusicbrainzArtistId => "musicbrainz_artistid",
            TagKey::MusicbrainzAlbumArtistId => "musicbrainz_albumartistid",
            TagKey::MusicbrainzOriginalArtistId => "musicbrainz_originalartistid",
            TagKey::RecordingTitle => "recordingtitle",
            TagKey::RecordingComment => "recordingcomment",
            TagKey::ReleaseComment => "releasecomment",
            TagKey::ReleaseGroupComment => "releasegroupcomment",
            TagKey::ReleaseLanguage => "releaselanguage",
            TagKey::Script => "script",
            TagKey::ReleaseAnnotation => "releaseannotation",
            TagKey::RecordingAnnotation => "recordingannotation",
            TagKey::ReleaseDate => "releasedate",
            TagKey::Media => "media",
            TagKey::Asin => "asin",
            TagKey::MusicbrainzWorkId => "musicbrainz_workid",
            TagKey::Work => "work",
            TagKey::Language => "language",
            TagKey::Iswc => "~iswc",
            TagKey::WorkComment => "~workcomment",
            TagKey::Composer => "composer",
            TagKey::Lyricist => "lyricist",
            TagKey::Writer => "writer",
            TagKey::Arranger => "arranger",
            TagKey::Producer => "producer",
            TagKey::Remixer => "remixer",
            TagKey::Conductor => "conductor",
            TagKey::Mixer => "mixer",
            TagKey::Engineer => "engineer",
            TagKey::DjMixer => "djmixer",
            TagKey::Director => "director",
            TagKey::Performer => "performer",
            TagKey::ComposerSort => "composersort",
            TagKey::MusicbrainzComposerId => "musicbrainz_composerid",
            TagKey::LyricistSort => "~lyricistsort",
            TagKey::WriterSort => "~writersort",
        }
    }

    /// Whether this tag is an "extended" Picard tag that requires annotation or
    /// release-group-level relation fetch data beyond the core recording/release payload.
    ///
    /// This match is exhaustive so a new variant cannot be added without deciding
    /// whether it needs extended fetches.
    #[must_use]
    pub fn needs_extended_fetch_data(self) -> bool {
        match self {
            TagKey::AlbumArtistSort
            | TagKey::ArtistSort
            | TagKey::ArtistCredit
            | TagKey::AlbumArtistCredit
            | TagKey::ReleaseStatus
            | TagKey::ReleaseType
            | TagKey::SecondaryReleaseType
            | TagKey::PrimaryReleaseType
            | TagKey::MusicbrainzArtistId
            | TagKey::MusicbrainzAlbumArtistId
            | TagKey::MusicbrainzOriginalArtistId
            | TagKey::RecordingTitle
            | TagKey::RecordingComment
            | TagKey::ReleaseComment
            | TagKey::ReleaseGroupComment
            | TagKey::ReleaseLanguage
            | TagKey::Script
            | TagKey::ReleaseAnnotation
            | TagKey::RecordingAnnotation
            | TagKey::ReleaseDate
            | TagKey::Media
            | TagKey::Asin => true,
            // Everything else does not need annotation/release-group-level extended fetch data.
            // Work-detail tags are fetched via work-rels/work-level-rels.
            // Relation tags are driven by track_ars/release_ars fetch shape, not this flag.
            TagKey::Title
            | TagKey::MusicbrainzRecordingId
            | TagKey::Artist
            | TagKey::Artists
            | TagKey::OriginalDate
            | TagKey::OriginalYear
            | TagKey::Isrc
            | TagKey::Album
            | TagKey::AlbumSort
            | TagKey::MusicbrainzAlbumId
            | TagKey::MusicbrainzOriginalAlbumId
            | TagKey::Date
            | TagKey::Barcode
            | TagKey::ReleaseCountry
            | TagKey::Label
            | TagKey::CatalogNumber
            | TagKey::MusicbrainzReleaseGroupId
            | TagKey::ReleaseGroup
            | TagKey::AlbumArtist
            | TagKey::MusicbrainzTrackId
            | TagKey::MusicbrainzReleaseTrackId
            | TagKey::TrackNumber
            | TagKey::DiscNumber
            | TagKey::DiscSubtitle
            | TagKey::TrackTotal
            | TagKey::TotalTracks
            | TagKey::DiscTotal
            | TagKey::TotalDiscs
            | TagKey::CombinedLength
            | TagKey::Rating
            | TagKey::MusicbrainzCollectionId
            | TagKey::UserTags
            | TagKey::Genre
            | TagKey::MusicbrainzWorkId
            | TagKey::Work
            | TagKey::Language
            | TagKey::Iswc
            | TagKey::WorkComment
            | TagKey::Composer
            | TagKey::Lyricist
            | TagKey::Writer
            | TagKey::Arranger
            | TagKey::Producer
            | TagKey::Remixer
            | TagKey::Conductor
            | TagKey::Mixer
            | TagKey::Engineer
            | TagKey::DjMixer
            | TagKey::Director
            | TagKey::Performer
            | TagKey::ComposerSort
            | TagKey::MusicbrainzComposerId
            | TagKey::LyricistSort
            | TagKey::WriterSort => false,
        }
    }

    /// Whether this tag needs recording work-relation data (`work-rels`).
    ///
    /// Work-detail tags come from the work object attached to a recording work
    /// relation (Picard `mbjson.work_to_metadata`, scripts/picard-parity/vendored/
    /// picard/mbjson.py:872-889). This is exhaustive so a new variant cannot be
    /// added without deciding whether it needs work fetch data.
    #[must_use]
    pub fn needs_work_fetch_data(self) -> bool {
        match self {
            TagKey::MusicbrainzWorkId
            | TagKey::Work
            | TagKey::Language
            | TagKey::Iswc
            | TagKey::WorkComment => true,
            TagKey::Title
            | TagKey::MusicbrainzRecordingId
            | TagKey::Artist
            | TagKey::Artists
            | TagKey::OriginalDate
            | TagKey::OriginalYear
            | TagKey::Isrc
            | TagKey::Album
            | TagKey::AlbumSort
            | TagKey::MusicbrainzAlbumId
            | TagKey::MusicbrainzOriginalAlbumId
            | TagKey::Date
            | TagKey::Barcode
            | TagKey::ReleaseCountry
            | TagKey::Label
            | TagKey::CatalogNumber
            | TagKey::MusicbrainzReleaseGroupId
            | TagKey::ReleaseGroup
            | TagKey::AlbumArtist
            | TagKey::MusicbrainzTrackId
            | TagKey::MusicbrainzReleaseTrackId
            | TagKey::TrackNumber
            | TagKey::DiscNumber
            | TagKey::DiscSubtitle
            | TagKey::TrackTotal
            | TagKey::TotalTracks
            | TagKey::DiscTotal
            | TagKey::TotalDiscs
            | TagKey::CombinedLength
            | TagKey::Rating
            | TagKey::MusicbrainzCollectionId
            | TagKey::UserTags
            | TagKey::Genre
            | TagKey::AlbumArtistSort
            | TagKey::ArtistSort
            | TagKey::ArtistCredit
            | TagKey::AlbumArtistCredit
            | TagKey::ReleaseStatus
            | TagKey::ReleaseType
            | TagKey::SecondaryReleaseType
            | TagKey::PrimaryReleaseType
            | TagKey::MusicbrainzArtistId
            | TagKey::MusicbrainzAlbumArtistId
            | TagKey::MusicbrainzOriginalArtistId
            | TagKey::RecordingTitle
            | TagKey::RecordingComment
            | TagKey::ReleaseComment
            | TagKey::ReleaseGroupComment
            | TagKey::ReleaseLanguage
            | TagKey::Script
            | TagKey::ReleaseAnnotation
            | TagKey::RecordingAnnotation
            | TagKey::ReleaseDate
            | TagKey::Media
            | TagKey::Asin
            | TagKey::Composer
            | TagKey::Lyricist
            | TagKey::Writer
            | TagKey::Arranger
            | TagKey::Producer
            | TagKey::Remixer
            | TagKey::Conductor
            | TagKey::Mixer
            | TagKey::Engineer
            | TagKey::DjMixer
            | TagKey::Director
            | TagKey::Performer
            | TagKey::ComposerSort
            | TagKey::MusicbrainzComposerId
            | TagKey::LyricistSort
            | TagKey::WriterSort => false,
        }
    }
}

impl fmt::Display for TagKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Selection policy for which tags to write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteTags {
    include_all: bool,
    include: BTreeSet<TagKey>,
    exclude: BTreeSet<TagKey>,
}

impl WriteTags {
    /// Parses a `write_tags` expression: `all`, `all,-name,...`, or `name,name,...`.
    ///
    /// # Errors
    ///
    /// Returns an error for unknown tokens or an empty resolution (e.g. `all,-all`).
    pub fn parse(input: &str) -> anyhow::Result<Self> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            bail!("write_tags must not be empty; use 'all' to write every tag");
        }
        let parts: Vec<&str> =
            trimmed.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
        if parts.is_empty() {
            bail!("write_tags must not be empty; use 'all' to write every tag");
        }
        let mut include_all = false;
        let mut include = BTreeSet::new();
        let mut exclude = BTreeSet::new();
        for part in parts {
            if part == "all" || part == "*" {
                include_all = true;
                continue;
            }
            if let Some(name) = part.strip_prefix('-').or_else(|| part.strip_prefix('!')) {
                let key = TagKey::from_token(name)
                    .with_context(|| format!("unknown write_tags exclusion token '{name}'"))?;
                exclude.insert(key);
                continue;
            }
            let key = TagKey::from_token(part)
                .with_context(|| format!("unknown write_tags token '{part}'"))?;
            include.insert(key);
        }
        if include_all && exclude.contains(&TagKey::Title) {
            // no-op: just checking; but better to detect if resolution becomes empty
        }
        // Check for empty resolution
        if include_all {
            // all except excluded; if excluded is ALL somehow? not possible, but check: if you exclude everything that's odd
            // But easier: compute
        } else if include.is_empty() {
            bail!("write_tags must include at least one tag or 'all'");
        }
        // Validate not empty resolution
        let mut any = false;
        for k in TagKey::ALL {
            if Self::writes_with(include_all, &include, &exclude, *k) {
                any = true;
                break;
            }
        }
        if !any {
            bail!("write_tags resolves to no tags (check your include/exclude list)");
        }
        Ok(Self { include_all, include, exclude })
    }

    fn writes_with(
        include_all: bool,
        include: &BTreeSet<TagKey>,
        exclude: &BTreeSet<TagKey>,
        key: TagKey,
    ) -> bool {
        if include_all { !exclude.contains(&key) } else { include.contains(&key) }
    }

    /// Returns true if this selection includes all tags by default (possibly with excludes).
    #[must_use]
    pub fn includes_all(&self) -> bool {
        self.include_all
    }

    /// Returns true if this tag key should be written.
    ///
    /// The match is exhaustive so adding a `TagKey` variant forces a conscious
    /// decision about write-tag filtering.
    #[must_use]
    pub fn writes(&self, key: TagKey) -> bool {
        let selected = Self::writes_with(self.include_all, &self.include, &self.exclude, key);
        match key {
            TagKey::Title
            | TagKey::MusicbrainzRecordingId
            | TagKey::Artist
            | TagKey::Artists
            | TagKey::OriginalDate
            | TagKey::OriginalYear
            | TagKey::Isrc
            | TagKey::Album
            | TagKey::AlbumSort
            | TagKey::MusicbrainzAlbumId
            | TagKey::MusicbrainzOriginalAlbumId
            | TagKey::Date
            | TagKey::Barcode
            | TagKey::ReleaseCountry
            | TagKey::Label
            | TagKey::CatalogNumber
            | TagKey::MusicbrainzReleaseGroupId
            | TagKey::ReleaseGroup
            | TagKey::AlbumArtist
            | TagKey::MusicbrainzTrackId
            | TagKey::MusicbrainzReleaseTrackId
            | TagKey::TrackNumber
            | TagKey::DiscNumber
            | TagKey::DiscSubtitle
            | TagKey::TrackTotal
            | TagKey::TotalTracks
            | TagKey::DiscTotal
            | TagKey::TotalDiscs
            | TagKey::CombinedLength
            | TagKey::Rating
            | TagKey::MusicbrainzCollectionId
            | TagKey::UserTags
            | TagKey::Genre
            | TagKey::AlbumArtistSort
            | TagKey::ArtistSort
            | TagKey::ArtistCredit
            | TagKey::AlbumArtistCredit
            | TagKey::ReleaseStatus
            | TagKey::ReleaseType
            | TagKey::SecondaryReleaseType
            | TagKey::PrimaryReleaseType
            | TagKey::MusicbrainzArtistId
            | TagKey::MusicbrainzAlbumArtistId
            | TagKey::MusicbrainzOriginalArtistId
            | TagKey::RecordingTitle
            | TagKey::RecordingComment
            | TagKey::ReleaseComment
            | TagKey::ReleaseGroupComment
            | TagKey::ReleaseLanguage
            | TagKey::Script
            | TagKey::ReleaseAnnotation
            | TagKey::RecordingAnnotation
            | TagKey::ReleaseDate
            | TagKey::Media
            | TagKey::Asin
            | TagKey::MusicbrainzWorkId
            | TagKey::Work
            | TagKey::Language
            | TagKey::Iswc
            | TagKey::WorkComment
            | TagKey::Composer
            | TagKey::Lyricist
            | TagKey::Writer
            | TagKey::Arranger
            | TagKey::Producer
            | TagKey::Remixer
            | TagKey::Conductor
            | TagKey::Mixer
            | TagKey::Engineer
            | TagKey::DjMixer
            | TagKey::Director
            | TagKey::Performer
            | TagKey::ComposerSort
            | TagKey::MusicbrainzComposerId
            | TagKey::LyricistSort
            | TagKey::WriterSort => selected,
        }
    }

    /// Returns true when any selected tag requires extended MusicBrainz fetch data
    /// (annotations / release-group-level relations) beyond the base payload.
    #[must_use]
    pub fn needs_extended_fetch(&self) -> bool {
        TagKey::ALL.iter().copied().any(|key| key.needs_extended_fetch_data() && self.writes(key))
    }

    /// Returns true when any selected tag requires work relation/detail data
    /// (`work-rels` / work object fields) beyond the base payload.
    #[must_use]
    pub fn needs_work_fetch(&self) -> bool {
        TagKey::ALL.iter().copied().any(|key| key.needs_work_fetch_data() && self.writes(key))
    }
}

impl Default for WriteTags {
    fn default() -> Self {
        // all
        WriteTags { include_all: true, include: BTreeSet::new(), exclude: BTreeSet::new() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_tags_parses_all_includes_and_excludes() {
        assert!(WriteTags::parse("all").expect("all").writes(TagKey::Date));
        let exclude = WriteTags::parse("all,-date").expect("all,-date");
        assert!(!exclude.writes(TagKey::Date));
        assert!(exclude.writes(TagKey::Album));
        let only = WriteTags::parse("title,album").expect("only");
        assert!(only.writes(TagKey::Album));
        assert!(!only.writes(TagKey::Date));
        let error = WriteTags::parse("all,-nope").expect_err("unknown token");
        assert!(error.to_string().contains("nope"));
        assert!(WriteTags::parse("all,-all").is_err(), "an empty resolution is rejected");
    }

    #[test]
    fn all_tag_keys_roundtrip_through_tokens() {
        for key in TagKey::ALL {
            let token = key.as_str();
            assert_eq!(TagKey::from_token(token), Some(*key), "token {token} should roundtrip");
        }
        // "all" is selected by default parse
        let all = WriteTags::parse("all").expect("all");
        for key in TagKey::ALL {
            assert!(all.writes(*key), "all should write {key}");
        }
    }

    #[test]
    fn picard_relation_companion_keys_are_in_the_vocabulary() {
        // Composer/lyricist/writer companion tags and the dynamic performer
        // family (scripts/picard-parity/vendored/picard/mbjson.py:224-271).
        for (token, expected) in [
            ("composersort", "composersort"),
            ("musicbrainz_composerid", "musicbrainz_composerid"),
            ("~lyricistsort", "~lyricistsort"),
            ("~writersort", "~writersort"),
        ] {
            let key = TagKey::from_token(token).unwrap_or_else(|| panic!("token {token}"));
            assert_eq!(key.as_str(), expected, "token {token}");
            let all = WriteTags::parse("all").expect("all");
            assert!(all.writes(key), "default write_tags should write {token}");
        }
        assert_eq!(
            TagKey::from_token("performer:guitar"),
            TagKey::from_token("performer"),
            "the dynamic performer suffix parses to the performer family"
        );
        assert!(TagKey::from_token("performer").is_some(), "performer family is in the vocabulary");
    }

    #[test]
    fn gap1_picard_keys_roundtrip_through_tokens() {
        // Audit GAP-1 (R24/Task 10/12): keys named by plan but previously absent
        // from TagKey/lookup. Picard 3.0.4 mbjson.py:814 defines the release-track
        // MBID as `musicbrainz_trackid` (node['id']); plan names it also as
        // `musicbrainz_releasetrackid`. Picard 3.0.4 mbjson.py:824,869 defines
        // per-track `~length` (m.length); plan names `combinedlength`.
        for (token, expected) in [
            ("musicbrainz_releasetrackid", TagKey::MusicbrainzReleaseTrackId),
            ("albumsort", TagKey::AlbumSort),
            ("musicbrainz_originalalbumid", TagKey::MusicbrainzOriginalAlbumId),
            ("musicbrainz_originalartistid", TagKey::MusicbrainzOriginalArtistId),
            ("combinedlength", TagKey::CombinedLength),
        ] {
            assert_eq!(TagKey::from_token(token), Some(expected), "token {token}");
            assert_eq!(expected.as_str(), token, "as_str for {token}");
            let all = WriteTags::parse("all").expect("all");
            assert!(all.writes(expected), "default write_tags should write {token}");
            let excluded = WriteTags::parse(&format!("all,-{token}")).expect("exclude");
            assert!(!excluded.writes(expected), "excluded token should not write {token}");
        }
    }
}

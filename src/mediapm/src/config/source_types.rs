//! Media source, step, tool, and metadata types for mediapm configuration.
//!
//! These types model the `media.<id>` entries in `mediapm.ncl` plus the
//! per-step tool taxonomy.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::de::Error as DeError;

use super::hierarchy_types::{deserialize_variant_selector_list, serialize_variant_selector_list};
use super::output_types::OutputVariantValue;

/// One media metadata value source declared under `media.<id>.metadata`.
///
/// Supports three forms:
/// - `"text"` literal values,
/// - object bindings that extract one key from one produced file variant,
/// - ordered fallback lists of literal/object candidates.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum MediaMetadataValue {
    /// Literal metadata text value.
    Literal(String),
    /// Variant-file metadata lookup binding.
    Variant(MediaMetadataVariantBinding),
    /// Ordered fallback candidates evaluated top-to-bottom until one
    /// resolves to a non-empty metadata string.
    Fallback(Vec<MediaMetadataValueCandidate>),
}

impl Default for MediaMetadataValue {
    fn default() -> Self {
        Self::Literal(String::new())
    }
}

/// One metadata value candidate entry used by fallback lists.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum MediaMetadataValueCandidate {
    /// Literal fallback metadata text.
    Literal(String),
    /// Variant-file metadata lookup fallback binding.
    Variant(MediaMetadataVariantBinding),
}

/// Variant-file metadata lookup binding for `media.<id>.metadata` values.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaMetadataVariantBinding {
    /// Variant key whose produced file bytes should be inspected.
    pub variant: String,
    /// Metadata key to extract from that variant file.
    pub metadata_key: String,
    /// Optional regex transform applied to the extracted metadata string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transform: Option<MediaMetadataRegexTransform>,
}

/// Regex-based metadata string transform for variant metadata bindings.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaMetadataRegexTransform {
    /// Regex pattern evaluated with full-match semantics.
    pub pattern: String,
    /// Replacement template applied when `pattern` matches.
    pub replacement: String,
}

/// Canonical `MusicBrainz` identifier (UUID, 8-4-4-4-12 lowercase hex).
///
/// The value is validated at deserialization so malformed identifiers fail at
/// the config boundary with the field name attached.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(transparent)]
pub struct Mbid(String);

impl Mbid {
    /// Returns the canonical MBID string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Parses and validates an MBID string.
    ///
    /// # Errors
    ///
    /// Returns a description of why the value is not a valid MBID.
    pub fn parse(value: &str) -> Result<Self, String> {
        let trimmed = value.trim();
        if !is_valid_mbid(trimmed) {
            return Err(format!(
                "invalid MusicBrainz identifier '{trimmed}': expected UUID in 8-4-4-4-12 hexadecimal form"
            ));
        }
        Ok(Self(trimmed.to_ascii_lowercase()))
    }
}

impl fmt::Display for Mbid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for Mbid {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl<'de> serde::Deserialize<'de> for Mbid {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(D::Error::custom)
    }
}

/// Returns whether `value` is a canonical UUID MBID (8-4-4-4-12 hex).
#[must_use]
fn is_valid_mbid(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().enumerate() {
        let is_hyphen_pos = matches!(index, 8 | 13 | 18 | 23);
        if is_hyphen_pos {
            if *byte != b'-' {
                return false;
            }
        } else if !byte.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

/// International Standard Recording Code (ISRC).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(transparent)]
pub struct Isrc(String);

impl Isrc {
    /// Returns the canonical ISRC string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Parses and validates an ISRC.
    ///
    /// # Errors
    ///
    /// Returns a description when the value is not a valid ISRC.
    pub fn parse(value: &str) -> Result<Self, String> {
        let trimmed = value.trim();
        let compact: String = trimmed.chars().filter(|c| *c != '-').collect();
        let chars: Vec<char> = compact.chars().collect();
        let valid = chars.len() == 12
            && chars[0..2].iter().all(char::is_ascii_alphabetic)
            && chars[2..5].iter().all(char::is_ascii_alphanumeric)
            && chars[5..12].iter().all(char::is_ascii_digit);
        if !valid {
            return Err(format!(
                "invalid ISRC '{trimmed}': expected 12 alphanumeric characters (CC-XXX-YY-NNNNN form)"
            ));
        }
        Ok(Self(compact.to_ascii_uppercase()))
    }
}

impl fmt::Display for Isrc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for Isrc {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(D::Error::custom)
    }
}

/// `MusicBrainz` disc ID.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(transparent)]
pub struct DiscId(String);

impl DiscId {
    /// Returns the canonical disc ID string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Parses and validates a `MusicBrainz` disc ID.
    ///
    /// # Errors
    ///
    /// Returns a description when the value is not a valid disc ID.
    pub fn parse(value: &str) -> Result<Self, String> {
        let trimmed = value.trim();
        let valid = (8..=28).contains(&trimmed.len())
            && trimmed.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
        if !valid {
            return Err(format!(
                "invalid discid '{trimmed}': expected 8-28 MusicBrainz disc ID characters"
            ));
        }
        Ok(Self(trimmed.to_string()))
    }
}

impl fmt::Display for DiscId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for DiscId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(D::Error::custom)
    }
}

/// International Standard Musical Work Code (ISWC).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(transparent)]
pub struct Iswc(String);

impl Iswc {
    /// Returns the canonical ISWC string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Parses and validates an ISWC.
    ///
    /// # Errors
    ///
    /// Returns a description when the value is not a valid ISWC.
    pub fn parse(value: &str) -> Result<Self, String> {
        let trimmed = value.trim();
        let compact: String = trimmed.chars().filter(|c| *c != '-' && *c != '.').collect();
        let chars: Vec<char> = compact.chars().collect();
        let valid = chars.len() == 11
            && (chars[0] == 'T' || chars[0] == 't')
            && chars[1..11].iter().all(char::is_ascii_digit);
        if !valid {
            return Err(format!("invalid ISWC '{trimmed}': expected T-NNN.NNN.NNN-C form"));
        }
        let digits: String = chars[1..11].iter().collect();
        let canonical =
            format!("T-{}.{}.{}-{}", &digits[0..3], &digits[3..6], &digits[6..9], &digits[9..10]);
        Ok(Self(canonical))
    }
}

impl fmt::Display for Iswc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for Iswc {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(D::Error::custom)
    }
}

/// Source-level `MusicBrainz` identity mode.
///
/// `explicit` requires at least one identifier in `identifiers`; `none` and
/// `acoustid` require that no identifier is set. The custom Deserialize on
/// [`MediaSourceSpec`] enforces those combinations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum MusicBrainzIdentityMode {
    /// No `MusicBrainz` identification.
    #[serde(rename = "none")]
    None,
    /// Identify through `AcoustID` (default).
    #[default]
    #[serde(rename = "acoustid")]
    AcoustId,
    /// Identify through explicit identifiers.
    #[serde(rename = "explicit")]
    Explicit,
}

impl MusicBrainzIdentityMode {
    /// Returns the canonical config spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::AcoustId => "acoustid",
            Self::Explicit => "explicit",
        }
    }
}

/// Release-selection policy for `musicbrainz_release_id`.
///
/// `auto` picks a release by Picard-style similarity from the recording
/// candidates; `none` disables release selection; an explicit MBID pins the
/// release. The default is `auto`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ReleaseChoice {
    /// Pick the best matching release automatically.
    #[default]
    Auto,
    /// Do not select a release.
    None,
    /// Pin to an explicit `MusicBrainz` release.
    Explicit(Mbid),
}

impl ReleaseChoice {
    /// Returns the explicit MBID, if this is a pinned release.
    #[must_use]
    pub fn as_explicit_mbid(&self) -> Option<&Mbid> {
        match self {
            Self::Explicit(mbid) => Some(mbid),
            Self::Auto | Self::None => Option::None,
        }
    }

    /// Returns `true` when the field is pinned to an explicit identifier.
    #[must_use]
    pub fn is_explicit(&self) -> bool {
        matches!(self, Self::Explicit(_))
    }

    /// Returns `true` when the selection is `auto`.
    #[must_use]
    pub fn is_auto(&self) -> bool {
        matches!(self, Self::Auto)
    }

    /// Returns the canonical config spelling.
    #[must_use]
    pub fn as_str(&self) -> String {
        match self {
            Self::Auto => "auto".to_string(),
            Self::None => "none".to_string(),
            Self::Explicit(mbid) => mbid.as_str().to_string(),
        }
    }
}

impl fmt::Display for ReleaseChoice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Auto => f.write_str("auto"),
            Self::None => f.write_str("none"),
            Self::Explicit(mbid) => f.write_str(mbid.as_str()),
        }
    }
}

impl std::str::FromStr for ReleaseChoice {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let trimmed = value.trim();
        let lower = trimmed.to_ascii_lowercase();
        if lower == "auto" {
            return Ok(Self::Auto);
        }
        if lower == "none" {
            return Ok(Self::None);
        }
        if let Ok(mbid) = Mbid::parse(trimmed) {
            return Ok(Self::Explicit(mbid));
        }
        Err(format!(
            "invalid musicbrainz_release_id '{trimmed}': expected \"auto\", \"none\", or a MusicBrainz UUID (8-4-4-4-12 hexadecimal form)"
        ))
    }
}

impl serde::Serialize for ReleaseChoice {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for ReleaseChoice {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(D::Error::custom)
    }
}

/// Flat source-level identifier record.
///
/// All fields are optional; which combinations are valid is determined by
/// [`MediaSourceSpec`]'s `musicbrainz_identity`.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaIdentifiers {
    /// `MusicBrainz` recording identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub musicbrainz_recording_id: Option<Mbid>,
    /// `MusicBrainz` release identifier. Absent defaults to `auto`.
    #[serde(default, skip_serializing_if = "ReleaseChoice::is_auto")]
    pub musicbrainz_release_id: ReleaseChoice,
    /// `MusicBrainz` release-group identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub musicbrainz_release_group_id: Option<Mbid>,
    /// `MusicBrainz` track identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub musicbrainz_track_id: Option<Mbid>,
    /// International Standard Recording Code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isrc: Option<Isrc>,
    /// `MusicBrainz` disc ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discid: Option<DiscId>,
    /// International Standard Musical Work Code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iswc: Option<Iswc>,
}

impl MediaIdentifiers {
    /// Returns true when no pinned identifier is set.
    ///
    /// `musicbrainz_release_id` counts as set only when it pins an explicit
    /// MBID; `auto` and `none` are release-selection policies, not identity
    /// pins.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.musicbrainz_recording_id.is_none()
            && !self.musicbrainz_release_id.is_explicit()
            && self.musicbrainz_release_group_id.is_none()
            && self.musicbrainz_track_id.is_none()
            && self.isrc.is_none()
            && self.discid.is_none()
            && self.iswc.is_none()
    }

    /// Returns the names of pinned identifier fields that are set.
    #[must_use]
    pub fn set_field_names(&self) -> Vec<&'static str> {
        let mut names = Vec::new();
        if self.musicbrainz_recording_id.is_some() {
            names.push("musicbrainz_recording_id");
        }
        if self.musicbrainz_release_id.is_explicit() {
            names.push("musicbrainz_release_id");
        }
        if self.musicbrainz_release_group_id.is_some() {
            names.push("musicbrainz_release_group_id");
        }
        if self.musicbrainz_track_id.is_some() {
            names.push("musicbrainz_track_id");
        }
        if self.isrc.is_some() {
            names.push("isrc");
        }
        if self.discid.is_some() {
            names.push("discid");
        }
        if self.iswc.is_some() {
            names.push("iswc");
        }
        names
    }
}

/// Source registry entry for one media item.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaSourceSpec {
    /// Human-readable description.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Human-readable title.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
    /// Artist.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub artist: String,
    /// `MusicBrainz` identity mode for this media source.
    #[serde(default)]
    pub musicbrainz_identity: MusicBrainzIdentityMode,
    /// Explicit identifiers for this media source.
    #[serde(default, skip_serializing_if = "MediaIdentifiers::is_empty")]
    pub identifiers: MediaIdentifiers,
    /// Metadata keyed by attribute name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, MediaMetadataValue>,
    /// Optional pre-seeded CAS hash pointers keyed by variant name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub variant_hashes: BTreeMap<String, String>,
    /// Ordered media-processing steps.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<MediaStep>,
}

/// Wire shape for [`MediaSourceSpec`] deserialization.
///
/// Kept separate so the custom `Deserialize` can enforce D5 identity/identifier
/// combination rules after serde has checked field names and types.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MediaSourceSpecWire {
    #[serde(default)]
    description: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    artist: String,
    #[serde(default)]
    musicbrainz_identity: MusicBrainzIdentityMode,
    #[serde(default)]
    identifiers: MediaIdentifiers,
    #[serde(default)]
    metadata: BTreeMap<String, MediaMetadataValue>,
    #[serde(default)]
    variant_hashes: BTreeMap<String, String>,
    #[serde(default)]
    steps: Vec<MediaStep>,
}

impl<'de> serde::Deserialize<'de> for MediaSourceSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = MediaSourceSpecWire::deserialize(deserializer)?;
        let spec = Self {
            description: wire.description,
            title: wire.title,
            artist: wire.artist,
            musicbrainz_identity: wire.musicbrainz_identity,
            identifiers: wire.identifiers,
            metadata: wire.metadata,
            variant_hashes: wire.variant_hashes,
            steps: wire.steps,
        };
        spec.validate_identity_combinations().map_err(DeError::custom)?;
        Ok(spec)
    }
}

impl MediaSourceSpec {
    /// Validates D5 identity/identifier combination rules.
    ///
    /// # Errors
    ///
    /// Returns a description naming the invalid combination.
    pub fn validate_identity_combinations(&self) -> Result<(), String> {
        let has_identifiers = !self.identifiers.is_empty();
        match self.musicbrainz_identity {
            MusicBrainzIdentityMode::Explicit => {
                if !has_identifiers {
                    return Err(
                        "musicbrainz_identity 'explicit' requires at least one identifier in 'identifiers'"
                            .to_string(),
                    );
                }
            }
            MusicBrainzIdentityMode::None | MusicBrainzIdentityMode::AcoustId => {
                if has_identifiers {
                    let names = self.identifiers.set_field_names().join(", ");
                    return Err(format!(
                        "musicbrainz_identity '{}' must not have identifiers set (found: {names})",
                        self.musicbrainz_identity.as_str()
                    ));
                }
            }
        }
        Ok(())
    }

    /// Collects all available variant names for this media source.
    ///
    /// A variant is available when the source seeds it or when any of its steps
    /// declares it as an output. The save policy asks the same question when it
    /// decides which variants the library holds, so it reads this method rather
    /// than a second spelling of the rule.
    #[must_use]
    pub(crate) fn available_variants(&self) -> BTreeSet<String> {
        let mut variants = BTreeSet::new();
        for variant_name in self.variant_hashes.keys() {
            variants.insert(variant_name.clone());
        }
        for step in &self.steps {
            for variant_name in step.output_variants.keys() {
                variants.insert(variant_name.clone());
            }
        }
        variants
    }
}

/// One ordered media-processing step.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaStep {
    /// Tool kind used for this step.
    pub tool: MediaStepTool,
    /// Input variants consumed by this step.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_variant_selector_list",
        serialize_with = "serialize_variant_selector_list"
    )]
    pub input_variants: Vec<String>,
    /// Output variants produced by this step.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub output_variants: BTreeMap<String, OutputVariantValue>,
    /// Operation-specific option map.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub options: BTreeMap<String, TransformInputValue>,
}

/// Supported media-step tool kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MediaStepTool {
    /// `yt-dlp` online-media downloader.
    #[serde(rename = "yt-dlp")]
    YtDlp,
    /// `import` builtin source ingestion from existing CAS payload hash.
    Import,
    /// `ffmpeg` media transform.
    Ffmpeg,
    /// `rsgain` loudness transform.
    Rsgain,
    /// `media-tagger` native metadata tagging transform.
    MediaTagger,
}

impl MediaStepTool {
    /// Returns canonical persisted tool label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::YtDlp => "yt-dlp",
            Self::Import => "import",
            Self::Ffmpeg => "ffmpeg",
            Self::Rsgain => "rsgain",
            Self::MediaTagger => "media-tagger",
        }
    }

    /// Returns true when this tool is an online-media downloader.
    #[must_use]
    pub const fn is_online_media_downloader(self) -> bool {
        matches!(self, Self::YtDlp)
    }

    /// Returns true when this step acts as source-ingest entrypoint.
    #[must_use]
    pub const fn is_source_ingest_tool(self) -> bool {
        matches!(self, Self::YtDlp | Self::Import)
    }

    /// Returns true when this tool's output depends on more than its declared
    /// inputs, so the conductor cannot reuse a recorded instance of it merely
    /// because the inputs matched.
    #[must_use]
    pub const fn is_impure(self) -> bool {
        match self {
            Self::YtDlp | Self::Import | Self::MediaTagger => true,
            Self::Ffmpeg | Self::Rsgain => false,
        }
    }
}

/// One transform input-option binding value.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum TransformInputValue {
    /// Scalar string input value.
    String(String),
}

/// Resolves one option key to a scalar string value when present.
#[must_use]
pub fn step_option_scalar<'a>(step: &'a MediaStep, key: &str) -> Option<&'a str> {
    match step.options.get(key) {
        Some(TransformInputValue::String(value)) => Some(value.as_str()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// I20: D5 identity/identifier invariants must hold for a hand-constructed
    /// struct literal, not only for deserialized input. A struct literal can
    /// bypass the custom `Deserialize`, so callers that construct
    /// `MediaSourceSpec` directly must still be able to validate it.
    #[test]
    fn d5_invalid_struct_literal_is_rejected_by_validate_identity_combinations() {
        let invalid_none_with_identifier = MediaSourceSpec {
            musicbrainz_identity: MusicBrainzIdentityMode::None,
            identifiers: MediaIdentifiers {
                isrc: Some(Isrc::parse("USRC17607839").expect("valid ISRC")),
                ..MediaIdentifiers::default()
            },
            ..MediaSourceSpec::default()
        };
        let err = invalid_none_with_identifier
            .validate_identity_combinations()
            .expect_err("D5: identity=none must not have identifiers");
        assert!(err.contains("must not have identifiers"), "unexpected error: {err}");
        assert!(err.contains("isrc"), "error must name the set field: {err}");

        let invalid_acoustid_with_identifier = MediaSourceSpec {
            musicbrainz_identity: MusicBrainzIdentityMode::AcoustId,
            identifiers: MediaIdentifiers {
                musicbrainz_recording_id: Some(
                    Mbid::parse("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae").expect("valid MBID"),
                ),
                ..MediaIdentifiers::default()
            },
            ..MediaSourceSpec::default()
        };
        let err = invalid_acoustid_with_identifier
            .validate_identity_combinations()
            .expect_err("D5: identity=acoustid must not have identifiers");
        assert!(err.contains("must not have identifiers"), "unexpected error: {err}");

        let invalid_explicit_without_identifier = MediaSourceSpec {
            musicbrainz_identity: MusicBrainzIdentityMode::Explicit,
            ..MediaSourceSpec::default()
        };
        let err = invalid_explicit_without_identifier
            .validate_identity_combinations()
            .expect_err("D5: identity=explicit requires at least one identifier");
        assert!(err.contains("requires at least one identifier"), "unexpected error: {err}");
    }

    /// D17: config wire values are pinned; wrong brand forms are rejected.
    #[test]
    fn musicbrainz_identity_mode_wire_values_are_pinned() {
        let cases = [
            ("\"none\"", MusicBrainzIdentityMode::None),
            ("\"acoustid\"", MusicBrainzIdentityMode::AcoustId),
            ("\"explicit\"", MusicBrainzIdentityMode::Explicit),
        ];
        for (json, expected) in cases {
            let parsed: MusicBrainzIdentityMode = serde_json::from_str(json)
                .unwrap_or_else(|err| panic!("{json} should parse: {err}"));
            assert_eq!(parsed, expected);
            let serialized = serde_json::to_string(&parsed).expect("serialize");
            assert_eq!(serialized, json);
        }

        for bad in [
            "\"music-brainz\"",
            "\"acoust_id\"",
            "\"acoust-id\"",
            "\"AcoustId\"",
            "\"MusicBrainz\"",
        ] {
            let result = serde_json::from_str::<MusicBrainzIdentityMode>(bad);
            assert!(result.is_err(), "{bad} must be rejected by MusicBrainzIdentityMode");
        }
    }
}

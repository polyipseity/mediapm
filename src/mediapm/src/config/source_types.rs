//! Media source, step, tool, and metadata types for mediapm configuration.
//!
//! These types model the `media.<id>` entries in `mediapm.ncl` plus the
//! per-step tool taxonomy.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::de::Error as DeError;

fn deserialize_optional_variant_selector_list<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // Field presence is handled by Option default; when present, decode as selector list.
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    if value.is_null() {
        return Ok(None);
    }
    let list = super::hierarchy_types::deserialize_variant_selector_list_value(value)
        .map_err(serde::de::Error::custom)?;
    Ok(Some(list))
}

fn serialize_raw_variant_selector_list<S>(
    value: &mediapm_utils::Value::Raw<Vec<String>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match value {
        mediapm_utils::Value::Raw::Missing => serializer.serialize_none(),
        mediapm_utils::Value::Raw::Stated(items) => {
            super::hierarchy_types::serialize_variant_selector_list_items(items, serializer)
        }
    }
}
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
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub transform: mediapm_utils::Value::Raw<MediaMetadataRegexTransform>,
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

impl std::str::FromStr for Mbid {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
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

impl std::str::FromStr for Isrc {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl AsRef<str> for Isrc {
    fn as_ref(&self) -> &str {
        self.as_str()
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

impl std::str::FromStr for DiscId {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl AsRef<str> for DiscId {
    fn as_ref(&self) -> &str {
        self.as_str()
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

impl std::str::FromStr for Iswc {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl AsRef<str> for Iswc {
    fn as_ref(&self) -> &str {
        self.as_str()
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

/// Per-identifier resolution intent for one metadata field.
///
/// `None` excludes the field from inference and downstream writes. `Infer` may
/// use deterministic lookups and hydration but never calls an autodetection
/// service. `Required` means the ladder must resolve the field or fail naming
/// it. `Explicit` pins the value supplied by config.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum IdentifierIntent<T> {
    /// No value and no resolution.
    None,
    /// Resolve when possible without autodetection services.
    #[default]
    Infer,
    /// The field must be resolved.
    Required,
    /// A concrete identifier value.
    Explicit(T),
}

impl<T> IdentifierIntent<T> {
    /// Returns the explicit value, if present.
    #[must_use]
    pub fn as_explicit(&self) -> Option<&T> {
        match self {
            Self::Explicit(value) => Some(value),
            Self::None | Self::Infer | Self::Required => Option::None,
        }
    }

    /// Returns `true` when the intent carries an explicit value.
    #[must_use]
    pub fn is_explicit(&self) -> bool {
        matches!(self, Self::Explicit(_))
    }

    /// Returns `true` when the intent is `none`.
    #[must_use]
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// Returns `true` when the intent is `infer`.
    #[must_use]
    pub fn is_infer(&self) -> bool {
        matches!(self, Self::Infer)
    }

    /// Returns `true` when the intent is `required`.
    #[must_use]
    pub fn is_required(&self) -> bool {
        matches!(self, Self::Required)
    }

    /// Returns the canonical config spelling for non-explicit intents.
    #[must_use]
    pub const fn keyword(&self) -> Option<&'static str> {
        match self {
            Self::None => Some("none"),
            Self::Infer => Some("infer"),
            Self::Required => Some("required"),
            Self::Explicit(_) => Option::None,
        }
    }
}

impl<T> IdentifierIntent<T>
where
    T: AsRef<str>,
{
    /// Returns the canonical config spelling.
    #[must_use]
    pub fn as_str(&self) -> String {
        match self {
            Self::None => "none".to_string(),
            Self::Infer => "infer".to_string(),
            Self::Required => "required".to_string(),
            Self::Explicit(value) => value.as_ref().to_string(),
        }
    }
}

impl<T> fmt::Display for IdentifierIntent<T>
where
    T: AsRef<str>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("none"),
            Self::Infer => f.write_str("infer"),
            Self::Required => f.write_str("required"),
            Self::Explicit(value) => f.write_str(value.as_ref()),
        }
    }
}

impl<T> std::str::FromStr for IdentifierIntent<T>
where
    T: std::str::FromStr<Err = String>,
{
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let trimmed = value.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "none" => return Ok(Self::None),
            "infer" => return Ok(Self::Infer),
            "required" => return Ok(Self::Required),
            _ => {}
        }
        T::from_str(trimmed).map(Self::Explicit).map_err(|err| {
            format!(
                "invalid identifier intent '{trimmed}': expected \"none\", \"infer\", \"required\", or an explicit identifier ({err})"
            )
        })
    }
}

impl<T> serde::Serialize for IdentifierIntent<T>
where
    T: AsRef<str>,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::None => serializer.serialize_str("none"),
            Self::Infer => serializer.serialize_str("infer"),
            Self::Required => serializer.serialize_str("required"),
            Self::Explicit(value) => serializer.serialize_str(value.as_ref()),
        }
    }
}

impl<'de, T> serde::Deserialize<'de> for IdentifierIntent<T>
where
    T: std::str::FromStr<Err = String>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(D::Error::custom)
    }
}

/// Release identifier intent.
///
/// `infer` replaces the legacy `auto` spelling via config migration.
pub type ReleaseChoice = IdentifierIntent<Mbid>;

/// Default identifier intent for a recording id: `required`.
#[must_use]
pub const fn default_recording_identifier_intent() -> IdentifierIntent<Mbid> {
    IdentifierIntent::Required
}

/// Default identifier intent for optional/inferable fields: `infer`.
#[must_use]
pub const fn default_infer_identifier_intent<T>() -> IdentifierIntent<T> {
    IdentifierIntent::Infer
}

/// Identifier fields the resolution ladder can produce.
///
/// Encoded once (R76) so config validation and the resolver cannot drift.
/// `isrc`, `discid`, and `iswc` are input-only lookup keys and therefore not
/// producible.
pub const PRODUCIBLE_IDENTIFIER_FIELDS: &[&str] = &[
    "musicbrainz_recording_id",
    "musicbrainz_release_id",
    "musicbrainz_release_group_id",
    "musicbrainz_track_id",
];

/// Returns whether the named identifier field can be produced by the
/// resolution ladder.
#[must_use]
pub fn is_producible_identifier_field(field: &str) -> bool {
    PRODUCIBLE_IDENTIFIER_FIELDS.contains(&field)
}

/// Flat source-level identifier record.
///
/// Each field is an intent: `none`, `infer`, `required`, or an explicit typed
/// identifier. Omitted fields keep omission on wire/save and resolve to typed
/// defaults at runtime (`musicbrainz_recording_id` => `required`, others => `infer`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MediaIdentifiers {
    /// `MusicBrainz` recording identifier intent.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub musicbrainz_recording_id: mediapm_utils::Value::Raw<IdentifierIntent<Mbid>>,
    /// `MusicBrainz` release identifier intent.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub musicbrainz_release_id: mediapm_utils::Value::Raw<IdentifierIntent<Mbid>>,
    /// `MusicBrainz` release-group identifier intent.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub musicbrainz_release_group_id: mediapm_utils::Value::Raw<IdentifierIntent<Mbid>>,
    /// `MusicBrainz` track identifier intent.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub musicbrainz_track_id: mediapm_utils::Value::Raw<IdentifierIntent<Mbid>>,
    /// International Standard Recording Code intent.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub isrc: mediapm_utils::Value::Raw<IdentifierIntent<Isrc>>,
    /// `MusicBrainz` disc ID intent.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub discid: mediapm_utils::Value::Raw<IdentifierIntent<DiscId>>,
    /// International Standard Musical Work Code intent.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub iswc: mediapm_utils::Value::Raw<IdentifierIntent<Iswc>>,
}

impl MediaIdentifiers {
    fn effective_recording(&self) -> IdentifierIntent<Mbid> {
        self.musicbrainz_recording_id
            .clone()
            .resolve(default_recording_identifier_intent)
            .into_value()
    }
    fn effective_release(&self) -> IdentifierIntent<Mbid> {
        self.musicbrainz_release_id.clone().resolve(default_infer_identifier_intent).into_value()
    }
    fn effective_release_group(&self) -> IdentifierIntent<Mbid> {
        self.musicbrainz_release_group_id
            .clone()
            .resolve(default_infer_identifier_intent)
            .into_value()
    }
    fn effective_track(&self) -> IdentifierIntent<Mbid> {
        self.musicbrainz_track_id.clone().resolve(default_infer_identifier_intent).into_value()
    }
    fn effective_isrc(&self) -> IdentifierIntent<Isrc> {
        self.isrc.clone().resolve(default_infer_identifier_intent).into_value()
    }
    fn effective_discid(&self) -> IdentifierIntent<DiscId> {
        self.discid.clone().resolve(default_infer_identifier_intent).into_value()
    }
    fn effective_iswc(&self) -> IdentifierIntent<Iswc> {
        self.iswc.clone().resolve(default_infer_identifier_intent).into_value()
    }

    /// Returns true when no explicit identifier value is set.
    ///
    /// `none`, `infer`, and `required` are intents, not pinned values.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.effective_recording().is_explicit()
            && !self.effective_release().is_explicit()
            && !self.effective_release_group().is_explicit()
            && !self.effective_track().is_explicit()
            && !self.effective_isrc().is_explicit()
            && !self.effective_discid().is_explicit()
            && !self.effective_iswc().is_explicit()
    }

    /// Returns the names of identifier fields that carry explicit values.
    #[must_use]
    pub fn set_field_names(&self) -> Vec<&'static str> {
        let mut names = Vec::new();
        if self.effective_recording().is_explicit() {
            names.push("musicbrainz_recording_id");
        }
        if self.effective_release().is_explicit() {
            names.push("musicbrainz_release_id");
        }
        if self.effective_release_group().is_explicit() {
            names.push("musicbrainz_release_group_id");
        }
        if self.effective_track().is_explicit() {
            names.push("musicbrainz_track_id");
        }
        if self.effective_isrc().is_explicit() {
            names.push("isrc");
        }
        if self.effective_discid().is_explicit() {
            names.push("discid");
        }
        if self.effective_iswc().is_explicit() {
            names.push("iswc");
        }
        names
    }

    /// Returns the explicit recording MBID, if present.
    #[must_use]
    pub fn explicit_musicbrainz_recording_id(&self) -> Option<&Mbid> {
        self.musicbrainz_recording_id.as_stated().and_then(IdentifierIntent::as_explicit)
    }

    /// Returns the explicit release MBID, if present.
    #[must_use]
    pub fn explicit_musicbrainz_release_id(&self) -> Option<&Mbid> {
        self.musicbrainz_release_id.as_stated().and_then(IdentifierIntent::as_explicit)
    }

    /// Returns the explicit release-group MBID, if present.
    #[must_use]
    pub fn explicit_musicbrainz_release_group_id(&self) -> Option<&Mbid> {
        self.musicbrainz_release_group_id.as_stated().and_then(IdentifierIntent::as_explicit)
    }

    /// Returns the explicit track MBID, if present.
    #[must_use]
    pub fn explicit_musicbrainz_track_id(&self) -> Option<&Mbid> {
        self.musicbrainz_track_id.as_stated().and_then(IdentifierIntent::as_explicit)
    }

    /// Returns the explicit ISRC, if present.
    #[must_use]
    pub fn explicit_isrc(&self) -> Option<&Isrc> {
        self.isrc.as_stated().and_then(IdentifierIntent::as_explicit)
    }

    /// Returns the explicit discid, if present.
    #[must_use]
    pub fn explicit_discid(&self) -> Option<&DiscId> {
        self.discid.as_stated().and_then(IdentifierIntent::as_explicit)
    }

    /// Returns the explicit ISWC, if present.
    #[must_use]
    pub fn explicit_iswc(&self) -> Option<&Iswc> {
        self.iswc.as_stated().and_then(IdentifierIntent::as_explicit)
    }

    /// Effective recording intent (default: required).
    #[must_use]
    pub fn musicbrainz_recording_id_effective(&self) -> IdentifierIntent<Mbid> {
        self.effective_recording()
    }
    /// Effective release intent (default: infer).
    #[must_use]
    pub fn musicbrainz_release_id_effective(&self) -> IdentifierIntent<Mbid> {
        self.effective_release()
    }
    /// Effective release-group intent (default: infer).
    #[must_use]
    pub fn musicbrainz_release_group_id_effective(&self) -> IdentifierIntent<Mbid> {
        self.effective_release_group()
    }
    /// Effective track intent (default: infer).
    #[must_use]
    pub fn musicbrainz_track_id_effective(&self) -> IdentifierIntent<Mbid> {
        self.effective_track()
    }
    /// Effective ISRC intent (default: infer).
    #[must_use]
    pub fn isrc_effective(&self) -> IdentifierIntent<Isrc> {
        self.effective_isrc()
    }
    /// Effective discid intent (default: infer).
    #[must_use]
    pub fn discid_effective(&self) -> IdentifierIntent<DiscId> {
        self.effective_discid()
    }
    /// Effective ISWC intent (default: infer).
    #[must_use]
    pub fn iswc_effective(&self) -> IdentifierIntent<Iswc> {
        self.effective_iswc()
    }

    /// Validates R76: `required` is refused for identifiers the ladder cannot produce.
    ///
    /// # Errors
    ///
    /// Returns an error naming the field when a non-producible identifier is
    /// marked `required`.
    pub fn validate_required_producible(&self) -> Result<(), String> {
        for (field, is_required) in [
            ("musicbrainz_recording_id", self.effective_recording().is_required()),
            ("musicbrainz_release_id", self.effective_release().is_required()),
            ("musicbrainz_release_group_id", self.effective_release_group().is_required()),
            ("musicbrainz_track_id", self.effective_track().is_required()),
            ("isrc", self.effective_isrc().is_required()),
            ("discid", self.effective_discid().is_required()),
            ("iswc", self.effective_iswc().is_required()),
        ] {
            if is_required && !is_producible_identifier_field(field) {
                return Err(format!(
                    "identifier '{field}' cannot be required because no resolution rung can produce it"
                ));
            }
        }
        Ok(())
    }
}

/// Source registry entry for one media item.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaSourceSpec {
    /// Human-readable description.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub description: mediapm_utils::Value::Raw<String>,
    /// Human-readable title.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub title: mediapm_utils::Value::Raw<String>,
    /// Artist.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub artist: mediapm_utils::Value::Raw<String>,
    /// Explicit identifiers / identifier intents for this media source.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub identifiers: mediapm_utils::Value::Raw<MediaIdentifiers>,
    /// Metadata keyed by attribute name.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub metadata: mediapm_utils::Value::Raw<BTreeMap<String, MediaMetadataValue>>,
    /// Optional pre-seeded CAS hash pointers keyed by variant name.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub variant_hashes: mediapm_utils::Value::Raw<BTreeMap<String, String>>,
    /// Ordered media-processing steps.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub steps: mediapm_utils::Value::Raw<Vec<MediaStep>>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MediaSourceSpecWire {
    #[serde(default)]
    description: mediapm_utils::Value::Raw<String>,
    #[serde(default)]
    title: mediapm_utils::Value::Raw<String>,
    #[serde(default)]
    artist: mediapm_utils::Value::Raw<String>,
    #[serde(default)]
    identifiers: mediapm_utils::Value::Raw<MediaIdentifiers>,
    #[serde(default)]
    metadata: mediapm_utils::Value::Raw<BTreeMap<String, MediaMetadataValue>>,
    #[serde(default)]
    variant_hashes: mediapm_utils::Value::Raw<BTreeMap<String, String>>,
    #[serde(default)]
    steps: mediapm_utils::Value::Raw<Vec<MediaStep>>,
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
            identifiers: wire.identifiers,
            metadata: wire.metadata,
            variant_hashes: wire.variant_hashes,
            steps: wire.steps,
        };
        spec.validate_identifier_intents().map_err(serde::de::Error::custom)?;
        Ok(spec)
    }
}

impl MediaSourceSpec {
    /// Validates identifier intents for this source.
    ///
    /// # Errors
    ///
    /// Returns a description naming the invalid intent.
    pub fn validate_identifier_intents(&self) -> Result<(), String> {
        match &self.identifiers {
            mediapm_utils::Value::Raw::Missing => Ok(()),
            mediapm_utils::Value::Raw::Stated(ids) => ids.validate_required_producible(),
        }
    }

    /// Trims stated text fields and validates identifier intents.
    ///
    /// # Errors
    ///
    /// Returns an error when an identifier intent is invalid.
    pub fn normalize_and_validate(&mut self) -> Result<(), String> {
        if let Some(value) = self.description.as_stated_mut() {
            *value = value.trim().to_string();
        }
        if let Some(value) = self.title.as_stated_mut() {
            *value = value.trim().to_string();
        }
        if let Some(value) = self.artist.as_stated_mut() {
            *value = value.trim().to_string();
        }
        self.validate_identifier_intents()
    }

    /// Returns stated description or empty string.
    #[must_use]
    pub fn description_text(&self) -> &str {
        self.description.as_stated().map_or("", String::as_str)
    }
    /// Returns stated title or empty string.
    #[must_use]
    pub fn title_text(&self) -> &str {
        self.title.as_stated().map_or("", String::as_str)
    }
    /// Returns stated artist or empty string.
    #[must_use]
    pub fn artist_text(&self) -> &str {
        self.artist.as_stated().map_or("", String::as_str)
    }
    /// Returns identifiers (default when omitted).
    #[must_use]
    pub fn identifiers_value(&self) -> &MediaIdentifiers {
        static EMPTY: std::sync::OnceLock<MediaIdentifiers> = std::sync::OnceLock::new();
        self.identifiers.as_stated().unwrap_or_else(|| EMPTY.get_or_init(MediaIdentifiers::default))
    }
    /// Mutable identifiers, creating an explicit empty object when omitted.
    ///
    /// # Panics
    ///
    /// Panics if the identifiers slot is still missing after being initialized.
    pub fn identifiers_mut(&mut self) -> &mut MediaIdentifiers {
        if self.identifiers.is_missing() {
            self.identifiers = mediapm_utils::Value::Raw::Stated(MediaIdentifiers::default());
        }
        self.identifiers.as_stated_mut().expect("identifiers stated")
    }
    /// Returns metadata map (empty when omitted).
    #[must_use]
    pub fn metadata_map(&self) -> &BTreeMap<String, MediaMetadataValue> {
        static EMPTY: std::sync::OnceLock<BTreeMap<String, MediaMetadataValue>> =
            std::sync::OnceLock::new();
        self.metadata.as_stated().unwrap_or_else(|| EMPTY.get_or_init(BTreeMap::new))
    }
    /// Returns variant hashes (empty when omitted).
    #[must_use]
    pub fn variant_hashes_map(&self) -> &BTreeMap<String, String> {
        static EMPTY: std::sync::OnceLock<BTreeMap<String, String>> = std::sync::OnceLock::new();
        self.variant_hashes.as_stated().unwrap_or_else(|| EMPTY.get_or_init(BTreeMap::new))
    }
    /// Returns steps (empty when omitted).
    #[must_use]
    pub fn steps_list(&self) -> &[MediaStep] {
        self.steps.as_stated().map_or(&[], Vec::as_slice)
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
        if let Some(hashes) = self.variant_hashes.as_stated() {
            for variant_name in hashes.keys() {
                variants.insert(variant_name.clone());
            }
        }
        if let Some(steps) = self.steps.as_stated() {
            for step in steps {
                for variant_name in step.output_variants_map().keys() {
                    variants.insert(variant_name.clone());
                }
            }
        }
        variants
    }
}

/// One ordered media-processing step.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaStep {
    /// Tool kind used for this step.
    pub tool: MediaStepTool,
    /// Input variants consumed by this step.
    #[serde(
        default,
        skip_serializing_if = "mediapm_utils::Value::Raw::is_missing",
        serialize_with = "serialize_raw_variant_selector_list"
    )]
    pub input_variants: mediapm_utils::Value::Raw<Vec<String>>,
    /// Output variants produced by this step.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub output_variants: mediapm_utils::Value::Raw<BTreeMap<String, OutputVariantValue>>,
    /// Operation-specific option map.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub options: mediapm_utils::Value::Raw<BTreeMap<String, TransformInputValue>>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MediaStepWire {
    tool: MediaStepTool,
    #[serde(default, deserialize_with = "deserialize_optional_variant_selector_list")]
    input_variants: Option<Vec<String>>,
    #[serde(default)]
    output_variants: Option<BTreeMap<String, OutputVariantValue>>,
    #[serde(default)]
    options: Option<BTreeMap<String, TransformInputValue>>,
}

impl<'de> serde::Deserialize<'de> for MediaStep {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = MediaStepWire::deserialize(deserializer)?;
        Ok(Self {
            tool: wire.tool,
            input_variants: wire
                .input_variants
                .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated),
            output_variants: wire
                .output_variants
                .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated),
            options: wire
                .options
                .map_or(mediapm_utils::Value::Raw::Missing, mediapm_utils::Value::Raw::Stated),
        })
    }
}

impl MediaStep {
    /// Returns output variants (empty when omitted).
    #[must_use]
    pub fn output_variants_map(&self) -> &BTreeMap<String, OutputVariantValue> {
        static EMPTY: std::sync::OnceLock<BTreeMap<String, OutputVariantValue>> =
            std::sync::OnceLock::new();
        self.output_variants.as_stated().unwrap_or_else(|| EMPTY.get_or_init(BTreeMap::new))
    }
    /// Returns input variants (empty when omitted).
    #[must_use]
    pub fn input_variants_list(&self) -> &[String] {
        self.input_variants.as_stated().map_or(&[], Vec::as_slice)
    }
    /// Returns options (empty when omitted).
    #[must_use]
    pub fn options_map(&self) -> &BTreeMap<String, TransformInputValue> {
        static EMPTY: std::sync::OnceLock<BTreeMap<String, TransformInputValue>> =
            std::sync::OnceLock::new();
        self.options.as_stated().unwrap_or_else(|| EMPTY.get_or_init(BTreeMap::new))
    }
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
            // `import` is pure: its cas_hash/file/folder/fetch inputs are
            // captured, so the output is reproducible from declared inputs.
            Self::YtDlp | Self::MediaTagger => true,
            Self::Import | Self::Ffmpeg | Self::Rsgain => false,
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
    match step.options_map().get(key) {
        Some(TransformInputValue::String(value)) => Some(value.as_str()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifier_intent_round_trips_all_forms_for_mbid() {
        let explicit = Mbid::parse("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae").expect("valid MBID");
        let cases = vec![
            ("none", IdentifierIntent::<Mbid>::None),
            ("infer", IdentifierIntent::<Mbid>::Infer),
            ("required", IdentifierIntent::<Mbid>::Required),
            (explicit.as_str(), IdentifierIntent::Explicit(explicit.clone())),
        ];
        for (text, expected) in cases {
            let parsed: IdentifierIntent<Mbid> = text.parse().expect("parse");
            assert_eq!(parsed, expected);
            assert_eq!(parsed.as_str(), text);
            let json = serde_json::to_string(&parsed).expect("serialize");
            let decoded: IdentifierIntent<Mbid> = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(decoded, expected);
        }
    }

    #[test]
    fn identifier_intent_round_trips_all_forms_for_other_types() {
        let isrc_val = Isrc::parse("USRC17607839").expect("valid ISRC");
        let discid_val = DiscId::parse("XzPS7vW.HPHsYemQh0HBUGr8vuU-").expect("valid discid");
        let work_code = Iswc::parse("T-034.524.680-1").expect("valid ISWC");

        let isrc_parsed: IdentifierIntent<Isrc> = isrc_val.as_str().parse().expect("parse");
        assert_eq!(isrc_parsed, IdentifierIntent::Explicit(isrc_val.clone()));
        assert_eq!("none".parse::<IdentifierIntent<Isrc>>().unwrap(), IdentifierIntent::None);
        assert_eq!("infer".parse::<IdentifierIntent<Isrc>>().unwrap(), IdentifierIntent::Infer);
        assert_eq!(
            "required".parse::<IdentifierIntent<Isrc>>().unwrap(),
            IdentifierIntent::Required
        );

        let discid_parsed: IdentifierIntent<DiscId> = discid_val.as_str().parse().expect("parse");
        assert_eq!(discid_parsed, IdentifierIntent::Explicit(discid_val.clone()));
        let work_parsed: IdentifierIntent<Iswc> = work_code.as_str().parse().expect("parse");
        assert_eq!(work_parsed, IdentifierIntent::Explicit(work_code.clone()));

        let json = serde_json::to_string(&IdentifierIntent::Explicit(work_code.clone()))
            .expect("serialize");
        let decoded: IdentifierIntent<Iswc> = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(decoded, IdentifierIntent::Explicit(work_code));
    }

    /// T4 acceptance: parse/format both directions for all four forms on every
    /// identifier field type (MBID, ISRC, `DiscId`, ISWC).
    #[test]
    fn identifier_intent_round_trips_all_four_forms_for_every_identifier_type() {
        fn assert_round_trip<T>(text: &str, expected: &IdentifierIntent<T>)
        where
            T: std::str::FromStr<Err = String> + AsRef<str> + PartialEq + std::fmt::Debug + Clone,
        {
            let parsed: IdentifierIntent<T> = text.parse().expect("parse");
            assert_eq!(&parsed, expected, "parse mismatch for {text}");
            assert_eq!(parsed.as_str(), text, "as_str mismatch for {text}");
            let json = serde_json::to_string(&parsed).expect("serialize");
            let decoded: IdentifierIntent<T> = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(&decoded, expected, "serde round-trip mismatch for {text}");
        }

        let mbid = Mbid::parse("8f3471b5-7e6a-48da-86a9-c1c07a0f47ae").expect("mbid");
        assert_round_trip("none", &IdentifierIntent::<Mbid>::None);
        assert_round_trip("infer", &IdentifierIntent::<Mbid>::Infer);
        assert_round_trip("required", &IdentifierIntent::<Mbid>::Required);
        assert_round_trip(mbid.as_str(), &IdentifierIntent::Explicit(mbid.clone()));

        let isrc_val = Isrc::parse("USRC17607839").expect("isrc");
        assert_round_trip("none", &IdentifierIntent::<Isrc>::None);
        assert_round_trip("infer", &IdentifierIntent::<Isrc>::Infer);
        assert_round_trip("required", &IdentifierIntent::<Isrc>::Required);
        assert_round_trip(isrc_val.as_str(), &IdentifierIntent::Explicit(isrc_val.clone()));

        let discid_val = DiscId::parse("XzPS7vW.HPHsYemQh0HBUGr8vuU-").expect("discid");
        assert_round_trip("none", &IdentifierIntent::<DiscId>::None);
        assert_round_trip("infer", &IdentifierIntent::<DiscId>::Infer);
        assert_round_trip("required", &IdentifierIntent::<DiscId>::Required);
        assert_round_trip(discid_val.as_str(), &IdentifierIntent::Explicit(discid_val.clone()));

        let work_code = Iswc::parse("T-034.524.680-1").expect("iswc");
        assert_round_trip("none", &IdentifierIntent::<Iswc>::None);
        assert_round_trip("infer", &IdentifierIntent::<Iswc>::Infer);
        assert_round_trip("required", &IdentifierIntent::<Iswc>::Required);
        assert_round_trip(work_code.as_str(), &IdentifierIntent::Explicit(work_code.clone()));
    }

    #[test]
    fn non_explicit_identifier_intents_survive_save_and_reload() {
        let spec = MediaSourceSpec {
            identifiers: mediapm_utils::Value::Raw::Stated(MediaIdentifiers {
                isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
                ..MediaIdentifiers::default()
            }),
            ..MediaSourceSpec::default()
        };
        let json = serde_json::to_string(&spec).expect("serialize");
        assert!(
            json.contains("\"isrc\":\"none\""),
            "a `none` intent is not a pinned value but still has to be saved: {json}"
        );
        let reloaded: MediaSourceSpec = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(reloaded.identifiers, spec.identifiers);
        assert!(
            reloaded.identifiers_value().isrc_effective().is_none(),
            "`none` must survive the round trip"
        );

        let default_json = serde_json::to_string(&MediaSourceSpec::default()).expect("serialize");
        assert!(
            !default_json.contains("identifiers"),
            "the default record stays omitted: {default_json}"
        );
    }

    #[test]
    fn identifiers_omission_and_explicit_empty_are_preserved() {
        let omitted = MediaSourceSpec::default();
        let omitted_json = serde_json::to_value(&omitted).expect("serialize omitted");
        assert!(
            omitted_json.get("identifiers").is_none(),
            "omitted identifiers must not be serialized: {omitted_json}"
        );
        let reloaded: MediaSourceSpec =
            serde_json::from_value(omitted_json.clone()).expect("deserialize omitted");
        assert!(reloaded.identifiers.is_missing(), "omitted identifiers must remain missing");

        let explicit_empty = MediaSourceSpec {
            identifiers: mediapm_utils::Value::Raw::Stated(MediaIdentifiers::default()),
            ..MediaSourceSpec::default()
        };
        let explicit_json =
            serde_json::to_value(&explicit_empty).expect("serialize explicit empty");
        assert_eq!(
            explicit_json.get("identifiers"),
            Some(&serde_json::json!({})),
            "explicit-empty identifiers must serialize as an empty object: {explicit_json}"
        );
        let reloaded: MediaSourceSpec =
            serde_json::from_value(explicit_json.clone()).expect("deserialize explicit empty");
        assert!(
            reloaded.identifiers.as_stated().is_some(),
            "explicit-empty identifiers must remain stated"
        );
        assert!(
            reloaded.identifiers_value().is_empty(),
            "explicit-empty identifiers keep default/effective-empty meaning"
        );
    }

    #[test]
    fn release_choice_rejects_legacy_auto_spelling() {
        let err = "auto".parse::<ReleaseChoice>().expect_err("auto must be rejected");
        assert!(err.contains("invalid identifier intent"), "{err}");
    }

    #[test]
    fn media_identifiers_defaults_match_plan() {
        let ids = MediaIdentifiers::default();
        assert!(ids.effective_recording().is_required());
        assert!(ids.effective_release().is_infer());
        assert!(ids.effective_release_group().is_infer());
        assert!(ids.effective_track().is_infer());
        assert!(ids.effective_isrc().is_infer());
        assert!(ids.effective_discid().is_infer());
        assert!(ids.effective_iswc().is_infer());
        assert!(ids.is_empty());
        assert_eq!(ids.set_field_names(), Vec::<&str>::new());
    }

    #[test]
    fn required_non_producible_identifier_is_rejected() {
        for (field, ids) in [
            (
                "isrc",
                MediaIdentifiers {
                    isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
                    ..MediaIdentifiers::default()
                },
            ),
            (
                "discid",
                MediaIdentifiers {
                    discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
                    ..MediaIdentifiers::default()
                },
            ),
            (
                "iswc",
                MediaIdentifiers {
                    iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
                    ..MediaIdentifiers::default()
                },
            ),
        ] {
            let err = ids.validate_required_producible().expect_err("must reject");
            assert!(err.contains(field), "{err}");
        }

        let ok = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Required,
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            ..MediaIdentifiers::default()
        };
        ok.validate_required_producible().expect("producible required fields are allowed");
    }

    #[test]
    fn explicit_identifier_counts_as_set() {
        let ids = MediaIdentifiers {
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Isrc::parse("USRC17607839").expect("valid isrc"),
            )),
            ..MediaIdentifiers::default()
        };
        assert!(!ids.is_empty());
        assert_eq!(ids.set_field_names(), vec!["isrc"]);
    }

    #[test]
    fn identifier_omission_and_explicit_default_are_preserved() {
        let omitted = MediaIdentifiers::default();
        let json = serde_json::to_value(&omitted).expect("serialize");
        assert_eq!(json, serde_json::json!({}));

        let explicit_default = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            ..MediaIdentifiers::default()
        };
        let json = serde_json::to_value(&explicit_default).expect("serialize");
        assert_eq!(json.get("musicbrainz_recording_id").and_then(|v| v.as_str()), Some("required"));
    }

    #[test]
    fn media_metadata_variant_binding_transform_omission_is_preserved() {
        let omitted = MediaMetadataVariantBinding {
            variant: "v".to_string(),
            metadata_key: "title".to_string(),
            transform: mediapm_utils::Value::Raw::Missing,
        };
        let json = serde_json::to_value(&omitted).expect("serialize omitted");
        assert!(
            json.get("transform").is_none(),
            "omitted transform must not be serialized: {json}"
        );
        let reloaded: MediaMetadataVariantBinding =
            serde_json::from_value(json).expect("deserialize omitted");
        assert!(reloaded.transform.is_missing(), "omitted transform must remain missing");

        let explicit = MediaMetadataVariantBinding {
            variant: "v".to_string(),
            metadata_key: "title".to_string(),
            transform: mediapm_utils::Value::Raw::Stated(MediaMetadataRegexTransform {
                pattern: "^.+$".to_string(),
                replacement: "$0".to_string(),
            }),
        };
        let json = serde_json::to_value(&explicit).expect("serialize explicit");
        assert!(json.get("transform").is_some(), "explicit transform must be serialized: {json}");
        let reloaded: MediaMetadataVariantBinding =
            serde_json::from_value(json).expect("deserialize explicit");
        let transform = reloaded.transform.as_stated().expect("transform stated");
        assert_eq!(transform.pattern, "^.+$");
        assert_eq!(transform.replacement, "$0");
    }
}

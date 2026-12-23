//! Ranked configuration sources.
//!
//! Every configuration document the conductor loads carries a rank, and the
//! rank is the only thing that decides which declaration wins when two
//! documents disagree: **a lower rank number is a higher priority**. The two
//! standard footings are rank 0 for a user document and rank 1 for a generated
//! document, so a user declaration always beats a generated one while two
//! documents of the same kind meet as equals. Arbitrary ranks are allowed; a
//! rank that is neither standard is still just a number in the same order.
//!
//! A source also records its [`ConfigOrigin`] (user or generated). The origin
//! is descriptive: it labels a source for diagnostics and tests, while the rank
//! alone orders them.

use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Rank of a user configuration source.
pub const USER_CONFIG_RANK: u32 = 0;

/// Rank of a generated configuration source.
pub const GENERATED_CONFIG_RANK: u32 = 1;

/// Which footing a configuration source belongs to.
///
/// Informational only: [`ConfigSource::rank`] decides priority, and a custom
/// rank still orders against the standard ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigOrigin {
    /// A document a person owns and edits.
    User,
    /// A document a program writes.
    Generated,
}

impl ConfigOrigin {
    /// The footing a rank conventionally names: rank 1 is the generated
    /// footing, every other rank is the user footing.
    #[must_use]
    fn for_rank(rank: u32) -> Self {
        if rank == GENERATED_CONFIG_RANK { Self::Generated } else { Self::User }
    }
}

/// One configuration document to load, with its rank and origin.
///
/// Constructed through [`ConfigSource::ranked`], [`ConfigSource::user`], or
/// [`ConfigSource::generated`]; [`ConfigSource::parse_ranked_argument`] reads
/// the `--config <RANK>:<PATH>` CLI spelling. A source is required by default:
/// a missing file fails loading. [`ConfigSource::with_optional`] marks one
/// optional instead, so a caller wiring documents that may not exist yet (the
/// mediapm bridge) gets them skipped rather than failing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigSource {
    /// Priority rank; a lower number is a higher priority.
    rank: u32,
    /// Descriptive footing of the source.
    origin: ConfigOrigin,
    /// Path of the document.
    path: PathBuf,
    /// Whether a missing file is skipped instead of failing the load.
    #[serde(default)]
    optional: bool,
}

impl ConfigSource {
    /// A source of `path` at an explicit `rank`.
    ///
    /// The origin is the conventional one for the rank (rank 1 is generated,
    /// every other rank is user); use [`ConfigSource::with_origin`] to label a
    /// custom rank differently. The origin never changes the ordering.
    #[must_use]
    pub fn ranked(rank: u32, path: impl Into<PathBuf>) -> Self {
        Self { rank, origin: ConfigOrigin::for_rank(rank), path: path.into(), optional: false }
    }

    /// A user source: rank 0, user origin.
    #[must_use]
    pub fn user(path: impl Into<PathBuf>) -> Self {
        Self {
            rank: USER_CONFIG_RANK,
            origin: ConfigOrigin::User,
            path: path.into(),
            optional: false,
        }
    }

    /// A generated source: rank 1, generated origin.
    #[must_use]
    pub fn generated(path: impl Into<PathBuf>) -> Self {
        Self {
            rank: GENERATED_CONFIG_RANK,
            origin: ConfigOrigin::Generated,
            path: path.into(),
            optional: false,
        }
    }

    /// Replaces the descriptive origin, keeping rank and path.
    #[must_use]
    pub fn with_origin(mut self, origin: ConfigOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// Marks whether a missing file is skipped instead of failing the load.
    ///
    /// A required source is the default, which is what an explicitly supplied
    /// path should be: naming a file that is not there is an error. An optional
    /// source is for documents a caller wires as "load if present" (the
    /// mediapm bridge's workspace documents).
    #[must_use]
    pub fn with_optional(mut self, optional: bool) -> Self {
        self.optional = optional;
        self
    }

    /// Whether a missing file is skipped instead of failing the load.
    #[must_use]
    pub fn is_optional(&self) -> bool {
        self.optional
    }

    /// Priority rank; a lower number is a higher priority.
    #[must_use]
    pub fn rank(&self) -> u32 {
        self.rank
    }

    /// Descriptive footing of the source.
    #[must_use]
    pub fn origin(&self) -> ConfigOrigin {
        self.origin
    }

    /// Path of the document.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Consumes the source into its path.
    #[must_use]
    pub fn into_path(self) -> PathBuf {
        self.path
    }

    /// Parses the `--config <RANK>:<PATH>` CLI spelling.
    ///
    /// The rank is everything before the first colon, so a Windows drive path
    /// (`1:C:\configs\conductor.ncl`) keeps its own colon as part of the path.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigSourceParseError`] when there is no colon, when the text
    /// before it is not a non-negative integer, or when the path is empty.
    pub fn parse_ranked_argument(raw: &str) -> Result<Self, ConfigSourceParseError> {
        let Some((rank, path)) = raw.split_once(':') else {
            return Err(ConfigSourceParseError::MissingRankSeparator { raw: raw.to_string() });
        };
        let parsed_rank = rank
            .parse::<u32>()
            .map_err(|_| ConfigSourceParseError::InvalidRank { raw: raw.to_string() })?;
        if path.is_empty() {
            return Err(ConfigSourceParseError::EmptyPath { raw: raw.to_string() });
        }
        Ok(Self::ranked(parsed_rank, PathBuf::from(path)))
    }
}

/// Why a `--config` argument could not be read as a [`ConfigSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigSourceParseError {
    /// The argument has no `:` separating rank from path.
    MissingRankSeparator {
        /// The argument as the user wrote it.
        raw: String,
    },
    /// The text before the first `:` is not a non-negative integer.
    InvalidRank {
        /// The argument as the user wrote it.
        raw: String,
    },
    /// The rank was read but nothing follows the `:`.
    EmptyPath {
        /// The argument as the user wrote it.
        raw: String,
    },
}

impl fmt::Display for ConfigSourceParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingRankSeparator { raw } => {
                write!(f, "invalid config source '{raw}': expected '<rank>:<path>'")
            }
            Self::InvalidRank { raw } => write!(
                f,
                "invalid config source '{raw}': the rank before the first ':' is not a non-negative integer"
            ),
            Self::EmptyPath { raw } => {
                write!(f, "invalid config source '{raw}': the path after the rank is empty")
            }
        }
    }
}

impl std::error::Error for ConfigSourceParseError {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Generated and user sources land on their standard ranks, and a lower
    /// rank sorts first.
    #[test]
    fn standard_footings_use_rank_zero_for_user_and_one_for_generated() {
        let user = ConfigSource::user("user.ncl");
        let generated = ConfigSource::generated("generated.ncl");
        assert_eq!(user.rank(), USER_CONFIG_RANK);
        assert_eq!(user.origin(), ConfigOrigin::User);
        assert_eq!(generated.rank(), GENERATED_CONFIG_RANK);
        assert_eq!(generated.origin(), ConfigOrigin::Generated);
        assert!(user.rank() < generated.rank(), "the user footing outranks the generated one");
    }

    /// The CLI spelling parses the rank before the first colon.
    #[test]
    fn a_ranked_argument_parses_rank_before_the_first_colon() {
        let source = ConfigSource::parse_ranked_argument("7:configs/a.ncl").expect("ranked");
        assert_eq!(source, ConfigSource::ranked(7, "configs/a.ncl"));
        assert_eq!(source.rank(), 7);
    }

    /// A Windows drive path keeps its colon: only the rank prefix is split off.
    #[test]
    fn a_ranked_argument_keeps_a_windows_drive_colon() {
        let source =
            ConfigSource::parse_ranked_argument(r"1:C:\configs\conductor.ncl").expect("ranked");
        assert_eq!(source.rank(), 1);
        assert_eq!(source.path(), Path::new(r"C:\configs\conductor.ncl"));
    }

    /// Each malformed spelling reports exactly what is wrong.
    #[test]
    fn a_malformed_ranked_argument_reports_the_exact_error() {
        assert_eq!(
            ConfigSource::parse_ranked_argument("configs/a.ncl").unwrap_err().to_string(),
            "invalid config source 'configs/a.ncl': expected '<rank>:<path>'"
        );
        assert_eq!(
            ConfigSource::parse_ranked_argument("x:configs/a.ncl").unwrap_err().to_string(),
            "invalid config source 'x:configs/a.ncl': the rank before the first ':' is not a non-negative integer"
        );
        assert_eq!(
            ConfigSource::parse_ranked_argument("1:").unwrap_err().to_string(),
            "invalid config source '1:': the path after the rank is empty"
        );
    }

    /// An explicit origin re-labels a custom rank without moving it.
    #[test]
    fn with_origin_relabels_without_changing_the_rank() {
        let source = ConfigSource::ranked(5, "x.ncl").with_origin(ConfigOrigin::Generated);
        assert_eq!(source.rank(), 5);
        assert_eq!(source.origin(), ConfigOrigin::Generated);
    }

    /// A source is required unless marked optional, and the marker changes
    /// nothing else about it.
    #[test]
    fn with_optional_marks_a_source_without_changing_its_identity() {
        let required = ConfigSource::user("user.ncl");
        assert!(!required.is_optional(), "an explicit path is required by default");

        let optional = required.clone().with_optional(true);
        assert!(optional.is_optional());
        assert_eq!(optional.rank(), required.rank());
        assert_eq!(optional.origin(), required.origin());
        assert_eq!(optional.path(), required.path());
    }
}

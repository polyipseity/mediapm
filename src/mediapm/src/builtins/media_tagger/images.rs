//! Typed image-type vocabulary and `write_images` selection for the media-tagger.
//!
//! Every cover-art image type the tagger can embed has exactly one [`ImageType`]
//! variant. Selection is filtered through [`WriteImages`]; the vocabulary is the
//! single source of truth so a new image type cannot be added without a variant.

use std::collections::BTreeSet;
use std::fmt;

use anyhow::{Context, bail};

/// One embeddable cover-art image type (Cover Art Archive vocabulary).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ImageType {
    /// Front cover.
    Front,
    /// Back cover.
    Back,
    /// Booklet page.
    Booklet,
    /// Medium (disc) image.
    Medium,
    /// Tray image.
    Tray,
    /// Obi strip.
    Obi,
    /// Spine image.
    Spine,
    /// Track/listing image.
    Track,
    /// Liner.
    Liner,
    /// Sticker.
    Sticker,
    /// Poster.
    Poster,
    /// Watermark.
    Watermark,
    /// Raw/unedited scan.
    RawUnedited,
    /// Matrix/runout.
    MatrixRunout,
    /// Top.
    Top,
    /// Bottom.
    Bottom,
    /// Panel.
    Panel,
    /// Other / unclassified.
    Other,
}

impl ImageType {
    /// All image types in canonical Cover Art Archive order.
    pub const ALL: &'static [ImageType] = &[
        ImageType::Front,
        ImageType::Back,
        ImageType::Booklet,
        ImageType::Medium,
        ImageType::Tray,
        ImageType::Obi,
        ImageType::Spine,
        ImageType::Track,
        ImageType::Liner,
        ImageType::Sticker,
        ImageType::Poster,
        ImageType::Watermark,
        ImageType::RawUnedited,
        ImageType::MatrixRunout,
        ImageType::Top,
        ImageType::Bottom,
        ImageType::Panel,
        ImageType::Other,
    ];

    /// Parses an image type token (canonical lowercase CAA name).
    #[must_use]
    pub fn from_token(token: &str) -> Option<ImageType> {
        match token {
            "front" => Some(ImageType::Front),
            "back" => Some(ImageType::Back),
            "booklet" => Some(ImageType::Booklet),
            "medium" => Some(ImageType::Medium),
            "tray" => Some(ImageType::Tray),
            "obi" => Some(ImageType::Obi),
            "spine" => Some(ImageType::Spine),
            "track" => Some(ImageType::Track),
            "liner" => Some(ImageType::Liner),
            "sticker" => Some(ImageType::Sticker),
            "poster" => Some(ImageType::Poster),
            "watermark" => Some(ImageType::Watermark),
            "raw/unedited" => Some(ImageType::RawUnedited),
            "matrix/runout" => Some(ImageType::MatrixRunout),
            "top" => Some(ImageType::Top),
            "bottom" => Some(ImageType::Bottom),
            "panel" => Some(ImageType::Panel),
            "other" => Some(ImageType::Other),
            _ => None,
        }
    }

    /// Returns the canonical CAA token for this image type.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            ImageType::Front => "front",
            ImageType::Back => "back",
            ImageType::Booklet => "booklet",
            ImageType::Medium => "medium",
            ImageType::Tray => "tray",
            ImageType::Obi => "obi",
            ImageType::Spine => "spine",
            ImageType::Track => "track",
            ImageType::Liner => "liner",
            ImageType::Sticker => "sticker",
            ImageType::Poster => "poster",
            ImageType::Watermark => "watermark",
            ImageType::RawUnedited => "raw/unedited",
            ImageType::MatrixRunout => "matrix/runout",
            ImageType::Top => "top",
            ImageType::Bottom => "bottom",
            ImageType::Panel => "panel",
            ImageType::Other => "other",
        }
    }
}

impl fmt::Display for ImageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Parsed `write_images` selection: which image types to embed and emit as
/// `coverart_*` link tags.
///
/// Grammar (same as `write_tags`):
/// - `all` or `*` means every image type
/// - `all,-name` or `-name` means every image type except `name`
/// - `name,name2` means only those image types
/// - unknown tokens are rejected
/// - an empty resolution is rejected
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteImages {
    include_all: bool,
    include: BTreeSet<ImageType>,
    exclude: BTreeSet<ImageType>,
}

impl Default for WriteImages {
    fn default() -> Self {
        Self { include_all: true, include: BTreeSet::new(), exclude: BTreeSet::new() }
    }
}

impl WriteImages {
    /// Parses a `write_images` expression.
    ///
    /// # Errors
    ///
    /// Returns an error when a token is unknown or the expression resolves to an
    /// empty selection.
    pub fn parse(raw: &str) -> anyhow::Result<Self> {
        let mut include_all = false;
        let mut include = BTreeSet::new();
        let mut exclude = BTreeSet::new();
        let mut explicit_none = false;

        for token in raw.split(',').map(str::trim).filter(|token| !token.is_empty()) {
            let (is_exclusion, name) = if let Some(rest) = token.strip_prefix('-') {
                (true, rest)
            } else if let Some(rest) = token.strip_prefix('!') {
                (true, rest)
            } else {
                (false, token)
            };
            let normalized = name.trim().to_ascii_lowercase();
            if normalized.is_empty() {
                continue;
            }
            if matches!(normalized.as_str(), "all" | "*") {
                if is_exclusion {
                    bail!("write_images: excluding 'all' is not supported");
                }
                include_all = true;
                continue;
            }
            if matches!(normalized.as_str(), "none" | "no" | "off") {
                if is_exclusion {
                    bail!("write_images: excluding 'none' is not supported");
                }
                explicit_none = true;
                continue;
            }
            let image_type = ImageType::from_token(&normalized).with_context(|| {
                let supported = ImageType::ALL
                    .iter()
                    .map(|image_type| image_type.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "write_images: unknown image type '{normalized}'; supported types: {supported}"
                )
            })?;
            if is_exclusion {
                exclude.insert(image_type);
            } else {
                include.insert(image_type);
            }
        }

        if explicit_none && (include_all || !include.is_empty() || !exclude.is_empty()) {
            bail!("write_images: 'none' cannot be combined with other selections");
        }
        if explicit_none {
            return Ok(Self { include_all: false, include, exclude });
        }

        // Exclusion-only (e.g. "-front") means "all minus exclusions", matching
        // the old caa_image_types grammar and the `all,-name` form.
        if !include_all && include.is_empty() && !exclude.is_empty() {
            include_all = true;
        }

        if !include_all && include.is_empty() && exclude.is_empty() {
            bail!("write_images: expression is empty; include at least one image type or 'all'");
        }

        let resolved = Self { include_all, include, exclude };
        if ImageType::ALL.iter().all(|image_type| !resolved.writes(*image_type)) {
            bail!(
                "write_images: selection resolved to an empty set; include at least one image type"
            );
        }

        Ok(resolved)
    }

    /// Returns true when `image_type` is selected for writing.
    #[must_use]
    pub fn writes(&self, image_type: ImageType) -> bool {
        if self.exclude.contains(&image_type) {
            return false;
        }
        if self.include_all {
            return true;
        }
        self.include.contains(&image_type)
    }
}

impl fmt::Display for WriteImages {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.include_all && self.include.is_empty() && self.exclude.is_empty() {
            return f.write_str("all");
        }
        if !self.include_all && self.include.is_empty() && self.exclude.is_empty() {
            return f.write_str("none");
        }
        let mut parts: Vec<String> = Vec::new();
        if self.include_all {
            parts.push("all".to_string());
        }
        for image_type in &self.include {
            if !self.include_all {
                parts.push(image_type.as_str().to_string());
            }
        }
        for image_type in &self.exclude {
            parts.push(format!("-{}", image_type.as_str()));
        }
        f.write_str(&parts.join(","))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_images_parses_all_includes_and_excludes() {
        assert!(WriteImages::parse("all").expect("all").writes(ImageType::Front));
        let exclude = WriteImages::parse("all,-matrix/runout").expect("all,-matrix/runout");
        assert!(!exclude.writes(ImageType::MatrixRunout));
        assert!(exclude.writes(ImageType::Front));
        let only = WriteImages::parse("front,back").expect("only");
        assert!(only.writes(ImageType::Front));
        assert!(only.writes(ImageType::Back));
        assert!(!only.writes(ImageType::Booklet));
        let error = WriteImages::parse("all,-nope").expect_err("unknown token");
        assert!(error.to_string().contains("nope"));
        assert!(WriteImages::parse("all,-all").is_err(), "an empty resolution is rejected");
    }

    #[test]
    fn write_images_exclusion_only_means_all_except_excluded() {
        let only_exclusion = WriteImages::parse("-front").expect("-front");
        assert!(!only_exclusion.writes(ImageType::Front));
        for kind in ImageType::ALL {
            if *kind == ImageType::Front {
                continue;
            }
            assert!(only_exclusion.writes(*kind), "-front must still write {}", kind.as_str());
        }

        let multi = WriteImages::parse("-front,-matrix/runout").expect("multi exclusion");
        assert!(!multi.writes(ImageType::Front));
        assert!(!multi.writes(ImageType::MatrixRunout));
        assert!(multi.writes(ImageType::Back));
        assert!(multi.writes(ImageType::Booklet));

        let slashed = WriteImages::parse("-matrix/runout").expect("slashed exclusion");
        assert!(!slashed.writes(ImageType::MatrixRunout));
        assert!(slashed.writes(ImageType::Front));

        let bang = WriteImages::parse("!front").expect("!front");
        assert!(!bang.writes(ImageType::Front));
        assert!(bang.writes(ImageType::Back));
    }

    #[test]
    fn write_images_exclusion_only_all_types_excluded_is_rejected() {
        let error = WriteImages::parse(
            "-front,-back,-booklet,-medium,-tray,-obi,-spine,-track,-liner,-sticker,-poster,-watermark,-raw/unedited,-matrix/runout,-top,-bottom,-panel,-other",
        )
        .expect_err("all types excluded");
        assert!(error.to_string().contains("empty"), "error mentions empty: {error}");
    }

    #[test]
    fn write_images_defaults_to_every_caa_type() {
        let images = WriteImages::default();
        for kind in ImageType::ALL {
            assert!(images.writes(*kind), "default must write {}", kind.as_str());
        }
        assert_eq!(images.to_string(), "all");
    }

    #[test]
    fn write_images_unknown_token_lists_supported_types() {
        let error = WriteImages::parse("front,bogus").expect_err("unknown token");
        let message = error.to_string();
        assert!(message.contains("bogus"), "message names the bad token: {message}");
        assert!(message.contains("front"), "message lists supported types: {message}");
        assert!(message.contains("matrix/runout"), "message lists supported types: {message}");
    }

    #[test]
    fn write_images_rejects_empty_selection() {
        let error = WriteImages::parse("all,-front,-back,-booklet,-medium,-tray,-obi,-spine,-track,-liner,-sticker,-poster,-watermark,-raw/unedited,-matrix/runout,-top,-bottom,-panel,-other")
            .expect_err("empty selection");
        assert!(error.to_string().contains("empty"), "error mentions empty: {error}");
    }

    #[test]
    fn image_type_round_trips_all_tokens() {
        for image_type in ImageType::ALL {
            let token = image_type.as_str();
            let parsed =
                ImageType::from_token(token).unwrap_or_else(|| panic!("token {token} must parse"));
            assert_eq!(*image_type, parsed);
        }
        assert_eq!(ImageType::ALL.len(), 18);
    }
}

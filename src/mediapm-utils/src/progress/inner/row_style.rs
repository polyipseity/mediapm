//! The one `TrackStatus` to row-style table.
//!
//! The renderer reads a child row's glyph and fill from here, and the tracked
//! snapshot reads the marker from here. This table owns that style choice.
//! The prefix renderer still picks marker colours from status.

use super::plan::RenderStyle;
use super::renderer::TrackStatus;

/// How a child row wears one terminal status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowStyle {
    /// Treatment of the row's spinner glyph while it animates.
    pub glyph: RenderStyle,
    /// Treatment of the row's completed fill.
    pub fill: RenderStyle,
    /// Prefix marker for this status, empty when the row carries none.
    pub marker: &'static str,
}

impl RowStyle {
    /// ANSI SGR foreground code matching the row's fill and count.
    #[must_use]
    pub const fn color_code(self) -> &'static str {
        self.fill.color_code()
    }
}

/// Style for a child row whose bar reached `status`.
///
/// Success and Warning both end a run, but only Success wears the done green;
/// a warning is yellow so a partial result never reads as a finished one.
#[must_use]
pub const fn row_style(status: TrackStatus) -> RowStyle {
    match status {
        TrackStatus::Active => {
            RowStyle { glyph: RenderStyle::Active, fill: RenderStyle::Active, marker: "" }
        }
        TrackStatus::Success => {
            RowStyle { glyph: RenderStyle::Done, fill: RenderStyle::Done, marker: "" }
        }
        TrackStatus::Failed => {
            RowStyle { glyph: RenderStyle::Failed, fill: RenderStyle::Failed, marker: "F" }
        }
        TrackStatus::Warning => {
            RowStyle { glyph: RenderStyle::Warning, fill: RenderStyle::Warning, marker: "W" }
        }
    }
}

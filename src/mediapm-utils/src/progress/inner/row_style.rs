//! The one `TrackStatus` to row-style table.
//!
//! The renderer reads a child row's glyph and fill from here, the tracked
//! snapshot reads the marker from here, and the shared marker renderer reads
//! both its letter and its colour from here. Nothing else maps a status to a
//! style.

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
        TrackStatus::Finalizing => {
            RowStyle { glyph: RenderStyle::Finalizing, fill: RenderStyle::Finalizing, marker: "" }
        }
    }
}

/// Render one bracketed status marker, taking its colour from [`row_style`].
///
/// Only a letter the table assigns to a terminal status gets a colour. A
/// caller that must emit plain text can keep the brackets without borrowing
/// the palette; a letter outside the table renders plain in either case. The
/// escapes occupy no visible columns.
#[must_use]
pub fn render_status_marker(marker: &str, colored: bool) -> String {
    if marker.is_empty() {
        return String::new();
    }
    let code = if colored {
        [TrackStatus::Failed, TrackStatus::Warning]
            .into_iter()
            .find(|status| row_style(*status).marker == marker)
            .map(|status| row_style(status).color_code())
    } else {
        None
    };
    match code {
        Some(code) => format!("\x1b[{code}m[{marker}]\x1b[0m"),
        None => format!("[{marker}]"),
    }
}

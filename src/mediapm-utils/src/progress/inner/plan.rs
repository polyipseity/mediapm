//! The frame as a value: one complete render plan per tick.
//!
//! Everything that reaches the terminal is computed here first, so the
//! writer in [`super::writer`] can emit exactly one repaint and a row can
//! never carry geometry from an older frame (spec §4.1).
//
use super::{FRAME_OVERHEAD_COLUMNS, PARKED_GLYPH, TICK_CHARS, visible_width};
use console::style;

/// Which color treatment a row renders with. A child row's value comes from
/// the shared [`super::row_style()`] table; the overall and blank rows are the
/// frame's own shapes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenderStyle {
    /// The pinned aggregate bar (`syncing tools`, `running workflows`).
    Overall,
    /// A child row still working (fill in yellow, spinner in green).
    Active,
    /// A successful row (fill in green, spinner dimmed white).
    Done,
    /// A warned row (fill and spinner in yellow).
    Warning,
    /// A failed row (fill and spinner in red).
    Failed,
    /// A row whose measured work is done but finalization remains: cyan,
    /// never the done green, because the outcome is not decided yet.
    Finalizing,
    /// A blank row: full-width spaces, no spinner, no fill.
    Blank,
}

impl RenderStyle {
    /// ANSI SGR foreground code for the style, matching the built-in palette.
    /// A blank row writes no color, so it has no code.
    #[must_use]
    pub const fn color_code(self) -> &'static str {
        match self {
            Self::Overall => "35",
            Self::Active | Self::Warning => "33",
            Self::Done => "32",
            Self::Failed => "31",
            Self::Finalizing => "36",
            Self::Blank => "",
        }
    }
}

/// Whether this row's spinner column cycles (spec R3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowAnimation {
    /// The row carries in-flight work; its spinner advances each frame.
    Animate,
    /// The row is parked; it renders a fixed glyph. The reason is carried
    /// for the debug seam and for tests that assert *why* a row is still.
    Static(&'static str),
}

/// One row of a [`FramePlan`]: final strings plus the numbers the fill
/// derives from. Geometry (prefix/suffix/fill widths) lives on the plan,
/// never on the row, so no row can outlive a settle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlanRow {
    /// Prefix, already truncated to `prefix_w`.
    pub prefix: String,
    /// Message (timing/status), already truncated to `suffix_w`.
    pub message: String,
    /// Work completed, for the fill ratio.
    pub position: u64,
    /// Work total, for the fill ratio.
    pub total: u64,
    /// Color treatment for the spinner glyph.
    pub style: RenderStyle,
    /// Color treatment for the filled run. The row table carries it
    /// separately from the glyph.
    pub fill: RenderStyle,
    /// Spinner policy for this row.
    pub animation: RowAnimation,
}

/// A complete frame: shared geometry plus the ordered rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FramePlan {
    /// Rows in screen order.
    pub rows: Vec<PlanRow>,
    /// Settled prefix width, shared by every row (spec F1).
    pub prefix_w: usize,
    /// Settled suffix width, shared by every row.
    pub suffix_w: usize,
    /// The settled fill width for the frame: the cells between the prefix
    /// and the message, at least `MIN_BAR_WIDTH`. Part of the width a
    /// `RenderStyle::Blank` row pads across — a blank row always matches the
    /// live rows' width on the same plan.
    pub fill_w: usize,
    /// Which spinner glyph this frame shows for [`RowAnimation::Animate`].
    pub spinner_index: usize,
}

impl FramePlan {
    /// Render every row into one terminal line each, in screen order.
    ///
    /// Pure: the plan carries the settled geometry, so no terminal access is
    /// needed and identical plans render identical lines. Color goes through
    /// [`console::style`], so enablement follows the same global switch
    /// indicatif's colors did (on for a TTY, off otherwise).
    pub(crate) fn render(&self) -> Vec<String> {
        self.rows.iter().map(|row| self.render_row(row)).collect()
    }

    /// Render one row into its final terminal line.
    ///
    /// Columns are the four fields every frame spends: spinner, prefix, fill,
    /// message, joined by single spaces. A `RenderStyle::Blank`
    /// row short-circuits to full-width spaces — neither glyph nor fill may
    /// appear on a row that must read as empty.
    fn render_row(&self, row: &PlanRow) -> String {
        if row.style == RenderStyle::Blank {
            // A blank row occupies exactly the width a live row draws on this
            // plan: spinner, three separators, both label slots and the fill.
            // The content is full-width spaces and nothing else: no glyph, no
            // fill.
            let columns = FRAME_OVERHEAD_COLUMNS + self.prefix_w + self.suffix_w + self.fill_w;
            return " ".repeat(columns);
        }
        let spinner = self.render_spinner(row);
        // Column alignment matches the template fields the old bar path
        // spelled out: the prefix is right-aligned in its slot and the
        // message left-aligned. The built-in label path usually returns a
        // pre-padded, full-width prefix (the pad is then a no-op), but the
        // client `BarLabelTruncation` path returns shorter strings, so the pad
        // direction decides where they sit in the column.
        let prefix = pad_left(&row.prefix, self.prefix_w);
        let message = pad_right(&row.message, self.suffix_w);
        let fill = self.render_fill(row);
        format!("{spinner} {prefix} {fill} {message}")
    }

    /// Render the spinner column: a style-colored tick char cycled by
    /// `spinner_index` for `RowAnimation::Animate`, an uncolored `·` for
    /// `RowAnimation::Static`.
    ///
    /// `TICK_CHARS` is a non-empty const, so the modulo divisor and the
    /// vector index are always valid.
    fn render_spinner(&self, row: &PlanRow) -> String {
        let RowAnimation::Animate = row.animation else {
            // A parked row never cycles (spec R3): fixed dot, no color.
            return PARKED_GLYPH.to_string();
        };
        let ticks: Vec<char> = TICK_CHARS.chars().collect();
        let glyph = ticks[self.spinner_index % ticks.len()];
        match row.style {
            RenderStyle::Done => style(glyph).white().dim().to_string(),
            RenderStyle::Warning => style(glyph).yellow().to_string(),
            RenderStyle::Failed => style(glyph).red().to_string(),
            // Finalizing is in-flight, not done: cyan keeps it moving and
            // keeps it away from the success green.
            RenderStyle::Finalizing => style(glyph).cyan().to_string(),
            // Unreachable: `render_row` returns full-width spaces for `Blank`.
            RenderStyle::Blank => String::new(),
            // Overall and Active share the green spinner.
            RenderStyle::Overall | RenderStyle::Active => style(glyph).green().to_string(),
        }
    }

    /// Render the fill column: the done run in the style's palette color and
    /// the rest dimmed, split across `fill_w` by `position / total`.
    ///
    /// Two cases render a full run instead of a ratio, both inherited from
    /// the `{wide_bar}` template this replaces:
    ///
    /// - `Done` draws a full bar regardless of position — a terminal success
    ///   reports the outcome, not an unfinished ratio
    ///   (`finished_child_stays_visible` pins the `0/5` full bar).
    /// - `total == 0` draws full rather than empty: indicatif rendered a
    ///   zero/zero bar as complete (pinned by
    ///   `zero_total_fill_depends_on_the_bar_style`, whose default-style
    ///   row expects `█` at `0/0`). A `WorkerSpinner` idle row never reaches
    ///   this arm — `layout.rs`'s guard pins its total to `1` — so it keeps
    ///   its all-`░` empty bar.
    ///
    /// `Warning` and `Failed` keep their actual fraction so the bar shows the
    /// work that completed before the warning or failure.
    fn render_fill(&self, row: &PlanRow) -> String {
        let done_columns =
            if matches!(row.fill, RenderStyle::Done) || row.total == 0 {
                self.fill_w
            } else {
                // Cap at `total` so the ratio stays within `fill_w`; `u128` keeps
                // the multiply from overflowing for a huge position.
                let capped = row.position.min(row.total);
                let scaled = u128::from(capped) * self.fill_w as u128 / u128::from(row.total);
                // `scaled <= fill_w` by the cap above, so this never truncates.
                usize::try_from(scaled).unwrap_or(self.fill_w)
            };
        let done_str = "█".repeat(done_columns);
        let rest_str = "░".repeat(self.fill_w - done_columns);
        let mut out = String::new();
        if !done_str.is_empty() {
            out.push_str(&done_fill_color(&done_str, row.fill));
        }
        if !rest_str.is_empty() {
            out.push_str(&style(rest_str).dim().to_string());
        }
        out
    }
}

/// Style the done run of a fill in its palette color: `magenta` for
/// `RenderStyle::Overall`, `yellow` for `Active` and `Warning`, `green` for
/// `Done`, `red` for `Failed`, and `cyan` for `Finalizing` (in flight, never
/// the done green).
///
/// `RenderStyle::Blank` is unreachable here: `render_row` short-circuits it
/// to full-width spaces before any fill is built, so its arm returns the run
/// unstyled rather than picking a color a blank row must never show.
fn done_fill_color(run: &str, render_style: RenderStyle) -> String {
    match render_style {
        RenderStyle::Overall => style(run).magenta().to_string(),
        RenderStyle::Active | RenderStyle::Warning => style(run).yellow().to_string(),
        RenderStyle::Done => style(run).green().to_string(),
        RenderStyle::Failed => style(run).red().to_string(),
        RenderStyle::Finalizing => style(run).cyan().to_string(),
        RenderStyle::Blank => run.to_string(),
    }
}

/// Right-pad `s` with spaces to exactly `width` visible columns, truncating
/// from the right when it is longer — the contract `{msg:<width}` provided.
fn pad_right(s: &str, width: usize) -> String {
    let kept = truncate_visible(s, width);
    let mut out = kept;
    let pad = width.saturating_sub(visible_width(&out));
    out.push_str(&" ".repeat(pad));
    out
}

/// Left-pad `s` with spaces to exactly `width` visible columns, truncating
/// from the right when it is longer — the contract `{prefix:>width}` provided.
fn pad_left(s: &str, width: usize) -> String {
    let kept = truncate_visible(s, width);
    let pad = width.saturating_sub(visible_width(&kept));
    let mut out = " ".repeat(pad);
    out.push_str(&kept);
    out
}

/// Truncate `s` to at most `width` visible characters, keeping ANSI escape
/// sequences (zero columns) intact; returns `s` unchanged when it already
/// fits.
fn truncate_visible(s: &str, width: usize) -> String {
    if visible_width(s) <= width {
        return s.to_string();
    }
    let mut out = String::new();
    let mut visible = 0;
    let mut in_escape = false;
    for c in s.chars() {
        if in_escape {
            out.push(c);
            if c == 'm' {
                in_escape = false;
            }
        } else if c == '\x1b' {
            in_escape = true;
            out.push(c);
        } else if visible < width {
            out.push(c);
            visible += 1;
        } else {
            break;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::super::components::visible_width;
    use super::*;

    /// One rendered line per style, compared against `console`'s own output
    /// so the color authority is the library, not a hard-coded escape.
    ///
    /// Colors are forced on for this test: `nextest` runs each test in its
    /// own process, so the global switch cannot leak to a sibling.
    #[test]
    fn render_styles_match_their_console_palette() {
        use console::style;
        console::set_colors_enabled(true);

        let row = |style, animation| PlanRow {
            prefix: "media-tagger 0.0.0 [fch]".to_string(),
            message: "189/189 0s".to_string(),
            position: 3,
            total: 6,
            style,
            fill: style,
            animation,
        };
        let plan = FramePlan {
            rows: vec![row(RenderStyle::Active, RowAnimation::Animate)],
            prefix_w: 25,
            suffix_w: 12,
            fill_w: 6,
            spinner_index: 0,
        };
        let line = &plan.render()[0];

        // Fill: 3/6 of the run in yellow, the rest dim (template `yellow/dim`).
        assert!(
            line.contains(&format!("{}{}", style("███").yellow(), style("░░░").dim())),
            "active fill must be yellow/dim; got {line:?}"
        );
        // A cycling row starts on the first tick char of TICK_CHARS.
        let first = super::TICK_CHARS.chars().next().expect("tick chars");
        assert!(line.starts_with(&format!("{} ", style(first).green())), "got {line:?}");

        // A warned row is yellow but keeps its actual fraction; no part of the
        // line may still be green.
        let warning_plan = FramePlan {
            rows: vec![row(RenderStyle::Warning, RowAnimation::Animate)],
            ..plan.clone()
        };
        let warning_line = &warning_plan.render()[0];
        assert!(
            warning_line.contains(&format!("{}{}", style("███").yellow(), style("░░░").dim())),
            "warning fill must be fractional and yellow; got {warning_line:?}"
        );
        assert!(
            warning_line.starts_with(&format!("{} ", style(first).yellow())),
            "warning glyph must be yellow; got {warning_line:?}"
        );
        assert!(
            !warning_line.contains("\x1b[32m"),
            "a warning row must never be green; got {warning_line:?}"
        );
    }

    /// A warning row keeps its actual fraction in yellow.
    #[test]
    fn warning_row_draws_fractional_bar_in_yellow() {
        use console::style;
        console::set_colors_enabled(true);

        let plan = FramePlan {
            rows: vec![PlanRow {
                prefix: "warn".to_string(),
                message: "1/4".to_string(),
                position: 1,
                total: 4,
                style: RenderStyle::Warning,
                fill: RenderStyle::Warning,
                animation: RowAnimation::Static("terminal"),
            }],
            prefix_w: 4,
            suffix_w: 3,
            fill_w: 6,
            spinner_index: 0,
        };
        // 1/4 of 6 cells = 1 cell.
        assert_eq!(
            plan.render()[0],
            format!("· warn {}{} 1/4", style("█").yellow(), style("░░░░░").dim())
        );
    }

    /// A failed row keeps its actual fraction in red.
    #[test]
    fn failed_row_draws_fractional_bar_in_red() {
        use console::style;
        console::set_colors_enabled(true);

        let plan = FramePlan {
            rows: vec![PlanRow {
                prefix: "fail".to_string(),
                message: "2/5".to_string(),
                position: 2,
                total: 5,
                style: RenderStyle::Failed,
                fill: RenderStyle::Failed,
                animation: RowAnimation::Static("terminal"),
            }],
            prefix_w: 4,
            suffix_w: 3,
            fill_w: 6,
            spinner_index: 0,
        };
        // 2/5 of 6 cells = 2 cells.
        assert_eq!(
            plan.render()[0],
            format!("· fail {}{} 2/5", style("██").red(), style("░░░░").dim())
        );
    }

    /// A parked row renders a fixed dot and never the cycle (spec R3/D4).
    #[test]
    fn static_rows_render_a_fixed_dot() {
        let plan = FramePlan {
            rows: vec![PlanRow {
                prefix: "[idle]".to_string(),
                message: "22s".to_string(),
                position: 0,
                total: 0,
                style: RenderStyle::Active,
                fill: RenderStyle::Active,
                animation: RowAnimation::Static("idle"),
            }],
            prefix_w: 6,
            suffix_w: 4,
            fill_w: 4,
            spinner_index: 3,
        };
        assert!(
            plan.render()[0].starts_with("· "),
            "a parked row must not show the spinner cycle; got {:?}",
            plan.render()[0]
        );
    }

    /// Geometry is shared: every row of one plan pads to the same columns.
    #[test]
    fn every_row_pads_to_the_shared_geometry() {
        let plan = FramePlan {
            rows: vec![
                PlanRow {
                    prefix: "a".into(),
                    message: "1s".into(),
                    position: 0,
                    total: 1,
                    style: RenderStyle::Active,
                    fill: RenderStyle::Active,
                    animation: RowAnimation::Animate,
                },
                PlanRow {
                    prefix: "longer prefix".into(),
                    message: "22s".into(),
                    position: 1,
                    total: 2,
                    style: RenderStyle::Active,
                    fill: RenderStyle::Active,
                    animation: RowAnimation::Animate,
                },
            ],
            prefix_w: 13,
            suffix_w: 3,
            fill_w: 6,
            spinner_index: 1,
        };
        let rendered = plan.render();
        let widths: Vec<usize> = rendered.iter().map(|l| visible_width(l)).collect();
        assert_eq!(widths[0], widths[1], "one settle, one width: {rendered:?}");
    }

    /// A blank row draws exactly as wide as the live rows on the same plan,
    /// so it pads across the same spinner, separators, label slots and fill.
    #[test]
    fn blank_row_matches_live_width() {
        {
            let plan = FramePlan {
                rows: vec![
                    PlanRow {
                        prefix: "a".into(),
                        message: "1s".into(),
                        position: 0,
                        total: 1,
                        style: RenderStyle::Active,
                        fill: RenderStyle::Active,
                        animation: RowAnimation::Animate,
                    },
                    PlanRow {
                        prefix: String::new(),
                        message: String::new(),
                        position: 0,
                        total: 0,
                        style: RenderStyle::Blank,
                        fill: RenderStyle::Blank,
                        animation: RowAnimation::Static("cleared"),
                    },
                ],
                prefix_w: 4,
                suffix_w: 3,
                fill_w: 6,
                spinner_index: 0,
            };
            let rendered = plan.render();
            assert_eq!(
                visible_width(&rendered[0]),
                visible_width(&rendered[1]),
                "blank row must match the live width: {rendered:?}"
            );
        }
    }

    /// A finalizing row wears cyan on its spinner and fill, never the success
    /// green, and its fill follows the ratio instead of forcing full. At the
    /// total the bar is full cyan, still not green.
    #[test]
    fn finalizing_row_renders_cyan_and_never_green() {
        use console::style;
        console::set_colors_enabled(true);

        let first = super::TICK_CHARS.chars().next().expect("tick chars");
        let plan = FramePlan {
            rows: vec![PlanRow {
                prefix: "p".to_string(),
                message: "4/10 persisting".to_string(),
                position: 4,
                total: 10,
                style: RenderStyle::Finalizing,
                fill: RenderStyle::Finalizing,
                animation: RowAnimation::Animate,
            }],
            prefix_w: 1,
            suffix_w: 15,
            fill_w: 6,
            spinner_index: 0,
        };
        let line = &plan.render()[0];
        assert!(
            line.starts_with(&format!("{} ", style(first).cyan())),
            "finalizing spinner must be cyan; got {line:?}"
        );
        // 4/10 of six cells is two done cells: the ratio scales, it is not
        // forced full the way Done and Warning are.
        assert!(
            line.contains(&format!("{}{}", style("██").cyan(), style("░░░░").dim())),
            "partial finalizing fill must scale in cyan; got {line:?}"
        );
        assert!(!line.contains("\x1b[32m"), "a finalizing row must never be green; got {line:?}");

        let mut full = plan.clone();
        full.rows[0].position = 10;
        let full_line = &full.render()[0];
        assert!(
            full_line.contains(&style("██████").cyan().to_string()),
            "a finalizing bar at its total is full cyan; got {full_line:?}"
        );
        assert!(
            !full_line.contains("\x1b[32m"),
            "a full finalizing bar must not turn green; got {full_line:?}"
        );
    }

    /// The bar is drawn from `fill`, not from the glyph style. With a dim
    /// white tick and a failed fill at 1/4, the row shows one red cell and
    /// five dim cells; reading the glyph instead would draw a full green bar.
    #[test]
    fn fill_style_drives_the_bar_when_it_differs_from_the_glyph() {
        use console::style;
        console::set_colors_enabled(true);

        let first = super::TICK_CHARS.chars().next().expect("tick chars");
        let plan = FramePlan {
            rows: vec![PlanRow {
                prefix: "split".to_string(),
                message: "1/4".to_string(),
                position: 1,
                total: 4,
                style: RenderStyle::Done,
                fill: RenderStyle::Failed,
                animation: RowAnimation::Animate,
            }],
            prefix_w: 5,
            suffix_w: 3,
            fill_w: 6,
            spinner_index: 0,
        };
        assert_eq!(
            plan.render()[0],
            format!(
                "{} split {}{} 1/4",
                style(first).white().dim(),
                style("█").red(),
                style("░░░░░").dim()
            )
        );
    }
}

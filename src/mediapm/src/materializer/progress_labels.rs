//! Client-defined bar-label truncation for materialization progress.
//!
//! A child row splits its identity across the bar: status, media id and
//! variant on the left, elapsed and entry name on the right. The overall row
//! keeps its pinned [`OVERALL_LABEL`] name on the left and the count, elapsed,
//! rate and ETA on the right. No phase tag is drawn; the fraction and the
//! outcome colour already say what the row is doing and how it ended.
//!
//! Each identity field is capped before it reaches the row
//! ([`ENTRY_NAME_MAX_WIDTH`], [`MEDIA_ID_MAX_WIDTH`],
//! [`VARIANT_MAX_WIDTH`]), and a child row reserves no suffix width
//! ([`BarLabelTruncation::suffix_reserved_width`]), so the fill keeps its
//! columns at ordinary terminal widths instead of being pinned at its floor
//! by a long name.
//!
//! [`MaterializationBarLabel`] owns its field names and truncation order
//! independently of the conductor's `StepBarLabel` and `WorkerBarLabel`,
//! which live in `mediapm-conductor` and are not visible to rustdoc from
//! this crate.

use mediapm_utils::progress::{
    BarLabelTruncation, Brackets, Segment, SuffixComponents, fit_segments, render_colored_tally,
    render_finalizing_word, render_status_marker, visible_width,
};

/// Name of the overall bar, pinned by `sync_hierarchy` when it opens the bar.
///
/// A child row names a hierarchy entry instead. The overall row carries only
/// this name, and the example screens quote the same seed, so the label can
/// tell the two apart without a separate role field.
pub(crate) const OVERALL_LABEL: &str = "materializing";

/// Columns an `entry_name` may occupy, marker included.
///
/// The name is the row's only suffix field and the widest one, so an uncapped
/// name is what starves the bar: a 59-65 column YouTube-style basename takes
/// the whole suffix slot and leaves the fill at its floor. Forty columns keep
/// the discriminating tail (a title's end and the extension) while leaving
/// the fill room at ordinary terminal widths.
const ENTRY_NAME_MAX_WIDTH: usize = 40;

/// Columns a `media_id` may occupy.
///
/// The id is the row's identity on the left and yields after the variant, so
/// the cap bounds what it can ever take from the fill. Twenty-four holds
/// `youtube.dQw4w9WgXcQ` whole.
const MEDIA_ID_MAX_WIDTH: usize = 24;

/// Columns a `variant`'s own text may occupy, brackets aside.
///
/// The cap bounds the text only: the square brackets are decoration drawn
/// outside it, so a whole variant segment can reach two columns more than the
/// cap while a shortened one renders bare. Twelve holds `thumbnails` whole.
/// Variant identity preserves its prefix, so truncation keeps the leading
/// characters rather than the tail.
const VARIANT_MAX_WIDTH: usize = 12;

/// Character that marks where an `entry_name` was cut.
///
/// One column, and it sits at the head because the name keeps its tail. The
/// cap counts it, so a capped name is exactly [`ENTRY_NAME_MAX_WIDTH`]
/// columns rather than one more.
const ELISION_MARKER: char = '\u{2026}';

/// Truncation order for a materialization bar.
///
/// Segments are ordered most important first and yield from the tail. A
/// child prefix is `status_marker`, `media_id`, `variant`; its suffix is
/// `elapsed`, `entry_name`. The overall prefix is the `entry_name`, and its
/// suffix is `count/total`, `elapsed`, `rate`, `eta`.
///
/// The order is the whole mechanism. `fit_segments` drops from the tail
/// unconditionally and shrinks elastic fields from the tail too, so a field
/// listed later gives up columns first. A narrowing child row therefore
/// spends the media id before the variant, while the variant keeps its
/// brackets matched while shrinking; the entry name on the right keeps its
/// extension-bearing tail.
///
/// Brackets are decoration, not text. A single-member bracketed field shrinks
/// inside its brackets, so it never becomes half a pair or an empty `[]`. The
/// status marker is kept whole because a clipped `[W]` or `[F]` would leave a
/// failed row reading like a succeeded one. The media id is bare so it takes
/// no columns for decoration.
///
/// An embedded bracket group inside a projected filename
/// (`... [youtube.dQw4w9WgXcQ].link.mkv`) is filename text and is cut blind
/// like any other text. The media id on the left is the identity a narrow
/// row has to keep, not a second copy embedded in the name.
#[derive(Debug, Clone, Default)]
pub struct MaterializationBarLabel {
    /// Terminal-state marker, rendered bracketed as `[F]` or `[W]`. Empty
    /// when the entry has no status, in which case the segment is omitted.
    pub status_marker: String,
    /// Identity the row is materializing for, rendered bare, e.g.
    /// `youtube.dQw4w9WgXcQ`. Elastic, so an id longer than its column
    /// budget shortens from the front and keeps the tail that discriminates
    /// it from its siblings. A playlist entry carries no media id, so its
    /// row passes the hierarchy id here (empty omits the segment).
    pub media_id: String,
    /// Variant this row writes, rendered bracketed, e.g. `[remaster]`.
    /// Elastic, shortened from the end so it keeps its leading identity (for
    /// example `video_` in `video_untagged`). A child row always names one; only
    /// the overall bar is empty.
    pub variant: String,
    /// Basename of the hierarchy entry, e.g. `"song.mkv"`. On a child row
    /// this is the whole suffix, cut from the left so the extension survives.
    /// On the overall row it is the prefix.
    pub entry_name: String,
}

impl MaterializationBarLabel {
    /// Whether this label belongs to the overall bar rather than a child row.
    ///
    /// The overall bar is opened with the pinned [`OVERALL_LABEL`] seed and
    /// carries no child identity. Production child rows carry a media id, a
    /// variant or a status marker; the example's child rows carry a basename
    /// other than this seed. Checking the name and the three identity fields
    /// keeps a marked entry on the child side.
    fn is_overall(&self) -> bool {
        self.entry_name == OVERALL_LABEL
            && self.media_id.is_empty()
            && self.variant.is_empty()
            && self.status_marker.is_empty()
    }

    /// Build the prefix segments, most important first.
    ///
    /// The overall row keeps its name here. A child row keeps its status,
    /// media id and variant here, in that order, and leaves the entry name to
    /// the suffix. The marker leads so width pressure sheds the identity
    /// before it sheds the field that says whether the row went wrong. The
    /// media id yields before the variant.
    fn prefix_segments(&self) -> Vec<Segment> {
        let mut segs = Vec::new();
        if self.is_overall() {
            if !self.entry_name.is_empty() {
                segs.push(Segment::elastic(self.entry_name.clone()));
            }
            return segs;
        }
        let marker = render_status_marker(&self.status_marker, true);
        if !marker.is_empty() {
            segs.push(Segment::keep(marker));
        }
        if !self.media_id.is_empty() {
            segs.push(
                Segment::elastic(cap_tail(&self.media_id, MEDIA_ID_MAX_WIDTH).0).yield_priority(1),
            );
        }
        if !self.variant.is_empty() {
            let (variant, _) = cap_head(&self.variant, VARIANT_MAX_WIDTH);
            segs.push(Segment::elastic_head(variant).brackets(Brackets::Square));
        }
        segs
    }

    /// Build the suffix segments, most important first.
    ///
    /// A child row shows elapsed and its entry name. The overall row takes the
    /// count, elapsed, rate and ETA out of the merged `SuffixComponents`; the
    /// rate and ETA are kept whole rather than clipped into meaningless
    /// fragments.
    fn suffix_segments(&self, suffix: &SuffixComponents, color_code: &str) -> Vec<Segment> {
        let mut segs = Vec::new();
        if self.is_overall() {
            if !suffix.count.is_empty() && !suffix.total.is_empty() {
                segs.push(Segment::keep(render_colored_tally(
                    &suffix.count,
                    &suffix.total,
                    color_code,
                )));
            }
            if !suffix.elapsed.is_empty() {
                segs.push(Segment::keep(suffix.elapsed.clone()));
            }
            if suffix.finalizing {
                segs.push(Segment::keep(render_finalizing_word()));
            }
            if let Some(ref rate) = suffix.rate {
                segs.push(Segment::keep(rate.clone()));
            }
            if let Some(ref eta) = suffix.eta {
                segs.push(Segment::keep(eta.clone()));
            }
            return segs;
        }
        if !suffix.elapsed.is_empty() {
            segs.push(Segment::keep(suffix.elapsed.clone()));
        }
        if suffix.finalizing {
            segs.push(Segment::keep(render_finalizing_word()));
        }
        if !self.entry_name.is_empty() {
            segs.push(Segment::elastic(elide_start(&self.entry_name, ENTRY_NAME_MAX_WIDTH)));
        }
        segs
    }
}

/// Shorten `text` to at most `max_width` columns, keeping its tail, and say
/// whether anything was cut.
///
/// Media ids and entry names preserve their suffix, so a value that must
/// shrink keeps its trailing characters. Variant identity keeps its prefix
/// instead ([`cap_head`]).
///
/// The caller decides what a cut costs: a decorated field drops its brackets, a
/// bare one is just shorter.
fn cap_tail(text: &str, max_width: usize) -> (String, bool) {
    let len = text.chars().count();
    if len <= max_width {
        return (text.to_string(), false);
    }
    (text.chars().skip(len - max_width).collect(), true)
}

/// Shorten `text` to at most `max_width` columns, keeping its head, and say
/// whether anything was cut.
///
/// Variant identity preserves its prefix (for example `video_` in
/// `video_untagged`), so a variant that must shrink keeps its leading
/// characters. Media ids and entry names keep their tail instead
/// ([`cap_tail`]).
fn cap_head(text: &str, max_width: usize) -> (String, bool) {
    let len = text.chars().count();
    if len <= max_width {
        return (text.to_string(), false);
    }
    (text.chars().take(max_width).collect(), true)
}

/// Shorten `text` to at most `max_width` columns, keeping its tail and marking
/// the cut with [`ELISION_MARKER`].
///
/// The marker is part of the budget, so the result is never wider than
/// `max_width`. A name that already fits is returned unchanged and unmarked.
fn elide_start(text: &str, max_width: usize) -> String {
    let len = text.chars().count();
    if len <= max_width {
        return text.to_string();
    }
    if max_width == 0 {
        return String::new();
    }
    let keep = max_width - 1;
    let mut out = String::with_capacity(max_width);
    out.push(ELISION_MARKER);
    out.extend(text.chars().skip(len - keep));
    out
}

impl BarLabelTruncation for MaterializationBarLabel {
    fn truncate_prefix(&self, max_width: usize) -> String {
        fit_segments(&self.prefix_segments(), max_width)
    }

    fn truncate_suffix(&self, max_width: usize, suffix: &SuffixComponents) -> String {
        self.truncate_suffix_colored(max_width, suffix, "")
    }

    fn truncate_suffix_colored(
        &self,
        max_width: usize,
        suffix: &SuffixComponents,
        color_code: &str,
    ) -> String {
        fit_segments(&self.suffix_segments(suffix, color_code), max_width)
    }

    /// A child row reserves its fixed suffix segments (elapsed/finalizing) but
    /// not the elastic `entry_name`, so the layout may squeeze the name rather
    /// than the prefix. The overall row reserves the `keep` segments its suffix
    /// renders: its tally always, and elapsed/rate/ETA only once the renderer
    /// has measured them (early frames carry neither).
    fn suffix_reserved_width(&self, max_width: usize, suffix: &SuffixComponents) -> usize {
        if self.is_overall() {
            return visible_width(&self.truncate_suffix(max_width, suffix));
        }
        let mut segs = Vec::new();
        if !suffix.elapsed.is_empty() {
            segs.push(Segment::keep(suffix.elapsed.clone()));
        }
        if suffix.finalizing {
            segs.push(Segment::keep(render_finalizing_word()));
        }
        visible_width(&fit_segments(&segs, max_width))
    }
}

/// Split a relative path into `(entry_path, entry_name)`.
///
/// The first element is everything before the last `/` and the second is the
/// basename, which is what [`MaterializationBarLabel::entry_name`] holds. A
/// path with no `/` yields `("", path)`, so a caller can pass the result
/// straight into the label without special-casing a bare filename.
///
/// This is the split the materializer applies in `prepare_hierarchy_entry`
/// when it opens a bar, so an entry path outside the library, such as the
/// `mediapm_progress_materialize` example, renders the same label the
/// library renders instead of splitting the path a second way.
#[must_use]
pub fn split_entry_path(path: &str) -> (&str, &str) {
    match path.rfind('/') {
        Some(pos) => (&path[..pos], &path[pos + 1..]),
        None => ("", path),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_auto_timing() -> SuffixComponents {
        SuffixComponents::default()
    }

    /// A child row puts the status, the media id and the bracketed variant on
    /// the left, and elapsed plus the entry name on the right.
    ///
    /// Moving the entry name back into the prefix, or bracketing the media id,
    /// is the break this catches. Rate and ETA stay off the child suffix; the
    /// elapsed time is shown alongside the entry name.
    #[test]
    fn child_materialization_label_puts_entry_on_the_right() {
        let label = MaterializationBarLabel {
            status_marker: "W".into(),
            media_id: "youtube.dQw4w9WgXcQ".into(),
            variant: "video".into(),
            entry_name: "video.mkv".into(),
        };
        let auto = SuffixComponents {
            elapsed: "0m12s".into(),
            rate: Some("0/d".into()),
            eta: Some("[0m03s]".into()),
            ..Default::default()
        };
        assert_eq!(label.truncate_prefix(80), "\x1b[33m[W]\x1b[0m youtube.dQw4w9WgXcQ [video]");
        assert_eq!(label.truncate_suffix(80, &auto), "0m12s video.mkv");
        assert!(!label.truncate_suffix(80, &auto).contains("0/d"));
        assert!(!label.truncate_suffix(80, &auto).contains("[0m03s]"));
    }

    /// A materialized entry's terminal marker wears the workflow palette.
    /// A bare bracket here would leave a failed file looking like a warning
    /// was only pending, while the worker slots carry red and yellow.
    #[test]
    fn materialization_status_markers_carry_their_own_colors() {
        let label = |marker: &str| MaterializationBarLabel {
            status_marker: marker.into(),
            ..Default::default()
        };
        assert_eq!(label("F").truncate_prefix(80), "\x1b[31m[F]\x1b[0m");
        assert_eq!(label("W").truncate_prefix(80), "\x1b[33m[W]\x1b[0m");
        assert_eq!(label("").truncate_prefix(80), "");
    }

    /// The overall row keeps the tally, elapsed, and the derived rate and ETA
    /// on the right. The tally uses the code the renderer passes, so it shares
    /// the overall bar's colour.
    ///
    /// A child suffix installed here would hide the count, so this pins the
    /// only row that is allowed to draw those fields.
    #[test]
    fn overall_materialization_label_puts_count_rate_and_eta_on_the_right() {
        let label =
            MaterializationBarLabel { entry_name: "materializing".into(), ..Default::default() };
        let auto = SuffixComponents {
            count: "2".into(),
            total: "5".into(),
            elapsed: "0m12s".into(),
            rate: Some("1.2 MiB/s".into()),
            eta: Some("[0m03s]".into()),
            ..Default::default()
        };
        assert_eq!(label.truncate_prefix(80), "materializing");
        assert_eq!(label.truncate_suffix(80, &auto), "2/5 0m12s 1.2 MiB/s [0m03s]");
    }

    /// The overall tally wears the colour of the bar next to it. A plain
    /// count beside a coloured fill is the mismatch this pins.
    #[test]
    fn overall_tally_uses_the_renderer_color_code() {
        let label =
            MaterializationBarLabel { entry_name: "materializing".into(), ..Default::default() };
        let auto = SuffixComponents { count: "2".into(), total: "5".into(), ..Default::default() };
        assert_eq!(label.truncate_suffix_colored(80, &auto, "35"), "\x1b[35m2/5\x1b[0m");
    }

    /// The child prefix carries identity only, so a wide terminal never
    /// repeats the entry name on both sides of the bar.
    #[test]
    fn child_prefix_drops_the_entry_name_and_keeps_media_and_variant() {
        let label = MaterializationBarLabel {
            media_id: "media-001".into(),
            variant: "1080p".into(),
            entry_name: "Movie (2024).mkv".into(),
            ..Default::default()
        };
        assert_eq!(label.truncate_prefix(80), "media-001 [1080p]");
    }

    /// The entry name sits in the suffix and elides from the left, so what it
    /// keeps is its tail: the extension-bearing end.
    ///
    /// `e (2024).mkv` beats `Movie (2024)...`: a name cut from the front
    /// still says which file the row is writing, while a name cut from the
    /// back loses the suffix that names the format.
    #[test]
    fn the_entry_name_in_the_suffix_elides_from_the_left_and_keeps_its_extension() {
        let label =
            MaterializationBarLabel { entry_name: "Movie (2024).mkv".into(), ..Default::default() };
        assert_eq!(label.truncate_suffix(12, &no_auto_timing()), "e (2024).mkv");
        assert_eq!(label.truncate_suffix(4, &no_auto_timing()), ".mkv");
    }

    /// Under width pressure the child prefix yields the media id before the
    /// variant, and a shortened variant keeps its brackets matched.
    #[test]
    fn narrow_child_prefix_yields_media_id_then_variant() {
        let label = MaterializationBarLabel {
            media_id: "media-001".into(),
            variant: "1080p".into(),
            entry_name: "Movie (2024).mkv".into(),
            ..Default::default()
        };
        assert_eq!(label.truncate_prefix(18), "media-001 [1080p]");
        // media id shrinks first (keeps its tail), variant stays bracketed
        assert_eq!(label.truncate_prefix(12), "-001 [1080p]");
        // media id gone, variant still bracketed
        assert_eq!(label.truncate_prefix(7), "[1080p]");
        // variant shrinks from the end inside brackets, keeping its prefix (never half/empty [])
        assert_eq!(label.truncate_prefix(5), "[108]");
        assert_eq!(label.truncate_prefix(3), "[1]");
        assert_eq!(label.truncate_prefix(2), "");
    }

    /// The identity fields are capped before the row sees them: the media id
    /// keeps its tail at [`MEDIA_ID_MAX_WIDTH`], and a variant past
    /// [`VARIANT_MAX_WIDTH`] keeps its prefix inside matched brackets.
    ///
    /// Without the caps a live id and variant alone take the prefix past what
    /// the widest label can have, and the fill pays for it.
    #[test]
    fn identity_fields_are_capped_before_the_row_sees_them() {
        let label = MaterializationBarLabel {
            media_id: "0123456789abcdefghijklmnopqrstuv".into(),
            variant: "a-very-long-variant".into(),
            ..Default::default()
        };
        assert_eq!(label.truncate_prefix(80), "89abcdefghijklmnopqrstuv [a-very-long-]");
    }

    /// A variant longer than [`VARIANT_MAX_WIDTH`] keeps its prefix so the
    /// leading identity (for example `video_`) survives the cap. When width
    /// pressure shrinks it further it keeps that same prefix.
    #[test]
    fn variant_cap_keeps_its_prefix() {
        let label =
            MaterializationBarLabel { variant: "video_untagged".into(), ..Default::default() };
        // Capped at VARIANT_MAX_WIDTH (12): keeps the prefix.
        assert_eq!(label.truncate_prefix(80), "[video_untagg]");

        // Exact-width (12 chars) is unchanged.
        let exact =
            MaterializationBarLabel { variant: "video_untagg".into(), ..Default::default() };
        assert_eq!(exact.truncate_prefix(80), "[video_untagg]");

        // Shorter than the cap is unchanged.
        let short = MaterializationBarLabel { variant: "video".into(), ..Default::default() };
        assert_eq!(short.truncate_prefix(80), "[video]");

        // Under width pressure the variant keeps its prefix.
        assert_eq!(label.truncate_prefix(7), "[video]");
    }

    /// The entry-name cap is tail-keeping and marked, and the marker counts
    /// toward the cap: the result is exactly [`ENTRY_NAME_MAX_WIDTH`] columns,
    /// never one more.
    #[test]
    fn a_capped_entry_name_keeps_its_tail_under_the_marker() {
        let label = MaterializationBarLabel { entry_name: "x".repeat(70), ..Default::default() };
        let out = label.truncate_suffix(80, &no_auto_timing());
        assert_eq!(out, format!("{ELISION_MARKER}{}", "x".repeat(ENTRY_NAME_MAX_WIDTH - 1)));
        assert_eq!(out.chars().count(), ENTRY_NAME_MAX_WIDTH);
    }

    /// A child row with no entry name draws no suffix and reserves none, so
    /// the whole line belongs to its identity.
    ///
    /// The zero-width case is the layout's floor: a reservation computed from
    /// an absent suffix must stay zero rather than becoming the width of the
    /// spaces the renderer would have joined it with.
    #[test]
    fn a_child_row_with_no_entry_name_reserves_no_suffix_width() {
        let label = MaterializationBarLabel {
            media_id: "media-001".into(),
            variant: "1080p".into(),
            ..Default::default()
        };
        assert_eq!(label.truncate_suffix(0, &no_auto_timing()), "");
        assert_eq!(label.suffix_reserved_width(0, &no_auto_timing()), 0);
        assert_eq!(label.truncate_prefix(80), "media-001 [1080p]");
    }

    /// A total that moves keeps the overall row's elapsed, rate and ETA beside
    /// the new tally, and the reservation follows the rendered width.
    ///
    /// The total grows while the position does not, so the two frames differ
    /// only in the denominator; a label that dropped the derived fields when
    /// the total changed would lose them for most of a run.
    #[test]
    fn a_moving_total_keeps_rate_and_eta_on_the_overall_row() {
        let label =
            MaterializationBarLabel { entry_name: OVERALL_LABEL.into(), ..Default::default() };
        let suffix = |total: &str| SuffixComponents {
            count: "39".into(),
            total: total.into(),
            elapsed: "0m05s".into(),
            rate: Some("2.1 files/s".into()),
            eta: Some("[0m01s]".into()),
            ..Default::default()
        };
        let before = label.truncate_suffix(80, &suffix("40"));
        let after = label.truncate_suffix(80, &suffix("41"));
        assert_eq!(before, "39/40 0m05s 2.1 files/s [0m01s]");
        assert_eq!(after, "39/41 0m05s 2.1 files/s [0m01s]");
        assert_eq!(label.suffix_reserved_width(80, &suffix("41")), after.len());
    }

    /// A child row reserves no suffix width when it has no elapsed/finalizing,
    /// because its only remaining suffix field is the capped elastic entry name.
    ///
    /// Reserving it whole is what pinned the fill at its floor: the prefix then
    /// took only what the suffix left over, at every width.
    #[test]
    fn a_child_row_reserves_no_suffix_width() {
        let label = MaterializationBarLabel {
            media_id: "youtube.dQw4w9WgXcQ".into(),
            variant: "video".into(),
            entry_name: "Never Gonna Give You Up [youtube.dQw4w9WgXcQ]".into(),
            ..Default::default()
        };
        assert_eq!(label.suffix_reserved_width(65, &no_auto_timing()), 0);
    }

    /// A child row reserves elapsed width when elapsed is present.
    #[test]
    fn a_child_row_reserves_elapsed_width() {
        let label = MaterializationBarLabel { entry_name: "song.mkv".into(), ..Default::default() };
        let suffix = SuffixComponents { elapsed: "0m12s".into(), ..Default::default() };
        assert_eq!(label.suffix_reserved_width(65, &suffix), "0m12s".len());
    }

    /// A truncated variant keeps brackets matched and never renders empty `[]`.
    #[test]
    fn truncated_variant_keeps_brackets_matched() {
        let label = MaterializationBarLabel {
            media_id: "m".into(),
            variant: "remaster".into(),
            entry_name: "x.mkv".into(),
            ..Default::default()
        };
        for width in 0..=20 {
            let out = label.truncate_prefix(width);
            assert!(
                out.contains(']') == out.contains('['),
                "half a bracket pair at width {width}: {out:?}"
            );
            assert!(!out.contains("[]"), "empty brackets at width {width}: {out:?}");
        }
    }

    /// The overall row reserves the `keep` segments it draws. The tally is
    /// always one of them; elapsed, rate and ETA join only when the renderer
    /// supplies them, so the test passes them explicitly to pin that path.
    #[test]
    fn the_overall_row_reserves_its_keep_tally_elapsed_rate_and_eta() {
        let label =
            MaterializationBarLabel { entry_name: OVERALL_LABEL.into(), ..Default::default() };
        let suffix = SuffixComponents {
            count: "2".into(),
            total: "5".into(),
            elapsed: "0m12s".into(),
            rate: Some("1.2 MiB/s".into()),
            eta: Some("[0m03s]".into()),
            ..Default::default()
        };
        assert_eq!(label.suffix_reserved_width(65, &suffix), "2/5 0m12s 1.2 MiB/s [0m03s]".len());
    }

    /// The status marker survives every width that can hold it, and no width
    /// overflows. Its colour escapes are zero columns, so counting them as
    /// text would drop the marker at the width it exactly fits. Detects the
    /// marker being demoted behind an identity field too: such a reorder
    /// spends the columns on identity first and loses the field that says the
    /// row went wrong.
    ///
    /// Past [`READABLE_MIN_WIDTH`] the row carries identity as well as the
    /// marker: a sweep that only pinned survival would accept a row reduced
    /// to `[F]` at every width, which no longer tells the reader which entry
    /// it belongs to.
    #[test]
    fn the_status_marker_survives_across_narrow_widths() {
        /// Visible width of the leading `[F]` marker.
        const MARKER_WIDTH: usize = 3;
        /// Narrowest width with room for the marker, its separating space and
        /// one bracketed identity column (`[p]`).
        const READABLE_MIN_WIDTH: usize = MARKER_WIDTH + 1 + 3;
        let label = MaterializationBarLabel {
            status_marker: "F".into(),
            media_id: "media-001".into(),
            variant: "1080p".into(),
            entry_name: "song.mkv".into(),
        };
        for width in MARKER_WIDTH..=18 {
            let out = label.truncate_prefix(width);
            assert!(out.contains("[F]"), "status lost at width {width}: {out:?}");
            assert!(visible_width(&out) <= width, "overflowed at width {width}: {out:?}");
            let plain = mediapm_utils::progress::strip_ansi(&out);
            let identity = plain.strip_prefix("[F]").unwrap_or(&plain).trim();
            if width >= READABLE_MIN_WIDTH {
                assert!(
                    !identity.is_empty(),
                    "width {width} has room for identity but renders only the marker: {out:?}"
                );
            }
        }
    }

    /// No width leaves half a bracket pair or an empty `[]` on the row.
    ///
    /// A shortened single-member bracketed segment keeps its brackets matched
    /// around the shortened content. The basename in this sweep holds no
    /// bracket group of its own; an embedded group is plain filename text and
    /// is cut blind, like any other text.
    #[test]
    fn no_width_leaves_half_a_bracket_pair_on_an_identity_segment() {
        let label = MaterializationBarLabel {
            status_marker: "W".into(),
            media_id: "media-001".into(),
            variant: "1080p".into(),
            entry_name: "Movie (2024).mkv".into(),
        };
        for width in 0..=44 {
            let out = label.truncate_prefix(width);
            assert!(
                out.contains(']') == out.contains('['),
                "half a bracket pair at width {width}: {out:?}"
            );
            assert!(!out.contains("[]"), "empty brackets at width {width}: {out:?}");
        }
    }

    /// A basename wider than the cap keeps its tail under the marker.
    ///
    /// The name is the online demo's 59-column folder basename, ordinary for
    /// a YouTube-style title. The cap is what stops it from taking the whole
    /// suffix slot, and the tail is what a reader needs: the title's end and
    /// the bracket group that carries the media id.
    #[test]
    fn a_basename_wider_than_the_budget_shortens_rather_than_dropping() {
        let label = MaterializationBarLabel {
            entry_name: "Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ]".into(),
            ..Default::default()
        };
        let out = label.truncate_suffix(40, &no_auto_timing());
        assert_eq!(out, "\u{2026}Gonna Give You Up [youtube.dQw4w9WgXcQ]");
        assert!(out.chars().count() <= 40, "overflowed: {out:?}");
    }

    /// A truncated `entry_name` always ends in the file's extension.
    ///
    /// The materialized basename is a long single-source title
    /// (`${artist} - ${title} [${media-id}].mkv`). The suffix keeps its `.mkv`
    /// tail so the row still names the format it writes.
    #[test]
    fn truncated_entry_name_keeps_its_extension() {
        let label = MaterializationBarLabel {
            entry_name: "Rick Astley - Never Gonna Give You Up (Official Video) (4K Remaster) [youtube.dQw4w9WgXcQ].mkv".into(),
            ..Default::default()
        };
        let out = label.truncate_suffix(44, &no_auto_timing());
        assert_eq!(out, "\u{2026}(4K Remaster) [youtube.dQw4w9WgXcQ].mkv");
        assert!(
            std::path::Path::new(&out).extension() == Some(std::ffi::OsStr::new("mkv")),
            "truncated entry_name lost its extension tail: {out:?}",
        );
    }

    /// A label with only a basename renders it alone, which is what the
    /// overall `materializing` bar shows: it names the screen and carries no
    /// identity of its own.
    #[test]
    fn a_label_with_only_a_basename_renders_it_alone() {
        let label =
            MaterializationBarLabel { entry_name: "materializing".into(), ..Default::default() };
        assert_eq!(label.truncate_prefix(80), "materializing");
    }

    /// No width of a fully-populated row names a phase.
    ///
    /// Phase tags were the screen's legibility defect: `[stg]` and `[cmt]`
    /// said what the bar was doing while the `A/B` fraction and the outcome
    /// colour already said everything the row needs. The label carries no
    /// phase field, so the tags cannot come back through it without a field
    /// coming back with them, and this sweep is what notices if one does.
    #[test]
    fn no_rendered_row_names_a_phase_tag() {
        let label = MaterializationBarLabel {
            status_marker: "W".into(),
            media_id: "media-001".into(),
            variant: "1080p".into(),
            entry_name: "song.mkv".into(),
        };
        for width in 3..=44 {
            let out = label.truncate_prefix(width);
            for tag in ["stg", "vrf", "cmt", "wrt"] {
                assert!(!out.contains(tag), "phase tag {tag:?} at width {width}: {out:?}");
            }
        }
    }

    #[test]
    fn split_entry_path_with_separators() {
        let (dir, name) = split_entry_path("Music/Artist/Album/song.mkv");
        assert_eq!(dir, "Music/Artist/Album");
        assert_eq!(name, "song.mkv");
    }

    #[test]
    fn split_entry_path_no_separators() {
        let (dir, name) = split_entry_path("song.mkv");
        assert_eq!(dir, "");
        assert_eq!(name, "song.mkv");
    }

    /// A child row drops derived rate and ETA but keeps elapsed alongside the
    /// entry name.
    ///
    /// The renderer still passes timing in; the child label keeps only the
    /// elapsed time and the entry name on the right.
    #[test]
    fn child_suffix_keeps_elapsed_but_drops_rate_and_eta() {
        let label = MaterializationBarLabel {
            entry_name: "song.mkv".into(),
            media_id: "media-001".into(),
            ..Default::default()
        };
        let suffix = SuffixComponents {
            count: "2".into(),
            total: "5".into(),
            elapsed: "0m12s".into(),
            rate: Some("1.2 MiB/s".into()),
            eta: Some("[0m03s]".into()),
            custom: String::new(),
            finalizing: false,
        };
        let out = label.truncate_suffix(80, &suffix);
        assert_eq!(out, "0m12s song.mkv");
        assert!(!out.contains("1.2 MiB/s"));
        assert!(!out.contains("[0m03s]"));
        assert!(!out.contains("2/5"));
    }
}

#[cfg(test)]
mod finalizing_tests {
    use super::*;

    /// A finalizing suffix reaches both label shapes: the overall row after
    /// its tally, the child row before its entry name so width pressure
    /// cannot drop the status first.
    #[test]
    fn finalizing_marker_reaches_overall_and_child_labels() {
        let overall =
            MaterializationBarLabel { entry_name: OVERALL_LABEL.into(), ..Default::default() };
        let suffix = SuffixComponents {
            count: "2".into(),
            total: "5".into(),
            finalizing: true,
            ..Default::default()
        };
        let out = overall.truncate_suffix(80, &suffix);
        assert!(out.contains("\x1b[36m…"), "overall row lost the cyan marker: {out:?}");
        assert!(out.contains("2/5"), "overall row lost the tally: {out:?}");

        let child = MaterializationBarLabel {
            media_id: "media-001".into(),
            entry_name: "song.mkv".into(),
            ..Default::default()
        };
        let out = child.truncate_suffix(80, &suffix);
        assert!(out.contains("\x1b[36m…"), "child row lost the cyan marker: {out:?}");
        assert!(out.contains("song.mkv"), "child row lost its entry name: {out:?}");
    }
}

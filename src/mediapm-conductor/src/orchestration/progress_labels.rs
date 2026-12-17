//! Client-defined bar-label truncation for conductor workflow progress.
//!
//! mediapm-utils owns the render push point but not the field layout. The
//! two structs here carry conductor's own semantically-named fields and
//! implement [`BarLabelTruncation`] with their own allocation policy.
//! [`StepBarLabel`] labels the workflow example's per-step row: it names the
//! workflow, the step running on it, and the tool's declared version. The
//! coordinator no longer installs it at all — the pinned overall row is a
//! static seed — and its tally is filled only by a bar that tracks outputs;
//! [`WorkerBarLabel`] labels one pool slot, carrying an `activity` marker
//! (`active`/`idle`) alongside its identifiers and tool name, plus its own
//! tally in the suffix whenever a caller fills one.
//!
//! The prefix allocation decouples survival rank from display order. The
//! status marker is reserved first and always drawn whole; workflow and step
//! split what remains down the middle (a name needing less than its half
//! handing the unused columns to the other); and the activity tag is drawn
//! only from columns left after those, so it yields first. The worker row
//! keeps its workflow id's tail and its step id's head. Both labels carry the
//! tool identity in the suffix, after the timing and before the status text;
//! the step bar keeps its version in the prefix, beside the names.
//!
//! The suffix allocation decouples display order from survival rank too. The
//! tool identity is displayed before the free-form status text but yields
//! first: the status text names a failure or a retry, so it survives longest,
//! while the tool is the least important field of the row.
//!
//! A client label also replaces the built-in prefix components outright, so a
//! label that wants a status marker has to carry one. Both labels draw it
//! through the shared renderer: failure red, pending retry yellow.

use mediapm_utils::progress::{
    BarLabelTruncation, Segment, SuffixComponents, fit_segments, render_colored_tally,
    render_finalizing_word, render_status_marker,
};

/// Columns a name is held at before the version gives any of its own back.
///
/// A name shorter than this says nothing about which workflow or step the
/// row names, and the step bar's version donates columns until each present
/// name reaches the floor or the version has nothing left. A name whose own
/// natural width is below the floor is floored at that natural width: there
/// is nothing more of the name to hold.
#[cfg(feature = "progress")]
const NAME_FLOOR: usize = 4;

/// Columns a row's tool identity may occupy in the suffix.
///
/// The identity is a deployment key (`mediapm.tools.<id>@blake3:<digest>`),
/// so its head names the tool and its tail is digest. Forty columns hold the
/// head and a useful digest prefix; past that the region would crowd out the
/// bar for characters that no longer distinguish one tool from another.
#[cfg(feature = "progress")]
const TOOL_MAX_WIDTH: usize = 40;

/// Yield rank of the tool identity in the suffix.
///
/// The tool is displayed before the status text but is the least important
/// field, so it carries a rank above the default and gives up its columns
/// first. The status text keeps rank zero: it names a failure or a retry and
/// must survive longest.
#[cfg(feature = "progress")]
const TOOL_YIELD_PRIORITY: u8 = 1;

/// Allocation policy for the overall workflow bar's label, and for a bar
/// that tracks a step's outputs.
///
/// The prefix displays `marker workflow step version`, but survival rank is
/// decoupled from that order: the status marker is reserved first and always
/// drawn whole; the version is sized next at its natural rendered width;
/// workflow and step split what remains down the middle (the workflow
/// keeping its tail and the step its head, with a name needing less than its
/// half handing the unused columns to the other); and the version gives
/// columns back only when a name would otherwise fall below `NAME_FLOOR`.
/// The suffix displays the tally, then `elapsed`, `rate`, `eta`, the bare
/// tool identity, and an elastic `custom`; the tool yields before `custom`
/// even though it is drawn first.
///
/// The prefix allocation lives in `allocate_prefix`, shared with
/// [`WorkerBarLabel`].
#[cfg(feature = "progress")]
#[derive(Debug, Clone)]
pub struct StepBarLabel {
    /// Terminal-state marker, rendered bracketed as `[F]` or `[W]`. Empty
    /// when the step has no status, in which case the segment is omitted.
    /// Reserved first: a row too narrow to carry it carries nothing.
    pub status_marker: String,
    /// Name of the workflow the step belongs to, e.g. `"default"`.
    /// Displayed ahead of the step, but the two split width evenly rather
    /// than by display order, so a long workflow id can no longer evict the
    /// step: under pressure the name is cut from the front and its tail
    /// survives.
    pub workflow_id: String,
    /// Step identifier within the workflow, e.g. `"s3"`. Splits width
    /// evenly with the workflow name; cut from the head so its first
    /// characters survive (`s12-transform` reads `s12` before `form`).
    pub step_id: String,
    /// Conductor tool name, rendered bare at the end of the suffix, after
    /// the timing fields and before the status text. It keeps its head and is
    /// capped at `TOOL_MAX_WIDTH`, and it yields before the status text:
    /// the tool is the least important field, while the status text names a
    /// failure or a retry. It never occupies prefix columns.
    pub tool: String,
    /// Tool version, rendered bare in the prefix after the names, head-keeping:
    /// a version numbers itself from the left, so a narrowed row reads `v7.`
    /// instead of a tail that names nothing. It is sized before the names are
    /// split but gives columns back until each name reaches `NAME_FLOOR`.
    ///
    /// Filled only by the workflow example, which is the sole caller of this
    /// label since the coordinator stopped installing it: the overall row is
    /// a static seed now, so production renders no version on this screen and
    /// the example's step rows are the only place `Shrink::Head` has anything
    /// to cut.
    pub version: String,
    /// Completed count for the progress tally, rendered as
    /// `{completed}/{total}` in the suffix. Names belong in the prefix and
    /// counts in the suffix, so this field has no prefix rendering. The
    /// coordinator never installs this label — the overall bar counts steps
    /// through its fill rather than through a tally — so only the example's
    /// step rows fill a tally here.
    pub completed: String,
    /// Total count for the progress tally. Rendered only when `completed`
    /// is non-empty.
    pub total: String,
}

#[cfg(feature = "progress")]
impl StepBarLabel {
    /// Build the version segment kept in the prefix.
    ///
    /// The version is bare: with the tool moved to the suffix there is no
    /// bracket group around it any more. It is head-keeping because a version
    /// numbers itself from the left: `v7.1` at two columns reads `v7`, where
    /// a clip that kept the tail could yield nothing at all, since the value
    /// holds no boundary to cut after.
    fn version_segments(&self) -> Vec<Segment> {
        if self.version.is_empty() {
            Vec::new()
        } else {
            vec![Segment::elastic_head(self.version.clone())]
        }
    }

    /// Rendered width of [`Self::version_segments`] when nothing has been cut.
    ///
    /// Measured by fitting the segment at an unbounded width rather than by
    /// counting characters, so the number the allocation budgets with is the
    /// number the fitter will draw.
    fn version_natural_width(&self) -> usize {
        fit_segments(&self.version_segments(), usize::MAX).chars().count()
    }

    /// Build the suffix segments in display order.
    ///
    /// The tally leads, because it is the only count the bar has and the
    /// renderer supplies one of its own alongside the timing fields, so the
    /// label has to render exactly one of them. A label with no tally of its
    /// own falls back to the renderer's derived `count`/`total`, which is what
    /// the overall workflow bar shows: it counts steps through its fill rather
    /// than through a tally, and a suffix that ignored the derived pair would
    /// take `4/12` off the row.
    ///
    /// Free-form `custom` text is elastic so a long user string is
    /// shortened from the front rather than cut at its head. The tally uses
    /// the code the renderer passes, so it shares the row's bar colour.
    ///
    /// `elapsed`, `rate`, and `eta` are auto-derived: they reach this
    /// builder only through the merged [`SuffixComponents`] the renderer
    /// passes in, so a suffix that stopped reading them would strip timing
    /// from every step bar. They are `Keep`, so width pressure drops them
    /// whole rather than shortening them, and `eta` is rendered only when
    /// `rate` is present.
    ///
    /// The tool follows the timing and precedes `custom`, and yields before
    /// it: see [`tool_suffix_segment`].
    fn suffix_segments(&self, suffix: &SuffixComponents, color_code: &str) -> Vec<Segment> {
        let mut segs = self.fixed_suffix_segments(suffix, color_code);
        segs.extend(tool_suffix_segment(&self.tool));
        segs.extend(custom_suffix_segment(suffix));
        segs
    }

    /// The suffix segments the layout must reserve: everything but the tool.
    ///
    /// The tool is elastic, so it is the one field that may yield to prefix
    /// columns. Everything else stays here, `custom` included, so the
    /// priority change cannot starve a tally or a status list.
    fn reserved_suffix_segments(
        &self,
        suffix: &SuffixComponents,
        color_code: &str,
    ) -> Vec<Segment> {
        let mut segs = self.fixed_suffix_segments(suffix, color_code);
        segs.extend(custom_suffix_segment(suffix));
        segs
    }

    /// The count and timing columns, which never shorten: the tally (this
    /// label's own, or the renderer's derived pair) and the auto-derived
    /// `elapsed`, `rate`, and `eta`.
    fn fixed_suffix_segments(&self, suffix: &SuffixComponents, color_code: &str) -> Vec<Segment> {
        let mut segs = Vec::new();
        if !self.completed.is_empty() && !self.total.is_empty() {
            segs.push(Segment::keep(render_colored_tally(
                &self.completed,
                &self.total,
                color_code,
            )));
        } else if !suffix.count.is_empty() && !suffix.total.is_empty() {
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
        segs
    }
}

#[cfg(feature = "progress")]
impl BarLabelTruncation for StepBarLabel {
    fn truncate_prefix(&self, max_width: usize) -> String {
        let marker = render_status_marker(&self.status_marker, true);
        allocate_prefix(
            &marker,
            &self.workflow_id,
            &name_segment(&self.step_id, NameShrink::Head),
            &self.version_segments(),
            self.version_natural_width(),
            "",
            max_width,
        )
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
        fit_suffix_segments(&self.suffix_segments(suffix, color_code), max_width, suffix)
    }

    fn suffix_reserved_width(&self, max_width: usize, suffix: &SuffixComponents) -> usize {
        visible_chars(&fit_suffix_segments(
            &self.reserved_suffix_segments(suffix, ""),
            max_width,
            suffix,
        ))
    }
}

/// Allocation policy for a worker-slot (activity) bar.
///
/// The prefix holds only the status marker, the two names and the activity
/// tag (see `allocate_prefix`): the marker is reserved, the names split what
/// remains evenly with the workflow keeping its tail and the step its head,
/// and `activity` is drawn only from columns left after those, so it yields
/// first. A worker carries no workflow phase; its tally comes from its own
/// [`Self::completed`]/[`Self::total`] fields and renders at the head of the
/// suffix the same way [`StepBarLabel`]'s does, the auto-derived `elapsed`,
/// `rate`, and `eta` behind it, then the tool identity, and the status text
/// last. The tool is drawn before the status text but yields before it.
#[cfg(feature = "progress")]
#[derive(Debug, Clone)]
pub struct WorkerBarLabel {
    /// Terminal-state marker, rendered bracketed as `[F]` or `[W]`. Empty
    /// when the slot has no status, in which case the segment is omitted.
    /// Reserved first: a row too narrow to carry it carries nothing.
    pub status_marker: String,
    /// Workflow the slot is executing, e.g. `"default"`. Empty unless the
    /// slot is running a step. Splits width evenly with [`Self::step_id`],
    /// cut from the front so its tail survives.
    pub workflow_id: String,
    /// Step the slot is executing, e.g. `"s5"`. Empty unless the slot is
    /// running a step. Splits width evenly with [`Self::workflow_id`], cut
    /// from the end so its head survives: a step id names itself from its
    /// first characters (`s12-transform` reads `s12` before `form`).
    pub step_id: String,
    /// Tool identity, rendered bare in the suffix after the tally and timing
    /// and before the status text. It yields first, ahead of the status text:
    /// it is the least important field, while the status text names a failure
    /// or a retry. It keeps its head (the head names the tool while the tail
    /// is digest), is capped at `TOOL_MAX_WIDTH`, and never occupies prefix
    /// columns, so it cannot crowd out a workflow or step name.
    pub tool: String,
    /// Worker state marker, rendered bracketed as `[active]` or `[idle]`. It
    /// trails the identifiers and is drawn only from columns left after the
    /// marker and names, so a narrowed row gives up the tag before it gives
    /// up what is running.
    pub activity: String,
    /// Completed count for the progress tally: the steps this worker has
    /// finished. Rendered as
    /// `{completed}/{total}` at the head of the suffix. Names belong in the
    /// prefix and counts in the suffix, so this field has no prefix
    /// rendering. An empty value omits the tally segment entirely, so a slot
    /// nobody has counted for yet renders timing only.
    pub completed: String,
    /// Total count for the progress tally: the steps assigned to this worker
    /// so far, which grows as the worker pulls more work. Rendered only when
    /// this field and [`Self::completed`] are both non-empty.
    pub total: String,
}

#[cfg(feature = "progress")]
impl WorkerBarLabel {
    /// Build the suffix segments in display order.
    ///
    /// The tally leads when this label carries one: [`Self::completed`] and
    /// [`Self::total`] are the label's own fields, filled by whoever assigned
    /// steps to the slot, and render as a leading [`Segment::keep`]
    /// `{completed}/{total}` — the same shape [`StepBarLabel`]'s tally uses.
    /// An empty `completed` or `total` omits the segment, so a slot with no
    /// tally of its own renders only what the merged [`SuffixComponents`]
    /// carry.
    ///
    /// `elapsed`, `rate`, and `eta` are auto-derived: they reach this
    /// builder only through the merged [`SuffixComponents`] the renderer
    /// passes in, so a suffix that stopped reading them would strip timing
    /// from every worker bar. They are `Segment::keep`, so width pressure
    /// drops them whole rather than shortening them, and `eta` is rendered
    /// only when `rate` is present.
    ///
    /// After them come the two elastic fields in display order: the tool
    /// identity, then `custom` (the status list). The tool yields first even
    /// though it is drawn first, because it carries a higher
    /// [`Segment::yield_priority`]; `custom` names a failure or a retry and
    /// survives longest. The tool keeps its head, is capped at
    /// [`TOOL_MAX_WIDTH`], and shrinks one column at a time. The tally uses
    /// the code the renderer passes, so it shares the row's bar colour.
    fn suffix_segments(&self, suffix: &SuffixComponents, color_code: &str) -> Vec<Segment> {
        let mut segs = self.fixed_suffix_segments(suffix, color_code);
        segs.extend(tool_suffix_segment(&self.tool));
        segs.extend(custom_suffix_segment(suffix));
        segs
    }

    /// The suffix segments the layout must reserve: everything but the tool.
    ///
    /// The tool is elastic, so it is the one field that may yield to prefix
    /// columns. Every other segment stays here, `custom` included, so the
    /// priority change cannot starve a tally or a status list.
    fn reserved_suffix_segments(
        &self,
        suffix: &SuffixComponents,
        color_code: &str,
    ) -> Vec<Segment> {
        let mut segs = self.fixed_suffix_segments(suffix, color_code);
        segs.extend(custom_suffix_segment(suffix));
        segs
    }

    /// The count and timing columns, which never shorten: the tally this label
    /// carries and the auto-derived `elapsed`, `rate`, and `eta`.
    fn fixed_suffix_segments(&self, suffix: &SuffixComponents, color_code: &str) -> Vec<Segment> {
        let mut segs = Vec::new();
        if !self.completed.is_empty() && !self.total.is_empty() {
            segs.push(Segment::keep(render_colored_tally(
                &self.completed,
                &self.total,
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
        segs
    }
}

#[cfg(feature = "progress")]
impl BarLabelTruncation for WorkerBarLabel {
    fn truncate_prefix(&self, max_width: usize) -> String {
        let marker = render_status_marker(&self.status_marker, true);
        allocate_prefix(
            &marker,
            &self.workflow_id,
            &name_segment(&self.step_id, NameShrink::Head),
            &[],
            0,
            &self.activity,
            max_width,
        )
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
        fit_suffix_segments(&self.suffix_segments(suffix, color_code), max_width, suffix)
    }

    fn suffix_reserved_width(&self, max_width: usize, suffix: &SuffixComponents) -> usize {
        visible_chars(&fit_suffix_segments(
            &self.reserved_suffix_segments(suffix, ""),
            max_width,
            suffix,
        ))
    }
}

/// Rendered width of a marker or tag rendered inside square brackets, or
/// zero for the empty string (an absent field contributes nothing).
#[cfg(feature = "progress")]
fn bracketed_width(field: &str) -> usize {
    if field.is_empty() { 0 } else { field.chars().count() + 2 }
}

/// Count the visible characters of a rendered prefix, skipping SGR escapes.
///
/// A colored marker adds bytes that occupy no columns. The activity tag's
/// room has to be measured in columns so a colored marker cannot push the
/// tag off a row that still has space for it.
#[cfg(feature = "progress")]
fn visible_chars(s: &str) -> usize {
    let mut count = 0;
    let mut in_escape = false;
    for ch in s.chars() {
        if in_escape {
            if ch == 'm' {
                in_escape = false;
            }
        } else if ch == '\x1b' {
            in_escape = true;
        } else {
            count += 1;
        }
    }
    count
}

/// Columns a present name is missing after its even-split allotment, capped
/// at its [`NAME_FLOOR`]: the columns the tool has to donate for the name to
/// say something. An absent name donates nothing and needs nothing.
#[cfg(feature = "progress")]
fn name_deficit(allotment: usize, natural: usize) -> usize {
    NAME_FLOOR.min(natural).saturating_sub(allotment)
}

/// The directional shrink modes a name may use.
///
/// A name is never `Keep`: it always has an end worth keeping, and a fixed
/// name would be dropped whole rather than shortened. Narrowing the parameter
/// here means [`name_segment`] cannot express the mode no caller uses.
#[cfg(feature = "progress")]
#[derive(Clone, Copy)]
enum NameShrink {
    /// Keep the tail.
    Front,
    /// Keep the head.
    Head,
}

/// One name as a segment that yields in `shrink`'s direction.
///
/// The two name fields keep opposite ends (workflow tail, step head), so the
/// direction is a parameter of the shared allocation rather than a fixed
/// property of a name.
#[cfg(feature = "progress")]
fn name_segment(text: &str, shrink: NameShrink) -> Segment {
    match shrink {
        NameShrink::Front => Segment::elastic(text),
        NameShrink::Head => Segment::elastic_head(text),
    }
}

/// The bare tool identity as a suffix segment, or `None` when absent.
///
/// The identity keeps its head (the head names the tool, the tail is digest)
/// and is capped at [`TOOL_MAX_WIDTH`]. The cap goes through the fitter rather
/// than a slice so the head-keeping rule stays in one place: a capped identity
/// is still a head-keeping elastic segment, and a later squeeze continues from
/// the same end. It carries [`TOOL_YIELD_PRIORITY`], so it gives up columns
/// before the status text even though it is drawn first.
#[cfg(feature = "progress")]
fn tool_suffix_segment(tool: &str) -> Option<Segment> {
    if tool.is_empty() {
        return None;
    }
    let capped = fit_segments(&[Segment::elastic_head(tool)], TOOL_MAX_WIDTH);
    Some(Segment::elastic_head(capped).yield_priority(TOOL_YIELD_PRIORITY))
}

/// The free-form status text as a suffix segment, or `None` when absent.
///
/// It is elastic (cut from the front) and carries the default yield rank, so
/// it survives longer than every ranked field.
#[cfg(feature = "progress")]
fn custom_suffix_segment(suffix: &SuffixComponents) -> Option<Segment> {
    (!suffix.custom.is_empty()).then(|| Segment::elastic(suffix.custom.clone()))
}

/// Fit suffix segments to `max_width`, reserving the cyan `finalizing` word
/// for as long as the width can hold it.
///
/// [`fit_segments`] reclaims width from the tail of the display order, so the
/// word (a middle `Keep` segment) would be dropped before `elapsed` and the
/// tally. The built-in suffix keeps it through every removal step, so it is
/// reserved first here: the segments before it take what they can from the
/// remainder, and the segments after it get only what is left, so they yield
/// ahead of the timing exactly as the built-in ladder drops them.
#[cfg(feature = "progress")]
fn fit_suffix_segments(
    segments: &[Segment],
    max_width: usize,
    suffix: &SuffixComponents,
) -> String {
    let word = render_finalizing_word();
    let word_idx = if suffix.finalizing {
        segments.iter().position(|segment| segment.text == word)
    } else {
        None
    };
    let Some(word_idx) = word_idx else {
        return fit_segments(segments, max_width);
    };
    let word_width = visible_chars(&word);
    if max_width < word_width {
        return fit_segments(segments, max_width);
    }
    let before = fit_segments(&segments[..word_idx], max_width.saturating_sub(word_width + 1));
    let used = visible_chars(&before) + usize::from(!before.is_empty()) + word_width;
    let after = fit_segments(&segments[word_idx + 1..], max_width.saturating_sub(used + 1));

    let mut out = before;
    if !out.is_empty() {
        out.push(' ');
    }
    out.push_str(&word);
    if !after.is_empty() {
        out.push(' ');
        out.push_str(&after);
    }
    out
}

/// Split `budget` columns between the workflow and step names.
///
/// Each present name is held at the lesser of its natural width and its
/// share; the extra column of an odd split goes to the longer name (ties to
/// the workflow, the first name in display order); and a name that needs
/// less than its share hands the unused columns to the other name when the
/// other still needs them. Returns `(workflow, step)` column allotments;
/// an absent name is allotted zero.
#[cfg(feature = "progress")]
fn split_names(
    budget: usize,
    workflow_len: usize,
    step_len: usize,
    has_workflow: bool,
    has_step: bool,
) -> (usize, usize) {
    match (has_workflow, has_step) {
        (false, false) => (0, 0),
        (true, false) => (budget.min(workflow_len), 0),
        (false, true) => (0, budget.min(step_len)),
        (true, true) => {
            let base_workflow =
                budget / 2 + usize::from(budget % 2 == 1 && workflow_len >= step_len);
            let base_step = budget - base_workflow;
            let workflow = base_workflow.min(workflow_len);
            let step = base_step.min(step_len);
            let unused = budget - workflow - step;
            match (
                workflow_len > workflow && step_len <= step,
                step_len > step && workflow_len <= workflow,
            ) {
                (true, _) => (workflow + unused, step),
                (_, true) => (workflow, step + unused),
                _ => (workflow, step),
            }
        }
    }
}

/// Assemble a bar-label prefix under the allocation policy.
///
/// Survival rank is decoupled from display order. The status marker is
/// reserved first and always drawn whole — a row too narrow to carry it
/// carries nothing; the reserved group (already [`fit_segments`]-prepared as
/// `reserved` segments, its natural width in `reserved_natural`) is sized
/// next, because it outranks both names; workflow and step split what remains
/// down the middle, each cut through [`fit_segments`] (the workflow keeps its
/// tail and the step keeps the end its own segment names), a name needing less
/// than its half handing the unused columns to the other; and `activity` is
/// drawn only from columns left after those, whole or not at all, so it
/// yields first. The reserved group shrinks only while a name is below
/// [`NAME_FLOOR`], then at its plain fit so the row never exceeds `width`.
///
/// The status marker arrives rendered by the shared palette. [`visible_chars`]
/// measures both the marker and the drawn row, so escapes spend no columns
/// and the activity tag's room stays in columns rather than bytes.
///
/// Each name is cut from one end rather than snapped to a word boundary,
/// which makes the row's length monotone in `width`: a narrower slot never
/// draws a longer row, which is what stops a resizing terminal from reading
/// as jitter.
#[cfg(feature = "progress")]
fn allocate_prefix(
    marker: &str,
    workflow: &str,
    step: &Segment,
    reserved: &[Segment],
    reserved_natural: usize,
    activity: &str,
    width: usize,
) -> String {
    let marker_w = visible_chars(marker);
    let activity_w = bracketed_width(activity);
    let has_workflow = !workflow.is_empty();
    let has_step = !step.text.is_empty();
    let has_reserved = !reserved.is_empty();
    let named = usize::from(marker_w > 0)
        + usize::from(has_workflow)
        + usize::from(has_step)
        + usize::from(has_reserved);
    let separators = named.saturating_sub(1);
    if marker_w > width {
        return String::new();
    }
    let workflow_len = workflow.chars().count();
    let step_len = step.text.chars().count();
    let reserved_cap = width.saturating_sub(marker_w + separators);
    let mut reserved_w = reserved_natural.min(reserved_cap);
    let (workflow_w, step_w) = loop {
        let names_budget = width.saturating_sub(marker_w + separators + reserved_w);
        let allotment = split_names(names_budget, workflow_len, step_len, has_workflow, has_step);
        let deficit = name_deficit(allotment.0, workflow_len) + name_deficit(allotment.1, step_len);
        if deficit == 0 || reserved_w == 0 {
            break allotment;
        }
        reserved_w = reserved_w.saturating_sub(deficit);
    };
    // A name the reserved group could not lift to its floor says nothing at
    // one or two columns, and a row carrying it reads as empty while the
    // suffix that carries the timing loses its columns — the shape the
    // `assert_narrow_rows_carry_a_label_or_a_count` sweep rejects. Drop the
    // name instead of drawing a fragment; a name short enough to fit whole
    // below the floor keeps its natural width.
    let floor_workflow = if workflow_w < NAME_FLOOR.min(workflow_len) { 0 } else { workflow_w };
    let floor_step = if step_w < NAME_FLOOR.min(step_len) { 0 } else { step_w };
    let mut parts: Vec<String> = Vec::new();
    if marker_w > 0 {
        parts.push(marker.to_string());
    }
    if floor_workflow > 0 {
        parts.push(fit_segments(&[name_segment(workflow, NameShrink::Front)], floor_workflow));
    }
    if floor_step > 0 {
        parts.push(fit_segments(std::slice::from_ref(step), floor_step));
    }
    let reserved_text =
        if reserved_w == 0 { String::new() } else { fit_segments(reserved, reserved_w) };
    if !reserved_text.is_empty() {
        parts.push(reserved_text);
    }
    let mut row = parts.join(" ");
    let used = visible_chars(&row);
    if activity_w > 0 {
        let room = if parts.is_empty() { width } else { width.saturating_sub(used + 1) };
        if activity_w <= room {
            if !row.is_empty() {
                row.push(' ');
            }
            row.push('[');
            row.push_str(activity);
            row.push(']');
        }
    }
    row
}

/// Allocation-policy tests: a running row shows workflow AND step under
/// space pressure, the tool outranks both names, the activity tag yields
/// first, and idle rows keep their exact shapes. Each test pins one clause
/// of the policy in [`allocate_prefix`] at a width chosen so the clause is
/// the only thing that can make the assertion hold.
#[cfg(all(test, feature = "progress"))]
mod allocation_policy_tests {
    use super::{StepBarLabel, WorkerBarLabel};
    use mediapm_utils::progress::{BarLabelTruncation, SuffixComponents, render_finalizing_word};

    /// A step label whose workflow and step both overflow their half of the
    /// row splits the remainder down the middle — the user-facing guarantee
    /// that a long workflow name can no longer evict the step. The workflow is
    /// cut from the front so its tail survives, the step from the end so its
    /// head survives, and the tool takes no prefix columns at all.
    #[test]
    fn step_label_splits_both_names_evenly_when_both_overflow() {
        let label = StepBarLabel {
            status_marker: String::new(),
            workflow_id: "mediapm.media.workflow-alpha".into(),
            step_id: "s12-transform".into(),
            tool: "ffmpeg".into(),
            version: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        let out = label.truncate_prefix(20);
        assert_eq!(out, "flow-alpha s12-trans");
        assert_eq!(out.chars().count(), 20, "the split must fill the row exactly: {out:?}");
    }

    /// A name needing less than its half hands the unused columns to the
    /// other name (flex): the short step stays whole and the long workflow
    /// gets everything its neighbour could not use.
    #[test]
    fn step_label_hands_the_unused_step_columns_to_the_workflow() {
        let label = StepBarLabel {
            status_marker: String::new(),
            workflow_id: "mediapm.media.workflow-alpha".into(),
            step_id: "s1".into(),
            tool: "echo".into(),
            version: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        assert_eq!(label.truncate_prefix(20), "ia.workflow-alpha s1");
    }

    /// A long workflow id is cut from the front so its tail survives: the
    /// row keeps the part of the name that tells workflow ids apart rather
    /// than a head that names nothing.
    #[test]
    fn step_label_cuts_the_workflow_id_from_the_front() {
        let label = StepBarLabel {
            status_marker: String::new(),
            workflow_id: "mediapm.media.this-workflow".into(),
            step_id: "s2".into(),
            tool: "echo".into(),
            version: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        let out = label.truncate_prefix(14);
        assert_eq!(out, "is-workflow s2");
        assert!(!out.contains("mediapm"), "the cut must remove the head, not the tail: {out:?}");
    }

    /// The version is sized at its natural width before the names are split,
    /// so it comes through whole at a width where both names must shrink.
    #[test]
    fn step_label_keeps_the_version_whole_while_the_names_shrink() {
        let label = StepBarLabel {
            status_marker: String::new(),
            workflow_id: "mediapm.media.workflow-alpha".into(),
            step_id: "s12-transform".into(),
            tool: "echo".into(),
            version: "1.2.3".into(),
            completed: String::new(),
            total: String::new(),
        };
        assert_eq!(label.truncate_prefix(16), "alpha s12- 1.2.3");
    }

    /// The 4-column name floor shrinks the version: at this width the names
    /// could hold only a few columns each while the version sat at its
    /// natural width, so the version gives columns back until each name says
    /// something.
    #[test]
    fn step_label_shrinks_the_version_to_hold_the_name_floor() {
        let label = StepBarLabel {
            status_marker: String::new(),
            workflow_id: "mediapm.media.workflow-alpha".into(),
            step_id: "s12-transform".into(),
            tool: "echo".into(),
            version: "9.9.9.9.9".into(),
            completed: String::new(),
            total: String::new(),
        };
        assert_eq!(label.truncate_prefix(16), "lpha s12- 9.9.9.");
    }

    /// The step bar's suffix mirrors the worker's: tally, timing, the bare
    /// tool, then the status text, with the tool yielding before it.
    #[test]
    fn step_label_suffix_orders_the_bare_tool_before_the_status_text() {
        let label = StepBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: "abcdefghij".into(),
            version: "7.1".into(),
            completed: "1".into(),
            total: "4".into(),
        };
        let suffix = SuffixComponents {
            elapsed: "2m 05s".into(),
            custom: "retry 1".into(),
            ..Default::default()
        };
        assert_eq!(label.truncate_suffix(80, &suffix), "1/4 2m 05s abcdefghij retry 1");
        // At 21 the tool has given back eight columns and the status text is
        // whole; a tail-first fit would have dropped the status text instead.
        assert_eq!(label.truncate_suffix(21, &suffix), "1/4 2m 05s ab retry 1");
    }

    /// The layout reserves the count and timing before the prefix grows, and
    /// leaves the tool out of that reservation: the tool is the field that
    /// yields. The status text is reserved too, unlike the tool.
    #[test]
    fn step_suffix_reserves_everything_but_the_tool() {
        let label = StepBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: "mediapm.tools.yt-dlp@blake3:9a3bc8a61be9".into(),
            version: String::new(),
            completed: "3".into(),
            total: "5".into(),
        };
        let timing = SuffixComponents { elapsed: "2m 05s".into(), ..Default::default() };
        // `3/5 2m 05s` is 10 columns; the tool's 40 are not reserved.
        assert_eq!(label.suffix_reserved_width(65, &timing), 10);
        let with_status = SuffixComponents { custom: "retry 1".into(), ..timing };
        // `3/5 2m 05s retry 1` is 18: `custom` is reserved even though the
        // tool drawn beside it is not.
        assert_eq!(label.suffix_reserved_width(65, &with_status), 18);
    }

    /// A step row's terminal marker wears the same palette as a worker row's.
    /// A separate plain renderer could drift from the table while the worker
    /// stayed correct, which is the disagreement this pins.
    #[test]
    fn step_status_markers_carry_their_own_colors() {
        let label = |marker: &str| StepBarLabel {
            status_marker: marker.into(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: String::new(),
            version: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        assert_eq!(label("F").truncate_prefix(40), "\x1b[31m[F]\x1b[0m");
        assert_eq!(label("W").truncate_prefix(40), "\x1b[33m[W]\x1b[0m");
        assert_eq!(label("").truncate_prefix(40), "");
    }

    /// Idle and terminal worker rows keep their shapes at every width where
    /// they fit. A terminal marker is red, a pending retry yellow, and the
    /// color escapes do not spend visible columns.
    #[test]
    fn idle_and_terminal_prefixes_are_unchanged() {
        for (marker, expected) in [
            ("", "[idle]".to_string()),
            ("W", "\x1b[33m[W]\x1b[0m [idle]".to_string()),
            ("F", "\x1b[31m[F]\x1b[0m [idle]".to_string()),
        ] {
            let label = WorkerBarLabel {
                status_marker: marker.into(),
                workflow_id: String::new(),
                step_id: String::new(),
                tool: String::new(),
                activity: "idle".into(),
                completed: String::new(),
                total: String::new(),
            };
            assert_eq!(label.truncate_prefix(40), expected);
            // At the width the row fills exactly it still draws whole: the
            // escapes are zero columns, so the marker's width is its glyphs.
            let visible_width = if marker.is_empty() { 6 } else { 10 };
            assert_eq!(label.truncate_prefix(visible_width), expected);
            // One visible column narrower the activity tag yields (whole or
            // nothing), and below the marker's own width the row carries
            // nothing.
            assert_eq!(
                label.truncate_prefix(visible_width - 1),
                if marker.is_empty() {
                    String::new()
                } else {
                    format!(
                        "\x1b[{color}m[{marker}]\x1b[0m",
                        color = if marker == "F" { 31 } else { 33 }
                    )
                }
            );
        }
    }

    /// A client marker's color follows its status code, not the bar style
    /// the caller installed: `F` is terminal red and `W` is to-retry yellow.
    #[test]
    fn worker_status_markers_carry_their_own_colors() {
        let label = |marker: &str| WorkerBarLabel {
            status_marker: marker.into(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: String::new(),
            activity: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        assert_eq!(label("F").truncate_prefix(40), "\x1b[31m[F]\x1b[0m");
        assert_eq!(label("W").truncate_prefix(40), "\x1b[33m[W]\x1b[0m");
        assert_eq!(label("").truncate_prefix(40), "");
    }

    /// A running worker row splits workflow and step evenly and gives the
    /// activity tag nothing while names are claiming columns: the tag is
    /// drawn only from columns left after the marker and names. The workflow
    /// keeps its tail and the step its head.
    #[test]
    fn worker_label_keeps_the_workflow_tail_and_the_step_head() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: "mediapm.media.workflow-alpha".into(),
            step_id: "s12-transform".into(),
            tool: "ffmpeg".into(),
            activity: "active".into(),
            completed: String::new(),
            total: String::new(),
        };
        // 26 columns: names split evenly 13/12 (no marker, so one
        // separator), and nothing left for the tag. The workflow loses its
        // head (`mediapm.media.`), the step its tail (`form`).
        assert_eq!(label.truncate_prefix(26), "orkflow-alpha s12-transfor");
        // 60 columns: everything natural plus the tag, exactly full.
        assert_eq!(
            label.truncate_prefix(60),
            "mediapm.media.workflow-alpha s12-transform [active]"
        );
    }

    /// The worker prefix never carries the tool: the tool lives in the
    /// suffix, so a name gets every column the prefix has.
    #[test]
    fn worker_prefix_holds_names_and_the_activity_tag_only() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: "default".into(),
            step_id: "s5".into(),
            tool: "mediapm.tools.yt-dlp@blake3:9a3bc8a61be9".into(),
            activity: "active".into(),
            completed: String::new(),
            total: String::new(),
        };
        assert_eq!(label.truncate_prefix(60), "default s5 [active]");
    }

    /// An empty version contributes no prefix segment: the tool that used to
    /// share its bracket group now lives in the suffix, so there is nothing
    /// left for the version to decorate.
    ///
    /// `builtin_id` names a registration and a document key names a payload,
    /// and neither is a claim a user wrote, so an empty version is a decision
    /// rather than a field nothing reads: the pair of tests below pins both
    /// halves side by side, which an assertion of one alone could not do.
    #[test]
    fn step_label_omits_an_empty_version_from_the_prefix() {
        let label = StepBarLabel {
            status_marker: String::new(),
            workflow_id: "default".into(),
            step_id: "s1".into(),
            tool: "echo@v1".into(),
            version: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        assert_eq!(label.truncate_prefix(usize::MAX), "default s1");
    }

    /// A version the document declared renders bare in the prefix, so the
    /// empty one above is a choice and not a dead field.
    #[test]
    fn step_label_renders_a_declared_version_in_the_prefix() {
        let label = StepBarLabel {
            status_marker: String::new(),
            workflow_id: "default".into(),
            step_id: "s1".into(),
            tool: "managed@v1".into(),
            version: "v9.9.9".into(),
            completed: String::new(),
            total: String::new(),
        };
        assert_eq!(label.truncate_prefix(usize::MAX), "default s1 v9.9.9");
    }

    /// The word reaches a client label's suffix directly: both the step and
    /// the worker label surface it, not only the materializer's path.
    #[test]
    fn step_and_worker_labels_surface_the_finalizing_word() {
        let step = StepBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: String::new(),
            version: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        let worker = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: String::new(),
            activity: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        let suffix =
            SuffixComponents { elapsed: "2s".into(), finalizing: true, ..Default::default() };
        let expected = format!("2s {}", render_finalizing_word());
        assert_eq!(step.truncate_suffix(80, &suffix), expected);
        assert_eq!(worker.truncate_suffix(80, &suffix), expected);
    }

    /// The word survives at least as long as the built-in suffix keeps it.
    /// `2/5 5s finalizing` is 17 columns; at 14 a tail-first fit would drop
    /// the word to keep `5s`, while the built-in ladder keeps
    /// `2/5 finalizing` and removes elapsed first.
    #[test]
    fn step_and_worker_labels_keep_the_word_when_timing_yields() {
        let step = StepBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: String::new(),
            version: String::new(),
            completed: "2".into(),
            total: "5".into(),
        };
        let worker = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: String::new(),
            activity: String::new(),
            completed: "2".into(),
            total: "5".into(),
        };
        let suffix =
            SuffixComponents { elapsed: "5s".into(), finalizing: true, ..Default::default() };
        let expected = format!("2/5 {}", render_finalizing_word());
        assert_eq!(step.truncate_suffix(14, &suffix), expected);
        assert_eq!(worker.truncate_suffix(14, &suffix), expected);
    }
}

/// Tally-field tests for [`WorkerBarLabel`]: a filled `completed`/`total`
/// pair renders as a leading `{completed}/{total}` segment in the suffix —
/// the shape [`StepBarLabel`]'s tally already uses — and an empty `completed`
/// or `total` omits the segment outright, so a slot nobody has counted for
/// yet renders timing only rather than a `0/0` placeholder. Each test also asserts the
/// prefix, pinning that counts never move out of the suffix into the names.
#[cfg(all(test, feature = "progress"))]
mod worker_tally_tests {
    use super::WorkerBarLabel;
    use mediapm_utils::progress::{BarLabelTruncation, SuffixComponents};

    /// A worker bar whose tally is filled renders `A/B` at the head of the
    /// suffix, ahead of the renderer-supplied timing, and keeps its prefix
    /// to names and the activity tag: the row names who is running in the
    /// prefix and how far the worker got in the suffix.
    #[test]
    fn worker_bar_label_renders_its_own_tally_in_the_suffix() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: "default".into(),
            step_id: "s5".into(),
            tool: "echo".into(),
            activity: "active".into(),
            completed: "3".into(),
            total: "5".into(),
        };
        assert_eq!(label.truncate_prefix(60), "default s5 [active]");
        let suffix = SuffixComponents { elapsed: "2m 05s".into(), ..Default::default() };
        assert_eq!(label.truncate_suffix(80, &suffix), "3/5 2m 05s echo");
    }

    /// The tally takes the colour the renderer chose for the row instead of
    /// staying plain while the bar beside it is coloured.
    #[test]
    fn worker_tally_uses_the_renderer_color_code() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: "default".into(),
            step_id: "s5".into(),
            tool: "echo".into(),
            activity: "active".into(),
            completed: "3".into(),
            total: "5".into(),
        };
        assert_eq!(
            label.truncate_suffix_colored(80, &SuffixComponents::default(), "33"),
            "\x1b[33m3/5\x1b[0m echo"
        );
    }

    /// An empty `completed` omits the tally segment even when `total` is
    /// set: the tally renders only when both fields are non-empty, so a
    /// label can never render a lone denominator or a `0/` fragment.
    #[test]
    fn worker_bar_label_omits_the_tally_when_completed_is_empty() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: "default".into(),
            step_id: "s5".into(),
            tool: "echo".into(),
            activity: "active".into(),
            completed: String::new(),
            total: "5".into(),
        };
        assert_eq!(label.truncate_prefix(60), "default s5 [active]");
        let suffix = SuffixComponents { elapsed: "2m 05s".into(), ..Default::default() };
        assert_eq!(label.truncate_suffix(80, &suffix), "2m 05s echo");
    }

    /// An empty `total` omits the tally segment even when `completed` is
    /// set — the mirror of the case above and the one that would otherwise
    /// render the `3/` fragment, half a count that reads as a broken row.
    #[test]
    fn worker_bar_label_omits_the_tally_when_total_is_empty() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: "default".into(),
            step_id: "s5".into(),
            tool: "echo".into(),
            activity: "active".into(),
            completed: "3".into(),
            total: String::new(),
        };
        assert_eq!(label.truncate_prefix(60), "default s5 [active]");
        let suffix = SuffixComponents { elapsed: "2m 05s".into(), ..Default::default() };
        assert_eq!(label.truncate_suffix(80, &suffix), "2m 05s echo");
    }

    /// The suffix reads tally, elapsed, rate, eta, the bare tool, then the
    /// status text: no brackets around the identity, and the status text
    /// after it.
    #[test]
    fn worker_suffix_orders_counts_and_timing_before_the_bare_tool() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: "default".into(),
            step_id: "s5".into(),
            tool: "ffmpeg".into(),
            activity: "active".into(),
            completed: "3".into(),
            total: "5".into(),
        };
        let suffix = SuffixComponents {
            elapsed: "2m 05s".into(),
            rate: Some("2/s".into()),
            eta: Some("5s".into()),
            custom: "cached 1".into(),
            ..Default::default()
        };
        let out = label.truncate_suffix(80, &suffix);
        assert_eq!(out, "3/5 2m 05s 2/s 5s ffmpeg cached 1");
        assert!(!out.contains('('), "the tool identity is drawn bare: {out:?}");
        assert!(out.ends_with("cached 1"), "the status text is the last suffix field: {out:?}");
    }

    /// The tool yields before the status text, one column at a time.
    ///
    /// The tool is drawn first but ranked to yield first, so a narrow suffix
    /// keeps the failed/retry text whole and clips the identity instead. The
    /// sweep runs one width at a time: the tool loses exactly one column per
    /// column of budget, keeps its head, and is never dropped while the status
    /// text still has a column to give.
    #[test]
    fn worker_tool_yields_before_the_status_text_one_column_at_a_time() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: "abcdefghij".into(),
            activity: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        let suffix = SuffixComponents {
            elapsed: "2m 05s".into(),
            custom: "retry 1".into(),
            ..Default::default()
        };
        // `2m 05s` is 6 columns and `retry 1` is 7; with the tool's separator
        // the row is 25 wide, and the tool holds 10. From 25 down to 16 it
        // gives back one column per column of budget, and the status text
        // stays whole; at 15 and 14 it is gone and the status text still fits.
        for budget in 14usize..=25 {
            let tool_columns = (budget.saturating_sub(15)).min(10);
            let out = label.truncate_suffix(budget, &suffix);
            let expected = if tool_columns == 0 {
                "2m 05s retry 1".to_string()
            } else {
                format!("2m 05s {} retry 1", &"abcdefghij"[..tool_columns])
            };
            assert_eq!(out, expected, "tool must occupy {tool_columns} columns at budget {budget}");
        }
    }

    /// The tool identity is capped at 40 columns even on a suffix with room
    /// to spare: its tail is digest, and past the cap it distinguishes
    /// nothing while crowding out the bar.
    #[test]
    fn worker_tool_is_capped_at_forty_columns() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: "mediapm.tools.yt-dlp@blake3:xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx".into(),
            activity: String::new(),
            completed: String::new(),
            total: String::new(),
        };
        assert_eq!(
            label.truncate_suffix(200, &SuffixComponents::default()),
            "mediapm.tools.yt-dlp@blake3:xxxxxxxxxxxx"
        );
    }

    /// The tool ladder: one row of the plan's progressive-shrink table per
    /// suffix budget, with the demo's 92-column identity and a varied non-hex
    /// digest placeholder that never repeats a short period, so a tool that
    /// returned the wrong slice cannot match by landing on the same letters.
    /// The fixed suffix is 18 columns
    /// (`1000/2000 12m 05s` plus the separator), so a budget of `18 + n`
    /// allots the tool `n` columns.
    ///
    /// Every row asserts the exact rendering, so a tool that disappears
    /// instead of shortening, or that loses its head instead of its tail,
    /// fails here rather than passing as "some prefix of the tool".
    #[test]
    fn worker_tool_ladder_shortens_one_column_at_a_time_keeping_its_head() {
        let digest = "zyxwvutsrqponmlkjihgfedcbaqwertyuiopasdfghjklzxcvbnm";
        let identity = format!("mediapm.tools.yt-dlp@blake3:{digest}");
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: identity.clone(),
            activity: String::new(),
            completed: "1000".into(),
            total: "2000".into(),
        };
        let suffix = SuffixComponents { elapsed: "12m 05s".into(), ..Default::default() };
        for (tool_columns, expected_tool) in [
            (40, format!("mediapm.tools.yt-dlp@blake3:{}", &digest[..12])),
            (34, format!("mediapm.tools.yt-dlp@blake3:{}", &digest[..6])),
            (19, "mediapm.tools.yt-dl".to_string()),
            (14, "mediapm.tools.".to_string()),
            (4, "medi".to_string()),
        ] {
            let budget = 18 + tool_columns;
            assert_eq!(
                label.truncate_suffix(budget, &suffix),
                format!("1000/2000 12m 05s {expected_tool}"),
                "tool must occupy exactly {tool_columns} columns at suffix budget {budget}"
            );
        }
        // The identity is never dropped while a column remains for it, and
        // it is dropped whole at zero: no separator is left behind.
        let full_tool = &identity;
        for budget in 19..=57 {
            let out = label.truncate_suffix(budget, &suffix);
            let tool = out
                .strip_prefix("1000/2000 12m 05s ")
                .unwrap_or_else(|| panic!("tool vanished at budget {budget}: {out:?}"));
            assert!(!tool.is_empty(), "tool vanished at budget {budget}: {out:?}");
            assert!(full_tool.starts_with(tool), "tool lost its head at {budget}: {tool:?}");
            assert!(out.len() <= budget, "row overflows budget {budget}: {out:?}");
        }
        assert_eq!(label.truncate_suffix(18, &suffix), "1000/2000 12m 05s");
    }

    /// The layout reserves the count and timing columns before the prefix
    /// grows, and leaves the tool out of that reservation: the tool is the
    /// field that yields.
    #[test]
    fn worker_suffix_reserves_everything_but_the_tool() {
        let label = WorkerBarLabel {
            status_marker: String::new(),
            workflow_id: String::new(),
            step_id: String::new(),
            tool: "mediapm.tools.yt-dlp@blake3:9a3bc8a61be9".into(),
            activity: String::new(),
            completed: "3".into(),
            total: "5".into(),
        };
        let suffix = SuffixComponents { elapsed: "2m 05s".into(), ..Default::default() };
        // `3/5 2m 05s` is 10 columns; the tool's 40 are not reserved.
        assert_eq!(label.suffix_reserved_width(65, &suffix), 10);
    }
}

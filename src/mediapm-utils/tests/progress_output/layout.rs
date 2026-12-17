//! Slot-layout tests: fixed grid height, slot reuse, ordering, and labels.
//!
//! The renderer owns a fixed grid of reserved slots — one line per slot, never
//! more — and decides which bars are bound to which slot. These tests pin that
//! allocation: children fill upward from the bottom of the child region, the
//! overall bar stays in the last slot, older children keep the earlier lines,
//! and a bar that cannot be bound stays tracked but invisible.

use std::sync::Arc;
use std::time::Duration;

use mediapm_utils::progress::{
    BarLabelTruncation, Brackets, PrefixComponents, Segment, SuffixComponents, TestDimensionSource,
    TestTimeSource, fit_segments, render_colored_tally,
};

use super::common::{
    bar_cells, drawn_width, line_with, mk_with_capacity, mk_with_capacity_and_ts, mk_with_dims,
    without_spinners,
};

/// A worker row's label, laid out the way
/// `mediapm_conductor::orchestration::progress_labels::WorkerBarLabel` lays it
/// out: the workflow identifier (tail kept) and step identifier (head kept)
/// come first, the activity marker trails them, and the suffix carries the
/// timing, then the tool identity drawn bare with its head kept, then the
/// status text. The tool is drawn before the status text but ranked to yield
/// first.
///
/// Duplicated here because `mediapm-utils` cannot depend on the conductor.
/// What these tests are about is the budget the renderer hands the label, and
/// that is the same whichever client fills the slot.
struct WorkerRowLabel {
    /// Workflow the slot is running, e.g. `"default"`.
    workflow_id: String,
    /// Step the slot is running, e.g. `"s3"`.
    step_id: String,
    /// Conductor tool name, e.g. `"yt-dlp"`.
    tool: String,
    /// Worker state marker, e.g. `"active"`.
    activity: String,
}

impl WorkerRowLabel {
    /// The count and timing fields, which never shorten.
    fn timing_suffix(suffix: &SuffixComponents) -> Vec<Segment> {
        let mut segments = Vec::new();
        if !suffix.elapsed.is_empty() {
            segments.push(Segment::keep(suffix.elapsed.clone()));
        }
        if let Some(ref rate) = suffix.rate {
            segments.push(Segment::keep(rate.clone()));
        }
        if let Some(ref eta) = suffix.eta {
            segments.push(Segment::keep(eta.clone()));
        }
        segments
    }

    /// The status text, elastic and unranked so it survives longest.
    fn custom_suffix(suffix: &SuffixComponents) -> Option<Segment> {
        (!suffix.custom.is_empty()).then(|| Segment::elastic(suffix.custom.clone()))
    }

    /// The suffix fields that cannot yield: the timing and the status text.
    fn reserved_suffix(suffix: &SuffixComponents) -> Vec<Segment> {
        let mut segments = Self::timing_suffix(suffix);
        segments.extend(Self::custom_suffix(suffix));
        segments
    }
}

impl BarLabelTruncation for WorkerRowLabel {
    fn truncate_prefix(&self, max_width: usize) -> String {
        let mut segments = Vec::new();
        if !self.workflow_id.is_empty() {
            segments.push(Segment::elastic(self.workflow_id.clone()));
        }
        if !self.step_id.is_empty() {
            segments.push(Segment::elastic_head(self.step_id.clone()));
        }
        if !self.activity.is_empty() {
            segments.push(Segment::keep(self.activity.clone()).brackets(Brackets::Square));
        }
        fit_segments(&segments, max_width)
    }

    fn truncate_suffix(&self, max_width: usize, suffix: &SuffixComponents) -> String {
        let mut segments = Self::timing_suffix(suffix);
        if !self.tool.is_empty() {
            // The conductor caps the identity at 40 columns and ranks it to
            // yield before the status text; the cap goes through the fitter
            // so the head-keeping rule stays one rule.
            let capped = fit_segments(&[Segment::elastic_head(self.tool.clone())], 40);
            segments.push(Segment::elastic_head(capped).yield_priority(1));
        }
        segments.extend(Self::custom_suffix(suffix));
        fit_segments(&segments, max_width)
    }

    fn suffix_reserved_width(&self, max_width: usize, suffix: &SuffixComponents) -> usize {
        fit_segments(&Self::reserved_suffix(suffix), max_width).chars().count()
    }
}

/// A screen with only an overall bar still reserves every slot: the grid height
/// is fixed, so the overall bar sits on the last line and the rest stay blank.
#[test]
fn fixed_height_grid_with_overall() {
    let (terminal, term) = mk_with_capacity(6, 80, 5);
    let (screen, overall) = terminal.screen().with_overall("overall", 10).build();
    overall.set_animating(true);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "\n",
            "\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 0s 0/d 10s",
        ),
        "fixed_height_grid_with_overall"
    );
}

/// A new child takes the bottom child slot; the previous child shifts up one
/// line to make room, and the overall bar does not move.
#[test]
fn add_bar_reuses_bottom_child_slot() {
    let (terminal, term) = mk_with_capacity(5, 80, 4);
    let (screen, overall) = terminal.screen().with_overall("overall", 3).build();
    overall.set_animating(true);

    let c1 = screen.add_bar(5, "tool1");
    c1.set_animating(true);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "⠋       tool1 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/3 0s 0/d 3s",
        ),
        "add_bar_reuses_bottom_child_slot/first"
    );

    let c2 = screen.add_bar(3, "tool2");
    c2.set_animating(true);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "⠙       tool1 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s\n",
            "⠙       tool2 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/3 0s 0/d 3s\n",
            "⠙     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/3 0s 0/d 3s",
        ),
        "add_bar_reuses_bottom_child_slot/second"
    );
}

/// Without an overall bar the child region is the whole grid and children still
/// fill upward from the bottom slot.
#[test]
fn no_overall_reuses_bottom_child_slot() {
    let (terminal, term) = mk_with_capacity(5, 80, 4);
    let screen = terminal.screen().build();

    let c1 = screen.add_bar(5, "task1");
    c1.set_animating(true);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "⠋     task1 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s",
        ),
        "no_overall_reuses_bottom_child_slot/first"
    );

    let c2 = screen.add_bar(3, "task2");
    c2.set_animating(true);
    // The single writer draws frames, not bar operations: attaching no
    // longer pushes an immediate legacy draw (`add_bar` used to write the
    // bar's first frame itself), so the layout this assert pins lands on
    // the next frame — the model the spec's frame-atomic writes describe.
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "⠙     task1 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s\n",
            "⠙     task2 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/3 0s 0/d 3s",
        ),
        "no_overall_reuses_bottom_child_slot/second"
    );
}

/// Adding far more children than there are slots never grows the grid: the four
/// lines keep the four children that took a slot first, oldest at the top, while
/// every later child stays tracked but unbound.
#[test]
fn bar_count_never_grows() {
    let (terminal, term) = mk_with_capacity(5, 80, 4);
    let screen = terminal.screen().build();
    for i in 0..30 {
        let c = screen.add_bar(1, &format!("tool{i}"));
        c.set_animating(true);
        screen.tick();
    }
    assert_eq!(
        &term.contents(),
        concat!(
            "⠏     tool0 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s\n",
            "⠏     tool1 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s\n",
            "⠏     tool2 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s\n",
            "⠏     tool3 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "bar_count_never_grows"
    );
}

/// With an overall bar the child region is the grid minus the overall's own
/// line; five children fill the five child slots, oldest at the top, and the
/// overall bar takes the sixth line.
#[test]
fn children_fill_slots_chronologically() {
    let (terminal, term) = mk_with_capacity(6, 80, 5);
    let (screen, overall) = terminal.screen().with_overall("overall", 10).build();

    overall.set_animating(true);
    for i in 0..5 {
        let c = screen.add_bar(2, &format!("task{i}"));
        c.set_animating(true);
        screen.tick();
    }
    assert_eq!(
        &term.contents(),
        concat!(
            "⠼       task0 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼       task1 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼       task2 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼       task3 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼       task4 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 0s 0/d 10s",
        ),
        "children_fill_slots_chronologically"
    );
}

/// Allocation order is age order: the first child takes the topmost child line
/// and each later child takes the line below it.
#[test]
fn children_are_ordered_by_age() {
    let (terminal, term) = mk_with_capacity(6, 80, 5);
    let (screen, overall) = terminal.screen().with_overall("overall", 10).build();

    let c1 = screen.add_bar(5, "first");
    let c2 = screen.add_bar(5, "second");
    let c3 = screen.add_bar(5, "third");
    c1.set_animating(true);
    c2.set_animating(true);
    c3.set_animating(true);
    overall.set_animating(true);
    screen.tick();
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "⠙       first ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s\n",
            "⠙      second ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s\n",
            "⠙       third ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s\n",
            "⠙     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 0s 0/d 10s",
        ),
        "children_are_ordered_by_age"
    );
}

/// Binding a third child shifts the earlier two up one line without corrupting
/// any rendered value: positions, rates, and ETAs all follow their own bar.
#[test]
fn slot_shift_does_not_corrupt_display() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(6, 80, 5, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 10).build();

    let c1 = screen.add_bar(10, "alpha");
    let c2 = screen.add_bar(10, "beta");
    c1.set_animating(true);
    c2.set_animating(true);
    overall.set_animating(true);
    c1.advance(3);
    c2.advance(7);
    ts.advance(Duration::from_secs(1));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "⠋       alpha ██████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 3/10 1s 18/m 23s\n",
            "⠋        beta ██████████████████████████████████░░░░░░░░░░░░░░░ 7/10 1s 42/m 4s\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 1s 0/d 10s",
        ),
        "slot_shift_does_not_corrupt_display/before"
    );

    let c3 = screen.add_bar(10, "gamma");
    c3.set_animating(true);
    c3.advance(5);
    ts.advance(Duration::from_secs(1));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "⠙       alpha ██████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 3/10 2s 18/m 23s\n",
            "⠙        beta ██████████████████████████████████░░░░░░░░░░░░░░░ 7/10 2s 42/m 4s\n",
            "⠙       gamma ████████████████████████░░░░░░░░░░░░░░░░░░░░░░░░░ 5/10 1s 30/m 10s\n",
            "⠙     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 2s 0/d 10s",
        ),
        "slot_shift_does_not_corrupt_display/after"
    );
}

/// The overall bar keeps its own slot when more children arrive than can be
/// bound: children take the remaining slots in the order they were added, so the
/// display keeps the oldest children and the newest arrivals are the ones left
/// undrawn.
#[test]
fn overall_never_shifts_when_children_overflow() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(5, 80, 4, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 10).build();

    let c1 = screen.add_bar(1, "a");
    let c2 = screen.add_bar(1, "b");
    let c3 = screen.add_bar(1, "c");
    c1.set_animating(true);
    c2.set_animating(true);
    c3.set_animating(true);
    overall.set_animating(true);
    overall.advance(3);
    ts.advance(Duration::from_secs(1));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "⠋           a ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 1s 0/d 1s\n",
            "⠋           b ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 1s 0/d 1s\n",
            "⠋           c ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 1s 0/d 1s\n",
            "⠋     overall ██████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 3/10 1s 18/m 23s",
        ),
        "overall_never_shifts_when_children_overflow/full"
    );

    let d = screen.add_bar(1, "d");
    d.set_animating(true);
    let _ = screen.add_bar(1, "e");
    overall.advance(2);
    ts.advance(Duration::from_secs(1));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "⠙           a ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 2s 0/d 1s\n",
            "⠙           b ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 2s 0/d 1s\n",
            "⠙           c ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 2s 0/d 1s\n",
            "⠙           d ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 1s 0/d 1s\n",
            "⠙     overall ████████████████████████░░░░░░░░░░░░░░░░░░░░░░░░░ 5/10 2s 28/m 10s",
        ),
        "overall_never_shifts_when_children_overflow/overflow"
    );
}

/// Reserved-but-unbound slots render as empty lines rather than ghost bars.
#[test]
fn blank_slots_render_nothing() {
    let (terminal, term) = mk_with_capacity(6, 80, 5);
    let screen = terminal.screen().build();

    let c = screen.add_bar(10, "child");
    c.set_animating(true);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "\n",
            "⠋     child ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 0s 0/d 10s",
        ),
        "blank_slots_render_nothing"
    );
}

/// The child slot is the line directly above the overall bar, never below it.
#[test]
fn child_slot_sits_above_the_pinned_overall() {
    let (terminal, term) = mk_with_capacity(6, 80, 5);
    let (screen, overall) = terminal.screen().with_overall("overall", 10).build();

    let c = screen.add_bar(7, "worker");
    c.set_animating(true);
    overall.set_animating(true);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "\n",
            "⠋      worker ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/7 0s 0/d 7s\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 0s 0/d 10s",
        ),
        "child_slot_sits_above_the_pinned_overall"
    );
}

/// The overall bar keeps the bottom slot even after five children are added.
#[test]
fn overall_stays_in_the_bottom_slot() {
    let (terminal, term) = mk_with_capacity(6, 80, 5);
    let (screen, overall) = terminal.screen().with_overall("overall", 10).build();

    overall.set_animating(true);
    for i in 0..5 {
        let c = screen.add_bar(2, &format!("task{i}"));
        c.set_animating(true);
        screen.tick();
    }
    assert_eq!(
        &term.contents(),
        concat!(
            "⠼       task0 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼       task1 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼       task2 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼       task3 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼       task4 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/2 0s 0/d 2s\n",
            "⠼     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 0s 0/d 10s",
        ),
        "overall_stays_in_the_bottom_slot"
    );
}

/// A bar with no free slot is still tracked even though it is not drawn: the
/// fifth child reports its position through its handle while the grid shows
/// only the four bound children.
#[test]
fn overflow_bars_are_tracked_but_not_drawn() {
    let (terminal, term) = mk_with_capacity(5, 80, 4);
    let screen = terminal.screen().build();

    let c1 = screen.add_bar(5, "tool-a");
    let c2 = screen.add_bar(5, "tool-b");
    let c3 = screen.add_bar(5, "tool-c");
    let c4 = screen.add_bar(5, "tool-d");
    let c5 = screen.add_bar(5, "tool-e");
    for bar in [&c1, &c2, &c3, &c4, &c5] {
        bar.set_animating(true);
    }

    c1.advance(1);
    c2.advance(2);
    c3.advance(3);
    c4.advance(4);
    c5.advance(5);
    screen.tick();

    let contents = term.contents();
    assert!(!contents.contains("tool-e"), "unbound bar must not be drawn: {contents:?}");
    assert_eq!(c5.snapshot().position, 5, "unbound bar must still track its position");
    assert_eq!(
        &contents,
        concat!(
            "⠋     tool-a ██████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 1/5 0s 0/d 4s\n",
            "⠋     tool-b █████████████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 2/5 0s 0/d 3s\n",
            "⠋     tool-c ███████████████████████████████░░░░░░░░░░░░░░░░░░░░░░ 3/5 0s 0/d 2s\n",
            "⠋     tool-d ██████████████████████████████████████████░░░░░░░░░░░ 4/5 0s 0/d 1s",
        ),
        "overflow_bars_are_tracked_but_not_drawn"
    );
}

/// A resolve bar that fits the prefix budget keeps its `[phase]` tag: the name
/// and the phase tag are separate components before anything is drawn, so
/// truncation could drop the tag while shortening the version.
///
/// The three fields are 33 characters and the 80-column terminal pays for the
/// prefix, the suffix and the fill, so nothing is truncated here. The drop order
/// that would apply if it were, where the version shrinks before the phase is
/// removed, is pinned by the inline `truncate_parsed_resolve_label_preserves_phase`
/// unit test.
#[test]
fn resolve_prefix_within_budget_keeps_phase_tag() {
    let dims = Arc::new(TestDimensionSource::new((4, 80)));
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_dims(5, 120, 4, &dims, Some(&ts), false);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();

    let child = screen.add_bar_with_prefix(
        100,
        &PrefixComponents {
            tool_name: "ffmpeg".to_string(),
            version: "autobuild-2026-07-31".to_string(),
            phase: "res".to_string(),
            ..Default::default()
        },
    );
    child.set_animating(true);
    overall.set_animating(true);
    child.set_position(0);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "⠋     ffmpeg autobuild-2026-07-31 [res] ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/100 0s 0/d 1m40s\n",
            "⠋                               overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "resolve_prefix_within_budget_keeps_phase_tag"
    );
}

/// One bar, seeded by label, drawn on a screen of its own.
fn frame_from_label(label: &str) -> String {
    let dims = Arc::new(TestDimensionSource::new((4, 80)));
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_dims(5, 120, 4, &dims, Some(&ts), false);
    let (screen, _overall) = terminal.screen().with_overall("overall", 1).build();
    screen.add_bar(100, label).set_position(0);
    screen.tick();
    without_spinners(&term.contents())
}

/// The same bar, seeded by components. Differs from [`frame_from_label`] only in
/// the constructor, so any difference between the two frames belongs to it.
fn frame_from_prefix(prefix: &PrefixComponents) -> String {
    let dims = Arc::new(TestDimensionSource::new((4, 80)));
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_dims(5, 120, 4, &dims, Some(&ts), false);
    let (screen, _overall) = terminal.screen().with_overall("overall", 1).build();
    screen.add_bar_with_prefix(100, prefix).set_position(0);
    screen.tick();
    without_spinners(&term.contents())
}

/// A screen whose overall row is seeded by a display string.
fn overall_frame_from_label(label: &str, total: u64) -> String {
    let dims = Arc::new(TestDimensionSource::new((4, 80)));
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_dims(5, 120, 4, &dims, Some(&ts), false);
    let (_screen, overall) = terminal.screen().with_overall(label, total).build();
    overall.set_position(1);
    without_spinners(&term.contents())
}

/// The same screen, seeded by components. Differs from
/// [`overall_frame_from_label`] only in the constructor.
fn overall_frame_from_prefix(prefix: &PrefixComponents, total: u64) -> String {
    let dims = Arc::new(TestDimensionSource::new((4, 80)));
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_dims(5, 120, 4, &dims, Some(&ts), false);
    let (_screen, overall) = terminal.screen().with_overall_prefix(prefix, total).build();
    overall.set_position(1);
    without_spinners(&term.contents())
}

/// Moving the overall row off the label route changes its route, not its row.
///
/// Each case pairs a label with the components that label parses into, so a
/// mismatch means the structured constructor altered what the pinned row draws.
/// A row that carried structure is now reachable: the label route could only
/// take a single word plus a count, because anything else is read back out of
/// the rendered string.
#[test]
fn structured_overall_prefix_renders_the_frame_the_label_route_rendered() {
    let cases = [
        (
            "ffmpeg autobuild-2026-07-31 [res]",
            PrefixComponents {
                tool_name: "ffmpeg".to_string(),
                version: "autobuild-2026-07-31".to_string(),
                phase: "res".to_string(),
                ..Default::default()
            },
        ),
        (
            "my tool 1.0 build 7 [pro]",
            PrefixComponents {
                tool_name: "my tool".to_string(),
                version: "1.0 build 7".to_string(),
                phase: "pro".to_string(),
                ..Default::default()
            },
        ),
        (
            "materializing",
            PrefixComponents { tool_name: "materializing".to_string(), ..Default::default() },
        ),
    ];

    for (label, prefix) in cases {
        assert_eq!(
            overall_frame_from_label(label, 3),
            overall_frame_from_prefix(&prefix, 3),
            "{label:?} must draw the same overall row through both constructors"
        );
    }
}

/// A name carrying a space is what the label route cannot express on the
/// overall row. The drawn row matches either way, so the loss shows in the
/// components the handle carries.
#[test]
fn structured_overall_prefix_keeps_a_tool_name_carrying_a_space() {
    let prefix = PrefixComponents {
        tool_name: "my tool".to_string(),
        version: "1.0 build 7".to_string(),
        phase: "pro".to_string(),
        ..Default::default()
    };
    let dims = Arc::new(TestDimensionSource::new((4, 80)));
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, _term) = mk_with_dims(5, 120, 4, &dims, Some(&ts), false);
    let (_screen, overall) = terminal.screen().with_overall_prefix(&prefix, 3).build();
    let snap = overall.snapshot();
    assert_eq!(snap.prefix_components.tool_name, "my tool");
    assert_eq!(snap.prefix_components.version, "1.0 build 7");

    let (terminal, _term) = mk_with_dims(5, 120, 4, &dims, Some(&ts), false);
    let (_screen, parsed) = terminal.screen().with_overall("my tool 1.0 build 7 [pro]", 3).build();
    let snap = parsed.snapshot();
    assert_eq!(snap.prefix_components.tool_name, "my");
    assert_eq!(snap.prefix_components.version, "tool 1.0 build 7");
}

/// Moving a bar off the label route changes its route, not its row.
///
/// Each case pairs a label with the components that label used to be parsed
/// into. A mismatch means the migration altered what a bar draws, which is the
/// one thing it was not meant to do.
#[test]
fn structured_prefix_renders_the_frame_the_label_route_rendered() {
    let cases = [
        (
            "ffmpeg autobuild-2026-07-31 [res]",
            PrefixComponents {
                tool_name: "ffmpeg".to_string(),
                version: "autobuild-2026-07-31".to_string(),
                phase: "res".to_string(),
                ..Default::default()
            },
        ),
        (
            // A tool reporting no version drops the field and its space.
            "media-tagger [fch]",
            PrefixComponents {
                tool_name: "media-tagger".to_string(),
                phase: "fch".to_string(),
                ..Default::default()
            },
        ),
        (
            // Neither a version nor a phase, which is all the parser is for.
            "materializing",
            PrefixComponents { tool_name: "materializing".to_string(), ..Default::default() },
        ),
    ];

    for (label, prefix) in cases {
        assert_eq!(
            frame_from_label(label),
            frame_from_prefix(&prefix),
            "{label:?} must draw the same row through both constructors"
        );
    }
}

/// A name carrying a space is what the label route cannot express: the parser
/// reads the first token as the name and the rest as the version. The drawn row
/// happens to match either way, so the loss shows in the components the bar
/// carries, which is what truncation then shortens field by field.
#[test]
fn structured_prefix_keeps_a_tool_name_carrying_a_space() {
    let prefix = PrefixComponents {
        tool_name: "my tool".to_string(),
        version: "1.0 build 7".to_string(),
        phase: "pro".to_string(),
        ..Default::default()
    };
    assert_eq!(prefix.display_label(), "my tool 1.0 build 7 [pro]");

    let dims = Arc::new(TestDimensionSource::new((4, 80)));
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, _term) = mk_with_dims(5, 120, 4, &dims, Some(&ts), false);
    let (screen, _overall) = terminal.screen().with_overall("overall", 1).build();

    let structured = screen.add_bar_with_prefix(100, &prefix);
    assert_eq!(structured.snapshot().prefix_components.tool_name, "my tool");
    assert_eq!(structured.snapshot().prefix_components.version, "1.0 build 7");

    let parsed = screen.add_bar(100, &prefix.display_label());
    assert_eq!(parsed.snapshot().prefix_components.tool_name, "my");
    assert_eq!(parsed.snapshot().prefix_components.version, "tool 1.0 build 7");

    assert!(frame_from_prefix(&prefix).contains("my tool 1.0 build 7 [pro]"));
}

/// A multi-word label with no bracket is kept whole as the tool name rather
/// than being reduced to its first token.
#[test]
fn resolve_label_multiword_no_bracket_keeps_whole_label() {
    let dims = Arc::new(TestDimensionSource::new((4, 80)));
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_dims(5, 120, 4, &dims, Some(&ts), false);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();

    let child = screen.add_bar(100, "syncing tools");
    child.set_animating(true);
    overall.set_animating(true);
    child.set_position(0);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "⠋     syncing tools ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/100 0s 0/d 1m40s\n",
            "⠋           overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "resolve_label_multiword_no_bracket_keeps_whole_label"
    );
}

/// A worker slot seeded with the coordinator's `idle` still draws its tool name
/// at 80 columns, in the suffix after the timing.
///
/// The seed is four columns and a client label can only be shortened by
/// [`fit_segments`], never lengthened, so a prefix slot sized from the seed
/// leaves the label nothing to grow into. The 80-column line has room for
/// `default s3 [active]` and a tool behind the timing, and a run that drops the
/// tool here loses the only thing that says which tool the slot is running.
#[test]
fn prefix_slot_is_not_pinned_to_the_seed_label() {
    let (terminal, term) = mk_with_capacity(4, 80, 3);
    let screen = terminal.screen().build();

    let worker = screen.add_bar(1, "idle");
    worker.set_truncation(Arc::new(WorkerRowLabel {
        workflow_id: "default".to_string(),
        step_id: "s3".to_string(),
        tool: "yt-dlp".to_string(),
        activity: "active".to_string(),
    }));
    screen.tick();

    let contents = term.contents();
    assert!(contents.contains("yt-dlp"), "worker row lost its tool name: {contents:?}");
    assert!(!contents.contains("(yt-dlp)"), "the tool identity is drawn bare: {contents:?}");
}

/// The worker row at every width the old plan's ladder table listed.
///
/// That table was derived with five overhead columns, but a frame spends
/// `FRAME_OVERHEAD_COLUMNS = 4`, so its prefix and bar columns were wrong even
/// for the code of its day. These frames are pinned from the renderer instead.
/// The row carries a 92-column identity and a status text, so at each width it
/// shows which field gives way: the tool gives columns back one at a time,
/// keeping its head, and the status text survives it. The bar never disappears:
/// from 85 columns down it holds its one-cell minimum while the labels take the
/// rest.
#[test]
fn worker_row_ladder_at_the_tabulated_widths() {
    for (width, expected) in [
        (
            160u16,
            "⠋     default s3 [active] ████████████████████████████████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 10s mediapm.tools.yt-dlp@blake3:9a3bc8a61be9 retry 1",
        ),
        (
            120u16,
            "⠋     default s3 [active] ████████████████████░░░░░░░░░░░░░░░░░░░░░ 10s mediapm.tools.yt-dlp@blake3:9a3bc8a61be9 retry 1",
        ),
        (
            85u16,
            "⠋     default s3 [active] ███░░░ 10s mediapm.tools.yt-dlp@blake3:9a3bc8a61be9 retry 1",
        ),
        (80u16, "⠋     default s3 [active] ░ 10s mediapm.tools.yt-dlp@blake3:9a3bc8a61be9 retry 1"),
        (70u16, "⠋     default s3 [active] ░ 10s mediapm.tools.yt-dlp@blake3:9a retry 1"),
        (66u16, "⠋     default s3 [active] ░ 10s mediapm.tools.yt-dlp@blake retry 1"),
        (60u16, "⠋     default s3 [active] ░ 10s mediapm.tools.yt-dlp retry 1"),
    ] {
        let (terminal, term) = mk_with_capacity(2, width, 1);
        let screen = terminal.screen().build();
        let worker = screen.add_bar(2, "idle");
        worker.set_animating(true);
        worker.set_suppress_rate_eta(true);
        worker.set_truncation(Arc::new(WorkerRowLabel {
            workflow_id: "default".to_string(),
            step_id: "s3".to_string(),
            tool: "mediapm.tools.yt-dlp@blake3:9a3bc8a61be91142e00e681cfecedc5333c0b2200458bd511119ed83c79e4d5a".to_string(),
            activity: "active".to_string(),
        }));
        worker.set_suffix_components(SuffixComponents {
            elapsed: "10s".into(),
            custom: "retry 1".into(),
            ..Default::default()
        });
        worker.set_position(1);
        screen.tick();
        assert_eq!(term.contents(), expected, "width {width}");
    }
}

/// A narrow frame keeps a one-cell bar and gives up the label before the
/// suffix.
///
/// At 20 columns the suffix reserves its tally and timing, leaving the prefix a
/// single column: the bar holds its one-cell minimum and the label shrinks to
/// nothing rather than the bar disappearing.
///
/// The wide half is the rest of the contract: at 80 the fill has room to grow,
/// so the row keeps its bar and its label.
#[test]
fn a_narrow_row_keeps_a_one_cell_bar_and_its_suffix() {
    let (terminal, term) = mk_with_capacity(2, 20, 1);
    let screen = terminal.screen().build();
    let bar = screen.add_bar(3, "default s3 (ffmpeg)");
    bar.set_animating(true);
    bar.advance(1);
    screen.tick();
    assert_eq!(
        &term.contents(),
        "⠋    ░ 1/3 0s 0/d 2s",
        "narrow row keeps one bar cell and the suffix, dropping the label first"
    );

    let (terminal, term) = mk_with_capacity(2, 80, 1);
    let screen = terminal.screen().build();
    let bar = screen.add_bar(3, "default s3 (ffmpeg)");
    bar.set_animating(true);
    bar.advance(1);
    screen.tick();
    assert_eq!(
        &term.contents(),
        "⠋     default s3 (ffmpeg) █████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░ 1/3 0s 0/d 2s",
        "a wide row keeps its fill and its timing"
    );
}

/// A bar whose position counts discrete units drops the rate and eta a byte
/// budget would render, and the width it no longer reserves lengthens the
/// fill.
///
/// The first frame carries both rows: identical tally, identical elapsed,
/// identical position, and only the suppression flag differs, so the two
/// trailing segments (`0/d` rate, `2s` eta) are the flag's whole visible
/// effect. The second frame is the suppressed row alone: with no sibling
/// asking for wider suffix columns, the budget reserves only what the row
/// draws and the fill inherits the rest — which is what pins the
/// measurement/draw equality for the flag rather than only its text.
#[test]
fn suppressed_row_drops_rate_and_eta_and_the_fill_takes_their_columns() {
    let (terminal, term) = mk_with_capacity(3, 60, 2);
    let screen = terminal.screen().build();
    let plain = screen.add_bar(3, "plain");
    plain.set_animating(true);
    plain.advance(1);
    let suppressed = screen.add_bar(3, "steps");
    suppressed.set_animating(true);
    suppressed.set_suppress_rate_eta(true);
    suppressed.advance(1);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "⠋     plain ███████████░░░░░░░░░░░░░░░░░░░░░░░ 1/3 0s 0/d 2s\n",
            "⠋     steps ███████████░░░░░░░░░░░░░░░░░░░░░░░ 1/3 0s",
        ),
        "only the suppressed row's rate and eta segments disappear"
    );

    let (terminal, term) = mk_with_capacity(2, 60, 1);
    let screen = terminal.screen().build();
    let suppressed = screen.add_bar(3, "steps");
    suppressed.set_animating(true);
    suppressed.set_suppress_rate_eta(true);
    suppressed.advance(1);
    screen.tick();
    assert_eq!(
        &term.contents(),
        "⠋     steps █████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 1/3 0s",
        "the suppressed row reserves only what it draws, so its fill grows"
    );
}

/// A label that renders a tally, a timing, a rate, and an ETA, the way the
/// conductor's `StepBarLabel` renders the pinned overall workflow row.
///
/// Duplicated here because `mediapm-utils` cannot depend on the conductor,
/// the same duplication `WorkerRowLabel` above carries.
struct TallyRowLabel;

impl BarLabelTruncation for TallyRowLabel {
    fn truncate_prefix(&self, max_width: usize) -> String {
        fit_segments(&[Segment::keep("default".to_string())], max_width)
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
        let mut segments = Vec::new();
        if !suffix.count.is_empty() && !suffix.total.is_empty() {
            segments.push(Segment::keep(render_colored_tally(
                &suffix.count,
                &suffix.total,
                color_code,
            )));
        }
        if !suffix.elapsed.is_empty() {
            segments.push(Segment::keep(suffix.elapsed.clone()));
        }
        if let Some(ref rate) = suffix.rate {
            segments.push(Segment::keep(rate.clone()));
        }
        if let Some(ref eta) = suffix.eta {
            segments.push(Segment::keep(eta.clone()));
        }
        fit_segments(&segments, max_width)
    }
}

/// A client label reserves exactly the width of the suffix it draws, so the
/// column it no longer needs goes to the fill.
///
/// The built-in suffix renderer opens `count`/`total` with a space of its own,
/// and that space is measured from the same renderer the row draws through, so
/// a row without a client label reserves it and its fill is one cell shorter. A
/// client label replaces the suffix wholesale, and `fit_segments` joins its
/// pieces with single spaces and puts nothing in front, so the fitted string is
/// one column narrower and the fill claims it.
///
/// Both rows below carry the same tally, timing, rate, and ETA, and draw the
/// same text. Only the fill differs, and it differs by exactly the one column
/// the suffix measurement gave back. This is what moves the workflow screen:
/// `suffix_w` is one width for the whole frame, so the overall row giving up
/// that space lengthens the fill on every row of the screen, and the rows that
/// keep their own text look one cell longer for a reason that is not theirs.
#[test]
fn client_suffix_reserves_exactly_what_it_draws_and_the_fill_keeps_the_rest() {
    let (terminal, term) = mk_with_capacity(2, 80, 1);
    let screen = terminal.screen().build();
    let bar = screen.add_bar(12, "default");
    bar.set_animating(true);
    bar.advance(4);
    screen.tick();
    assert_eq!(
        &term.contents(),
        "⠋     default █████████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 4/12 0s 0/d 8s",
        "the built-in suffix renderer opens the tally with a space, and the fill reserves it"
    );

    let (terminal, term) = mk_with_capacity(2, 80, 1);
    let screen = terminal.screen().build();
    let bar = screen.add_bar(12, "default");
    bar.set_animating(true);
    bar.advance(4);
    bar.set_truncation(Arc::new(TallyRowLabel));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "⠋     default ",
            "█████████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░",
            " 4/12 0s 0/d 8s"
        ),
        "a client label draws a suffix with no leading space, and the fill takes that column"
    );
}

/// A client label's tally wears the fill's colour, so `4/4` and the bar
/// beside it do not disagree about the row's status.
///
/// `contents_formatted` keeps cell colours as SGR bytes; `contents` drops
/// them. The whole row is asserted, so a wrong colour on the spinner, the
/// fill or the tally cannot hide behind a substring match.
#[test]
fn client_suffix_tally_and_fill_share_one_color() {
    let was_enabled = console::colors_enabled();
    console::set_colors_enabled(true);
    let (terminal, term) = mk_with_capacity(1, 40, 1);
    let screen = terminal.screen().build();
    let bar = screen.add_bar(4, "default");
    bar.set_animating(true);
    bar.set_suppress_rate_eta(true);
    bar.advance(4);
    bar.set_truncation(Arc::new(TallyRowLabel));
    screen.tick();
    let grid = String::from_utf8(term.contents_formatted()).expect("formatted grid is UTF-8");
    console::set_colors_enabled(was_enabled);

    assert_eq!(
        grid,
        concat!(
            "\x1b[32m⠋\x1b[m     default ",
            "\x1b[33m███████████████████\x1b[m ",
            "\x1b[33m4/4\x1b[m 0s\x1b[m"
        )
    );
}

/// A finalizing overall row is cyan on its spinner, fill, tally and word,
/// and green nowhere. `contents` strips the SGR bytes, so this reads the
/// encoded frame through `contents_formatted`; a plain-text assertion could
/// not tell cyan from green.
#[test]
fn finalizing_overall_row_is_cyan_never_green() {
    let was_enabled = console::colors_enabled();
    console::set_colors_enabled(true);
    let (terminal, term) = mk_with_capacity(3, 60, 2);
    let (screen, overall) = terminal.screen().with_overall("overall", 10).build();
    let child = screen.add_bar(10, "child");
    child.set_animating(true);
    overall.set_animating(true);
    child.set_position(4);
    overall.set_position(5);
    child.begin_finalizing();
    overall.begin_finalizing();
    screen.tick();
    let grid = String::from_utf8(term.contents_formatted()).expect("formatted grid is UTF-8");
    console::set_colors_enabled(was_enabled);

    let overall_line = line_with(&grid, "overall");
    assert!(
        !overall_line.contains("\x1b[32m"),
        "a finalizing overall row must never be green: {overall_line:?}"
    );
    assert!(overall_line.contains("\x1b[36m5/10"), "the overall tally is cyan: {overall_line:?}");
    assert!(
        overall_line.contains("\x1b[36mfinalizing"),
        "the overall row carries the cyan word: {overall_line:?}"
    );
    assert!(
        overall_line.matches("\x1b[36m").count() >= 4,
        "spinner, fill, tally and word are all cyan: {overall_line:?}"
    );

    let child_line = line_with(&grid, "child");
    assert!(
        child_line.contains("\x1b[36m4/10"),
        "a finalizing child's tally is cyan too: {child_line:?}"
    );
    assert!(!child_line.contains("\x1b[32m"), "child is never green: {child_line:?}");
}

/// A label with nothing of its own to say, the shape a conductor worker slot
/// has when its client truncation cannot fit any of its fields.
///
/// The prefix is unconditionally empty and the suffix carries the timing and
/// nothing else, so the row is bare without its timing: no prefix and no
/// tally. This is the shape the timing-survival assertion exists for.
struct BareRowLabel;

impl BarLabelTruncation for BareRowLabel {
    fn truncate_prefix(&self, _max_width: usize) -> String {
        String::new()
    }

    fn truncate_suffix(&self, _max_width: usize, suffix: &SuffixComponents) -> String {
        suffix.elapsed.clone()
    }
}

/// A row with nothing left on it keeps its clock instead of a bare spinner.
///
/// This screen carries the shape that makes losing the timing a regression: a
/// second row reserves a suffix slot for its tally, and a bare row on the same
/// screen is rendered into that same slot.
///
/// So the assertion is on content rather than on geometry. Both rows are the
/// same drawn width whether the bare row keeps its timing or not, because the
/// slot is the same either way; what a stripped bare row would draw is the same
/// width of nothing. Its timing being on the row is the whole difference, and
/// it is what stops the row reading as a spinner with nothing beside it.
#[test]
fn a_row_with_nothing_left_keeps_its_timing() {
    let (terminal, term) = mk_with_capacity(2, 16, 2);
    let screen = terminal.screen().build();

    // The tally row sets the screen's suffix slot, so the bare row beside it
    // has somewhere to render its clock.
    let tally = screen.add_bar(3, "tally row");
    tally.set_truncation(Arc::new(TallyRowLabel));
    tally.advance(1);

    // The bare row names nothing and carries no tally of its own.
    let bare = screen.add_bar(3, "bare row");
    bare.set_truncation(Arc::new(BareRowLabel));
    bare.advance(1);

    terminal.tick();
    let contents = term.contents();
    let lines: Vec<&str> = contents.lines().filter(|line| !line.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "both rows must be drawn:\n{contents:?}");

    let _tally_line = lines.iter().find(|line| line.contains("1/3")).copied().unwrap_or_else(|| {
        panic!("the tally row must render its tally, which is what reserves the suffix slot:\n{contents:?}")
    });
    let bare_line = lines.iter().find(|line| !line.contains("1/3")).copied().unwrap_or_else(|| {
        panic!("the bare row must be drawn beside the tally row:\n{contents:?}")
    });

    // The spinner is the first character of every bar line, so what the row
    // says is everything after it.
    let bare_text = bare_line.chars().skip(1).collect::<String>();
    assert_eq!(
        bare_text.trim(),
        "░ 0s",
        "a row with no label and no tally must keep its bar and its timing rather than render nothing:\n{contents:?}"
    );
    assert!(bar_cells(&contents) >= 2, "every live row keeps a bar at this width:\n{contents:?}");
    for line in &lines {
        assert!(
            bar_cells(line) >= 1,
            "each live row keeps a bar of its own at this width:\n{contents:?}"
        );
    }
}

/// Every row on a screen is drawn into the same prefix slot.
///
/// The layout settles one `prefix_w` and one `suffix_w` for the whole frame
/// from the widest label and the widest suffix on it, and right-aligns every
/// prefix into that slot. Three seeds three different lengths apart is the
/// measurement: each label ends at the same column, and each one ends at a
/// column past its own text, which is only true if the short labels were padded
/// out to the slot the long one set.
#[test]
fn every_row_shares_one_prefix_slot_whatever_its_label_is() {
    let (terminal, term) = mk_with_capacity(3, 80, 3);
    let screen = terminal.screen().build();

    let labels = ["a", "abcdefghijklmnopqrstuvwxyz", "mid"];
    for (index, label) in labels.iter().enumerate() {
        let bar = screen.add_bar(3, label);
        bar.advance(index as u64);
    }
    terminal.tick();

    let contents = term.contents();
    let ends: Vec<usize> = labels
        .iter()
        .map(|label| {
            let line = line_with(&contents, label);
            let start = line
                .find(label)
                .unwrap_or_else(|| panic!("label {label:?} must be drawn in full:\n{contents:?}"));
            assert!(drawn_width(line) <= 80, "a row longer than the terminal wrapped: {line:?}");
            start + label.chars().count()
        })
        .collect();

    assert_eq!(
        ends[0], ends[1],
        "a one-character label and a twenty-six-character one must end at the same column:\n{contents:?}"
    );
    assert_eq!(
        ends[1], ends[2],
        "the widest label sets the slot the others are padded into:\n{contents:?}"
    );
    assert!(
        ends[2] > labels[2].chars().count() + 2,
        "a short label must be padded out to the slot rather than sit against the spinner:\n{contents:?}"
    );
}

/// The workflow row end to end: the prefix carries the names and the activity
/// tag only, and the bare tool identity is the suffix's last field, at a wide
/// and at a narrow width.
///
/// The narrow frame is the interesting one: the tool must shorten rather than
/// disappear, and it must keep its head while the workflow id keeps its tail.
#[test]
fn workflow_row_keeps_the_tool_in_the_suffix_at_wide_and_narrow_widths() {
    let render = |cols: u16| {
        let (terminal, term) = mk_with_capacity(3, cols, 2);
        let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
        let worker = screen.add_bar(5, "idle");
        worker.set_suppress_rate_eta(true);
        worker.set_truncation(Arc::new(WorkerRowLabel {
            workflow_id: "default".to_string(),
            step_id: "s3".to_string(),
            tool: "mediapm.tools.yt-dlp@blake3:9a3bc8a61be91142e00e681cfecedc5333c0b2200458bd511119ed83c79e4d5a".to_string(),
            activity: "active".to_string(),
        }));
        worker.set_animating(true);
        overall.set_animating(true);
        worker.set_position(0);
        screen.tick();
        term.contents()
    };
    assert_eq!(
        render(100),
        concat!(
            "\n",
            "⠋     default s3 [active] ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0s mediapm.tools.yt-dlp@blake3:9a3bc8a61be9\n",
            "⠋                 overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "workflow row at 100 columns"
    );
    assert_eq!(
        render(55),
        concat!(
            "\n",
            "⠋     default s3 [active] ░ 0s mediapm.tools.yt-dlp@bla\n",
            "⠋                 overall ░ 0/1 0s 0/d 1s",
        ),
        "workflow row at 55 columns"
    );
}

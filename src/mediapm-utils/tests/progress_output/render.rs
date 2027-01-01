//! Exact-output tests for rendered bar shapes.
//!
//! One canonical test per terminal status (active, success, `[F]` failure, an
//! overall bar that failed while its child succeeded), plus the geometry and
//! rate/ETA fields those lines carry. Every assertion is an exact equality
//! against the full captured frame: rendered output is not a stability
//! contract in general, but these strings are what pins the layout algorithm,
//! the prefix/suffix field order, and the status markers until the shapes are
//! deliberately changed.

use std::sync::Arc;
use std::time::Duration;

use mediapm_utils::progress::{BarLabelTruncation, SuffixComponents, TestTimeSource};

use super::common::{H, W, mk_with_capacity, mk_with_capacity_and_ts};

/// An active child above a pinned overall bar renders both lines.
#[test]
fn active_child_with_overall_renders_exactly() {
    let (terminal, term) = mk_with_capacity(3, 80, 2);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(5, "child");
    child.set_animating(true);
    overall.set_animating(true);
    child.set_position(0);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "⠋       child ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "active_child_with_overall_renders_exactly"
    );
}

/// One budget per frame, whatever each row's suffix says.
///
/// A row's elapsed string grows on the clock (`0s` becomes `4m18s` across the
/// minute boundary) with no mutation behind it, and the row beside it
/// carries a longer count segment. The frame must settle one `prefix_w` and
/// one `suffix_w` from the widest row and give every row the same one, so all
/// lines end their fill at the same column. This is the contract the
/// change-detection removal leans on: nothing about the settlement is
/// remembered between frames.
#[test]
fn every_row_shares_one_budget_when_a_suffix_grows() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(4, 80, 3, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(5, "child");
    let sibling = screen.add_bar(12345, "sibling");
    child.set_animating(true);
    sibling.set_animating(true);
    overall.set_animating(true);
    screen.tick();
    // Four minutes eighteen seconds of wall clock with no mutation at all:
    // the elapsed suffix crosses the minute boundary from `0s` to `4m18s`,
    // every row's maximum grows, and the settlement must follow on this tick.
    ts.advance(Duration::from_secs(258));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "⠙       child ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 4m18s 0/d 5s\n",
            "⠙     sibling ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/12k 4m18s 0/d 3h25m\n",
            "⠙     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 4m18s 0/d 1s",
        ),
        "every_row_shares_one_budget_when_a_suffix_grows"
    );
}

/// An unbound slot is an empty line of the frame, not a foreign one.
///
/// The screen reserves four slots and binds one bar, so the slots with no
/// source draw as empty lines — no spinner, no fill — and the frame retains
/// them as blank rows between frames, so a later bind finds the bar already
/// blank.
#[test]
fn an_unbound_slot_draws_an_empty_line() {
    let (terminal, term) = mk_with_capacity(4, 80, 4);
    let (screen, _overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(5, "child");
    child.set_animating(true);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "⠋       child ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s",
        ),
        "an_unbound_slot_draws_an_empty_line"
    );
}

/// A failed child carries the `[F]` marker and loses its rate field.
#[test]
fn failed_child_with_overall_shows_marker() {
    let (terminal, term) = mk_with_capacity(3, 80, 2);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(5, "child");
    overall.set_animating(true);
    screen.tick();
    child.finish_error();
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "·              [F] child ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s\n",
            "⠙                overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "failed_child_with_overall_shows_marker"
    );
}

/// A successful child renders a full bar with no status bracket at all.
#[test]
fn success_child_with_overall_renders_full_bar() {
    let (terminal, term) = mk_with_capacity(3, 80, 2);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(5, "child");
    overall.set_animating(true);
    child.set_position(5);
    screen.tick();
    child.finish_success();
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "·       child ████████████████████████████████████████████████████ 5/5 0s\n",
            "⠙     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "success_child_with_overall_renders_full_bar"
    );
}

/// A successful child and a successful overall bar both render full bars and
/// full counts.
///
/// Restored from the pre-rebuild suite (`two_lines.rs:78`, inventory
/// `two_lines_exact_both_finished`), which could not be carried over while the
/// overall handle was disconnected from the renderer.
#[test]
fn both_child_and_overall_finish_render_exactly() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 3).build();
    let child = screen.add_bar(5, "child");
    child.set_position(5);
    ts.advance(Duration::from_secs(1));
    screen.tick();
    child.finish_success();
    overall.advance(3);
    overall.finish_success();
    ts.advance(Duration::from_secs(1));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "·       child ███████████████████████████████████████████████████████████ 5/5 1s\n",
            "·     overall ███████████████████████████████████████████████████████████ 3/3 1s",
        ),
        "both_child_and_overall_finish_render_exactly"
    );
}

/// A failed overall bar carries the `[F]` marker while its child still renders
/// as a success.
///
/// Restored from the pre-rebuild suite (`two_lines.rs:102`, inventory
/// `two_lines_exact_overall_abandoned`, an error variant byte-identical to
/// `two_lines.rs:125`). The overall's failure state only reaches the frame
/// through the handle the builder returns.
#[test]
fn overall_failed_while_child_succeeded_renders_marker() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 3).build();
    let child = screen.add_bar(5, "child");
    child.set_position(5);
    ts.advance(Duration::from_secs(1));
    screen.tick();
    child.finish_success();
    overall.finish_error();
    ts.advance(Duration::from_secs(1));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "·                    child ██████████████████████████████████████████████ 5/5 1s\n",
            "·              [F] overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/3 1s",
        ),
        "overall_failed_while_child_succeeded_renders_marker"
    );
}

/// A custom suffix survives onto a finished, failed bar.
#[test]
fn failed_child_custom_suffix_renders() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 5).build();
    let child = screen.add_bar(5, "child");
    overall.set_animating(true);
    child.set_position(3);
    ts.advance(Duration::from_secs(1));
    screen.tick();
    child
        .set_suffix_components(SuffixComponents { custom: "aborted".into(), ..Default::default() });
    child.finish_error();
    ts.advance(Duration::from_secs(1));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "·              [F] child ████████████████████████░░░░░░░░░░░░░░░░ 3/5 1s aborted\n",
            "⠙                overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 2s 0/d 5s",
        ),
        "failed_child_custom_suffix_renders"
    );
}

/// A known progress/time pair renders a known rate and a derived ETA.
#[test]
fn rate_and_eta_at_known_progress() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(1000, "test");
    child.set_animating(true);
    overall.set_animating(true);
    child.set_position(500);
    ts.advance(Duration::from_secs(1));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "⠋        test ██████████████████████░░░░░░░░░░░░░░░░░░░░░░░ 500/1.0k 1s 50/s 10s\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 1s 0/d 1s",
        ),
        "rate_and_eta_at_known_progress"
    );
}

/// The eta the layout reserves is the eta the row draws, on every tick.
///
/// A tick with fresh progress draws through the frame's dirty-slot sync, which
/// has always carried the eta. A *stale* tick — nothing advanced, so the slot
/// is not dirty — redraws through `sync_slot`, which used to push its eta as
/// `None`: the row lost `10s` while the budget still reserved its columns, and
/// those columns came out as trailing pad. That is the measurement/draw
/// divergence this pins, and the last frame is the one to read: it is the
/// frame `sync_slot` alone produced.
#[test]
fn a_stale_tick_still_draws_the_reserved_eta() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(1000, "test");
    child.set_animating(true);
    overall.set_animating(true);
    // The first frame absorbs the initial dimension change. That frame
    // short-circuits its dirty swap (`resized || …`), so the following tick is
    // the one that turns the progress into a draw, and the tick after it is
    // the genuinely stale one where `sync_slot` is the only writer.
    screen.tick();
    child.set_position(500);
    ts.advance(Duration::from_secs(1));
    screen.tick();
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "⠹        test ██████████████████████░░░░░░░░░░░░░░░░░░░░░░░ 500/1.0k 1s 50/s 10s\n",
            "⠹     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 1s 0/d 1s",
        ),
        "a_stale_tick_still_draws_the_reserved_eta"
    );
}

/// An idle bar still renders a rate field (`0/d`) rather than omitting it.
#[test]
fn idle_bar_renders_zero_rate() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(100, "idle");
    child.set_animating(true);
    overall.set_animating(true);
    ts.advance(Duration::from_secs(2));
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "⠋        idle ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/100 2s 0/d 1m40s\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 2s 0/d 1s",
        ),
        "idle_bar_renders_zero_rate"
    );
}

/// The rate must not drift while nothing progresses: the elapsed clock keeps
/// moving, so a stale tick recomputes elapsed without touching the rate.
#[test]
fn rate_stable_on_stale_ticks() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(1000, "test");
    child.set_animating(true);
    overall.set_animating(true);
    child.set_position(500);
    screen.tick();
    ts.advance(Duration::from_millis(60));
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "⠋        test ██████████████████████░░░░░░░░░░░░░░░░░░░░░░ 500/1.0k 0s 0/d 8m20s\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "rate_stable_on_stale_ticks/progress"
    );

    for _ in 0..20 {
        ts.advance(Duration::from_millis(50));
        screen.tick();
    }
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "⠋        test ██████████████████████░░░░░░░░░░░░░░░░░░░░░░░ 500/1.0k 1s 455/s 1s\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 1s 0/d 1s",
        ),
        "rate_stable_on_stale_ticks/stale"
    );
}

/// More progress recomputes the rate instead of leaving the earlier value.
#[test]
fn rate_recomputed_after_more_progress() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 1).build();
    let child = screen.add_bar(2000, "test");
    child.set_animating(true);
    overall.set_animating(true);
    child.set_position(10);
    ts.advance(Duration::from_millis(2));
    screen.tick();
    ts.advance(Duration::from_millis(60));
    let small = term.contents();

    child.set_position(1500);
    screen.tick();
    ts.advance(Duration::from_millis(60));
    let large = term.contents();

    assert_ne!(small, large, "the rate/progress fields must differ between 10 and 1500");
    assert_eq!(
        &small,
        concat!(
            "\n",
            "⠋        test ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 10/2.0k 0s 500/s 3s\n",
            "⠋     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "rate_recomputed_after_more_progress/small"
    );
    assert_eq!(
        &large,
        concat!(
            "\n",
            "⠙        test ████████████████████████████████░░░░░░░░░░░ 1.5k/2.0k 0s 2.9k/s 0s\n",
            "⠙     overall ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/1 0s 0/d 1s",
        ),
        "rate_recomputed_after_more_progress/large"
    );
}

/// A label inside the prefix budget is drawn in full: nothing is trimmed, and the
/// count/total field sits in the suffix exactly as composed.
///
/// The label is 26 characters against the 40-column prefix budget, so no
/// truncation happens here; this pins that a label which fits is not truncated.
/// The trim itself, and the order it removes fields in, is pinned by the inline
/// `semantic_truncate_prefix_*` unit tests.
#[test]
fn label_within_the_prefix_budget_is_not_truncated() {
    let (terminal, term) = mk_with_capacity(6, 80, 5);
    let screen = terminal.screen().build();
    let child = screen.add_bar(5, "abcdefghijklmnopqrstuvwxyz");
    child.set_animating(true);
    screen.tick();
    let contents = term.contents();
    let bar_line = contents.lines().next_back().expect("a bar line must be drawn");
    assert!(bar_line.contains("0/5"), "count/total must be present in full: {bar_line:?}");
    assert_eq!(
        contents,
        concat!(
            "\n",
            "\n",
            "\n",
            "\n",
            "⠋     abcdefghijklmnopqrstuvwxyz ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/5 0s 0/d 5s",
        ),
        "label_within_the_prefix_budget_is_not_truncated"
    );
}

/// A bar whose total is zero still renders as a tracked bar (the `0/0` guard).
#[test]
fn zero_total_bar_renders() {
    let (terminal, term) = mk_with_capacity(6, 80, 5);
    let (screen, overall) = terminal.screen().with_overall("overall", 0).build();
    let child = screen.add_bar(0, "zero");
    child.set_animating(true);
    overall.set_animating(true);
    screen.tick();
    assert_eq!(
        &term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "\n",
            "⠋        zero ███████████████████████████████████████████████████████ 0/0 0s 0/d\n",
            "⠋     overall ███████████████████████████████████████████████████████ 0/0 0s 0/d",
        ),
        "zero_total_bar_renders"
    );
}

/// No rendered line may carry an elapsed *bracket*: the elapsed field is part
/// of the composed suffix, so a template that re-introduced `{elapsed_precise}`
/// would print a second timestamp (and a `[` that does not belong).
#[test]
fn no_line_carries_an_elapsed_bracket() {
    let (terminal, term) = mk_with_capacity(H, W, 4);
    let (screen, overall) = terminal.screen().with_overall("overall", 5).build();
    let child = screen.add_bar(3, "tool-a");
    child.set_animating(true);
    overall.set_animating(true);
    screen.tick();
    let contents = term.contents();
    for line in contents.lines() {
        assert!(
            !line.contains('['),
            "no status marker brackets are expected on these bars, so a `[` means a \
             duplicate elapsed template: {line:?}"
        );
    }
    assert_eq!(
        contents,
        concat!(
            "\n",
            "\n",
            "\n",
            "⠋      tool-a ░░░░░░░░░░░░ 0/3 0s 0/d 3s\n",
            "⠋     overall ░░░░░░░░░░░░ 0/5 0s 0/d 5s",
        ),
        "no_line_carries_an_elapsed_bracket"
    );
}

/// Assert that every drawn row keeps exactly one space on each side of its bar.
///
/// The frame template is the only place a separator is added
/// (`{spinner} {prefix} {fill} {message}`), so a row with two spaces beside the
/// bar means one of the fields brought its own. Blank rows are skipped: they
/// carry no bar by design.
fn assert_one_space_around_every_bar(contents: &str, context: &str) {
    for line in contents.lines() {
        let chars: Vec<char> = line.chars().collect();
        if chars.iter().all(|c| c.is_whitespace()) {
            continue;
        }
        let bar_start = chars
            .iter()
            .position(|c| *c == '█' || *c == '░')
            .unwrap_or_else(|| panic!("{context}: row has no bar: {line:?}"));
        let bar_end = chars[bar_start..]
            .iter()
            .position(|c| *c != '█' && *c != '░')
            .map_or(chars.len() - 1, |offset| bar_start + offset - 1);
        // A prefix field can settle to zero columns on a very narrow line;
        // the template's two separators then sit side by side around the
        // empty field. When a label is drawn at all, only one space may
        // stand between it and the bar.
        let has_label = chars[1..bar_start].iter().any(|c| !c.is_whitespace());
        assert!(
            bar_start >= 1 && chars[bar_start - 1] == ' ',
            "{context}: the bar must be preceded by a space: {line:?}"
        );
        assert!(
            !has_label || (bar_start >= 2 && chars[bar_start - 2] != ' '),
            "{context}: the label and the bar must be separated by exactly one space: {line:?}"
        );
        // A suffix field can settle to zero columns too, so a row may end at
        // its bar. Only when something follows the bar is there a separator
        // to check.
        if bar_end + 1 < chars.len() {
            assert!(
                chars[bar_end + 1] == ' ' && bar_end + 2 < chars.len() && chars[bar_end + 2] != ' ',
                "{context}: the bar and the right-hand text must be separated by exactly one \
                 space: {line:?}"
            );
        }
    }
}

/// One space separates every field on both label paths, at every width.
///
/// The bar is the anchor: the spinner and the prefix sit to its left, the
/// timing and status text to its right, and the template alone joins them. A
/// suffix that prepends its own separator (the double-space defect) widens the
/// gap after the bar on every row, and a prefix that trails one widens the gap
/// before it. The client path is included because `BarLabelTruncation`
/// implementations assemble their own strings: the renderer's template must
/// still be the only source of the separator around them.
#[test]
fn one_space_separates_every_field_around_the_bar() {
    struct FixedLabel;

    impl BarLabelTruncation for FixedLabel {
        fn truncate_prefix(&self, max_width: usize) -> String {
            "client".chars().take(max_width).collect()
        }

        fn truncate_suffix(&self, max_width: usize, suffix: &SuffixComponents) -> String {
            let mut fields = Vec::new();
            if !suffix.count.is_empty() || !suffix.total.is_empty() {
                fields.push(format!("{}/{}", suffix.count, suffix.total));
            }
            if !suffix.elapsed.is_empty() {
                fields.push(suffix.elapsed.clone());
            }
            if let Some(rate) = &suffix.rate {
                fields.push(rate.clone());
            }
            if !suffix.custom.is_empty() {
                fields.push(suffix.custom.clone());
            }
            fields.join(" ").chars().take(max_width).collect()
        }
    }

    for width in [12u16, 20, 40, 80] {
        let ts = Arc::new(TestTimeSource::new());
        let (terminal, term) = mk_with_capacity_and_ts(5, width, 4, &ts);
        let (screen, overall) = terminal.screen().with_overall("overall", 10).build();
        let builtin = screen.add_bar(10, "tool-a");
        let client = screen.add_bar(10, "tool-b");
        client.set_truncation(Arc::new(FixedLabel));
        builtin.set_animating(true);
        client.set_animating(true);
        overall.set_animating(true);
        ts.advance(Duration::from_secs(1));
        screen.tick();
        assert_one_space_around_every_bar(&term.contents(), &format!("width {width}"));
    }
}

/// A finalizing row keeps its dedicated `…` status marker and drops rate and
/// eta at every sampled width. The marker stays cyan; a finalizing child row
/// stays cyan (never green), while a finalizing overall row keeps the aggregate
/// magenta fill/tally. The plain-text frame cannot tell cyan from green, so the
/// colour assertions read the encoded frame through `contents_formatted`.
#[test]
fn finalizing_rows_keep_the_marker_and_drop_rate_and_eta_at_every_width() {
    assert_eq!(
        mediapm_utils::progress::visible_width("…"),
        1,
        "the marker occupies exactly one visible column"
    );
    for width in [20u16, 30, 40, 60, 80, 120] {
        let ts = Arc::new(TestTimeSource::new());
        let (terminal, term) = mk_with_capacity_and_ts(5, width, 4, &ts);
        let (screen, overall) = terminal.screen().with_overall("overall", 10).build();
        let child = screen.add_bar(10, "child");
        child.set_animating(true);
        overall.set_animating(true);
        child.set_position(4);
        overall.set_position(5);
        child.begin_finalizing();
        overall.begin_finalizing();
        ts.advance(Duration::from_secs(2));
        let was_enabled = console::colors_enabled();
        console::set_colors_enabled(true);
        screen.tick();
        let contents = term.contents();
        let formatted =
            String::from_utf8(term.contents_formatted()).expect("formatted grid is UTF-8");
        console::set_colors_enabled(was_enabled);
        let mut rows = 0;
        for line in formatted
            .lines()
            .filter(|line| !mediapm_utils::progress::strip_ansi(line).trim().is_empty())
        {
            rows += 1;
            assert_eq!(
                line.matches('…').count(),
                1,
                "finalizing marker missing or repeated at width {width}: {line:?}"
            );
            assert!(
                line.contains("\x1b[36m…"),
                "the finalizing marker is cyan at width {width}: {line:?}"
            );
            let is_overall = mediapm_utils::progress::strip_ansi(line).contains("5/10");
            if is_overall {
                assert!(
                    line.contains("\x1b[35m"),
                    "a finalizing overall row keeps magenta fill/tally at width {width}: {line:?}"
                );
                assert!(
                    !line.contains("\x1b[32m█"),
                    "a finalizing overall row must not have green fill at width {width}: {line:?}"
                );
            } else {
                assert!(
                    !line.contains("\x1b[32m"),
                    "a finalizing child row is never green at width {width}: {line:?}"
                );
            }
            assert!(
                !line.contains("/s") && !line.contains("/d"),
                "a finalizing row draws no rate at width {width}: {line:?}"
            );
            assert!(
                line.contains("4/10") || line.contains("5/10"),
                "count/total kept at width {width}: {line:?}"
            );
        }
        assert_eq!(rows, 2, "both the child and the overall row draw at width {width}");
        assert_one_space_around_every_bar(&contents, &format!("finalizing width {width}"));
    }
}

/// A finalizing bar whose position reached its total draws a full bar, and
/// the frame still carries the plain `…` marker rather than a success row.
#[test]
fn a_finalizing_bar_at_its_total_is_full() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let screen = terminal.screen().build();
    let child = screen.add_bar(10, "child");
    child.set_animating(true);
    child.set_position(10);
    child.begin_finalizing();
    ts.advance(Duration::from_secs(1));
    screen.tick();
    let contents = term.contents();
    let line = contents.lines().find(|line| !line.trim().is_empty()).expect("one row");
    assert!(!line.contains('░'), "the bar is full at its total: {line:?}");
    assert!(line.contains("████"), "the full run draws: {line:?}");
    assert!(line.contains('…'), "still finalizing, not success: {line:?}");
}

/// A finalizing row keeps animating: the spinner advances between ticks.
#[test]
fn a_finalizing_row_keeps_its_spinner_moving() {
    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let screen = terminal.screen().build();
    let child = screen.add_bar(10, "child");
    child.set_animating(true);
    child.set_position(3);
    child.begin_finalizing();
    let spinner = |contents: String| {
        contents
            .lines()
            .find(|line| !line.trim().is_empty())
            .and_then(|line| line.chars().next())
            .expect("a spinner glyph")
    };
    screen.tick();
    let first = spinner(term.contents());
    screen.tick();
    let second = spinner(term.contents());
    assert_ne!(first, second, "a finalizing row is in flight and its spinner must advance");
}

/// Warning children keep their actual fraction in yellow; failed children keep
/// their actual fraction in red.
#[test]
fn warning_and_failed_children_render_fractional_colored_fills() {
    use mediapm_utils::progress::strip_ansi;

    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(4, 80, 3, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 4).build();
    let warning = screen.add_bar(4, "warned");
    let failed = screen.add_bar(4, "failed");
    overall.set_animating(true);

    warning.set_position(1);
    warning.finish_warning();
    failed.set_position(2);
    failed.finish_error();
    overall.set_position(3);
    ts.advance(Duration::from_secs(1));

    let was_enabled = console::colors_enabled();
    console::set_colors_enabled(true);
    screen.tick();
    let out = String::from_utf8(term.contents_formatted()).expect("utf8");
    console::set_colors_enabled(was_enabled);

    let warning_line = out
        .lines()
        .find(|l| strip_ansi(l).contains("warned"))
        .expect("warning row");
    let failed_line = out
        .lines()
        .find(|l| strip_ansi(l).contains("failed"))
        .expect("failed row");

    // Warning: 1/4 is fractional, yellow, not full, and keeps [W].
    assert!(strip_ansi(warning_line).contains("[W]"), "warning marker must stay: {warning_line:?}");
    assert!(warning_line.contains("\x1b[33m█"), "warning fill must be yellow: {warning_line:?}");
    assert!(
        warning_line.contains('░'),
        "warning row must keep a fractional bar: {warning_line:?}"
    );

    // Failed: 2/4 is fractional, red, and keeps [F].
    assert!(strip_ansi(failed_line).contains("[F]"), "failure marker must stay: {failed_line:?}");
    assert!(failed_line.contains("\x1b[31m█"), "failed fill must be red: {failed_line:?}");
    assert!(failed_line.contains('░'), "failed row must keep a fractional bar: {failed_line:?}");
}

/// Overall bar stays magenta while active or finalizing.
#[test]
fn overall_bar_stays_magenta_while_active_or_finalizing() {
    use mediapm_utils::progress::strip_ansi;

    let ts = Arc::new(TestTimeSource::new());
    let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
    let (screen, overall) = terminal.screen().with_overall("overall", 4).build();
    overall.set_animating(true);
    overall.set_position(1);
    ts.advance(Duration::from_secs(1));

    let was_enabled = console::colors_enabled();
    console::set_colors_enabled(true);

    screen.tick();
    let active = String::from_utf8(term.contents_formatted()).expect("utf8");
    let active_line = active
        .lines()
        .find(|line| strip_ansi(line).contains("overall"))
        .expect("overall row");
    assert!(
        active_line.contains("\x1b[35m█"),
        "active overall fill must be magenta: {active_line:?}"
    );

    overall.begin_finalizing();
    screen.tick();
    let fin = String::from_utf8(term.contents_formatted()).expect("utf8");
    let fin_line =
        fin.lines().find(|line| strip_ansi(line).contains("overall")).expect("overall row");
    assert!(
        fin_line.contains("\x1b[35m█"),
        "finalizing overall fill must stay magenta: {fin_line:?}"
    );
    assert!(
        !fin_line.contains("\x1b[36m█"),
        "finalizing overall fill must not be cyan: {fin_line:?}"
    );

    console::set_colors_enabled(was_enabled);
}

/// Terminal overall rows recolor to the outcome (green/yellow/red).
#[test]
fn overall_bar_recolors_on_terminal_outcome() {
    use mediapm_utils::progress::strip_ansi;

    let was_enabled = console::colors_enabled();
    console::set_colors_enabled(true);

    // Success => green fill.
    {
        let ts = Arc::new(TestTimeSource::new());
        let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
        let (screen, overall) = terminal.screen().with_overall("overall", 2).build();
        overall.set_position(2);
        overall.finish_success();
        ts.advance(Duration::from_secs(1));
        screen.tick();
        let out = String::from_utf8(term.contents_formatted()).expect("utf8");
        let line =
            out.lines().find(|l| strip_ansi(l).contains("overall")).expect("overall row");
        assert!(line.contains("\x1b[32m█"), "success overall fill must be green: {line:?}");
        assert!(
            !line.contains("\x1b[35m█"),
            "success overall must not be magenta: {line:?}"
        );
    }

    // Warning => yellow fill.
    {
        let ts = Arc::new(TestTimeSource::new());
        let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
        let (screen, overall) = terminal.screen().with_overall("overall", 2).build();
        overall.set_position(2);
        overall.finish_warning();
        ts.advance(Duration::from_secs(1));
        screen.tick();
        let out = String::from_utf8(term.contents_formatted()).expect("utf8");
        let line =
            out.lines().find(|l| strip_ansi(l).contains("overall")).expect("overall row");
        assert!(line.contains("\x1b[33m█"), "warning overall fill must be yellow: {line:?}");
        assert!(
            !line.contains("\x1b[35m█"),
            "warning overall must not be magenta: {line:?}"
        );
    }

    // Failure => red fill.
    {
        let ts = Arc::new(TestTimeSource::new());
        let (terminal, term) = mk_with_capacity_and_ts(3, 80, 2, &ts);
        let (screen, overall) = terminal.screen().with_overall("overall", 2).build();
        overall.set_position(1);
        overall.finish_error();
        ts.advance(Duration::from_secs(1));
        screen.tick();
        let out = String::from_utf8(term.contents_formatted()).expect("utf8");
        let line =
            out.lines().find(|l| strip_ansi(l).contains("overall")).expect("overall row");
        assert!(line.contains("\x1b[31m█"), "failed overall fill must be red: {line:?}");
        assert!(!line.contains("\x1b[35m█"), "failed overall must not be magenta: {line:?}");
    }

    console::set_colors_enabled(was_enabled);
}

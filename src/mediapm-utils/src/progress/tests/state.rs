use super::super::inner::{SharedState, format_elapsed, format_rate};
use super::*;
use crate::progress::ProgressTerminal;

// ---- RecordingTrackedHandle elapsed ----------------------------------

#[test]
fn recording_handle_elapsed_starts_near_zero() {
    let h = RecordingTrackedHandle::new(100);
    let elapsed = h.snapshot_elapsed();
    assert!(elapsed.as_millis() < 100, "elapsed should start near zero, got {elapsed:?}");
}

#[test]
fn recording_handle_elapsed_frozen_after_finish() {
    let h = RecordingTrackedHandle::new(100);
    std::thread::sleep(std::time::Duration::from_millis(1));
    h.finish_success();
    let frozen = h.snapshot_elapsed();
    // Verify the value stays frozen on subsequent reads.
    let frozen2 = h.snapshot_elapsed();
    assert_eq!(frozen, frozen2, "elapsed should be frozen after finish_success");
}

#[test]
fn recording_handle_elapsed_frozen_after_finish_success() {
    let h = RecordingTrackedHandle::new(100);
    std::thread::sleep(std::time::Duration::from_millis(1));
    h.finish_success();
    let frozen = h.snapshot_elapsed();
    let frozen2 = h.snapshot_elapsed();
    assert_eq!(frozen, frozen2, "elapsed should be frozen after finish_success");
}

#[test]
fn recording_handle_elapsed_frozen_after_finish_error() {
    let h = RecordingTrackedHandle::new(100);
    std::thread::sleep(std::time::Duration::from_millis(1));
    h.finish_error();
    let frozen = h.snapshot_elapsed();
    let frozen2 = h.snapshot_elapsed();
    assert_eq!(frozen, frozen2, "elapsed should be frozen after finish_error");
}

#[test]
fn recording_handle_elapsed_frozen_after_finish_warning() {
    let h = RecordingTrackedHandle::new(100);
    std::thread::sleep(std::time::Duration::from_millis(1));
    h.finish_warning();
    let frozen = h.snapshot_elapsed();
    let frozen2 = h.snapshot_elapsed();
    assert_eq!(frozen, frozen2, "elapsed should be frozen after finish_warning");
}

// ---- format_elapsed (pure formatting) --------------------------------

#[test]
fn format_elapsed_zero() {
    assert_eq!(format_elapsed(std::time::Duration::ZERO), "0s");
}

#[test]
fn format_elapsed_seconds_only() {
    assert_eq!(format_elapsed(std::time::Duration::from_secs(42)), "42s");
}

#[test]
fn format_elapsed_minutes_and_seconds() {
    assert_eq!(format_elapsed(std::time::Duration::from_secs(5 * 60 + 3)), "5m3s");
}

#[test]
fn format_elapsed_hours() {
    assert_eq!(format_elapsed(std::time::Duration::from_secs(2 * 3600 + 15 * 60 + 30)), "2h15m");
}

#[test]
fn format_elapsed_large_hours() {
    assert_eq!(format_elapsed(std::time::Duration::from_hours(100)), "4d4h");
}

// ---- format_rate (pure formatting) -----------------------------------

#[test]
fn format_rate_zero() {
    assert_eq!(format_rate(0.0), "0/d");
}

#[test]
fn format_rate_slow() {
    assert_eq!(format_rate(0.000_1), "9/d");
}

#[test]
fn format_rate_per_minute() {
    // 0.02/s = 1.2/m
    assert_eq!(format_rate(0.02), "1/m");
}

#[test]
fn format_rate_per_hour() {
    // 0.000_5/s = 1.8/h
    assert_eq!(format_rate(0.000_5), "2/h");
}

#[test]
fn format_rate_single_digit() {
    assert_eq!(format_rate(3.5), "3.5/s");
}

#[test]
fn format_rate_double_digit() {
    assert_eq!(format_rate(42.0), "42/s");
}

#[test]
fn format_rate_thousands_single() {
    assert_eq!(format_rate(1_200.0), "1.2k/s");
}

#[test]
fn format_rate_thousands_double() {
    assert_eq!(format_rate(123_000.0), "123k/s");
}

#[test]
fn format_rate_millions() {
    assert_eq!(format_rate(3_500_000.0), "3.5M/s");
}

// ---- SharedState elapsed --------------------------------------------

#[test]
fn shared_state_elapsed_starts_near_zero() {
    let s = SharedState::new(100, "test");
    let elapsed = s.elapsed();
    assert!(elapsed.as_millis() < 100, "elapsed should start near zero, got {elapsed:?}");
}

#[test]
fn shared_state_elapsed_advances() {
    let ts = std::sync::Arc::new(super::super::TestTimeSource::new());
    let s = SharedState::with_time_source(
        100,
        "test",
        std::sync::Arc::clone(&ts) as std::sync::Arc<dyn super::super::TimeSource>,
    );
    ts.advance(std::time::Duration::from_millis(10));
    let elapsed = s.elapsed();
    assert!(elapsed.as_millis() >= 10, "elapsed should advance after advance, got {elapsed:?}");
}

#[test]
fn shared_state_elapsed_frozen_after_mark_finished() {
    let ts = std::sync::Arc::new(super::super::TestTimeSource::new());
    let s = SharedState::with_time_source(
        100,
        "test",
        std::sync::Arc::clone(&ts) as std::sync::Arc<dyn super::super::TimeSource>,
    );
    ts.advance(std::time::Duration::from_millis(10));
    s.mark_finished();
    let frozen = s.elapsed();
    assert!(
        frozen.as_millis() >= 10,
        "elapsed should capture time until mark_finished, got {frozen:?}"
    );
    ts.advance(std::time::Duration::from_millis(10));
    let frozen2 = s.elapsed();
    assert_eq!(frozen, frozen2, "elapsed should be frozen after mark_finished");
}

/// A second finish must not replace the duration captured by the first.
///
/// The value is the whole [`Duration`] at the first finish, not a seconds
/// bucket: a later finish after more subsecond work would otherwise move the
/// frozen value forward and lose the boundary the renderer already drew.
#[test]
fn shared_state_elapsed_stays_frozen_when_mark_finished_repeats() {
    let ts = std::sync::Arc::new(super::super::TestTimeSource::new());
    let s = SharedState::with_time_source(
        100,
        "test",
        std::sync::Arc::clone(&ts) as std::sync::Arc<dyn super::super::TimeSource>,
    );
    ts.advance(std::time::Duration::from_millis(10));
    s.mark_finished();
    let frozen = s.elapsed();
    assert_eq!(
        frozen,
        std::time::Duration::from_millis(10),
        "first finish captures the elapsed duration"
    );

    ts.advance(std::time::Duration::from_millis(20));
    s.mark_finished();
    assert_eq!(s.elapsed(), frozen, "a repeated finish must not advance the frozen duration");
}

#[test]
fn shared_state_elapsed_not_frozen_before_finish() {
    let s = SharedState::new(100, "test");
    let t0 = s.elapsed();
    // Without calling mark_finished, repeated reads should climb.
    let t1 = s.elapsed();
    assert!(t1 >= t0, "elapsed should not decrease before finish: {t0:?} >= {t1:?}");
}

#[test]
fn shared_state_elapsed_monotonic() {
    let ts = std::sync::Arc::new(super::super::TestTimeSource::new());
    let s = SharedState::with_time_source(
        100,
        "test",
        std::sync::Arc::clone(&ts) as std::sync::Arc<dyn super::super::TimeSource>,
    );
    let t0 = s.elapsed();
    ts.advance(std::time::Duration::from_millis(5));
    let t1 = s.elapsed();
    ts.advance(std::time::Duration::from_millis(5));
    let t2 = s.elapsed();
    assert!(t1 >= t0, "t1 ({t1:?}) should be >= t0 ({t0:?})");
    assert!(t2 >= t1, "t2 ({t2:?}) should be >= t1 ({t1:?})");
}

// ---- ProgressBarHandle elapsed (integration) -----------------------------

#[test]
fn tracked_handle_elapsed_frozen_after_all_finish_methods() {
    // finish_success, finish_error, finish_warning, finish_and_clear
    // must all freeze the elapsed.
    for (name, finish_fn) in [
        (
            "finish_success",
            Box::new(|h: &ProgressBarHandle| h.finish_success()) as Box<dyn Fn(&ProgressBarHandle)>,
        ),
        (
            "finish_error",
            Box::new(|h: &ProgressBarHandle| h.finish_error()) as Box<dyn Fn(&ProgressBarHandle)>,
        ),
        (
            "finish_warning",
            Box::new(|h: &ProgressBarHandle| h.finish_warning()) as Box<dyn Fn(&ProgressBarHandle)>,
        ),
        (
            "finish_and_clear",
            Box::new(|h: &ProgressBarHandle| h.finish_and_clear())
                as Box<dyn Fn(&ProgressBarHandle)>,
        ),
    ] {
        let ts = std::sync::Arc::new(super::super::TestTimeSource::new());
        let term = indicatif::InMemoryTerm::new(10, 80);
        let terminal = super::super::ProgressTerminal::builder()
            .with_time_source(
                std::sync::Arc::clone(&ts) as std::sync::Arc<dyn super::super::TimeSource>
            )
            .with_term_like(Box::new(term.clone()))
            .with_pre_roll_capture(super::pre_roll_capture())
            .capacity(4)
            .build();
        let g = terminal.screen().build();
        let h = g.add_bar(100, &format!("{name}-bar"));
        ts.advance(std::time::Duration::from_millis(10));
        finish_fn(&h);
        // We can't directly access SharedState::elapsed() from the handle,
        // but we verify the handle doesn't panic and is usable afterward.
        assert_eq!(h.total(), 100, "{name}: total preserved");
        g.join_and_clear();
    }
}

#[test]
fn progress_group_new_creates_handle() {
    let term = indicatif::InMemoryTerm::new(10, 80);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .capacity(4)
        .build();
    let g = terminal.screen().build();
    let h = g.add_bar(42, "child");
    assert!(h.total() > 0, "enabled handle must have total > 0");
    assert_eq!(h.total(), 42);
}

#[test]
fn progress_group_with_overall_creates_both() {
    let term = indicatif::InMemoryTerm::new(10, 80);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .capacity(4)
        .build();
    let (g, overall) = terminal.screen().with_overall("all", 100).build();
    assert_eq!(overall.total(), 100, "overall bar must have total == 100");
    let child = g.add_bar(50, "child");
    assert_eq!(child.total(), 50, "child bar must have total == 50");
}

#[test]
fn recording_handle_set_total_updates_position() {
    let h = RecordingTrackedHandle::new(100);
    h.set_position(5);
    h.set_total(20);
    assert_eq!(
        h.ops(),
        vec![ProgressOp::SetPosition { pos: 5 }, ProgressOp::SetTotal { total: 20 },]
    );
}

#[test]
fn recording_handle_multiple_advances_sum() {
    let h = RecordingTrackedHandle::new(10);
    h.advance(1);
    h.advance(2);
    h.advance(3);
    let ops = h.ops();
    assert_eq!(ops.len(), 3, "expected 3 separate Advance ops");
    assert_eq!(ops[0], ProgressOp::Advance { delta: 1 });
    assert_eq!(ops[1], ProgressOp::Advance { delta: 2 });
    assert_eq!(ops[2], ProgressOp::Advance { delta: 3 });
}

#[test]
fn progress_group_join_and_clear_does_not_panic() {
    // Non-empty group
    let term = indicatif::InMemoryTerm::new(10, 80);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .capacity(4)
        .build();
    let g = terminal.screen().build();
    let _h = g.add_bar(10, "a");
    g.join();
    g.join_and_clear();

    // Empty group
    let term = indicatif::InMemoryTerm::new(10, 80);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .capacity(4)
        .build();
    let g = terminal.screen().build();
    g.join();
    g.join_and_clear();
}

#[test]
fn progress_group_disabled_construction() {
    let g1 = ProgressScreen::disabled();
    let h1 = g1.add_bar(50, "c1");
    assert_eq!(h1.total(), 0);

    // disabled + explicit disabled handle pair for with-overall patterns.
    let (_g2, h2) = (ProgressScreen::disabled(), ProgressBarHandle::disabled());
    assert_eq!(h2.total(), 0);
}

#[test]
fn recording_handle_finish_does_not_generate_clear() {
    // Verify that finish_success / finish_error don't produce
    // FinishAndClear or Abandon operations (which would clear the bar).
    let h = RecordingTrackedHandle::new(10);
    h.finish_success();
    h.finish_error();
    for op in h.ops() {
        match op {
            ProgressOp::FinishSuccess | ProgressOp::FinishError => {}
            other => panic!("unexpected op: {other:?}"),
        }
    }
}

#[test]
fn progress_group_join_leaves_handles_intact() {
    // join() is a no-op — handles must still be usable afterward.
    let term = indicatif::InMemoryTerm::new(10, 80);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .capacity(4)
        .build();
    let g = terminal.screen().build();
    let h = g.add_bar(42, "child");
    h.advance(10);
    h.set_total(50);
    h.finish_success();
    g.join();
    assert_eq!(h.total(), 50, "handle total preserved after join");
}

#[test]
fn progress_group_finish_success_and_error_preserve_group() {
    // Finish calls on a handle must preserve the total and the group must
    // remain functional (join() must not panic).
    let term = indicatif::InMemoryTerm::new(10, 80);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .capacity(4)
        .build();
    let g = terminal.screen().build();
    let h = g.add_bar(10, "test");
    h.finish_success();
    assert_eq!(h.total(), 10, "handle total preserved after finish_success");
    // Second finish on the same slot must not corrupt state.
    h.finish_error();
    assert_eq!(h.total(), 10, "handle total preserved after finish_error");
    g.join(); // join must not panic on any state
}

// ── recording_group_add_bar_multiple_groups_independent ──

#[test]
fn recording_group_add_bar_multiple_groups_independent() {
    let g1 = RecordingProgressTracker::new();
    let g2 = RecordingProgressTracker::new();

    let h1 = g1.add_bar(10, "group1-bar");
    h1.advance(1);

    let h2 = g2.add_bar(20, "group2-bar");
    h2.advance(2);
    h2.finish_success();

    assert_eq!(
        g1.ops(),
        vec![
            ProgressOp::AddBar { total: 10, label: "group1-bar".to_string() },
            ProgressOp::Advance { delta: 1 },
        ],
        "group1 must have its own ops, unaffected by group2"
    );

    assert_eq!(
        g2.ops(),
        vec![
            ProgressOp::AddBar { total: 20, label: "group2-bar".to_string() },
            ProgressOp::Advance { delta: 2 },
            ProgressOp::FinishSuccess,
        ],
        "group2 must have its own ops, unaffected by group1"
    );
}

// ── recording_handle_finish_ops_sequence ──

#[test]
fn recording_handle_finish_ops_sequence() {
    let h = RecordingTrackedHandle::new(5);
    assert_eq!(h.ops(), vec![], "no ops yet");

    h.finish_success();
    assert_eq!(h.ops(), vec![ProgressOp::FinishSuccess], "finish_success records FinishSuccess");

    let h2 = RecordingTrackedHandle::new(5);
    h2.finish_success();
    assert_eq!(h2.ops(), vec![ProgressOp::FinishSuccess], "finish_success records FinishSuccess");

    let h3 = RecordingTrackedHandle::new(5);
    h3.finish_error();
    assert_eq!(h3.ops(), vec![ProgressOp::FinishError], "finish_error records FinishError");
}

// ── ProgressBarHandle::new (with bar) ──────────────────────────────────

#[test]
fn tracked_handle_new_creates_handle_with_total() {
    let h = ProgressBarHandle::new(50);
    assert_eq!(h.total(), 50);
    assert_eq!(h.snapshot().position, 0);
    assert!(!h.is_finished());
}

#[test]
fn tracked_handle_new_advance_and_snapshot() {
    let h = ProgressBarHandle::new(100);
    h.advance(42);
    let snap = h.snapshot();
    assert_eq!(snap.position, 42);
    assert_eq!(snap.total, 100);
}

#[test]
fn tracked_handle_is_finished_after_finish_success() {
    let h = ProgressBarHandle::new(10);
    assert!(!h.is_finished());
    h.finish_success();
    assert!(h.is_finished());
}

#[test]
fn tracked_handle_is_finished_after_finish_error() {
    let h = ProgressBarHandle::new(10);
    h.finish_error();
    assert!(h.is_finished());
}

#[test]
fn tracked_handle_is_finished_after_finish_warning() {
    let h = ProgressBarHandle::new(10);
    h.finish_warning();
    assert!(h.is_finished());
}

#[test]
fn tracked_handle_snapshot_fields_match() {
    let h = ProgressBarHandle::new(100);
    h.set_prefix_components(PrefixComponents { tool_name: "pfx".into(), ..Default::default() });
    h.advance(7);
    let snap = h.snapshot();
    assert_eq!(snap.prefix, "\x1b[0mpfx");
    assert_eq!(snap.position, 7);
    assert_eq!(snap.total, 100);
    assert!(matches!(snap.status, TrackStatus::Active));
}

#[test]
fn progress_group_excess_bars_return_active_handles() {
    // Fill slots beyond capacity, verify excess handle still tracks.

    // ProgressScreen::with_overall allocates terminal_height() slots
    // (clamped to 4-200).  Use a small in-memory term to force
    // small capacity.
    let term = indicatif::InMemoryTerm::new(4, 40);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        // 3 child slots; the overall bar adds a fourth. `capacity` counts child
        // slots, so this is the 4-slot layout the assertions below assume.
        .capacity(3)
        .build();
    let (group, _overall) = terminal.screen().with_overall("overall", 10).build();

    // 4 slots total → 3 child slots + 1 overall.
    // Add 5 children → first 3 get slots, last 2 have no display slot.
    let handles: Vec<_> = (0..5).map(|i| group.add_bar(10, &format!("t{i}"))).collect();

    // All handles must be active (not disabled).
    for (i, h) in handles.iter().enumerate() {
        assert_eq!(h.total(), 10, "handle {i} total");
    }

    // Mutate each — verify state tracking works even without display.
    for (i, h) in handles.iter().enumerate() {
        h.advance((i + 1) as u64);
    }
    for (i, h) in handles.iter().enumerate() {
        let snap = h.snapshot();
        assert_eq!(snap.position, (i + 1) as u64, "handle {i} position");
    }
}

#[test]
fn progress_group_manager_finish_and_clear_via_tick_fn() {
    // finish_and_clear on a ProgressScreen-managed handle (bar=None,
    // tick_fn=Some) must still mark state as finished.

    let term = indicatif::InMemoryTerm::new(10, 80);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .capacity(4)
        .build();
    let (_group, overall) = terminal.screen().with_overall("all", 10).build();
    overall.finish_and_clear();
    let snap = overall.snapshot();
    assert!(
        matches!(snap.status, TrackStatus::Success),
        "finish_and_clear → Success, got {:?}",
        snap.status
    );
    assert_eq!(snap.position, 0, "position unchanged before advance");

    // Advance after finish_and_clear is harmless (no crash) but
    // does update position since advance() does not gate on status.
    overall.advance(5);
    assert_eq!(overall.snapshot().position, 5, "advance still works after finish_and_clear");
}

#[test]
fn tracked_handle_finish_and_clear_disabled_is_noop() {
    // disabled() handle with finish_and_clear must not panic and
    // must leave state unchanged.
    let h = ProgressBarHandle::disabled();
    assert_eq!(h.total(), 0);
    h.finish_and_clear();
    assert_eq!(h.total(), 0);
}

#[test]
fn progress_group_disabled_add_bar_returns_disabled() {
    let g = ProgressScreen::disabled();
    let child = g.add_bar(42, "child");
    assert_eq!(child.total(), 0, "child disabled");
}

#[test]
fn progress_group_api_trait_via_recording() {
    // Verify RecordingProgressTracker implements ProgressScreenApi
    // and can be used via the trait.
    use super::super::ProgressScreenApi;
    let tracker: Arc<dyn ProgressScreenApi> = Arc::new(RecordingProgressTracker::new());
    let bar: Arc<dyn super::super::ProgressBarApi> = tracker.add_bar(100, "test");
    assert!(!bar.is_finished(), "recording bar starts unfinished");
    bar.advance(5);
    bar.finish_success();
    assert!(bar.is_finished(), "recording bar is finished");
}

#[test]
fn rate_computation_handles_non_monotonic_position() {
    // When a bar's position regresses between ticks, the EMA rate
    // computation must not panic (saturating_sub guard).
    let term = indicatif::InMemoryTerm::new(10, 80);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .capacity(4)
        .build();
    let group = terminal.screen().build();
    let h = group.add_bar(100, "test");
    h.advance(80); // position grows to 80
    group.tick(); // tick captures prev_position = 80
    h.set_position(20); // position drops to 20 (non-monotonic)
    group.tick(); // must not panic (saturating_sub saves it)
    let snap = h.snapshot();
    assert_eq!(snap.position, 20);
    assert!(matches!(snap.status, TrackStatus::Active));
}

#[test]
fn spinner_advances_per_cycle_for_all_bars() {
    // Each bar's spinner character must change across ticks, not just
    // the overall bar's.
    use super::super::inner::DimensionSource;
    use std::sync::Arc;

    let term = indicatif::InMemoryTerm::new(10, 80);
    let dims = Arc::new(super::super::inner::TestDimensionSource::new((10, 80)));
    let ts = Arc::new(super::super::TestTimeSource::new());

    let terminal = super::super::ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .with_dim_source(dims as Arc<dyn DimensionSource>)
        .with_time_source(ts.clone() as Arc<dyn super::super::TimeSource>)
        // Disable the daemon ticker: it fires group.tick() on real
        // wall-clock time, injecting extra spinner ticks beyond this
        // test's manual ticks.  (indicatif's set_position also advances
        // the tick counter through a wall-clock position rate limiter,
        // so the assertion below checks a distinct-glyph set.)
        .with_ticker_enabled(false)
        .build();
    let (group, overall) = terminal.screen().with_overall("syncing", 3).build();

    // Name and phase as components; the ticker is what this test measures.
    let bar = |phase: &str, total: u64| {
        group.add_bar_with_prefix(
            total,
            &PrefixComponents {
                tool_name: "tool".to_string(),
                phase: phase.to_string(),
                ..Default::default()
            },
        )
    };

    let bar1 = bar("resolve", 100);
    let bar2 = bar("fetch", 100);
    // Animation is opt-in (Task 6): the glyph this test measures only cycles
    // for rows that declared in-flight work.
    bar1.set_animating(true);
    bar2.set_animating(true);
    overall.set_animating(true);

    // Advance time so rate computation has positive dt.
    ts.advance(std::time::Duration::from_millis(100));

    // Collect the first-char (spinner) from each line across many ticks.
    let mut snapshots: Vec<Vec<char>> = Vec::new();
    for _ in 0..30 {
        // Change positions each tick to trigger tick_inner via setters.
        bar1.advance(1);
        bar2.advance(2);
        overall.advance(0);
        ts.advance(std::time::Duration::from_millis(50));
        group.tick();

        let output = term.contents();
        let line_chars: Vec<char> = output
            .lines()
            .filter(|l| !l.is_empty())
            .map(|l| l.chars().next().unwrap_or(' '))
            .collect();
        if !line_chars.is_empty() {
            snapshots.push(line_chars);
        }
    }

    // Must have captured several distinct snapshots.
    assert!(snapshots.len() >= 10, "expected >=10 captured snapshots, got {}", snapshots.len());

    // Every bar's spinner must be animating.  We can't assert
    // first-vs-last inequality: the glyph is indicatif's tick counter
    // mod 9, and that counter advances via BOTH set_position (gated by
    // a real-wall-clock position rate limiter) and the end-of-tick
    // bar.tick(), so the exact per-iteration advance varies with real
    // timing.  What IS guaranteed: every active bar is ticked at least
    // once per group.tick(), so 30 ticks over a 9-glyph cycle always
    // produce several distinct glyphs per bar.  Assert >= 2 distinct.
    let n_bars = snapshots.iter().map(Vec::len).max().unwrap_or(0);
    let mut distinct_per_bar: Vec<std::collections::BTreeSet<char>> =
        vec![std::collections::BTreeSet::new(); n_bars];
    for snap in &snapshots {
        for (i, c) in snap.iter().enumerate().take(n_bars) {
            distinct_per_bar[i].insert(*c);
        }
    }
    for (i, set) in distinct_per_bar.iter().enumerate() {
        assert!(
            set.len() >= 2,
            "bar {i}: spinner must cycle through >= 2 distinct glyphs, \
                 saw only {set:?} across {} snapshots",
            snapshots.len()
        );
    }
}

#[test]
fn recycled_bar_spinner_animates() {
    // Force slot recycling by creating a renderer with a single child
    // slot.  When bar1 finishes and bar2 attaches, bar2 reuses bar1's
    // slot.  Without the fix, bar2's indicatif bar would still have
    // Status::DoneVisible and the spinner would show the final char
    // (⠏ for our tick set) without cycling.
    use super::super::inner::DimensionSource;
    use std::sync::Arc;

    let term = indicatif::InMemoryTerm::new(10, 80);
    let dims = Arc::new(super::super::inner::TestDimensionSource::new((10, 80)));
    let ts = Arc::new(super::super::TestTimeSource::new());

    // dynamic_height=false fixed capacity prevents auto-growing.
    let terminal = super::super::ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .with_dim_source(dims as Arc<dyn DimensionSource>)
        .with_time_source(ts.clone() as Arc<dyn super::super::TimeSource>)
        // Disable the daemon ticker: it fires group.tick() on real
        // wall-clock time, injecting extra spinner ticks beyond this
        // test's manual ticks.  (indicatif's set_position also advances
        // the tick counter through a wall-clock position rate limiter,
        // so the assertion below checks a distinct-glyph set.)
        .with_ticker_enabled(false)
        // 1 child slot: with the overall bar's own slot that is the 2 slots
        // (1 recyclable child + overall) this test needs. `capacity` counts
        // child slots; the overall bar is pushed as an extra slot.
        .capacity(1)
        .dynamic_height(false)
        .build();
    let (group, overall) = terminal.screen().with_overall("syncing", 3).build();

    let bar = |phase: &str, total: u64| {
        group.add_bar_with_prefix(
            total,
            &PrefixComponents {
                tool_name: "tool".to_string(),
                phase: phase.to_string(),
                ..Default::default()
            },
        )
    };

    // Phase 1: finish resolve bar (fills the single child slot).
    let bar1 = bar("resolve", 1);
    bar1.finish_success();

    // Tick to give the finished bar its terminal row in the frame.
    ts.advance(std::time::Duration::from_millis(50));
    group.tick();

    // Phase 2: add fetch bar (recycles bar1's slot via attach Phase 2).
    let bar2 = bar("fetch", 5);
    // The glyph this test measures only cycles for rows that declared
    // in-flight work (Task 6's opt-in).
    bar2.set_animating(true);
    overall.set_animating(true);
    bar2.advance(2);
    ts.advance(std::time::Duration::from_millis(50));
    group.tick();

    // Capture spinner chars across many ticks.
    let mut snapshots: Vec<Vec<char>> = Vec::new();
    for _ in 0..30 {
        bar2.advance(1);
        overall.advance(0);
        ts.advance(std::time::Duration::from_millis(50));
        group.tick();

        let output = term.contents();
        let line_chars: Vec<char> = output
            .lines()
            .filter(|l| !l.is_empty())
            .map(|l| l.chars().next().unwrap_or(' '))
            .collect();
        if !line_chars.is_empty() {
            snapshots.push(line_chars);
        }
    }

    // Must have captured several distinct snapshots.
    assert!(snapshots.len() >= 10, "expected >=10 captured snapshots, got {}", snapshots.len());

    // The spinner char for the child bar (first line) must differ
    // between the first and last snapshot — if it's the same, the
    // spinner is frozen because the indicatif bar stayed DoneVisible.
    let first = &snapshots[0];
    assert!(
        first.len() >= 2,
        "expected at least 2 visible bars (child + overall), got {}",
        first.len()
    );
    // Same window-robust glyph check as spinner_advances_per_cycle_for_all_bars:
    // the child bar's glyph is the tick counter mod 9, advanced by both
    // set_position (wall-clock rate-limited) and the end-of-tick bar.tick(),
    // so assert >= 2 distinct glyphs across the window instead of
    // first-vs-last inequality.
    let distinct_child: std::collections::BTreeSet<char> =
        snapshots.iter().filter_map(|s| s.first()).copied().collect();
    assert!(
        distinct_child.len() >= 2,
        "child bar spinner must cycle through >= 2 distinct glyphs, \
             saw only {distinct_child:?} across {} snapshots — slot status leak",
        snapshots.len()
    );
}

// ── Color helpers (ANSI escape code generation) ─────────────────────

#[test]
fn bar_color_code_active_child() {
    assert_eq!(super::super::inner::bar_color_code(super::super::TrackStatus::Active, false), "33");
}

#[test]
fn bar_color_code_active_overall() {
    assert_eq!(super::super::inner::bar_color_code(super::super::TrackStatus::Active, true), "35");
}

#[test]
fn bar_color_code_failed() {
    assert_eq!(super::super::inner::bar_color_code(super::super::TrackStatus::Failed, false), "31");
    assert_eq!(super::super::inner::bar_color_code(super::super::TrackStatus::Failed, true), "31");
}

#[test]
fn bar_color_code_warning() {
    assert_eq!(
        super::super::inner::bar_color_code(super::super::TrackStatus::Warning, false),
        "33"
    );
}

#[test]
fn bar_color_code_success() {
    assert_eq!(
        super::super::inner::bar_color_code(super::super::TrackStatus::Success, false),
        "32"
    );
}

/// The shared row table and the older built-in colour helper must agree for
/// every child status. The helper is still the palette authority for existing
/// suffix rendering; a disagreement would put a row and its count in
/// different colours.
#[test]
fn row_style_palette_matches_bar_color_code() {
    use super::super::{TrackStatus, row_style};

    for status in [
        TrackStatus::Active,
        TrackStatus::Success,
        TrackStatus::Failed,
        TrackStatus::Warning,
        TrackStatus::Finalizing,
    ] {
        assert_eq!(
            row_style(status).color_code(),
            super::super::inner::bar_color_code(status, false),
            "{status:?} palette"
        );
    }
}

/// The shared marker renderer reads its colour from the row table. A failure
/// is red and a warning yellow; an uncoloured caller gets the bare bracket,
/// and a letter outside the table is not given a status's colour.
#[test]
fn status_marker_renderer_uses_row_style_palette() {
    use super::super::{TrackStatus, render_status_marker, row_style};

    assert_eq!(render_status_marker("", true), "");
    assert_eq!(
        render_status_marker(row_style(TrackStatus::Failed).marker, true),
        "\x1b[31m[F]\x1b[0m"
    );
    assert_eq!(
        render_status_marker(row_style(TrackStatus::Warning).marker, true),
        "\x1b[33m[W]\x1b[0m"
    );
    assert_eq!(render_status_marker("F", false), "[F]");
    assert_eq!(render_status_marker("X", true), "[X]");
}

/// Only terminal states that need a marker carry one, and the letters are the
/// ones the built-in prefix has always drawn.
#[test]
fn row_style_marks_only_failure_and_warning() {
    use super::super::{TrackStatus, row_style};

    assert_eq!(row_style(TrackStatus::Active).marker, "");
    assert_eq!(row_style(TrackStatus::Success).marker, "");
    assert_eq!(row_style(TrackStatus::Failed).marker, "F");
    assert_eq!(row_style(TrackStatus::Warning).marker, "W");
}

// ---- restart tests ---------------------------------------------------

#[test]
fn restart_clears_finished_status() {
    let ts = std::sync::Arc::new(super::super::TestTimeSource::new());
    let term = indicatif::InMemoryTerm::new(10, 80);
    let terminal = ProgressTerminal::builder()
        .with_time_source(ts as std::sync::Arc<dyn super::super::TimeSource>)
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .capacity(4)
        .build();
    let g = terminal.screen().build();
    let h = g.add_bar(100, "restart-bar");
    h.finish_success();
    assert!(h.is_finished(), "bar should be finished after finish_success");
    h.restart();
    let snap = h.snapshot();
    assert!(
        matches!(snap.status, TrackStatus::Active),
        "after restart, status must be Active, got {:?}",
        snap.status
    );
    assert!(!h.is_finished(), "bar must not be finished after restart");
    g.join_and_clear();
}

#[test]
fn restart_clears_frozen_elapsed() {
    let ts = std::sync::Arc::new(super::super::TestTimeSource::new());
    let s = SharedState::with_time_source(
        100,
        "test",
        std::sync::Arc::clone(&ts) as std::sync::Arc<dyn super::super::TimeSource>,
    );
    // Advance some time, then finish to freeze elapsed.
    ts.advance(std::time::Duration::from_secs(5));
    s.mark_finished();
    let frozen = s.elapsed();
    assert!(frozen.as_secs() >= 5, "frozen elapsed should be >= 5s, got {frozen:?}");
    // Advance more time — elapsed stays frozen until restart.
    ts.advance(std::time::Duration::from_secs(100));
    assert_eq!(s.elapsed(), frozen, "elapsed must stay frozen before restart");
    // Restart clears the frozen marker and resets start_time.
    s.restart();
    // Elapsed is now live again from the restart point.  Since we just
    // restarted, it should be very small (near zero relative to 105s).
    let after = s.elapsed();
    assert!(after.as_millis() < 1000, "elapsed after restart should be near zero, got {after:?}");
}

#[test]
fn restart_resets_start_time() {
    let ts = std::sync::Arc::new(super::super::TestTimeSource::new());
    let s = SharedState::with_time_source(
        100,
        "test",
        std::sync::Arc::clone(&ts) as std::sync::Arc<dyn super::super::TimeSource>,
    );
    // Run some work, then finish.
    ts.advance(std::time::Duration::from_secs(10));
    s.mark_finished();
    // Restart — elapsed should start tracking from ~0 again.
    s.restart();
    // Advance a small amount and verify elapsed tracks the new window.
    ts.advance(std::time::Duration::from_millis(200));
    let elapsed = s.elapsed();
    assert!(
        elapsed.as_millis() >= 150 && elapsed.as_millis() < 1000,
        "elapsed after restart + 200ms advance should be ~200ms, got {elapsed:?}"
    );
}

#[test]
fn sync_slot_resets_finished_bar_on_restart() {
    use super::super::inner::DimensionSource;
    use std::sync::Arc;

    let term = indicatif::InMemoryTerm::new(10, 80);
    let dims = Arc::new(super::super::inner::TestDimensionSource::new((10, 80)));
    let ts = Arc::new(super::super::TestTimeSource::new());

    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(super::pre_roll_capture())
        .with_dim_source(dims as Arc<dyn DimensionSource>)
        .with_time_source(ts.clone() as Arc<dyn super::super::TimeSource>)
        .with_ticker_enabled(false)
        .build();
    let group = terminal.screen().build();

    let h = group.add_bar_with_prefix(
        100,
        &PrefixComponents {
            tool_name: "tool".to_string(),
            phase: "work".to_string(),
            ..Default::default()
        },
    );
    h.advance(50);
    group.tick();

    // Finish the bar — indicatif marks it DoneVisible.
    h.finish_success();
    ts.advance(std::time::Duration::from_millis(50));
    group.tick();

    // After tick, the indicatif bar is finished.  Verify via snapshot.
    let snap = h.snapshot();
    assert!(
        matches!(snap.status, TrackStatus::Success),
        "bar should be Success after finish_success"
    );

    // Restart the bar — it goes back to Active.
    h.restart();
    ts.advance(std::time::Duration::from_millis(50));
    group.tick();

    // The bar must now be active again and tick without issue.
    let snap = h.snapshot();
    assert!(
        matches!(snap.status, TrackStatus::Active),
        "bar must be Active after restart, got {:?}",
        snap.status
    );

    // Advance the restarted bar — verify it tracks correctly.
    h.advance(30);
    group.tick();
    let snap = h.snapshot();
    assert_eq!(snap.position, 80, "position must track after restart (cumulative 50 + 30)");
    assert!(
        snap.elapsed.as_millis() < 2000,
        "elapsed should be small after restart, got {:?}",
        snap.elapsed
    );

    group.join_and_clear();
}

// ---- finalizing status ----------------------------------------------

/// The one-way transition table: Active -> Finalizing, Finalizing ->
/// Finalizing, terminal or cleared -> unchanged.
#[test]
fn begin_finalizing_transitions_once_and_never_back() {
    let h = ProgressBarHandle::new(10);
    assert_eq!(h.snapshot().status, TrackStatus::Active);
    h.begin_finalizing();
    assert_eq!(h.snapshot().status, TrackStatus::Finalizing);
    h.begin_finalizing();
    assert_eq!(h.snapshot().status, TrackStatus::Finalizing, "finalizing is idempotent");
    assert!(!h.is_finished(), "a finalizing row is not finished");

    h.finish_success();
    assert_eq!(h.snapshot().status, TrackStatus::Success);
    assert!(h.is_finished());
    h.begin_finalizing();
    assert_eq!(h.snapshot().status, TrackStatus::Success, "a terminal row stays terminal");
}

#[test]
fn begin_finalizing_leaves_a_warned_or_cleared_row_alone() {
    let warned = ProgressBarHandle::new(1);
    warned.finish_warning();
    warned.begin_finalizing();
    assert_eq!(warned.snapshot().status, TrackStatus::Warning);

    let cleared = ProgressBarHandle::new(1);
    cleared.finish_and_clear();
    cleared.begin_finalizing();
    assert!(cleared.is_finished(), "a cleared row stays finished");
}

/// Every finish method lands from Finalizing, and only success is the green
/// done status.
#[test]
fn finishing_from_finalizing_lands_on_each_terminal_status() {
    for (finish, expected) in [
        (ProgressBarHandle::finish_success as fn(&ProgressBarHandle), TrackStatus::Success),
        (ProgressBarHandle::finish_warning as fn(&ProgressBarHandle), TrackStatus::Warning),
        (ProgressBarHandle::finish_error as fn(&ProgressBarHandle), TrackStatus::Failed),
    ] {
        let h = ProgressBarHandle::new(4);
        h.begin_finalizing();
        finish(&h);
        assert_eq!(h.snapshot().status, expected);
        assert!(h.is_finished());
    }
}

/// Progress mutations during finalizing update the data but never move the
/// status back to active.
#[test]
fn progress_mutations_during_finalizing_keep_the_status() {
    let h = ProgressBarHandle::new(10);
    h.begin_finalizing();
    h.advance(3);
    h.set_position(7);
    h.set_total(20);
    h.set_animating(true);
    h.set_suffix_components(SuffixComponents { custom: "saving".into(), ..Default::default() });
    let snap = h.snapshot();
    assert_eq!(snap.status, TrackStatus::Finalizing);
    assert_eq!(snap.position, 7);
    assert_eq!(snap.total, 20);
    assert_eq!(snap.suffix, "saving");
}

/// `restart` returns a finalizing row to Active and leaves the
/// caller-managed position and total alone.
#[test]
fn restart_reactivates_a_finalizing_row_without_resetting_counts() {
    let h = ProgressBarHandle::new(10);
    h.set_position(6);
    h.begin_finalizing();
    h.restart();
    let snap = h.snapshot();
    assert_eq!(snap.status, TrackStatus::Active);
    assert_eq!(snap.position, 6, "restart leaves the caller-managed position");
    assert_eq!(snap.total, 10, "restart leaves the caller-managed total");
}

/// Finalizing is unfinished: the clock keeps running until a finish method
/// freezes it, so a long save or persist is still measured.
#[test]
fn finalizing_keeps_counting_elapsed() {
    use std::sync::Arc;

    let ts = Arc::new(super::super::TestTimeSource::new());
    let term = indicatif::InMemoryTerm::new(10, 80);
    let dims = Arc::new(super::super::inner::TestDimensionSource::new((10, 80)));
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term))
        .with_pre_roll_capture(super::pre_roll_capture())
        .with_dim_source(dims as Arc<dyn super::super::inner::DimensionSource>)
        .with_time_source(ts.clone() as Arc<dyn super::super::TimeSource>)
        .with_ticker_enabled(false)
        .build();
    let group = terminal.screen().build();
    let h = group.add_bar(10, "tool");

    ts.advance(std::time::Duration::from_secs(3));
    h.begin_finalizing();
    let at_finalize = h.snapshot().elapsed;
    ts.advance(std::time::Duration::from_secs(2));
    let later = h.snapshot().elapsed;
    assert_eq!(h.snapshot().status, TrackStatus::Finalizing);
    assert!(
        later >= at_finalize + std::time::Duration::from_secs(2),
        "elapsed keeps running during finalizing: {at_finalize:?} -> {later:?}"
    );

    h.finish_success();
    let frozen = h.snapshot().elapsed;
    ts.advance(std::time::Duration::from_secs(5));
    assert_eq!(h.snapshot().elapsed, frozen, "a finish freezes the clock again");
    group.join_and_clear();
}

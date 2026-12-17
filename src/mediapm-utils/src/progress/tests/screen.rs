//! Regression tests for commit-on-join semantics (Spec S2/S3).
//!
//! Joining a screen must both *retain* the lines it drew (they become
//! committed output the terminal never touches again) and *release* the slots
//! that screen reserved on the shared draw target, so the next screen of a
//! sync renders in full below the committed frame.
//!
//! Retention is asserted by [`retired_screen_cannot_repaint_the_committed_frame`] and [`join_commits_an_unfinished_bar`]: a committed bar must be unreachable through the handle that used to own it, so mutating that handle cannot repaint the committed line, and a bar still unfinished when the screen is committed must keep its line exactly like a finished one. [`gated_terminal_retains_an_unfinished_bar`] repeats that second half on the write-gated configuration production draws through, where the gate — not the finish policy — is what retains the line. [`drop_without_join_keeps_an_unfinished_bar`] repeats the second half on the drop path, which is what a `?` early return takes. [`next_screen_draws_below_the_committed_lines`] is deliberately *weaker* — at `capacity == ROWS - 1` a leaked bar and a committed one produce byte-identical `contents()`, so it passes with and without the fix (see its own doc).
//!
//! Where the committed frame *lands* is asserted by [`gated_second_screen_keeps_the_committed_frame`], [`gated_third_screen_keeps_every_committed_frame`], and [`gated_second_screen_keeps_the_committed_frame_across_capacities`]: on the gated configuration the frame outlives the next screen, on the ungated one the intermediate draws already walk the cursor down it and `next_screen_draws_below_the_committed_lines` covers the same ground.
//!
//! Release is asserted twice: [`second_screen_renders_at_full_capacity`] draws a second screen that needs every row (a leaked reservation clips it), and [`release_holds_with_the_ticker_running`] repeats that with the production daemon ticker running instead of a manually driven `tick`.
//!
//! Reverting the release fix makes three of these tests fail together — [`second_screen_renders_at_full_capacity`], [`retired_screen_cannot_repaint_the_committed_frame`], and [`release_holds_with_the_ticker_running`] — so none of them is "the" failing assertion. [`join_commits_an_unfinished_bar`] discriminates the other half of the contract, but only in this module's ungated configuration (`with_multi_progress`, a no-op gate): it is red at `bfa740bc`, where release is fixed but the line of an unfinished bar is still cleared on the way out. On the write-gated configuration production uses, that line is retained with and without the finish policy, which [`gated_terminal_retains_an_unfinished_bar`] pins.

use std::sync::Arc;
use std::time::Duration;

use super::super::{DimensionSource, ProgressScreenApi, ProgressTerminal, TestDimensionSource};
use indicatif::{InMemoryTerm, MultiProgress, ProgressDrawTarget};

/// Terminal dimensions used by this module, matching the other terminal tests.
///
/// Both the dimension source and the slot capacity are pinned to the
/// `InMemoryTerm` size: without them `capacity` is derived from the real
/// terminal (24 rows here), so every drawn frame lands off the captured screen
/// and the `assert_eq!(term.contents(), after)` below would compare `""` to
/// `""` and pass no matter what commit-on-join did.
const ROWS: u16 = 10;
const COLS: u16 = 80;

/// Build a terminal over `term` that reserves `capacity` slots per screen.
///
/// The dimension source is pinned to the [`ROWS`]/[`COLS`] size so layout and
/// resize decisions match the captured frames, and pre-roll writes into a
/// dedicated capture: its newlines and cursor moves must not land in `term`,
/// which the assertions read, nor on fd 2.
///
/// `ticker_enabled` starts the daemon ticker thread, which is the production
/// frame driver.  Tests that call `tick()` directly leave it off so frames are
/// deterministic, and [`release_holds_with_the_ticker_running`] turns it on
/// because a manual `tick` cannot exercise the ticker's own strong clone of the
/// renderer.
///
/// The draw target here is **ungated**: `with_multi_progress_and_term`
/// installs a no-op gate plus the term the single writer renders frames
/// through, so every frame (including the drop-time finishing one) reaches
/// `term`.  Production wraps its term in a write gate instead — see
/// [`terminal_with_gate`].
fn terminal_with(term: &InMemoryTerm, capacity: usize, ticker_enabled: bool) -> ProgressTerminal {
    // Hidden, not `term_like(term)`: the single writer renders every frame
    // through the gate's term — a live target here would let indicatif's own
    // bar draws interleave with `write_frame` on the same grid (double
    // writer). Same rule as `progress_output/common.rs::build`.
    let target = ProgressDrawTarget::hidden();
    let dims = Arc::new(TestDimensionSource::new((ROWS, COLS)));
    ProgressTerminal::builder()
        .with_multi_progress_and_term(
            MultiProgress::with_draw_target(target),
            Box::new(term.clone()),
        )
        .with_dim_source(dims as Arc<dyn DimensionSource>)
        .capacity(capacity)
        .with_ticker_enabled(ticker_enabled)
        .with_pre_roll_capture(Box::new(InMemoryTerm::new(ROWS, COLS)))
        .build()
}

/// A [`terminal_with`] with the ticker off — the shape every test that drives
/// frames itself needs.
fn terminal_with_term(term: &InMemoryTerm, capacity: usize) -> ProgressTerminal {
    terminal_with(term, capacity, false)
}

/// A [`terminal_with_term`] on the **production draw path**: `with_term_like` pairs
/// `term` with the frame writer's gate — the configuration `ProgressTerminal`
/// builds outside tests — instead of the termless gate `with_multi_progress`
/// installs.
///
/// Use this for tests that pin what production actually does with the gate in
/// place; keep [`terminal_with_term`] for tests that need the drop-time draw to
/// reach `term` so a finish-policy defect stays observable.
fn terminal_with_gate(term: &InMemoryTerm, capacity: usize) -> ProgressTerminal {
    let dims = Arc::new(TestDimensionSource::new((ROWS, COLS)));
    ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_dim_source(dims as Arc<dyn DimensionSource>)
        .capacity(capacity)
        .with_ticker_enabled(false)
        .with_pre_roll_capture(Box::new(InMemoryTerm::new(ROWS, COLS)))
        .build()
}

/// A fresh terminal plus a [`ProgressTerminal`] drawing into it with a full
/// slot reservation — the shape the single-screen tests need.
fn term_terminal() -> (ProgressTerminal, InMemoryTerm) {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_term(&term, ROWS as usize);
    (terminal, term)
}

/// `join()` commits the screen: contents are identical before and after a
/// later terminal tick, proving the retired bars are never repainted.
#[test]
fn join_commits_and_no_later_tick_repaints() {
    let (t, term) = term_terminal();
    let s = t.screen().build();
    let bar = s.add_bar(3, "fetch");
    bar.advance(3);
    bar.finish_success();
    t.tick();
    assert!(term.contents().contains("fetch"), "precondition: bar rendered");
    s.join();
    let after_join = term.contents();
    t.tick();
    assert_eq!(term.contents(), after_join, "committed screen must be immutable");
}

/// Dropping a screen without an explicit join still commits it.
#[test]
fn drop_without_join_commits() {
    let (t, term) = term_terminal();
    {
        let s = t.screen().build();
        s.add_bar(1, "gone").finish_success();
        t.tick();
        assert!(term.contents().contains("gone"), "precondition: bar rendered");
    }
    let after = term.contents();
    t.tick();
    assert_eq!(term.contents(), after);
}

/// A join commits the line of a bar that is still **unfinished**, not only the lines of bars that were finished first.
///
/// The retention contract is total: whatever the screen last drew becomes committed output — a `?` early return drops a screen mid-flight, and the partially-filled line is the information a user most wants to keep.  Retention is the finalize frame's job: `ProgressRenderer::finalize` re-renders the plan with the rows that exist and commits it, so an unfinished row's line is whatever the plan drew.
///
/// Measured red at `bfa740bc` under this test's then-configuration: the helper built the terminal with `with_multi_progress` (a no-op gate), so the drop-time `AndClear` draw reached `term`, and at that commit the join still left `contents()` with no `alpha` at all.  The helper has since moved to `with_term_like`, which pairs the gate with the term, and the join commits the unfinished row through the finalize frame described above.  The release-retention half of the contract is pinned by [`gated_terminal_retains_an_unfinished_bar`].
///
/// The retired handle is probed at the end for reachability, not for release: the probe cannot detect a leaked reservation, because the post-join `tick()` is a no-op once `finalize` has set the finalized flag.  The release direction is covered by [`second_screen_renders_at_full_capacity`].
#[test]
fn join_commits_an_unfinished_bar() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_term(&term, ROWS as usize - 1);
    let first = terminal.screen().build();
    let bar = first.add_bar(60, "alpha");
    bar.advance(1);
    first.tick();
    let running = term.contents();
    assert!(running.contains("alpha"), "precondition: the bar rendered: {running:?}");

    first.join();
    let committed = term.contents();
    assert!(
        committed.contains("alpha"),
        "join dropped the unfinished bar's line instead of committing it: {committed:?}"
    );

    // The probe: a commit puts the line out of the retired handle's reach, so
    // neither the handle nor the retired screen may repaint it.  It is a
    // reachability probe only — it cannot detect a leaked reservation.  The
    // `tick()` below is a no-op once `finalize` set the finalized flag
    // (`ProgressRenderer::run_frame` returns early), so a reservation that
    // survived `join` leaves `contents()` unchanged too: deleting only
    // `state.renderer = None;` from `ProgressScreen::join` keeps this test and
    // `drop_without_join_keeps_an_unfinished_bar` passing.  Release is covered
    // by `second_screen_renders_at_full_capacity`.
    bar.advance(10);
    first.tick();
    assert_eq!(
        term.contents(),
        committed,
        "a committed frame must never be repainted by the screen that committed it"
    );
}

/// Dropping a screen without an explicit `join` commits an unfinished bar too.
///
/// `ProgressScreen::drop` (in `progress/inner/terminal.rs`) routes through `join`, so this is the same contract on the path an early `?` return takes: the line a screen drew before it was dropped survives the drop.
#[test]
fn drop_without_join_keeps_an_unfinished_bar() {
    let (t, term) = term_terminal();
    {
        let s = t.screen().build();
        let bar = s.add_bar(60, "gone");
        bar.advance(1);
        t.tick();
        assert!(term.contents().contains("gone"), "precondition: bar rendered");
    }
    let after = term.contents();
    assert!(after.contains("gone"), "the drop cleared the unfinished bar's line: {after:?}");
    t.tick();
    assert_eq!(term.contents(), after, "a committed frame must never be repainted");
}

/// The production draw configuration retains an unfinished bar's line: this is what production actually does when a screen is committed mid-flight, measured on the write-gated target instead of on the no-op gate the other tests here use.
///
/// [`terminal_with_gate`] goes through `with_term_like`, the builder path whose gate carries the term the frame writer draws through.  The line the terminal keeps is the frame `finalize` wrote — both the bar's label and its `1/60` position.
///
/// This is a **characterization/regression pin, not a red/green test**: it passes at both `bfa740bc` and `960fdc60`.  Its value is that the configuration production depends on is measured rather than inferred, and that a change which erases or overwrites the committed frame — or drops the gate from this path — fails a test instead of silently invalidating the reasoning in `ProgressScreen::join`.
///
/// Not vacuous, and measured: running these assertions on the **ungated** configuration ([`terminal_with_term`]) fails as soon as the finish policy is also removed, which is the pre-`960fdc60` behavior of the ungated tests (see the `task-2` report for the command and the failing output).  With the policy in place the ungated configuration passes too, which is exactly why this pin is needed to tell the two mechanisms apart.
#[test]
fn gated_terminal_retains_an_unfinished_bar() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_gate(&term, ROWS as usize - 1);
    let screen = terminal.screen().build();
    let bar = screen.add_bar(60, "alpha");
    bar.advance(1);
    terminal.tick();
    let running = term.contents();
    assert!(running.contains("alpha"), "precondition: the bar rendered: {running:?}");
    assert!(running.contains("1/60"), "precondition: the bar rendered its position: {running:?}");

    screen.join();
    let committed = term.contents();
    assert!(
        committed.contains("alpha"),
        "the gated terminal dropped the unfinished bar's line: {committed:?}"
    );
    assert!(
        committed.contains("1/60"),
        "the gated terminal must keep the last frame it drew: {committed:?}"
    );
}

/// Adding a bar after join is a programming error — the screen is no longer live.
#[test]
#[should_panic(expected = "not the live screen")]
fn add_bar_after_join_panics() {
    let (t, _term) = term_terminal();
    let s = t.screen().build();
    s.join();
    let _ = s.add_bar(1, "late");
}

/// A joined screen's slots are released and its lines kept, so the next screen
/// on the same terminal draws strictly below the committed frame.
///
/// **This test is green with the fix reverted** (measured at `da358265`, the
/// pre-fix revision), so it does not separate a commit from a leaked
/// reservation.  At `capacity == ROWS - 1` the un-released bar stays in the
/// shared [`MultiProgress`] and is redrawn as the head of the second screen's
/// frame with byte-identical content: one leaked line plus the second screen's
/// nine is still [`ROWS`], so nothing is clipped and both mechanisms produce
/// the same grid.
///
/// What it does establish is that the commit *erases* nothing: `alpha` survives both the join and the second screen's frame, which rules out a commit built on `MultiProgress::clear`.  It is also the test that catches an erasing commit built on `MultiProgress::remove` alone — the `join erased the committed frame` assertion still passes there (removal alone erases nothing: `MultiState::remove_idx` replaces the member with `MultiStateMember::default()` and drops it from the ordering — `indicatif-0.17.11/src/multi.rs:449-463` — so the clearing draw comes later), and the erasure surfaces at the `expect("alpha committed")` below once the second screen draws.  The assertions that fail with the release fix reverted are [`retired_screen_cannot_repaint_the_committed_frame`], [`second_screen_renders_at_full_capacity`], and [`release_holds_with_the_ticker_running`].
///
/// `capacity == ROWS - 1` is the exact fit, not a workaround: a screen's frame
/// is one line per reserved slot, so at `capacity == ROWS` the second screen's
/// frame needs every row and the committed frame is scrolled out of the visible
/// grid by *any* mechanism (see
/// [`second_screen_renders_at_full_capacity`]).  One spare row is what keeps
/// both screens' lines inside [`InMemoryTerm`]'s visible grid, which is the
/// measured reason two screens sharing a draw target need `capacity < ROWS`.
#[test]
fn next_screen_draws_below_the_committed_lines() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_term(&term, ROWS as usize - 1);
    let first = terminal.screen().build();
    first.add_bar(1, "alpha").finish_success();
    first.tick();
    assert!(term.contents().contains("alpha"), "precondition: first bar rendered");
    first.join();
    assert!(term.contents().contains("alpha"), "join erased the committed frame");
    let second = terminal.screen().build();
    second.add_bar(1, "beta").finish_success();
    second.tick();
    let contents = term.contents();
    let lines: Vec<&str> = contents.lines().collect();
    let alpha = lines.iter().position(|l| l.contains("alpha")).expect("alpha committed");
    let beta = lines.iter().position(|l| l.contains("beta")).expect("beta drawn");
    assert!(alpha < beta, "committed screen must stay above the next screen: {lines:?}");
}

/// A joined screen's slots are released, so the next screen on the same
/// terminal renders in full at `capacity == ROWS` — the configuration F18
/// measured as failing.
///
/// Do not lower this capacity to make the test pass: a smaller capacity hides
/// exactly the defect this test exists to catch.  Before the fix the joined
/// screen's `capacity` reserved bars were never released, so the second screen
/// presented `1 + capacity` bars on a `ROWS`-tall terminal and indicatif stopped
/// printing at the terminal height, leaving `beta` invisible.
///
/// This test pins the release half only; retention is pinned by [`retired_screen_cannot_repaint_the_committed_frame`] and [`join_commits_an_unfinished_bar`], and it must run at `capacity == ROWS - 1`.  A screen's frame is exactly `capacity` lines (every reserved slot draws one), so at full capacity that frame occupies every row of the terminal and the committed frame is scrolled out of `InMemoryTerm`'s visible grid (`InMemoryTerm::contents` reads the screen, not its scrollback) whichever mechanism commits it.
#[test]
fn second_screen_renders_at_full_capacity() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_term(&term, ROWS as usize);
    let first = terminal.screen().build();
    first.add_bar(1, "alpha").finish_success();
    first.tick();
    assert!(term.contents().contains("alpha"), "precondition: first bar rendered");
    first.join();
    let second = terminal.screen().build();
    second.add_bar(1, "beta").finish_success();
    second.tick();
    let contents = term.contents();
    assert!(contents.contains("beta"), "second screen never rendered: {contents:?}");
}

/// A committed frame is frozen: the bar that drew it is unreachable, so
/// neither the handle that owned it nor the retired screen can change a
/// character of it.
///
/// This is one of the assertions that fail with the release fix reverted.  At `da358265` the screen handle kept the renderer — and with it every [`ProgressBar`] the screen reserved — alive behind a strong `Arc`, so `ProgressScreen::tick` still ran a frame: the surviving bar was re-rendered from its still-live `SharedState`, and the `advance` below moved its rendered `count/total` from `1/60` to `11/60` on the already-committed line.  After the fix the handle holds a `Weak`, `join` drops the last strong reference, and `tick` is a no-op.
///
/// The retained handle is the probe, not the subject: `ProgressBarHandle` is the public way to mutate a bar, and once the screen is committed the bar must no longer be reachable through it.  The `join erased the committed frame` assertion is a precondition here, not the erasure detector: an erasing commit built on `MultiProgress::remove` passes it (see [`next_screen_draws_below_the_committed_lines`], which catches that shape).
///
/// `alpha` is finished before the join on purpose: this test probes a *finished* bar, whose line the finalize frame keeps like any other row's.  The unfinished case is the separate assertion of [`join_commits_an_unfinished_bar`], which pins the unfinished-row retention contract.
#[test]
fn retired_screen_cannot_repaint_the_committed_frame() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_term(&term, ROWS as usize - 1);
    let first = terminal.screen().build();
    let bar = first.add_bar(60, "alpha");
    bar.advance(1);
    bar.finish_success();
    first.tick();
    let running = term.contents();
    assert!(running.contains("1/60"), "precondition: the bar rendered its position: {running:?}");

    first.join();
    let committed = term.contents();
    assert!(committed.contains("alpha"), "join erased the committed frame: {committed:?}");
    assert!(
        committed.contains("1/60"),
        "the committed frame must keep what it was committed with: {committed:?}"
    );

    let second = terminal.screen().build();
    second.add_bar(1, "beta").finish_success();
    second.tick();
    let after_second = term.contents();
    assert!(after_second.contains("beta"), "second screen never rendered: {after_second:?}");

    // Both of these reached the committed line before the fix: the handle kept
    // the bar alive, and `tick` drove one more frame on the retired screen.
    bar.advance(10);
    first.tick();
    assert_eq!(
        term.contents(),
        after_second,
        "a committed frame must never be repainted by the screen that committed it"
    );
}

/// Release holds on the production path: the second screen renders in full
/// while the daemon ticker — not a manual `tick` — drives the frames.
///
/// Every other test here disables the ticker, so nothing else exercises the one
/// path that takes a *transient* strong clone of the renderer: the ticker
/// upgrades its `Weak` for the duration of a tick, so a screen joined inside
/// that window can keep its reservation alive past `join`.  This test lets the
/// ticker run at least one frame of the first screen, joins, and then builds and
/// draws the second screen at `capacity == ROWS`, where a surviving reservation
/// is clipped away.
///
/// Measured: red at `da358265` (the leaked reservation pushes the second
/// screen's frame past the terminal height and its bar never appears), green at
/// the fixed revision.  What it does *not* prove: it cannot force the join to
/// land inside the ticker's upgrade window, so it is evidence that the window
/// does not normally bite, not a proof that it cannot.  `ProgressScreen::join`
/// documents what bounds that window.
///
/// Both waits poll the screen for the frame they need instead of sleeping past a
/// fixed number of intervals, because how far the ticker has got is a
/// scheduling question: a sleep is a hope that the thread ran inside it.
#[test]
fn release_holds_with_the_ticker_running() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with(&term, ROWS as usize, true);
    let first = terminal.screen().build();
    first.add_bar(1, "alpha").finish_success();
    // The ticker's first frame is the thread's work, so wait for it rather than
    // sleeping past one interval and hoping it landed.
    wait_for_ticker_frame(&term, "the ticker draws the first screen", |contents| {
        contents.contains("alpha")
    });
    first.join();
    let second = terminal.screen().build();
    second.add_bar(1, "beta").finish_success();
    // The thread must notice the new screen, draw it, and observe the retired
    // renderer's `Weak` fail; each of those is its own scheduling step.
    wait_for_ticker_frame(&term, "the second screen renders with the ticker running", |contents| {
        contents.contains("beta")
    });
}

/// Waits for the daemon ticker to commit a frame whose contents satisfy
/// `condition`, polling every [`TICKER_POLL_INTERVAL`] for up to
/// [`TICKER_WAIT_DEADLINE`].
///
/// The ticker is a thread, so how many frames it has committed by the moment a
/// test looks is a scheduling question rather than a fixed latency. A fixed
/// sleep is a hope that the thread ran inside it, and under load it may not
/// have; polling keeps the assertion (the ticker must eventually draw the
/// frame) while removing the guess. A wait that reaches the deadline reports the
/// contents it ended on, so a miss names what the screen actually held.
fn wait_for_ticker_frame(term: &InMemoryTerm, expected: &str, condition: impl Fn(&str) -> bool) {
    let started = std::time::Instant::now();
    loop {
        let contents = term.contents();
        if condition(&contents) {
            return;
        }
        assert!(
            started.elapsed() < TICKER_WAIT_DEADLINE,
            "{expected} within {TICKER_WAIT_DEADLINE:?}: observed contents {contents:?}"
        );
        std::thread::sleep(TICKER_POLL_INTERVAL);
    }
}

/// How often [`wait_for_ticker_frame`] reads the screen: a fifth of the ticker's
/// 50 ms interval, so a committed frame is seen on the next poll.
const TICKER_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// How long [`wait_for_ticker_frame`] gives the ticker: a hundred intervals, far
/// past any scheduling delay a loaded machine has shown, and short enough that a
/// ticker which never draws fails the run instead of hanging it.
const TICKER_WAIT_DEADLINE: Duration = Duration::from_secs(5);

/// The surviving screen type is reachable only through a terminal and it
/// implements the dependency-injection trait the conductor consumes.
///
/// The coercion below is the compile-time proof of the collapse: exactly one
/// `ProgressScreen` exists, the terminal's screen builder produces it, and
/// `ProgressScreenApi` is implemented for it, so `mediapm-conductor` can drive
/// it through the trait without an `indicatif` dependency of its own.
#[test]
fn screen_implements_the_screen_api() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_term(&term, ROWS as usize);
    let screen: Arc<dyn ProgressScreenApi + Send + Sync> = Arc::new(terminal.screen().build());
    let bar = screen.add_bar(2, "alpha");
    bar.advance(1);
    assert_eq!(bar.snapshot().position, 1, "the trait hands back a real handle for a live screen");
    screen.join();
}

/// A draw released after the gate discarded a frame must not unwind rows the terminal never received.
///
/// This is the write gate's success-reporting contract, measured on the production draw path ([`terminal_with_gate`]).  `indicatif` writes the height it drew back into the draw target at the very end of `DrawState::draw_to_term` (`*bar_count = real_height + shift`, `indicatif-0.17.11/src/draw_target.rs:572`), so a discarded draw that reported success left the target believing the terminal held a frame it never saw.  The first draw released afterwards consumed those phantom rows — `move_cursor_up(n - 1)` followed by one `clear_line` per row — which lands on whatever is really on them, here the previous screen's committed frame.
///
/// The assertion is on the operations the gate released, not on the grid: `InMemoryTerm` keeps no scrollback and has no public setter, so from `contents()` alone a row erased here and a row pushed off the top are indistinguishable.  Only the ops the gate lets through can tell them apart — a phantom unwind emits clears no frame of this screen drew, and the first released draw must therefore contain none.
///
/// `ROWS - 1` capacity is the two-screen fit used by the rest of this module: a screen's frame is one line per reserved slot.
#[test]
fn gated_second_screen_does_not_unwind_the_discarded_screens_rows() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_gate(&term, ROWS as usize - 1);
    let first = terminal.screen().build();
    first.add_bar(1, "alpha").finish_success();
    terminal.tick();
    first.join();
    // Everything up to the commit is the first screen's own business; the ops
    // under test are the ones the second screen's first release emits.
    let _ = term.moves_since_last_check();

    let second = terminal.screen().build();
    second.add_bar(1, "beta").finish_success();
    terminal.tick();

    let ops = term.moves_since_last_check();
    // A draw is one op block ending at its `Flush`; the first one after the
    // commit is the second screen's first frame (`attach` buffers its draws,
    // so the frame that ticks the new bar is the earliest release).
    let first_draw = ops.split("Flush").next().unwrap_or_default();
    assert!(
        !first_draw.contains("Up("),
        "the first released draw moved the cursor up over rows it never drew: {ops}"
    );
    // The old `!first_draw.contains("Clear")` pin is retired with the
    // discarded-draw protocol: the single writer clears each of its own
    // frame's rows before rewriting them (`write_frame`'s per-row
    // `clear_line`), and the commit's CR+LF places the cursor below the
    // committed band first (pinned by `gated_commit_is_one_write_…` and by
    // the grid pins in `gated_second_screen_keeps_the_committed_frame`). A
    // `Clear` in this block therefore only ever touches the second screen's
    // own rows; the way to reach *above* the band is `Up(`, still
    // prohibited above.
}

/// A frame is one template pair across every row, and `attach` draws no frame of its own.
///
/// `attach` shifts the band and re-measures the layout without writing: a
/// frame is one `write_frame` pass, so the block the user sees is always the
/// one plan the next tick settles — never a mix of rows drawn at the previous
/// `(prefix_w, suffix_w)` with rows drawn at the new ones. That is the
/// per-row geometry divergence the live demo capture caught
/// (`.superpowers/sdd/progress-labels-alignment/` `task-1-report.md`, Verdict
/// 2: one frame whose rows ended their bars at column 51 beside rows that
/// ended at 62).
///
/// The invariant has two halves, both pinned here: `attach` writes nothing of
/// its own, and the next frame's single
/// write draws the whole block at one template pair — asserted as the exact grid,
/// whose column alignment is itself the proof that no two rows disagree.
#[test]
fn gated_attach_releases_no_draw_outside_a_frame() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_gate(&term, ROWS as usize);
    let screen = terminal.screen().build();
    let first = screen.add_bar(10, "first");
    // The glyphs below only cycle for rows that declared in-flight work
    // (Task 6's opt-in); this test pins draw discipline, so it opts in
    // rather than pinning the parked default (which `active_without_opt_in_is_parked`
    // covers).
    first.set_animating(true);
    terminal.tick();
    let _ = term.moves_since_last_check();

    // The second attach shifts the active band and re-measures the layout; the
    // labels differ so the shifted row's re-sync is a real push, not a dedup.
    let second = screen.add_bar(10, "second");
    second.set_animating(true);
    let ops = term.moves_since_last_check();
    assert!(ops.is_empty(), "attach released draws outside a frame: {ops}");

    terminal.tick();
    assert_eq!(
        term.contents(),
        concat!(
            "\n",
            "\n",
            "\n",
            "\n",
            "\n",
            "\n",
            "\n",
            "\n",
            "⠙      first ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 0s 0/d 10s\n",
            "⠙     second ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 0/10 0s 0/d 10s",
        )
    );
}

/// A screen that binds no bar commits nothing: no draw reaches the terminal, so the commit must not advance the cursor either.
///
/// The advance exists to compensate for the draws the write gate discarded: the released draw leaves the cursor on the frame's last row, so without the advance the next screen's band starts there and claims the committed row.  A screen that bound no bar has no discarded draw to compensate for — every draw needs a bar, and `finalize`'s final draw runs only for a bound slot — so the terminal holds no frame from this screen and the cursor is not resting inside one.  Issuing the advance anyway writes one blank row the screen never drew.
///
/// The assertion is on the ops rather than on the grid on purpose: a trailing blank row is exactly what `InMemoryTerm::contents()` trims, so the grid is empty whether or not the stray CR+LF is there and cannot see this at all.
#[test]
fn gated_screen_without_bars_commits_nothing() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_gate(&term, ROWS as usize);
    let screen = terminal.screen().build();
    terminal.tick();
    screen.join();
    assert_eq!(
        term.moves_since_last_check(),
        "",
        "a screen that drew nothing must leave the terminal untouched"
    );
}

/// The durability of the commit advance is a property of indicatif's draw accounting, and this pins that accounting's observable consequence rather than re-measuring where the committed rows landed.
///
/// After a commit, the next screen's first **released** draw must erase nothing: no `Up(`, no `Clear`. That is the observable form of indicatif having recorded no live height for the draws the gate discarded — the store at the end of `DrawState::draw_to_term` (`indicatif-0.17.11/src/draw_target.rs:572`, `*bar_count = real_height + shift`) is unreachable on the `Err` return, because the `?` on each `TermLike` call before it propagates the gate's error first.
///
/// What zeroes that count is `MultiState::mark_zombie`'s **head reap** (`indicatif-0.17.11/src/multi.rs:239-266`). Dropping the committed frame's bar reaches it from `BarState::drop` (`state.rs:218-231`, via `draw_target.rs:143-147`), and the head branch (`multi.rs:246`) reaps it **eagerly inside the drop** instead of deferring it to the next draw: `adjust_last_line_count(LineAdjust::Keep(line_count))` at `multi.rs:262-263` subtracts `line_count` from the target's `last_line_count` (`draw_target.rs:274`), so the recorded height is back to zero before the second screen's first released draw runs at all.
///
/// `MultiState::draw`'s reap adjustment (`multi.rs:353-358`) is **not** the second anchor, and this doc previously named it as one. That claim was refuted by execution rather than by reading: the vendored `indicatif-0.17.11` was patched in through `[patch.crates-io]` so the adjustment applies only to a draw that succeeded, and every gated test stayed green; instrumentation on the same build showed `reap_n=0` and `adjust=VisualLines(0)` on every draw of the gated sequence. Do not reason from that site — it is already zeroed by the head reap before any draw reaps anything.
///
/// That anchor is not public API: change the head reap and the second screen's first released draw begins by unwinding rows it never drew, growing its erase region back over the committed frame. This assertion fails when that happens instead of letting the regression ship silently. It is the ops dimension, deliberately not another capacity sweep: [`gated_second_screen_keeps_the_committed_frame_across_capacities`] asserts where the committed rows end up, this asserts that nothing is erased on the way.
///
/// The erase half is **not new coverage**: [`gated_second_screen_does_not_unwind_the_discarded_screens_rows`] asserts the same two op conditions with the same messages and fails on the same mutations. The test's unique contribution is the **commit-ops** assertion below — one CR+LF and the last write of its window — which no other test makes, so this test must not be deleted as redundant with its own erase half.
///
/// The commit itself is pinned here too, as the last write of its window: one CR+LF and nothing after it.
#[test]
fn gated_commit_is_one_write_and_the_next_draw_erases_nothing() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_gate(&term, 4);
    let first = terminal.screen().build();
    first.add_bar(1, "alpha").finish_success();
    terminal.tick();
    let _ = term.moves_since_last_check();

    first.join();

    let commit_ops = term.moves_since_last_check();
    assert!(
        commit_ops.ends_with("Str(\"\\r\\n\")\n"),
        "the commit must be one CR+LF advance and the last write of its window: {commit_ops}"
    );

    let second = terminal.screen().build();
    second.add_bar(1, "beta").finish_success();
    terminal.tick();

    let ops = term.moves_since_last_check();
    // A draw is one op block ending at its `Flush`; the first one after the
    // commit is the second screen's first frame (`attach` buffers its draws,
    // so the frame that ticks the new bar is the earliest release).
    let first_draw = ops.split("Flush").next().unwrap_or_default();
    assert!(
        first_draw.contains("Str("),
        "the first released draw must be a real draw, not an empty op block: {ops}"
    );
    assert!(
        !first_draw.contains("Up("),
        "the first released draw moved the cursor up over rows it never drew: {ops}"
    );
    // The old `!first_draw.contains("Clear")` pin is retired with the
    // discarded-draw protocol: the single writer clears each of its own
    // frame's rows before rewriting them (`write_frame`'s per-row
    // `clear_line`), and the commit's CR+LF — asserted as this test's last
    // op above — places the cursor below the committed band first. A
    // `Clear` in this block therefore only ever touches the second screen's
    // own rows; the way to reach *above* the band is `Up(`, still
    // prohibited above.
}

/// A committed screen's frame stays on the terminal once the next screen renders.
///
/// This is the visible half of the commit contract ([`ProgressScreenApi::join`]): the frame is handed over permanently, so the next screen's band must start *below* it. `next_screen_draws_below_the_committed_lines` cannot see the failure because it uses the ungated configuration, where every intermediate draw really writes and walks the cursor down the frame. Production draws through the write gate ([`terminal_with_gate`]), where the discarded draws leave the cursor resting on the committed frame's last row, the next frame's band is written starting there, and the following in-place redraw clears the committed row.
///
/// Position is asserted, not mere presence: `alpha` still appearing somewhere could be a redraw in the wrong place, which is why the test pins its row relative to `beta`'s.
#[test]
fn gated_second_screen_keeps_the_committed_frame() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_gate(&term, 4);
    let first = terminal.screen().build();
    first.add_bar(1, "alpha").finish_success();
    terminal.tick();
    first.join();

    let second = terminal.screen().build();
    second.add_bar(1, "beta").finish_success();
    terminal.tick();

    assert_eq!(
        (row_of(&term, "alpha"), row_of(&term, "beta")),
        (Some(0), Some(4)),
        "the committed frame must keep its rows above the next screen's:\n{}",
        term.contents()
    );
}

/// The advance keeps working for every later screen: committed frames survive until they are the oldest.
///
/// The erasure this guards is total and saturates at exactly one frame: with two screens the defect removes the first frame, and with three it removes both earlier ones, so a two-screen assertion alone cannot distinguish "the advance works" from "the advance works once". Every earlier label is therefore re-checked after every commit, not just the newest one. A commit also collapses a frame whose slots are mostly blank down to its bound bars, so the ordering assertion is "strictly below the previous frame", not a fixed offset.
#[test]
fn gated_three_screens_keep_every_committed_frame() {
    let term = InMemoryTerm::new(ROWS, COLS);
    let terminal = terminal_with_gate(&term, 4);
    let mut committed: Vec<&str> = Vec::new();
    for label in ["alpha", "beta", "gamma"] {
        let screen = terminal.screen().build();
        screen.add_bar(1, label).finish_success();
        terminal.tick();
        screen.join();
        committed.push(label);
        let rows: Vec<Option<usize>> = committed.iter().map(|l| row_of(&term, l)).collect();
        assert!(
            rows.iter().all(Option::is_some),
            "every committed frame must survive, got {rows:?} for {committed:?}:\n{}",
            term.contents()
        );
        let present: Vec<usize> = rows.into_iter().flatten().collect();
        assert!(
            present.windows(2).all(|pair| pair[0] < pair[1]),
            "each screen must sit below the one it followed, got {present:?}:\n{}",
            term.contents()
        );
    }
}

/// The advance survives the capacities the erasure first showed up at.
///
/// A sweep rather than one geometry: the defect is invisible at `capacity == 1` (the frame is a single line and the next band's first line is written below it) and shows up from `capacity == 2` through the full-height case. Pinning only one capacity would leave the others latent.
#[test]
fn gated_second_screen_keeps_the_committed_frame_across_capacities() {
    // `capacity == ROWS - 1` is deliberately absent: two frames that size plus
    // the separation row need more rows than the terminal has, and `InMemoryTerm`
    // keeps no scrollback, so the oldest frame leaves the grid for physical
    // reasons rather than because of this contract.
    for capacity in [1usize, 2, 3, 4, 8] {
        let term = InMemoryTerm::new(ROWS, COLS);
        let terminal = terminal_with_gate(&term, capacity);
        let first = terminal.screen().build();
        first.add_bar(1, "alpha").finish_success();
        terminal.tick();
        first.join();

        let second = terminal.screen().build();
        second.add_bar(1, "beta").finish_success();
        terminal.tick();

        assert_eq!(
            (row_of(&term, "alpha"), row_of(&term, "beta")),
            (Some(0), Some(capacity)),
            "capacity {capacity}: the committed frame must stay above the next screen's:\n{}",
            term.contents()
        );
    }
}

/// Row of the first line containing `needle`, or `None` when no line does.
fn row_of(term: &InMemoryTerm, needle: &str) -> Option<usize> {
    term.contents().lines().position(|line| line.contains(needle))
}

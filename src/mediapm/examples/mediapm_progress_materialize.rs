//! Renders the materialization progress screen (screen C) at a chosen width.
//!
//! The bars are the ones `sync_hierarchy` registers: the pinned
//! `materializing` overall bar, one bar per hierarchy entry seeded with
//! `{relative_path}`, and, inside a media folder entry, one row per
//! extracted member seeded with `{variant_name}`. Each row's label carries
//! the entry's basename; the materializer's own rows add the media id and
//! variant the document resolves. See the module doc in
//! `support/materialization.rs`.
//!
//! The shared prefix slot is the widest label the screen draws, held to what
//! the terminal has left after the spinner, the separators and the suffix, with
//! a fill floor under the bar while there is room for a bar at all. Every entry
//! label here carries a name, so the name shortens from the front as the
//! terminal narrows. Where that leaves the labels is a measured fact about
//! these seed paths and it moves when they move, so it is recorded in
//! `support/materialization.rs` rather than pinned here.
//!
//! `--scenario` picks which of three shapes to draw, and each one is captured
//! at every width a transcript names. `baseline` is the screen as it shipped;
//! `dense` lays out an entry of every kind the materializer dispatches, so the
//! band of bars is long; `states` draws a warned row, a failed row, member rows
//! under a folder still unpacking, and paths wide enough to clip. The terminal
//! height comes from the scenario's own bar count, so a capture needs no
//! `--height` and a scenario that gains a row cannot leave its transcripts
//! rendered at a height its content outgrew.
//!
//! The data is synthetic, so the example runs offline and in about a
//! millisecond.
//!
//! ```text
//! cargo run --package mediapm --example mediapm_progress_materialize
//! cargo run --package mediapm --example mediapm_progress_materialize -- --scenario dense
//!     --width 50
//! ```
//!
//! One `--` and no more: cargo takes everything after the first one, so a
//! second one reaches the example as an argument it does not read.
//!
//! What reaches stdout is the rendered grid with its colour escapes removed, so
//! redirecting the command writes the transcript checked in under
//! `examples/fixtures/mediapm_progress_materialize/`. Each transcript is named
//! for the scenario and width it was captured at, and
//! `materialization_screen_matches_every_scenario_transcript` reads both back
//! out of those names.

#[path = "support/mod.rs"]
mod support;

// The scenario axis is declared rather than folded into `support`, because that
// file compiles into all three example binaries and each of them builds under
// `deny(warnings)`: a harness item only this screen called would read as dead
// code in the other two.
#[path = "support/scenarios.rs"]
mod scenarios;

#[path = "support/materialization.rs"]
mod materialization;

use std::path::Path;

use mediapm_example_support::ExampleRoots;
use scenarios::ScenarioName;

/// Print the materialization screen in the scenario and at the size the
/// arguments select.
///
/// One clap parser reads the shared example flags alongside `--scenario`,
/// `--width`, and `--height`, so a capture can name all of them in any order.
/// The height comes from the scenario's own bar count unless `--height` is
/// given, which is what makes a capture reproducible.
///
/// Under a test runner the argument list belongs to the runner, so the parser
/// is tested directly and `main` uses its defaults. That keeps `super::main()`
/// callable from a test, which `examples-and-demos.instructions.md` requires.
fn main() {
    let args = if cfg!(test) {
        support::cli::ProgressArgs::default()
    } else {
        support::cli::parse_process_args()
    };
    let _roots =
        ExampleRoots::resolve_without_auth(&args.example, Path::new(env!("CARGO_MANIFEST_DIR")))
            .expect("resolve example roots");

    let scenario = materialization::scenario(args.scenario.unwrap_or(ScenarioName::Baseline));
    let config = support::cli::screen_config(&args, &scenario);
    // Without an explicit height this is the same call a transcript is captured
    // through, so a capture and the test that compares it cannot disagree about
    // which frame was meant.
    let grid = if support::cli::height_was_asked_for(&args) {
        scenario.render(config)
    } else {
        scenario.render_at(config.width)
    };
    println!("{}", mediapm_utils::progress::strip_ansi(&grid));
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use mediapm_utils::progress::MIN_BAR_WIDTH;
    use mediapm_utils::progress::strip_ansi;

    use super::materialization::{
        SCENARIOS, render_live_child_row, render_materialization_screen_for_folder,
        render_states_formatted, scenario,
    };
    use super::scenarios::ScenarioName;
    use super::scenarios::assert_every_scenario_transcript_matches;
    use super::support::ScreenConfig;
    use super::support::{
        DEFAULT_HEIGHT, DEFAULT_WIDTH, MIN_WIDTH, assert_one_space_around_every_bar, says_anything,
    };
    /// Media folder entry shaped like `demo_hierarchy_spec::online_demo_media_folder_relative()`,
    /// quoted rather than computed so the frame below stays a transcript of a
    /// fixed name. The stem keeps the demo's media id and title without the
    /// artist prefix the live demo renders: the committed transcripts are
    /// captured against this spelling.
    const WIDE_FOLDER_ENTRY: &str = "music videos/Never Gonna Give You Up [youtube.dQw4w9WgXcQ]";

    /// The materialization screen at every scenario and width a transcript
    /// names.
    ///
    /// Both come from the files in
    /// `examples/fixtures/mediapm_progress_materialize/`, so this test has no
    /// list of its own to fall out of date. A file that does not parse as a
    /// transcript name fails the test rather than going unread, and a new file
    /// is covered without touching this file. The scenario is read out of the
    /// name as well as the width, so a transcript captured in one scenario
    /// cannot pass against another.
    ///
    /// Every column is compared exactly except the spinner column, which is compared
    /// against the set of configured glyphs: which glyph a row shows at the end of a run
    /// follows the wall-clock spacing between its draws, so pinning it would record the
    /// machine that captured the transcript rather than the layout it shows.
    ///
    /// What each row of the baseline frame stands for is described on
    /// `render_materialization_screen`, and what each row of `states` stands for
    /// on `render_states`.
    #[test]
    fn materialization_screen_matches_every_committed_transcript() {
        assert_every_scenario_transcript_matches(
            "mediapm_progress_materialize",
            "materialize",
            |name, width| scenario(name).render_at(width),
        );
    }

    /// No width wraps a row and every row keeps its content, in any scenario.
    ///
    /// Under the old rule the prefix kept the width of the longest seed and the
    /// row outgrew the terminal, so from the middle of the range down the grid
    /// interleaved a blank line per row. What gives way now is the prefix, one
    /// ranked field at a time, and the `dense` and `states` scenarios carry the
    /// longest paths on this screen, so they are where that has the most work.
    ///
    /// Once a width is readable, every wider width stays readable too: a row
    /// going empty again after a readable width would be losing information it
    /// had.
    #[test]
    fn materialization_screen_stays_readable_across_widths() {
        for scenario in SCENARIOS {
            let height = scenario.height();
            let name = format!("materialization {}", scenario.name());
            let mut seen_readable_width = false;
            for width in MIN_WIDTH..=120 {
                let grid = strip_ansi(&scenario.render(ScreenConfig { width, height }));
                for row in grid.lines() {
                    assert!(
                        row.chars().count() <= usize::from(width),
                        "{name} at width {width} draws a row of {} columns, which wraps: {row:?}",
                        row.chars().count()
                    );
                }
                for row in grid.lines() {
                    assert_one_space_around_every_bar(row, &format!("{name} at width {width}"));
                }
                let empty: Vec<&str> = grid.lines().filter(|row| !says_anything(row)).collect();
                if empty.is_empty() {
                    seen_readable_width = true;
                } else {
                    assert!(
                        !seen_readable_width,
                        "{name} at width {width} draws {empty:?}, but every row of this screen \
                         already read at a narrower width"
                    );
                }
            }
        }
    }

    /// The frame a folder entry wider than the client budget produces.
    ///
    /// The folder is the online demo's. Its `entry_name` is 59 columns, and
    /// the suffix gives that whole budget to the name's tail, which keeps the
    /// part that identifies the video. The child prefix is empty here because
    /// this example's synthetic labels carry no media id or status marker.
    ///
    /// Rows three and four are the `links` member rows, the first finished and
    /// the second live. Their `[links]` variant segment leads
    /// the prefix, while the full folder name still sits on the right. The
    /// `[youtube.dQw4w9WgXcQ]` on those rows is part of the folder's own name,
    /// not a separate identity segment.
    ///
    /// The overall row keeps `materializing` on the left and the count, elapsed,
    /// rate and ETA on the right. Each child row carries its elapsed time; no
    /// child row draws a phase tag.
    ///
    /// The widest label sets the uniform prefix slot, capped at
    /// `MAX_PREFIX_WIDTH`. Once the child prefix shrank, the bar gained the
    /// columns the old entry-name prefix used to hold.
    ///
    /// This one keeps a `concat!` literal instead of a transcript. It renders a
    /// different seed from the one every committed transcript was captured
    /// from, so a transcript of it would need its own directory, and the
    /// filenames in that directory would have to parse against a different
    /// stem. One screen, one directory is the shape the walk above relies on.
    #[test]
    fn materialization_screen_keeps_the_tail_of_a_folder_name_wider_than_the_budget() {
        let config = ScreenConfig { width: DEFAULT_WIDTH, height: DEFAULT_HEIGHT };
        let grid = strip_ansi(&render_materialization_screen_for_folder(config, WIDE_FOLDER_ENTRY));
        assert_eq!(
            grid,
            concat!(
                "·                   ████████████████ 6s 01 - Telepathy.flac\n",
                "⠧                   ████████████████ 8s …Gonna Give You Up [youtube.dQw4w9WgXcQ]\n",
                "·           [links] ████████████████ 0s video.url\n",
                "⠧           [links] ████████████████ 6s video.webloc\n",
                "⠧                   ████████████████ 2s 01 - In the Flesh?.m4a\n",
                "⠧     materializing ████████████████ 1/5 15s 1/m 4m"
            )
        );
    }

    /// A live child row still draws a bar at every width, down to the
    /// one-cell minimum.
    ///
    /// The row carries a media id, a variant, and a basename past the label's
    /// cap, which is the shape that used to sit at the fill floor until the
    /// terminal was about a hundred columns wide: the uncapped name took the
    /// whole suffix slot and the prefix took the rest, leaving the fill at its
    /// minimum. The bar never disappears now, so 20 columns is included to pin
    /// the minimum rather than only the comfortable widths.
    #[test]
    fn a_live_child_row_draws_a_bar_at_narrow_widths() {
        for width in [20u16, 80, 100] {
            let grid = strip_ansi(&render_live_child_row(ScreenConfig { width, height: 8 }));
            let rows: Vec<&str> = grid.lines().filter(|line| !line.trim().is_empty()).collect();
            assert!(!rows.is_empty(), "no rows at width {width}: {grid:?}");
            for row in rows {
                let bar_cells = row.chars().filter(|cell| matches!(cell, '█' | '░')).count();
                assert!(bar_cells >= MIN_BAR_WIDTH, "row lost its bar at width {width}: {row:?}");
            }
        }
    }

    /// A warned entry row wore the done style's green fill. These two rows pin
    /// the palette on screen C: warning yellow, failure red, with the marker
    /// carrying the same colour as the fill.
    #[test]
    fn states_warning_and_failure_rows_have_their_palette() {
        let was_enabled = console::colors_enabled();
        console::set_colors_enabled(true);
        let scenario = scenario(ScenarioName::States);
        let grid = render_states_formatted(ScreenConfig { width: 100, height: scenario.height() });
        console::set_colors_enabled(was_enabled);
        let rows: Vec<&str> = grid.lines().collect();
        assert_eq!(
            rows[0],
            concat!(
                "·               \x1b[33m[W]\x1b[m \x1b[33m███████████████████████████████████\x1b[m ",
                "2s 02 - The Thin Ice.m4a                    \x1b[m"
            )
        );
        assert_eq!(
            rows[8],
            concat!(
                "·               \x1b[31m[F]\x1b[m \x1b[31m███████████████████████████████████\x1b[m ",
                "1s rickroll.m3u8                            \x1b[m"
            )
        );
    }

    /// `examples-and-demos.instructions.md` requires this test to call
    /// `super::main()` literally, so it does. `main()` reads best-effort flags
    /// and falls back to the defaults when the argument list belongs to the
    /// test runner.
    #[test]
    fn main_is_exercised() {
        super::main();
    }

    /// One parser must keep the validation messages the hand parsers gave:
    /// a bad width names the form, and a bad scenario lists the choices.
    #[test]
    fn progress_parser_keeps_the_value_error_messages() {
        let width = super::support::cli::ProgressArgs::try_parse_from([
            "mediapm_progress_materialize",
            "--width",
            "wide",
        ])
        .expect_err("a non-numeric width must be refused")
        .to_string();
        assert!(width.contains("--width needs a whole number, got \"wide\""), "{width}");

        let scenario = super::support::cli::ProgressArgs::try_parse_from([
            "mediapm_progress_materialize",
            "--scenario",
            "wide",
        ])
        .expect_err("an unknown scenario must be refused")
        .to_string();
        assert!(
            scenario.contains("--scenario must be one of baseline, dense, states"),
            "{scenario}"
        );
    }
}

//! Renders the materialization progress screen (screen C) at a chosen width.
//!
//! The bars are the ones `sync_hierarchy` registers: the pinned
//! `materializing` overall bar, one bar per hierarchy entry seeded with
//! `{relative_path}`, and, inside a media folder entry, one sub-bar per
//! extracted variant seeded with `{variant_name}`. Each row's label carries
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
//! band of bars is long; `states` draws a warned row, a failed row, sub-bars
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
    let roots =
        ExampleRoots::resolve_without_auth(&args.example, Path::new(env!("CARGO_MANIFEST_DIR")))
            .expect("resolve example roots");
    // stdout is the transcript; root information belongs on stderr so a
    // redirected capture stays byte-for-byte comparable.
    eprintln!("workspace root: {}", roots.workspace_root.display());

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
    println!("{}", support::strip_ansi_escapes(&grid));
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use mediapm_utils::progress::MIN_BAR_WIDTH;

    use super::materialization::{
        SCENARIOS, render_live_child_row, render_materialization_screen_for_folder,
        render_states_formatted, scenario,
    };
    use super::scenarios::ScenarioName;
    use super::scenarios::{assert_every_scenario_transcript_matches, split_scenario_flag};
    use super::support::ScreenConfig;
    use super::support::{
        DEFAULT_HEIGHT, DEFAULT_WIDTH, assert_every_transcript_matches,
        assert_narrow_rows_carry_a_label_or_a_count, assert_no_row_wraps_over_sweep_widths,
        assert_one_space_around_every_bar_over_sweep_widths, parse_screen_config,
        strip_ansi_escapes,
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
    fn materialization_screen_matches_every_scenario_transcript() {
        assert_every_scenario_transcript_matches(
            "mediapm_progress_materialize",
            "materialize",
            |name, width| scenario(name).render_at(width),
        );
    }

    /// The baseline transcripts keep the names they were captured with.
    ///
    /// Their content moved when the overall seed lost its tag, so they are
    /// regenerated from the new render rather than left matching an older one,
    /// but the filenames are the ones on disk before the scenario axis
    /// existed. The width-only matcher reads a name with no scenario segment as
    /// the baseline, so between the two matchers every file in the directory is
    /// claimed once: this one takes the names without a scenario segment, and
    /// the one above takes the rest.
    ///
    /// Every column is compared exactly except the spinner column, which is compared
    /// against the set of configured glyphs: which glyph a row shows at the end of a run
    /// follows the wall-clock spacing between its draws, so pinning it would record the
    /// machine that captured the transcript rather than the layout it shows.
    #[test]
    fn the_baseline_transcripts_still_match_the_width_only_matcher() {
        assert_every_transcript_matches(
            "mediapm_progress_materialize",
            "materialize",
            scenario(ScenarioName::Baseline).height(),
            |config| scenario(ScenarioName::Baseline).render(config),
        );
    }

    /// No width wraps a row, in any of the three scenarios.
    ///
    /// Under the old rule the prefix kept the width of the longest seed and the
    /// row outgrew the terminal, so from the middle of the range down the grid
    /// interleaved a blank line per row. What gives way now is the prefix, one
    /// ranked field at a time, and the `dense` and `states` scenarios carry the
    /// longest paths on this screen, so they are where that has the most work.
    ///
    /// It asserts nothing about the bar: every live row keeps one cell, so a
    /// bar cell is the invariant rather than an answer. The sweep below asks a
    /// different question: whether a row still carries a label or a count.
    #[test]
    fn materialization_screen_never_wraps_a_row() {
        for scenario in SCENARIOS {
            let height = scenario.height();
            let name = format!("materialization {}", scenario.name());
            let render = |config: ScreenConfig| {
                strip_ansi_escapes(&scenario.render(ScreenConfig { width: config.width, height }))
            };
            assert_no_row_wraps_over_sweep_widths(&name, &render);
            assert_one_space_around_every_bar_over_sweep_widths(&name, &render);
        }
    }

    /// Once a width is readable on a scenario, every wider width is too.
    ///
    /// The sweep beside this one only asks that a row fits. This asks that it
    /// has something on it, which is the property a fit can be satisfied by
    /// breaking. The bar keeps its one-cell minimum, so the row is carried by
    /// its label and its tally, and by its timing when it has neither; a
    /// scenario whose rows go empty again after a readable width is losing
    /// information it had.
    #[test]
    fn materialization_screen_rows_never_go_empty() {
        for scenario in SCENARIOS {
            let height = scenario.height();
            let name = format!("materialization {}", scenario.name());
            assert_narrow_rows_carry_a_label_or_a_count(&name, |config| {
                strip_ansi_escapes(&scenario.render(ScreenConfig { width: config.width, height }))
            });
        }
    }

    /// An absent `--height` means the scenario's own height, and an explicit
    /// one is the caller's to choose.
    ///
    /// The shared parser derives the height from the selected scenario rather
    /// than pinning every screen to the suite default.
    #[test]
    fn only_an_explicit_height_overrides_the_derived_one() {
        let dense = scenario(ScenarioName::Dense);
        let without = super::support::cli::ProgressArgs::try_parse_from([
            "mediapm_progress_materialize",
            "--scenario",
            "dense",
            "--width",
            "50",
        ])
        .expect("screen flags must parse");
        let sized = super::support::cli::screen_config(&without, &dense);
        assert_eq!(sized.height, dense.height());
        assert_eq!(sized.width, 50);
        assert!(!super::support::cli::height_was_asked_for(&without));

        let with = super::support::cli::ProgressArgs::try_parse_from([
            "mediapm_progress_materialize",
            "--height",
            "40",
        ])
        .expect("an explicit height must parse");
        let sized = super::support::cli::screen_config(&with, &dense);
        assert_eq!(sized.height, 40);
        assert!(super::support::cli::height_was_asked_for(&with));
    }

    /// A rejected scenario names the ones that exist, and does not fall back.
    ///
    /// The person who typed `--scenario wide` has to pick the right one, so the
    /// message lists all three rather than saying the value is unknown.
    /// Answering with a default screen instead would hand back a render nobody
    /// asked for and leave the mistake to be found in a transcript months
    /// later.
    #[test]
    fn a_rejected_scenario_names_the_scenarios_that_exist() {
        assert_eq!(
            reject(&["--scenario", "wide"]),
            "--scenario must be one of baseline, dense, states, got \"wide\""
        );
        assert_eq!(reject(&["--scenario"]), "--scenario needs a value");
    }

    /// The frame a folder entry wider than the client budget produces.
    ///
    /// The folder is the online demo's. Its `entry_name` is 59 columns, and
    /// the suffix gives that whole budget to the name's tail, which keeps the
    /// part that identifies the video. The child prefix is empty here because
    /// this example's synthetic labels carry no media id or status marker.
    ///
    /// Row three is the `links` sub-bar. Its `[links]` variant segment leads
    /// the prefix, while the full folder name still sits on the right. The
    /// `[youtube.dQw4w9WgXcQ]` on those rows is part of the folder's own name,
    /// not a separate identity segment.
    ///
    /// The overall row keeps `materializing` on the left and the count, rate
    /// and ETA on the right. No child row draws timing or a phase tag.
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
        let grid = strip_ansi_escapes(&render_materialization_screen_for_folder(
            config,
            WIDE_FOLDER_ENTRY,
        ));
        assert_eq!(
            grid,
            concat!(
                "·                   ███████████████████ 01 - Telepathy.flac\n",
                "⠧                   ███████████████████ …Gonna Give You Up [youtube.dQw4w9WgXcQ]\n",
                "⠧           [links] ███████████████████ …Gonna Give You Up [youtube.dQw4w9WgXcQ]\n",
                "⠧                   ███████████████████ 01 - In the Flesh?.m4a\n",
                "⠧     materializing ███████████████████ 1/3 1/m 2m"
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
            let grid =
                strip_ansi_escapes(&render_live_child_row(ScreenConfig { width, height: 8 }));
            let rows: Vec<&str> = grid.lines().filter(|line| !line.trim().is_empty()).collect();
            assert!(!rows.is_empty(), "no rows at width {width}: {grid:?}");
            for row in rows {
                let bar_cells = row.chars().filter(|cell| matches!(cell, '█' | '░')).count();
                assert!(bar_cells >= MIN_BAR_WIDTH, "row lost its bar at width {width}: {row:?}");
            }
        }
    }

    /// The flags that pick the size have to reach the terminal, and an absent
    /// flag has to fall back to the suite default rather than to zero.
    #[test]
    fn parse_screen_config_reads_width_and_height_flags() {
        assert_eq!(
            parse_screen_config(Vec::new()),
            Ok(ScreenConfig { width: DEFAULT_WIDTH, height: DEFAULT_HEIGHT })
        );
        assert_eq!(
            parse_screen_config(["--width".to_string(), "30".to_string()]),
            Ok(ScreenConfig { width: 30, height: DEFAULT_HEIGHT })
        );
        assert_eq!(
            parse_screen_config([
                "--height".to_string(),
                "12".to_string(),
                "--width".to_string(),
                "80".to_string()
            ]),
            Ok(ScreenConfig { width: 80, height: 12 })
        );
    }

    /// A rejected argument must name what was wrong, because the example is
    /// read by people who typed the command by hand.
    #[test]
    fn parse_screen_config_rejects_bad_arguments() {
        assert_eq!(reject(&["--width"]), "--width needs a value");
        assert_eq!(reject(&["--width", "wide"]), "--width needs a whole number, got \"wide\"");
        assert_eq!(reject(&["--width", "0"]), "--width must be between 8 and 500, got 0");
        assert_eq!(reject(&["--height", "1"]), "--height must be between 2 and 200, got 1");
        assert_eq!(
            reject(&["--rows", "3"]),
            "unexpected argument \"--rows\"; expected --width or --height"
        );
    }

    /// The rendered message for an argument list the harness refuses.
    fn reject(args: &[&str]) -> String {
        let owned: Vec<String> = args.iter().map(|arg| (*arg).to_string()).collect();
        match split_scenario_flag(owned) {
            Ok(parsed) => match parse_screen_config(parsed.1) {
                Ok(config) => panic!("{args:?} should have been rejected, got {config:?}"),
                Err(error) => error.to_string(),
            },
            Err(error) => error.to_string(),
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
                "·               \x1b[33m[W]\x1b[m \x1b[33m███████████████████████████████████████\x1b[m ",
                "02 - The Thin Ice.m4a                   \x1b[m"
            )
        );
        assert_eq!(
            rows[6],
            concat!(
                "·               \x1b[31m[F]\x1b[m \x1b[31m███████████████████████████████████████\x1b[m ",
                "rickroll.m3u8                           \x1b[m"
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

    /// One parser must accept the shared flags and the screen flags together,
    /// whatever their order, so a capture names every knob in one command.
    #[test]
    fn progress_parser_reads_shared_and_screen_flags() {
        let args = super::support::cli::ProgressArgs::try_parse_from([
            "mediapm_progress_materialize",
            "--keep",
            "--workspace-root",
            "/tmp/materialize-workspace",
            "--cache-root",
            "/tmp/materialize-cache",
            "--auth-file",
            "/tmp/materialize-auth.json",
            "--scenario",
            "dense",
            "--width",
            "50",
            "--height",
            "40",
        ])
        .expect("shared and screen flags must parse in one parser");
        assert_eq!(args.scenario, Some(ScenarioName::Dense));
        assert_eq!(args.width, Some(50));
        assert_eq!(args.height, Some(40));
        assert!(args.example.keep, "--keep must reach the roots helper");
        assert_eq!(
            args.example.workspace_root,
            Some(std::path::PathBuf::from("/tmp/materialize-workspace"))
        );
        assert_eq!(
            args.example.cache_root,
            Some(std::path::PathBuf::from("/tmp/materialize-cache"))
        );
        assert_eq!(
            args.example.auth_file,
            Some(std::path::PathBuf::from("/tmp/materialize-auth.json"))
        );
    }
}

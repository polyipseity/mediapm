//! Renders the tool-sync progress screen (screen A) at a chosen width.
//!
//! The bars are the ones `reconcile_desired_tools` registers during a tool
//! sync: a `[res]` resolve bar per tool, a `[fch]` fetch bar and a `[pro]`
//! process bar for each tool that has payloads, the `[prn]` prune bar, and the
//! pinned `syncing tools` overall bar. Tool-sync rows draw the built-in prefix,
//! so what gives way under a narrow terminal is fixed by
//! `semantic_truncate_prefix`: the version shortens from the right, then the
//! tally is dropped whole, then the phase tag. Where that leaves the labels is
//! a measured fact about these seeds and it moves when they move, so it is
//! recorded in `support/tool_sync.rs` rather than pinned here.
//!
//! `--scenario` picks which of three shapes to draw, and each one is captured
//! at every width a transcript names. `baseline` is the screen as it shipped and
//! exists to show that nothing else moved; `dense` provisions all six managed
//! tools so the band of bars is long; `states` draws a warned row, a failed row,
//! a sub-bar under a row still running, and labels wider than any transcript.
//! The terminal height comes from the scenario's own bar count, so no
//! `--height` is needed to capture one and adding a row to a scenario cannot
//! leave its transcripts rendered at a height its content outgrew.
//!
//! The per-screen spec is the "Screen A: tool-sync" section of
//! `.agents/instructions/workflow-runtime.instructions.md`.
//!
//! The data is synthetic, so the example runs offline and in about a
//! millisecond.
//!
//! ```text
//! cargo run --package mediapm --example mediapm_progress_tool_sync
//! cargo run --package mediapm --example mediapm_progress_tool_sync -- --scenario dense --width 50
//! ```
//!
//! One `--` and no more: cargo takes everything after the first one, so a second
//! one reaches the example as an argument it does not read.
//!
//! What reaches stdout is the rendered grid with its colour escapes removed, so
//! redirecting the command writes the transcript checked in under
//! `examples/fixtures/mediapm_progress_tool_sync/`. Each transcript is named for
//! the scenario and width it was captured at, and
//! `tool_sync_screen_matches_every_committed_transcript` reads both back out of
//! those names.

#[path = "support/mod.rs"]
mod support;

// The scenario axis is declared rather than folded into `support`, because this
// file compiles into all three example binaries and each of them builds under
// `deny(warnings)`: a harness item only this screen called would read as dead
// code in the other two.
#[path = "support/scenarios.rs"]
mod scenarios;

#[path = "support/tool_sync.rs"]
mod tool_sync;

use std::path::Path;

use mediapm_example_support::ExampleRoots;
use scenarios::ScenarioName;

/// Print the tool-sync screen in the scenario and at the size the arguments
/// select.
///
/// One clap parser reads the shared example flags alongside `--scenario`,
/// `--width`, and `--height`, so a capture can name all of them in any order.
/// The height comes from the scenario's own bar count unless `--height` is
/// given, which is what makes a capture reproducible.
///
/// Under a test runner the argument list belongs to the runner, so the parser
/// is tested directly and `main` uses its defaults. That keeps `main()`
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

    // Stage the self-binary payload set the same way the syncing examples do,
    // so this screen stays reproducible on a host with no cross toolchain.
    let preflight = {
        let _env_lock = mediapm::example_isolation::lock_process_env();
        mediapm_example_support::platform_binaries::ensure_self_binaries(
            &roots.cache_root,
            mediapm_example_support::platform_binaries::PreflightOptions::from_flag(
                args.no_cross_build,
            ),
        )
        .expect("stage platform binaries")
    };
    mediapm_example_support::platform_binaries::print_preflight_report(&preflight);

    let scenario = tool_sync::scenario(args.scenario.unwrap_or(ScenarioName::Baseline));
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
    use mediapm_utils::progress::strip_ansi;

    use super::main;
    use super::scenarios::ScenarioName;
    use super::scenarios::assert_every_scenario_transcript_matches;
    use super::scenarios::split_scenario_flag;
    use super::support::ScreenConfig;
    use super::support::{
        DEFAULT_HEIGHT, DEFAULT_WIDTH, assert_every_transcript_matches,
        assert_narrow_rows_carry_a_label_or_a_count, assert_no_row_wraps_over_sweep_widths,
        assert_one_space_around_every_bar_over_sweep_widths, parse_screen_config,
    };
    use super::tool_sync::{SCENARIOS, render_states_formatted, scenario};

    /// The tool-sync screen at every scenario and width a transcript names.
    ///
    /// Both come from the files in `examples/fixtures/mediapm_progress_tool_sync/`,
    /// so this test has no list of its own to fall out of date. A file that does
    /// not parse as a transcript name fails the test rather than going unread,
    /// and a new file is covered without touching this file. The scenario is read
    /// out of the name as well as the width, so a transcript captured in one
    /// scenario cannot pass against another.
    ///
    /// Every column is compared exactly except the spinner column, which is compared
    /// against the set of configured glyphs: which glyph a row shows at the end of a run
    /// follows the wall-clock spacing between its draws, so pinning it would record the
    /// machine that captured the transcript rather than the layout it shows.
    #[test]
    fn tool_sync_screen_matches_every_committed_transcript() {
        assert_every_scenario_transcript_matches(
            "mediapm_progress_tool_sync",
            "tool-sync",
            |name, width| scenario(name).render_at(width),
        );
    }

    /// The baseline transcripts keep the names they were captured with.
    ///
    /// They were written before the axis existed, and the width-only matcher reads
    /// a name with no scenario segment as the baseline, so they stay where they
    /// are. Between the two matchers every file in the directory is claimed once:
    /// this one takes the names without a scenario segment, and the one above
    /// takes the rest.
    ///
    /// Every column is compared exactly except the spinner column, which is compared
    /// against the set of configured glyphs: which glyph a row shows at the end of a run
    /// follows the wall-clock spacing between its draws, so pinning it would record the
    /// machine that captured the transcript rather than the layout it shows.
    #[test]
    fn the_baseline_transcripts_still_match_the_width_only_matcher() {
        assert_every_transcript_matches(
            "mediapm_progress_tool_sync",
            "tool-sync",
            scenario(ScenarioName::Baseline).height(),
            |config| scenario(ScenarioName::Baseline).render(config),
        );
    }

    /// No width wraps a row, in any of the three scenarios.
    ///
    /// The prefix is the field that gives way: the version shortens, then the
    /// tally, then the phase tag, then the label. The `states` scenario is where
    /// that has the most work, because its versions are wider than any committed
    /// transcript, so every width shaves them.
    ///
    /// It asserts nothing about the bar beyond the one-cell minimum it always
    /// keeps. The sweep below asks what survives a narrow width: that a row
    /// still says something.
    #[test]
    fn tool_sync_screen_never_wraps_a_row() {
        for scenario in SCENARIOS {
            let height = scenario.height();
            let name = format!("tool sync {}", scenario.name());
            let render = |config: ScreenConfig| {
                strip_ansi(&scenario.render(ScreenConfig { width: config.width, height }))
            };
            assert_no_row_wraps_over_sweep_widths(&name, &render);
            assert_one_space_around_every_bar_over_sweep_widths(&name, &render);
        }
    }

    /// Once a width is readable on a scenario, every wider width is too.
    ///
    /// The sweep beside this one only asks that a row fits. This asks that it has
    /// something on it, which is the property a fit can be satisfied by breaking.
    /// The bar keeps its one-cell minimum, so the row is carried by its label
    /// and its tally, and by its timing when it has neither;
    /// a scenario whose rows go empty again after a readable width is losing
    /// information it had.
    #[test]
    fn tool_sync_screen_rows_never_go_empty() {
        for scenario in SCENARIOS {
            let height = scenario.height();
            let name = format!("tool sync {}", scenario.name());
            assert_narrow_rows_carry_a_label_or_a_count(&name, |config| {
                strip_ansi(&scenario.render(ScreenConfig { width: config.width, height }))
            });
        }
    }

    /// An absent `--height` means the scenario's own height, and an explicit one
    /// is the caller's to choose.
    ///
    /// The shared parser derives the height from the selected scenario rather
    /// than pinning every screen to the suite default.
    #[test]
    fn only_an_explicit_height_overrides_the_derived_one() {
        let dense = scenario(ScenarioName::Dense);
        let without = super::support::cli::ProgressArgs::try_parse_from([
            "mediapm_progress_tool_sync",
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
            "mediapm_progress_tool_sync",
            "--height",
            "40",
        ])
        .expect("an explicit height must parse");
        let sized = super::support::cli::screen_config(&with, &dense);
        assert_eq!(sized.height, 40);
        assert!(super::support::cli::height_was_asked_for(&with));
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

    /// A rejected argument must name what was wrong, because the example is read
    /// by people who typed the command by hand.
    #[test]
    fn a_rejected_argument_names_what_was_wrong() {
        assert_eq!(reject(&["--width"]), "--width needs a value");
        assert_eq!(reject(&["--width", "wide"]), "--width needs a whole number, got \"wide\"");
        assert_eq!(reject(&["--width", "0"]), "--width must be between 8 and 500, got 0");
        assert_eq!(reject(&["--width", "100000"]), "--width must be between 8 and 500, got 100000");
        assert_eq!(reject(&["--height", "1"]), "--height must be between 2 and 200, got 1");
        assert_eq!(
            reject(&["--rows", "3"]),
            "unexpected argument \"--rows\"; expected --width or --height"
        );
    }

    /// A rejected scenario names the ones that exist, and does not fall back.
    ///
    /// The person who typed `--scenario wide` has to pick the right one, so the
    /// message lists all three rather than saying the value is unknown. Answering
    /// with a default screen instead would hand back a render nobody asked for and
    /// leave the mistake to be found in a transcript months later.
    #[test]
    fn a_rejected_scenario_names_the_scenarios_that_exist() {
        assert_eq!(
            reject(&["--scenario", "wide"]),
            "--scenario must be one of baseline, dense, states, got \"wide\""
        );
        assert_eq!(reject(&["--scenario"]), "--scenario needs a value");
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

    /// A warned tool row wore the done style's green fill. These two rows pin
    /// the palette on screen A: warning yellow, failure red, both with the
    /// exact text the states scenario draws.
    #[test]
    fn states_warning_and_failure_rows_have_their_palette() {
        let was_enabled = console::colors_enabled();
        console::set_colors_enabled(true);
        let scenario = scenario(ScenarioName::States);
        let grid = render_states_formatted(ScreenConfig { width: 100, height: scenario.height() });
        console::set_colors_enabled(was_enabled);
        let rows: Vec<&str> = grid.lines().collect();
        assert_eq!(
            rows[6],
            concat!(
                "·                 \x1b[33m[W]\x1b[m sd v1.10.0 [res] 1/1 ",
                "\x1b[33m█████████████████████████████████\x1b[m \x1b[33m1/1\x1b[m 0s                 \x1b[m"
            )
        );
        assert_eq!(
            rows[7],
            concat!(
                "·                 \x1b[31m[F]\x1b[m sd v1.10.0 [fch] 0/1 ",
                "░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ \x1b[31m0/1\x1b[m 0s                 \x1b[m"
            )
        );
    }

    /// `examples-and-demos.instructions.md` requires this test to call
    /// `super::main()` literally, so it does. `main()` reads best-effort flags and
    /// falls back to the defaults when the argument list belongs to the test
    /// runner.
    #[test]
    fn main_is_exercised() {
        main();
    }

    /// One parser must accept the shared flags and the screen flags together,
    /// whatever their order, so a capture names every knob in one command.
    #[test]
    fn progress_parser_reads_shared_and_screen_flags() {
        let args = super::support::cli::ProgressArgs::try_parse_from([
            "mediapm_progress_tool_sync",
            "--keep",
            "--workspace-root",
            "/tmp/tool-sync-workspace",
            "--cache-root",
            "/tmp/tool-sync-cache",
            "--auth-file",
            "/tmp/tool-sync-auth.json",
            "--scenario",
            "dense",
            "--width",
            "50",
            "--height",
            "40",
            "--no-cross-build",
        ])
        .expect("shared and screen flags must parse in one parser");
        assert_eq!(args.scenario, Some(ScenarioName::Dense));
        assert_eq!(args.width, Some(50));
        assert_eq!(args.height, Some(40));
        assert!(args.no_cross_build, "--no-cross-build must reach the preflight");
        assert!(args.example.keep, "--keep must reach the roots helper");
        assert_eq!(
            args.example.workspace_root,
            Some(std::path::PathBuf::from("/tmp/tool-sync-workspace"))
        );
        assert_eq!(args.example.cache_root, Some(std::path::PathBuf::from("/tmp/tool-sync-cache")));
        assert_eq!(
            args.example.auth_file,
            Some(std::path::PathBuf::from("/tmp/tool-sync-auth.json"))
        );
    }
}

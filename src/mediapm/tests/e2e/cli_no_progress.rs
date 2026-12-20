//! End-to-end coverage for the `--no-progress` CLI flag.
//!
//! The two unit tests in `src/mediapm/src/service.rs` cover terminal
//! selection: `no_progress_selects_an_inert_terminal` proves the flag picks an
//! inert terminal, and `injected_terminal_is_used_as_given` proves the
//! selection helper is not simply always-inert. Neither one runs the binary,
//! so neither can catch the flag failing to survive the trip from the command
//! line into the sync, a phase that ignores it, or a terminal that leaks a
//! frame through a path the flag does not reach. Reading what the real binary
//! wrote to stderr is what closes that gap.
//!
//! Non-vacuity is the difficulty here. A subprocess's stderr is a pipe rather
//! than a TTY, so one might expect indicatif to hide bars on its own and let
//! "no frame on stderr" pass for the wrong reason. It does not hide them:
//! this crate builds its default draw target with
//! `ProgressDrawTarget::term_like(..)`, and that target kind skips the
//! `is_term` check `ProgressDrawTarget::stderr()` applies, while `console::Term`
//! writes the bytes to fd 2 either way. A piped run without the flag really
//! does paint. `sync_draws_a_frame_on_stderr_when_progress_is_allowed` pins
//! that control run, so the empty stderr of the suppressed run reads as "the
//! flag worked" rather than "nothing drew".

use std::path::Path;

use super::subprocess::{AUTH_SENTINEL_SECRETS, SEEDED_AUTH_BANNER, run_sync, seed_auth_file};

/// A V2 document with no media, no hierarchy and no tools. A sync over it
/// still walks all three phases, so all three are phases that would draw,
/// and with no tools to provision it performs no payload fetch and no
/// metadata lookup.
const MINIMAL_CONFIG: &str = "{ version = 2 }\n";

/// Step-line prefixes of the three-line post-sync report.
///
/// Matched with their column padding so a phase line (`tools synced`) cannot
/// stand in for a report line. All three appearing proves the run reached the
/// end of the pipeline rather than failing before the phases that would have
/// drawn.
const SYNC_REPORT_STEP_MARKERS: [&str; 3] =
    ["tools        added=", "workflow     executed=", "materialize  written="];

/// The line the workflow phase prints before it starts any workflow.
///
/// Only the root is known then: a run folder is named after the run writes
/// it, so the announcement must be the parent directory, never a child.
fn step_outputs_root_line(workspace: &Path) -> String {
    mediapm::output::render_step_outputs_root_line(&workspace.join(".mediapm").join("outputs"))
}

/// Creates an isolated workspace holding [`MINIMAL_CONFIG`].
///
/// The returned `ManagedTempDir` owns the tree; keep it bound for the whole test so
/// the workspace is removed on drop.
fn isolated_workspace() -> mediapm_utils::temp::ManagedTempDir {
    let workspace = mediapm_utils::temp::output_dir().expect("artifact dir");
    std::fs::write(workspace.path().join("mediapm.ncl"), MINIMAL_CONFIG)
        .expect("write minimal mediapm.ncl");
    workspace
}

/// True when `stream` carries a drawn progress frame.
///
/// The renderer is the only writer of block-fill and braille-spinner
/// characters: bar fills use `█` (`U+2588`) and `░` (`U+2591`), and every row
/// leads with a spinner drawn from the braille block (`U+2800..=U+28FF`).
/// Result lines, warnings and hints use other glyphs (`✓`, `–`, `Δ`, `✗`,
/// `→`), so keying on this character class measures a drawn frame without a
/// styled warning being mistaken for one.
fn stream_carries_drawn_frame(stream: &str) -> bool {
    stream
        .chars()
        .any(|c| matches!(c, '\u{2588}' | '\u{2591}') || ('\u{2800}'..='\u{28ff}').contains(&c))
}

/// True when `stream` carries a Rust panic marker.
fn stream_carries_panic(stream: &str) -> bool {
    stream.contains("panicked") || stream.contains("RUST_BACKTRACE")
}

/// A real `mediapm sync --no-progress` run paints no frame to stderr.
///
/// This is the end-to-end half of the `--no-progress` contract. It runs the
/// built binary against an isolated workspace and reads the bytes the process
/// wrote to fd 2. The unit tests stop at terminal selection inside the
/// library; only running the binary shows that the flag survives argument
/// parsing and reaches every phase of the sync.
///
/// The assertion is that no frame was drawn, measured by the renderer's own
/// glyph class rather than by the absence of one label string. The run is
/// non-vacuous because the same binary over the same config with the flag
/// omitted does paint; see
/// `sync_draws_a_frame_on_stderr_when_progress_is_allowed`.
#[test]
fn sync_draws_no_frame_on_stderr_with_no_progress() {
    let workspace = isolated_workspace();
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = run_sync(workspace.path(), cache_home.path(), true);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(output.status.success(), "sync --no-progress must succeed, stderr:\n{stderr}");
    assert!(
        SYNC_REPORT_STEP_MARKERS.iter().all(|marker| stdout.contains(marker)),
        "the sync must reach its three-line report, so the phases that would have drawn all ran; stdout:\n{stdout}"
    );
    assert!(
        !stdout.contains("Auth:"),
        "logged out means the banner is silent, not a 'none' line; stdout:\n{stdout}"
    );
    let root_line = step_outputs_root_line(workspace.path());
    let root_at = stdout
        .find(&root_line)
        .unwrap_or_else(|| panic!("--no-progress must still announce the root; stdout:\n{stdout}"));
    let report_at =
        stdout.find("workflow     executed=").expect("the workflow report line was asserted above");
    // This minimal config manages no workflow, so the only workflow-phase line
    // is the end-of-phase report: the assertion proves the root precedes that
    // report. The conductor integration test
    // (`run_announces_the_step_outputs_root_before_the_workflow_line`) proves
    // the stronger ordering against a real workflow's first step.
    assert!(
        root_at < report_at,
        "the root must be announced before the workflow phase reports; stdout:\n{stdout}"
    );
    assert!(
        !stream_carries_drawn_frame(&stderr),
        "--no-progress must leave no drawn frame on stderr, got:\n{stderr}"
    );
    assert!(
        !stream_carries_panic(&stderr) && !stream_carries_panic(&stdout),
        "no panic may appear in the captured streams; stderr:\n{stderr}\nstdout:\n{stdout}"
    );
}

/// A seeded auth file is announced at the very start, in a fixed order, with
/// progress on and off, and never by secret.
///
/// The banner is printed before any progress screen exists, so it must reach
/// stdout in both modes and precede the end-of-run report. Reading the real
/// binary's stdout is what proves the call site resolves the effective auth
/// path and that `--no-progress` does not gate it.
#[test]
fn sync_announces_auth_in_use_before_the_report_in_both_progress_modes() {
    let workspace = isolated_workspace();
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");
    seed_auth_file(workspace.path());

    let mut banners = Vec::new();
    for no_progress in [true, false] {
        let output = run_sync(workspace.path(), cache_home.path(), no_progress);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "sync must succeed (no_progress={no_progress}), stderr:\n{stderr}"
        );
        assert!(
            stdout.starts_with(SEEDED_AUTH_BANNER[0]),
            "the first banner line is the first stdout content \
             (no_progress={no_progress}); stdout:\n{stdout}"
        );
        let report_at = stdout
            .find(SYNC_REPORT_STEP_MARKERS[0])
            .unwrap_or_else(|| panic!("the report must still run; stdout:\n{stdout}"));
        let mut previous = 0;
        for line in SEEDED_AUTH_BANNER {
            let at = stdout.find(line).unwrap_or_else(|| {
                panic!(
                    "missing banner line {line:?} (no_progress={no_progress}); stdout:\n{stdout}"
                )
            });
            assert!(
                at < report_at,
                "the banner precedes the report: {line:?} at {at}, report at {report_at}; \
                 stdout:\n{stdout}"
            );
            assert!(
                at >= previous,
                "banner order is GitHub, MusicBrainz, AcoustID; {line:?} came out of order; \
                 stdout:\n{stdout}"
            );
            previous = at;
        }
        let last = SEEDED_AUTH_BANNER[SEEDED_AUTH_BANNER.len() - 1];
        let banner_end =
            stdout.find(last).expect("the last banner line was located above") + last.len();
        banners.push(stdout[..banner_end].to_string());
        for secret in AUTH_SENTINEL_SECRETS {
            assert!(!stdout.contains(secret), "the banner leaked {secret}; stdout:\n{stdout}");
            assert!(!stderr.contains(secret), "a stream leaked {secret}; stderr:\n{stderr}");
        }
    }
    assert_eq!(banners[0], banners[1], "progress on and off must render identical banner text");
}

/// The control run: the same binary and config without `--no-progress` does
/// paint a frame to the same piped stderr.
///
/// This is what keeps the suppressed run meaningful. A test that only asserted
/// "no frame without the flag" would also pass if the sync had stopped drawing
/// altogether, or if the process never reached a progress screen. Here the
/// identical invocation minus the flag produces a frame, so the flag is the
/// only thing that can account for the empty stderr in
/// `sync_draws_no_frame_on_stderr_with_no_progress`.
#[test]
fn sync_draws_a_frame_on_stderr_when_progress_is_allowed() {
    let workspace = isolated_workspace();
    let cache_home = mediapm_utils::temp::cache_dir().expect("cache dir");

    let output = run_sync(workspace.path(), cache_home.path(), false);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(output.status.success(), "sync must succeed, stderr:\n{stderr}");
    assert!(
        stdout.contains(&step_outputs_root_line(workspace.path())),
        "the same root announcement appears with progress on: the line is not tied to \
         --no-progress; stdout:\n{stdout}"
    );
    assert!(
        stream_carries_drawn_frame(&stderr),
        "this control run must paint a frame on a piped stderr; if it does not, \
         the suppressed run proves nothing, because the draw path is already \
         inert without the flag. stderr:\n{stderr}"
    );
}

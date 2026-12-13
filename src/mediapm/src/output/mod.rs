//! CLI-friendly output formatting for sync summaries, progress bars, and
//! diagnostic messages.
//!
//! # Submodules
//!
//! * [`progress`] — progress bars with [`ProgressScreen`]
//!
//! Result-line primitives (`StatusIcon`, `print_result`, `format_result_line`, etc.)
//! are centralized in `mediapm_utils::report` and re-exported here for backward
//! compatibility with existing `crate::output::*` import paths.
//!
//! The whole-run summary rules live here too, in [`sync_outcome`] and
//! [`sync_summary_icon`] for a library [`crate::SyncSummary`] and in
//! [`tool_sync_outcome`] and [`tool_sync_icon`] for a
//! [`crate::ToolsSyncSummary`], because the CLI has to read a summary and
//! library code is the only place both of them can reach.

pub mod observer;
pub mod progress;

pub use mediapm_utils::report::{
    StatusIcon, format_duration, format_result_line, print_error, print_heading, print_hint,
    print_result, print_status_report, print_warning,
};
pub use progress::{
    DimensionSource, ProgressBarApi, ProgressBarHandle, ProgressScreen, ProgressScreenApi,
    ProgressTerminal, TestDimensionSource, TestTimeSource,
};

use crate::{MaterializeStep, SyncStep, SyncSummary, ToolsStep, ToolsSyncSummary, WorkflowStep};
use console::style;
use std::fmt::Write;

/// How a finished sync amounts to something for a caller.
///
/// Three states, because the counters say three different things. A binary
/// that cannot tell them apart cannot be scripted against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncOutcome {
    /// The library holds what the config asked for. An entry that was already
    /// correct lands here: there was nothing to write, so there is nothing to
    /// report either.
    Clean,
    /// The run left the library correct and said something worth reading.
    Warning,
    /// The library is short of what the config asked for.
    Error,
}

/// The one rule that reads a [`SyncSummary`] and says how the run went.
///
/// Everything downstream reads this: [`sync_summary_icon`] turns it into the
/// whole-run icon, and `sync_exit_status` in `src/mediapm/src/main.rs` turns it
/// into the process status. Neither derives its own answer from the counters,
/// because two rules over the same fields drift apart.
///
/// A failed workflow step is [`SyncOutcome::Error`]. It used to be a warning on
/// the grounds that the paths the step owns may still have materialized. That
/// is the claim that does not hold: those paths are materialized from what the
/// failing step was supposed to produce, so a step that failed and paths that
/// materialized cannot both be true of the same entry. The media is not on
/// disk, and a green run tells a pipeline the opposite.
///
/// A normal skip is [`SyncOutcome::Clean`]. The output was already right, by
/// whatever the relationship between it and its CAS object can prove: the same
/// inode for a hardlink, the named path for a symlink, and a length then a hash
/// for a reflink or a copy. So the run had nothing to write and nothing to
/// apologize for.
#[must_use]
pub fn sync_outcome(summary: &SyncSummary) -> SyncOutcome {
    if summary.materialize.missing > 0 || summary.workflow.failed > 0 {
        SyncOutcome::Error
    } else if !summary.warnings.is_empty() {
        SyncOutcome::Warning
    } else {
        SyncOutcome::Clean
    }
}

/// True when a sync left the library incomplete.
///
/// An incomplete library outranks every count, so this is what both the
/// summary line and the exit status read. It is [`SyncOutcome::Error`] spelled
/// as a predicate, kept for callers that want the question without the
/// three-way answer.
#[must_use]
pub fn sync_summary_is_incomplete(summary: &SyncSummary) -> bool {
    sync_outcome(summary) == SyncOutcome::Error
}

/// Icon for the whole run, folding the counters into one status.
///
/// The printed report does not use this: it gives each step its own glyph
/// ([`tools_step_icon`], [`workflow_step_icon`], [`materialize_step_icon`]), so
/// a failed workflow cannot hide behind a clean tool pass. This is the
/// single-icon answer for callers that need the run's overall state.
///
/// An incomplete library outranks the counts, so it is [`StatusIcon::Error`]
/// even when every entry the run did handle was written. A warning-only run is
/// [`StatusIcon::Warning`]. A clean run is [`StatusIcon::Success`] when it did
/// some work and [`StatusIcon::NoChange`] when it did not, which is the
/// normal skip: the library was already right and still is.
#[must_use]
pub fn sync_summary_icon(summary: &SyncSummary) -> StatusIcon {
    match sync_outcome(summary) {
        SyncOutcome::Error => StatusIcon::Error,
        SyncOutcome::Warning => StatusIcon::Warning,
        SyncOutcome::Clean if summary.workflow.executed > 0 || summary.materialize.paths > 0 => {
            StatusIcon::Success
        }
        SyncOutcome::Clean => StatusIcon::NoChange,
    }
}

/// Icon for the tool step line of the sync report.
///
/// A pass that deployed, pruned, or removed something is done. A pass where
/// every tool was already recorded is nothing to do, whichever count that
/// landed in: `unchanged` is a clean no-op, not a change.
#[must_use]
pub fn tools_step_icon(step: &ToolsStep) -> StatusIcon {
    if step.added > 0 || step.updated > 0 || step.pruned > 0 || step.removed > 0 {
        StatusIcon::Success
    } else {
        StatusIcon::NoChange
    }
}

/// Icon for the workflow step line of the sync report.
///
/// A failed step is an error: the media that step was to produce is missing
/// from the library, and the whole-run summary and the exit status agree. A
/// run that executed and cached nothing had nothing to do; `blocked` alone
/// does not make the line an error, because a blocked step only follows a
/// failed one, which already decides it.
#[must_use]
pub fn workflow_step_icon(step: &WorkflowStep) -> StatusIcon {
    if step.failed > 0 {
        StatusIcon::Error
    } else if step.executed == 0 && step.cached == 0 {
        StatusIcon::NoChange
    } else {
        StatusIcon::Success
    }
}

/// Icon for the materialization step line of the sync report.
///
/// A missing path is a hierarchy entry the run could not produce, so the
/// library is short of it and the icon is an error however many other paths
/// landed. A skipped path is not a missing path: the file was already there
/// with the bytes the run resolved, so it says nothing about how the run went
/// and is left out of the icon.
#[must_use]
pub fn materialize_step_icon(step: &MaterializeStep) -> StatusIcon {
    if step.missing > 0 {
        StatusIcon::Error
    } else if step.paths > 0 || step.removed > 0 {
        StatusIcon::Success
    } else {
        StatusIcon::NoChange
    }
}

/// How a finished tool sync amounts to something for a caller.
///
/// Two states, and the missing third is the rule. A tool that failed to
/// provision leaves every other tool in the run registered, and running the
/// command again retries the failed one, so the run broke nothing and there is
/// no error state to reach for. A tool sync that cannot run at all returns a
/// [`MediaPmError`](crate::MediaPmError) instead, and the CLI leaves through
/// the error path without consulting this answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolSyncOutcome {
    /// Every desired tool resolved and provisioned.
    Clean,
    /// At least one tool failed to provision. The rest are registered.
    Warning,
}

/// The rule that reads a [`ToolsSyncSummary`] and says how the tool sync went.
///
/// It sits beside [`sync_outcome`] so the two answers stay in one place. A
/// [`SyncSummary`] can be short a path and so has an error state; a
/// [`ToolsSyncSummary`] cannot, and saying so here is cheaper than letting a
/// caller discover it from an exit status.
///
/// The CLI's tool-sync exit status reads this function rather than
/// `summary.warnings`, so the summary line's icon and the process status cannot
/// come to different answers about the same run.
#[must_use]
pub fn tool_sync_outcome(summary: &ToolsSyncSummary) -> ToolSyncOutcome {
    if summary.warnings.is_empty() { ToolSyncOutcome::Clean } else { ToolSyncOutcome::Warning }
}

/// Icon for the `mediapm tool sync` summary line.
///
/// A tool that failed to provision turns the line yellow. The rest of the run
/// is registered, so this is not an error, and a green line would hide the one
/// tool the user still has to deal with.
#[must_use]
pub fn tool_sync_icon(summary: &ToolsSyncSummary) -> StatusIcon {
    match tool_sync_outcome(summary) {
        ToolSyncOutcome::Clean => StatusIcon::Success,
        ToolSyncOutcome::Warning => StatusIcon::Warning,
    }
}

/// Renders summary diagnostics: warnings first, then errors.
///
/// One renderer keeps the `Δ` and `✗` line shapes in one place, so every
/// summary printer that carries warnings or errors writes the same lines.
#[must_use]
pub fn render_summary_diagnostics(warnings: &[String], errors: &[String]) -> String {
    let mut rendered = String::new();
    for warning in warnings {
        writeln!(rendered, "  {} {warning}", style("\u{0394}").yellow())
            .expect("writing to a String cannot fail");
    }
    for error in errors {
        writeln!(rendered, "{} {error}", style("\u{2717}").red().bold())
            .expect("writing to a String cannot fail");
    }
    rendered
}

/// Prints summary diagnostics on stderr, with errors after warnings.
pub fn print_summary_diagnostics(warnings: &[String], errors: &[String]) {
    eprint!("{}", render_summary_diagnostics(warnings, errors));
}

/// Renders the diagnostics carried by a whole-run sync summary.
#[must_use]
pub fn render_sync_summary(summary: &SyncSummary) -> String {
    render_summary_diagnostics(&summary.warnings, &[])
}

/// Width of the step label column.
///
/// Every label is padded to the longest one, so the counters of the three lines
/// start at one column. The longest label is the source of the width; no
/// hand-counted number can drift from it.
const STEP_LABEL_WIDTH: usize = "materialize".len();

/// Renders one step line: icon, padded label, then every counter as `k=v`.
fn render_step_line(icon: StatusIcon, label: &str, counters: &[(&str, usize)]) -> String {
    let mut line = format!("{} {label:<STEP_LABEL_WIDTH$}", icon.styled_glyph());
    for (index, (name, value)) in counters.iter().enumerate() {
        line.push_str(if index == 0 { "  " } else { " " });
        write!(line, "{name}={value}").expect("writing to a String cannot fail");
    }
    line.push('\n');
    line
}

/// Renders one step's line, or the skipped line when `--only` excluded it.
///
/// `selected` is the summary's selection, where empty means every step.
fn render_step(
    step: SyncStep,
    selected: &[SyncStep],
    icon: StatusIcon,
    label: &str,
    counters: &[(&str, usize)],
) -> String {
    if step.is_selected(selected) {
        render_step_line(icon, label, counters)
    } else {
        render_skipped_step_line(label)
    }
}

/// Renders a step `--only` excluded: the no-change glyph, the label, and no
/// counters.
///
/// This is the one exception to every counter being rendered. Nothing ran, so
/// every counter would read zero, and a row of zeros would claim the step ran
/// and found nothing to do.
fn render_skipped_step_line(label: &str) -> String {
    format!("{} {label}  skipped\n", StatusIcon::NoChange.styled_glyph())
}

/// Renders the whole-run sync report: one line per step, every counter shown
/// for the steps that ran.
///
/// All counters are rendered even at zero, so the shape of the report does not
/// depend on the run's counts. The one exception is a step `--only` excluded:
/// it prints `- <step>  skipped` with no counters, because nothing ran. The
/// glyph of each line is its step's icon rule, not one icon for the whole run: a
/// failed workflow and a clean tool pass must not share a glyph. A warning-only
/// run shows no whole-run `Δ` glyph on the report: the step icons are only
/// success, no-change, or error, and each warning appears on its own `Δ` line
/// below the report.
#[must_use]
pub fn render_sync_report(summary: &SyncSummary) -> String {
    let selected = &summary.steps;
    let tools = &summary.tools;
    let workflow = &summary.workflow;
    let materialize = &summary.materialize;
    let mut rendered = String::new();
    rendered.push_str(&render_step(
        SyncStep::Tools,
        selected,
        tools_step_icon(tools),
        "tools",
        &[
            ("added", tools.added),
            ("updated", tools.updated),
            ("pruned", tools.pruned),
            ("removed", tools.removed),
            ("unchanged", tools.unchanged),
        ],
    ));
    rendered.push_str(&render_step(
        SyncStep::Workflow,
        selected,
        workflow_step_icon(workflow),
        "workflow",
        &[
            ("executed", workflow.executed),
            ("cached", workflow.cached),
            ("failed", workflow.failed),
            ("blocked", workflow.blocked),
        ],
    ));
    rendered.push_str(&render_step(
        SyncStep::Materialize,
        selected,
        materialize_step_icon(materialize),
        "materialize",
        &[
            ("paths", materialize.paths),
            ("skipped", materialize.skipped),
            ("removed", materialize.removed),
            ("missing", materialize.missing),
            ("removed_empty", materialize.removed_empty),
        ],
    ));
    // An authenticated run names the account once, below the step lines. It is
    // a notice, not a warning: it never colours the run or the exit status.
    if let Some(account) = &summary.github_account {
        writeln!(rendered, "  {} GitHub account: {account}", style("\u{2192}").cyan().bold())
            .expect("writing to a String cannot fail");
    }
    rendered
}

/// Prints the sync report and then its diagnostics.
///
/// The three step lines go to stdout; the `Δ` and `✗` lines go to stderr
/// through [`print_summary_diagnostics`], so a caller redirecting the report
/// still sees its notices.
pub fn print_sync_summary(summary: &SyncSummary) {
    print!("{}", render_sync_report(summary));
    print_summary_diagnostics(&summary.warnings, &[]);
}

#[cfg(test)]
mod tests {
    use crate::{SyncSummary, ToolsStep, WorkflowStep, output::render_sync_report};

    /// The whole-run report is one line per step, every counter shown, and no
    /// closing `sync complete` line.
    ///
    /// The counters are always rendered, zero included, so a reader of the
    /// persisted report never has to guess whether an absent field was zero or
    /// not collected. The glyphs are the ones each phase already used: tools
    /// with a change is done, and a step with nothing to do is the dash.
    #[test]
    fn sync_report_renders_one_line_per_step() {
        let summary = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            tools: ToolsStep { added: 2, updated: 0, pruned: 1, removed: 0, unchanged: 6 },
            ..SyncSummary::default()
        };

        let rendered = render_sync_report(&summary);

        assert_eq!(
            rendered,
            concat!(
                "\u{2713} tools        added=2 updated=0 pruned=1 removed=0 unchanged=6\n",
                "\u{2013} workflow     executed=0 cached=0 failed=0 blocked=0\n",
                "\u{2013} materialize  paths=0 skipped=0 removed=0 missing=0 removed_empty=0\n",
            ),
            "the report is three aligned lines with every counter"
        );
        assert!(
            !rendered.contains("sync complete"),
            "the closing line is gone; the three step lines are the report: {rendered}"
        );
    }

    /// An authenticated run names the stored account once, and an anonymous
    /// run says nothing about it.
    #[test]
    fn sync_report_names_the_github_account_only_when_authenticated() {
        let anonymous = SyncSummary::default();
        assert!(
            !render_sync_report(&anonymous).contains("GitHub account"),
            "an anonymous run must not name an account"
        );

        let authenticated =
            SyncSummary { github_account: Some("octocat".to_string()), ..SyncSummary::default() };
        let rendered = render_sync_report(&authenticated);
        assert_eq!(rendered.matches("GitHub account: octocat").count(), 1);
        assert!(rendered.ends_with("  \u{2192} GitHub account: octocat\n"), "{rendered}");
    }

    /// This test is a compile gate. It exists so that a rename of either field
    /// that leaves a reader behind fails to build, and the two assertions below
    /// only restate the literals assigned here.
    #[test]
    fn cached_steps_is_named_for_what_it_counts() {
        let summary = SyncSummary {
            workflow: WorkflowStep { cached: 1, executed: 2, ..WorkflowStep::default() },
            ..SyncSummary::default()
        };
        assert_eq!(summary.workflow.cached, 1, "the field is the conductor's cache-hit step count");
        assert_eq!(summary.workflow.executed, 2);
    }

    /// A step `--only` excluded renders as a skipped line with no counters,
    /// while the steps that ran keep their full counter lines.
    ///
    /// This is the one exception to "every counter is rendered": nothing ran,
    /// so every counter would read zero, and a zero line would claim the step
    /// ran and found nothing to do.
    #[test]
    fn sync_report_marks_excluded_steps_as_skipped() {
        let summary = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            steps: vec![crate::SyncStep::Workflow],
            workflow: WorkflowStep { executed: 2, cached: 1, failed: 0, blocked: 0 },
            ..SyncSummary::default()
        };

        assert_eq!(
            render_sync_report(&summary),
            concat!(
                "\u{2013} tools  skipped\n",
                "\u{2713} workflow     executed=2 cached=1 failed=0 blocked=0\n",
                "\u{2013} materialize  skipped\n",
            ),
            "only the selected step carries counters"
        );
    }
}

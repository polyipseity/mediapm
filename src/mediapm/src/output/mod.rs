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

/// One `name=value` counter on a summary line.
///
/// The name is the display bucket a reader greps for, and the number is what
/// the step reached for that bucket. Counters are ordered: the line keeps the
/// order the step's mapping returns.
pub type SummaryCounter = (&'static str, usize);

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
/// A pass that deployed, retired, or removed something is done. A pass where
/// every tool was already recorded is nothing to do, whichever count that
/// landed in: `unchanged` is a clean no-op, not a change. A pruned entry is
/// work even on its own: the line hides `pruned` because pruning is the
/// retirement half of an update, but a prune-only pass still changed the
/// library, so it is not the no-change glyph.
#[must_use]
pub fn tools_step_icon(step: &ToolsStep) -> StatusIcon {
    if step.added > 0 || step.updated > 0 || step.removed > 0 || step.pruned > 0 {
        StatusIcon::Success
    } else {
        StatusIcon::NoChange
    }
}

/// Icon for the workflow step line of the sync report.
///
/// A failed step is an error: the media that step was to produce is missing
/// from the library, and the whole-run summary and the exit status agree. A
/// cached step did not run, so a run that only served the cache is no change:
/// nothing was executed and the library is exactly as it was. The `cached`
/// counter still says how much the cache answered. `blocked` alone does not
/// make the line an error, because a blocked step only follows a failed one,
/// which already decides it.
#[must_use]
pub fn workflow_step_icon(step: &WorkflowStep) -> StatusIcon {
    if step.failed > 0 {
        StatusIcon::Error
    } else if step.executed > 0 {
        StatusIcon::Success
    } else {
        StatusIcon::NoChange
    }
}

/// Icon for the materialization step line of the sync report.
///
/// A missing path is a hierarchy entry the run could not produce, so the
/// library is short of it and the icon is an error however many other paths
/// landed. A skipped path is not a missing path: the file was already there
/// with the bytes the run resolved, so it says nothing about how the run went
/// and is left out of the icon. An empty directory removed after stale-path
/// cleanup counts with the removal that emptied it.
#[must_use]
pub fn materialize_step_icon(step: &MaterializeStep) -> StatusIcon {
    if step.missing > 0 {
        StatusIcon::Error
    } else if step.paths > 0 || step.removed > 0 || step.removed_empty > 0 {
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

/// The four tool buckets, shared by the sync report's tools line and the
/// `mediapm tool sync` result line.
///
/// `pruned` is deliberately absent. A superseded entry is pruned as part of
/// updating its tool, so it is the same event as that update, not a fifth
/// outcome; showing it again would count one tool twice. The raw fields stay on
/// [`ToolsStep`] and [`ToolsSyncSummary`] for JSON and library consumers.
fn tool_buckets(
    added: usize,
    updated: usize,
    unchanged: usize,
    removed: usize,
) -> [SummaryCounter; 4] {
    [("added", added), ("updated", updated), ("unchanged", unchanged), ("removed", removed)]
}

/// The tools counters as the sync report displays them.
///
/// Display mapping for [`ToolsStep`]: `added`, `updated` (which absorbs
/// `pruned`), `unchanged`, `removed`.
#[must_use]
pub(crate) fn tools_step_counters(step: &ToolsStep) -> [SummaryCounter; 4] {
    tool_buckets(step.added, step.updated, step.unchanged, step.removed)
}

/// The tool counters as the `mediapm tool sync` result line displays them.
///
/// The same vocabulary as [`tools_step_counters`], so one command's summary
/// reads like the other's: `added`, `updated` (absorbing `pruned_tools`),
/// `unchanged`, `removed`.
#[must_use]
pub fn tool_sync_counters(summary: &ToolsSyncSummary) -> [SummaryCounter; 4] {
    tool_buckets(
        summary.added_tools,
        summary.updated_tools,
        summary.unchanged_tools,
        summary.removed_tools,
    )
}

/// The workflow counters as the sync report displays them.
///
/// Display mapping for [`WorkflowStep`]: `executed`, `cached`, `failed`. The
/// failure bucket is `failed + blocked`: a blocked step never ran because an
/// ancestor failed, so it is the same lost work partitioned once, and a
/// separate `blocked` column would print zero on every successful run.
#[must_use]
pub(crate) fn workflow_step_counters(step: &WorkflowStep) -> [SummaryCounter; 3] {
    [("executed", step.executed), ("cached", step.cached), ("failed", step.failed + step.blocked)]
}

/// The materialization counters as the sync report displays them.
///
/// Display mapping for [`MaterializeStep`]: `written` is `paths`, `unchanged`
/// is `skipped`, and `removed` is `removed + removed_empty`. An empty parent
/// directory is removed only because a stale path was, so it belongs to that
/// removal rather than a column of its own.
///
/// `missing` is not displayed: content the run cannot produce raises before a
/// summary exists. The field is still read by [`sync_outcome`] for the
/// reserved nonzero case, so dropping it from the line drops no rule.
#[must_use]
pub(crate) fn materialize_step_counters(step: &MaterializeStep) -> [SummaryCounter; 3] {
    [
        ("written", step.paths),
        ("unchanged", step.skipped),
        ("removed", step.removed + step.removed_empty),
    ]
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
/// Nothing ran, so no counter is rendered, not even the always-shown buckets:
/// every counter would read zero, and a row of zeros would claim the step ran
/// and found nothing to do.
fn render_skipped_step_line(label: &str) -> String {
    format!("{} {label}  skipped\n", StatusIcon::NoChange.styled_glyph())
}

/// Renders the whole-run sync report: one line per step, the compact outcome
/// buckets shown for the steps that ran.
///
/// The buckets are the ones [`tools_step_counters`], [`workflow_step_counters`],
/// and [`materialize_step_counters`] map the raw fields into; the raw fields
/// stay on [`SyncSummary`] for JSON and library consumers. Every bucket is
/// rendered even at zero, so the shape of the report does not depend on the
/// run's counts. The one exception is a step `--only` excluded:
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
        &tools_step_counters(tools),
    ));
    rendered.push_str(&render_step(
        SyncStep::Workflow,
        selected,
        workflow_step_icon(workflow),
        "workflow",
        &workflow_step_counters(workflow),
    ));
    rendered.push_str(&render_step(
        SyncStep::Materialize,
        selected,
        materialize_step_icon(materialize),
        "materialize",
        &materialize_step_counters(materialize),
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
    use crate::{
        MaterializeStep, SyncSummary, ToolsStep, WorkflowStep,
        output::{materialize_step_icon, render_sync_report, tools_step_icon, workflow_step_icon},
    };
    use mediapm_utils::report::StatusIcon;

    /// The whole-run report is one line per step, every bucket shown, and no
    /// closing `sync complete` line.
    ///
    /// The buckets are always rendered, zero included, so a reader of the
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
                "\u{2713} tools        added=2 updated=0 unchanged=6 removed=0\n",
                "\u{2013} workflow     executed=0 cached=0 failed=0\n",
                "\u{2013} materialize  written=0 unchanged=0 removed=0\n",
            ),
            "the report is three aligned lines with every bucket"
        );
        assert!(
            !rendered.contains("sync complete"),
            "the closing line is gone; the three step lines are the report: {rendered}"
        );
    }

    /// A summary with nothing in it still renders all three lines at zero.
    ///
    /// The zero case is the one a reader sees on a fresh library, and it pins
    /// that a line's shape does not depend on its counts: every bucket is
    /// present, and every glyph is the no-change dash.
    #[test]
    fn sync_report_renders_a_zero_summary() {
        assert_eq!(
            render_sync_report(&SyncSummary::default()),
            concat!(
                "\u{2013} tools        added=0 updated=0 unchanged=0 removed=0\n",
                "\u{2013} workflow     executed=0 cached=0 failed=0\n",
                "\u{2013} materialize  written=0 unchanged=0 removed=0\n",
            ),
            "an empty summary is three zero lines, not an empty report"
        );
    }

    /// Pins the owner's preview for two consecutive syncs.
    ///
    /// The first sync does work: eight tools added, eighteen workflow steps
    /// executed, sixteen paths written, and every line is `✓`. The second sync
    /// finds all of it already right: eight tools unchanged, eighteen steps
    /// served from the cache, sixteen paths skipped, and every line is `–`.
    /// The cached workflow line is why the workflow glyph reads `executed` and
    /// not `cached`: nothing ran, so there is no change to claim.
    #[test]
    fn sync_report_pins_the_owner_preview() {
        let first = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            tools: ToolsStep { added: 8, ..ToolsStep::default() },
            workflow: WorkflowStep { executed: 18, ..WorkflowStep::default() },
            materialize: MaterializeStep { paths: 16, ..MaterializeStep::default() },
            ..SyncSummary::default()
        };
        assert_eq!(
            render_sync_report(&first),
            concat!(
                "\u{2713} tools        added=8 updated=0 unchanged=0 removed=0\n",
                "\u{2713} workflow     executed=18 cached=0 failed=0\n",
                "\u{2713} materialize  written=16 unchanged=0 removed=0\n",
            ),
            "a sync that did work shows success on every line"
        );

        let second = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            tools: ToolsStep { unchanged: 8, ..ToolsStep::default() },
            workflow: WorkflowStep { cached: 18, ..WorkflowStep::default() },
            materialize: MaterializeStep { skipped: 16, ..MaterializeStep::default() },
            ..SyncSummary::default()
        };
        assert_eq!(
            render_sync_report(&second),
            concat!(
                "\u{2013} tools        added=0 updated=0 unchanged=8 removed=0\n",
                "\u{2013} workflow     executed=0 cached=18 failed=0\n",
                "\u{2013} materialize  written=0 unchanged=16 removed=0\n",
            ),
            "a sync that changed nothing is the dash, cache hits included"
        );
    }

    /// Counters that are detail in the raw fields appear as one outcome each.
    ///
    /// `pruned` folds into the update that superseded the entry, `blocked`
    /// folds into the failure that stranded it, and `removed_empty` folds into
    /// the removal that emptied the directory. The icons agree with the folded
    /// buckets: an update is done, a failure is an error, a removal is done.
    #[test]
    fn sync_report_folds_detail_counters_into_their_outcome() {
        let summary = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            tools: ToolsStep { updated: 1, pruned: 2, ..ToolsStep::default() },
            workflow: WorkflowStep { failed: 1, blocked: 2, ..WorkflowStep::default() },
            materialize: MaterializeStep {
                removed: 1,
                removed_empty: 2,
                ..MaterializeStep::default()
            },
            ..SyncSummary::default()
        };

        assert_eq!(
            render_sync_report(&summary),
            concat!(
                "\u{2713} tools        added=0 updated=1 unchanged=0 removed=0\n",
                "\u{2717} workflow     executed=0 cached=0 failed=3\n",
                "\u{2713} materialize  written=0 unchanged=0 removed=3\n",
            ),
            "each folded bucket is one number and the glyphs follow them"
        );
        assert_eq!(tools_step_icon(&summary.tools), StatusIcon::Success);
        assert_eq!(workflow_step_icon(&summary.workflow), StatusIcon::Error);
        assert_eq!(materialize_step_icon(&summary.materialize), StatusIcon::Success);
    }

    /// A prune-only pass is work, while its line still hides `pruned`.
    ///
    /// Pruning retires entries, so the tools glyph is `✓` even when no update
    /// is shown beside it. The printed line keeps the four outcome buckets,
    /// `updated=0` included: the raw count is a detail of the retirement, not
    /// a fifth outcome.
    #[test]
    fn tools_step_icon_counts_a_prune_only_pass_as_work() {
        let summary = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            tools: ToolsStep { pruned: 2, ..ToolsStep::default() },
            ..SyncSummary::default()
        };

        assert_eq!(tools_step_icon(&summary.tools), StatusIcon::Success);
        let rendered = render_sync_report(&summary);
        assert!(
            rendered.starts_with("\u{2713} tools        added=0 updated=0 unchanged=0 removed=0\n"),
            "the prune-only line keeps the four buckets: {rendered}"
        );
        assert!(!rendered.contains("pruned="), "pruning has no column of its own: {rendered}");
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
    /// Nothing ran, so no counter is rendered: every counter would read zero,
    /// and a zero line would claim the step ran and found nothing to do.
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
                "\u{2713} workflow     executed=2 cached=1 failed=0\n",
                "\u{2013} materialize  skipped\n",
            ),
            "only the selected step carries counters"
        );
    }
}

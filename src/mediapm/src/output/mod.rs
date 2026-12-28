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
    StatusIcon, format_duration, format_note_line, format_report_block, format_result_line,
    print_error, print_heading, print_hint, print_result, print_warning,
};
pub use progress::{
    DimensionSource, ProgressBarApi, ProgressBarHandle, ProgressScreen, ProgressScreenApi,
    ProgressTerminal, TestDimensionSource, TestTimeSource,
};

use crate::auth::error::AuthError;
use crate::auth::service::{AuthReportEntry, AuthServiceId, AuthSessionState, normalize_account};
use crate::auth::store::{AuthFile, load_auth_file};
use crate::{MaterializeStep, SyncStep, SyncSummary, ToolsStep, ToolsSyncSummary, WorkflowStep};
use std::fmt::Write;
use std::path::Path;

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
    } else if !summary.warnings.is_empty() || !summary.conductor_warnings.is_empty() {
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
/// normal skip: the library was already right and still is. Work is any step's:
/// a tool bucket that changed (a prune is one), a workflow step that executed,
/// or a path that materialized, so a prune-only pass is `✓` here as it is on
/// the tools line.
#[must_use]
pub fn sync_summary_icon(summary: &SyncSummary) -> StatusIcon {
    match sync_outcome(summary) {
        SyncOutcome::Error => StatusIcon::Error,
        SyncOutcome::Warning => StatusIcon::Warning,
        SyncOutcome::Clean
            if tools_step_outcome(&summary.tools) == StepOutcome::Done
                || summary.workflow.executed > 0
                || summary.materialize.paths > 0 =>
        {
            StatusIcon::Success
        }
        SyncOutcome::Clean => StatusIcon::NoChange,
    }
}

/// The three meanings a step line's glyph carries.
///
/// Every step line in the sync report classifies into exactly one of these,
/// and [`StepOutcome::icon`] is the only glyph mapping. The meanings are the
/// ones a reader must be able to tell apart: the step changed the library, it
/// had nothing to do, or the library is short because of it. Shortfall
/// outranks the other two, because a step that wrote nine paths and missed one
/// is still a run that did not produce everything.
///
/// A warning is not an outcome. Warnings are `Δ` note lines below the report,
/// so no warning ever changes a step glyph; only a counted shortfall does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    /// The step did real work and succeeded: it changed the library.
    Done,
    /// There was nothing to do: every item was already right, or there were no
    /// items. A cache hit lands here: nothing ran.
    NoOp,
    /// The step left the library short of what the config asked for.
    Short,
}

impl StepOutcome {
    /// The glyph for this outcome: `✓`, `–`, or `✗`.
    #[must_use]
    pub fn icon(self) -> StatusIcon {
        match self {
            Self::Done => StatusIcon::Success,
            Self::NoOp => StatusIcon::NoChange,
            Self::Short => StatusIcon::Error,
        }
    }
}

/// The one classifier every step line reads: a count of work and a count of
/// shortfall.
///
/// Shortfall first, then work, then nothing. The order is the rule: a step
/// that both worked and fell short is short, because the missing part is what
/// a caller must act on, and a step with neither count is the no-op.
fn classify_step(work: usize, shortfall: usize) -> StepOutcome {
    if shortfall > 0 {
        StepOutcome::Short
    } else if work > 0 {
        StepOutcome::Done
    } else {
        StepOutcome::NoOp
    }
}

/// The tools step's outcome: a failed tool is shortfall, a deployment or
/// removal is work, and a pass where every tool was already recorded is a
/// no-op whichever bucket that landed in.
///
/// A pruned entry is work even on its own: the line hides `pruned` because
/// pruning is the retirement half of an update, but a prune-only pass still
/// changed the library.
#[must_use]
pub fn tools_step_outcome(step: &ToolsStep) -> StepOutcome {
    classify_step(step.added + step.updated + step.removed + step.pruned, step.failed)
}

/// Icon for the tool step line of the sync report: [`tools_step_outcome`].
#[must_use]
pub fn tools_step_icon(step: &ToolsStep) -> StatusIcon {
    tools_step_outcome(step).icon()
}

/// The workflow step's outcome: a failed or blocked step is shortfall, an
/// executed step is work, and a run that only served the cache is a no-op.
///
/// A cached step did not run, so it is not work: the `cached` counter says how
/// much the cache answered, not that anything changed. A blocked step never
/// ran because an ancestor failed, so its media was not produced either and it
/// counts with the failure.
#[must_use]
pub fn workflow_step_outcome(step: &WorkflowStep) -> StepOutcome {
    classify_step(step.executed, step.failed + step.blocked)
}

/// Icon for the workflow step line of the sync report:
/// [`workflow_step_outcome`].
#[must_use]
pub fn workflow_step_icon(step: &WorkflowStep) -> StatusIcon {
    workflow_step_outcome(step).icon()
}

/// The materialization step's outcome: a missing path is shortfall, a written
/// or removed path is work, and a skipped path is a no-op.
///
/// A skipped path is not a missing path: the file was already there with the
/// bytes the run resolved. An empty directory removed after stale-path cleanup
/// counts with the removal that emptied it.
#[must_use]
pub fn materialize_step_outcome(step: &MaterializeStep) -> StepOutcome {
    classify_step(step.paths + step.removed + step.removed_empty, step.missing)
}

/// Icon for the materialization step line of the sync report:
/// [`materialize_step_outcome`].
#[must_use]
pub fn materialize_step_icon(step: &MaterializeStep) -> StatusIcon {
    materialize_step_outcome(step).icon()
}

/// How a finished tool sync amounts to something for a caller.
///
/// Four states, read in one order: a counted tool failure is
/// [`Error`](ToolSyncOutcome::Error) because the library is short that tool, a
/// warning is [`Warning`](ToolSyncOutcome::Warning) because it is a notice, a
/// pass that changed nothing is [`NoOp`](ToolSyncOutcome::NoOp), and anything
/// else is [`Clean`](ToolSyncOutcome::Clean). Fail-fast aborts on the first
/// provisioning failure, so `Error` is only reachable once a summary can carry
/// a failed count; the branch exists so a failure is never read as a notice if
/// that changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolSyncOutcome {
    /// Every desired tool resolved and provisioned, with nothing to report.
    Clean,
    /// No tool changed and nothing failed: the pass found the library already
    /// right. The `mediapm tool sync` line shows the no-change glyph, as the
    /// sync report's tools line does for the same buckets.
    NoOp,
    /// No tool failed, but the pass reported notices. The rest are registered.
    Warning,
    /// At least one tool failed to provision. The rest are registered, but the
    /// library is short the failed one.
    Error,
}

/// The rule that reads a [`ToolsSyncSummary`] and says how the tool sync went.
///
/// It sits beside [`sync_outcome`] so the answers stay in one place, and it
/// reads the failed count before the warnings: a warning is a note, a failed
/// tool is shortfall, and the worse one wins. The no-op test is the same work
/// sum [`tools_step_outcome`] uses: a deployment, update, removal, or prune is
/// work, while an unchanged bucket is not. The CLI's tool-sync exit status
/// reads this function rather than `summary.warnings`, so the line's icon and
/// the process status cannot come to different answers about the same run.
#[must_use]
pub fn tool_sync_outcome(summary: &ToolsSyncSummary) -> ToolSyncOutcome {
    if summary.failed_tools > 0 {
        ToolSyncOutcome::Error
    } else if !summary.warnings.is_empty() {
        ToolSyncOutcome::Warning
    } else if summary.added_tools
        + summary.updated_tools
        + summary.removed_tools
        + summary.pruned_tools
        == 0
    {
        ToolSyncOutcome::NoOp
    } else {
        ToolSyncOutcome::Clean
    }
}

/// Icon for the `mediapm tool sync` summary line.
///
/// A counted tool failure is `✗`, the same shortfall glyph the sync report's
/// tools line shows. A pass with no change is `–`, matching that line's no-op
/// glyph. Warnings stay the yellow `Δ` state they had: this is the command's
/// own result line, not one of the sync report's step lines, and its warnings
/// are what the exit status reports.
#[must_use]
pub fn tool_sync_icon(summary: &ToolsSyncSummary) -> StatusIcon {
    match tool_sync_outcome(summary) {
        ToolSyncOutcome::Clean => StatusIcon::Success,
        ToolSyncOutcome::NoOp => StatusIcon::NoChange,
        ToolSyncOutcome::Warning => StatusIcon::Warning,
        ToolSyncOutcome::Error => StatusIcon::Error,
    }
}

/// Renders summary diagnostics: warnings first, then errors.
///
/// Delegates to [`mediapm_utils::report::render_diagnostics`], the one owner of
/// the `Δ` and `✗` line shapes, so every summary printer in every CLI writes the
/// same lines.
#[must_use]
pub fn render_summary_diagnostics(warnings: &[String], errors: &[String]) -> String {
    mediapm_utils::report::render_diagnostics(warnings, errors)
}

/// Emits summary diagnostics through a diagnostic sink.
pub fn emit_summary_diagnostics(
    warnings: &[String],
    errors: &[String],
    sink: &dyn mediapm_utils::report::DiagnosticSink,
) {
    for warning in warnings {
        sink.emit_warning(&mediapm_utils::report::format_diagnostic_warning_line(warning));
    }
    for error in errors {
        sink.emit_error(&mediapm_utils::report::format_diagnostic_error_block(error, &[]));
    }
}

/// Renders the mediapm-owned diagnostics carried by a whole-run sync summary.
#[must_use]
pub fn render_sync_summary(summary: &SyncSummary) -> String {
    render_summary_diagnostics(&summary.warnings, &[])
}

/// The four tool buckets, shared by the sync report's tools line and the
/// `mediapm tool sync` result line.
///
/// `pruned` is deliberately absent. A superseded entry is pruned as part of
/// updating its tool, so it is the same event as that update, not a fifth
/// outcome; showing it again would count one tool twice. `failed` is absent
/// too: it drives the tools glyph through [`tools_step_outcome`] and is never
/// printed as a bucket. The raw fields stay on [`ToolsStep`] and
/// [`ToolsSyncSummary`] for JSON and library consumers.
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
/// Display mapping for [`ToolsStep`]: `added`, `updated`, `unchanged`,
/// `removed`. The `updated` value is the field itself; `pruned` is not a
/// bucket of its own because a prune is the update that retired the entry, and
/// it still counts as work for the glyph ([`tools_step_outcome`]).
#[must_use]
pub(crate) fn tools_step_counters(step: &ToolsStep) -> [SummaryCounter; 4] {
    tool_buckets(step.added, step.updated, step.unchanged, step.removed)
}

/// The tool counters as the `mediapm tool sync` result line displays them.
///
/// The same vocabulary as `tools_step_counters`, so one command's summary
/// reads like the other's: `added`, `updated`, `unchanged`, `removed`.
/// `pruned_tools` is not printed, for the same reason it is not there.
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

/// Renders one step line: icon, label, measured phase duration, then every counter as `k=v`.
fn render_step_line(
    icon: StatusIcon,
    label: &str,
    elapsed: std::time::Duration,
    counters: &[(&str, usize)],
) -> String {
    let duration = mediapm_utils::report::format_phase_duration(elapsed);
    let mut line = format!("{} {label} {duration}", icon.styled_glyph());
    for (name, value) in counters {
        line.push(' ');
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
    elapsed: std::time::Duration,
    counters: &[(&str, usize)],
) -> String {
    if step.is_selected(selected) {
        render_step_line(icon, label, elapsed, counters)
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

/// Renders the note line naming the run folder the conductor allocated.
///
/// The CLI observer prints it once per managed workflow, before that
/// workflow starts. The wording comes from
/// [`mediapm_conductor::step_outputs_line`] so the conductor CLI and the
/// mediapm sync cannot drift apart, and
/// [`mediapm_utils::report::format_note_line`] owns the `→` marker at column 0.
#[must_use]
pub fn render_step_outputs_line(run_dir: &Path) -> String {
    format_note_line(mediapm_conductor::step_outputs_line(run_dir))
}

/// Renders the auth-in-use banner: one note line per logged-in service,
/// alphabetically by service label, the order `auth status` reports.
///
/// Every line comes from the stored `auth.json` alone, so rendering never
/// touches the network: a service is named because a stored credential is
/// usable, not because a request just succeeded. Each line is the shared
/// `<Service>: <state>` template behind the `→` note marker: `logged in as
/// <account>` when an identity is cached, plain `logged in` when it is not.
///
/// The `MusicBrainz` state is `crate::auth::musicbrainz::offline_session_state`,
/// the same builder `auth status --offline` uses, so the banner can never claim
/// a login status reports as expired. Only logged-in services are announced: a
/// `GitHub` or `AcoustID` credential is logged in when stored, and an expired
/// `MusicBrainz` session adds no line.
///
/// Returns an empty string when nothing is logged in: a logged-out run has no
/// auth to announce.
#[must_use]
pub fn render_auth_in_use(auth: Option<&AuthFile>) -> String {
    let Some(auth) = auth else {
        return String::new();
    };
    let mut entries = Vec::new();
    if let Some(github) = &auth.services.github {
        entries.push(AuthReportEntry {
            service: AuthServiceId::GitHub,
            state: AuthSessionState::LoggedIn,
            account: normalize_account(&github.login),
        });
    }
    if let Some(entry) = musicbrainz_banner_entry(auth) {
        entries.push(entry);
    }
    if auth.services.acoustid.is_some() {
        entries.push(AuthReportEntry {
            service: AuthServiceId::AcoustId,
            state: AuthSessionState::LoggedIn,
            account: None,
        });
    }
    entries.sort_by_key(|entry| entry.service.label());
    entries.iter().filter(|entry| entry.state == AuthSessionState::LoggedIn).fold(
        String::new(),
        |mut rendered, entry| {
            writeln!(rendered, "{}", format_note_line(entry.message()))
                .expect("writing to a String cannot fail");
            rendered
        },
    )
}

/// The `MusicBrainz` banner entry for a stored session, if any.
///
/// Shares the offline state builder with `auth status --offline` so the two
/// cannot drift.
fn musicbrainz_banner_entry(auth: &AuthFile) -> Option<AuthReportEntry> {
    let token = &auth.services.musicbrainz.as_ref()?.session.as_ref()?.token;
    let (state, account) = crate::auth::musicbrainz::offline_session_state(auth, token);
    Some(AuthReportEntry { service: AuthServiceId::MusicBrainz, state, account })
}

/// Loads and renders the auth-in-use banner for `auth_file`.
///
/// The value [`print_auth_in_use`] writes, kept separate so the malformed-file
/// error can be asserted without capturing stdout.
///
/// # Errors
///
/// Returns [`AuthError`] when the file exists but cannot be read or decoded.
fn auth_in_use_banner(auth_file: &Path) -> Result<String, AuthError> {
    Ok(render_auth_in_use(load_auth_file(auth_file)?.as_ref()))
}

/// Prints [`render_auth_in_use`] for the auth file at `auth_file` on stdout.
///
/// Silent when the file is absent or holds no credential. A file that cannot be
/// read or decoded is an error, never a silent logout: the banner reports what
/// is stored, and guessing "nothing" would hide a broken credential file from
/// the run that is about to use it.
///
/// # Errors
///
/// Returns [`AuthError`] when the file exists but cannot be read or decoded.
pub fn print_auth_in_use(auth_file: &Path) -> Result<(), AuthError> {
    let banner = auth_in_use_banner(auth_file)?;
    if !banner.is_empty() {
        print!("{banner}");
    }
    Ok(())
}

/// Renders the whole-run sync report: one line per step, the compact outcome
/// buckets shown for the steps that ran.
///
/// The buckets are the ones `tools_step_counters`, `workflow_step_counters`,
/// and `materialize_step_counters` map the raw fields into; the raw fields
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
        tools.elapsed,
        &tools_step_counters(tools),
    ));
    rendered.push_str(&render_step(
        SyncStep::Workflow,
        selected,
        workflow_step_icon(workflow),
        "workflow",
        workflow.elapsed,
        &workflow_step_counters(workflow),
    ));
    rendered.push_str(&render_step(
        SyncStep::Materialize,
        selected,
        materialize_step_icon(materialize),
        "materialize",
        materialize.elapsed,
        &materialize_step_counters(materialize),
    ));
    rendered
}

/// Prints the sync report and then its mediapm-owned diagnostics.
///
/// The three step lines go to stdout; mediapm-owned `Δ` and `✗` lines are
/// emitted through the supplied diagnostic sink.
pub fn print_sync_summary(
    summary: &SyncSummary,
    diagnostic_sink: &dyn mediapm_utils::report::DiagnosticSink,
) {
    print!("{}", render_sync_report(summary));
    emit_summary_diagnostics(&summary.warnings, &[], diagnostic_sink);
}

#[cfg(test)]
mod tests {
    use crate::{
        MaterializeStep, SyncSummary, ToolsStep, WorkflowStep,
        auth::store::{
            AcoustIdCredential, AuthCache, AuthFile, AuthServices, CacheEntry, GitHubCredential,
            MusicBrainzCredential, MusicBrainzIdentity, MusicBrainzSession, MusicBrainzToken,
        },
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
            tools: ToolsStep {
                added: 2,
                updated: 0,
                pruned: 1,
                removed: 0,
                unchanged: 6,
                failed: 0,
                elapsed: std::time::Duration::from_millis(12_300),
            },
            ..SyncSummary::default()
        };

        let rendered = render_sync_report(&summary);

        assert_eq!(
            rendered,
            concat!(
                "\u{2713} tools 12.3s added=2 updated=0 unchanged=6 removed=0\n",
                "\u{2013} workflow 0.0s executed=0 cached=0 failed=0\n",
                "\u{2013} materialize 0.0s written=0 unchanged=0 removed=0\n",
            ),
            "the report is three lines with phase durations and every bucket"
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
                "\u{2013} tools 0.0s added=0 updated=0 unchanged=0 removed=0\n",
                "\u{2013} workflow 0.0s executed=0 cached=0 failed=0\n",
                "\u{2013} materialize 0.0s written=0 unchanged=0 removed=0\n",
            ),
            "an empty summary is three zero lines, not an empty report"
        );
    }

    /// The conductor-written step-output directories are one line each, and
    /// only when they exist.
    ///
    /// Many steps still yield one line per run folder: the report names the
    /// directories, and each manifest inside indexes every output. A run that
    /// captured nothing adds no line at all, which is why the empty case is
    /// asserted on the whole rendered report rather than on a substring.
    #[test]
    fn sync_report_renders_no_step_output_lines() {
        let summary = SyncSummary {
            step_outputs_dirs: vec![
                std::path::PathBuf::from("/tmp/mediapm-outputs/1000"),
                std::path::PathBuf::from("/tmp/mediapm-outputs/2000"),
            ],
            ..SyncSummary::default()
        };
        assert_eq!(
            render_sync_report(&summary),
            concat!(
                "\u{2013} tools 0.0s added=0 updated=0 unchanged=0 removed=0\n",
                "\u{2013} workflow 0.0s executed=0 cached=0 failed=0\n",
                "\u{2013} materialize 0.0s written=0 unchanged=0 removed=0\n",
            ),
            "the run folders are announced before their runs, never at the end of the report"
        );
        assert_eq!(
            summary.step_outputs_dirs.len(),
            2,
            "the summary still carries every run folder for JSON and library consumers"
        );
    }

    /// The per-run note line renders one literal line at column 0.
    ///
    /// Only a literal assertion catches a change to the arrow, the indent, or
    /// the wording: a shared renderer always agrees with itself.
    #[test]
    fn step_outputs_line_renders_the_literal_announcement() {
        assert_eq!(
            super::render_step_outputs_line(std::path::Path::new("/tmp/mediapm-outputs/1000")),
            "\u{2192} step outputs: /tmp/mediapm-outputs/1000",
            "column 0, the note arrow, then the conductor's run wording"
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
            tools: ToolsStep {
                added: 8,
                elapsed: std::time::Duration::from_millis(12_300),
                ..ToolsStep::default()
            },
            workflow: WorkflowStep {
                executed: 18,
                elapsed: std::time::Duration::from_secs(45),
                ..WorkflowStep::default()
            },
            materialize: MaterializeStep {
                paths: 16,
                elapsed: std::time::Duration::from_millis(1_500),
                ..MaterializeStep::default()
            },
            ..SyncSummary::default()
        };
        assert_eq!(
            render_sync_report(&first),
            concat!(
                "\u{2713} tools 12.3s added=8 updated=0 unchanged=0 removed=0\n",
                "\u{2713} workflow 45.0s executed=18 cached=0 failed=0\n",
                "\u{2713} materialize 1.5s written=16 unchanged=0 removed=0\n",
            ),
            "a sync that did work shows success on every line"
        );

        let second = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            tools: ToolsStep {
                unchanged: 8,
                elapsed: std::time::Duration::from_millis(200),
                ..ToolsStep::default()
            },
            workflow: WorkflowStep {
                cached: 18,
                elapsed: std::time::Duration::from_millis(50),
                ..WorkflowStep::default()
            },
            materialize: MaterializeStep {
                skipped: 16,
                elapsed: std::time::Duration::from_millis(30),
                ..MaterializeStep::default()
            },
            ..SyncSummary::default()
        };
        assert_eq!(
            render_sync_report(&second),
            concat!(
                "\u{2013} tools 0.2s added=0 updated=0 unchanged=8 removed=0\n",
                "\u{2013} workflow 0.1s executed=0 cached=18 failed=0\n",
                "\u{2013} materialize 0.0s written=0 unchanged=16 removed=0\n",
            ),
            "a sync that changed nothing is the dash, cache hits included"
        );
    }

    /// Counters that are detail in the raw fields appear as one outcome each.
    ///
    /// `pruned` is hidden rather than folded into the printed `updated`: it is
    /// the retirement half of an update and still counts as work for the glyph.
    /// `blocked` folds into the failure that stranded it, and `removed_empty`
    /// into the removal that emptied the directory. The icons agree with the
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
                "\u{2713} tools 0.0s added=0 updated=1 unchanged=0 removed=0\n",
                "\u{2717} workflow 0.0s executed=0 cached=0 failed=3\n",
                "\u{2713} materialize 0.0s written=0 unchanged=0 removed=3\n",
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
            rendered.starts_with("\u{2713} tools 0.0s added=0 updated=0 unchanged=0 removed=0\n"),
            "the prune-only line keeps the four buckets: {rendered}"
        );
        assert!(!rendered.contains("pruned="), "pruning has no column of its own: {rendered}");
    }

    /// Every step classifies into the same three meanings.
    ///
    /// One table per step: a case for each counter that means work, each no-op
    /// shape, and each shortfall, including a case that both worked and fell
    /// short, where shortfall must win. The glyph is asserted through the same
    /// [`StepOutcome::icon`] the report renders with, so a table entry cannot
    /// agree with the outcome and disagree with the line.
    #[test]
    fn every_step_classifies_into_the_same_three_meanings() {
        use crate::output::{
            StepOutcome, materialize_step_outcome, tools_step_outcome, workflow_step_outcome,
        };

        let tool_cases = [
            (ToolsStep::default(), StepOutcome::NoOp),
            (ToolsStep { unchanged: 3, ..ToolsStep::default() }, StepOutcome::NoOp),
            (ToolsStep { added: 1, ..ToolsStep::default() }, StepOutcome::Done),
            (ToolsStep { updated: 1, ..ToolsStep::default() }, StepOutcome::Done),
            (ToolsStep { removed: 1, ..ToolsStep::default() }, StepOutcome::Done),
            (ToolsStep { pruned: 1, ..ToolsStep::default() }, StepOutcome::Done),
            (ToolsStep { failed: 1, ..ToolsStep::default() }, StepOutcome::Short),
            (ToolsStep { added: 2, failed: 1, ..ToolsStep::default() }, StepOutcome::Short),
        ];
        for (step, expected) in tool_cases {
            assert_eq!(tools_step_outcome(&step), expected, "tools: {step:?}");
            assert_eq!(tools_step_icon(&step), expected.icon(), "tools: {step:?}");
        }

        let workflow_cases = [
            (WorkflowStep::default(), StepOutcome::NoOp),
            (WorkflowStep { cached: 3, ..WorkflowStep::default() }, StepOutcome::NoOp),
            (WorkflowStep { executed: 1, ..WorkflowStep::default() }, StepOutcome::Done),
            (WorkflowStep { failed: 1, ..WorkflowStep::default() }, StepOutcome::Short),
            (WorkflowStep { blocked: 1, ..WorkflowStep::default() }, StepOutcome::Short),
            (
                WorkflowStep { executed: 2, failed: 1, ..WorkflowStep::default() },
                StepOutcome::Short,
            ),
        ];
        for (step, expected) in workflow_cases {
            assert_eq!(workflow_step_outcome(&step), expected, "workflow: {step:?}");
            assert_eq!(workflow_step_icon(&step), expected.icon(), "workflow: {step:?}");
        }

        let materialize_cases = [
            (MaterializeStep::default(), StepOutcome::NoOp),
            (MaterializeStep { skipped: 3, ..MaterializeStep::default() }, StepOutcome::NoOp),
            (MaterializeStep { paths: 1, ..MaterializeStep::default() }, StepOutcome::Done),
            (MaterializeStep { removed: 1, ..MaterializeStep::default() }, StepOutcome::Done),
            (MaterializeStep { removed_empty: 1, ..MaterializeStep::default() }, StepOutcome::Done),
            (MaterializeStep { missing: 1, ..MaterializeStep::default() }, StepOutcome::Short),
            (
                MaterializeStep { paths: 2, missing: 1, ..MaterializeStep::default() },
                StepOutcome::Short,
            ),
        ];
        for (step, expected) in materialize_cases {
            assert_eq!(materialize_step_outcome(&step), expected, "materialize: {step:?}");
            assert_eq!(materialize_step_icon(&step), expected.icon(), "materialize: {step:?}");
        }
    }

    /// Warnings are notes, so they never change a step glyph.
    #[test]
    fn warnings_do_not_change_a_step_glyph() {
        let base = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            tools: ToolsStep { added: 1, ..ToolsStep::default() },
            workflow: WorkflowStep { executed: 1, ..WorkflowStep::default() },
            materialize: MaterializeStep { paths: 1, ..MaterializeStep::default() },
            ..SyncSummary::default()
        };
        let warned = SyncSummary { warnings: vec!["a note".to_string()], ..base.clone() };
        assert_eq!(
            render_sync_report(&warned),
            render_sync_report(&base),
            "a warning is a Δ line below the report, never a different step glyph"
        );
    }

    /// An authenticated run names no account below the step lines: the
    /// start banner is the only place auth is announced.
    ///
    /// The exact three-line report, warning included, is the assertion: a
    /// substring check would also pass if the line were merely reworded.
    #[test]
    fn sync_report_has_no_github_account_line() {
        let summary =
            SyncSummary { warnings: vec!["a note".to_string()], ..SyncSummary::default() };
        assert_eq!(
            render_sync_report(&summary),
            concat!(
                "\u{2013} tools 0.0s added=0 updated=0 unchanged=0 removed=0\n",
                "\u{2013} workflow 0.0s executed=0 cached=0 failed=0\n",
                "\u{2013} materialize 0.0s written=0 unchanged=0 removed=0\n",
            ),
            "the report is the three step lines and nothing else"
        );
    }

    /// A missing or empty auth file renders nothing: a logged-out run has
    /// nothing to announce.
    #[test]
    fn auth_banner_is_silent_when_nothing_is_stored() {
        assert_eq!(crate::output::render_auth_in_use(None), "");
        assert_eq!(crate::output::render_auth_in_use(Some(&AuthFile::default())), "");
    }

    /// Each service renders one line on its own, so no line depends on another
    /// being present.
    #[test]
    fn auth_banner_names_each_service_alone() {
        let github = AuthFile {
            services: AuthServices {
                github: Some(GitHubCredential {
                    token: "token".to_string(),
                    login: "octocat".to_string(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        assert_eq!(
            crate::output::render_auth_in_use(Some(&github)),
            "\u{2192} GitHub: logged in as octocat\n"
        );

        let musicbrainz = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client".to_string(),
                    client_secret: "secret".to_string(),
                    session: Some(MusicBrainzSession {
                        token: MusicBrainzToken {
                            access_token: "access".to_string(),
                            refresh_token: Some("refresh".to_string()),
                            expires_at_unix: u64::MAX,
                            scopes: Vec::new(),
                            token_type: "Bearer".to_string(),
                        },
                    }),
                }),
                ..AuthServices::default()
            },
            cache: AuthCache {
                musicbrainz_identity: Some(CacheEntry {
                    value: MusicBrainzIdentity { username: "alice".to_string() },
                    expires_at_unix: u64::MAX,
                }),
            },
        };
        assert_eq!(
            crate::output::render_auth_in_use(Some(&musicbrainz)),
            "\u{2192} MusicBrainz: logged in as alice\n"
        );

        let acoustid = AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential {
                    api_key: "app-key".to_string(),
                    user_api_key: "user-key".to_string(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        assert_eq!(
            crate::output::render_auth_in_use(Some(&acoustid)),
            "\u{2192} AcoustID: logged in\n"
        );
    }

    /// The order is alphabetical by service label, `AcoustID`, `GitHub`,
    /// `MusicBrainz`, whatever the order services sit in the file or the
    /// `AuthServiceId` enum declares them in.
    #[test]
    fn auth_banner_orders_services_alphabetically() {
        let auth = AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential {
                    api_key: "app-key".to_string(),
                    user_api_key: "user-key".to_string(),
                }),
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client".to_string(),
                    client_secret: "secret".to_string(),
                    session: Some(MusicBrainzSession {
                        token: MusicBrainzToken {
                            access_token: "access".to_string(),
                            refresh_token: Some("refresh".to_string()),
                            expires_at_unix: u64::MAX,
                            scopes: Vec::new(),
                            token_type: "Bearer".to_string(),
                        },
                    }),
                }),
                github: Some(GitHubCredential {
                    token: "token".to_string(),
                    login: "octocat".to_string(),
                }),
            },
            cache: AuthCache {
                musicbrainz_identity: Some(CacheEntry {
                    value: MusicBrainzIdentity { username: "alice".to_string() },
                    expires_at_unix: u64::MAX,
                }),
            },
        };
        assert_eq!(
            crate::output::render_auth_in_use(Some(&auth)),
            concat!(
                "\u{2192} AcoustID: logged in\n",
                "\u{2192} GitHub: logged in as octocat\n",
                "\u{2192} MusicBrainz: logged in as alice\n",
            )
        );
    }

    /// An offline-stored `GitHub` token has no login, and a session with no
    /// cached identity has no name: both lines render the generic `logged in`
    /// template rather than a placeholder word.
    #[test]
    fn auth_banner_omits_an_unknown_account() {
        let github = AuthFile {
            services: AuthServices {
                github: Some(GitHubCredential { token: "token".to_string(), login: String::new() }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        assert_eq!(
            crate::output::render_auth_in_use(Some(&github)),
            "\u{2192} GitHub: logged in\n"
        );

        let musicbrainz = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client".to_string(),
                    client_secret: "secret".to_string(),
                    session: Some(MusicBrainzSession {
                        token: MusicBrainzToken {
                            access_token: "access".to_string(),
                            refresh_token: Some("refresh".to_string()),
                            expires_at_unix: u64::MAX,
                            scopes: Vec::new(),
                            token_type: "Bearer".to_string(),
                        },
                    }),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        assert_eq!(
            crate::output::render_auth_in_use(Some(&musicbrainz)),
            "\u{2192} MusicBrainz: logged in\n"
        );
    }

    /// Account names are normalized before rendering: a padded cached name
    /// loses its whitespace, so the line never carries a padded suffix.
    #[test]
    fn auth_banner_normalizes_account_names() {
        let github = AuthFile {
            services: AuthServices {
                github: Some(GitHubCredential {
                    token: "token".to_string(),
                    login: "  octocat  ".to_string(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        assert_eq!(
            crate::output::render_auth_in_use(Some(&github)),
            "\u{2192} GitHub: logged in as octocat\n"
        );

        let musicbrainz = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client".to_string(),
                    client_secret: "secret".to_string(),
                    session: Some(MusicBrainzSession {
                        token: MusicBrainzToken {
                            access_token: "access".to_string(),
                            refresh_token: Some("refresh".to_string()),
                            expires_at_unix: u64::MAX,
                            scopes: Vec::new(),
                            token_type: "Bearer".to_string(),
                        },
                    }),
                }),
                ..AuthServices::default()
            },
            cache: AuthCache {
                musicbrainz_identity: Some(CacheEntry {
                    value: MusicBrainzIdentity { username: "  alice  ".to_string() },
                    expires_at_unix: u64::MAX,
                }),
            },
        };
        assert_eq!(
            crate::output::render_auth_in_use(Some(&musicbrainz)),
            "\u{2192} MusicBrainz: logged in as alice\n"
        );
    }

    /// A stored `MusicBrainz` session with no refresh token is expired, not
    /// logged in, so the banner says nothing about it: the same mapping
    /// `auth status --offline` reports, shared so the two cannot drift.
    #[test]
    fn auth_banner_is_silent_for_an_expired_musicbrainz_session() {
        let auth = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client".to_string(),
                    client_secret: "secret".to_string(),
                    session: Some(MusicBrainzSession {
                        token: MusicBrainzToken {
                            access_token: "access".to_string(),
                            refresh_token: None,
                            expires_at_unix: u64::MAX,
                            scopes: Vec::new(),
                            token_type: "Bearer".to_string(),
                        },
                    }),
                }),
                ..AuthServices::default()
            },
            cache: AuthCache {
                musicbrainz_identity: Some(CacheEntry {
                    value: MusicBrainzIdentity { username: "alice".to_string() },
                    expires_at_unix: u64::MAX,
                }),
            },
        };
        assert_eq!(crate::output::render_auth_in_use(Some(&auth)), "");
    }

    /// A `MusicBrainz` record with client credentials but no session is not a
    /// login, so it adds no line, matching `auth status`.
    #[test]
    fn auth_banner_omits_musicbrainz_without_a_session() {
        let auth = AuthFile {
            services: AuthServices {
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client".to_string(),
                    client_secret: "secret".to_string(),
                    session: None,
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        };
        assert_eq!(crate::output::render_auth_in_use(Some(&auth)), "");
    }

    /// The banner names identity, never a secret: no token, client secret, or
    /// API key reaches it.
    #[test]
    fn auth_banner_never_renders_a_secret() {
        let auth = AuthFile {
            services: AuthServices {
                github: Some(GitHubCredential {
                    token: "github-token-secret".to_string(),
                    login: "octocat".to_string(),
                }),
                musicbrainz: Some(MusicBrainzCredential {
                    client_id: "client-id-secret".to_string(),
                    client_secret: "client-secret-value".to_string(),
                    session: Some(MusicBrainzSession {
                        token: MusicBrainzToken {
                            access_token: "access-token-secret".to_string(),
                            refresh_token: Some("refresh-token-secret".to_string()),
                            expires_at_unix: u64::MAX,
                            scopes: Vec::new(),
                            token_type: "Bearer".to_string(),
                        },
                    }),
                }),
                acoustid: Some(AcoustIdCredential {
                    api_key: "acoustid-app-secret".to_string(),
                    user_api_key: "acoustid-user-secret".to_string(),
                }),
            },
            cache: AuthCache {
                musicbrainz_identity: Some(CacheEntry {
                    value: MusicBrainzIdentity { username: "alice".to_string() },
                    expires_at_unix: u64::MAX,
                }),
            },
        };
        let rendered = crate::output::render_auth_in_use(Some(&auth));
        for secret in [
            "github-token-secret",
            "client-id-secret",
            "client-secret-value",
            "access-token-secret",
            "refresh-token-secret",
            "acoustid-app-secret",
            "acoustid-user-secret",
        ] {
            assert!(!rendered.contains(secret), "banner leaked {secret}: {rendered}");
        }
    }

    /// A malformed auth file fails loudly instead of reading as logged out.
    ///
    /// The error is the auth-file decode error, naming the file and the real
    /// problem; it is not wrapped into a workflow error about some credential.
    #[test]
    fn auth_banner_for_a_malformed_file_is_an_error() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        assert!(crate::output::print_auth_in_use(&path).is_ok(), "a missing file is logged out");
        std::fs::write(&path, b"{not json").expect("seed malformed file");
        let error = crate::output::auth_in_use_banner(&path)
            .expect_err("a malformed file must fail, never read as logged out");
        let message = error.to_string();
        assert!(
            message.starts_with(&format!("invalid auth file: {}: ", path.display())),
            "the error names the file and the decode problem: {message}"
        );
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
            workflow: WorkflowStep {
                executed: 2,
                cached: 1,
                failed: 0,
                blocked: 0,
                elapsed: std::time::Duration::from_millis(1_200),
            },
            ..SyncSummary::default()
        };

        assert_eq!(
            render_sync_report(&summary),
            concat!(
                "\u{2013} tools  skipped\n",
                "\u{2713} workflow 1.2s executed=2 cached=1 failed=0\n",
                "\u{2013} materialize  skipped\n",
            ),
            "only the selected step carries counters"
        );
    }

    /// The tool-sync result line uses the same three step meanings as the
    /// report: shortfall `✗`, work `✓`, and a pass that changed nothing `–`.
    ///
    /// The no-op case is the one that used to print `✓`: an all-unchanged pass
    /// did no work, and the sync report's tools line already says so with the
    /// dash.
    #[test]
    fn tool_sync_icon_uses_the_shared_step_meanings() {
        use crate::ToolsSyncSummary;
        use crate::output::{ToolSyncOutcome, tool_sync_icon, tool_sync_outcome};

        let unchanged = ToolsSyncSummary {
            added_tools: 0,
            updated_tools: 0,
            pruned_tools: 0,
            removed_tools: 0,
            unchanged_tools: 7,
            failed_tools: 0,
            warnings: Vec::new(),
            elapsed: std::time::Duration::from_millis(200),
        };
        assert_eq!(
            tool_sync_outcome(&unchanged),
            ToolSyncOutcome::NoOp,
            "a pass that changed nothing is a no-op, not clean work"
        );
        assert_eq!(
            tool_sync_icon(&unchanged),
            StatusIcon::NoChange,
            "the no-op glyph matches the report's tools line"
        );
        let changed = ToolsSyncSummary { added_tools: 1, ..unchanged.clone() };
        assert_eq!(tool_sync_outcome(&changed), ToolSyncOutcome::Clean);
        assert_eq!(tool_sync_icon(&changed), StatusIcon::Success);
        let warned =
            ToolsSyncSummary { warnings: vec!["a notice".to_string()], ..unchanged.clone() };
        assert_eq!(tool_sync_outcome(&warned), ToolSyncOutcome::Warning);
        assert_eq!(tool_sync_icon(&warned), StatusIcon::Warning);
        let failed = ToolsSyncSummary { failed_tools: 1, ..unchanged };
        assert_eq!(tool_sync_outcome(&failed), ToolSyncOutcome::Error);
        assert_eq!(tool_sync_icon(&failed), StatusIcon::Error);
    }

    /// The whole-run outcome keeps mediapm and conductor warning ownership
    /// separate in data while still treating either owner as a warning.
    #[test]
    fn sync_outcome_warns_for_either_warning_owner_and_errors_win() {
        use crate::output::{SyncOutcome, sync_outcome};

        let clean = SyncSummary { version: crate::SYNC_REPORT_VERSION, ..SyncSummary::default() };
        assert_eq!(sync_outcome(&clean), SyncOutcome::Clean);

        let mediapm_warned =
            SyncSummary { warnings: vec!["mediapm tool sync notice".to_string()], ..clean.clone() };
        assert_eq!(sync_outcome(&mediapm_warned), SyncOutcome::Warning);

        let conductor_warned = SyncSummary {
            conductor_warnings: vec!["conductor step output warning".to_string()],
            ..clean.clone()
        };
        assert_eq!(sync_outcome(&conductor_warned), SyncOutcome::Warning);

        let both = SyncSummary {
            warnings: vec!["mediapm tool sync notice".to_string()],
            conductor_warnings: vec!["conductor step output warning".to_string()],
            ..clean.clone()
        };
        assert_eq!(sync_outcome(&both), SyncOutcome::Warning);

        let failed = SyncSummary {
            warnings: vec!["mediapm tool sync notice".to_string()],
            conductor_warnings: vec!["conductor step output warning".to_string()],
            workflow: WorkflowStep { failed: 1, ..WorkflowStep::default() },
            ..clean
        };
        assert_eq!(
            sync_outcome(&failed),
            SyncOutcome::Error,
            "workflow/materialization failure outranks warning ownership"
        );
    }

    /// Mediapm renders its own warnings once; conductor-owned warnings are kept
    /// in the summary for library/JSON consumers but not rendered by mediapm.
    #[test]
    fn render_sync_summary_renders_only_mediapm_owned_warnings_once() {
        use crate::output::render_sync_summary;

        let summary = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            warnings: vec![
                "mediapm tool sync notice".to_string(),
                "mediapm materialization notice".to_string(),
            ],
            conductor_warnings: vec!["conductor step output warning".to_string()],
            ..SyncSummary::default()
        };

        let rendered = render_sync_summary(&summary);
        assert_eq!(
            rendered.matches("mediapm tool sync notice").count(),
            1,
            "mediapm warning rendered once: {rendered}"
        );
        assert_eq!(
            rendered.matches("mediapm materialization notice").count(),
            1,
            "mediapm warning rendered once: {rendered}"
        );
        assert!(
            !rendered.contains("conductor step output warning"),
            "conductor warning must not be rendered by mediapm: {rendered}"
        );
        assert!(
            rendered.contains("Δ mediapm tool sync notice"),
            "mediapm warning uses warning line shape: {rendered}"
        );
    }

    /// `print_sync_summary` emits mediapm-owned warnings through the sink once
    /// and never emits conductor-owned warnings.
    #[test]
    fn print_sync_summary_emits_only_mediapm_owned_warnings_once() {
        use crate::output::print_sync_summary;
        use mediapm_utils::report::DiagnosticSink;
        use std::sync::Mutex;

        #[derive(Default)]
        struct RecordingSink {
            warnings: Mutex<Vec<String>>,
            errors: Mutex<Vec<String>>,
        }

        impl DiagnosticSink for RecordingSink {
            fn emit_warning(&self, line: &str) {
                self.warnings.lock().unwrap().push(line.to_owned());
            }

            fn emit_error(&self, block: &str) {
                self.errors.lock().unwrap().push(block.to_owned());
            }
        }

        let summary = SyncSummary {
            version: crate::SYNC_REPORT_VERSION,
            warnings: vec!["mediapm tool sync notice".to_string()],
            conductor_warnings: vec!["conductor step output warning".to_string()],
            ..SyncSummary::default()
        };
        let sink = RecordingSink::default();
        print_sync_summary(&summary, &sink);

        let warnings = sink.warnings.lock().unwrap().clone();
        let errors = sink.errors.lock().unwrap().clone();
        assert_eq!(warnings, vec!["Δ mediapm tool sync notice".to_string()]);
        assert!(errors.is_empty(), "no mediapm errors expected: {errors:?}");
        assert!(
            !warnings.iter().any(|line| line.contains("conductor step output warning")),
            "conductor warning must not be emitted by mediapm sink: {warnings:?}"
        );
    }
}

//! CLI-side observer at the [`SyncPhaseReport`] boundary.
//!
//! The progress screens own the bars, and
//! [`print_sync_summary`](crate::output::print_sync_summary) owns the text
//! lines, so this observer renders only what has no summary to ride on: the
//! pre-run step-outputs note and a warning on a failed run's error path. It
//! stays as the CLI's observer so the phase reports keep a CLI-side recipient
//! without a second print site.

use std::path::Path;
use std::sync::Arc;

use mediapm_utils::report::{StatusIcon, print_warning};

use crate::{
    MaterializationSyncSummary, MaterializeStep, SyncPhaseObserver, SyncPhaseReport, WorkflowStep,
    WorkflowSyncSummary,
    output::{materialize_step_icon, workflow_step_icon},
};

/// Observes [`SyncPhaseReport`]s without rendering them.
///
/// Intended to be wrapped in `Arc` and passed as the observer in
/// [`SyncLibraryOptions`](crate::SyncLibraryOptions).
///
/// A phase line used to carry the same counters as the whole-run summary, and a
/// phase's warnings used to be printed here as well as by the summary. One
/// renderer is the only way each counter and each notice appears once, and the
/// summary is that renderer: the CLI prints it when the sync returns, and the
/// returned error carries the failure details when it does not.
pub struct CliSyncObserver;

/// The workflow counters of a phase summary, in the report's namespace.
fn workflow_step(s: &WorkflowSyncSummary) -> WorkflowStep {
    WorkflowStep {
        executed: s.executed_steps,
        cached: s.cached_steps,
        failed: s.failed_steps,
        blocked: s.blocked_steps,
        elapsed: s.elapsed,
    }
}

/// The materialization counters of a phase summary, in the report's namespace.
fn materialize_step(s: &MaterializationSyncSummary) -> MaterializeStep {
    MaterializeStep {
        paths: s.materialized_paths,
        skipped: s.skipped_paths,
        removed: s.removed_paths,
        missing: s.missing_paths,
        removed_empty: s.removed_empty_dirs,
        elapsed: s.elapsed,
    }
}

/// Icon for the materialization phase line.
///
/// A missing path is a hierarchy entry the run could not produce, so the
/// library is short of it and the icon is [`StatusIcon::Error`] however many
/// other paths landed. The screen behind this line already ends red on a
/// missing path, and the line agrees with it.
///
/// A skipped path is not a missing path. It means the file was already there
/// with the bytes the run resolved, so it says nothing about how the run went
/// and is left out of the icon.
#[must_use]
pub fn materialization_icon(summary: &MaterializationSyncSummary) -> StatusIcon {
    materialize_step_icon(&materialize_step(summary))
}

/// Icon for the workflow phase line.
///
/// A failed step is [`StatusIcon::Error`], not a warning: the media that step
/// was to produce is missing from the library, and the whole-run summary and
/// the exit status agree. The same reasoning is spelled out in
/// [`crate::output::sync_outcome`], which is what this line answers to.
#[must_use]
pub fn workflow_icon(summary: &WorkflowSyncSummary) -> StatusIcon {
    workflow_step_icon(&workflow_step(summary))
}

impl SyncPhaseObserver for CliSyncObserver {
    fn on_phase(&self, _report: SyncPhaseReport) {}

    fn on_workflow_run_start(&self, step_outputs_run: &Path) {
        println!("{}", crate::output::render_step_outputs_line(step_outputs_run));
    }

    fn on_warning(&self, warning: &str) {
        print_warning(warning);
    }
}

/// Create a boxed `CliSyncObserver` suitable for passing as an observer.
#[must_use]
pub fn cli_observer() -> Arc<CliSyncObserver> {
    Arc::new(CliSyncObserver)
}

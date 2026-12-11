//! CLI-side observer that renders [`SyncPhaseReport`]s as structured
//! result lines on stdout.
//!
//! This module lives in the `mediapm` crate (not in the library layer)
//! because it calls [`print_result`] which writes to stdout — a
//! side-effect that belongs at the CLI boundary.

use std::sync::Arc;

use mediapm_utils::report::{StatusIcon, print_result};

use crate::{
    MaterializationSyncSummary, MaterializeStep, SyncPhaseObserver, SyncPhaseReport, ToolsStep,
    ToolsSyncSummary, WorkflowStep, WorkflowSyncSummary,
    output::{
        materialize_step_icon, print_summary_diagnostics, tools_step_icon, workflow_step_icon,
    },
};

/// Renders [`SyncPhaseReport`]s as structured result lines.
///
/// Intended to be wrapped in `Arc` and passed as the observer in
/// [`SyncLibraryOptions`](crate::SyncLibraryOptions).
pub struct CliSyncObserver;

/// The tool counters of a tool-sync summary, in the report's namespace.
fn tools_step(s: &ToolsSyncSummary) -> ToolsStep {
    ToolsStep {
        added: s.added_tools,
        updated: s.updated_tools,
        pruned: s.pruned_tools,
        removed: s.removed_tools,
        unchanged: s.unchanged_tools,
    }
}

/// The workflow counters of a phase summary, in the report's namespace.
fn workflow_step(s: &WorkflowSyncSummary) -> WorkflowStep {
    WorkflowStep {
        executed: s.executed_steps,
        cached: s.cached_steps,
        failed: s.failed_steps,
        blocked: s.blocked_steps,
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
    fn on_phase(&self, report: SyncPhaseReport) {
        match report {
            SyncPhaseReport::Tools(s) => {
                // The counts line only. This phase's notices travel into the run
                // summary's warning list (`SyncSummary::warnings`), which
                // `print_sync_summary` prints as one `Δ` line each, so printing
                // them here too would put every notice on the screen twice.
                let icon = tools_step_icon(&tools_step(&s));
                print_result(
                    icon,
                    "tools synced",
                    &[
                        ("added", &s.added_tools as &dyn std::fmt::Display),
                        ("updated", &s.updated_tools),
                        ("pruned", &s.pruned_tools),
                        ("removed", &s.removed_tools),
                    ],
                    None,
                );
            }
            SyncPhaseReport::Workflow(s) => {
                let mut fields: Vec<(&str, &dyn std::fmt::Display)> = vec![
                    ("executed", &s.executed_steps as &dyn std::fmt::Display),
                    ("cached", &s.cached_steps),
                    ("failed", &s.failed_steps),
                ];
                if s.blocked_steps > 0 {
                    fields.push(("blocked", &s.blocked_steps));
                }
                print_result(workflow_icon(&s), "workflow", &fields, None);
                print_summary_diagnostics(&s.warnings, &s.errors);
            }
            SyncPhaseReport::Materialization(s) => {
                // `missing` is named only when it is above zero, which keeps a
                // clean run's line as short as it was.
                let mut fields: Vec<(&str, &dyn std::fmt::Display)> = vec![
                    ("paths", &s.materialized_paths as &dyn std::fmt::Display),
                    ("skipped", &s.skipped_paths),
                    ("removed", &s.removed_paths),
                ];
                if s.missing_paths > 0 {
                    fields.push(("missing", &s.missing_paths));
                }
                print_result(materialization_icon(&s), "materialized", &fields, None);
                print_summary_diagnostics(&s.warnings, &s.errors);
            }
        }
    }
}

/// Create a boxed `CliSyncObserver` suitable for passing as an observer.
#[must_use]
pub fn cli_observer() -> Arc<CliSyncObserver> {
    Arc::new(CliSyncObserver)
}

//! Per-phase sync reporting: observer trait, phase reports, and options.
//!
//! The service layer owns all three progress screens and joins them
//! internally. A [`SyncPhaseObserver`] receives one [`SyncPhaseReport`]
//! immediately after each screen's `group.join()` returns, giving the
//! CLI layer control over *when* and *how* to render each result line.
//!
//! The service never prints — it only reports data. This keeps
//! `println!`-based output at the CLI boundary (where TTY-gating,
//! quiet-mode, and test isolation are handled), and makes the phase
//! reports directly assertable in tests.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use mediapm_utils::progress::ProgressTerminal;

use crate::global::CacheTtls;
use crate::{MaterializationSyncSummary, ToolsSyncSummary, WorkflowSyncSummary};

/// One phase of a library sync.
///
/// The three variants are the phases [`MediaPmService::sync_library_with_progress_overrides`]
/// sequences over one terminal. A selection is a slice of these: an empty
/// slice means every step, which is what the no-flag default encodes.
///
/// [`MediaPmService::sync_library_with_progress_overrides`]: crate::MediaPmService::sync_library_with_progress_overrides
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncStep {
    /// Tool provisioning and removal.
    Tools,
    /// Managed-workflow execution.
    Workflow,
    /// Hierarchy materialization.
    Materialize,
}

impl SyncStep {
    /// The `--only` spelling of this step.
    ///
    /// The one mapping from the enum to its CLI name, shared by the report and
    /// the binary's error messages.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tools => "tools",
            Self::Workflow => "workflow",
            Self::Materialize => "materialize",
        }
    }

    /// Whether `selected` runs this step.
    ///
    /// An empty selection is "no `--only` flag", so it runs every step. A
    /// non-empty selection runs exactly the steps it names; duplicates are
    /// harmless because membership is the question, not count.
    #[must_use]
    pub fn is_selected(self, selected: &[Self]) -> bool {
        selected.is_empty() || selected.contains(&self)
    }
}

/// Receives one [`SyncPhaseReport`] immediately after each sync phase's
/// progress screen finishes.
///
/// Implementations must be cheap and must not block; they are invoked on
/// the sync task between phases. `Arc<dyn ...>` mirrors the existing
/// `Arc<dyn ProgressScreenApi + Send + Sync>` plumbing used for the
/// progress screens and lets callers share one observer across phases.
///
/// Phase order is guaranteed: `Tools` → `Workflow` → `Materialization`.
pub trait SyncPhaseObserver: Send + Sync {
    /// Called once per completed phase, in execution order.
    fn on_phase(&self, report: SyncPhaseReport);

    /// Called once per managed workflow, before it starts.
    ///
    /// `step_outputs_run` is the run folder the conductor allocated for this
    /// workflow; it exists and is empty, and the run fills it with the outputs
    /// it captures. Rendering is the observer's job: the default does nothing,
    /// so a caller that passes no observer (or keeps the default) gets no
    /// announcement at all. The CLI observer is the one that prints the shared
    /// `→ step outputs: <dir>` note line, and a library observer is not forced
    /// to write to stdout.
    fn on_workflow_run_start(&self, _step_outputs_run: &Path) {}

    /// Called for a warning the sync owes the caller outside a phase report.
    ///
    /// A run that fails returns no summary, and the summary is where a
    /// successful sync renders its warnings, so this carries the warnings that
    /// would otherwise be lost with the error. Rendering is the observer's job
    /// here too: the default does nothing, and the CLI observer prints the
    /// shared `Δ` warning line.
    fn on_warning(&self, _warning: &str) {}
}

/// Outcome of one sync phase, delivered to a [`SyncPhaseObserver`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncPhaseReport {
    /// Tool provisioning and removal finished.
    Tools(ToolsSyncSummary),
    /// Managed-workflow execution finished.
    Workflow(WorkflowSyncSummary),
    /// Hierarchy materialization finished.
    Materialization(MaterializationSyncSummary),
}

/// Per-phase budgets for one library sync.
///
/// Each field bounds one phase of
/// [`MediaPmService::sync_library_with_progress_overrides`](crate::MediaPmService::sync_library_with_progress_overrides).
/// `None` leaves that phase unbounded, which is the historical behaviour. A
/// phase that outlives its budget fails the sync with
/// [`MediaPmError::PhaseTimeout`](crate::MediaPmError::PhaseTimeout) instead of
/// reporting partial work as success.
///
/// The workflow budget spans every managed workflow the phase runs: it is one
/// deadline for the phase, not one per workflow.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncPhaseTimeouts {
    /// Budget for tool provisioning and removal.
    pub tools: Option<Duration>,
    /// Budget for managed-workflow execution.
    pub workflow: Option<Duration>,
    /// Budget for hierarchy materialization.
    pub materialize: Option<Duration>,
}

/// One phase's deadline: the instant it expires and the budget it came from.
///
/// The budget travels beside the instant because the timeout error reports it
/// in whole seconds, and a bare instant cannot say which budget produced it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PhaseDeadline {
    /// Instant the phase must stop at.
    pub(crate) at: std::time::Instant,
    /// Whole seconds of the budget, for the timeout error.
    pub(crate) budget_secs: u64,
}

impl PhaseDeadline {
    /// Starts the clock for `budget`.
    ///
    /// Returns `None` when no instant can represent the budget (a caller
    /// `Duration` near [`Duration::MAX`]): the caller turns that into a clear
    /// error rather than panicking on the addition or silently clamping.
    /// `budget_secs` rounds up, so a sub-second budget reads as `1s` instead of
    /// the `0s` a truncation would print.
    pub(crate) fn new(budget: Duration) -> Option<Self> {
        let at = std::time::Instant::now().checked_add(budget)?;
        let budget_secs = budget.as_secs() + u64::from(budget.subsec_nanos() > 0);
        Some(Self { at, budget_secs })
    }

    /// Whether the deadline has passed.
    pub(crate) fn expired(self) -> bool {
        std::time::Instant::now() >= self.at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Sub-second budgets round up to one second in the reported budget.
    #[test]
    fn a_sub_second_budget_reports_one_second() {
        let Some(deadline) = PhaseDeadline::new(Duration::from_millis(500)) else {
            panic!("500ms always fits an instant");
        };
        assert_eq!(deadline.budget_secs, 1);
    }

    /// A budget no instant can represent is refused, not clamped.
    #[test]
    fn an_unrepresentable_budget_is_refused() {
        assert!(PhaseDeadline::new(Duration::MAX).is_none());
    }
}

/// Options for [`MediaPmService::sync_library`](crate::MediaPmService::sync_library).
///
/// Uses `Default` to reproduce the behavior of the legacy
/// `sync_library(verify)` signature with no observer.
#[derive(Default)]
pub struct SyncLibraryOptions {
    /// Verify materialized content by re-hashing committed files.
    pub verify_materialization: bool,
    /// CLI-level recheck override: `Some(Always)` re-resolves even a recorded
    /// deployment that matches, `None` lets each tool's `recheck_seconds`
    /// decide. Recheck never bypasses the metadata cache; that cache's
    /// freshness is [`Self::cache_ttls`] alone.
    pub recheck_override: Option<crate::config::ToolRecheck>,
    /// Suppress the three progress screens. Does NOT suppress result
    /// lines — result lines are governed by the observer (see
    /// [`SyncPhaseObserver`]).
    pub no_progress: bool,
    /// Repin every managed workflow step to the active tool deployment.
    ///
    /// `false` (the default) keeps a step on its previous tool deployment when
    /// the step's work is reusable, so a tool upgrade alone rewrites nothing.
    /// `true` drops the old-deployment hypothesis for every step, rewrites each
    /// step to the active tool id, and thereby derives a new instance key.
    pub repin_tools: bool,
    /// Steps to run. Empty means every step; see [`SyncStep::is_selected`].
    pub steps: Vec<SyncStep>,
    /// Per-phase budgets; an unset field leaves that phase unbounded.
    pub phase_timeouts: SyncPhaseTimeouts,
    /// TTL policy for the user-wide tool download cache.
    ///
    /// Library callers that leave it at [`CacheTtls::default`] get the built-in
    /// 1-day metadata and 7-day content TTLs; the CLI resolves it from its
    /// flags and environment.
    pub cache_ttls: CacheTtls,
    /// Receives one report per completed phase, in execution order.
    pub observer: Option<Arc<dyn SyncPhaseObserver + Send + Sync>>,
}

/// Progress plumbing overrides for a library sync.
///
/// [`MediaPmService::sync_library_with_progress_overrides`](crate::MediaPmService::sync_library_with_progress_overrides)
/// is the only entry point that accepts these, and it exists for one reason:
/// `indicatif` is a dev-dependency of this crate, so production code cannot
/// construct a `MultiProgress` itself and a test that must observe the frames a
/// sync draws has no other way to hand it a terminal.
///
/// `terminal: None` means "the sync builds its own" — the production shape. A
/// supplied terminal is used exactly as given, including when it is inert, and
/// it takes precedence over both suppression flags.
#[derive(Default)]
pub struct SyncProgressOverrides {
    /// The terminal every phase of the sync renders through.
    pub terminal: Option<ProgressTerminal>,
    /// Whether the terminal the sync would build itself must be inert.
    ///
    /// Unioned with [`SyncLibraryOptions::no_progress`]: either flag suppresses
    /// progress. Suppression is expressed by *not opening a live terminal*, not
    /// by opening one and ignoring it.
    pub no_progress: bool,
}

//! `mediapm` error taxonomy.
//!
//! This module centralizes crate-level error variants so all submodules share
//! one consistent error contract while preserving operation/path context.
//!
//! # MPM error code catalog
//!
//! Every error and warning emitted by the `mediapm` crate carries a crate-prefixed
//! code in its display message, following the format `<severity>[<CODE>]: <message>`.
//! Codes use `MPM-` prefix for errors native to this crate and `CND-` for errors
//! forwarded from the conductor. The code suffix distinguishes errors (`E`) from
//! warnings (`W`).
//!
//! | Code | Title | Description | Suggested fix |
//! |------|-------|-------------|---------------|
//! | MPM-E001 | Unknown dependency key | A dependency key does not match any known dep type or configured tool | Use a bare tool ID as the key; check valid deps in the error message |
//! | MPM-E002 | Inherit with unconfigured tool | A dependency uses "inherit" but the target tool is not in tools section | Add the tool to the `tools` section, or use `"latest"` or an explicit version spec |
//! | MPM-E003 | Circular inherit | A dependency and its target both use "inherit" | Set an explicit version for the target |
//! | MPM-E004 | Config parse failure | A config value failed to deserialize | Check the expected shape and available fields |
//! | MPM-E009 | Managed namespace conflict | The user conductor document declares a tool key or workflow name inside a namespace reserved for mediapm-managed entries | Remove or rename the conflicting entry; mediapm owns the managed namespace |
//! | MPM-E010 | Unsaved materialized variant | A variant the hierarchy materializes is declared with `save = false`, so the library would hold a file whose bytes nothing keeps | Keep it (`save = "full"`, `true` or `"auto"`), or drop the hierarchy entry that selects it |
//! | MPM-E011 | Invalid variant capture | A variant declaration cannot be captured as one coherent shape (for example, a file capture with multiple languages, a file capture with `zip_member`, or `langs` on a non-subtitles variant) | Use `capture_kind: folder` for multi-file captures, or drop the conflicting field |
//! | MPM-E012 | Sync phase timeout | A sync phase outlived the budget its caller set | Raise that phase's budget in `SyncPhaseTimeouts`, or fix what makes the phase slow |
//! | MPM-E013 | Workflow failure already reported | Conductor already emitted the workflow failure block; mediapm collected secondary consequences | Inspect the preceding conductor failure block and any mediapm-owned diagnostic details |

//!
//! A `ToolRequirement` that fails to deserialize answers `MPM-E004` at both
//! sites: at document load for a user-supplied document, and again in
//! `decode_tool_requirements` for the in-crate path.

use std::path::PathBuf;

use mediapm_conductor::ConductorError;
use thiserror::Error;

use crate::diagnostics::MediaPmDiagnostic;
use crate::sync_report::SyncStep;

/// Error category for mediapm orchestration and runtime coordination.
#[derive(Debug, Error)]
pub enum MediaPmError {
    /// Source URI does not satisfy scheme requirements.
    #[error("invalid source URI: {0}")]
    InvalidSource(String),
    /// Workflow/state consistency violation.
    #[error("workflow error: {0}")]
    Workflow(String),
    /// Serialization or schema conversion failure.
    #[error("serialization error: {0}")]
    Serialization(String),
    /// Filesystem I/O failure with operation context.
    #[error("I/O error while {operation} at '{path}': {source}")]
    Io {
        /// Human-readable operation label.
        operation: String,
        /// Filesystem target path.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// Error propagated from the conductor.
    #[error("conductor error: {0}")]
    Conductor(#[from] ConductorError),
    /// Error propagated from conductor shutdown.
    #[error("conductor shutdown error: {0}")]
    ConductorShutdown(#[from] mediapm_conductor::ShutdownError),
    /// Conductor document I/O failure with operation context.
    #[error("conductor document error while {operation} at '{path}': {detail}")]
    ConductorDocument {
        /// Human-readable operation label.
        operation: String,
        /// Filesystem target path.
        path: PathBuf,
        /// Underlying error description.
        detail: String,
    },
    /// Config validation failure with error code, context, detail, and suggestion.
    #[error("error[{code}] {context}: {detail}\n  suggestion: {suggestion}")]
    ConfigValidation {
        /// Error code string (e.g. "MPM-E001").
        code: &'static str,
        /// What was being validated.
        context: String,
        /// What went wrong.
        detail: String,
        /// Actionable fix suggestion.
        suggestion: String,
    },
    /// A sync phase outlived the budget its caller set.
    #[error("sync phase '{}' exceeded its {}s budget", .phase.as_str(), .budget_secs)]
    PhaseTimeout {
        /// Phase that ran out of budget.
        phase: SyncStep,
        /// The budget it was given, in whole seconds.
        budget_secs: u64,
    },
    /// A workflow failed after conductor already emitted the failure block.
    ///
    /// `message` preserves the library-facing chain (including failed/blocked
    /// detail) for `Display`/JSON consumers. `diagnostics` carries mediapm-owned
    /// secondary consequences collected after the workflow failure.
    #[error("workflow error: {message}")]
    WorkflowFailureReported {
        /// Library-facing workflow failure message.
        message: String,
        /// Mediapm-owned secondary diagnostics.
        diagnostics: Vec<MediaPmDiagnostic>,
    },
}

impl MediaPmError {
    /// Returns the error code string for this error.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::ConfigValidation { code, .. } => code,
            Self::InvalidSource(_) => "MPM-E005",
            Self::Workflow(_) => "MPM-E006",
            Self::Serialization(_) => "MPM-E004",
            Self::Io { .. } => "MPM-E007",
            Self::ConductorDocument { .. } => "MPM-E008",
            Self::PhaseTimeout { .. } => "MPM-E012",
            Self::WorkflowFailureReported { .. } => "MPM-E013",
            Self::Conductor(_) | Self::ConductorShutdown(_) => "CND-",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The timeout names its phase and budget, and carries its own code.
    #[test]
    fn a_phase_timeout_names_the_phase_and_the_budget() {
        let error = MediaPmError::PhaseTimeout { phase: SyncStep::Workflow, budget_secs: 30 };
        assert_eq!(error.to_string(), "sync phase 'workflow' exceeded its 30s budget");
        assert_eq!(error.code(), "MPM-E012");
    }

    /// A workflow failure reported after conductor emission keeps the library chain and code.
    #[test]
    fn workflow_failure_reported_preserves_message_and_code() {
        let error = MediaPmError::WorkflowFailureReported {
            message: "workflow failed before materialization: 1 failed step(s), 0 blocked step(s)\n- step 'x' failed".to_owned(),
            diagnostics: Vec::new(),
        };
        assert_eq!(error.code(), "MPM-E013");
        assert!(error.to_string().contains("workflow error:"));
        assert!(error.to_string().contains("step 'x' failed"));
    }
}

//! # CND error code catalog
//!
//! | Code | Title | Description | Corresponding variant |
//! |------|-------|-------------|-----------------------|
//! | CND-E001 | Workflow error | Invalid config, missing tools, orchestration failure | `Workflow` |
//! | CND-E002 | CAS error | Error forwarded from the CAS layer | `Cas` |
//! | CND-E003 | Serialization error | JSON or Nickel encode/decode failure | `Serialization` |
//! | CND-E004 | I/O error | Filesystem operation failed | `Io` |
//! | CND-E005 | Internal error | Unexpected conductor state | `Internal` |
//! | CND-E006 | Run deadline exceeded | A workflow run outlived the deadline its caller set | `RunDeadlineExceeded` |
//!
//! See `.agents/instructions/sdd-tdd.instructions.md` for the
//! workspace-wide SDD/TDD and error-handling reference.

use std::path::PathBuf;

use mediapm_cas::CasError;
use thiserror::Error;

/// Error type for all conductor operations.
#[derive(Debug, Error)]
pub enum ConductorError {
    /// Workflow-level error (invalid config, missing tools, etc.).
    #[error("{0}")]
    Workflow(String),

    /// CAS-level error forwarded from the CAS implementation.
    #[error("CAS error: {0}")]
    Cas(#[from] CasError),

    /// Serialization error (JSON encode/decode, Nickel eval, etc.).
    #[error("serialization error: {0}")]
    Serialization(String),

    /// I/O error with context.
    #[error("I/O error {operation:?} on `{path}`: {source}")]
    Io {
        /// Description of the failed operation.
        operation: String,
        /// Path involved in the I/O operation.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },

    /// Internal conductor error (unexpected state, invariants, etc.).
    #[error("internal conductor error: {0}")]
    Internal(String),

    /// An executable process exited with a non-accepted exit code.
    #[error("executable process '{command}' exited with code {exit_code}: {stderr}")]
    ProcessExited {
        /// Command that was executed.
        command: String,
        /// Exit code reported by the process.
        exit_code: i32,
        /// Captured stderr (lossily decoded at capture time).
        stderr: String,
    },

    /// A workflow run outlived the `deadline` its caller passed in
    /// [`crate::RunWorkflowOptions`].
    ///
    /// The coordinator stops the run's in-flight step children and drains it
    /// before answering with this, so the caller may start another run right
    /// away. The message names no budget: the caller set the deadline and
    /// knows the budget it came from.
    #[error("workflow run exceeded the deadline set by its caller")]
    RunDeadlineExceeded,
}

impl ConductorError {
    /// Builds an `Io` variant with the given operation description, path, and source.
    #[must_use]
    pub fn io(
        operation: impl Into<String>,
        path: impl Into<PathBuf>,
        source: std::io::Error,
    ) -> Self {
        Self::Io { operation: operation.into(), path: path.into(), source }
    }

    /// Builds an `Internal` variant with a formatted RPC error message.
    #[must_use]
    pub fn rpc_error(service: &str, err: impl std::fmt::Display) -> Self {
        Self::Internal(format!("RPC call to '{service}' failed: {err}"))
    }
}

/// Why a conductor shutdown did not finish cleanly.
#[derive(Debug, Error)]
pub enum ShutdownError {
    /// The actor stopped with an error.
    #[error("shutdown failed: {0}")]
    Stop(Box<ConductorError>),
    /// The runtime tmp directory could not be removed.
    #[error("runtime tmp removal failed: {0}")]
    TmpRemoval(Box<ConductorError>),
    /// Both steps failed.
    #[error("shutdown failed ({stop}) and runtime tmp removal failed ({tmp})")]
    Both {
        /// Actor-stop failure.
        stop: Box<ConductorError>,
        /// Tmp-removal failure.
        tmp: Box<ConductorError>,
    },
}

impl ShutdownError {
    /// Pairs the two step outcomes, returning `Ok` only when both succeeded.
    #[must_use]
    pub fn from_steps(
        stop: Result<(), ConductorError>,
        tmp: Result<(), ConductorError>,
    ) -> Option<Self> {
        match (stop, tmp) {
            (Ok(()), Ok(())) => None,
            (Err(stop), Ok(())) => Some(Self::Stop(Box::new(stop))),
            (Ok(()), Err(tmp)) => Some(Self::TmpRemoval(Box::new(tmp))),
            (Err(stop), Err(tmp)) => Some(Self::Both { stop: Box::new(stop), tmp: Box::new(tmp) }),
        }
    }

    /// Builds a `Both` variant from the two step failures.
    #[must_use]
    pub fn both(stop: ConductorError, tmp: ConductorError) -> Self {
        Self::Both { stop: Box::new(stop), tmp: Box::new(tmp) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[test]
    fn shutdown_reports_both_failures_when_stop_and_tmp_removal_fail() {
        let stop = ConductorError::Workflow("stop failed".to_owned());
        let tmp = ConductorError::Io {
            operation: "remove".to_owned(),
            path: "tmp".into(),
            source: io::Error::other("busy"),
        };
        let error = ShutdownError::both(stop, tmp);
        assert_eq!(
            error.to_string(),
            "shutdown failed (stop failed) and runtime tmp removal failed (I/O error \"remove\" on `tmp`: busy)"
        );
    }
}

//! Typed mediapm-owned diagnostics and rendering helpers.
//!
//! Mediapm owns tool-sync, materialization, state-save/tool-hint consequence,
//! and configuration/service diagnostics. Human rendering is flattened through
//! the shared report block primitives; library/JSON consumers keep the typed
//! data and `MediaPmError` chains.

use std::sync::Arc;

use mediapm_utils::report::{
    DiagnosticLine, DiagnosticOwner, DiagnosticSeverity, DiagnosticSink,
    format_diagnostic_error_block, format_diagnostic_warning_line,
};
use serde::{Deserialize, Serialize};

use crate::error::MediaPmError;

/// Subject of a mediapm-owned diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaPmDiagnosticSubject {
    /// Tool sync / provisioning.
    ToolSync,
    /// Materialization of managed hierarchy outputs.
    Materialization,
    /// Persisting mediapm state after a workflow failure.
    StateSave,
    /// Tool-sync hint evaluation after a workflow failure.
    ToolSyncHint,
    /// Configuration or service-level error.
    Configuration,
    /// Service/runtime error not covered by a narrower subject.
    Service,
}

/// Context attached to a mediapm diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaPmDiagnosticContext {
    /// A consequence observed after a workflow failure was already reported.
    AfterWorkflowFailure,
}

impl MediaPmDiagnosticContext {
    /// Human label appended/rendered as context.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::AfterWorkflowFailure => "after workflow failure",
        }
    }
}

/// A typed mediapm-owned diagnostic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaPmDiagnostic {
    /// Diagnostic owner.
    pub owner: DiagnosticOwner,
    /// Diagnostic severity.
    pub severity: DiagnosticSeverity,
    /// Diagnostic subject.
    pub subject: MediaPmDiagnosticSubject,
    /// Optional context.
    pub context: Option<MediaPmDiagnosticContext>,
    /// Headline rendered after the glyph.
    pub headline: String,
    /// Indented detail lines.
    pub details: Vec<DiagnosticLine>,
}

impl MediaPmDiagnostic {
    /// Builds a warning diagnostic.
    #[must_use]
    pub fn warning(
        subject: MediaPmDiagnosticSubject,
        headline: impl Into<String>,
        details: Vec<DiagnosticLine>,
    ) -> Self {
        Self {
            owner: DiagnosticOwner::Mediapm,
            severity: DiagnosticSeverity::Warning,
            subject,
            context: None,
            headline: headline.into(),
            details,
        }
    }

    /// Builds an error diagnostic.
    #[must_use]
    pub fn error(
        subject: MediaPmDiagnosticSubject,
        headline: impl Into<String>,
        details: Vec<DiagnosticLine>,
    ) -> Self {
        Self {
            owner: DiagnosticOwner::Mediapm,
            severity: DiagnosticSeverity::Error,
            subject,
            context: None,
            headline: headline.into(),
            details,
        }
    }

    /// Attaches a context to this diagnostic.
    #[must_use]
    pub fn with_context(mut self, context: MediaPmDiagnosticContext) -> Self {
        self.context = Some(context);
        self
    }

    /// Renders this diagnostic as a warning line.
    #[must_use]
    pub fn render_warning_line(&self) -> String {
        format_diagnostic_warning_line(&self.headline)
    }

    /// Renders this diagnostic as an error block.
    #[must_use]
    pub fn render_error_block(&self) -> String {
        format_diagnostic_error_block(&self.headline, &self.details)
    }
}

/// Emits a mediapm diagnostic through a sink when present.
pub fn emit_diagnostic(
    sink: Option<&Arc<dyn DiagnosticSink + Send + Sync>>,
    diagnostic: &MediaPmDiagnostic,
) {
    let Some(sink) = sink else {
        return;
    };
    match diagnostic.severity {
        DiagnosticSeverity::Warning => sink.emit_warning(&diagnostic.render_warning_line()),
        DiagnosticSeverity::Error => sink.emit_error(&diagnostic.render_error_block()),
    }
}

/// Emits a warning line through a mediapm-owned sink when present.
pub fn emit_warning_line(sink: Option<&Arc<dyn DiagnosticSink + Send + Sync>>, message: &str) {
    let Some(sink) = sink else {
        return;
    };
    sink.emit_warning(&format_diagnostic_warning_line(message));
}

/// Emits an error block through a mediapm-owned sink when present.
pub fn emit_error_block(
    sink: Option<&Arc<dyn DiagnosticSink + Send + Sync>>,
    headline: &str,
    details: &[DiagnosticLine],
) {
    let Some(sink) = sink else {
        return;
    };
    sink.emit_error(&format_diagnostic_error_block(headline, details));
}

/// Renders a `MediaPmError` as a flattened human error block.
///
/// The headline is the error's display message; detail lines include
/// suggestion/source chain information where available.
#[must_use]
pub fn render_error_block(error: &MediaPmError) -> String {
    let (headline, details) = error_headline_and_details(error);
    format_diagnostic_error_block(headline, &details)
}

/// Returns the headline and flattened detail lines for a `MediaPmError`.
#[must_use]
pub fn error_headline_and_details(error: &MediaPmError) -> (String, Vec<DiagnosticLine>) {
    match error {
        MediaPmError::WorkflowFailureReported { message, .. } => {
            // The message is the library chain preserving failed/blocked detail.
            // Human rendering for this variant is the already-reported conductor
            // block plus mediapm-owned diagnostics rendered separately by the
            // caller; the headline here is only for generic callers.
            let mut lines = message.lines();
            let headline = lines.next().unwrap_or("workflow failed").to_owned();
            let details = lines.map(|line| DiagnosticLine::new(0, line.to_owned())).collect();
            (headline, details)
        }
        MediaPmError::ConfigValidation { code, context, detail, suggestion } => (
            format!("error[{code}] {context}: {detail}"),
            vec![DiagnosticLine::new(0, format!("suggestion: {suggestion}"))],
        ),
        MediaPmError::Io { operation, path, source } => (
            format!("I/O error while {operation}"),
            vec![
                DiagnosticLine::new(0, format!("path: {}", path.display())),
                DiagnosticLine::new(0, format!("source: {source}")),
            ],
        ),
        MediaPmError::ConductorDocument { operation, path, detail } => (
            format!("conductor document error while {operation}"),
            vec![
                DiagnosticLine::new(0, format!("path: {}", path.display())),
                DiagnosticLine::new(0, format!("detail: {detail}")),
            ],
        ),
        MediaPmError::Conductor(source) => {
            let details = flattened_conductor_error_details(source, 0);
            ("conductor error".to_owned(), details)
        }
        MediaPmError::ConductorShutdown(source) => (
            "conductor shutdown error".to_owned(),
            vec![DiagnosticLine::new(0, source.to_string())],
        ),
        MediaPmError::InvalidSource(message) => {
            ("invalid source URI".to_owned(), vec![DiagnosticLine::new(0, message.clone())])
        }
        MediaPmError::Workflow(message) => flatten_message("workflow error".to_owned(), message),
        MediaPmError::Serialization(message) => {
            flatten_message("serialization error".to_owned(), message)
        }
        MediaPmError::PhaseTimeout { phase, budget_secs } => (
            format!("sync phase '{}' exceeded its {}s budget", phase.as_str(), budget_secs),
            Vec::new(),
        ),
    }
}

fn flatten_message(headline: String, message: &str) -> (String, Vec<DiagnosticLine>) {
    let mut lines = message.lines();
    let Some(first) = lines.next() else {
        return (headline, Vec::new());
    };
    let rest: Vec<DiagnosticLine> =
        lines.map(|line| DiagnosticLine::new(0, line.to_owned())).collect();
    if rest.is_empty() {
        (format!("{headline}: {first}"), Vec::new())
    } else {
        let mut details = Vec::with_capacity(rest.len() + 1);
        details.push(DiagnosticLine::new(0, first.to_owned()));
        details.extend(rest);
        (headline, details)
    }
}

fn flattened_conductor_error_details(
    error: &(dyn std::error::Error + 'static),
    depth: u8,
) -> Vec<DiagnosticLine> {
    // Reuse conductor's flattener for conductor errors when possible.
    mediapm_conductor::diagnostics::flattened_error_detail_lines(error, depth)
}

/// Renders a mediapm diagnostic as a string (warning line or error block).
#[must_use]
pub fn render_diagnostic(diagnostic: &MediaPmDiagnostic) -> String {
    match diagnostic.severity {
        DiagnosticSeverity::Warning => diagnostic.render_warning_line(),
        DiagnosticSeverity::Error => diagnostic.render_error_block(),
    }
}

/// Renders mediapm diagnostics into one string, warnings then errors, each
/// terminated by a newline.
#[must_use]
pub fn render_diagnostics(diagnostics: &[MediaPmDiagnostic]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    for diagnostic in diagnostics.iter().filter(|d| d.severity == DiagnosticSeverity::Warning) {
        let _ = writeln!(out, "{}", diagnostic.render_warning_line());
    }
    for diagnostic in diagnostics.iter().filter(|d| d.severity == DiagnosticSeverity::Error) {
        let _ = writeln!(out, "{}", diagnostic.render_error_block());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warning_render_uses_shared_warning_line() {
        let diagnostic = MediaPmDiagnostic::warning(
            MediaPmDiagnosticSubject::ToolSync,
            "tool sync notice",
            Vec::new(),
        );
        let rendered = diagnostic.render_warning_line();
        assert!(rendered.contains("tool sync notice"));
        assert!(rendered.contains('Δ'));
    }

    #[test]
    fn error_block_renders_headline_and_details() {
        let diagnostic = MediaPmDiagnostic::error(
            MediaPmDiagnosticSubject::StateSave,
            "failed to save mediapm state",
            vec![DiagnosticLine::new(0, "path: /tmp/state.json")],
        )
        .with_context(MediaPmDiagnosticContext::AfterWorkflowFailure);
        let rendered = diagnostic.render_error_block();
        assert!(rendered.contains("failed to save mediapm state"));
        assert!(rendered.contains("path: /tmp/state.json"));
        assert!(rendered.contains('✗'));
    }

    #[test]
    fn config_validation_error_is_flattened() {
        let err = MediaPmError::ConfigValidation {
            code: "MPM-E001",
            context: "tool".to_owned(),
            detail: "bad".to_owned(),
            suggestion: "fix".to_owned(),
        };
        let block = render_error_block(&err);
        assert!(block.contains("error[MPM-E001] tool: bad"));
        assert!(block.contains("suggestion: fix"));
        assert!(!block.contains("Error:"));
    }

    /// A workflow failure reported after conductor emission keeps secondary
    /// mediapm diagnostics for callers to render without duplicating the
    /// conductor headline.
    #[test]
    fn workflow_failure_reported_preserves_secondary_diagnostics() {
        let err = MediaPmError::WorkflowFailureReported {
            message: "workflow failed before materialization: 1 failed step(s), 0 blocked step(s)\n- step 'x' failed".to_owned(),
            diagnostics: vec![
                MediaPmDiagnostic::warning(
                    MediaPmDiagnosticSubject::ToolSync,
                    "stale tool payload could not be removed",
                    Vec::new(),
                )
                .with_context(MediaPmDiagnosticContext::AfterWorkflowFailure),
                MediaPmDiagnostic::error(
                    MediaPmDiagnosticSubject::StateSave,
                    "failed to save mediapm state after workflow failure: permission denied",
                    vec![DiagnosticLine::new(0, "path: /tmp/state.json".to_owned())],
                )
                .with_context(MediaPmDiagnosticContext::AfterWorkflowFailure),
            ],
        };

        let (headline, details) = error_headline_and_details(&err);
        assert_eq!(
            headline,
            "workflow failed before materialization: 1 failed step(s), 0 blocked step(s)"
        );
        assert!(details.iter().any(|line| line.text.contains("step 'x' failed")));
        assert_eq!(err.code(), "MPM-E013");

        let MediaPmError::WorkflowFailureReported { diagnostics, .. } = err else {
            panic!("expected WorkflowFailureReported");
        };
        assert_eq!(diagnostics.len(), 2);
        assert_eq!(diagnostics[0].subject, MediaPmDiagnosticSubject::ToolSync);
        assert_eq!(diagnostics[1].subject, MediaPmDiagnosticSubject::StateSave);
        assert!(
            diagnostics
                .iter()
                .all(|d| { d.context == Some(MediaPmDiagnosticContext::AfterWorkflowFailure) })
        );
    }
}

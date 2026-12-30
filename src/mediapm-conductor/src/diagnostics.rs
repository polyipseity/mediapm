//! Typed conductor-owned diagnostics and their renderers.

use std::sync::Arc;

use mediapm_utils::report::{
    DiagnosticLine, DiagnosticOwner, DiagnosticSeverity, DiagnosticSink,
    format_diagnostic_error_block, format_diagnostic_warning_line,
};
use serde::{Deserialize, Serialize};

use crate::api::{BlockedStepDetail, FailedStepDetail, RunSummary, StepFailureDetail};

/// Optional workflow-failure context supplied by the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowFailureContext {
    /// The run failed before materialization.
    BeforeMaterialization,
}

impl WorkflowFailureContext {
    /// Human label appended to a workflow failure headline.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::BeforeMaterialization => "before materialization",
        }
    }
}

/// Subject of a conductor-owned warning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConductorWarningSubject {
    /// A step-output allocation/write/prune warning.
    StepOutputs,
}

/// A typed conductor-owned warning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConductorWarning {
    /// Diagnostic owner.
    pub owner: DiagnosticOwner,
    /// Diagnostic severity.
    pub severity: DiagnosticSeverity,
    /// Warning subject.
    pub subject: ConductorWarningSubject,
    /// Headline rendered after the warning glyph.
    pub headline: String,
    /// Optional detail lines (normally empty for warnings).
    pub details: Vec<DiagnosticLine>,
}

impl ConductorWarning {
    /// Builds a step-outputs warning from an existing summary warning string.
    #[must_use]
    pub fn step_outputs(message: impl Into<String>) -> Self {
        Self {
            owner: DiagnosticOwner::Conductor,
            severity: DiagnosticSeverity::Warning,
            subject: ConductorWarningSubject::StepOutputs,
            headline: message.into(),
            details: Vec::new(),
        }
    }

    /// Renders this warning as one `Δ {headline}` line.
    #[must_use]
    pub fn render_line(&self) -> String {
        format_diagnostic_warning_line(&self.headline)
    }
}

/// Subject of a conductor-owned failure diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConductorFailureSubject {
    /// A workflow run failed.
    WorkflowFailure,
    /// One workflow step failed.
    FailedStep,
    /// One workflow step was blocked by a failed ancestor.
    BlockedStep,
}

/// A typed diagnostic for one failed step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedStepDiagnostic {
    /// Diagnostic owner.
    pub owner: DiagnosticOwner,
    /// Diagnostic severity.
    pub severity: DiagnosticSeverity,
    /// Diagnostic subject.
    pub subject: ConductorFailureSubject,
    /// Optional workflow-failure context.
    pub context: Option<WorkflowFailureContext>,
    /// Headline rendered for the failed step.
    pub headline: String,
    /// Detail lines for the failure.
    pub details: Vec<DiagnosticLine>,
}

impl FailedStepDiagnostic {
    /// Builds a diagnostic from one failed step record.
    #[must_use]
    pub fn from_failed_step(
        detail: &FailedStepDetail,
        context: Option<WorkflowFailureContext>,
    ) -> Self {
        let headline =
            format!("workflow '{}' step '{}' failed", detail.workflow_name, detail.step_id);
        let details = step_failure_detail_lines(&detail.failure, 1);
        Self {
            owner: DiagnosticOwner::Conductor,
            severity: DiagnosticSeverity::Error,
            subject: ConductorFailureSubject::FailedStep,
            context,
            headline,
            details,
        }
    }
}

/// A typed diagnostic for one blocked step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockedStepDiagnostic {
    /// Diagnostic owner.
    pub owner: DiagnosticOwner,
    /// Diagnostic severity.
    pub severity: DiagnosticSeverity,
    /// Diagnostic subject.
    pub subject: ConductorFailureSubject,
    /// Optional workflow-failure context.
    pub context: Option<WorkflowFailureContext>,
    /// Headline rendered for the blocked step.
    pub headline: String,
    /// Detail lines for the blocked step.
    pub details: Vec<DiagnosticLine>,
}

impl BlockedStepDiagnostic {
    /// Builds a diagnostic from one blocked step record.
    #[must_use]
    pub fn from_blocked_step(
        detail: &BlockedStepDetail,
        context: Option<WorkflowFailureContext>,
    ) -> Self {
        Self {
            owner: DiagnosticOwner::Conductor,
            severity: DiagnosticSeverity::Error,
            subject: ConductorFailureSubject::BlockedStep,
            context,
            headline: format!(
                "step '{}' blocked: ancestor '{}' failed",
                detail.step_id, detail.blocked_by
            ),
            details: Vec::new(),
        }
    }
}

/// A typed workflow-failure diagnostic aggregating failed and blocked steps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowFailureDiagnostic {
    /// Diagnostic owner.
    pub owner: DiagnosticOwner,
    /// Diagnostic severity.
    pub severity: DiagnosticSeverity,
    /// Diagnostic subject.
    pub subject: ConductorFailureSubject,
    /// Optional workflow-failure context.
    pub context: Option<WorkflowFailureContext>,
    /// Headline rendered for the workflow failure.
    pub headline: String,
    /// Detail lines (failed then blocked step entries).
    pub details: Vec<DiagnosticLine>,
}

impl WorkflowFailureDiagnostic {
    /// Builds a workflow failure diagnostic from a run summary.
    #[must_use]
    pub fn from_run_summary(
        workflow_name: &str,
        summary: &RunSummary,
        context: Option<WorkflowFailureContext>,
    ) -> Self {
        let headline = match context {
            Some(context) => format!("workflow '{}' failed {}", workflow_name, context.label()),
            None => format!("workflow '{workflow_name}' failed"),
        };
        let mut details = Vec::new();
        for failed in &summary.failed_step_details {
            details.push(DiagnosticLine::new(0, format!("step '{}' failed", failed.step_id)));
            details.extend(step_failure_detail_lines(&failed.failure, 1));
        }
        for blocked in &summary.blocked_step_details {
            details.push(DiagnosticLine::new(
                0,
                format!(
                    "step '{}' blocked: ancestor '{}' failed",
                    blocked.step_id, blocked.blocked_by
                ),
            ));
        }
        Self {
            owner: DiagnosticOwner::Conductor,
            severity: DiagnosticSeverity::Error,
            subject: ConductorFailureSubject::WorkflowFailure,
            context,
            headline,
            details,
        }
    }

    /// Renders this workflow failure as an error block.
    #[must_use]
    pub fn render_block(&self) -> String {
        format_diagnostic_error_block(&self.headline, &self.details)
    }
}

/// Renders a workflow-failure diagnostic block for a run summary.
#[must_use]
pub fn render_workflow_failure_block(
    workflow_name: &str,
    summary: &RunSummary,
    context: Option<WorkflowFailureContext>,
) -> String {
    WorkflowFailureDiagnostic::from_run_summary(workflow_name, summary, context).render_block()
}

/// Renders one conductor warning line.
#[must_use]
pub fn render_conductor_warning_line(warning: &ConductorWarning) -> String {
    warning.render_line()
}

/// Converts a run-summary warning string into a typed conductor warning.
#[must_use]
pub fn warning_from_summary_message(message: &str) -> ConductorWarning {
    ConductorWarning::step_outputs(message.to_owned())
}

/// Emits a warning line through a sink when present.
pub fn emit_warning(sink: Option<&Arc<dyn DiagnosticSink + Send + Sync>>, message: &str) {
    let Some(sink) = sink else {
        return;
    };
    let warning = warning_from_summary_message(message);
    sink.emit_warning(&warning.render_line());
}

/// Emits a workflow-failure block through a sink when present.
pub fn emit_workflow_failure(
    sink: Option<&Arc<dyn DiagnosticSink + Send + Sync>>,
    workflow_name: &str,
    summary: &RunSummary,
    context: Option<WorkflowFailureContext>,
) {
    let Some(sink) = sink else {
        return;
    };
    if summary.failed_steps == 0 && summary.blocked_steps == 0 {
        return;
    }
    sink.emit_error(&render_workflow_failure_block(workflow_name, summary, context));
}

/// Renders one top-level conductor error as a diagnostic block.
///
/// This is used by the CLI for transport/setup errors that have no run summary.
#[must_use]
pub fn render_error_diagnostic_block(
    error: &crate::error::ConductorError,
    context: Option<WorkflowFailureContext>,
) -> String {
    let headline = match context {
        Some(context) => format!("conductor error {label}", label = context.label()),
        None => "conductor error".to_owned(),
    };
    let details = flattened_error_detail_lines(error, 0);
    format_diagnostic_error_block(headline, &details)
}

/// Flattens an error into indented diagnostic detail lines.
#[must_use]
pub fn flattened_error_detail_lines(
    error: &(dyn std::error::Error + 'static),
    depth: u8,
) -> Vec<DiagnosticLine> {
    let mut lines = Vec::new();
    push_error_detail_lines(error, depth, &mut lines);
    lines
}

fn push_error_detail_lines(
    error: &(dyn std::error::Error + 'static),
    depth: u8,
    lines: &mut Vec<DiagnosticLine>,
) {
    match error.downcast_ref::<crate::error::ConductorError>() {
        Some(crate::error::ConductorError::ProcessExited { command, exit_code, stderr }) => {
            lines.push(DiagnosticLine::new(
                depth,
                format!("command '{command}' exited with code {exit_code}"),
            ));
            lines.extend(normalized_stderr_lines(stderr, depth));
        }
        Some(other) => {
            let text = other.to_string();
            lines.push(DiagnosticLine::new(depth, text.clone()));
            if let Some(source) = std::error::Error::source(other) {
                push_source_detail_lines(source, &text, depth.saturating_add(1), lines);
            }
        }
        None => {
            let text = error.to_string();
            lines.push(DiagnosticLine::new(depth, text.clone()));
            if let Some(source) = error.source() {
                push_source_detail_lines(source, &text, depth.saturating_add(1), lines);
            }
        }
    }
}

fn push_source_detail_lines(
    source: &(dyn std::error::Error + 'static),
    parent_text: &str,
    depth: u8,
    lines: &mut Vec<DiagnosticLine>,
) {
    let source_text = source.to_string();
    if !source_text.is_empty() && parent_text.contains(&source_text) {
        // The parent display already includes this source text; keep walking so
        // a deeper non-duplicated cause is not lost.
        if let Some(inner) = source.source() {
            push_source_detail_lines(inner, parent_text, depth, lines);
        }
        return;
    }
    push_error_detail_lines(source, depth, lines);
}

fn step_failure_detail_lines(failure: &StepFailureDetail, depth: u8) -> Vec<DiagnosticLine> {
    match failure {
        StepFailureDetail::ProcessExited { command, exit_code, stderr } => {
            let mut lines = vec![DiagnosticLine::new(
                depth,
                format!("command '{command}' exited with code {exit_code}"),
            )];
            lines.extend(normalized_stderr_lines(stderr, depth));
            lines
        }
        StepFailureDetail::Message(message) => {
            vec![DiagnosticLine::new(depth, message.clone())]
        }
    }
}

/// Normalizes captured stderr into diagnostic detail lines.
#[must_use]
pub fn normalized_stderr_lines(stderr: &str, depth: u8) -> Vec<DiagnosticLine> {
    let mut lines = Vec::new();
    for raw in stderr.lines() {
        let trimmed_end = raw.trim_end();
        if trimmed_end.trim().is_empty() {
            continue;
        }
        let trimmed_start = trimmed_end.trim_start();
        if is_suppressed_stderr_line(trimmed_start) {
            continue;
        }
        let normalized = strip_leading_error_prefix(trimmed_start);
        if normalized.trim().is_empty() {
            continue;
        }
        lines.push(DiagnosticLine::new(depth, normalized.to_owned()));
    }
    lines
}

fn is_suppressed_stderr_line(line: &str) -> bool {
    line.starts_with("Usage:") || line.starts_with("For more information")
}

fn strip_leading_error_prefix(line: &str) -> &str {
    line.strip_prefix("error:").map_or(line, str::trim_start)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::FailedStepDetail;

    #[test]
    fn normalized_stderr_lines_drop_noise_and_preserve_tip() {
        let stderr = "error: bad thing\n\nUsage: cmd [ARGS]\nFor more information try --help\ntip: try this\n  detail  \n";
        let lines = normalized_stderr_lines(stderr, 2);
        let rendered: Vec<(u8, String)> =
            lines.into_iter().map(|line| (line.depth, line.text)).collect();
        assert_eq!(
            rendered,
            vec![
                (2, "bad thing".to_owned()),
                (2, "tip: try this".to_owned()),
                (2, "detail".to_owned()),
            ]
        );
    }

    #[test]
    fn workflow_failure_block_renders_failed_and_blocked_steps() {
        let summary = RunSummary {
            total_steps: 2,
            executed_steps: 1,
            cached_steps: 0,
            failed_steps: 1,
            blocked_steps: 1,
            retried_steps: 0,
            failed_step_details: vec![FailedStepDetail {
                workflow_name: "wf".to_owned(),
                step_id: "a".to_owned(),
                failure: StepFailureDetail::ProcessExited {
                    command: "tool".to_owned(),
                    exit_code: 2,
                    stderr: "error: nope\nUsage: tool\n".to_owned(),
                },
            }],
            blocked_step_details: vec![BlockedStepDetail {
                step_id: "b".to_owned(),
                blocked_by: "a".to_owned(),
            }],
            step_outputs_dir: None,
            warnings: Vec::new(),
            elapsed: std::time::Duration::from_secs(0),
        };
        let block = render_workflow_failure_block("wf", &summary, None);
        assert_eq!(mediapm_utils::report::format_error_line("workflow 'wf' failed"), {
            let _ = &block;
            mediapm_utils::report::format_error_line("workflow 'wf' failed")
        });
        let plain = console::strip_ansi_codes(&block).into_owned();
        assert_eq!(
            plain,
            concat!(
                "✗ workflow 'wf' failed\n",
                "  step 'a' failed\n",
                "    command 'tool' exited with code 2\n",
                "    nope\n",
                "  step 'b' blocked: ancestor 'a' failed",
            )
        );
    }

    #[test]
    fn workflow_failure_context_is_rendered() {
        let summary = RunSummary {
            failed_steps: 1,
            failed_step_details: vec![FailedStepDetail {
                workflow_name: "wf".to_owned(),
                step_id: "a".to_owned(),
                failure: StepFailureDetail::Message("boom".to_owned()),
            }],
            ..RunSummary::default()
        };
        let plain = console::strip_ansi_codes(&render_workflow_failure_block(
            "wf",
            &summary,
            Some(WorkflowFailureContext::BeforeMaterialization),
        ))
        .into_owned();
        assert!(plain.starts_with("✗ workflow 'wf' failed before materialization\n"));
    }

    #[test]
    fn warning_rendering_uses_delta_headline() {
        let warning = ConductorWarning::step_outputs("step outputs: missing".to_owned());
        assert_eq!(
            console::strip_ansi_codes(&warning.render_line()).into_owned(),
            "Δ step outputs: missing"
        );
    }

    #[test]
    fn process_exited_display_is_preserved() {
        let err = crate::error::ConductorError::ProcessExited {
            command: "tool".to_owned(),
            exit_code: 7,
            stderr: "bad".to_owned(),
        };
        assert_eq!(err.to_string(), "executable process 'tool' exited with code 7: bad");
    }

    #[test]
    fn sink_capture_and_no_sink_silence() {
        struct CapturingSink(std::sync::Mutex<(Vec<String>, Vec<String>)>);

        impl DiagnosticSink for CapturingSink {
            fn emit_warning(&self, line: &str) {
                self.0.lock().expect("lock").0.push(line.to_owned());
            }

            fn emit_error(&self, block: &str) {
                self.0.lock().expect("lock").1.push(block.to_owned());
            }
        }

        let sink = Arc::new(CapturingSink(std::sync::Mutex::new((Vec::new(), Vec::new()))));
        let sink_dyn: Arc<dyn DiagnosticSink + Send + Sync> = sink.clone();
        emit_warning(Some(&sink_dyn), "step outputs: x");
        let none: Option<Arc<dyn DiagnosticSink + Send + Sync>> = None;
        emit_warning(none.as_ref(), "step outputs: y");
        emit_workflow_failure(
            none.as_ref(),
            "wf",
            &RunSummary { failed_steps: 1, ..RunSummary::default() },
            None,
        );

        let (warnings, errors) = sink.0.lock().expect("lock").clone();
        assert_eq!(warnings.len(), 1);
        assert_eq!(console::strip_ansi_codes(&warnings[0]).into_owned(), "Δ step outputs: x");
        assert_eq!(errors, Vec::<String>::new());
    }

    #[test]
    fn top_level_error_renders_as_diagnostic_block_without_debug_wrapper() {
        let err = crate::error::ConductorError::Workflow("unknown workflow 'nope'".to_owned());
        let rendered = render_error_diagnostic_block(&err, None);
        let plain = console::strip_ansi_codes(&rendered).into_owned();
        assert_eq!(plain, "✗ conductor error\n  unknown workflow 'nope'");
    }

    #[test]
    fn flattened_error_details_do_not_duplicate_source_already_in_display() {
        let cas_err = crate::error::ConductorError::Cas(mediapm_cas::CasError::InvalidArgument(
            "bad".to_owned(),
        ));
        let cas_lines = flattened_error_detail_lines(&cas_err, 0);
        assert_eq!(
            cas_lines.iter().map(|line| (line.depth, line.text.as_str())).collect::<Vec<_>>(),
            vec![(0, "CAS error: invalid argument: bad")]
        );

        let io_err = crate::error::ConductorError::io(
            "read",
            "/tmp/x",
            std::io::Error::other("disk exploded"),
        );
        let io_lines = flattened_error_detail_lines(&io_err, 0);
        assert_eq!(
            io_lines.iter().map(|line| (line.depth, line.text.as_str())).collect::<Vec<_>>(),
            vec![(0, "I/O error \"read\" on `/tmp/x`: disk exploded")]
        );
    }
}

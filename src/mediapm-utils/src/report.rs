//! One CLI output vocabulary for `mediapm`, `mediapm-conductor`, and `mediapm-cas`.
//!
//! This module is the single owner of every human-facing glyph, prefix,
//! spacing, style, stream, and block shape the three binaries print. Each line
//! class has a pure `format_*` function, exact-string testable without
//! capturing a stream, and a thin `print_*` wrapper where the line is printed
//! directly. No CLI or output module hand-writes `→`, `Δ`, `✓`, `–`, `✗`,
//! `warning:`, `error:`, or leading indentation on these lines.
//!
//! # Line classes
//!
//! - **Machine output** (raw stdout, never decorated or mixed with human
//!   lines): hashes from `mediapm-cas put`, blob bytes from `get`,
//!   tab-separated tables such as `conductor tool list`, JSON from `--json` or
//!   `conductor state compile`, shell completions, and `tool run`/`cas`
//!   passthrough streams.
//! - **Result line** ([`format_result_line`], stdout):
//!   `{icon} {op}    {k}={v}  {k}={v}    in {duration}`. [`StatusIcon`]
//!   carries the vocabulary: `✓` did work and succeeded, `–` nothing to do,
//!   `Δ` completed with warnings, `✗` failed or left work short.
//! - **State line** ([`format_state_line`], stdout): an icon plus a fixed
//!   `<Subject>: <state>` template.
//! - **Note line** ([`format_note_line`], column 0, `→ {message}`): contextual
//!   information; stdout when part of a report or pre-run context, stderr as
//!   standalone guidance through [`print_hint`].
//! - **Warning line** ([`format_warning_line`], stderr, column 0,
//!   `Δ {message}`): non-fatal degradation, with no `warning:` word prefix.
//! - **Error line** ([`format_error_line`], stderr, column 0, `✗ {message}`):
//!   every binary's top-level error path prints exactly one and exits non-zero.
//! - **Report block** ([`format_report_block`], stdout): a `<subject>:`
//!   heading followed by two-space-indented `  <key>: <value>` lines in stable
//!   order; [`format_report_item`] nests an item's facts one level deeper.
//! - **Rule** ([`format_rule`], stdout): a labelled, fixed-width `─` rule. The
//!   example entry points frame themselves with [`format_example_start`] and
//!   [`format_example_end`], put one rule between phases, and stack their
//!   metadata facts in [`format_example_section`] blocks. Examples are
//!   developer-facing, so the `example:` identity is theirs alone; the
//!   binaries' own output never prints one.
//!
//! Progress rendering is separate and unchanged.

use std::time::Duration;

use console::style;

/// Who owns a diagnostic line or block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DiagnosticOwner {
    /// A mediapm-owned diagnostic.
    Mediapm,
    /// A conductor-owned diagnostic.
    Conductor,
}

/// Severity of a diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DiagnosticSeverity {
    /// Non-fatal degradation.
    Warning,
    /// A failure.
    Error,
}

/// One indented detail line inside a rendered diagnostic block.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DiagnosticLine {
    /// Indentation depth; each level adds two spaces.
    pub depth: u8,
    /// Line text, rendered without a trailing newline.
    pub text: String,
}

impl DiagnosticLine {
    /// Creates a detail line at `depth`.
    #[must_use]
    pub fn new(depth: u8, text: impl Into<String>) -> Self {
        Self { depth, text: text.into() }
    }
}

/// Renders a warning diagnostic as one `Δ {headline}` line.
#[must_use]
pub fn format_diagnostic_warning_line(headline: impl std::fmt::Display) -> String {
    format_warning_line(headline)
}

/// Renders an error diagnostic block: one `✗ {headline}` line followed by
/// two-space-indented detail lines per depth.
#[must_use]
pub fn format_diagnostic_error_block(
    headline: impl std::fmt::Display,
    details: &[DiagnosticLine],
) -> String {
    use std::fmt::Write;
    let mut rendered = format_error_line(headline);
    for detail in details {
        let indent = "  ".repeat(usize::from(detail.depth) + 1);
        write!(rendered, "\n{indent}{}", detail.text).expect("writing to a String cannot fail");
    }
    rendered
}

/// Sink that receives rendered diagnostics from a library/service owner.
pub trait DiagnosticSink: Send + Sync {
    /// Emits one rendered warning line.
    fn emit_warning(&self, line: &str);
    /// Emits one rendered error block.
    fn emit_error(&self, block: &str);
}

/// A [`DiagnosticSink`] that writes warnings and errors to stderr.
#[derive(Debug, Default, Clone, Copy)]
pub struct StderrDiagnosticSink;

impl DiagnosticSink for StderrDiagnosticSink {
    fn emit_warning(&self, line: &str) {
        eprintln!("{line}");
    }

    fn emit_error(&self, block: &str) {
        eprintln!("{block}");
    }
}

/// Sink that receives rendered summary lines from a library/service owner.
///
/// Summary lines are human-readable step outcomes (`✓ tools ...`, `– workflow ...`).
/// Injection stays library-silent by default; callers that want terminal output
/// pass [`StdoutSummarySink`].
pub trait SummarySink: Send + Sync {
    /// Emits one rendered summary line without a trailing newline.
    fn emit_line(&self, line: &str);
}

/// A [`SummarySink`] that writes summary lines to stdout.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdoutSummarySink;

impl SummarySink for StdoutSummarySink {
    fn emit_line(&self, line: &str) {
        println!("{line}");
    }
}

/// The note-line marker (`→`), defined once for every note in all three CLIs.
const NOTE_GLYPH: &str = "\u{2192}";

/// The horizontal rule glyph (`─`), defined once for every labelled rule.
const RULE_GLYPH: &str = "\u{2500}";

/// Width, in characters, of every labelled rule line.
///
/// Fixed so stacked rules line up regardless of their labels. A label longer
/// than the width is never truncated: identity matters more than alignment.
const RULE_WIDTH: usize = 72;

/// Semantic status indicator used as the first visual element of a result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusIcon {
    /// Operation completed with changes applied.
    Success,
    /// Everything was already up to date — nothing changed.
    NoChange,
    /// Completed but with non-fatal degradation.
    Warning,
    /// Operation errored (handled as a reported error, not a panic).
    Error,
}

impl StatusIcon {
    /// The Unicode glyph for this icon.
    #[must_use]
    pub fn glyph(self) -> &'static str {
        match self {
            Self::Success => "\u{2713}",  // ✓
            Self::NoChange => "\u{2013}", // –
            Self::Warning => "\u{0394}",  // Δ
            Self::Error => "\u{2717}",    // ✗
        }
    }

    /// The glyph with terminal styling applied.
    #[must_use]
    pub fn styled_glyph(self) -> String {
        let g = self.glyph();
        match self {
            Self::Success => style(g).green().bold().to_string(),
            Self::NoChange => style(g).dim().to_string(),
            Self::Warning => style(g).yellow().bold().to_string(),
            Self::Error => style(g).red().bold().to_string(),
        }
    }
}

/// Renders one result line without printing it.
///
/// Pure: performs no I/O and is safe to call from tests. [`print_result`]
/// is the thin stdout wrapper around this function.
///
/// # Format
///
/// ```text
/// {icon} {bold_op}    {k}={v}  {k}={v}    in {duration}
/// ```
///
/// When `fields` is empty the trailing spaces and field list are omitted.
/// When `duration` is `None` the trailing `in ...` is omitted.
#[must_use]
pub fn format_result_line(
    icon: StatusIcon,
    op: &str,
    fields: &[(&str, &dyn std::fmt::Display)],
    duration: Option<Duration>,
) -> String {
    use std::fmt::Write;
    let mut line = String::new();

    // Icon + bold operation name
    write!(line, "{} {}", icon.styled_glyph(), style(op).bold()).ok();

    // Fields
    if !fields.is_empty() {
        line.push_str("    ");
        for (i, (k, v)) in fields.iter().enumerate() {
            if i > 0 {
                line.push_str("  ");
            }
            write!(line, "{k}={v}").ok();
        }
    }

    // Duration
    if let Some(d) = duration {
        write!(line, "  in {}", format_duration(d)).ok();
    }

    line
}

/// Print one result line to **stdout**.
///
/// See [`format_result_line`] for the formatting logic. This function is
/// a thin `println!` wrapper.
pub fn print_result(
    icon: StatusIcon,
    op: &str,
    fields: &[(&str, &dyn std::fmt::Display)],
    duration: Option<Duration>,
) {
    println!("{}", format_result_line(icon, op, fields, duration));
}

/// Print a non-fatal warning line to **stderr**.
pub fn print_warning(msg: impl std::fmt::Display) {
    eprintln!("{}", format_warning_line(msg));
}

/// Renders a warning line at column 0 without printing it.
///
/// `Δ {message}` with the yellow bold glyph of [`StatusIcon::Warning`].
#[must_use]
pub fn format_warning_line(message: impl std::fmt::Display) -> String {
    format!("{} {message}", StatusIcon::Warning.styled_glyph())
}

/// Print a hint line to **stderr** (suppressed by `--quiet`).
pub fn print_hint(msg: impl std::fmt::Display) {
    eprintln!("{}", format_note_line(msg));
}

/// Prints a note line to **stdout**.
pub fn print_note(message: impl std::fmt::Display) {
    println!("{}", format_note_line(message));
}

/// Renders a note line at column 0 without printing it.
///
/// `→ {message}` with a cyan bold marker. Report and pre-run notes go to
/// stdout; standalone guidance goes to stderr through [`print_hint`].
#[must_use]
pub fn format_note_line(message: impl std::fmt::Display) -> String {
    format!("{} {message}", style(NOTE_GLYPH).cyan().bold())
}

/// Renders a state line without printing it.
///
/// `{icon} {message}` for a fixed `<Subject>: <state>` template, such as the
/// auth summary (`✓ GitHub: logged in as octocat`). Goes to stdout.
#[must_use]
pub fn format_state_line(icon: StatusIcon, message: impl std::fmt::Display) -> String {
    format!("{} {message}", icon.styled_glyph())
}

/// Print a section heading to **stderr** with a dim underline.
pub fn print_heading(heading: &str) {
    eprintln!("{}", style(heading).bold());
    eprintln!("{}", style("\u{2500}".repeat(heading.len())).dim());
}

/// Print an error line to **stderr**.
pub fn print_error(msg: impl std::fmt::Display) {
    eprintln!("{}", format_error_line(msg));
}

/// Renders an error line at column 0 without printing it.
///
/// `✗ {message}` with the red bold glyph of [`StatusIcon::Error`]. This is the
/// one line every binary's top-level error path prints before exiting 1.
#[must_use]
pub fn format_error_line(message: impl std::fmt::Display) -> String {
    format!("{} {message}", StatusIcon::Error.styled_glyph())
}

/// Renders a multi-field report block without printing it.
///
/// `<subject>:` followed by one `  <key>: <value>` line per entry, in the
/// order given (no cross-key alignment). The block carries no trailing
/// newline; a caller printing it with `println!` supplies one.
#[must_use]
pub fn format_report_block(subject: &str, entries: &[(&str, &dyn std::fmt::Display)]) -> String {
    use std::fmt::Write;
    let mut rendered = String::new();
    write!(rendered, "{subject}:").expect("writing to a String cannot fail");
    for (key, value) in entries {
        write!(rendered, "\n  {key}: {value}").expect("writing to a String cannot fail");
    }
    rendered
}

/// Renders one nested report item without printing it.
///
/// `  <item>:` followed by one `    <key>: <value>` line per entry. The item
/// starts at the two-space depth a report block's fields use, so it can follow
/// a block or a result line directly.
#[must_use]
pub fn format_report_item(item: &str, entries: &[(&str, &dyn std::fmt::Display)]) -> String {
    use std::fmt::Write;
    let mut rendered = String::new();
    write!(rendered, "  {item}:").expect("writing to a String cannot fail");
    for (key, value) in entries {
        write!(rendered, "\n    {key}: {value}").expect("writing to a String cannot fail");
    }
    rendered
}

/// Renders a labelled fixed-width rule without printing it.
///
/// `── {label} ─────…`, padded with `─` to a fixed width. The label is bold
/// and the rule glyphs dim. Examples use it as their `example: <name>`
/// identity and as a phase separator; no product line does.
#[must_use]
pub fn format_rule(label: &str) -> String {
    // "── " before the label and one space after it.
    let used = RULE_GLYPH.chars().count() * 2 + 2 + label.chars().count();
    let padding = RULE_WIDTH.saturating_sub(used);
    format!(
        "{}{}{}",
        style(format!("{RULE_GLYPH}{RULE_GLYPH} ")).dim(),
        style(label).bold(),
        style(format!(" {}", RULE_GLYPH.repeat(padding))).dim(),
    )
}

/// Renders an example's opening identity rule: `example: <name>`.
///
/// Paired with [`format_example_end`] so a transcript's start and end name the
/// same example. Labels are lowercase like every other human label; only the
/// name itself keeps its spelling.
#[must_use]
pub fn format_example_start(name: &str) -> String {
    format_rule(&format!("example: {name}"))
}

/// Renders an example's closing identity rule: `example: <name>: done`.
///
/// The `: done` suffix is what tells the end of one example from its start; the
/// `example: <name>` identity itself is shared with [`format_example_start`].
#[must_use]
pub fn format_example_end(name: &str) -> String {
    format_rule(&format!("example: {name}: done"))
}

/// Renders one example metadata section without printing it.
///
/// A `── {label} ──` rule followed by one `→ {fact}` note per fact. Examples use
/// it for the `start` block that opens a run's metadata and the `result` block
/// that closes it, so neither the section rule nor the arrow is hand-written
/// and both blocks keep one shape.
#[must_use]
pub fn format_example_section(
    label: &str,
    facts: impl IntoIterator<Item = impl std::fmt::Display>,
) -> String {
    use std::fmt::Write;
    let mut rendered = format_rule(label);
    for fact in facts {
        write!(rendered, "\n{}", format_note_line(fact)).expect("writing to a String cannot fail");
    }
    rendered
}

/// Renders diagnostic streams: warnings first, then errors, one line each.
///
/// The returned string ends with a newline per line so it can be printed to
/// stderr as a whole, which is what a report's captured diagnostics need.
#[must_use]
pub fn render_diagnostics(
    warnings: &[impl std::fmt::Display],
    errors: &[impl std::fmt::Display],
) -> String {
    use std::fmt::Write;
    let mut rendered = String::new();
    for warning in warnings {
        writeln!(rendered, "{}", format_warning_line(warning))
            .expect("writing to a String cannot fail");
    }
    for error in errors {
        writeln!(rendered, "{}", format_error_line(error))
            .expect("writing to a String cannot fail");
    }
    rendered
}

/// Formats a phase duration for sync summary lines as seconds with one decimal.
///
/// The phase summary lines use this compact shape so the duration sits after the
/// step label without changing the counter layout: `12.3s`.
#[must_use]
pub fn format_phase_duration(d: Duration) -> String {
    format!("{:.1}s", d.as_secs_f64())
}

/// Renders one summary step line: icon, label, measured phase duration, then counters.
///
/// The shape is shared by mediapm and conductor so step-owned summary lines
/// keep one vocabulary: `{icon} {label} {duration} k=v ...`.
#[must_use]
pub fn format_summary_step_line(
    icon: StatusIcon,
    label: &str,
    elapsed: Duration,
    counters: &[(&str, usize)],
) -> String {
    use std::fmt::Write;
    let duration = format_phase_duration(elapsed);
    let mut line = format!("{} {label} {duration}", icon.styled_glyph());
    for (name, value) in counters {
        line.push(' ');
        write!(line, "{name}={value}").expect("writing to a String cannot fail");
    }
    line
}

/// Renders a skipped summary step line: no-change glyph, label, and `skipped`.
///
/// Nothing ran, so no counters are rendered.
#[must_use]
pub fn format_skipped_summary_step_line(label: &str) -> String {
    format!("{} {label}  skipped", StatusIcon::NoChange.styled_glyph())
}

/// Renders the demo result elapsed note: `→ elapsed: 12.345 s` (seconds, 3 decimals).
///
/// The value is a note line so the arrow comes from the shared note renderer,
/// not from a hand-written glyph at the call site.
#[must_use]
pub fn format_elapsed_note(d: Duration) -> String {
    format_note_line(format!("elapsed: {:.3} s", d.as_secs_f64()))
}

/// Format a duration in a human-friendly compact form.
///
/// Ranges: `< 1s` → `0.01s` precision; `1-9s` → `1.00s` precision;
/// `10-59s` → whole seconds; `1-59m` → `{m}m {s}s`; `≥ 1h` → `{h}h {m}m {s}s`.
#[must_use]
pub fn format_duration(d: Duration) -> String {
    let secs = d.as_secs();
    if secs >= 3600 {
        let h = secs / 3600;
        let m = (secs % 3600) / 60;
        let s = secs % 60;
        format!("{h}h {m}m {s}s")
    } else if secs >= 60 {
        let m = secs / 60;
        let s = secs % 60;
        format!("{m}m {s}s")
    } else if secs >= 10 {
        format!("{secs}s")
    } else {
        // Show sub-second precision for short durations
        let ms = d.subsec_millis();
        if secs > 0 || ms >= 100 {
            let mut cs = (ms + 5) / 10; // round to centiseconds
            let mut s = secs;
            if cs >= 100 {
                s += 1;
                cs -= 100;
            }
            format!("{s}.{cs:02}s")
        } else {
            format!("{:.2}s", d.as_secs_f64())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Strips styling so an assertion reads the grammar, not the terminal.
    fn plain(line: &str) -> String {
        console::strip_ansi_codes(line).into_owned()
    }

    #[test]
    fn format_duration_sub_second() {
        assert_eq!(format_duration(Duration::from_millis(5)), "0.01s");
        assert_eq!(format_duration(Duration::from_millis(50)), "0.05s");
        assert_eq!(format_duration(Duration::from_millis(999)), "1.00s");
    }

    #[test]
    fn format_duration_seconds() {
        assert_eq!(format_duration(Duration::from_secs(1)), "1.00s");
        assert_eq!(format_duration(Duration::from_secs(9)), "9.00s");
        assert_eq!(format_duration(Duration::from_secs(10)), "10s");
        assert_eq!(format_duration(Duration::from_secs(42)), "42s");
    }

    #[test]
    fn format_duration_minutes() {
        assert_eq!(format_duration(Duration::from_mins(1)), "1m 0s");
        assert_eq!(format_duration(Duration::from_secs(90)), "1m 30s");
        assert_eq!(format_duration(Duration::from_secs(3599)), "59m 59s");
    }

    #[test]
    fn format_duration_hours() {
        assert_eq!(format_duration(Duration::from_hours(1)), "1h 0m 0s");
        assert_eq!(format_duration(Duration::from_secs(3661)), "1h 1m 1s");
    }

    #[test]
    fn note_line_starts_at_column_zero_with_the_arrow() {
        assert_eq!(
            plain(&format_note_line("step outputs: /tmp/run")),
            "\u{2192} step outputs: /tmp/run"
        );
    }

    #[test]
    fn warning_line_starts_at_column_zero_with_delta() {
        assert_eq!(
            plain(&format_warning_line("tool sync degraded")),
            "\u{0394} tool sync degraded"
        );
    }

    #[test]
    fn error_line_starts_at_column_zero_with_cross() {
        assert_eq!(plain(&format_error_line("store unavailable")), "\u{2717} store unavailable");
    }

    #[test]
    fn state_line_pairs_the_icon_with_a_fixed_state_template() {
        assert_eq!(
            plain(&format_state_line(StatusIcon::Success, "GitHub: logged in")),
            "\u{2713} GitHub: logged in"
        );
        assert_eq!(
            plain(&format_state_line(StatusIcon::NoChange, "GitHub: not logged in")),
            "\u{2013} GitHub: not logged in"
        );
        assert_eq!(
            plain(&format_state_line(StatusIcon::Warning, "MusicBrainz: expired")),
            "\u{0394} MusicBrainz: expired"
        );
        assert_eq!(
            plain(&format_state_line(StatusIcon::Error, "AcoustID: rejected")),
            "\u{2717} AcoustID: rejected"
        );
    }

    #[test]
    fn result_line_keeps_its_field_grammar() {
        assert_eq!(
            plain(&format_result_line(
                StatusIcon::Success,
                "gc",
                &[("status", &"completed"), ("orphans_removed", &0usize)],
                None,
            )),
            "\u{2713} gc    status=completed  orphans_removed=0",
        );
        assert_eq!(
            plain(&format_result_line(StatusIcon::NoChange, "gc", &[], None)),
            "\u{2013} gc",
        );
    }

    #[test]
    fn report_block_indents_fields_under_its_subject_in_given_order() {
        assert_eq!(
            plain(&format_report_block(
                "conductor gc",
                &[("last converged epoch", &42u64), ("recorded instances", &0usize)],
            )),
            "conductor gc:\n  last converged epoch: 42\n  recorded instances: 0",
        );
    }

    #[test]
    fn report_item_indents_nested_facts_one_level_deeper() {
        assert_eq!(
            plain(&format_report_item(
                "abc123",
                &[("full", &"/store/abc123"), ("delta", &"/store/abc123.delta")],
            )),
            "  abc123:\n    full: /store/abc123\n    delta: /store/abc123.delta",
        );
    }

    #[test]
    fn rule_is_labelled_and_padded_to_the_fixed_width() {
        let rule = plain(&format_rule("phase one"));
        assert_eq!(rule, format!("\u{2500}\u{2500} phase one {}", "\u{2500}".repeat(59)));
        assert_eq!(rule.chars().count(), RULE_WIDTH);
    }

    #[test]
    fn a_label_longer_than_the_width_is_kept_whole() {
        let label = "x".repeat(RULE_WIDTH);
        let rule = plain(&format_rule(&label));
        assert!(rule.contains(&label), "the label is never truncated: {rule}");
        assert!(rule.chars().count() > RULE_WIDTH, "an overlong rule simply grows: {rule}");
    }

    #[test]
    fn example_start_and_end_share_the_identity() {
        assert_eq!(
            plain(&format_example_start("cas_demo")),
            format!("\u{2500}\u{2500} example: cas_demo {}", "\u{2500}".repeat(51)),
        );
        assert_eq!(
            plain(&format_example_end("cas_demo")),
            format!("\u{2500}\u{2500} example: cas_demo: done {}", "\u{2500}".repeat(45)),
        );
    }

    #[test]
    fn example_section_stacks_arrow_notes_under_its_rule() {
        assert_eq!(
            plain(&format_example_section("start", ["sync executed: pending"])),
            format!(
                "\u{2500}\u{2500} start {}\n\u{2192} sync executed: pending",
                "\u{2500}".repeat(63)
            ),
        );
        assert_eq!(
            plain(&format_example_section(
                "result",
                [
                    String::from("generated outputs root: /tmp/out"),
                    String::from("sync executed: true"),
                ],
            )),
            format!(
                "\u{2500}\u{2500} result {}\n\u{2192} generated outputs root: /tmp/out\n\u{2192} sync executed: true",
                "\u{2500}".repeat(62)
            ),
        );
    }

    #[test]
    fn diagnostics_render_warnings_before_errors_one_per_line() {
        assert_eq!(
            plain(&render_diagnostics(
                &["slow network".to_string()],
                &["blob unreadable".to_string()]
            )),
            "\u{0394} slow network\n\u{2717} blob unreadable\n",
        );
    }

    #[test]
    fn diagnostic_warning_line_keeps_one_delta_headline() {
        assert_eq!(
            plain(&format_diagnostic_warning_line("step outputs: allocation failed")),
            "\u{0394} step outputs: allocation failed"
        );
    }

    #[test]
    fn diagnostic_error_block_indents_details_by_depth() {
        let block = format_diagnostic_error_block(
            "workflow 'default' failed",
            &[
                DiagnosticLine::new(0, "step 'a' failed: boom"),
                DiagnosticLine::new(1, "command exited with code 7"),
                DiagnosticLine::new(1, "detail line"),
                DiagnosticLine::new(0, "step 'b' blocked: ancestor 'a' failed"),
            ],
        );
        assert_eq!(
            plain(&block),
            concat!(
                "\u{2717} workflow 'default' failed\n",
                "  step 'a' failed: boom\n",
                "    command exited with code 7\n",
                "    detail line\n",
                "  step 'b' blocked: ancestor 'a' failed",
            )
        );
    }

    #[test]
    fn diagnostic_error_block_with_no_details_is_one_headline_line() {
        assert_eq!(
            plain(&format_diagnostic_error_block("config invalid", &[])),
            "\u{2717} config invalid"
        );
    }

    #[test]
    fn diagnostic_sink_emission_captures_rendered_lines() {
        struct CapturingSink(std::sync::Mutex<(Vec<String>, Vec<String>)>);
        impl DiagnosticSink for CapturingSink {
            fn emit_warning(&self, line: &str) {
                self.0.lock().expect("lock").0.push(line.to_owned());
            }

            fn emit_error(&self, block: &str) {
                self.0.lock().expect("lock").1.push(block.to_owned());
            }
        }

        let sink = CapturingSink(std::sync::Mutex::new((Vec::new(), Vec::new())));
        let warning = format_diagnostic_warning_line("step outputs: /tmp/run");
        let error = format_diagnostic_error_block(
            "workflow failed",
            &[DiagnosticLine::new(0, "step 'x' failed: bad")],
        );
        sink.emit_warning(&warning);
        sink.emit_error(&error);

        let (warnings, errors) = sink.0.into_inner().expect("lock");
        assert_eq!(warnings, vec![warning.clone()]);
        assert_eq!(errors, vec![error.clone()]);
        assert_eq!(plain(&warnings[0]), "\u{0394} step outputs: /tmp/run");
        assert_eq!(plain(&errors[0]), "\u{2717} workflow failed\n  step 'x' failed: bad");
    }

    #[test]
    fn no_sink_means_no_emission() {
        let sink: Option<&dyn DiagnosticSink> = None;
        // No sink means no printing/emission: the branch is simply not taken.
        if let Some(sink) = sink {
            sink.emit_warning("should not happen");
            sink.emit_error("should not happen");
            panic!("no sink must not emit");
        }
        // Reaching here proves the no-sink path is silent.
    }

    #[test]
    fn every_status_icon_has_a_distinct_glyph() {
        let glyphs = [
            StatusIcon::Success.glyph(),
            StatusIcon::NoChange.glyph(),
            StatusIcon::Warning.glyph(),
            StatusIcon::Error.glyph(),
        ];
        let unique: std::collections::BTreeSet<_> = glyphs.iter().collect();
        assert_eq!(unique.len(), glyphs.len(), "the icon vocabulary must not repeat a glyph");
    }

    /// The styled contract is real, not only the plain grammar the other tests
    /// read: with colours forced on, every icon and the note marker emits ANSI.
    ///
    /// Other tests strip styling, so this is the one place the cyan/yellow/red
    /// bold decision is observed. They remain correct while colours are on
    /// because `plain` strips whatever was emitted.
    #[test]
    fn format_summary_step_line_renders_icon_label_duration_and_counters() {
        let line = format_summary_step_line(
            StatusIcon::Success,
            "tools",
            Duration::from_millis(12_300),
            &[("added", 2), ("updated", 0), ("unchanged", 6), ("removed", 0)],
        );
        assert_eq!(plain(&line), "✓ tools 12.3s added=2 updated=0 unchanged=6 removed=0");
    }

    #[test]
    fn format_skipped_summary_step_line_renders_no_change_and_label() {
        assert_eq!(plain(&format_skipped_summary_step_line("workflow")), "– workflow  skipped");
    }

    #[test]
    fn glyphs_carry_their_style_when_colors_are_enabled() {
        console::set_colors_enabled(true);
        let styled = [
            StatusIcon::Success.styled_glyph(),
            StatusIcon::NoChange.styled_glyph(),
            StatusIcon::Warning.styled_glyph(),
            StatusIcon::Error.styled_glyph(),
        ];
        let note = format_note_line("note");
        let rule = format_rule("phase one");
        console::set_colors_enabled(false);

        for glyph in &styled {
            assert!(
                glyph.contains('\u{1b}'),
                "a styled glyph must emit ANSI when colours are on: {glyph:?}",
            );
        }
        assert!(
            note.contains('\u{1b}'),
            "the note marker must emit ANSI when colours are on: {note:?}",
        );
        assert!(rule.contains('\u{1b}'), "the rule must emit ANSI when colours are on: {rule:?}");
        assert_eq!(
            rule,
            format!(
                "\u{1b}[2m\u{2500}\u{2500} \u{1b}[0m\u{1b}[1mphase one\u{1b}[0m\u{1b}[2m {}\u{1b}[0m",
                "\u{2500}".repeat(59)
            ),
            "the rule styles its glyphs dim and its label bold"
        );
        assert_eq!(plain(&styled[2]), "\u{0394}");
        assert_eq!(plain(&note), "\u{2192} note");
        assert_eq!(plain(&rule), format!("\u{2500}\u{2500} phase one {}", "\u{2500}".repeat(59)));
    }
}

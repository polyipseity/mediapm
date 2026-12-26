//! Combined budget gate for agent-facing documentation.
//!
//! Project instructions and AGENTS.md files all load into agent sessions, so
//! their combined byte count is the context cost this gate controls. The hard
//! limit is `100_000` bytes (1 kB = 1000 B) with no per-file cap. The gate
//! reports the total and classifies it into three severity bands above the
//! quiet range: info above `95_000`, warning above `99_000`, and an error
//! above `100_000`.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

/// Hard limit for the combined counted docs, in bytes (1 kB = 1000 B).
const COMBINED_BUDGET: usize = 100_000;
/// Totals strictly above this are reported as info.
const INFO_ABOVE: usize = 95_000;
/// Totals strictly above this are reported as a warning.
const WARNING_ABOVE: usize = 99_000;

/// Severity of a counted-docs total relative to the budget thresholds.
///
/// The thresholds use strict `>`: a total exactly on a boundary stays in the
/// lower band.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Severity {
    /// At or below the info threshold: summary only.
    Ok,
    /// Above the info threshold but at or below the warning threshold.
    Info,
    /// Above the warning threshold but at or below the hard limit.
    Warning,
    /// Above the hard limit.
    Error,
}

/// Classifies `total` against the budget thresholds using strict `>`.
fn severity(total: usize) -> Severity {
    if total > COMBINED_BUDGET {
        Severity::Error
    } else if total > WARNING_ABOVE {
        Severity::Warning
    } else if total > INFO_ABOVE {
        Severity::Info
    } else {
        Severity::Ok
    }
}

/// One counted documentation file and its size in bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CountedFile {
    /// Repo-relative display path using `/` separators.
    path: String,
    /// File size in bytes.
    bytes: usize,
}

/// The measured budget state for one repository root.
#[derive(Debug, Clone, PartialEq, Eq)]
struct BudgetReport {
    /// Counted files in deterministic sorted order.
    files: Vec<CountedFile>,
    /// Combined byte total across all counted files.
    total: usize,
}

impl BudgetReport {
    /// The number of counted files.
    fn file_count(&self) -> usize {
        self.files.len()
    }

    /// The largest files, sorted by descending size then path.
    fn largest(&self, count: usize) -> Vec<&CountedFile> {
        let mut files: Vec<&CountedFile> = self.files.iter().collect();
        files.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.path.cmp(&b.path)));
        files.truncate(count);
        files
    }
}

/// Renders the normal summary line for `report`.
fn format_summary(report: &BudgetReport) -> String {
    if report.total <= COMBINED_BUDGET {
        let headroom = COMBINED_BUDGET - report.total;
        format!(
            "agent docs: {} B of {COMBINED_BUDGET} B budget, {headroom} B headroom, across {} files",
            report.total,
            report.file_count()
        )
    } else {
        let overage = report.total - COMBINED_BUDGET;
        format!(
            "agent docs: {} B of {COMBINED_BUDGET} B budget, {overage} B over budget, across {} files",
            report.total,
            report.file_count()
        )
    }
}

/// Renders the info diagnostic for a total above the info threshold.
fn format_info(report: &BudgetReport) -> String {
    format!(
        "info: agent docs are above the {INFO_ABOVE} B info threshold ({} B) but within the {WARNING_ABOVE} B warning threshold; no action required",
        report.total
    )
}

/// Renders the warning diagnostic for a total above the warning threshold.
fn format_warning(report: &BudgetReport) -> String {
    let margin = COMBINED_BUDGET.saturating_sub(report.total);
    format!(
        "warning: agent docs are above the {WARNING_ABOVE} B warning threshold ({} B); {margin} B below the {COMBINED_BUDGET} B hard limit",
        report.total
    )
}

/// Renders the error message for a total above the hard limit.
///
/// The returned string is the `anyhow` error message; `test-runner`'s `main`
/// prints it as `error: {err:#}`. This gate does not print that prefix itself.
fn format_error(report: &BudgetReport) -> String {
    let overage = report.total.saturating_sub(COMBINED_BUDGET);
    let mut lines = vec![format!(
        "agent docs exceed the {COMBINED_BUDGET} B hard limit: total is {} B, overage is {overage} B across {} files",
        report.total,
        report.file_count()
    )];
    let largest = report.largest(5);
    if !largest.is_empty() {
        lines.push("largest contributors:".to_owned());
        for file in largest {
            lines.push(format!("  {}: {} B", file.path, file.bytes));
        }
    }
    lines.join("\n")
}

/// Collects recursive regular Markdown files under `dir` whose path satisfies
/// `predicate`.
fn collect_files(
    dir: &Path,
    predicate: &dyn Fn(&Path) -> bool,
    out: &mut Vec<PathBuf>,
) -> Result<()> {
    let entries =
        fs::read_dir(dir).with_context(|| format!("failed to read directory {}", dir.display()))?;
    for entry in entries {
        let entry = entry
            .with_context(|| format!("failed to read directory entry in {}", dir.display()))?;
        let path = entry.path();
        let file_type = entry
            .file_type()
            .with_context(|| format!("failed to read file type for {}", path.display()))?;
        if file_type.is_dir() {
            collect_files(&path, predicate, out)?;
        } else if file_type.is_file() && predicate(&path) {
            out.push(path);
        }
    }
    Ok(())
}

/// Renders `path` relative to `root` with `/` separators.
fn display_path(path: &Path, root: &Path) -> String {
    path.strip_prefix(root).unwrap_or(path).display().to_string().replace('\\', "/")
}

/// Collects the counted documentation files for `root` in deterministic order.
fn collect_counted_files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let instructions = root.join(".agents").join("instructions");
    collect_files(
        &instructions,
        &|path| path.extension().is_some_and(|ext| ext == "md"),
        &mut files,
    )
    .with_context(|| {
        format!("failed to collect instruction docs under {}", instructions.display())
    })?;
    let src = root.join("src");
    collect_files(
        &src,
        &|path| path.file_name().is_some_and(|name| name == "AGENTS.md"),
        &mut files,
    )
    .with_context(|| format!("failed to collect crate AGENTS.md files under {}", src.display()))?;

    let workspace_agents = root.join("AGENTS.md");
    if !workspace_agents.is_file() {
        bail!("combined docs gate missing workspace file {}", workspace_agents.display());
    }
    files.push(workspace_agents);

    files.sort();
    files.dedup();
    if files.len() <= 1 {
        bail!(
            "combined docs gate found too few files ({}): expected root AGENTS.md plus instruction or src AGENTS.md files",
            files.len()
        );
    }
    Ok(files)
}

/// Measures the counted docs under `root`.
fn measure(root: &Path) -> Result<BudgetReport> {
    let files = collect_counted_files(root)?;
    let mut counted = Vec::with_capacity(files.len());
    let mut total = 0usize;
    for path in &files {
        let size = fs::metadata(path)
            .with_context(|| format!("failed to read metadata for {}", path.display()))?
            .len();
        let bytes: usize = usize::try_from(size)
            .with_context(|| format!("file size does not fit usize for {}", path.display()))?;
        total = total.checked_add(bytes).with_context(|| {
            format!("combined docs size overflowed usize at {}", path.display())
        })?;
        counted.push(CountedFile { path: display_path(path, root), bytes });
    }
    Ok(BudgetReport { files: counted, total })
}

/// Evaluates the docs budget for `root`, writing the summary to `out` and any
/// info/warning diagnostic to `err`.
///
/// Returns `Ok(())` for totals at or below the hard limit (including warning
/// band) and `Err` for totals above the hard limit. The hard-limit decision is
/// independent of `--no-fail-fast` because this gate runs before nextest and
/// a budget overrun is not a test failure to defer.
fn evaluate(root: &Path, out: &mut dyn Write, err: &mut dyn Write) -> Result<()> {
    let report = measure(root)?;
    let summary = format_summary(&report);
    writeln!(out, "{summary}").context("failed to write docs budget summary")?;

    match severity(report.total) {
        Severity::Ok => Ok(()),
        Severity::Info => {
            writeln!(err, "{}", format_info(&report))
                .context("failed to write docs budget info")?;
            Ok(())
        }
        Severity::Warning => {
            writeln!(err, "{}", format_warning(&report))
                .context("failed to write docs budget warning")?;
            Ok(())
        }
        Severity::Error => bail!(format_error(&report)),
    }
}

/// Fails when the counted agent docs exceed the combined hard limit.
///
/// The summary is written to stdout. Info and warning diagnostics are written
/// to stderr; warning still exits 0. A total above the hard limit returns an
/// error so `main` prints it as `error: ...` and exits 1.
pub fn enforce(root: &Path) -> Result<()> {
    let mut out = std::io::stdout().lock();
    let mut err = std::io::stderr().lock();
    evaluate(root, &mut out, &mut err)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use super::{COMBINED_BUDGET, INFO_ABOVE, Severity, WARNING_ABOVE, evaluate, severity};
    use crate::gates::test_scratch::scratch;

    /// Writes `bytes` bytes to `path`, creating parent directories.
    fn write_bytes(path: &Path, bytes: usize) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(path, vec![b'a'; bytes]).expect("write bytes");
    }

    /// Builds a synthetic counted-docs root whose total is exactly `total`.
    ///
    /// The root contains the minimum valid shape: one instruction file, one
    /// src AGENTS file, and the root AGENTS file. The root AGENTS file absorbs
    /// the remainder so tests can hit exact boundaries without touching
    /// collection logic.
    fn synthetic_root(tag: &str, total: usize) -> crate::gates::test_scratch::Scratch {
        let root = scratch(tag);
        let instructions = root.join(".agents/instructions/one.md");
        let src_agents = root.join("src/mediapm/AGENTS.md");
        let root_agents = root.join("AGENTS.md");
        let fixed = 10 + 11;
        assert!(total >= fixed, "total must fit the fixed files: {total} < {fixed}");
        write_bytes(&instructions, 10);
        write_bytes(&src_agents, 11);
        write_bytes(&root_agents, total - fixed);
        root
    }

    /// Runs the gate against a synthetic total and captures stdout/stderr.
    fn run_total(total: usize) -> (Result<(), String>, String, String) {
        let root = synthetic_root(&format!("docs-budget-{total}"), total);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let result = evaluate(&root, &mut out, &mut err).map_err(|error| format!("{error:#}"));
        (
            result,
            String::from_utf8(out).expect("stdout utf8"),
            String::from_utf8(err).expect("stderr utf8"),
        )
    }

    #[test]
    fn severity_uses_strict_greater_than_boundaries() {
        assert_eq!(severity(INFO_ABOVE - 1), Severity::Ok);
        assert_eq!(severity(INFO_ABOVE), Severity::Ok);
        assert_eq!(severity(INFO_ABOVE + 1), Severity::Info);
        assert_eq!(severity(WARNING_ABOVE - 1), Severity::Info);
        assert_eq!(severity(WARNING_ABOVE), Severity::Info);
        assert_eq!(severity(WARNING_ABOVE + 1), Severity::Warning);
        assert_eq!(severity(COMBINED_BUDGET - 1), Severity::Warning);
        assert_eq!(severity(COMBINED_BUDGET), Severity::Warning);
        assert_eq!(severity(COMBINED_BUDGET + 1), Severity::Error);
    }

    #[test]
    fn ok_total_prints_summary_only() {
        let (result, out, err) = run_total(94_999);
        result.expect("94,999 B is within budget");
        assert_eq!(
            out,
            "agent docs: 94999 B of 100000 B budget, 5001 B headroom, across 3 files\n"
        );
        assert_eq!(err, "");
    }

    #[test]
    fn info_boundary_is_quiet() {
        let (result, out, err) = run_total(95_000);
        result.expect("95,000 B is at the info boundary");
        assert_eq!(
            out,
            "agent docs: 95000 B of 100000 B budget, 5000 B headroom, across 3 files\n"
        );
        assert_eq!(err, "");
    }

    #[test]
    fn info_total_prints_summary_and_info_line() {
        let (result, out, err) = run_total(95_001);
        result.expect("95,001 B is above info but within warning");
        assert_eq!(
            out,
            "agent docs: 95001 B of 100000 B budget, 4999 B headroom, across 3 files\n"
        );
        assert_eq!(
            err,
            "info: agent docs are above the 95000 B info threshold (95001 B) but within the 99000 B warning threshold; no action required\n"
        );
    }

    #[test]
    fn warning_boundary_stays_in_info_band() {
        let (result, out, err) = run_total(99_000);
        result.expect("99,000 B is at the warning boundary");
        assert_eq!(
            out,
            "agent docs: 99000 B of 100000 B budget, 1000 B headroom, across 3 files\n"
        );
        assert_eq!(
            err,
            "info: agent docs are above the 95000 B info threshold (99000 B) but within the 99000 B warning threshold; no action required\n"
        );
    }

    #[test]
    fn warning_total_returns_ok_and_prints_warning() {
        let (result, out, err) = run_total(99_001);
        result.expect("99,001 B is a warning, not a hard failure");
        assert_eq!(out, "agent docs: 99001 B of 100000 B budget, 999 B headroom, across 3 files\n");
        assert_eq!(
            err,
            "warning: agent docs are above the 99000 B warning threshold (99001 B); 999 B below the 100000 B hard limit\n"
        );
    }

    #[test]
    fn hard_limit_boundary_stays_warning() {
        let (result, out, err) = run_total(100_000);
        result.expect("100,000 B is at the hard limit boundary");
        assert_eq!(out, "agent docs: 100000 B of 100000 B budget, 0 B headroom, across 3 files\n");
        assert_eq!(
            err,
            "warning: agent docs are above the 99000 B warning threshold (100000 B); 0 B below the 100000 B hard limit\n"
        );
    }

    #[test]
    fn over_budget_total_returns_error_with_largest_contributors() {
        let (result, out, err) = run_total(100_001);
        let message = result.expect_err("100,001 B exceeds the hard limit");
        assert_eq!(
            out,
            "agent docs: 100001 B of 100000 B budget, 1 B over budget, across 3 files\n"
        );
        assert_eq!(err, "");
        assert!(message.contains("total is 100001 B, overage is 1 B across 3 files"), "{message}");
        assert!(message.contains("largest contributors:"), "{message}");
        assert!(message.contains("AGENTS.md: 99980 B"), "{message}");
    }

    #[test]
    fn collection_counts_nested_instructions_and_src_agents_but_not_other_files() {
        let root = scratch("docs-budget-collection");
        write_bytes(&root.join(".agents/instructions/a.md"), 10);
        write_bytes(&root.join(".agents/instructions/nested/b.md"), 20);
        write_bytes(&root.join(".agents/instructions/nested/ignored.txt"), 999);
        write_bytes(&root.join("src/mediapm/AGENTS.md"), 30);
        write_bytes(&root.join("src/nested/deep/AGENTS.md"), 40);
        write_bytes(&root.join("src/nested/deep/README.md"), 999);
        write_bytes(&root.join("AGENTS.md"), 50);

        let mut out = Vec::new();
        let mut err = Vec::new();
        evaluate(&root, &mut out, &mut err).expect("synthetic root is within budget");
        let out = String::from_utf8(out).expect("stdout utf8");
        assert!(out.contains("150 B of 100000 B budget"), "{out}");
        assert!(out.contains("across 5 files"), "{out}");
    }

    #[test]
    fn missing_root_agents_is_an_error() {
        let root = scratch("docs-budget-missing-root");
        write_bytes(&root.join(".agents/instructions/one.md"), 1);
        write_bytes(&root.join("src/mediapm/AGENTS.md"), 2);

        let mut out = Vec::new();
        let mut err = Vec::new();
        let message = evaluate(&root, &mut out, &mut err)
            .expect_err("missing root AGENTS.md must fail")
            .to_string();
        assert!(message.contains("combined docs gate missing workspace file"), "{message}");
        assert!(message.contains("AGENTS.md"), "{message}");
    }
}

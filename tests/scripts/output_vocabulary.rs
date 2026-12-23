//! Guard for the one CLI output vocabulary.
//!
//! Every human-facing glyph, prefix, spacing, and block shape belongs to
//! `mediapm-utils::report`. A CLI or output module that hand-writes `→`, `Δ`,
//! `✓`, `✗`, `–`, a `─` rule, an `example:`/`Example:` identity, or a `warning:`/`error:`
//! prefix forks that vocabulary, and the three binaries then drift apart one
//! line at a time.
//!
//! This gate reads the non-test source of the CLI and output modules, and of
//! the examples that frame themselves, and reports each raw literal. Doc
//! comments and `#[cfg(test)]` items are exempt: prose names the glyphs on
//! purpose, and test expectations are the oracle, not the vocabulary. A
//! machine-output context or a fixture-pinned grid that legitimately prints a
//! glyph as data can be allowlisted below, with a reason.

use std::fs;
use std::path::{Path, PathBuf};

/// Root of the repository, derived from this crate's manifest directory.
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("tests crate lives under the repository root")
        .to_path_buf()
}

/// Directories and files whose non-test code must route through the vocabulary.
///
/// The CAS `cli.rs` covers the CAS binary, the conductor `cli*.rs` family
/// covers its binary (the definition crate has no output code), and the
/// mediapm output module plus the three `main.rs` files cover the facade and
/// every binary's top-level error path.
const SCANNED: &[&str] = &[
    "src/mediapm/src/output",
    "src/mediapm/src/main.rs",
    "src/mediapm-conductor/src/cli.rs",
    "src/mediapm-conductor/src/cli_document_io.rs",
    "src/mediapm-conductor/src/cli_tools.rs",
    "src/mediapm-conductor/src/main.rs",
    "src/mediapm-cas/src/cli.rs",
    "src/mediapm-cas/src/main.rs",
];

/// Example roots whose sources frame themselves through the vocabulary.
///
/// Every example but the documented [`EXEMPT_EXAMPLES`] prints
/// developer-facing framing (`── example: <name> ──` plus one rule per phase)
/// and product-vocabulary lines inside it. The support modules and helper
/// binaries under `examples/support/` are skipped: their output is raw
/// payload, not a human line.
const SCANNED_EXAMPLES: &[&str] =
    &["src/mediapm-cas/examples", "src/mediapm-conductor/examples", "src/mediapm/examples"];

/// Example sources exempt from the scan, each documented by the shared reason.
///
/// `mediapm_progress_*` print a rendered progress grid whose stdout is compared
/// byte for byte against committed transcripts under `examples/fixtures/`.
/// Those bytes belong to the progress renderer, not to a hand-written line, so
/// framing them would change the very output the transcripts pin.
const EXEMPT_EXAMPLES: &[&str] = &[
    "src/mediapm/examples/mediapm_progress_materialize.rs",
    "src/mediapm/examples/mediapm_progress_tool_sync.rs",
    "src/mediapm/examples/mediapm_progress_workflow.rs",
];

/// Raw literals the shared vocabulary owns.
///
/// Both the character and its Rust escape are listed: `"\u{2713}"` in source is
/// the same fork as a literal `✓`, and a guard that only saw one would pass a
/// file that spelled the glyph the other way. `"warning:` and `"error:` match
/// the word prefix only at the start of a string literal, which is how a
/// hand-written diagnostic line begins. The rule glyph and the `example:`
/// identity are the framing vocabulary: an example builds them with
/// `format_rule`/`format_example_start`/`format_example_end`. Matching is
/// case-sensitive, so both spellings of the identity are listed: a
/// capital-initial `Example:` is the same fork as the lowercase one.
const FORBIDDEN: &[&str] = &[
    "\u{2192}",
    "\\u{2192}",
    "\u{0394}",
    "\\u{0394}",
    "\u{2713}",
    "\\u{2713}",
    "\u{2717}",
    "\\u{2717}",
    "\u{2013}",
    "\\u{2013}",
    "\u{2500}",
    "\\u{2500}",
    "\"Example:",
    "\"example:",
    "\"warning:",
    "\"error:",
];

/// Paths whose literal is machine output rather than a human line.
///
/// Each entry is `(file, literal)` and needs a reason beside it. Keep this
/// empty unless a command prints a glyph as data a consumer parses: a
/// decorated human line is never an exception.
const ALLOWLIST: &[(&str, &str)] = &[];

/// Returns the violations in `source`, a file named `name`.
///
/// Line-based on purpose: the rule is about literals in code, so a line either
/// carries one or it does not. Comments are stripped and `#[cfg(test)]` items
/// are skipped before the check.
fn violations_in(name: &str, source: &str) -> Vec<String> {
    let mut violations = Vec::new();
    for (line_number, code) in code_lines(source) {
        for literal in FORBIDDEN {
            if code.contains(literal) && !ALLOWLIST.contains(&(name, *literal)) {
                violations.push(format!(
                    "{name}:{line_number}: raw {literal:?} belongs to mediapm-utils::report: {code}"
                ));
            }
        }
    }
    violations
}

/// The lines of `source` that are code: no comments, no `#[cfg(test)]` items.
///
/// Returns `(1-based line number, code text)`. A line keeps its number even
/// when earlier lines were skipped, so a failure points at the real file.
fn code_lines(source: &str) -> Vec<(usize, String)> {
    let lines: Vec<&str> = source.lines().collect();
    let mut out = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        if lines[index].trim_start().starts_with("#[cfg(test)]") {
            index = skip_cfg_test_item(&lines, index);
            continue;
        }
        if let Some(code) = strip_line_comment(lines[index]) {
            out.push((index + 1, code));
        }
        index += 1;
    }
    out
}

/// Index just past the item introduced by the `#[cfg(test)]` at `start`.
///
/// Attributes, doc comments, and blank lines are skipped first, then the item
/// itself: a braced item runs until its brace depth returns to zero, and a
/// simple item ends at its `;`. Brace counting ignores string contents and
/// trailing comments, so a `concat!("{}")` in test code cannot end the skip
/// early. Multi-line string literals are the one shape this does not model,
/// and no scanned module uses one.
fn skip_cfg_test_item(lines: &[&str], start: usize) -> usize {
    let mut index = start;
    while index < lines.len() {
        let trimmed = lines[index].trim_start();
        if trimmed.is_empty()
            || trimmed.starts_with("#[")
            || trimmed.starts_with("///")
            || trimmed.starts_with("//")
        {
            index += 1;
        } else {
            break;
        }
    }
    let mut depth = 0isize;
    let mut opened = false;
    while index < lines.len() {
        let (delta, has_brace) = brace_delta(lines[index]);
        depth += delta;
        opened |= has_brace;
        let ended_simple_item = !opened && lines[index].trim_end().ends_with(';');
        index += 1;
        if (opened && depth <= 0) || ended_simple_item {
            break;
        }
    }
    index
}

/// Net `{`/`}` count of one line, and whether it held any brace at all.
///
/// String literals (plain and raw) and `//` comments are skipped, so braces
/// that are format placeholders or prose stay out of the count.
fn brace_delta(line: &str) -> (isize, bool) {
    let bytes = line.as_bytes();
    let mut delta = 0isize;
    let mut has_brace = false;
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'/' if bytes.get(index + 1) == Some(&b'/') => break,
            b'"' => index = skip_plain_string(bytes, index + 1),
            b'\'' => index = char_literal_end(bytes, index).unwrap_or(index + 1),
            b'r' if matches!(bytes.get(index + 1), Some(b'"' | b'#')) => {
                let mut quote = index + 1;
                let mut hashes = 0;
                while bytes.get(quote) == Some(&b'#') {
                    hashes += 1;
                    quote += 1;
                }
                if bytes.get(quote) == Some(&b'"') {
                    index = skip_raw_string(bytes, quote + 1, hashes);
                } else {
                    index += 1;
                }
            }
            b'{' => {
                delta += 1;
                has_brace = true;
                index += 1;
            }
            b'}' => {
                delta -= 1;
                has_brace = true;
                index += 1;
            }
            _ => index += 1,
        }
    }
    (delta, has_brace)
}

/// Index just past a char literal whose opening quote is at `start`, or `None`
/// when that quote opens a lifetime instead.
///
/// A lifetime is `'` plus an identifier, so a quote followed by one character
/// and another quote is the literal. Escaped literals (`'\\n'`, `'\''`) are
/// recognized by their backslash and run to the next quote. This is what keeps
/// `'"'` from toggling a string in [`strip_line_comment`] and `'{'` from
/// counting as a brace in [`brace_delta`].
fn char_literal_end(bytes: &[u8], start: usize) -> Option<usize> {
    let mut index = start + 1;
    if bytes.get(index) == Some(&b'\\') {
        index += 2;
        while bytes.get(index).is_some_and(|byte| *byte != b'\'') {
            index += 1;
        }
        return bytes.get(index).map(|_| index + 1);
    }
    if bytes.get(index + 1) == Some(&b'\'') { Some(index + 2) } else { None }
}

/// Index just past the closing quote of a plain string whose body starts at
/// `start`.
fn skip_plain_string(bytes: &[u8], start: usize) -> usize {
    let mut index = start;
    while index < bytes.len() {
        match bytes[index] {
            b'\\' => index += 2,
            b'"' => return index + 1,
            _ => index += 1,
        }
    }
    index
}

/// Index just past the closing delimiter of a raw string whose body starts at
/// `start` and which opened with `hashes` `#` characters.
fn skip_raw_string(bytes: &[u8], start: usize, hashes: usize) -> usize {
    let mut index = start;
    while index < bytes.len() {
        if bytes[index] == b'"'
            && (0..hashes).all(|offset| bytes.get(index + 1 + offset) == Some(&b'#'))
        {
            return index + 1 + hashes;
        }
        index += 1;
    }
    index
}

/// `line` with its trailing `//` comment removed, or `None` when the line is
/// only a comment.
///
/// A `//` inside a string literal is text, not a comment, so the split tracks
/// quotes, and a char literal such as `'"'` or `'/'` is stepped over whole
/// rather than read as a quote.
fn strip_line_comment(line: &str) -> Option<String> {
    let bytes = line.as_bytes();
    let mut index = 0;
    let mut in_string = false;
    while index < bytes.len() {
        match bytes[index] {
            b'\\' if in_string => index += 2,
            b'"' => {
                in_string = !in_string;
                index += 1;
            }
            b'\'' if !in_string => index = char_literal_end(bytes, index).unwrap_or(index + 1),
            b'/' if !in_string && bytes.get(index + 1) == Some(&b'/') => break,
            _ => index += 1,
        }
    }
    let code = line[..index.min(bytes.len())].trim_end();
    let trimmed = code.trim_start();
    if trimmed.is_empty() || trimmed.starts_with("//") { None } else { Some(code.to_string()) }
}

/// Every `.rs` file under `path` (recursively), or `path` itself when it is a
/// file.
fn rust_files(path: &Path, out: &mut Vec<PathBuf>) {
    if path.is_file() {
        if path.extension().is_some_and(|extension| extension == "rs") {
            out.push(path.to_path_buf());
        }
        return;
    }
    let entries = fs::read_dir(path)
        .unwrap_or_else(|err| panic!("failed to read directory {}: {err}", path.display()));
    for entry in entries {
        let entry = entry.unwrap_or_else(|err| {
            panic!("failed to read directory entry in {}: {err}", path.display())
        });
        rust_files(&entry.path(), out);
    }
}

/// `file` relative to `root`, with forward slashes so an allowlist entry is
/// written the same way on every host.
fn relative_path(root: &Path, file: &Path) -> String {
    file.strip_prefix(root)
        .expect("scanned file lives under the repository root")
        .display()
        .to_string()
        .replace('\\', "/")
}

/// The example sources the vocabulary scan reads.
///
/// Support code and the documented [`EXEMPT_EXAMPLES`] are filtered out.
fn example_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for relative in SCANNED_EXAMPLES {
        rust_files(&root.join(relative), &mut files);
    }
    files.retain(|file| {
        let relative = relative_path(root, file);
        !relative.split('/').any(|part| part == "support")
            && !EXEMPT_EXAMPLES.contains(&relative.as_str())
    });
    files
}

/// Reads `files` and returns every vocabulary violation, prefixed by path.
fn scan(root: &Path, files: &[PathBuf]) -> Vec<String> {
    let mut violations = Vec::new();
    for file in files {
        let relative = relative_path(root, file);
        let source =
            fs::read_to_string(file).unwrap_or_else(|err| panic!("read {}: {err}", file.display()));
        violations.extend(violations_in(&relative, &source));
    }
    violations
}

/// The real gate: no scanned non-test CLI/output code hand-writes a glyph or a
/// diagnostic prefix.
#[test]
fn cli_output_code_uses_only_the_shared_vocabulary() {
    let root = repo_root();
    let mut files = Vec::new();
    for relative in SCANNED {
        rust_files(&root.join(relative), &mut files);
    }
    assert!(!files.is_empty(), "the guard found no files to scan");

    let violations = scan(&root, &files);
    assert!(
        violations.is_empty(),
        "raw CLI vocabulary literals found; route them through mediapm_utils::report:\n{}",
        violations.join("\n"),
    );
}

/// Examples are framed by the same vocabulary: a raw glyph, a hand-written
/// rule, or a literal `example:` identity is the same fork the CLI guard
/// rejects, and every non-exempt example still opens and closes its output
/// with the shared identity around a `start` and a `result` metadata section.
#[test]
fn example_sources_use_the_shared_framing() {
    let root = repo_root();
    let files = example_files(&root);
    assert!(files.len() > 5, "the guard found too few examples to scan: {}", files.len());

    let violations = scan(&root, &files);
    assert!(
        violations.is_empty(),
        "raw vocabulary or hand-written framing in examples; use mediapm_utils::report:\n{}",
        violations.join("\n"),
    );

    let sources: Vec<(String, String)> = files
        .iter()
        .map(|file| {
            let source = fs::read_to_string(file)
                .unwrap_or_else(|err| panic!("read {}: {err}", file.display()));
            (relative_path(&root, file), source)
        })
        .collect();
    let framing =
        framing_scan(sources.iter().map(|(name, source)| (name.as_str(), source.as_str())));
    assert!(
        framing.is_empty(),
        "an example must frame itself with identity rules around labelled metadata sections:\n{}",
        framing.join("\n"),
    );
}

/// Returns every framing violation across `sources`, each a `(name, source)`
/// pair.
///
/// The real gate and its seeded proof both go through this loop, so a seeded
/// source exercises the same aggregation the scanned examples do.
fn framing_scan<'a>(sources: impl IntoIterator<Item = (&'a str, &'a str)>) -> Vec<String> {
    sources.into_iter().flat_map(|(name, source)| framing_violations(name, source)).collect()
}

/// Returns the framing-order violations in `source`, a file named `name`.
///
/// A non-exempt example opens with `format_example_start`, keeps exactly one
/// `start` metadata section and exactly one `result` metadata section between
/// the identity rules in that order, and closes with `format_example_end`. The
/// sections are what keeps header and footer facts out of the phase output, so
/// a missing, duplicated, or misplaced one is a violation even when both
/// identity rules are present.
fn framing_violations(name: &str, source: &str) -> Vec<String> {
    let code: String = code_lines(source)
        .into_iter()
        .map(|(_line_number, code)| code)
        .collect::<Vec<_>>()
        .join("\n");
    let mut violations = Vec::new();
    let Some(start) = code.find("format_example_start(") else {
        violations
            .push(format!("{name} must open with mediapm_utils::report::format_example_start"));
        return violations;
    };
    let Some(end) = code.find("format_example_end(") else {
        violations
            .push(format!("{name} must close with mediapm_utils::report::format_example_end"));
        return violations;
    };
    if start >= end {
        violations.push(format!(
            "{name} must open with format_example_start before it closes with format_example_end"
        ));
    }
    let mut sections = [("start", Vec::new()), ("result", Vec::new())];
    for (label, positions) in &mut sections {
        *positions = section_call_positions(&code, label);
        match positions.as_slice() {
            [] => violations.push(format!(
                "{name} must hold a `{label}` metadata section through mediapm_utils::report::format_example_section"
            )),
            [position] if *position < start || *position > end => violations.push(format!(
                "{name} must place its `{label}` metadata section between format_example_start and format_example_end"
            )),
            [_] => {}
            duplicates => violations.push(format!(
                "{name} must hold exactly one `{label}` metadata section, found {}",
                duplicates.len()
            )),
        }
    }
    let [(_, start_positions), (_, result_positions)] = sections;
    if let (Some(start_position), Some(result_position)) =
        (start_positions.first(), result_positions.first())
        && start_position >= result_position
    {
        violations.push(format!(
            "{name} must order its `start` metadata section before its `result` metadata section"
        ));
    }
    violations
}

/// Byte offsets of every `format_example_section("<label>", ...)` call in
/// `code`, in source order.
///
/// The label is the call's first argument, so it may sit on the call line or on
/// the next one; reading up to the first comma and normalizing whitespace
/// accepts both shapes without trusting a fixed layout. All matches are
/// returned so the guard can reject a duplicated section instead of stopping
/// at the first one.
fn section_call_positions(code: &str, label: &str) -> Vec<usize> {
    let needle = "format_example_section(";
    let expected = format!("\"{label}\"");
    let mut positions = Vec::new();
    let mut offset = 0;
    while let Some(index) = code[offset..].find(needle) {
        let call = offset + index;
        let after = &code[call + needle.len()..];
        let first_argument = after.split(',').next().unwrap_or_default();
        if first_argument.split_whitespace().collect::<String>() == expected {
            positions.push(call);
        }
        offset = call + needle.len();
    }
    positions
}

/// The framing guard reports a seeded violation, so a green run of
/// [`example_sources_use_the_shared_framing`] means something.
#[test]
fn the_framing_guard_requires_start_and_result_sections() {
    let framed = concat!(
        "fn main() {\n",
        "    println!(\"{}\", format_example_start(\"demo\"));\n",
        "    println!(\"{}\", format_example_section(\"start\", [\"sync executed: pending\"]));\n",
        "    println!(\"{}\", format_rule(\"first sync\"));\n",
        "    println!(\"{}\", format_example_section(\n",
        "        \"result\",\n",
        "        [\"sync executed: true\"],\n",
        "    ));\n",
        "    println!(\"{}\", format_example_end(\"demo\"));\n",
        "}\n",
    );
    assert!(
        framing_scan([("framed.rs", framed)]).is_empty(),
        "the policy's shape passes, including a label on its own line"
    );

    let without_start = concat!(
        "fn main() {\n",
        "    println!(\"{}\", format_example_start(\"demo\"));\n",
        "    println!(\"{}\", format_example_section(\"result\", [\"sync executed: true\"]));\n",
        "    println!(\"{}\", format_example_end(\"demo\"));\n",
        "}\n",
    );
    let violations = framing_scan([("seeded.rs", without_start)]);
    assert_eq!(
        violations.len(),
        1,
        "a missing start section is the only violation: {violations:?}"
    );
    assert!(
        violations[0].contains("`start`"),
        "the report names the missing section: {violations:?}"
    );

    let result_after_end = concat!(
        "fn main() {\n",
        "    println!(\"{}\", format_example_start(\"demo\"));\n",
        "    println!(\"{}\", format_example_section(\"start\", [\"sync executed: pending\"]));\n",
        "    println!(\"{}\", format_example_end(\"demo\"));\n",
        "    println!(\"{}\", format_example_section(\"result\", [\"sync executed: true\"]));\n",
        "}\n",
    );
    let violations = framing_scan([("late.rs", result_after_end)]);
    assert_eq!(violations.len(), 1, "a result section after the end is reported: {violations:?}");
    assert!(
        violations[0].contains("between format_example_start and format_example_end"),
        "the report names the ordering rule: {violations:?}"
    );

    let duplicated_start = concat!(
        "fn main() {\n",
        "    println!(\"{}\", format_example_start(\"demo\"));\n",
        "    println!(\"{}\", format_example_section(\"start\", [\"sync executed: pending\"]));\n",
        "    println!(\"{}\", format_example_section(\"start\", [\"cache root: kept\"]));\n",
        "    println!(\"{}\", format_example_section(\"result\", [\"sync executed: true\"]));\n",
        "    println!(\"{}\", format_example_end(\"demo\"));\n",
        "}\n",
    );
    let violations = framing_scan([("duplicated.rs", duplicated_start)]);
    assert_eq!(violations.len(), 1, "a second start section is reported: {violations:?}");
    assert!(
        violations[0].contains("exactly one `start`"),
        "the report names the uniqueness rule: {violations:?}"
    );

    let result_before_start = concat!(
        "fn main() {\n",
        "    println!(\"{}\", format_example_start(\"demo\"));\n",
        "    println!(\"{}\", format_example_section(\"result\", [\"sync executed: true\"]));\n",
        "    println!(\"{}\", format_example_section(\"start\", [\"sync executed: pending\"]));\n",
        "    println!(\"{}\", format_example_end(\"demo\"));\n",
        "}\n",
    );
    let violations = framing_scan([("reversed.rs", result_before_start)]);
    assert_eq!(violations.len(), 1, "a result before its start is reported: {violations:?}");
    assert!(
        violations[0].contains("before its `result`"),
        "the report names the section order: {violations:?}"
    );
}

/// The scan catches a seeded literal in code while leaving doc comments and
/// `#[cfg(test)]` expectations alone, so a green run means something.
///
/// The source also carries a char literal holding a quote and a brace: a scan
/// that read `'"'` as a string opener or `'{'` as a brace would report the
/// comment's arrow or end the test skip early, so this one fixture covers those
/// two shapes as well as both spellings of the seeded framing literal and a
/// rule glyph.
#[test]
fn the_scan_catches_code_and_exempts_docs_and_tests() {
    let source = concat!(
        "/// A note begins with \u{2192} in prose.\n",
        "pub fn human_line() -> String {\n",
        "    format!(\"\u{2192} written\")\n",
        "}\n",
        "pub fn quote() -> char { '\"' } // \u{2192} is prose here\n",
        "pub fn frame() -> String { format!(\"example: seeded\") }\n",
        "pub fn frame_capital() -> String { format!(\"Example: seeded\") }\n",
        "pub fn rule() -> String { \"\\u{2500}\".repeat(3) }\n",
        "#[cfg(test)]\n",
        "mod tests {\n",
        "    fn open() -> char { '{' }\n",
        "    #[test]\n",
        "    fn expectation() {\n",
        "        assert_eq!(render(), \"\u{2713} tools  added=1\");\n",
        "    }\n",
        "}\n",
    );
    let violations = violations_in("synthetic.rs", source);
    assert_eq!(violations.len(), 4, "the code literals are reported: {violations:?}");
    assert!(
        violations[0].starts_with("synthetic.rs:3:"),
        "the line number is real: {violations:?}"
    );

    let clean = concat!(
        "pub fn line() -> String { mediapm_utils::report::format_note_line(\"written\") }\n",
        "pub fn frame() -> String {\n",
        "    mediapm_utils::report::format_example_start(\"demo\")\n",
        "}\n",
    );
    assert!(violations_in("clean.rs", clean).is_empty(), "the shared formatter is not a violation");
}

/// The three CLI builds all reach the shared vocabulary.
///
/// `mediapm` enables `report` on its `mediapm-utils` dependency because it has
/// no `cli` feature of its own; the CAS and conductor `cli` features enable it
/// by name. A new CLI feature that forgot the wiring would compile a binary
/// whose formatters do not exist, so this reads the manifests and pins the
/// arrangement each one uses.
#[test]
fn every_cli_build_enables_the_shared_report_vocabulary() {
    let root = repo_root();
    for crate_name in ["mediapm-cas", "mediapm-conductor"] {
        let manifest = fs::read_to_string(root.join("src").join(crate_name).join("Cargo.toml"))
            .unwrap_or_else(|err| panic!("read {crate_name} manifest: {err}"));
        assert!(
            manifest.contains("mediapm-utils/report"),
            "{crate_name}'s cli feature must enable mediapm-utils/report"
        );
        let cli_block = feature_block(&manifest, "cli");
        assert!(
            cli_block.contains("mediapm-utils/report"),
            "{crate_name}'s report vocabulary belongs to the cli feature, not another one"
        );
        let default_block = feature_block(&manifest, "default");
        assert!(
            !default_block.contains("mediapm-utils/report"),
            "{crate_name}'s default feature must not pull the CLI vocabulary in by itself"
        );
    }

    let mediapm_manifest =
        fs::read_to_string(root.join("src/mediapm/Cargo.toml")).expect("read mediapm manifest");
    let dependency_line = mediapm_manifest
        .lines()
        .find(|line| line.trim_start().starts_with("mediapm-utils ="))
        .expect("mediapm depends on mediapm-utils");
    assert!(
        dependency_line.contains("\"report\""),
        "mediapm's mediapm-utils dependency must enable report, not another feature: \
         {dependency_line}"
    );
}

/// The text of `name = [ ... ]` inside a manifest's `[features]` table.
///
/// A feature list can span lines, so the block runs from the assignment to the
/// closing `]`. Panics when the feature is absent: a manifest this gate reads
/// must keep the feature it names.
fn feature_block(manifest: &str, name: &str) -> String {
    let needle = format!("{name} = [");
    let start = manifest
        .find(&needle)
        .unwrap_or_else(|| panic!("feature {name} is declared in the manifest"));
    let rest = &manifest[start..];
    let end = rest.find(']').expect("a feature list closes with a bracket");
    rest[..=end].to_string()
}

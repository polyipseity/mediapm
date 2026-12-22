---
description: "Use when formatting CLI output in mediapm crates."
name: "CLI output"
applyTo: "src/**/*.rs, src/**/AGENTS.md"
---

# CLI output

`mediapm_utils::report` owns every human glyph, prefix, spacing, style, stream, and block shape in `mediapm`, `mediapm-conductor`, and `mediapm-cas`, and the framing of their examples. Never hand-write `→`, `Δ`, `✓`, `✗`, `–`, `─`, `Example:`, `warning:`, `error:`, indent, or ANSI escapes.

- Result (stdout): `{icon} {op}    {k}={v}`; `✓` did work, `–` nothing to do, `Δ` warnings, `✗` shortfall wins.
- State (stdout): icon plus `<Subject>: <state>`.
- Note: `→ {message}` at column 0, stdout in a report, stderr as guidance.
- Warning/error (stderr): `Δ {message}` / `✗ {message}`.
- Report block (stdout): `<subject>:` then `<key>: <value>`; nested items deeper.

Report to stdout, diagnostics to stderr. Machine output stays raw: CAS `put`/`get`, `tool list` TSV, `--json`, `state compile`, completions, passthrough. A top-level failure prints one `✗` line, exits 1; status matches glyph (`sync` warnings 3, incomplete library 4).

Counters: one fixed shape, no derived or always-zero counter, past-tense outcome nouns. Mapping: tools `added updated unchanged removed` (`failed` glyph); workflow `executed cached failed` (`blocked` in); materialize `written unchanged removed`; `missing` hidden but gates status. Workflow prints one `→ Step outputs: <dir>` note before each run; an export failure is a `Δ` warning.

`tests/scripts/output_vocabulary.rs` enforces it.

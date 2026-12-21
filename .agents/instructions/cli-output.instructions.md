---
description: "Use when formatting CLI output in mediapm crates."
name: "CLI output"
applyTo: "src/**/*.rs, src/**/AGENTS.md"
---

# CLI output

`mediapm_utils::report` owns every human glyph, prefix, spacing, style, stream, and block shape in `mediapm`, `mediapm-conductor`, and `mediapm-cas`. Never hand-write `→`, `Δ`, `✓`, `✗`, `–`, `warning:`, `error:`, indentation, or ANSI escapes.

- Result (stdout): `{icon} {op}    {k}={v}`; `✓` did work, `–` nothing to do, `Δ` warnings, `✗` shortfall wins. A warning never changes a step glyph.
- State (stdout): icon plus a fixed `<Subject>: <state>` template.
- Note: `→ {message}` at column 0, stdout in a report, stderr as guidance.
- Warning/error (stderr): `Δ {message}` / `✗ {message}`.
- Report block (stdout): `<subject>:` then `<key>: <value>`; nested items indent deeper.

Reports go to stdout, diagnostics to stderr. Machine output stays raw: CAS `put` hashes and `get` bytes, `tool list` TSV, `--json`, `state compile`, completions, passthrough. A top-level failure prints one `✗` line and exits 1; the exit status agrees with the glyph (`sync` warnings 3, incomplete library 4).

Summary counters partition each step into disjoint outcomes: no derived or always-zero counter, one fixed shape, past-tense outcome-noun names. The workflow phase prints one `Step outputs: <dir>` per written run; an export failure is a `Δ` warning, not a failed sync.

`tests/scripts/output_vocabulary.rs` enforces it.

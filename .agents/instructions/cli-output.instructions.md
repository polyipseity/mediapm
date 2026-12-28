---
description: "Use when formatting CLI output in mediapm crates."
name: "CLI output"
applyTo: "src/**/*.rs, src/**/AGENTS.md"
---

# CLI output

`mediapm_utils::report` owns every human glyph, prefix, spacing, style, stream, and block shape in the three CLIs and their example framing, including shared diagnostic rendering primitives. Never hand-write `→`, `Δ`, `✓`, `✗`, `–`, `─`, `Example:`, `warning:`, `error:`, indent, or ANSI escapes.

- Result (stdout): `{icon} {op}    {k}={v}`; `✓` did work, `–` nothing to do, `Δ` warnings, `✗` shortfall wins.
- State (stdout): icon plus `<Subject>: <state>`; service lists sort by label unless a documented order applies.
- Note: `→ {message}` at column 0, stdout in a report, stderr as guidance. Human labels are lowercase except proper nouns, identifiers, paths, and quoted data.
- Warning (stderr): one `Δ {message}` line (`format_diagnostic_warning_line`).
- Error (stderr): one `✗ {headline}` line followed by two-space-indented detail lines per depth (`format_diagnostic_error_block`); top-level failures render as an error block and exit 1.
- Report block (stdout): `<subject>:` then `<key>: <value>`, nested deeper.

## Diagnostic ownership and sinks

- Shared rendering primitives and the `DiagnosticSink`/`StderrDiagnosticSink` trait live in `mediapm-utils::report`. Owners render their own typed diagnostics through an injected sink; library code never writes stderr directly.
- Conductor owns workflow diagnostics (workflow step failures/blocked steps, step-output warnings, workflow failure blocks). Mediapm owns tool-sync/materialization/state-save/tool-hint/config/service diagnostics.
- CLI/demo entry points inject `StderrDiagnosticSink`; library callers may pass `None` for no printing. A diagnostic is emitted once by its owner.

## Sync warnings and status

- `SyncSummary` (report version 10, `SYNC_REPORT_VERSION`) separates warning ownership: `warnings` are mediapm-owned; `conductor_warnings` are conductor-owned and retained for library/JSON consumers but not rendered by mediapm summary rendering.
- `sync_outcome` returns Error for missing/failed work, Warning when either warning list is non-empty, else Clean; exit status preserves this mapping (`sync` warnings 3, incomplete library 4).

## Other rules

- Report to stdout, diagnostics to stderr. Machine output is raw: CAS `put`/`get`, `tool list` TSV, `--json`, `state compile`, completions, passthrough.
- Counters: one shape, no derived or always-zero counter, past-tense outcomes. Mapping: tools `added updated unchanged removed` (`failed` glyph); workflow `executed cached failed` (`blocked` in); materialize `written unchanged removed`; `missing` hidden but gates status. Workflow prints a `→ step outputs: <dir>` note before each run; an export failure is a `Δ` warning.
- Fetch progress: provider-reported measured total is authoritative; opening hint is a seed. Final row reconciles `actual/actual` (e.g. `6.5M/6.5M`), never a max-clamped hint denominator; clamp only fill within current total.
- Truncation keeps variant prefix (`video_untagg`) and media id/name tail; bracketed labels stay balanced. Test rendered bracketed final form.

`tests/scripts/output_vocabulary.rs` enforces it.

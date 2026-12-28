---
description: "Use when formatting CLI output in mediapm crates."
name: "CLI output"
applyTo: "src/**/*.rs, src/**/AGENTS.md"
---

# CLI output

`mediapm_utils::report` owns every human glyph, prefix, spacing, style, stream, and block shape in the three CLIs and example framing, including shared diagnostic primitives. Never hand-write `→`, `Δ`, `✓`, `✗`, `–`, `─`, `Example:`, `warning:`, `error:`, indent, or ANSI escapes.

- Result (stdout): `{icon} {op}    {k}={v}` (`✓` did work, `–` no-op, `Δ` warnings, `✗` shortfall).
- State (stdout): icon + `<Subject>: <state>`; service lists sort by label unless documented.
- Note: `→ {message}` at column 0 (stdout in report, stderr as guidance). Labels lowercase except proper nouns/identifiers/paths/quoted data.
- Warning (stderr): one `Δ {message}` (`format_diagnostic_warning_line`).
- Error (stderr): one `✗ {headline}` + two-space-indented detail lines per depth (`format_diagnostic_error_block`); top-level failures render as block and exit 1.
- Report block (stdout): `<subject>:` then `<key>: <value>`, nested deeper.

## Diagnostic ownership and sinks

- Shared primitives and `DiagnosticSink`/`StderrDiagnosticSink` live in `mediapm-utils::report`. Owners render typed diagnostics through an injected sink; library code never writes stderr directly.
- Conductor owns workflow diagnostics (step failures/blocked steps, step-output warnings, workflow failure blocks). Mediapm owns tool-sync/materialization/state-save/tool-hint/config/service diagnostics.
- CLI/demo entry points inject `StderrDiagnosticSink`; library callers may pass `None`. Emit each diagnostic once by its owner.

## Sync warnings and status

- `SyncSummary` (report version 10, `SYNC_REPORT_VERSION`) separates ownership: `warnings` are mediapm-owned; `conductor_warnings` are conductor-owned, retained for library/JSON consumers, not rendered by mediapm summary rendering.
- `sync_outcome`: Error for missing/failed work; Warning when either warning list is non-empty; else Clean. Exit mapping preserves this (`sync` warnings 3, incomplete library 4).

## Other rules

- Reports stdout, diagnostics stderr. Machine output is raw: CAS `put`/`get`, `tool list` TSV, `--json`, `state compile`, completions, passthrough.
- Counters: one shape, no derived/always-zero counters, past-tense outcomes. Tools `added updated unchanged removed` (`failed` glyph); workflow `executed cached failed` (`blocked` in); materialize `written unchanged removed`; `missing` hidden but gates status. Workflow prints `→ step outputs: <dir>` before each run; export failure is a `Δ` warning.
- Fetch progress: provider-reported measured total is authoritative; opening hint is a seed. Final row reconciles `actual/actual` (never hint-clamped denominator); clamp only fill within current total.
- Truncation keeps variant prefix (`video_untagg`) and media id/name tail; bracketed labels stay balanced.

`tests/scripts/output_vocabulary.rs` enforces it.

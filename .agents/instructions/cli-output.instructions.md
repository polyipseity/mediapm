---
description: "Use when changing CLI or example console output, progress rendering, or workflow warning text."
name: "CLI Output"
applyTo: "src/**/main.rs,src/**/args.rs,src/mediapm-conductor/src/cli.rs,src/**/output/**/*.rs,src/**/progress.rs,src/mediapm-utils/src/report.rs,src/mediapm/examples/**/*.rs,tests/scripts/output_vocabulary.rs"
---

# CLI output

## Vocabulary

- Success: `✓ ...` / `ok ...` (`ok ...` for low-level status only). Failure: `✗ ...` / `error: ...`. Warning: `Δ ...` / `warning: ...`. Progress: `· ...`. Also `Error:`, `Warning:`, `Usage:`.
- No emoji/unicode pictographs. Keep low-level phase/transport labels unchanged unless the contract requires.

## Rendering and ownership

- `mediapm-utils::report` owns rendering primitives, `DiagnosticSink`, `SummarySink`. No direct `eprintln!` in library code; CLI/demo entrypoints render. Narrow `Drop` exception: `Conductor::drop` temp-survivor cleanup may write best-effort stderr + `tracing::debug!`.
- Warnings: `Δ {headline}`. Errors: `✗ {headline}` + indented details. Conductor owns workflow/step diagnostics; mediapm owns tool-sync/materialization/config/service diagnostics.
- `SyncSummary.warnings` mediapm-owned; `conductor_warnings` conductor-owned (sync report v10). Emit one primary diagnostic block per failure.

## Markers and exit

- `[W]` non-fatal notice for completed work. `[F]` failed row/phase. Retryable failed attempt shows red `[F]` only until retry is dispatched, then clears. Recovered retry is informational only, not a warning.
- Overall bars: red on failure/shortfall, yellow on any phase warning/notice, green only when clean. Active/finalizing stays magenta.
- Exit codes stable: sync warnings => exit 3; unresolved library failure => exit 4; workflow/tooling/preflight failure => exit 1. Warning exit follows same warning set as bars.

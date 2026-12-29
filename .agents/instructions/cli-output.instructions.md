---
description: "Use when changing CLI or example console output, progress rendering, or workflow warning text."
name: "CLI Output"
applyTo: "src/**/main.rs,src/**/args.rs,src/mediapm-conductor/src/cli.rs,src/**/output/**/*.rs,src/**/progress.rs,src/mediapm-utils/src/report.rs,src/mediapm/examples/**/*.rs,tests/scripts/output_vocabulary.rs"
---

# CLI output

## Vocabulary

- Success: `✓ ...` / `ok ...` (`ok ...` for low-level status only). Failure: `✗ ...` / `error: ...`. Warning: `Δ ...` / `warning: ...`. Progress: `· ...`. Also allowed: `Error:`, `Warning:`, `Usage:`.
- No emoji/unicode pictographs. Keep low-level phase/transport labels unchanged unless the contract requires.

## Shared rendering

- `mediapm-utils::report` owns plain rendering primitives, `DiagnosticSink` (`warning`/`error` blocks), and `SummarySink` (step summary lines). No direct `eprintln!` in library code; CLI/demo entrypoints render. Narrow `Drop` boundary: `Conductor::drop` temp-survivor cleanup writes a best-effort stderr line plus `tracing::debug!` because no sink is available in `Drop`.
- Warnings: one line `Δ {headline}`. Errors: `✗ {headline}` + indented detail lines (two spaces per depth). Preserve actionable context (step/phase/tool/ids/paths/stderr excerpts) in details.

## Ownership

- Conductor owns workflow/step diagnostics (step-output allocation warnings, step process failure/blocking chains) and renders them through injected sink.
- Mediapm owns tool-sync/materialization/config/service diagnostics and renders them.
- Shared utility is formatting/sink/types only; ownership stays separate.
- Summary lines are step-owned: each step renders and emits its own line through the injected summary sink (tools, one line per workflow run, materialize). No overall step-summary renderer.
- `SyncSummary.warnings` = mediapm-owned; `SyncSummary.conductor_warnings` = conductor-owned (retained, rendered by conductor). Sync report `version` is 10.

## Emission rules

- Emit one primary diagnostic block for one failure. Conductor step failure is rendered once; mediapm must not duplicate the same block (for `WorkflowFailureReported`, keep library error chain + mediapm-owned secondary diagnostics only).
- Process-exit failures keep headline + preserved stderr/details (trimmed; no fake chain). Warning/failure channel follows severity (not stream origin).

## Exit/status

- Keep exit codes stable: sync warnings => exit 3; unresolved library failure => exit 4; workflow/tooling/preflight failure => exit 1.
- Top-level CLI errors print block before exit. Do not regress warning-vs-error precedence.

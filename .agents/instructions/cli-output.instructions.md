---
description: "Use when changing CLI or example console output, progress rendering, or workflow warning text."
name: "CLI Output"
applyTo: "src/**/main.rs,src/**/args.rs,src/mediapm-conductor/src/cli.rs,src/**/output/**/*.rs,src/**/progress.rs,src/mediapm-utils/src/report.rs,src/mediapm/examples/**/*.rs,tests/scripts/output_vocabulary.rs"
---

# CLI output

## Vocabulary

- Success: `✓ ...` / `ok ...` (`ok ...` for low-level status only). Failure: `✗ ...` / `error: ...`. Warning: `Δ ...` / `warning: ...`. Progress: `· ...`. Also allowed: `Error:`, `Warning:`, `Usage:`.
- No emoji/unicode pictographs. Keep low-level phase/transport labels unchanged unless the contract requires.

## Rendering and ownership

- `mediapm-utils::report` owns rendering primitives, `DiagnosticSink`, and `SummarySink`. No direct `eprintln!` in library code; CLI/demo entrypoints render. Narrow `Drop` exception: `Conductor::drop` temp-survivor cleanup may write best-effort stderr + `tracing::debug!`.
- Warnings: `Δ {headline}`. Errors: `✗ {headline}` + indented details (step/phase/tool/ids/paths/stderr).
- Conductor owns workflow/step diagnostics; mediapm owns tool-sync/materialization/config/service diagnostics. Shared utility is formatting/sink/types only.
- Summary lines are step-owned via injected summary sink (tools, one line per workflow run, materialize). No overall step-summary renderer.
- `SyncSummary.warnings` mediapm-owned; `conductor_warnings` conductor-owned. Sync report v10.
- Emit one primary diagnostic block per failure. Conductor step failure renders once; mediapm must not duplicate it (`WorkflowFailureReported` keeps library chain + mediapm secondary diagnostics).

## Exit/status

- Keep exit codes stable: sync warnings => exit 3; unresolved library failure => exit 4; workflow/tooling/preflight failure => exit 1.
- Top-level CLI errors print block before exit. Do not regress warning-vs-error precedence.

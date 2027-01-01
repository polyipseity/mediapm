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

## Progress markers

- `[W]` marks a non-fatal notice for completed work (e.g. fallback/prune warning, materialize skipped entry, workflow warning). `[F]` marks a failed row/phase.
- A retryable failed attempt shows red `[F]` only until the retry is dispatched, then the marker is cleared. A terminal failure keeps `[F]`; a success is green. A recovered retry is informational only (visible as transient row state and `RunSummary.retried_steps`), not a warning.
- Overall bars: red on failure/shortfall, yellow on any phase warning/notice, green only when clean. Active/finalizing stays magenta. Warning rows keep their actual fraction in yellow; markers stay.

## Exit/status

- Keep exit codes stable: sync warnings => exit 3; unresolved library failure => exit 4; workflow/tooling/preflight failure => exit 1.
- Warning exit status follows the same warning set as the bars; recovered retries alone do not produce warning exit.
- Top-level CLI errors print block before exit. Do not regress warning-vs-error precedence.

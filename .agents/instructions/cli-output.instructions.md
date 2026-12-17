---
description: "Use when formatting CLI output in mediapm crates."
name: "CLI output"
applyTo: "src/**/*.rs, src/**/AGENTS.md"
---

# CLI output

- Structured output and colour come from `mediapm_utils::report`/`console::style` and degrade to plain text; every result line uses the shared glyph vocabulary; never hand-roll ANSI escapes or add a formatting dependency.

## Summary design principles

Counters partition a step's items into disjoint outcomes: no derived or always-zero detail counter, a fixed shape per step, and past-tense outcome-noun names (`added`, `written`) over field names. A new step defines its whole partition and maps details in, adding no counters or lines.

One glyph per line, one classifier: `✓` did work and succeeded, `–` nothing to do (all unchanged/cached/skipped), `✗` left the library short. Shortfall wins; `Δ` warnings are notes, never a glyph change. A new step reuses these meanings and names its work, no-op, and shortfall counters.

Raw fields map in. Tools: `added`, `updated` (pruned in), `unchanged`, `removed`, `failed`. Workflow: `executed`, `cached`, `failed` (`blocked` in). Materialize: `written` (`paths`), `unchanged` (`skipped`), `removed` (`removed`+`removed_empty`); `missing` is hidden (it errors) but still feeds `sync_outcome` and exit status.

---
description: "Use when formatting CLI output in mediapm crates."
name: "CLI output"
applyTo: "src/**/*.rs, src/**/AGENTS.md"
---

# CLI output

- Structured output and colour come from `mediapm_utils::report`/`console::style` and degrade to plain text; every result line uses the shared glyph vocabulary; never hand-roll ANSI escapes or add a formatting dependency.

## Summary design principles

Counters partition a step's items into disjoint outcomes: no derived or always-zero counter, one fixed shape per step, past-tense outcome-noun names (`added`, `written`) over field names. A new step defines its whole partition, maps details in, and adds no counters or lines.

One glyph per line, one classifier: `✓` did work and succeeded, `–` nothing to do (all unchanged/cached/skipped), `✗` left the library short; shortfall wins, and `Δ` warnings are notes, never a glyph change. A new step reuses these meanings and names its work, no-op, and shortfall counters.

Raw fields map in: tools `added`, `updated`, `unchanged`, `removed`; `failed` drives the glyph; workflow `executed`, `cached`, `failed` (`blocked` in); materialize `written` (`paths`), `unchanged` (`skipped`), `removed` (`removed`+`removed_empty`); `missing` is hidden (it errors) but still feeds `sync_outcome` and exit status.

The workflow phase announces the outputs root and prints one `Step outputs: <dir>` line per written run (all-cached: none); an export failure is a `Δ` warning, not a failed sync.

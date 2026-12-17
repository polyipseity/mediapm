---
description: "Use when formatting CLI output in mediapm crates."
name: "CLI output"
applyTo: "src/**/*.rs, src/**/AGENTS.md"
---

# CLI output

- Structured output comes from `mediapm_utils::report`; colour comes from `console::style` and must degrade to plain text.
- Never hand-roll ANSI escapes and never add a dependency for formatting.
- A command that prints a result uses the shared glyph vocabulary.

## Summary design principles

Counters partition a step's items into mutually exclusive outcomes: one outcome per item, no derived or always-zero detail counter, a fixed shape per step for scanability, and past-tense outcome-noun names (`added`, `written`) rather than internal field names. A new step defines its complete outcome partition and maps internal details into it instead of adding counters or per-detail lines.

Internal fields map into those buckets. Tools: `added`, `updated` (pruning inside), `unchanged`, `removed`. Workflow: `executed`, `cached`, `failed` (`blocked` folded in). Materialize: `written` (`paths`), `unchanged` (`skipped`), `removed` (`removed` + `removed_empty`); `missing` is not displayed because it errors before the summary exists, but it still feeds `sync_outcome` and the exit status.

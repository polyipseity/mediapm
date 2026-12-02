---
description: "Use when formatting CLI output in mediapm crates."
name: "CLI output"
applyTo: "src/**/*.rs, src/**/AGENTS.md"
---

# CLI output

- Structured output comes from `mediapm_utils::report`; colour comes from `console::style` and must degrade to plain text.
- Never hand-roll ANSI escapes and never add a dependency for formatting.
- A command that prints a result uses the shared glyph vocabulary.
- Other CLI crates may adopt the same formatting later.

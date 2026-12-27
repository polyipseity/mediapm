---
description: "Use when formatting CLI output in mediapm crates."
name: "CLI output"
applyTo: "src/**/*.rs, src/**/AGENTS.md"
---

# CLI output

`mediapm_utils::report` owns every human glyph, prefix, spacing, style, stream, and block shape in the three CLIs, and their example framing. Never hand-write `→`, `Δ`, `✓`, `✗`, `–`, `─`, `Example:`, `warning:`, `error:`, indent, or ANSI escapes.

- Result (stdout): `{icon} {op}    {k}={v}`; `✓` did work, `–` nothing to do, `Δ` warnings, `✗` shortfall wins.
- State (stdout): icon plus `<Subject>: <state>`; service lists sort by label unless a documented order applies.
- Note: `→ {message}` at column 0, stdout in a report, stderr as guidance. Human labels are lowercase except proper nouns, identifiers, paths, and quoted data.
- Warning/error (stderr): `Δ {message}` / `✗ {message}`.
- Report block (stdout): `<subject>:` then `<key>: <value>`, nested deeper.

Report to stdout, diagnostics to stderr. Machine output is raw: CAS `put`/`get`, `tool list` TSV, `--json`, `state compile`, completions, passthrough. A top-level failure prints `✗`, exits 1; status matches glyph (`sync` warnings 3, incomplete library 4).

Counters: one shape, no derived or always-zero counter, past-tense outcomes. Mapping: tools `added updated unchanged removed` (`failed` glyph); workflow `executed cached failed` (`blocked` in); materialize `written unchanged removed`; `missing` hidden but gates status. Workflow prints a `→ step outputs: <dir>` note before each run; an export failure is a `Δ` warning.

- Fetch progress: provider-reported measured total is authoritative; opening hint is a seed. Final row reconciles `actual/actual` (e.g. `6.5M/6.5M`), never a max-clamped hint denominator; clamp only fill within current total.
- Truncation keeps variant prefix (`video_untagg`) and media id/name tail; bracketed labels stay balanced. Test rendered bracketed final form.

`tests/scripts/output_vocabulary.rs` enforces it.

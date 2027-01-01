---
description: "Use for markdown, TOML, scripts, tool config and commits."
name: "Authoring and repo conventions"
applyTo: "AGENTS.md, src/**/AGENTS.md, README.md, .agents/**/*.md, .opencode/**/*.md, .github/**/*.md, **/*.toml, scripts/**, opencode.json, opencode.jsonc, .vscode/settings.json, .github/workflows/**/*.yml, .github/workflows/**/*.yaml, .github/dependabot.yml, .editorconfig, .gitattributes, .commitlintrc.mjs"
---

# Authoring and repo conventions

## Markdown and agent customization

Root `AGENTS.md` is durable/repo-wide; file detail in focused instructions; absent downstream files described as optional/future-facing.

- Markdown lint: `.markdownlint.jsonc` (root), `.agents/.markdownlint.jsonc` (overrides). Do not hard-wrap.
- Link, don't embed: point to `.github/workflows/ci.yml`, `.commitlintrc.mjs`, `opencode.jsonc`, `.vscode/settings.json`.
- `.instructions.md`/`.prompt.md`: YAML frontmatter with `description`, `name`, `applyTo`; preserve `argument-hint`, `${input:...}`.
- `.opencode/commands/` symlinks `.agents/prompts/`; edit `.agents/prompts/` only. `.opencode/` is untracked and never hook-checked.
- No `.github/copilot-instructions.md`; no `docs/`. Durable facts in instructions, `AGENTS.md`, or coverage-matrix rows.
- `AGENTS.md` only at repo root, `src/<crate>/`, or `src/mediapm-conductor-builtins/<builtin>/`; `README.md` only at repo root and `scripts/picard-parity/`. Adding either elsewhere needs explicit owner approval.

## TOML and scripts

- `Cargo.toml`: workspace inheritance (`*.workspace = true`), `[lints] workspace = true` in every crate; no unused deps; internal path deps `default-features = false`.
- Helpers in `scripts/`, self-tests in `tests/scripts/` (crate `mediapm-tests`); no test scripts in `scripts/`.
- Twin rule: `.sh` + `.ps1` for user-facing helpers with identical CLI/output. Newlines/executable bits per `.editorconfig`/`.gitattributes` (`*.sh` LF, `*.ps1`/`*.bat` CRLF).

## Commit message policy

`type(scope): subject`, scope mandatory; never `mediapm: ...`, `conductor: ...`, `cas: ...`, or `<crate-or-tool>:` prefixes. Subject alone unless misleading; body only for deleted mechanism, behaviour differing from a rule, or accepted trade-off; max three lines of why. Body/footer lines <= 100 chars.

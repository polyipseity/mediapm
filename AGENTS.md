# Project Guidelines

## Repository Shape

- Rust workspace for mediapm; root `AGENTS.md` workspace-wide, no `.github/copilot-instructions.md`.
- Rules in `.agents/instructions/*.instructions.md`, workflows in `.agents/prompts/*.prompt.md` + mirrored `.opencode/commands/`, skills in `.agents/skills/<skill>/`. Crate and builtin rules live in `src/<crate>/AGENTS.md` and `src/mediapm-conductor-builtins/<builtin>/AGENTS.md`; `mediapm-test-support` uses this file.
- Crates: `mediapm-cas`, `mediapm-conductor`, `mediapm-conductor-builtins/*`, `mediapm`, `mediapm-{,cas-,conductor-}cli`, `mediapm-utils`, `mediapm-example-support`, `tests/` (`mediapm-tests`). Integration tests `tests/mod.rs` + `e2e|int|prop/`; config `opencode.jsonc`, `.vscode/settings.json`, `.github/workflows/`, `.commitlintrc.mjs`, `.editorconfig`, `.markdownlint*.jsonc`.

## Core Contract

- Read code/config first; keep this file short, detail in narrow `applyTo` instructions.
- Engineering: pure core/imperative shell, incremental, async I/O, `ractor`, strong types, deterministic serde. Baseline `ractor`, `blake3`, `futures`/`async-trait`, `tracing`, `serde`.
- No `Option` in user config; serde defaults in `src/mediapm/src/config/defaults.rs`. NEVER `git reset`; use `git revert` or `git restore`.
- Pointers in `.agents/instructions/`: `mediapm-architecture`, `rust-workflow`, `sdd-tdd`, `state-and-versioning`, `tool-provisioning`, `temp-and-paths`, `workflow-runtime`.

## Key Invariants

- `mediapm-conductor`: `conductor.ncl` user intent, `conductor.generated.ncl` machine-managed, unresolvable conflicts fail fast.
- `mediapm-conductor-builtins`: stable contract; CLI flag/option string args, API `BTreeMap<String, String>` args + optional payload bytes.
- `mediapm` composes CAS + Conductor, no direct dependency on individual builtin crates (`src/mediapm/AGENTS.md`).
- Instance-key identity v9: `INSTANCE_KEY_VERSION` in `src/mediapm-conductor/src/instance_key.rs`, contract in `src/mediapm-conductor/AGENTS.md`.

## Workflow and Policy

- SDD/TDD spec-first/test-first; plans in gitignored `.pi/plans/`, never `docs/`; never commit `.superpowers/`, no `git add -f` (`sdd-tdd.instructions.md`).
- Validation: fast inner loop, full/parity gates at checkpoints; source of truth `Cargo.toml`, `.cargo/config.toml`, `rust-toolchain.toml`, `.github/workflows/ci.yml`, `prek.toml` (`rust-workflow.instructions.md`).
- Disk: if >=1% free, continue. If <1% free/out-of-space: `cargo clean` here only; if still <2%, run `scripts/clean-mediapm-temp` janitor (sh/ps1) on `mediapm-*` temp roots only, not general cleanup; if still <2%, clear `examples/outputs/` only; if still <2%, stop and report. Nothing else.
- Dependencies: minimal explicit, no unused; optional behavior behind features; internal cross-crate deps `default-features = false` unless required (`rust-workflow.instructions.md`).
- CLI/API parity: no capability gaps (`rust-workflow.instructions.md`).
- Commits `type(scope): subject`, scope crate/tool, never `mediapm: ...` (`authoring.instructions.md`).
- Persisted schema/wire/domain-separator/key versions are integers (`state-and-versioning.instructions.md`).
- Newlines Markdown/shell LF, PowerShell/batch CRLF; no JS package-manager manifests/lockfiles (`authoring.instructions.md`).

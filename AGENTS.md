# Project Guidelines

## Repository shape

- Rust workspace for mediapm; root `AGENTS.md` is workspace-wide. No `.github/copilot-instructions.md`.
- Rules in `.agents/instructions/*.instructions.md`; workflows in `.agents/prompts/` (`.opencode/commands/` symlinks it; edit `.agents/prompts/` only); skills in `.agents/skills/<skill>/`. Crate/builtin rules in `src/<crate>/AGENTS.md` and `src/mediapm-conductor-builtins/<builtin>/AGENTS.md`.
- Product crates: `src/mediapm-*` plus `tests/` (`mediapm-tests`, `tests/{e2e,int,prop}/`). Config: `opencode.jsonc`, `.github/workflows/`, `.commitlintrc.mjs`.

## Core contract

- Read code/config first; keep this file short; detail in narrow `applyTo` instructions.
- Engineering: pure core/imperative shell, incremental, async I/O, `ractor`, strong types, deterministic serde.
- No `Option` in user config; serde defaults in `src/mediapm/src/config/defaults.rs`. NEVER `git reset`; use `git revert` or `git restore`.

## Key invariants

- `mediapm-conductor`: `conductor.ncl` user intent, `conductor.generated.ncl` machine-managed; unresolvable conflicts fail fast.
- `mediapm-conductor-builtins`: stable contract; CLI flag/option string args, API `BTreeMap<String, String>` args + optional payload bytes.
- `mediapm` composes CAS + Conductor, no direct dependency on individual builtin crates.
- Instance-key identity v9: `INSTANCE_KEY_VERSION` in `src/mediapm-conductor/src/instance_key.rs`.
- Config/schema layers are distinct (mediapm document config, conductor document config, user config, workspace cache, user cache); names/titles/exports state owner and scope.

## Workflow and policy

- SDD/TDD spec-first/test-first; plans in gitignored `.pi/plans/`, never `docs/`; never commit `.superpowers/`, no `git add -f`.
- Validation: fast inner loop locally; push and let CI run full gates. Never run `test-all`, `test-doc-all`, `build-all`, or `prek run -a` locally.
- CLI/API parity: no capability gaps.
- Disk: >=1% free continue. If <1%: `cargo clean` here only; if still <2% run `scripts/clean-mediapm-temp` on `mediapm-*` temp roots only; if still <2% clear `examples/outputs/` only; if still <2% stop and report.
- Deps: minimal explicit, no unused; optional behavior behind features; internal cross-crate deps `default-features = false` unless required.
- Commits `type(scope): subject`, scope crate/tool, never `mediapm: ...`; body/footer lines <= 100 chars.
- Persisted schema/wire/domain-separator/key versions are integers. Markdown/shell LF, PowerShell/batch CRLF. No JS package-manager manifests/lockfiles.

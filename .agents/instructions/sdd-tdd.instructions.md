---
description: "Use for features, bugs, errors, SDD/TDD and coverage."
name: "SDD, TDD, and errors"
applyTo: "**/*"
---

# SDD, TDD, and errors

## Workflow

- Artifacts in `.pi/plans/` (gitignored), never `docs/`; durable facts in instructions, `AGENTS.md`, or coverage matrix.
- Feature: spec (invariants/contracts/edges) -> tests (unit `#[cfg(test)]`, integration `tests/{e2e,int,prop}/`) -> implement -> coverage matrix. Nondeterministic tests assert the selected path and never skip. Bug: failing reproduction, fix, then `cargo test --no-fail-fast` for touched crate.
- Verify plan premises in repo before writing. Completion cites the command run and its result. Local closeout is the fast loop; push and let CI run full gates. No silent deferral; implement or record evidence-backed `by-design`.
- Regression/parity tests assert observable counters/output (no-op zero work, final rendered totals), not absence of a removed guard.

## Regression (schema strictness)

R1 `regression_*` reject per closed hole with clear diagnostic. R2 round-trip previously valid minimal doc. R3 migration round-trips green and satisfies target contract. R4 parity tests/containment updated in same commit (not weakened) + strictness. R5 `tests/int/schema_strictness.rs` asserts unknown field/fractional integral/unknown enum errors. R6 names: `strict_*`/`regression_*`/`parity_*`.

## Coverage matrix

`.agents/coverage-matrix.md` (outside auto-load) changes with specs/tests. Markers: `[covered]` (named test asserts item) or `[by-design]` (named evidence). `[partial]`/`[missing]` are forbidden.

## Error codes and taxonomy

- `error[CRATE-TYPE###]: <description>`; prefixes `MPM`, `CAS`, `CND`, `UTL`; `E` aborts, `W` non-fatal. Catalog in `MediaPmError::code` + workspace enums; no catalog codes at construction sites.
- `MediaPmError` carries context: `Io` (`operation`, `path`, `source`), `ConductorDocument` (`operation`, `path`, `detail`); `ConfigValidation` is the sole structured variant (`context`/`detail`/`suggestion` required).
- Conductor errors via `?`/`From`; `Workflow` wrap only with extra context. Provisioning: non-critical warnings in `ToolSyncReport`, critical (doc load/save, CAS import) `Err`.
- Source: `src/mediapm/src/error.rs`, `src/mediapm-conductor/src/error.rs`, `src/mediapm-cas/src/error.rs`.

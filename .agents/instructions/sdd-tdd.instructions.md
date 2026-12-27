---
description: "Use for features, bugs, errors, SDD/TDD and coverage."
name: "SDD, TDD, and errors"
applyTo: "**/*"
---

# SDD, TDD, and errors

## Workflow

- Artifacts in `.pi/plans/` (gitignored), never `docs/`; facts in instructions/`AGENTS.md`/matrix.
- Feature: spec (`AGENTS.md` invariants/contracts/edges) -> tests (unit `#[cfg(test)]`, integration `tests/int/`/`tests/e2e/`, property `#[cfg(feature = "proptest")]`, demos) -> implement -> coverage matrix. Nondeterministic tests assert the selected path and never skip. Bug: failing reproduction, fix, `cargo test --no-fail-fast`, spec entry for gaps.
- Verify plan premises in repo before writing. Checkboxes/reports are not evidence: closure needs command output/logs (full gates after last functional commit, `prek run -a`, pushed-head CI) and saved stdout/stderr/exit status. No silent deferral; implement or record evidence-backed `by-design`.
- Regression/parity tests assert observable counters/output (no-op zero work, final rendered totals), not absence of a removed guard. Schema export tests assert exact tree/provenance/all readable versions. R4 parity/containment/coverage updates land in the same commit.

## Regression requirements (schema strictness)

R1 `regression_*` reject per closed hole with clear diagnostic; R2 round-trip previously valid minimal doc; R3 migration round-trips green and satisfies target contract; R4 parity tests/containment updated in same commit (not weakened) + strictness; R5 `tests/int/schema_strictness.rs` asserts unknown field/fractional integral/unknown enum errors; R6 `strict_*`/`regression_*`/`parity_*` names.

## Validation gates

`prek`: `cargo fmt`, lint, checks; gates and example runs per `rust-workflow.instructions.md`. Example changes: embedded `main()` tests + explicit run. Per release: spec items vs tests.

## Coverage matrix

`.agents/coverage-matrix.md` (outside `.agents/instructions/` auto-load glob) changes with specs/tests; ASCII markers `[covered]` (test asserts item), `[partial]`, `[missing]`, `[by-design]` (untestable, records why); no unicode emoji.

## Error codes and taxonomy

- `error[CRATE-TYPE###]: <description>`; prefixes `MPM`, `CAS`, `CND`, `UTL`; `E` aborts, `W` non-fatal. Catalog in `MediaPmError::code` + workspace enums; no catalog codes at construction sites.
- `MediaPmError` carries context: `Io` (`operation`, `path`, `source`), `ConductorDocument` (`operation`, `path`, `detail`); `ConfigValidation` is the sole structured variant (`context`/`detail`/`suggestion` required); other variants derive the code from `MediaPmError::code`.
- Conductor errors via `?`/`From`; `Workflow` wrap only with extra context. Provisioning: non-critical warnings in `ToolSyncReport`, critical (doc load/save, CAS import) `Err`. Use `Io` for filesystem, `ConductorDocument` for NCL `decode_document`/`encode_document`, `ConfigValidation` for fail-fast config and Nickel/serde decode of `mediapm.ncl`.
- `src/mediapm/src/error.rs`, `src/mediapm-conductor/src/error.rs`, `src/mediapm-cas/src/error.rs`.

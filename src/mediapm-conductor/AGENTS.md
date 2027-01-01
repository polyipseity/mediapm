# Conductor crate

Orchestration from `conductor.ncl`; `conductor.generated.ncl` machine-managed; outputs CAS-backed.

## Scope

`config`, `state`, `orchestration`, `provision`, `tools`, `gc.rs`, `defaults.rs`, CLI/API entry points. CLI/API parity via `ConductorApi`/`Conductor`. No indicatif in library.

## Config and state

- User `conductor.ncl`, machine `conductor.generated.ncl`, state `.conductor/state.json` (pretty JSON, own `version`).
- Ranked merge (`config/source.rs`): `--config <RANK>:<PATH>`; lower rank wins, user 0, generated 1, equal-rank disagreement errors. Migrate before merging. Automation mutates only generated doc.
- Config v17: runtime splits `conductor`/`cas`/`paths`. Document-config fields use `Value::Raw<T>`/`Value::Resolved<T>`; omission/explicit stay distinct.
- Defaults: instance TTL/maintenance 86400s; CAS maintenance interval 86400s, reconstructed cache TTL 3600. `cas.verify_on_read` `{always,modified,sample,stale}` default `modified`.
- `max_concurrent_calls`: `null` or >=1; `max_retries` default 3 (`0` = one attempt). External-data invariant: every CAS hash named by a doc is declared in `external_data` (fail fast).

## Core invariants

- Pure planner/imperative shell, deterministic ids/serialization/content-addressed work, atomic writes; Tokio + `ractor`.
- Step `tool` matches `ToolSpec.name` via `find_tool_by_name`. GC roots = surviving outputs + `external_data` keys + tool hashes; never disable GC.
- Host builtins via `RunWorkflowOptions::host_builtins`; static dispatch first, no shadowing.
- Fail fast on invalid docs/merge conflicts/undeclared hashes/missing inputs/captures/un-dispatchable builtins.

## Environment and execution

- Scrub ambient env; pass only declared names from platform defaults, `inherited_env_vars`, literal `env_vars`. Literal outranks; empty value = host value.
- `runtime.materialization.payload_staging` default/per-tool (`inherit`/`in_place`, `hard_link`, `copy`); cwd stays sandbox.
- Outputs are explicit capture specs honoring recorded identity, `allow_empty`, persistence facts, required outputs.

## Instance key v9

- `INSTANCE_KEY_VERSION = 9` (`instance_key.rs`, domain `mediapm/conductor/tool call instances/v9`). Versions 7/8 migration inputs only.
- Keyed mode reads sibling `instance-key-secret.hex` (64 lowercase hex chars + newline, atomic write, Unix `0600`). State stores only `KeyedHash` verifier `blake3-keyed:`; CAS hashes keep `blake3:`.
- Force-generate replaces file+verifier when state has no verifier. Force-disable permits unkeyed mode only with file gone and overrides stored verifier. Verifier mismatch is error. Keyed v9 misses older unkeyed records (re-execute).

## Locking

- Single-writer discipline, no stale lock takeover; facade state gate for read-modify-write.
- `Conductor` owns `runtime_gate: Arc<DirGate>`. `shutdown().await` closes after background pass settles; refused mutation surfaces as `ConductorError::Io`.

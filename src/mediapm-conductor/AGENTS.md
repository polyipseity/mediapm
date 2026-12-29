# Conductor crate instructions

`src/mediapm-conductor/`: orchestration from `conductor.ncl`; `conductor.generated.ncl` machine-managed; outputs CAS-backed.

## Scope and entry points

- Source: `config`, `state`, `orchestration`, `provision`, `tools`, `gc.rs`, `defaults.rs`, plus CLI/API/conductor entry points.
- CLI/API parity: handlers call `ConductorApi`/`Conductor` with same validation/mutation semantics; only args/formatting differ.
- No indicatif in library: progress via `RunWorkflowOptions.progress_group`/`progress_sender`, `WorkflowStepEvent` (`workflow-runtime.instructions.md`).

## Configuration and state

- User `conductor.ncl`, machine `conductor.generated.ncl`, runtime state `RuntimeStoragePaths.state_file_path` (default `.conductor/state.json`, pretty JSON with own `version`, not Nickel).
- Ranked merge (`config/source.rs`): repeatable `--config <RANK>:<PATH>`; lower rank wins, user 0, generated 1, equal-rank disagreement errors. Migrate to one schema version before merging; never order a conflict. State loads/saves separately; automation mutates only generated doc.
- Config v17 (`config/versions/`): runtime splits `runtime.conductor`, `runtime.cas`, `runtime.paths` (conductor owns conductor+CAS schemas). Paths use `conductor_*` + `cas_store_dir`; reject `mediapm_dir`/`mediapm_*`; standalone generated env path derives as `<conductor_env_file>.generated`. Schema dirs default to `schemas/` (`.mediapm/schemas/{conductor,mediapm}` in workspace). Owns shared runtime schema/defaults/types (`config/mod.rs`); `mediapm` inherits, no mirror.
- Defaults: `conductor.instance_ttl_seconds`/maintenance 86400, provisioned-tool TTL 86400; `cas.maintenance_interval_seconds` 86400, reconstructed cache TTL 3600. `cas.verify_on_read` `{always,modified,sample,stale}` default `modified` (sample 1024, stale 2592000s); `false` disables, `true` defaults, partial merges, all-false valid, OR. Relative `conductor_step_outputs_dir` resolves against outermost doc dir.
- Schema export ownership: conductor exports own/CAS-owned schemas (`state`, `cas-metadata`, `cas-maintenance`, `conductor-maintenance`, `provisioned-tool-metadata`, `step-output-manifest`); never exports user-cache schemas (`config-schema-catalog.instructions.md`).
- Generated docs are full explicit (all effective values/defaults), deterministic sorted keys, shared banner, no per-field comments; missing doc is generated. Defaulted document-config fields use `Value::Raw`/`Value::Resolved` (`mediapm_utils::value`): omission follows typed defaults, explicit values stay explicit; migrations preserve presence.
- Paths from `RunWorkflowOptions.runtime_storage_paths` (not doc fields except runtime behavior/platform inherited env config). Contract export writes evaluated Nickel sources (`mod.ncl` + imports) before execution; `export-schemas` exports Nickel, not JSON schema.
- `max_concurrent_calls`: `null` (default) or >=1; `max_retries` 3 default, `0` = one attempt; step override only `step.runtime.max_retries`; no impurity gate (state pointer moves only on success, D4a).
- External-data invariant: every CAS hash named by a doc is declared in `external_data` (tool `runtime.content_map` values, `${external_data.<hash>}` in step inputs/tool defaults/tool command parts, hash-valued inputs); `validate_external_data_invariant` fails fast at decode/encode/merge. Import declares its content map; removal retires entries nothing else names. Integer versions/sequential migrations: `state-and-versioning.instructions.md`.

## Core invariants

- Pure planner/imperative shell, deterministic ids/serialization/content-addressed work, atomic writes; Tokio + `ractor` typed-message actors. Step `tool` matches `ToolSpec.name` via `find_tool_by_name` (not tools map key); staging resolved at read (`NickelDocument::effective_payload_staging`).
- GC roots = surviving outputs + `external_data` keys + tool hashes (`gc.rs`/`conductor_impl.rs`); never disable GC as workaround. 3-phase provider (`ToolProvider`/`ToolRequirements`), conductor cache `<conductor_tools_dir>` (default `<conductor_dir>/tools`) keyed by conductor id with metadata/lock/payload guards (`tool-provisioning.instructions.md`).
- Host builtins `HostBuiltin`/`HostBuiltins`/`HostBuiltinRequest` (`tools/host_builtin.rs`) via `RunWorkflowOptions::host_builtins`; static dispatch first, no shadowing, doc ids checked at run start; logic in `src/mediapm-conductor-builtins/*`, gating in `tools/mod.rs`. Fail fast on invalid docs/merge conflicts/undeclared hashes/missing inputs/captures/un-dispatchable builtins; preserve useful context for process and CAS failures.

## Environment model

Scrub ambient env; pass only declared names from platform defaults (`runtime.environment.platform_inherited_env_vars`, host entry), `inherited_env_vars`, literal `env_vars`. Literal outranks inherited/platform key; empty value = host value. Non-empty literals inlined as key material; inherited/empty reads provenance only; `conductor tool run` uses same resolver.

## Instance key v9 and secret

- `INSTANCE_KEY_VERSION = 9` (`src/mediapm-conductor/src/instance_key.rs`, domain `mediapm/conductor/tool call instances/v9`). Versions 7/8 migration inputs only. Records carry `key_version`/`attempted_key_version_nk`.
- Keyed mode reads sibling `instance-key-secret.hex` (64 lowercase hex chars + newline, sibling temp+rename, Unix `0600`, byte-frequency sanity check; relaxed loads accept uppercase/no newline). State stores only `KeyedHash` verifier `blake3-keyed:`; CAS hashes keep `blake3:`.
- Force-generate replaces file+verifier when state has no verifier. Force-disable permits unkeyed mode only with file gone and overrides stored verifier. Verifier mismatch is error. Keyed v9 misses older unkeyed records (re-execute, not privatized). Output hashes/timestamps/persistence facts/inherited host env values stay results, not key material.

## Locking and workspace safety

Single-writer discipline, no stale lock takeover; facade state gate for read-modify-write; coordinator/GC/run must not race. `Conductor` owns `runtime_gate: Arc<DirGate>` for runtime-root creation, state temp-file write+rename, and sandbox/payload-materialization creation. `shutdown().await` closes after background pass settles; `Drop` closes best effort. Refused mutation surfaces as `ConductorError::Io`.

## Work materialization and CAS IO

- `runtime.materialization.payload_staging` default/per-tool (`inherit`/`in_place`, `hard_link`, `copy`): `copy` materializes `tool_content_map` into sandbox, `in_place` from derived payload dir, `hard_link` links; cwd stays sandbox for outputs/capture.
- Outputs are explicit capture specs; settlement/cache probe/materialization honor recorded identity, `allow_empty`, persistence facts, required outputs; missing required blobs on work-skipping paths downgrade to re-execution/invalidation.

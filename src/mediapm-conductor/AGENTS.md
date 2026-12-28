# Conductor crate instructions

`src/mediapm-conductor/`: orchestration from `conductor.ncl`; `conductor.generated.ncl` machine-managed; outputs CAS-backed.

## Scope and entry points

- Source: `src/` modules `config`, `state`, `orchestration`, `provision`, `tools`, plus `gc.rs`, `defaults.rs`, and CLI/API/conductor entry points.
- CLI/API parity: handlers call `ConductorApi`/`Conductor`, same validation/mutation semantics; only args/formatting differ.
- No indicatif in library: progress via `RunWorkflowOptions.progress_group`/`progress_sender`, `WorkflowStepEvent`; rules in `workflow-runtime.instructions.md`.

## Configuration and state

- User `conductor.ncl`, machine `conductor.generated.ncl`, runtime state `RuntimeStoragePaths.state_file_path` (default `.conductor/state.json`, pretty JSON with own `version`, not Nickel) (`state-and-versioning.instructions.md`).
- Ranked merge (`config/source.rs`): repeatable `--config <RANK>:<PATH>`; lower rank number wins, user 0, generated 1, arbitrary ranks ordered alike, equal-rank disagreement errors. Versions migrate to one schema version before merging and never order a conflict. State loads/saves separately; automation mutates only the generated document.
- Config v16 (`config/versions/`): runtime splits into `runtime.conductor`, `runtime.cas`, `runtime.paths` (conductor owns conductor+CAS schemas). Paths use `conductor_*` plus `cas_store_dir`; reject `mediapm_dir`/`mediapm_*`; standalone generated env path is derived as `<conductor_env_file>.generated`. Owns shared runtime schema/defaults/types (`config/mod.rs`); `mediapm` inherits, no mirror.
- Defaults: `conductor.instance_ttl_seconds`/maintenance 86400, provisioned-tool TTL 86400; `cas.maintenance_interval_seconds` 86400, reconstructed cache TTL 3600. `cas.verify_on_read` `{always,modified,sample,stale}`: default `modified`, sample 1024, stale 2592000s; `false` disables, `true` defaults, partial merges, all-false valid, OR. Relative `conductor_step_outputs_dir` resolves against outermost doc dir.
- Schema export ownership: conductor exports its own/CAS-owned schemas (`state`, `cas-metadata`, `cas-maintenance`, `conductor-maintenance`, `provisioned-tool-metadata`, `step-output-manifest`); it never exports user-cache schemas. See `.agents/instructions/config-schema-catalog.instructions.md`.
- Generated documents state every value explicitly (full explicit, deterministic sorted keys), shared banner, no per-field comments; per-type exception lists need owner justification (minimal `mediapm.conductor.ncl` documented), and a missing document is generated.
- Paths from `RunWorkflowOptions.runtime_storage_paths` (not doc fields except runtime behavior/platform inherited env config). Contract export writes evaluated Nickel sources (`mod.ncl` + imports) before execution; `export-schemas` exports Nickel, not JSON schema.
- `max_concurrent_calls`: `null` (default) or >=1; `max_retries` 3 default, `0` = one attempt; step override only `step.runtime.max_retries`; no impurity gate (state pointer moves only on success, D4a).
- Integer versions/sequential migrations (`state-and-versioning.instructions.md`, `config/versions/`, `state/versions/`).
- External-data invariant: every CAS hash named by a doc is declared in `external_data` (tool `runtime.content_map` values, `${external_data.<hash>}` in step inputs/tool defaults/tool command parts, hash-valued inputs); `validate_external_data_invariant` fails fast at decode/encode/merge. An import declares its content map; a removal retires entries nothing else names. See `config/versions/{mod,merge}.rs`, `orchestration::step_worker::template::external_data_hashes`.

## Core invariants

- Pure planner/imperative shell, deterministic ids/serialization/content-addressed work, atomic writes; Tokio + `ractor` typed-message actors, step workers as actors. A step's `tool` value matches `ToolSpec.name` through `find_tool_by_name`, not the tools map key; staging resolved at read (`NickelDocument::effective_payload_staging`).
- GC roots = surviving outputs + `external_data` keys + tool hashes (`gc.rs`/`conductor_impl.rs`); never disable GC as workaround. 3-phase provider (`ToolProvider`/`ToolRequirements`), conductor cache `<conductor_tools_dir>` (default `<conductor_dir>/tools`) keyed by conductor id with metadata/lock/payload guards (`tool-provisioning.instructions.md`, `tools/provider/`, `tools/preset/`, `provision/`).
- Host builtins `HostBuiltin`/`HostBuiltins`/`HostBuiltinRequest` (`tools/host_builtin.rs`) via `RunWorkflowOptions::host_builtins`; static dispatch first, no shadowing, doc ids checked at run start; logic in `src/mediapm-conductor-builtins/*`, gating in `tools/mod.rs`. Fail fast on invalid docs, merge conflicts, undeclared hashes, missing inputs/captures, un-dispatchable builtins (`sdd-tdd.instructions.md`); preserve useful context for process and CAS failures.

## Environment model

Scrub ambient env; pass only declared names from platform defaults (`runtime.environment.platform_inherited_env_vars`, host entry), `inherited_env_vars`, literal `env_vars`. A literal outranks inherited/platform key; empty value = host value. Non-empty literals are inlined as key material; inherited/empty reads provenance only; `conductor tool run` uses the same resolver. `mediapm_utils::child_env`; helpers `config/mod.rs`; resolution `orchestration/step_worker/`, `env_registry.rs`, `cli.rs`.

## Instance key v9 and the instance key secret

- `INSTANCE_KEY_VERSION = 9` with derivation in `src/mediapm-conductor/src/instance_key.rs` (domain `mediapm/conductor/tool call instances/v9`). Versions `7` and `8` remain migration inputs only. Records carry `key_version`/`attempted_key_version_nk`.
- Keyed mode reads the sibling `instance-key-secret.hex` beside the conductor state file: 64 lowercase hex characters plus one newline, published through a sibling temporary and rename with Unix mode `0600`, passing a byte-frequency sanity check under the strict generated format; relaxed loads accept uppercase hex without the newline. State stores only a `KeyedHash` verifier prefixed `blake3-keyed:`. CAS hashes keep `blake3:`.
- Force-generate replaces the file and verifier when state records no verifier. Force-disable permits unkeyed mode only with the file gone and overrides a stored verifier. A verifier mismatch is an error.
- Keyed v9 misses older unkeyed records, which re-execute instead of being privatized. Output hashes, timestamps, persistence facts, and inherited host env values stay results, not key material.

## Locking and workspace safety

Single-writer discipline, no stale lock takeover; facade state gate for read-modify-write; coordinator/GC/run must not race. `Conductor` owns `runtime_gate: Arc<DirGate>` for runtime-root creation, state temp-file write and rename, and sandbox/payload-materialization creation (`create_sandbox`, `materialize_content_map`). `shutdown().await` closes it after the background pass settles; `Drop` closes it best effort. A refused mutation surfaces as `ConductorError::Io` naming the operation. Pointers `conductor_impl.rs`, `orchestration/`, `gc.rs`; CAS gate in `mediapm-cas`.

## Work materialization and CAS IO

- Staging `runtime.materialization.payload_staging` default/per-tool (`inherit`/`in_place`, `hard_link`, `copy`); `copy` materializes `tool_content_map` into sandbox, `in_place` from the derived payload dir, `hard_link` links; cwd stays sandbox for outputs/capture; path/payload-argument qualification per step worker/provision code.
- Outputs are explicit capture specs; settlement/cache probe/materialization honor recorded identity, `allow_empty`, persistence facts, required outputs; missing required blobs on work-skipping paths downgrade to re-execution/invalidation.
- Pointers `provision/`, `provision/helpers.rs`, `orchestration/step_worker/{executor,process,cache,template}.rs`, `orchestration/coordinator.rs`.

## Build, test, and change discipline

`cargo test-pkg mediapm-conductor`, focused `cargo test -p mediapm-conductor <test_name>`, `cargo clippy-pkg mediapm-conductor`, `cargo build-pkg mediapm-conductor`; gates in `rust-workflow.instructions.md`.

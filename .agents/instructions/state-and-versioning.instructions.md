---
description: "Use for persisted state, migrations, Nickel schemas and versioning."
name: "State, versioning, and Nickel"
applyTo: "src/**/*.rs, **/*.ncl"
---

# State, versioning, and Nickel

## Integer versioning

- Schema, wire, domain-separator, key-scheme, migration versions are integers: `v1 -> v2 -> v3`; never `v2.1`, never invented/renumbered. SemVer packages/upstream tags out of scope. Scheme change = new integer; delete compatibility branches for unreleased revisions.
- Keep scheme/schema versions separate when independent; runtime scheme constant belongs to deriving module, not `versions/` wire module. Historical decode/test formats are real versions: export schema (e.g. materialization cache v1 schema-only, current `CACHE_VERSION = 2`), never rename current data.

## Conductor state v7 and instance keys

- Conductor state is V7: `instance_key_secret_verifier` holds a keyed verifier or explicit `null`, and older states migrate to V7 on load. The verifier is not the secret.
- Instance-key versioning, keyed digests, and secret handling: `src/mediapm-conductor/AGENTS.md`.

## State format reality

- `state.json`: machine-managed pretty JSON, always written (audit, no byte-change detection), not Nickel.
- `mediapm.ncl` user intent; `conductor.generated.ncl` machine runtime; legacy `state.ncl` auto-migrated on load then deleted; never write new `.ncl` state.
- Missing, unknown, or unparseable version aborts load; never rebuild empty. Only a missing file rebuilds.
- `state.conductor.json` has independent integer ladder loaded separately.
- Mediapm/conductor JSON data files write a relative `$schema` (CAS metadata excepted); reads ignore unknown `$schema`. User config (`<user config dir>/config.json`, default `<OS config dir>/mediapm/...`) and user-cache indexes (`tools.json`, `tool_metadata.json`, default `<OS cache dir>/mediapm/...`) use relative refs into `schemas/<schema-id>/vN.schema.json`: `user-config` -> `schemas/user-config/v1.schema.json`, `user-cache-tools` -> `schemas/user-cache-tools/v2.schema.json`, `user-cache-tool-metadata` -> `schemas/user-cache-tool-metadata/v2.schema.json`.
- User-scope schema lifecycle: validate/decode existing user config before mutation (unsupported/malformed fails fast with zero mutations); migrate data and persist only when changed; write all readable schema versions under `schemas/<schema-id>/` (skip byte-identical files); remove stale generated `v<digits>.schema.json` files only inside that schema-id dir. No adjacent user schema placement/pruning.
- Migration-only ensure cleanup is non-recursive/exact (`config.v<digits>.schema.json`, `tools.v<digits>.schema.json`, `tool_metadata.v<digits>.schema.json`) in user config/cache dirs and legacy `<user_cache_dir>/cache/` (remove legacy `cache/` only when empty), preserves unknown files, runs after legacy data migration/schema writes, runs even without data migration, and is idempotent. `mediapm global init`, auth commands, TTL-resolution/sync startup, status/prune/clear/service/sync/examples ensure dirs/config/schema dirs; `global tool-cache clear` preserves config and recreates cache schema dirs/files; `global path` is side-effect free. Removed aliases: `ensure_global_directory_layout`, `CacheTtlsFromUserTimings`.

## Credentials outside state

Versioned `auth.json` (path/overrides in `temp-and-paths.instructions.md`), v6 closed records plus typed-key `cache` (`expires_at_unix`); `musicbrainz` has credentials plus optional `session: { token }` (token mandatory). v1-v5 migrate on read; unknown key/shape/field/service, malformed JSON, or bad version = decode error. Missing file = all logged out; missing record = one service. Outside runtime root, gitignored, `*.json.tmp` rename, `0600` Unix, redacted `Debug`.

## mediapm state shape

- `MEDIAPM_STATE_VERSION = 5` independent of `MEDIAPM_DOCUMENT_VERSION = 20`; V1-V4 migrated read-only, V5 written; `recheck_seconds` `"always"`/`"never"`/positive seconds. V5: `version`, `managed_files`, `managed_tools`; no per-media progress map. v17 sanitize: `sanitize_paths` `"default"`/`false`/object; `sanitize_names` `"inherit"`/`"default"`/`false`/object; ownership per node/component (folder/leaf independent; child `"inherit"` takes parent node's effective setting).
- Current versions: mediapm document config v20, conductor document config v16, mediapm state v5, user config v1, user-cache indexes v2 (readable v1+v2), media-tagger network index v1, sync report v10. Export: mediapm owns mediapm schemas only; conductor exports conductor+CAS schemas (CAS semantic owner, conductor config-bearing exporter). CAS metadata JSON omits `$schema` (exception; decode tolerates legacy `$schema`).
- Mediapm v20 config: `runtime.mediapm` is the flat mediapm-owned block (`auth`, `materialization`, `metadata_cache_ttl_seconds`); `runtime.cas` and `runtime.conductor` are split; no `runtime.tools`. Auth is `runtime.mediapm.auth` (`refresh_expired_login`, `cache_ttl_seconds`). Paths use context-specific base dirs (`mediapm_dir`/`conductor_dir`); each side rejects the other side's base/prefix. Mediapm paths carry `mediapm_hierarchy_root_dir`, separate `mediapm_cache_dir`/`conductor_cache_dir` (same value allowed), and `mediapm_env_generated_file`; conductor derives standalone `<conductor_env_file>.generated` and has no `env_generated_file` field.
- Generated config docs are full explicit (every effective value, including defaults), deterministic sorted keys, shared generated banner, no per-field comments. Keep config edits full explicit with deterministic sorted keys.
- Counters count managed files, one row each; `SYNC_REPORT_VERSION` is 10 (persisted report). `SyncSummary.warnings` are mediapm-owned; `conductor_warnings` are conductor-owned (retained for library/JSON consumers, not rendered by mediapm summary rendering). State stays V5.
- Workflow failure after conductor-emitted failure output is `MediaPmError::WorkflowFailureReported` (`MPM-E013`) carrying secondary mediapm diagnostics; conductor owns workflow failure/warning rendering.
- `ToolRegistryEntry`: `tool_id, version, canonical_version, content_map_hash, deployed_at, resolved_tag, resolved_version, resolved_vcs_hash`; `resolved_*` `Option<String>` (`None` null, missing -> `None`, empty rejected), in-place change. Active = same id, highest `deployed_at` (Unix ns, `0` undeployed); multiple entries expected. `canonical_version` exact equality, composite tool + SameStep (`tool-provisioning.instructions.md`).
- No `MigrateState`: functions `state/versions/vN.rs`, dispatch `state/versions/mod.rs`, API `state/ser.rs`. Writes via `write_bytes_atomically`; content changes fine, metadata-only churn with same hash expected.

## Versioned struct protocol

One unversioned source of truth per surface; each version in its own `versions/` file with `pub(crate)` envelopes; `versions/mod.rs` sole bridge and one version-tag location. Sequential `From`/`migrate_*` hops, no optics; migration keeps content, not provenance; unknown/unreadable version errors, old read paths stay.

## Strict `versions/` boundary

- `versions/vX.rs` (`vX.rs`): no external unversioned imports; only immediately previous module, only for migration. Isomorphism in `versions/mod.rs`. Outside access via `versions/mod.rs`; no public `versions::vX` re-export.
- Every Rust file under `versions/` keeps `DO NOT REMOVE` docstring. Guards: `has_known_versioned_type_leak`, `no_file_outside_versions_references_a_version_module_path`, `every_versions_dir_keeps_policy_guard_docstring`.

## Config document pattern

- Parse `*Latest` at boundary, resolve defaults; user config plain serde-default values, not `Option<T>` (exceptions `user_cache_dir_override`/`user_config_dir_override` host facts, `resolved_*` provenance). Version types/`From` in version file, not `config/mod.rs`; boundaries (`from_boundary`, `into_boundary`, merge) in `versions/mod.rs`, no re-export.

## Nickel conventions

- `# |||` docs, `#` headers/notes, 2-space indent, no tabs, export record `{ ... }`; persisted docs have numeric top-level `version`.
- `vN.ncl` exports `validate_document_vN`, `envelope_contract_vN`, migration; `mod.ncl` registry only (`current_version`, `supported_versions`, `migrate_to`, `SupportedVersion`, unversioned aliases). Config NCL is self-contained per version: `config/mod.ncl` + `config/vN.ncl` (no `versions/`/fragment dirs); each `vN.ncl` owns its full contract and `mod.ncl` is the sole multi-version importer.
- Migration into a version lives there (`v2.ncl` -> `migrate_v1_to_v2`, `v1.ncl` -> `migrate_v2_to_v1`); fresh records via `std.record.remove "version"` + `& { version = N }`.
- Contracts: `std.contract.from_predicate`, `std.contract.any_of`, `{ _ : Type }`, `{ .. }` only with `# |||` why-comment, `{ field | Contract | optional }`, `| default = value`, `Dyn` only where no closed set exists.
- Schema export is flat one level under the owner root: every readable version as `config/vN.ncl` or `<type>/vN.schema.json`; compound type folders hyphenated (`cas-metadata/`, `cache-workspace-materialization/`); never `versions/`/`contracts/` nesting.

## Nickel strictness S1-S13

S1 closed records (no `..` without why-comment); S2 tag fields mirror Rust enums; S3 integer guards; S4 top-level `version`; S5 per-version exports/docs/record; S6 `mod.ncl` registry aliases; S7 `#[serde(deny_unknown_fields)]` on boundaries; S8 no `Value`/`Dyn`/bare dict for closed shapes, typed untagged enums with per-variant deny; S9 fail fast on unknown names; S10 contracts evaluated (`export_config_contracts` writes, runtime never reads); S11 migration satisfies target (round-trip); S12 parity tests assert strictness; S13 new schemas follow cycle + coverage matrix.

## Nickel pitfalls

Numbers are floats: guard integers. `std.string.is_string` absent in Nickel 0.18 (use `std.is_string`). Contracts: `std.contract.from_predicate`; `from_validator` expects `'Ok`/`'Error`. No shorthand self-reference; use `let` export. Contracts not JSON-serializable.

## Migration and identifier policy

- D8: each version file owns the migration into itself (e.g. `v6.ncl` owns `migrate_v7_to_v6`); migrations transform shape, not semantic validation; target types enforce semantics. Changed tool option name => new version + migration, never alias.
- Step option overrides reuse flat source key names (no dot parsing). No namespace prefix; cross-tool key collisions unsupported.
- Wire spellings stay pinned/case-sensitive (`musicbrainz`, `acoustid`) across renames; clap/serde/config tests cover mapping.

## Hash, checksum, and normalization

- Multihash via `Hash` helpers + `multihash`; no hand-rolled varint. Tie integrity field to bytes covered, verify where envelope validated; older unverified field read as-is.
- No NFD in versioned structs/envelopes; NFD only for mediapm internal filepath handling.

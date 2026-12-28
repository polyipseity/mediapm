---
description: "Use for persisted state, migrations, Nickel schemas and versioning."
name: "State, versioning, and Nickel"
applyTo: "src/**/*.rs, **/*.ncl"
---

# State, versioning, and Nickel

## Integer versioning

- Schema/wire/domain-separator/key-scheme/migration versions are integers (`v1 -> v2 -> v3`); never `v2.1`, never renumber. SemVer packages/upstream tags out of scope. Scheme change = new integer; delete unreleased compatibility branches.
- Keep scheme/schema versions separate when independent; runtime scheme constant belongs to deriving module, not `versions/` wire module. Historical decode/test formats are real versions (export schema); never rename current data.

## Conductor state v7 and instance keys

- Conductor state is V7: `instance_key_secret_verifier` holds a keyed verifier or explicit `null`; older states migrate to V7 on load. Verifier is not the secret. Details: `src/mediapm-conductor/AGENTS.md`.

## State format reality

- `state.json`: machine-managed pretty JSON, always written (audit, no byte-change detection), not Nickel. `mediapm.ncl` user intent; `conductor.generated.ncl` machine runtime; legacy `state.ncl` auto-migrated on load then deleted; never write new `.ncl` state.
- Missing/unknown/unparseable version aborts load; never rebuild empty. Only a missing file rebuilds. `state.conductor.json` has an independent integer ladder.
- Mediapm/conductor JSON data files write a relative `$schema` (CAS metadata excepted); reads ignore unknown `$schema`. User config/cache `$schema` refs, schema dirs, lifecycle/cleanup: `config-schema-catalog.instructions.md` (canonical).

## Credentials outside state

Versioned `auth.json` (path/overrides in `temp-and-paths.instructions.md`), v6 closed records plus typed-key `cache` (`expires_at_unix`); `musicbrainz` has credentials plus optional `session: { token }` (token mandatory). v1-v5 migrate on read; unknown key/shape/field/service, malformed JSON, or bad version = decode error. Missing file = all logged out; missing record = one service. Outside runtime root, gitignored, `*.json.tmp` rename, `0600` Unix, redacted `Debug`.

## mediapm state shape and current versions

- `MEDIAPM_STATE_VERSION = 5` independent of `MEDIAPM_DOCUMENT_VERSION = 20`; V1-V4 migrated read-only, V5 written. V5: `version`, `managed_files`, `managed_tools`; no per-media progress map; `recheck_seconds` `"always"`/`"never"`/positive seconds.
- Current versions (factual): mediapm document config v20, conductor document config v16, mediapm state v5, user config v1, user-cache indexes v2 (readable v1+v2), media-tagger network index v1, sync report v10. Export: mediapm owns mediapm schemas only; conductor exports conductor+CAS schemas (CAS semantic owner, conductor config-bearing exporter). CAS metadata JSON omits `$schema` (exception; decode tolerates legacy `$schema`).
- Generated config docs: full explicit, deterministic sorted keys, shared generated banner, no per-field comments.
- `SYNC_REPORT_VERSION` is 10. `SyncSummary.warnings` mediapm-owned; `conductor_warnings` conductor-owned (retained for library/JSON consumers, not rendered by mediapm summary rendering). State stays V5. Workflow failure after conductor-emitted failure output is `MediaPmError::WorkflowFailureReported` (`MPM-E013`) carrying secondary mediapm diagnostics; conductor owns workflow failure/warning rendering.

## Versioned struct protocol and boundaries

- One unversioned source of truth per surface; each version in own `versions/` file with `pub(crate)` envelopes; `versions/mod.rs` is sole bridge/version-tag location. Sequential `From`/`migrate_*` hops, no optics; migration keeps content, not provenance; unknown/unreadable version errors; old read paths stay.
- `versions/vX.rs`: no external unversioned imports; only immediately previous module, only for migration. Isomorphism in `versions/mod.rs`. Outside access via `versions/mod.rs`; no public `versions::vX` re-export. Every `versions/` Rust file keeps `DO NOT REMOVE`. Guards: `has_known_versioned_type_leak`, `no_file_outside_versions_references_a_version_module_path`, `every_versions_dir_keeps_policy_guard_docstring`.
- Config docs: parse `*Latest` at boundary, resolve defaults; user config uses plain serde-default values, not `Option<T>` (exceptions `user_cache_dir_override`/`user_config_dir_override`, `resolved_*`). Version types/`From` in version file, not `config/mod.rs`; boundaries (`from_boundary`, `into_boundary`, merge) in `versions/mod.rs`, no re-export.

## Nickel conventions, strictness, migration

- `# |||` docs, `#` headers/notes, 2-space indent, no tabs, export record `{ ... }`; persisted docs have numeric top-level `version`.
- `vN.ncl` exports `validate_document_vN`, `envelope_contract_vN`, migration; `mod.ncl` is registry only (`current_version`, `supported_versions`, `migrate_to`, `SupportedVersion`, unversioned aliases). Config NCL self-contained per version: `config/mod.ncl` + `config/vN.ncl` (no `versions/`/fragment dirs); each `vN.ncl` owns full contract, `mod.ncl` sole multi-version importer.
- Migration into a version lives there (`v2.ncl` owns `migrate_v1_to_v2`/`migrate_v2_to_v1` as applicable); fresh records via `std.record.remove "version"` + `& { version = N }`.
- Contracts: `std.contract.from_predicate`, `std.contract.any_of`, `{ _ : Type }`, `{ .. }` only with `# |||` why-comment, `{ field | Contract | optional }`, `| default = value`, `Dyn` only where no closed set exists. Schema export flat one level under owner root: every readable version as `config/vN.ncl` or `<type>/vN.schema.json`; compound type folders hyphenated; never `versions/`/`contracts/` nesting.
- Strictness: closed records (`..` only with why-comment); tag fields mirror Rust enums; integer guards; top-level `version`; per-version exports/docs/record; `mod.ncl` aliases; `#[serde(deny_unknown_fields)]` on boundaries; no `Value`/`Dyn`/bare dict for closed shapes (typed untagged enums with per-variant deny); fail fast on unknown names; contracts evaluated (`export_config_contracts` writes, runtime never reads); migration satisfies target (round-trip); parity tests assert strictness; new schemas follow cycle + coverage matrix.
- D8: each version file owns migration into itself; migrations transform shape, not semantic validation; target types enforce semantics. Changed tool option name => new version + migration, never alias. Step option overrides reuse flat source key names (no dot parsing); no namespace prefix; cross-tool key collisions unsupported. Wire spellings pinned/case-sensitive (`musicbrainz`, `acoustid`).
- Hash/normalization: multihash via `Hash` helpers + `multihash` (no hand-rolled varint). Tie integrity field to bytes covered, verify where envelope validated; older unverified field read as-is. No NFD in versioned structs/envelopes; NFD only for mediapm internal filepath handling.

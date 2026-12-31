---
description: "Use when changing versioned schemas, migrations, strict validation boundaries, or persisted domain-separated state contracts."
name: "State and Versioning"
applyTo: "src/**/config/**,src/**/state/**,src/**/schema*.rs,src/**/versions/**,src/**/migration*.rs,src/mediapm-cas/**,src/mediapm-conductor/src/{maintenance,step_outputs}.rs"
---

# State and Versioning

The goal is stable, deterministic, strict evolution of versioned state/config/data contracts.

## Scope

- Applies to versioned schemas/contracts (config, persisted JSON/Nickel, registries, caches, CAS records/indexes, any persisted wire format).
- Applies to schema export, migration, validation, and persistence code paths.
- Config/schema catalog ownership and layout live in `.agents/instructions/config-schema-catalog.instructions.md` (canonical).

## Conventions

- Integer `version` only (`1,2,...`); no decimal markers or `v1.0.schema.json`. Versions are contract epochs; new shipped contracts start at `1`.
- Legacy pre-integer data decodes, migrates forward, persists as current integer version. History is one file per major (`v1.ncl`, ...); explicit integer migration edges. each version file owns the migration into itself (e.g. `v6.ncl` owns `migrate_v7_to_v6`).
- Deterministic selection: exact validates; older migrates stepwise; unsupported/future fails fast (never clamp).

## Strictness

- Contract-first validation: accept only active-schema shapes; unknown fields fail fast at every scope unless an open map is declared.
- Validation/migration logic is schema-contract-driven where practical (no parallel hand-maintained field lists). Every migration is declared in schema metadata graph and tested; metadata is explicit.
- Legacy persisted validation routes through schema-version migration/validation, not ad hoc normalization. Prefer typed enums/structs/unions over permissive strings.
- Legacy migration preserves semantic meaning; no safe mapping => fail fast with actionable error. Typed contract at edge.
- Defaulted fields: `Raw`/`Resolved`. Preserve omission/explicit in migrations+saves; generated docs explicitize defaults (exceptions documented). No empty/null sentinels.
- Config orchestration is per family (no mixed global path): separate contract/validation/migration/typed loading. Loader order: parse -> schema-version validate/migrate -> deserialize typed config. Unsupported/future versions fail fast with actionable diagnostics (schema + path + supported range).

## Mediaconfig schema versioning (`mediapm.ncl`)

- `config/versions/vN.ncl` is the exact vN contract. `mod.ncl` owns `current_version`/`supported_versions` and migration/validation dispatch.
- Runtime loads via schema-versioned flow only. Every supported version has vN + migration metadata + tests.
- Bump: add `v(N+1).ncl`, add `vN_to_vN_plus_1`, update mod metadata/aliases/tests, update defaults/runtime. No legacy unversioned contract file.
- Narrow exception: `v13.ncl` `v14->v13` migration injects `verify_on_read` knob fields for whole-policy `true`/`false` and partial-object cases to preserve historical v13 behavior. Keep it documented and test-guarded until an owner-approved contract revision removes it.

## State schema versioning (`state.ncl` / state JSON)

- Mediastate same model: `state/versions/vN.ncl` + `mod.ncl`, runtime `src/mediapm/src/state/{mod,versions}.rs`. No legacy unversioned file.
- Loader: parse -> schema validate/migrate -> typed `MediaPmState`. Unsupported/future/unknown/malformed fail fast with actionable diagnostics.
- Current: mediapm doc v21/state v5 (`schemas/mediapm`), conductor config v17/state JSON v7 (`schemas/conductor`). User-config v1; user-cache index v2 (readable v1+v2). Media-tagger network index v1. Sync report v10.

## Domain-separated state and naming

- Every persisted JSON record with domain-specific semantics carries a domain-separator `$schema` (not a generic root `version` unless a versioned JSON Schema doc). Keep schema constants/refs beside the owning domain module.
- Use a root `version` field only for versioned JSON Schema documents (meta-schema draft URL in `$schema`).
- CAS: storage metadata/boundary state uses `$schema` domain separators; CAS semantic ownership stays in mediapm-cas; content-addressed value blobs are raw bytes (no `$schema`). See mediapm-cas AGENTS.
- Reference-value JSON records (manifests/indexes/mappings kept for lookup/provenance) carry a versioned `$schema` and live under a `manifest` path segment where applicable.

## Safety

- Prefer transactional writes for state/index/registry files.
- Small config/schema/index/state/metadata skip unchanged writes (keep inode/mtime); exempt CAS blobs, large/streaming payloads, append-only logs, unique temps, intentional overwrites.
- Do not silently drop unknown/corrupt records unless policy explicitly allows quarantine + audit trail.
- Corrupt state load paths must preserve prior bytes (or a backup) and require explicit recovery.
- Out-of-support legacy upgrade recovery may discard prior user state only with an explicit operator action that names the discard (e.g. `--nuke`) and warns first; never silently.
- `.mediapm/` artifacts are mediapm-owned (namespaced): ignore unknown files/folders unless a command explicitly claims them.

## Exit/error catalog

- Codes: `MPM-E001..E004` config, `MPM-E005..E010` sync/tooling, `MPM-E011` no-op sync, `MPM-E012` partial sync, `MPM-E013` workflow failure reported (human diagnostics already emitted; details retained for JSON/library). Conductor `CND-E001..CND-E017`.
- `SyncSummary.warnings` = mediapm-owned diagnostics; `SyncSummary.conductor_warnings` = conductor-owned diagnostics (retained, rendered by conductor). v10.
- `MediaPmError` Display is single-line stable (`code: ...; ...`); unknown internal causes are not dumped.

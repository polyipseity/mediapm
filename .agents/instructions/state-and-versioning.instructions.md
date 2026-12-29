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
- Defaulted document-config fields use `mediapm_utils::value` carriers: `Raw<T>` (`Missing | Stated(T)`) at wire/parse and `Resolved<T>` (`Default(T) | Explicit(T)`) at runtime. Migrations preserve omission vs explicit (omitted stays omitted; explicit stays explicit, even when equal to the default). Generated/materialized documents explicitize defaults except documented exceptions. No empty-string or null sentinel for missing; explicit null is valid only for nullable schema fields (`Raw<Option<T>>` / `Resolved<Option<T>>`) and differs from absence. Reject explicit empty path strings at the typed boundary.
- Config orchestration is per family (no mixed global path): separate contract/validation/migration/typed loading. Loader order: parse -> schema-version validate/migrate -> deserialize typed config. Unsupported/future versions fail fast with actionable diagnostics (schema + path + supported range).

## Mediaconfig schema versioning (`mediapm.ncl`)

- `config/versions/vN.ncl` holds the exact vN contract. `config/versions/mod.ncl` is the only authority for `current_version` + `supported_versions` and owns migration/validation dispatch.
- Runtime loads through schema-versioned flow (no ad hoc fallback). Every supported version has a vN file, migration metadata, and migration tests.
- Bump flow: add `v(N+1).ncl` full contract, add `vN_to_vN_plus_1`, update mod metadata/aliases, add/update tests, update `config/defaults.rs`/runtime expectations. No legacy unversioned contract file.

## State schema versioning (`state.ncl` / state JSON)

- Mediastate follows same model: `state/versions/vN.ncl`, `state/versions/mod.ncl`, runtime `src/mediapm/src/state/{mod,versions}.rs`. No legacy unversioned state contract file.
- Loader: parse -> schema validate/migrate -> typed `MediaPmState`. Unsupported/future/unknown fields/malformed fail fast with actionable diagnostics.
- Current: mediapm document config v21 (`src/mediapm/src/config/versions/mod.ncl` current, `schemas/mediapm/mediapm-config/v21.schema.json`), mediapm state v5 (`src/mediapm/src/state/versions/mod.ncl`, JSON ref `schemas/mediapm/mediapm-state/v5.schema.json`), conductor config v17 (`src/mediapm-conductor/src/config/versions/mod.ncl`, `schemas/conductor/conductor-config/v17.schema.json`), conductor state JSON v7 (`schemas/conductor/conductor-state/v7.schema.json`). User-config v1; user-cache index v2 (readable v1+v2). Media-tagger network cache index v1 (`cache-media-tagger-network-index/v1.schema.json`). Sync report v10.

## Domain-separated state and naming

- Every persisted JSON record with domain-specific semantics carries a domain-separator `$schema` (not a generic root `version` unless a versioned JSON Schema doc). Keep schema constants/refs beside the owning domain module.
- Use a root `version` field only for versioned JSON Schema documents (meta-schema draft URL in `$schema`).
- CAS: storage metadata/boundary state uses `$schema` domain separators; CAS semantic ownership stays in mediapm-cas; content-addressed value blobs are raw bytes (no `$schema`). See mediapm-cas AGENTS.
- Reference-value JSON records (manifests/indexes/mappings kept for lookup/provenance) carry a versioned `$schema` and live under a `manifest` path segment where applicable.

## Safety

- Prefer transactional writes for state/index/registry files.
- Small files (configs, schemas, indexes, state/metadata records) skip write when bytes are unchanged (preserve inode/mtime); exempt CAS content-addressed blobs, large/streaming payloads, append-only logs, unique temp files, and documented intentional overwrites.
- Do not silently drop unknown/corrupt records unless policy explicitly allows quarantine + audit trail.
- Corrupt state load paths must preserve prior bytes (or a backup) and require explicit recovery.
- Out-of-support legacy upgrade recovery may discard prior user state only with an explicit operator action that names the discard (e.g. `--nuke`) and warns first; never silently.
- `.mediapm/` artifacts are mediapm-owned (namespaced): ignore unknown files/folders unless a command explicitly claims them.

## Exit/error catalog

- Codes: `MPM-E001..E004` config, `MPM-E005..E010` sync/tooling, `MPM-E011` no-op sync, `MPM-E012` partial sync, `MPM-E013` workflow failure reported (human diagnostics already emitted; details retained for JSON/library). Conductor `CND-E001..CND-E017`.
- `SyncSummary.warnings` = mediapm-owned diagnostics; `SyncSummary.conductor_warnings` = conductor-owned diagnostics (retained, rendered by conductor). v10.
- `MediaPmError` Display is single-line stable (`code: ...; ...`); unknown internal causes are not dumped.

---
description: "Use when changing versioned schemas, migrations, strict validation boundaries, or persisted domain-separated state contracts."
name: "State and Versioning"
applyTo: "src/**/config/**,src/**/state/**,src/**/schema*.rs,src/**/versions/**,src/**/migration*.rs,src/mediapm-cas/**,src/mediapm-conductor/src/{maintenance,step_outputs}.rs"
---

# State and versioning

Catalog/layout: `.agents/instructions/config-schema-catalog.instructions.md`.

## Conventions

- Integer `version` only (`1,2,...`); no decimal markers. New shipped contracts start at `1`.
- Legacy pre-integer data decodes, migrates forward, persists as current integer version. History is one file per major (`v1.ncl`, ...); explicit integer migration edges. each version file owns the migration into itself (e.g. `v6.ncl` owns `migrate_v7_to_v6`).
- Deterministic: exact validates; older migrates stepwise; unsupported/future fails fast.

## Strictness and migrations

- Active-schema shapes only; unknown fields fail fast unless an open map is declared.
- Schema-contract-driven validation/migration where practical. Every migration declared in schema metadata graph and tested.
- Legacy persisted validation routes through schema-version migration/validation. Prefer typed enums/structs/unions.
- Legacy migration preserves semantic meaning; no safe mapping => fail fast with actionable error.
- Defaulted fields: `Raw`/`Resolved`. Preserve omission/explicit in migrations+saves; no empty/null sentinels.
- Per family: parse -> schema-version validate/migrate -> deserialize typed config.

## Contracts

- Mediapm config: `config/versions/vN.ncl` exact contract; `mod.ncl` owns `current_version`/`supported_versions` and dispatch. Bump: add `v(N+1).ncl`, `vN_to_vN_plus_1`, update metadata/aliases/tests/defaults/runtime.
- Narrow exception: `v13.ncl` `v14->v13` migration injects `verify_on_read` knob fields for whole-policy `true`/`false` and partial-object cases to preserve historical v13 behavior; keep documented and test-guarded.
- State same model. Current: mediapm doc v21/state v5, conductor config v17/state JSON v7. User-config v1; user-cache index v2 (readable v1+v2). Media-tagger network index v1. Sync report v10.

## Domain-separated state and safety

- Persisted JSON with domain-specific semantics carries a domain-separator `$schema` (not a generic root `version` unless a versioned JSON Schema doc). Keep schema constants/refs beside owning domain module. Root `version` only for versioned JSON Schema documents.
- CAS storage metadata/boundary state uses `$schema`; content-addressed value blobs are raw bytes. Reference-value JSON records carry versioned `$schema` and live under a `manifest` path segment.
- Prefer transactional writes for state/index/registry files. Small config/schema/index/state/metadata skip unchanged writes (keep inode/mtime); exempt CAS blobs, large/streaming payloads, append-only logs, unique temps, intentional overwrites.
- No silent drop of unknown/corrupt records unless policy explicitly allows quarantine + audit trail. Corrupt state load paths preserve prior bytes (or backup) and require explicit recovery. Out-of-support legacy upgrade recovery may discard prior user state only with an explicit operator action that names the discard (e.g. `--nuke`) and warns first; never silently.
- `.mediapm/` artifacts are mediapm-owned (namespaced): ignore unknown files/folders unless a command explicitly claims them.

## Exit/error catalog

- Codes: `MPM-E001..E004` config, `MPM-E005..E010` sync/tooling, `MPM-E011` no-op sync, `MPM-E012` partial sync, `MPM-E013` workflow failure reported. Conductor `CND-E001..CND-E017`.
- `SyncSummary.warnings` mediapm-owned; `conductor_warnings` conductor-owned. `MediaPmError` Display is single-line stable (`code: ...; ...`).

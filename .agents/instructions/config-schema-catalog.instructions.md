---
description: "Use when adding, renaming, exporting, or documenting config schemas, $schema refs, or user/workspace config scopes."
name: "Config Schema Catalog"
applyTo: "src/**/config/**,src/**/schema_export.rs,src/**/user_cache_schema.rs,src/**/global.rs,src/**/materializer/**,src/**/conductor_bridge/**,src/mediapm-conductor/src/{cache.rs,cache_user_level.rs,config/**,maintenance.rs,step_outputs.rs},src/mediapm/examples/**,src/mediapm/tests/fixtures/**,.agents/coverage-matrix.md"
---

# Config schema catalog

Owner-scoped config/schema contracts. Names/descriptions must state owner + scope.

## Scopes

- **Mediapm document config**: `mediapm.ncl` (`mediapm`/`mediapm-config`), `src/mediapm/src/config/versions/`; default `.mediapm/schemas/mediapm/`.
- **Conductor document config**: generated/user `mediapm.conductor*.ncl` (`conductor`/`conductor-config`), `src/mediapm-conductor/src/config/versions/`; default `.mediapm/schemas/conductor/`.
- **User config**: `<user config dir>/config.json` (`user-config`, v1). **Workspace cache/state**: `.mediapm/` artifacts. **User cache**: machine-local cache root (default `<OS cache dir>/mediapm`).
- Document-config field presence: `Value::Raw/Resolved` (omission=default, explicit stays explicit).

## Schema IDs and export

- Mediapm workspace root: `mediapm-config/` (NCL) and JSON dirs `mediapm-state/`, `auth/`, `user-config/`, `cache-workspace-materialization/`, `cache-workspace-metadata/`, `cache-media-tagger-network-index/`, `user-cache-tools/`, `user-cache-tool-metadata/`.
- Conductor workspace root: `conductor-config/` (NCL) and JSON dirs `conductor-state/`, `cas-metadata/`, `cas-maintenance/`, `conductor-maintenance/`, `provisioned-tool-metadata/`, `step-output-manifest/`.
- User-dir schemas: `<user config dir>/schemas/user-config/vN.schema.json`; `<user cache dir>/schemas/user-cache-tools/vN.schema.json`; `<user cache dir>/schemas/user-cache-tool-metadata/v2.schema.json`.
- Export all readable versions per schema (`vN.schema.json`/`vN.ncl`); never prune history. Same bytes => do not rewrite. Legacy cleanup removes only known generated files under legacy `.mediapm/config/{mediapm,conductor}`; unknown files preserved.
- Relative `$schema` refs: `schemas/user-config/v1.schema.json`, `schemas/user-cache-tools/v2.schema.json`, `schemas/user-cache-tool-metadata/v2.schema.json`. Workspace/runtime files use relative refs. CAS metadata snapshots keep no `$schema`.

## User-scope lifecycle

- Ensure/save: validate/decode first (malformed/unsupported => fail fast, zero mutations); migrate data and persist only on byte change; write all readable schema versions to `schemas/<schema-id>/` (skip byte-identical); remove stale generated `v<digits>.schema.json` only inside that schema-id dir; keep unknown files.
- Migration-only legacy adjacent cleanup (exact `config/tools/tool_metadata.v<digits>.schema.json`) runs in user config dir, user cache dir, legacy `<user_cache_dir>/cache/` after legacy migration/schema writes; preserve unknown files; remove legacy `cache/` only when empty.
- Entry points that read/write user dirs run ensure before use; `global path` reports only. Never weaken validation before migration.

## Naming and verification

- Titles/descriptions state owner + purpose + scope. `$schema` const names include owner + domain + artifact; filenames/schema IDs explicit kebab-case.
- Keep code/tests/docs/fixtures coherent. `examples/outputs/demo-online` is read-only unless regenerated explicitly; if stale, record/residualize.

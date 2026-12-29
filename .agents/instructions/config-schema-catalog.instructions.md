---
description: "Use when adding, renaming, exporting, or documenting config schemas, $schema refs, or user/workspace config scopes."
name: "Config Schema Catalog"
applyTo: "src/**/config/**,src/**/schema_export.rs,src/**/user_cache_schema.rs,src/**/global.rs,src/**/materializer/**,src/**/conductor_bridge/**,src/mediapm-conductor/src/{cache.rs,cache_user_level.rs,config/**,maintenance.rs,step_outputs.rs},src/mediapm/examples/**,src/mediapm/tests/fixtures/**,.agents/coverage-matrix.md"
---

# Config schema catalog

Central policy for config/schema contracts. Keep names/descriptions precise and non-ambiguous.

## Scopes (distinct)

- **Mediapm document config**: project `mediapm.ncl` (`mediapm` / `mediapm-config`), versioned by `src/mediapm/src/config/versions/`. Workspace mediapm schema export defaults to `.mediapm/schemas/mediapm/`.
- **Conductor document config**: generated `mediapm.conductor.generated.ncl` + user `mediapm.conductor.ncl` (`conductor` / `conductor-config`), versioned by `src/mediapm-conductor/src/config/versions/`. Workspace conductor schema export defaults to `.mediapm/schemas/conductor/`; standalone conductor defaults to `<conductor_dir>/schemas`.
- **Document config field presence**: defaulted document-config fields use `mediapm_utils::value::Raw<T>` / `Resolved<T>`; omission means default, explicit stays explicit (even when equal to the default), and resolved runtime values carry origin. See `state-and-versioning.instructions.md`.
- **User config**: machine-local `<user config dir>/config.json` (`user-config`, v1), versioned by `src/mediapm/src/config/user_config/versions/`; defaults/override sources are separate from document config.
- **Workspace cache/state artifacts**: `.mediapm/` state/outputs/locks/indexes (`mediapm-state`, `conductor-state`, `cache-workspace-*`, `conductor-maintenance`, `step-output-manifest`, etc.).
- **User cache**: machine-local cache root (default `<OS cache dir>/mediapm`) index/metadata files (`user-cache-tools`, `user-cache-tool-metadata`, `cache-media-tagger-network-index`).

## Schema IDs and export layout

- Mediapm workspace export root `<mediapm_schemas_dir>/` (default `.mediapm/schemas/mediapm/`): `mediapm-config/` (NCL contracts) and mediapm-owned JSON schema dirs `mediapm-state/`, `auth/`, `user-config/`, `cache-workspace-materialization/`, `cache-workspace-metadata/`, `cache-media-tagger-network-index/`, `user-cache-tools/`, `user-cache-tool-metadata/`. Export all readable versions (`vN.schema.json`/`vN.ncl`) per schema; do not prune history. Same bytes => do not rewrite. One-time legacy cleanup removes only known generated files under legacy `.mediapm/config/{mediapm,conductor}`; unknown files preserved; only empty legacy dirs removed.
- Conductor workspace export root `<conductor_schemas_dir>/` (default `.mediapm/schemas/conductor/`; standalone `<conductor_dir>/schemas`): `conductor-config/` (NCL contracts) and conductor/CAS-owned JSON schema dirs `conductor-state/`, `cas-metadata/`, `cas-maintenance/`, `conductor-maintenance/`, `provisioned-tool-metadata/`, `step-output-manifest/`. Export all readable versions; do not prune history. Same bytes => do not rewrite.
- User-dir schemas (independent export): `<user config dir>/schemas/user-config/vN.schema.json`; `<user cache dir>/schemas/user-cache-tools/vN.schema.json`; `<user cache dir>/schemas/user-cache-tool-metadata/v2.schema.json`. Export all readable versions; keep stale-file cleanup inside `schemas/<schema-id>/` only.
- Relative `$schema` refs (from data file): user config `schemas/user-config/v1.schema.json`; tool index `schemas/user-cache-tools/v2.schema.json`; tool metadata `schemas/user-cache-tool-metadata/v2.schema.json`. Workspace/runtime files use relative refs to workspace schema files (e.g. `schemas/mediapm/mediapm-state/v5.schema.json`, `schemas/conductor/conductor-state/v7.schema.json`).
- CAS metadata snapshots keep no `$schema` (content-addressed bytes); this exception is explicit.

## User-scope lifecycle

- Ensure/save: validate/decode first (malformed/unsupported => fail fast, zero mutations); migrate data and persist only on byte change; write all readable schema versions to `schemas/<schema-id>/` (skip byte-identical); remove stale generated `v<digits>.schema.json` only inside that schema-id dir; keep unknown files.
- Migration-only legacy adjacent cleanup (non-recursive exact `config.v<digits>.schema.json` / `tools.v<digits>.schema.json` / `tool_metadata.v<digits>.schema.json`) runs in user config dir, user cache dir, legacy `<user_cache_dir>/cache/` after legacy data migration/schema writes; preserve unknown files; remove legacy `cache/` only when empty. No adjacent placement/pruning code.
- Entry points that read/write user dirs run ensure before use; `global path` reports only. Never weaken validation before migration.

## Naming and docs

- Schema titles/descriptions: state owner + purpose + scope; avoid collisions (`mediapm` vs `mediapm-conductor`, document config vs user config vs cache).
- `$schema` const names include owner + domain + artifact; filenames/schema IDs stay explicit kebab-case.
- Versioned contract docs are short, factual, field-level where useful; no internal phase numbers/implementation IDs. Stale cleanup removes only owned generated/stale schema files; preserve Nickel sources and unknown user files.

## Verification

- Keep code/tests/docs/fixtures coherent (schema IDs, `$schema` refs, file names). Checked-in generated outputs with schema refs must resolve. `examples/outputs/demo-online` is read-only unless regenerated explicitly; if stale, record/residualize, do not overwrite silently.
- Diagnostic ownership/lifecycle: `.agents/instructions/cli-output.instructions.md`.

---
description: "Use when adding, renaming, or auditing config/schema contracts, schema exports, $schema refs, or user/workspace config and cache files."
name: "Config and schema catalog"
applyTo: "src/**/*.rs,src/**/*.ncl,.agents/instructions/*.md,AGENTS.md,src/**/AGENTS.md"
---

# Config and schema catalog

Names, titles, descriptions, and docs must state owner and scope. A name that could mean two things is wrong.

## Scopes (never collapse)

- **mediapm document config**: workspace `mediapm.ncl` / `config/mod.ncl` + `config/v*.ncl` and runtime/merge contract. Owner/version ladder: mediapm config versions. Not user config.
- **conductor document config**: `mediapm.conductor.ncl` / conductor `config/mod.ncl` + `config/v*.ncl` and conductor-owned runtime/state contract. Owner/version ladder: mediapm-conductor config versions. Not mediapm document config.
- **user config**: user-scope `config.json` under user config dir. Owner: `src/mediapm/src/config/user_config/`. Not a mediapm/conductor document config; schema layer is mediapm-owned `user-config`.
- **workspace cache**: workspace `.mediapm/cache/...` owned by mediapm (materialization, metadata, media-tagger network index). Distinct from user cache.
- **user cache**: user-scope tool cache indexes (`tools.json`, `tool_metadata.json`, CAS store) under user cache dir. Envelope structure comes from conductor cache engine; schema ids/titles/descriptions, refs, and export ownership are mediapm-owned (`user-cache-tools`, `user-cache-tool-metadata`).

## Export ownership and layout

- `mediapm::export_config_contracts` exports mediapm-owned contract tree + JSON schemas. `mediapm-conductor::schema_export::export_config_contracts` exports conductor-owned/CAS-owned contract tree + JSON schemas. CAS stays semantic owner of CAS metadata/maintenance formats.
- Contract source keys stay `config/mod.ncl` and `config/vN.ncl`; exporters map destinations to `mediapm-config/` (mediapm root) and `conductor-config/` (conductor root).
- Workspace export roots (independent, always exported by owner): mediapm root = `mediapm-config/`, `user-config/`, `mediapm-state/`, `auth/`, `cache-workspace-metadata/`, `cache-workspace-materialization/`, `cache-media-tagger-network-index/`, `user-cache-tools/`, `user-cache-tool-metadata/`. Conductor root = `conductor-config/`, `conductor-state/`, `conductor-maintenance/`, `cas-maintenance/`, `cas-metadata/`, `provisioned-tool-metadata/`, `step-output-manifest/`. Never export `tools-index`/`tool-metadata-index` or user config schema as `config/v*.schema.json`.
- User-dir schema layout (separate from workspace export roots): `<user_config_dir>/schemas/user-config/vN.schema.json` (`config.json`); `<user_cache_dir>/schemas/user-cache-tools/vN.schema.json` and `<user_cache_dir>/schemas/user-cache-tool-metadata/vN.schema.json` (`tools.json`/`tool_metadata.json`). Every readable version is exported (current readable: user-config v1, user-cache indexes v1+v2). Workspace export-root schemas and user-dir `schemas/<schema-id>/` layouts are independent (both exist, both correct, neither substitutes).

## Naming, `$schema`, and lifecycle

- Titles/descriptions name the exact data file/scope and owner intent (e.g. "Mediapm-owned user-cache tools index (`tools.json`)...", not "cache index"). Schema ids/refs name owning scope (`user-config`, `user-cache-tools`, `user-cache-tool-metadata`). Keep historical versioned schema shapes truthful; new persisted/wire contract behavior needs a new version.
- Distinguish `step_outputs.enabled` (retention on/off, boolean) from `SaveMode` (`true|false|"full"` for output capture / `external_data.<key>.save`).
- Mediapm-owned persisted JSON files carry a resolving relative `$schema` when a schema exists. Exemptions: CAS metadata snapshots (`metadata-v3.json`) omit `$schema` by CAS semantic ownership; tool-produced outputs (`report.json`, yt-dlp `info.json`, etc.) are not mediapm-owned contracts unless explicitly wired.
- Exact relative refs: `<user config dir>/config.json` -> `schemas/user-config/v1.schema.json`; `<user cache dir>/tools.json` -> `schemas/user-cache-tools/v2.schema.json`; `<user cache dir>/tool_metadata.json` -> `schemas/user-cache-tool-metadata/v2.schema.json`.
- Lifecycle (strict): validate/decode existing user config before any mutation (unsupported/malformed fails fast with zero mutations). Then per domain migrate data and persist only when changed; write all readable schema versions under `schemas/<schema-id>/` (skip byte-identical files); remove stale generated `v<digits>.schema.json` files only inside that schema-id dir. `save_user_config_at` follows same data -> schemas -> stale-schema-dir cleanup order for fresh, migrated, and unchanged configs. Malformed cache indexes remain preserved while schemas are normalized.
- No adjacent schema placement/pruning. Migration-only ensure cleanup removes legacy adjacent `config.v<digits>.schema.json` in user config dir and `tools.v<digits>.schema.json` / `tool_metadata.v<digits>.schema.json` in user cache dir and legacy `<user_cache_dir>/cache/` (remove legacy `cache/` only when empty), preserving unknown files. Cleanup is non-recursive, exact-pattern, runs after legacy data migration/schema writes, runs even without data migration, and is idempotent. Never leave stale generated schema files after successful migration/save/ensure inside `schemas/<schema-id>/`; unknown files in those dirs are preserved.
- User config/cache files and schemas are created/migrated on use (ensure). `global path` is side-effect free. Demos use isolated roots.

## Verification

- Demo-online checked-in output (`src/mediapm/examples/outputs/demo-online`) is owner-accepted evidence: verify `$schema` refs/read-only expectations with isolated runs/tests; do not overwrite it. Diagnostic ownership: `.agents/instructions/cli-output.instructions.md`.

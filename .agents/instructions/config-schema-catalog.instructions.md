---
description: "Use when adding, renaming, or auditing config/schema contracts, schema exports, $schema refs, or user/workspace config and cache files."
name: "Config and schema catalog"
applyTo: "src/**/*.rs,src/**/*.ncl,.agents/instructions/*.md,AGENTS.md,src/**/AGENTS.md"
---

# Config and schema catalog

This repository has several config/schema layers. Names, titles, descriptions, and docs must state the owner and scope. A name that could mean two things is wrong.

## Scopes (never collapse)

- **mediapm document config**: workspace mediapm document (`mediapm.ncl` / `config/mod.ncl` + `config/v*.ncl`) and its runtime/runtime-merge contract. Owner/version ladder: `mediapm` config versions (mediapm-owned). Not user config.
- **conductor document config**: conductor document (`mediapm.conductor.ncl` / conductor `config/mod.ncl` + `config/v*.ncl`) and conductor-owned runtime/state contract. Owner/version ladder: `mediapm-conductor` config versions (conductor-owned). Not mediapm document config.
- **user config**: user-scope JSON config (`config.json`) under the user config dir. Owner: mediapm user-config module (`src/mediapm/src/config/user_config/`). It is not a mediapm document config and not a conductor document config; its schema layer is the mediapm-owned `user-config` JSON schema.
- **workspace cache**: workspace `.mediapm/cache/...` data owned by mediapm (materialization, metadata, media-tagger network index). Distinct from user cache.
- **user cache**: user-scope tool cache indexes (`tools.json`, `tool_metadata.json`, CAS store) under the user cache dir. On-disk envelope structure comes from conductor cache engine; schema ids/titles/descriptions, refs, and export ownership are mediapm-owned (`user-cache-tools`, `user-cache-tool-metadata`).

## Export ownership and layout

- `mediapm::export_config_contracts` exports the mediapm-owned contract tree and JSON schemas. `mediapm-conductor::schema_export::export_config_contracts` exports the conductor-owned/CAS-owned contract tree and JSON schemas. CAS stays the semantic owner of CAS metadata/maintenance formats.
- Contract source keys stay `config/mod.ncl` and `config/vN.ncl` internally; exporters map destination paths to `mediapm-config/` (mediapm root) and `conductor-config/` (conductor root).
- Workspace export roots (independent, always exported by their owner): mediapm root contains `mediapm-config/`, `user-config/`, `mediapm-state/`, `auth/`, `cache-workspace-metadata/`, `cache-workspace-materialization/`, `cache-media-tagger-network-index/`, `user-cache-tools/`, `user-cache-tool-metadata/`; conductor root contains `conductor-config/`, `conductor-state/`, `conductor-maintenance/`, `cas-maintenance/`, `cas-metadata/`, `provisioned-tool-metadata/`, `step-output-manifest/`. Do not export `tools-index` / `tool-metadata-index`. Do not export user config schema as `config/v*.schema.json`.
- User-dir schema layout (user-scope runtime files, separate from workspace export roots): `<user_config_dir>/schemas/user-config/vN.schema.json` for `config.json`; `<user_cache_dir>/schemas/user-cache-tools/vN.schema.json` and `<user_cache_dir>/schemas/user-cache-tool-metadata/vN.schema.json` for `tools.json` / `tool_metadata.json`. Every readable version is exported (current readable versions: user-config v1, user-cache indexes v1+v2).
- Workspace export root schema IDs and user-dir `schemas/<schema-id>/` layouts are independent: both exist, both are kept correct, and neither substitutes for the other.

## Naming and descriptions

- Titles/descriptions must name the exact data file/scope and owner intent (e.g. "Mediapm-owned user-cache tools index (`tools.json`)..." not "cache index"). Schema ids/refs must name the owning scope (`user-config`, `user-cache-tools`, `user-cache-tool-metadata`).
- Keep historical versioned schema shapes truthful. New behavior needs a new version when the persisted/wire contract changes.
- Distinguish `step_outputs.enabled` (step-output retention on/off, boolean) from `SaveMode` (`true|false|"full"` for output capture / `external_data.<key>.save`).

## `$schema`, lifecycle, and cleanup

- Mediapm-owned persisted JSON files should carry a resolving relative `$schema` when a schema exists.
- Exemptions (explicit): CAS metadata snapshots (`metadata-v3.json`) omit `$schema` by CAS semantic ownership contract; tool-produced outputs (`report.json`, yt-dlp `info.json`, etc.) are not mediapm-owned JSON contracts unless explicitly wired.
- User config/cache files and their schemas are created/migrated on use (ensure). `global path` is side-effect free. Demos use isolated roots.
- Exact relative `$schema` refs: `<user config dir>/config.json` -> `schemas/user-config/v1.schema.json`; `<user cache dir>/tools.json` -> `schemas/user-cache-tools/v2.schema.json`; `<user cache dir>/tool_metadata.json` -> `schemas/user-cache-tool-metadata/v2.schema.json`.
- Lifecycle order (strict): validate/decode existing user config before any mutation (unsupported/malformed config fails fast with zero mutations). Then per domain migrate data and persist only when changed; write all readable schema versions under `schemas/<schema-id>/` (skip byte-identical files); remove stale generated `v<digits>.schema.json` files only inside that schema-id dir. `save_user_config_at` follows the same data -> schemas -> stale-schema-dir cleanup order for fresh, migrated, and unchanged configs. Malformed cache indexes remain preserved while schemas are normalized.
- No adjacent schema placement/pruning. Migration-only ensure cleanup removes legacy adjacent `config.v<digits>.schema.json` in the user config dir and `tools.v<digits>.schema.json` / `tool_metadata.v<digits>.schema.json` in the user cache dir and legacy `<user_cache_dir>/cache/` (remove legacy `cache/` only when empty), preserving unknown files. Cleanup is non-recursive, exact-pattern, runs after legacy data migration/schema writes, runs even without data migration, and is idempotent.
- Never leave stale generated schema files after a successful migration/save/ensure inside `schemas/<schema-id>/`; unknown files in those dirs are preserved.

## Verification and ownership pointers

- Demo-online checked-in output (`src/mediapm/examples/outputs/demo-online`) is owner-accepted evidence: verify `$schema` refs/read-only expectations with isolated runs/tests; do not overwrite it.
- Diagnostic rendering ownership is documented in `.agents/instructions/cli-output.instructions.md`: conductor owns workflow diagnostics, mediapm owns tool-sync/materialization diagnostics; shared primitives live in `mediapm-utils::report`.

## Media-tagger identifier config semantics

- Seven identifier keys: `musicbrainz_recording_id`, `musicbrainz_release_id`, `musicbrainz_release_group_id`, `musicbrainz_track_id`, `isrc`, `discid`, `iswc`.
- Effective defaults when neither media `identifiers` nor the media-tagger step option sets a key: `musicbrainz_recording_id` is `required`; the other six are `infer`. Absent inputs inject no literals; sandbox parsing applies those defaults.
- Precedence is per key: a media-tagger step option wins over the media `identifiers` value for the same key (`none`, `infer`, `required`, or an explicit value). Each absent step key inherits the media `identifiers` value independently, even when the media value is default or non-default. Behavior unchanged.

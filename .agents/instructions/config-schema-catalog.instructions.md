---
description: "Use when adding, renaming, or auditing config/schema contracts, schema exports, $schema refs, or user/workspace config and cache files."
name: "Config and schema catalog"
applyTo: "src/**/*.rs,src/**/*.ncl,.agents/instructions/*.md,AGENTS.md,src/**/AGENTS.md"
---

# Config and schema catalog

This repository has several config/schema layers. Names, titles, descriptions, and docs must state the owner and scope. A name that could mean two things is wrong.

## Scopes (never collapse)

- **mediapm document config**: the workspace mediapm document (`mediapm.ncl` / `config/mod.ncl` + `config/v*.ncl`) and its runtime/runtime-merge contract. Owner: `mediapm` config versions.
- **conductor document config**: the conductor document (`mediapm.conductor.ncl` / conductor `config/mod.ncl` + `config/v*.ncl`) and conductor-owned runtime/state contract. Owner: `mediapm-conductor` config versions.
- **user config**: user-scope JSON config (`config.json`) under the user config dir. Owner: mediapm user-config module. It is not a mediapm document config and not a conductor document config.
- **workspace cache**: workspace `.mediapm/cache/...` data owned by mediapm (materialization, metadata, media-tagger network index). Distinct from user cache.
- **user cache**: user-scope tool cache (`tools.json`, `tool_metadata.json`, CAS store) under the user cache dir. Structure comes from conductor cache engine; schema names/titles/descriptions and export ownership are mediapm-owned.

## Export ownership and layout

- `mediapm::export_config_contracts` exports mediapm-owned contract tree and JSON schemas. `mediapm-conductor::schema_export::export_config_contracts` exports conductor-owned/CAS-owned contract tree and JSON schemas. CAS stays the semantic owner of CAS metadata/maintenance formats.
- Contract source keys stay `config/mod.ncl` and `config/vN.ncl` internally; exporters map destination paths to `mediapm-config/` (mediapm root) and `conductor-config/` (conductor root).
- Mediapm JSON schema root: `mediapm-config/` (Nickel contracts), `user-config/`, `mediapm-state/`, `auth/`, `cache-workspace-metadata/`, `cache-workspace-materialization/`, `cache-media-tagger-network-index/`, `user-cache-tools/`, `user-cache-tool-metadata/`.
- Conductor JSON schema root: `conductor-config/` (Nickel contracts), `conductor-state/`, `conductor-maintenance/`, `cas-maintenance/`, `cas-metadata/`, `provisioned-tool-metadata/`, `step-output-manifest/`.
- Do not export `tools-index` / `tool-metadata-index`. Use `user-cache-tools` / `user-cache-tool-metadata`.
- Do not export user config schema as `config/v*.schema.json`; use `user-config/`.

## Naming and descriptions

- Titles/descriptions must name the exact data file/scope and owner intent (e.g. "Mediapm-owned user-cache tools index (`tools.json`)..." not "cache index").
- Keep historical versioned schema shapes truthful. New behavior needs a new version when the persisted/wire contract changes.
- Distinguish `step_outputs.enabled` (step-output retention on/off, boolean) from `SaveMode` (`true|false|"full"` for output capture / `external_data.<key>.save`).

## `$schema` and lifecycle

- Mediapm-owned persisted JSON files should carry a resolving `$schema` when a schema exists (relative ref).
- Exemptions (explicit): CAS metadata snapshots (`metadata-v3.json`) omit `$schema` by CAS semantic ownership contract; tool-produced outputs (`report.json`, yt-dlp `info.json`, etc.) are not mediapm-owned JSON contracts unless explicitly wired.
- User config/cache files and their schemas are created/migrated on use (ensure). `global path` is side-effect free. Demos use isolated roots.
- User config: `<user config dir>/config.json` with relative `$schema` `schemas/user-config/v1.schema.json`; schemas exported under `schemas/user-config/vN.schema.json`. User cache indexes: `<user cache dir>/tools.json` / `tool_metadata.json` with relative `$schema` refs `schemas/user-cache-tools/v2.schema.json` / `schemas/user-cache-tool-metadata/v2.schema.json`; schemas exported under `schemas/<schema-id>/vN.schema.json`.
- Order: validate/decode existing user config before mutation (unsupported/malformed config fails fast with zero mutations); migrate data and persist only when changed; write all readable schema versions under `schemas/<schema-id>/` (skip byte-identical files); remove stale generated `vN.schema.json` files only inside that schema-id dir. No adjacent schema placement/pruning.
- Migration-only ensure cleanup removes legacy adjacent `config.v<digits>.schema.json` / `tools.v<digits>.schema.json` / `tool_metadata.v<digits>.schema.json` in user config/cache dirs and legacy `<user_cache_dir>/cache/` (remove legacy `cache/` only when empty), preserving unknown files. Never leave stale generated schema files after a successful migration.

## Media-tagger identifier config semantics

- Seven identifier keys: `musicbrainz_recording_id`, `musicbrainz_release_id`, `musicbrainz_release_group_id`, `musicbrainz_track_id`, `isrc`, `discid`, `iswc`.
- Effective defaults when neither media `identifiers` nor the media-tagger step option sets a key: `musicbrainz_recording_id` is `required`; the other six are `infer`. Absent inputs inject no literals; sandbox parsing applies those defaults.
- Precedence is per key: a media-tagger step option wins over the media `identifiers` value for the same key (`none`, `infer`, `required`, or an explicit value). Each absent step key inherits the media `identifiers` value independently, even when the media value is default or non-default. Behavior unchanged.

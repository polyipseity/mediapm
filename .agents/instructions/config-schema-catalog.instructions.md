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
- **workspace cache**: workspace `.mediapm/cache/...` data owned by mediapm (materialization, metadata, media-tagger HTTP index). Distinct from user cache.
- **user cache**: user-scope tool cache (`tools.json`, `tool_metadata.json`, CAS store) under the user cache dir. Structure comes from conductor cache engine; schema names/titles/descriptions and export ownership are mediapm-owned.

## Export ownership and layout

- `mediapm::export_config_contracts` exports mediapm-owned contract tree and JSON schemas. `mediapm-conductor::schema_export::export_config_contracts` exports conductor-owned/CAS-owned contract tree and JSON schemas. CAS stays the semantic owner of CAS metadata/maintenance formats.
- Mediapm JSON schema root: `config/` (Nickel contracts), `user-config/`, `state/`, `auth/`, `cache-workspace-metadata/`, `cache-workspace-materialization/`, `cache-media-tagger-http-index/`, `user-cache-tools/`, `user-cache-tool-metadata/`.
- Conductor JSON schema root: `config/` (Nickel contracts), `state/`, `conductor-maintenance/`, `cas-maintenance/`, `cas-metadata/`, `provisioned-tool-metadata/`, `step-output-manifest/`.
- Do not export `tools-index` / `tool-metadata-index`. Use `user-cache-tools` / `user-cache-tool-metadata`.
- Do not export user config schema as `config/v*.schema.json`; use `user-config/`.

## Naming and descriptions

- Titles/descriptions must name the exact data file/scope and owner intent (e.g. "Mediapm-owned user-cache tools index (`tools.json`)..." not "cache index").
- Keep historical versioned schema shapes truthful. New behavior needs a new version when the persisted/wire contract changes.
- Distinguish `step_outputs.enabled` (step-output retention on/off, boolean) from `SaveMode` (`true|false|"full"` for output capture / `external_data.<key>.save`).

## `$schema` and lifecycle

- Mediapm-owned persisted JSON files should carry a resolving `$schema` when a schema exists (relative ref).
- Exemptions (explicit): CAS metadata snapshots (`metadata-v3.json`) omit `$schema` by CAS semantic ownership contract; tool-produced outputs (`report.json`, yt-dlp `info.json`, etc.) are not mediapm-owned JSON contracts unless explicitly wired.
- User config/cache files and their adjacent schemas are created/migrated on use. `global path` is side-effect free. Demos use isolated roots.
- Auto-migrate when possible. Order: migrate data, write new schema file/version, remove old schema file/version. Never leave stale schema files after a successful migration.

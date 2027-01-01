---
description: "Use when changing temp-dir allocation, env-driven paths, runtime config/cache layout, or path selection rules."
name: "Temp and Paths"
applyTo: "src/**/paths.rs,src/**/temp.rs,src/mediapm-cas/src/storage/file_system.rs,src/mediapm-conductor/src/{maintenance,step_outputs}.rs,src/mediapm/src/{global,service,materializer/**,provisioning/**,tools/**}.rs,scripts/clean-mediapm-temp.*"
---

# Temp and path rules

## Ownership

`mediapm_utils::temp` is the only temp owner. `ManagedTempDir` wraps `tempfile::TempDir` (retry remove); role constructors `output_dir()`/`cache_dir()`. `runtime_dir_for_workspace()` returns deterministic workspace runtime root path (caller removes). Cleanup: `remove_managed_temp_root()` / `remove_dir_all_with_retry()`.

## Runtime dirs and user scope

- Create runtime/config dirs at point of use, not eagerly. Default cache root `<OS cache dir>/mediapm` (legacy `<OS cache dir>/mediapm/cache/` migration-only). Default config root `<OS config dir>/mediapm`.
- `global path` reports only `user_cache_dir` and `user_config_dir`. `global clear --yes` removes mediapm-owned cache data, recreates empty cache layout + cache schema files, preserves `<user config dir>/config.json`.
- User-scope schemas: `schemas/<schema-id>/vN.schema.json` (config dir: `user-config`; cache dir: `user-cache-tools`/`user-cache-tool-metadata`). Data refs relative.

## Allocation rules

- Temp dirs: `output_dir()` / `cache_dir()` (role-prefixed, RAII). Persistent non-temp: `PathBuf` + `create_dir_all` at point of use. No `into_path`/`keep` leaks; no raw temp remove. `is_managed_path()` guards managed-root checks.
- Role prefixes: `mediapm-conductor-runtime-`, `mediapm-conductor-output-<id>-`, `mediapm-conductor-payload-<id>-`, `mediapm-conductor-generated-<step-id>-`, `mediapm-materialization-*`, `mediapm-tool-fs-`, `mediapm-tool-download-`, `mediapm-tool-archive-`, `mediapm-tool-image-`, `mediapm-cas-*`, `mediapm-import-*`, `mediapm-export-*`.
- `mediapm-output-<id>` durable until consumer finishes. Conductor runtime roots lazy and removed on every `run_workflow` exit; SIGKILL/crash leaves janitor cleanup.

## CAS temp root removal and janitor

- `mediapm-output-*` roots may be removed once last `FileSystemCas` drops (`Drop` cancels WAL consumer, closes mutation gate). Lease create/write-rename through `CasIoGate::run`, never across `.await`.
- Twins `scripts/clean-mediapm-temp.{sh,ps1}`: `[--dry-run] [--root <dir>]`. Root defaults to `$TMPDIR` or `[System.IO.Path]::GetTempPath()`; overridable only by `--root`. Sweep depth-1 `mediapm-*` only. Unknown arg/bad root => stderr exit 1.

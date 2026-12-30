---
description: "Use when changing temp-dir allocation, env-driven paths, runtime config/cache layout, or path selection rules."
name: "Temp and Paths"
applyTo: "src/**/paths.rs,src/**/temp.rs,src/mediapm-cas/src/storage/file_system.rs,src/mediapm-conductor/src/{maintenance,step_outputs}.rs,src/mediapm/src/{global,service,materializer/**,provisioning/**,tools/**}.rs,scripts/clean-mediapm-temp.*"
---

# Temp and path rules

Use these rules for temp-dir allocation and path selection.

## Ownership boundary

`mediapm_utils::temp` is the only temp owner. `ManagedTempDir` wraps a `tempfile::TempDir` and removes it with retries; role constructors are `output_dir()` and `cache_dir()`. `runtime_dir_for_workspace()` returns the deterministic workspace runtime root path (caller removes it). `remove_managed_temp_root()` / `remove_dir_all_with_retry()` are the cleanup helpers; cleanup failures are reported (survivor log/stderr) and best-effort where callers choose.

## Runtime config dir rule

- Create runtime/config dirs at point of use (root, config export, conductor, per-domain, tool-cache entries), not eagerly.
- User config/cache dirs auto-created at point of use (`global init/path` resolution, cache/auth, service startup). Default cache root `<OS cache dir>/mediapm` (legacy `<OS cache dir>/mediapm/cache/` migration-only). Default config root `<OS config dir>/mediapm`.
- `global path` reports only `user_cache_dir` and `user_config_dir` (sorted). No schema/config file path fields.
- User-scope schemas: `schemas/<schema-id>/vN.schema.json` (`user-config` in config dir; `user-cache-tools`/`user-cache-tool-metadata` in cache dir). Data refs are relative (`schemas/user-config/v1.schema.json`, `schemas/user-cache-tools/v2.schema.json`, `schemas/user-cache-tool-metadata/v2.schema.json`).
- `global clear --yes` removes mediapm-owned cache data, recreates empty cache layout + cache schema files, preserves `<user config dir>/config.json`.
- Sync creates config dirs only for selected/enabled tools and phases that can produce them.
- Provisioned-tool layout: one deterministic leaf path, required dirs `[tool_dir]` (`config/<tool-id>/`), no extra roots. `FfmpegLayout` -> `config/tools/ffmpeg/bin/`; `MediainfoLayout` -> `config/tools/mediainfo/bin/` on Unix else flat package dir; `MediaTaggerLayout` -> `config/tools/media-tagger/`.
- Exported JSON Schemas are written by `mediapm::export_config_contracts` (mediapm-owned + conductor-owned). `cargo --locked test*` exports by default unless `MEDIAPM_SKIP_CONFIG_EXPORT=1`; non-`test*` nextest flows run `cargo --locked export-config` first. Deterministic, banner preserved, write only on byte change. User-dir schema export/cleanup is separate (config-schema-catalog).

## Helper and allocation rules

- Temp dirs: `output_dir()` / `cache_dir()` (OS-backed, role-prefixed, RAII). Config/cache/dir paths: no temp helper. Helpers only inside `mediapm_utils::temp`/`mediapm_utils::fs`.
- Workspace runtime root: `runtime_dir_for_workspace(workspace_root)` returns a deterministic `PathBuf`; removal uses `remove_managed_temp_root()` / `remove_dir_all_with_retry()`. Persistent non-temp: `PathBuf` and `create_dir_all` at point of use.
- Role prefixes: `mediapm-conductor-runtime-`, `mediapm-conductor-output-<id>-`, `mediapm-conductor-payload-<id>-`, `mediapm-conductor-generated-<step-id>-`, `mediapm-materialization-*`, `mediapm-tool-fs-`, `mediapm-tool-download-`, `mediapm-tool-archive-`, `mediapm-tool-image-`, `mediapm-cas-*`, `mediapm-import-*`, `mediapm-export-*`.
- `mediapm-output-<id>` is a boundary: durable until consumer finishes.
- No `into_path`/`keep` leaks; no raw temp remove. `is_managed_path()` guards managed-root checks; no second temp implementation.

Roots are RAII `ManagedTempDir` bound to scope. Conductor runtime roots are lazy and removed on every `run_workflow` exit; SIGKILL/crash leaves janitor cleanup.

## CAS temp root removal

`mediapm-output-*` roots may be removed once last `FileSystemCas` drops (`Drop` cancels WAL consumer, closes mutation gate). `DirGate` same for conductor runtime root. Lease create/write-rename through `CasIoGate::run`, never across `.await`.

## Janitor

Twins `scripts/clean-mediapm-temp.{sh,ps1}`: `[--dry-run] [--root <dir>]`. Root defaults to `$TMPDIR` or `[System.IO.Path]::GetTempPath()`; overridable only by `--root`. Sweep depth-1 `mediapm-*` only; never legacy `<os-cache>/mediapm/cache/` (migration-only). Dry-run lists `would remove:`; real run probes first, clears readonly best-effort, removes, reports survivors. Unknown arg/bad root => stderr exit 1.

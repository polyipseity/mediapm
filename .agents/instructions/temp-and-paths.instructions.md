---
description: "Use for temp dirs, isolation, paths and janitor behavior."
name: "Temp, paths, and isolation"
applyTo: "src/**/*.rs, scripts/**"
---

# Temp, paths, and isolation

Spec for mediapm temp roots, isolation, and `MediaPmPaths`. Helpers/prefix: `src/mediapm-utils/src/temp.rs`; example env: `src/mediapm/src/example_isolation.rs`.

## Temp contract

All mediapm temp roots use `mediapm-{role}-{unique}`. `MEDIAPM_TEMP_PREFIX = "mediapm-"` only in `src/mediapm-utils/src/temp.rs`.

| Role | Helper | Use |
| --- | --- | --- |
| output | `output_dir()` | Example/test roots |
| cache | `cache_dir()` | Hermetic user cache |
| runtime | `runtime_dir_for_workspace(root)` | Conductor tmp root, stable 16-hex workspace hash |

Roots are RAII `ManagedTempDir`, scope-bound; a helper creating a store under a lazy root returns the owner. Runtime roots are lazy and removed on every `run_workflow` exit (success/failure/early error); SIGKILL/crash leaves them to janitor.

- Role helpers only: no bare `tempfile::tempdir()`/`TempDir::new()` (including tests); prefix-capable constructors are role helpers and `tempfile::Builder::new().prefix(...)` in `temp.rs`. No `OnceLock<ManagedTempDir>` for workspace dirs.

## Janitor contract

Twins `scripts/clean-mediapm-temp.{sh,ps1}`: `[--dry-run] [--root <dir>]`. Root defaults to `$TMPDIR` (sh; `/tmp` unset) or `[System.IO.Path]::GetTempPath()` (ps1), overridable only by `--root` (never env). Sweep depth-1 `mediapm-*` only; never legacy `<os-cache>/mediapm/cache/` user cache layout.

- `--dry-run`: `would remove:` lines + count, exit 0. Real run probes first; surviving probe -> stderr + exit 1, no removals. Else clears readonly (30 tries, 100 ms in `.ps1`; `.sh` no retry), prints `removed:` lines + count; survivor -> `failed to remove: <path>`, continue, exit 1 with count.
- No matches: `no mediapm temp directories found`, exit 0. Unknown arg/bad root: stderr, exit 1. Self-match: seed in nested `scope` under `mediapm-` sandbox, pass via `--root` (or child `TMPDIR`). Self-tests in `tests/scripts/`.

## Gates and authoring

Test-runner `test` order: docs-budget gate (not test), nextest, Picard, tempdir, janitor. `docs_budget.rs` counts `.agents/instructions/**/*.md`, root `AGENTS.md`, `src/**/AGENTS.md`; >95k info, >99k warn/exit 0, >100k err/exit 1. Non-zero nextest skips post-suite gates. Readonly trees need `remove_dir_all_with_retry` (plain `remove_dir_all` fails on readonly; also `ManagedTempDir` drop).

## Global user dirs

- Defaults: user config dir = OS config dir `mediapm` profile (`--user-config-dir` / `MEDIAPM_USER_CONFIG_DIR`). User cache dir = OS cache dir `mediapm` profile (`--user-cache-dir` / `MEDIAPM_USER_CACHE_DIR`). `mediapm global path` is side-effect free.
- User-dir schema layout, exact `$schema` refs, data/schema lifecycle, no-adjacent-placement/pruning, migration-only legacy-adjacent cleanup, "remove stale generated schema files only inside `schemas/<schema-id>/`": canonical in `config-schema-catalog.instructions.md`. Removed aliases: `ensure_global_directory_layout`, `CacheTtlsFromUserTimings`. Error/warning pointers: `MediaPmError::WorkflowFailureReported` (`MPM-E013`); `SYNC_REPORT_VERSION` 10 with mediapm-owned `warnings` and conductor-owned `conductor_warnings` (`cli-output.instructions.md`).

## Paths layout

`MediaPmPaths` (`src/mediapm/src/paths.rs`) has exactly 15 fields: `root_dir`; `runtime_root` `{root_dir}/.mediapm/`; docs `mediapm_ncl`, `conductor_user_ncl`, `conductor_generated_ncl` (`{root_dir}/...`), `mediapm_state_json`, `conductor_state_config`, `env_file`, `env_generated_file`, `auth_file` (`{runtime_root}/...`, `auth.json`); dirs `conductor_tmp_dir` `$TMPDIR/mediapm-runtime-{16hex}/`, `conductor_schema_dir` `{runtime_root}/config/conductor/`, `schema_export_dir` `Some({root_dir}/.mediapm/config/mediapm/)`, `tools_dir` `{runtime_root}/tools/`; `hierarchy_root_dir` `{root_dir}`.

Cache dirs are method outputs (`workspace_*_cache_dir()`), derived from `runtime_root` (no overrides). Step outputs are conductor-owned under `paths.step_outputs` (run announces `→ step outputs: <dir>`); `runtime.step_outputs` (`enabled`, `retention_seconds`; null = never expire) controls writing/pruning.

Explicit relative paths resolve against outermost Nickel config file dir; omitted defaults computed from resolved layout. `MediaPmPathOverrides::mediapm_schema_dir` (`Option<Option<PathBuf>>`): unset exports to `{runtime_root}/config/mediapm/`, `Some(None)` disables, `Some(Some(path))` overrides. `auth_file` names file (`auth.file`/`--auth-file`/`MEDIAPM_AUTH_FILE`) against that parent; repo-root uses `<repo>/.mediapm/auth.json`.

- `conductor_tmp_dir` is under OS temp (not `runtime_root`); per-step sandboxes `{conductor_tmp_dir}/sandbox/` removed after each `run_workflow`. `tools_dir` always under `runtime_root`.
- Export dirs hold Nickel sources (byte for byte) and JSON schemas (`vN.schema.json`, flat hyphenated type dirs, all readable versions; historical on-disk formats schema-only); `schema_export_dir: None` skips mediapm. `.env.example` is machine-managed beside `env_file`, regenerated on construction/refresh.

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

Roots are RAII `ManagedTempDir`, bound for their scope; a helper creating a store under a lazy root returns the owner. Runtime roots are lazy and removed on every `run_workflow` exit (success, failure, early error); SIGKILL/crash leaves them to the janitor.

- Role helpers only: no bare `tempfile::tempdir()`/`TempDir::new()`, including tests; prefix-capable constructors are role helpers and `tempfile::Builder::new().prefix(...)` in `temp.rs`. No `OnceLock<ManagedTempDir>` for workspace dirs.

## CAS temp root removal

A `mediapm-output-*` root holding a CAS store may be removed once the last `FileSystemCas` drops: its `Drop` cancels the WAL consumer and closes the mutation gate (`mediapm_cas::io_gate`), so `create_dir_all` cannot resurrect the tree; the conductor uses `DirGate` likewise at its runtime root. Lease directory-entry ops (create, write-plus-rename) through `CasIoGate::run`, never across `.await` (`close` can deadlock on `current_thread`); open-handle I/O needs none. Tests: `FileCasFixture` drops the store before its `ManagedTempDir`, never rely on tuple order.

## Janitor contract

Twins `scripts/clean-mediapm-temp.{sh,ps1}`: `[--dry-run] [--root <dir>]`. Root defaults to `$TMPDIR` (sh; `/tmp` unset) or `[System.IO.Path]::GetTempPath()` (ps1), overridable only by `--root`, never env. Sweep depth-1 `mediapm-*` only; never the legacy `<os-cache>/mediapm/cache/` user cache layout (migration-only cleanup).

- `--dry-run`: `would remove:` lines + count, exit 0. Real run probes first; surviving probe -> stderr + exit 1, no removals. Else clears readonly (30 tries, 100 ms in `.ps1`; `.sh` no retry), prints `removed:` lines + count; survivor -> `failed to remove: <path>`, continue, exit 1 with count.
- No matches: `no mediapm temp directories found`, exit 0. Unknown arg/bad root: stderr, exit 1.
- Self-match: seed in nested `scope` under a `mediapm-` sandbox, pass via `--root` (or child `TMPDIR`). Self-tests in `tests/scripts/`, gate `cargo --locked test-pkg mediapm-tests`.

## Gates and authoring

Test-runner `test` order: docs-budget gate (not test), nextest, Picard, tempdir, janitor. `docs_budget.rs` counts `.agents/instructions/**/*.md`, root `AGENTS.md`, `src/**/AGENTS.md`; >95k info, >99k warn/exit 0, >100k err/exit 1. Non-zero nextest skips post-suite gates.

- Readonly trees need `remove_dir_all_with_retry` (plain `remove_dir_all` fails on readonly; also `ManagedTempDir` drop).

## Env overrides and isolation

`MEDIAPM_EXAMPLE_OUTPUT_ROOT`/`MEDIAPM_EXAMPLE_CACHE_ROOT` are example-layer only; real OS user cache is not managed temp and is never cleaned.

- `IsolatedExampleRoots::with_cache()`/`output_only()` hold process env lock for guard lifetime (`parking_lot::ReentrantMutex`, nested on one thread ok). Guards drop in reverse order, never across threads. Direct env mutation needs `lock_process_env()`; so do tests assuming default env.
- Integration: `output_dir() + cache_dir() + user_cache_dir_override` (+ `user_config_dir_override` when isolating user config); no real OS/canonical output roots. Spawned binary: `--user-cache-dir <cache_dir> --user-config-dir <config_dir>`, strip ambient `MEDIAPM_*`. Env isolation cannot reach OS cache (`dirs::cache_dir()` reads `FOLDERID_LocalAppData` on Windows).
- Share-violation fallbacks keep `isolated_output_dir()` alive; embedded tests always isolate. Explicit examples resolve roots through `ExampleRoots`.

## Global user dirs

- Defaults: user config dir is the OS config dir `mediapm` profile (`<OS config dir>/mediapm/config.json` by default; override via `--user-config-dir` / `MEDIAPM_USER_CONFIG_DIR`); user cache dir is the OS cache dir `mediapm` profile (`--user-cache-dir` / `MEDIAPM_USER_CACHE_DIR` override). `mediapm global path` resolves paths only (side-effect free).
- Ensure lifecycle (on use): `global init`, auth commands, cache-TTL resolution/sync startup, status/prune/clear/service/sync/examples ensure the user cache/config layout. `global tool-cache clear` preserves config and recreates cache schema dirs/files.
- User config: `<user config dir>/config.json` with relative `$schema` `schemas/user-config/v1.schema.json`; schemas under `schemas/user-config/vN.schema.json` (readable v1).
- User cache: `<user cache dir>/tools.json` and `<user cache dir>/tool_metadata.json` with relative `$schema` refs `schemas/user-cache-tools/v2.schema.json` and `schemas/user-cache-tool-metadata/v2.schema.json`; schemas under `schemas/user-cache-tools/vN.schema.json` and `schemas/user-cache-tool-metadata/vN.schema.json` (readable v1+v2).
- Data/schema lifecycle: validate/decode existing user config before mutation (unsupported/malformed fails fast with zero mutations); migrate data and persist only when changed; write all readable schema versions (skip byte-identical files); remove stale generated `v<digits>.schema.json` files only inside each schema-id dir. No adjacent schema placement/pruning.
- Migration-only ensure cleanup (non-recursive, exact `v<digits>` match, idempotent) removes legacy adjacent `config.v<digits>.schema.json` / `tools.v<digits>.schema.json` / `tool_metadata.v<digits>.schema.json` in user config/cache dirs and legacy `<user_cache_dir>/cache/` (remove legacy `cache/` only when empty), preserving unknown files. Removed aliases: `ensure_global_directory_layout` wrapper and `CacheTtlsFromUserTimings`.
- Diagnostics/error catalog pointer: workflow failure after conductor-emitted output is `MediaPmError::WorkflowFailureReported` (`MPM-E013`); sync report is version 10 (`SYNC_REPORT_VERSION`) with mediapm-owned `warnings` and conductor-owned `conductor_warnings`.

## Paths layout

`MediaPmPaths` (`src/mediapm/src/paths.rs`) has exactly 15 fields: `root_dir`; `runtime_root` `{root_dir}/.mediapm/`; docs `mediapm_ncl`, `conductor_user_ncl`, `conductor_generated_ncl` (`{root_dir}/...`), `mediapm_state_json`, `conductor_state_config`, `env_file`, `env_generated_file`, `auth_file` (`{runtime_root}/...`, auth file is `auth.json`); dirs `conductor_tmp_dir` `$TMPDIR/mediapm-runtime-{16hex}/`, `conductor_schema_dir` `{runtime_root}/config/conductor/`, `schema_export_dir` `Some({runtime_root}/config/mediapm/)`, `tools_dir` `{runtime_root}/tools/`; `hierarchy_root_dir` `{root_dir}`.

Cache dirs are method outputs, not fields (`workspace_*_cache_dir()`), derived from `runtime_root` with no overrides. Step outputs are conductor-owned under `paths.step_outputs`; each run announces `→ step outputs: <dir>` before start. `runtime.step_outputs` (`enabled`, `retention_seconds`; null = never expire) controls writing/pruning.

Every explicit relative path resolves against the outermost Nickel config file's directory; omitted defaults are computed from the resolved layout. `MediaPmPathOverrides::mediapm_schema_dir` (`Option<Option<PathBuf>>`): unset exports to `{runtime_root}/config/mediapm/`, `Some(None)` disables, `Some(Some(path))` overrides. `auth_file` names the file (`auth.file`/`--auth-file`/`MEDIAPM_AUTH_FILE`) against that parent; repo-root uses `<repo>/.mediapm/auth.json`.

- `conductor_tmp_dir` is under OS temp, not `runtime_root`; per-step sandboxes `{conductor_tmp_dir}/sandbox/` are removed after each `run_workflow`. `tools_dir` is always under `runtime_root`.
- Export dirs hold Nickel sources (byte for byte) and JSON schemas (`vN.schema.json`, flat hyphenated type dirs, all readable versions; historical on-disk formats schema-only, no reader/renumber); `schema_export_dir: None` skips mediapm.
- `.env.example` is machine-managed beside `env_file`, regenerated on construction/refresh; not a `MediaPmPaths` field.

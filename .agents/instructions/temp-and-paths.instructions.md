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

Twins `scripts/clean-mediapm-temp.{sh,ps1}`: `[--dry-run] [--root <dir>]`. Root defaults to `$TMPDIR` (sh; `/tmp` unset) or `[System.IO.Path]::GetTempPath()` (ps1), overridable only by `--root`, never env (`paths: src/mediapm/src/paths.rs`). They sweep depth-1 `mediapm-*` only, never `<os-cache>/mediapm/cache/`.

- `--dry-run` prints `would remove:` lines + count, exit 0. A real run probes first: a surviving probe prints `cannot remove directories under <root>: the probe <path> survived` on stderr, exit 1, no `removed:` lines. Otherwise it clears readonly (retrying 30 times at 100 ms in `.ps1`, per `remove_dir_all_with_retry`; `.sh` has no retry), prints `removed:` lines + count, and a survivor prints `failed to remove: <path>`, continues, exits 1 with `<N> director(ies) could not be removed`.
- No matches: `no mediapm temp directories found`, exit 0. Unknown arg: stderr, exit 1. Bad root: exit 1 naming it; POSIX spelling `C:/...`.
- Self-match: tests seed dirs in a nested `scope` under a `mediapm-` sandbox and pass it via `--root` (or child `TMPDIR`). Self-tests in `tests/scripts/`, gate `cargo --locked test-pkg mediapm-tests`.

## Gates and authoring

Test-runner `test` gates: nextest, then unprefixed-tempdir (`scripts/test-runner/src/gates/tempdir.rs`), then janitor dry-run (`scripts/test-runner/src/gates/janitor.rs`); non-zero nextest returns first.

- Readonly trees need `mediapm_utils::temp::remove_dir_all_with_retry` (plain `remove_dir_all` fails; also `ManagedTempDir` drop).

## Env overrides and isolation

`MEDIAPM_EXAMPLE_OUTPUT_ROOT`/`MEDIAPM_EXAMPLE_CACHE_ROOT` are example-layer only; real OS user cache is not managed temp and is never cleaned.

- `mediapm::example_isolation::IsolatedExampleRoots`: `with_cache()`/`output_only()` hold the process env lock for guard lifetime. The lock is a `parking_lot::ReentrantMutex`, so nested acquisition on one thread is safe; guards drop in reverse order, never across a thread boundary. Direct env mutation needs `example_isolation::lock_process_env()`; so do tests assuming default env (reading a seam or assuming one absent).
- Integration: `output_dir() + cache_dir() + cache_root_override`; no real OS cache or canonical example output roots; bind locals, pass override for sync/provisioning/version resolution. Spawned binary: `--tool-cache-dir <cache_dir>` (CLI `cache_root_override`), strip ambient `MEDIAPM_*`. Env isolation cannot reach OS cache: `dirs::cache_dir()` reads `FOLDERID_LocalAppData` on Windows, not home/XDG vars.
- Share-violation fallbacks keep `isolated_output_dir()` alive; embedded tests always isolate. Explicit examples resolve roots through `ExampleRoots` (`examples-and-demos.instructions.md`).

## Paths layout

`MediaPmPaths` (`src/mediapm/src/paths.rs`) has exactly 15 fields: `root_dir` (workspace root); `runtime_root` `{root_dir}/.mediapm/`; documents `mediapm_ncl` `{root_dir}/mediapm.ncl`, `conductor_user_ncl` `{root_dir}/mediapm.conductor.ncl`, `conductor_generated_ncl` `{root_dir}/mediapm.conductor.generated.ncl`, `mediapm_state_json` `{runtime_root}/state.json`, `conductor_state_config` `{runtime_root}/state.conductor.json`, `env_file` `{runtime_root}/.env`, `env_generated_file` `{runtime_root}/.env.generated`, `auth_file` `{runtime_root}/auth.json`; directories `conductor_tmp_dir` `$TMPDIR/mediapm-runtime-{16hex}/`, `conductor_schema_dir` `{runtime_root}/config/conductor/`, `schema_export_dir` `Some({runtime_root}/config/mediapm/)`, `tools_dir` `{runtime_root}/tools/`; and `hierarchy_root_dir` `{root_dir}`.

Cache dirs are method outputs, not fields (`workspace_*_cache_dir()`), derived from `runtime_root` with no overrides. Step outputs are conductor-owned under `paths.step_outputs`, one folder per run announced as `→ step outputs: <dir>` before it starts: `runtime.step_outputs` (`save`, `retention_seconds`; null = never expire) decides writing and pruning.

Every explicit relative path resolves against the outermost Nickel config file's directory; omitted defaults are computed from the resolved layout. `MediaPmPathOverrides::mediapm_schema_dir` (`Option<Option<PathBuf>>`) picks the schema export dir: unset exports to `{runtime_root}/config/mediapm/`, `Some(None)` disables, `Some(Some(path))` overrides; `auth_file` names the file (`auth.file`/`--auth-file`/`MEDIAPM_AUTH_FILE`) against that parent, repo-root using `<repo>/.mediapm/auth.json`.

- `conductor_tmp_dir` is under OS temp, not `runtime_root`; per-step sandboxes `{conductor_tmp_dir}/sandbox/` are removed after each `run_workflow`. `tools_dir` is always under `runtime_root`.
- Export dirs hold Nickel sources evaluated byte for byte, not JSON schema; `schema_export_dir: None` skips only the mediapm half.
- `.env.example` is machine-managed beside `env_file`, regenerated on construction/refresh; not a `MediaPmPaths` field.

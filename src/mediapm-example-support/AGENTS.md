# Mediapm Example Support Crate

Crate: `mediapm-example-support`

## Contract

- `ExampleArgs` derives clap `Args`, so an example flattens it beside its own flags. It exposes `--workspace-root`, `--cache-root`, `--keep`, and `--auth-file`.
- `ExampleRoots::resolve(&args, example_manifest_dir)` takes the calling example's `env!("CARGO_MANIFEST_DIR")`. Explicit flags win over `MEDIAPM_EXAMPLE_OUTPUT_ROOT`, `MEDIAPM_EXAMPLE_CACHE_ROOT`, and `MEDIAPM_AUTH_FILE`; unset roots become prefixed temp dirs from `mediapm_utils::temp`.
- The auth file defaults to `<repo>/.mediapm/auth.json` only when the resolved workspace root is inside the repo discovered from the example manifest dir. Otherwise the caller must pass `--auth-file` or set `MEDIAPM_AUTH_FILE`.
- `Drop` removes only roots this struct created, unless `--keep`; with `--keep` it prints both retained paths and leaves them for the caller.
- `auth::AuthArgs` parses the binary's `mediapm auth <service> <action>` surface with `mediapm_cli`'s own command enums. `into_parts()` yields `(offline, AuthCommand)`; dispatch belongs to `mediapm::auth::cli`, not this crate.

## Boundaries

- Dependencies: `clap`, `mediapm-cli` (default features off), and `mediapm-utils` (default features off).
- Never depends on `mediapm`, `mediapm-cas`, `mediapm-conductor`, or `mediapm-test-support`.
- Temp roots follow `.agents/instructions/temp-and-paths.instructions.md`: role helpers create `mediapm-output-*` and `mediapm-cache-*`, and removal goes through `ManagedTempDir`/`remove_dir_all_with_retry`.

## Tests

`tests/contract.rs` proves flag parsing, resolution order, repo-local auth default, missing-auth errors, teardown, retention output, and the six auth service/action parses.

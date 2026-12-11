# Mediapm Example Support Crate

Crate: `mediapm-example-support`

## Contract

- `ExampleArgs` derives clap `Args`, so an example flattens it beside its own flags. It exposes `--workspace-root`, `--cache-root`, `--keep`, and `--auth-file`.
- `ExampleRoots::resolve(&args, manifest_dir)` takes the caller's `env!("CARGO_MANIFEST_DIR")`. Explicit flags win over `MEDIAPM_EXAMPLE_OUTPUT_ROOT`, `MEDIAPM_EXAMPLE_CACHE_ROOT`, and `MEDIAPM_AUTH_FILE`; unset roots become prefixed temp dirs from `mediapm_utils::temp`.
- The auth file defaults to `<repo>/.mediapm/auth.json` only when the resolved workspace root is inside the repo discovered from the example manifest dir. Otherwise the caller must pass `--auth-file` or set `MEDIAPM_AUTH_FILE`.
- `Drop` removes only roots this struct created; caller-supplied roots survive untouched. `--keep` prints only the roots it created and leaves them for the caller.
- `ExampleRoots::resolve_without_auth(args, manifest_dir)` resolves roots the same way, ignores `--auth-file`, `MEDIAPM_AUTH_FILE`, and repo discovery, and sets `auth_file` to `<workspace_root>/.mediapm/auth.json`.
- `auth::AuthArgs` parses `mediapm auth <action> <service>` with `mediapm_cli`'s enums. `into_parts()` yields `(offline, AuthCommand)`; dispatch belongs to `mediapm::auth::cli`.
- `ensure_self_binaries(root, opts)` sets `MEDIAPM_SELF_BINARY_DIR`: host is real `mediapm`, others `mediapm-shim v1` text files (header plus `os=`/`arch=` lines; outside the matrix, every platform is a shim) that refuse execution (build `mediapm` first); `--no-cross-build`/`MEDIAPM_SKIP_CROSS_BUILD` opt out.

## Boundaries

- Deps: `clap`, `mediapm-cli`, `mediapm-utils` (default features off on both).
- Never depends on `mediapm`, `mediapm-cas`, `mediapm-conductor`, or `mediapm-test-support`.
- Temp roots follow `temp-and-paths.instructions.md`: role helpers create `mediapm-output-*` and `mediapm-cache-*`; removal uses `ManagedTempDir`/`remove_dir_all_with_retry`.

## Tests

`tests/contract.rs` proves flag parsing, resolution order, auth defaults, missing-auth errors, teardown, retention output, `no_auth_example_roots_resolve_without_a_credentials_path`, and the six auth service/action parses.

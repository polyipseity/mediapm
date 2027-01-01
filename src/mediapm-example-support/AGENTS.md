# mediapm-example-support

## Contract

- `ExampleArgs` (clap) exposes `--workspace-root`, `--cache-root`, `--keep`, `--auth-file`; examples flatten it beside their own flags.
- `ExampleRoots::resolve(&args, manifest_dir)` uses caller `CARGO_MANIFEST_DIR`. Explicit flags win over `MEDIAPM_EXAMPLE_OUTPUT_ROOT`, `MEDIAPM_EXAMPLE_CACHE_ROOT`, `MEDIAPM_AUTH_FILE`; unset roots become prefixed temp dirs from `mediapm_utils::temp`.
- Auth file defaults to `<repo>/.mediapm/auth.json` only when workspace is inside the repo discovered from the manifest dir; otherwise require `--auth-file` or `MEDIAPM_AUTH_FILE`.
- `Drop` removes only roots this struct created. `--keep` prints only created roots and leaves them.
- `resolve_without_auth(...)` ignores auth inputs and sets `auth_file` to `<workspace_root>/.mediapm/auth.json`.
- `auth::AuthArgs` parses `mediapm auth <action> <service>`; `into_parts()` yields `(offline, AuthCommand)`.
- `ensure_self_binaries(root, opts)` sets `MEDIAPM_SELF_BINARY_DIR`; host is real `mediapm`, others `mediapm-shim v1` text files that refuse execution.

## Boundaries

- Deps: `clap`, `mediapm-cli`, `mediapm-utils` (default features off). Never `mediapm`, `mediapm-cas`, `mediapm-conductor`, or `mediapm-test-support`.
- Temp roots follow `temp-and-paths.instructions.md`; removal uses `ManagedTempDir`/`remove_dir_all_with_retry`.

# Conductor builtins

Five builtins share `BTreeMap<String, String>` args + optional payload bytes, fail-fast validation before side effects, CLI/API parity. Each sub-crate has `AGENTS.md`.

## Contract

- CLI `--arg KEY VALUE`; API `BTreeMap<String, String>` + optional `&[u8]`.
- Reject undeclared keys, missing required keys, invalid combinations before side effects.
- Pure builtins deterministic; impure builtins clean up on failure.
- Compile-time discovery via `registered_builtin_ids()`; conductor owns lifecycle/binding/capture, builtins own implementation/validation/error semantics.

| Builtin | Kind | Behavior |
| --- | --- | --- |
| `echo` | pure | `message`, `output` pass-through |
| `fs` | impure | `operation` read/write/remove/copy/move/list, sandbox checks |
| `archive` | pure | pack/unpack/repack/transform; ordered `find_N/replace_N`, `filter`, `mode` |
| `import` | pure | `kind` + `path`/`url`/`hash`/`expected_hash`; deterministic given declared inputs |
| `export` | impure | `cas_hash`, `dest`; CAS to file/dir/glob/URL |

## Invariants

- Reject traversal/escapes, symlink loops, Windows reserved names on all platforms. Import URL timeout 300s at HTTP client.
- Same args -> identical CLI/API; pure output byte-identical. New builtin: crate/lib/main, undeclared-arg validation, `registered_builtin_ids()`, parity tests, docs.

# mediapm

`mediapm` manages media libraries declaratively: resolve tools, download sources, and materialize a content-addressed hierarchy on disk.

## Workspace

| Crate | Role |
| --- | --- |
| `src/mediapm-cas/` (`mediapm-cas`) | Content-addressed storage — identity types, hash codec, async API |
| `src/mediapm-conductor/` (`mediapm-conductor`) | Declarative workflow orchestration — state model, config merge, persistence |
| `src/mediapm-conductor-builtins/{echo,fs,import,export,archive}/` | Builtin tools (echo, filesystem staging, source ingest, materialization, ZIP transform) |
| `src/mediapm/` (`mediapm`) | Media API + CLI — composes CAS and Conductor |
| `scripts/cargo-bin/` | Repository tooling helper binary |

## Usage

Run with `cargo run -p mediapm --`:

```sh
cargo run -p mediapm -- sync
cargo run -p mediapm -- sync --check-tag-updates

cargo run -p mediapm -- tools sync
cargo run -p mediapm -- tools sync --no-check-tag-updates
cargo run -p mediapm -- tools list

cargo run -p mediapm -- global path
cargo run -p mediapm -- global tool-cache status
cargo run -p mediapm -- global tool-cache prune

cargo run -p mediapm -- media add https://example.com/video.mkv
cargo run -p mediapm -- media add-local ./path/to/local/file.mkv

cargo run -p mediapm -- cas ...
cargo run -p mediapm -- conductor ...
```

Tag-update policy: `mediapm sync` does **not** check remote updates for tag-only selectors by default; `mediapm tools sync` **does**.

## Configuration

`mediapm` is configured via `mediapm.ncl` (Nickel):

- `mediapm.ncl` — desired state: media sources, hierarchy, tool requirements.
- `.mediapm/state.ncl` — machine-managed realized state.
- `mediapm.conductor.ncl` / `mediapm.conductor.generated.ncl` — conductor runtime docs.

Conductor config documents merge rather than last-one-wins: user documents are combined with the generated document, `external_data` entries union by hash with the most permissive explicit `save` policy winning.

See `src/mediapm/examples/` for annotated bootstrapping and tool-addition examples.

## Development

```sh
cargo test-pkg <crate>     # test one crate (e.g. mediapm, mediapm-cas)
cargo clippy-pkg <crate>   # lint one crate
cargo build-pkg <crate>    # build one crate
cargo fmt-check            # check formatting
cargo clippy-all           # lint entire workspace
cargo test-all             # nextest + tempdir and janitor gates; takes the runner's own
                           # flags (-p, --features, --no-default-features, --no-locked),
                           # not nextest flags
cargo test-doc-all         # doctests + rustdoc link gate
```

Online run (network + external providers):

```sh
cargo run -p mediapm --example mediapm_demo_online -- --online --timeout-secs 300
```

Outputs land under `src/mediapm/examples/outputs/demo-online/`. The demo has two routes and argv is the only selector: the default is a hermetic offline run of the full pipeline against the stub tool chain and a mocked `MusicBrainz`, which is what the embedded `main_is_exercised` test runs in every gate, and `--online` selects the real upstream, which only the explicit `cargo run` above reaches. `--timeout-secs N` sets the sync deadline (default 585). The provider base-URL env vars are read only in debug builds and ignored in release, so a release build refuses the offline route, naming `--release` to drop or `--online` for the real upstream. The dev profile optimizes the `sha2` and `blake3` crates that dominate CAS import, so the demo's CAS import runs near release speed (the probe measures CAS import, which dominates tool import); `cargo run --release -p mediapm --example mediapm_demo_online -- --online` is an alternative (the offline stub route still refuses release builds). The explicit run persists downloaded tools in the real user-level cache (`<os-cache-dir>/mediapm/cache`); embedded tests stay isolated via `MEDIAPM_EXAMPLE_CACHE_ROOT` tempdirs.

Integration tests across workspace crates share one harness: top-level `tests/mod.rs` entrypoint, grouped modules under `tests/e2e/`, `tests/int/`, `tests/prop/`.

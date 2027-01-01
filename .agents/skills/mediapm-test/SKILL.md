---
description: "Quick-reference test command guide for the mediapm workspace. Covers selective crate tests, integration tests, demo runs, and full workspace validation."
name: "mediapm-test"
---

# mediapm test reference

Default to targeted iteration. Treat full workspace/parity gates as explicit checkpoints (pre-push/CI parity), not routine per-edit commands.

## Selective crate tests (default)

Use the narrowest command that covers the change:

| What changed              | Command                                          |
| ------------------------- | ------------------------------------------------ |
| mediapm crate only        | `cargo test-pkg mediapm`                         |
| mediapm lib tests         | `cargo test-pkg mediapm -- lib`                  |
| mediapm CLI tests         | `cargo test-pkg mediapm -- main`                 |
| mediapm integration tests | `cargo test-pkg mediapm -- integration`          |
| A specific test           | `cargo test-pkg mediapm -- <test_name>`          |
| Conductor crate           | `cargo test -p mediapm-conductor`                |
| CAS crate                 | `cargo test -p mediapm-cas`                      |
| A conductor builtin       | `cargo test -p mediapm-conductor-builtin-<name>` |
| Utilities                 | `cargo test -p mediapm-utils`                    |

For targeted iteration, also use crate-scoped `cargo clippy-pkg <crate>`, `cargo build-pkg <crate>`, `cargo check -p <crate>`, or `cargo test -p <crate> <test_name>` as appropriate.

## Explicit checkpoints (pre-push/CI parity)

Do not run these as routine per-edit commands. Use them for pre-push/CI parity or when an explicit parity context requires them.

- **Formatting/linting parity:** `cargo fmt-check`, `cargo bin rumdl check`, `cargo clippy-all`
- **Workspace test gates:** `cargo test-all` and `cargo test-doc-all` (`test-doc-all` is intentionally split into separate doctest and rustdoc link-gate phases)
- **Build/feature parity (as required):** `cargo build-all`/feature-matrix in CI or explicit parity contexts

`prek.toml` runs the full workspace pre-push gate (`cargo-check`, `clippy`, `test-runner test`, `test-runner doc`); CI mirrors and extends it.

Docs budget is a `test-runner` gate, not a `tests/scripts/` test: `cargo test -p test-runner docs_budget` covers the gate unit tests. The old `tests/scripts/docs_budget.rs` script test is gone; do not recreate it. Final closeout still runs the full gates above (`fmt-check`, rumdl, clippy-all, test-all, test-doc-all, build-all/feature-matrix as required, `prek run -a`).

## Demo runs (end-to-end checkpoint)

Run both **sequentially** (not parallel) as an end-to-end checkpoint, not during dev iteration:

```sh
cargo run --package mediapm --example mediapm_demo
cargo run --package mediapm --example mediapm_demo_online
```

Both commands run the demos' offline paths, so neither needs network access and neither provisions a real tool binary. No feature flag is involved: the demo is offline by default, and a release build refuses the offline route, naming `--release` to drop or `--online` for the real upstream.

The online path is opt-in and is the only one that needs the external tools (ffmpeg, yt-dlp, rsgain, media-tagger) and network: `cargo run --package mediapm --example mediapm_demo_online -- --online`.

## When to run what

- **Default (during iteration):** run the narrowest targeted test/build/check for the change (often `cargo test-pkg <crate> -- <test_name>` or another selective command above).
- **Affected-crate checkpoint (optional):** run `cargo test-pkg <crate>` or other targeted crate checks when you want broader confidence before staging.
- **Pre-push/CI parity checkpoint:** rely on pre-push hooks for the workspace parity gate; run the explicit parity commands above only when you need to reproduce or inspect them locally.
- **End-to-end checkpoint:** run both demo examples sequentially before completion/push when required.

## Validation workflow

- Inner loop: narrowest check — `cargo test -p <crate> <test_name>`, `cargo test-pkg <crate>`, `cargo clippy-pkg <crate>`, `cargo build-pkg <crate>`, targeted `cargo check`/`cargo fmt-check`/`cargo bin rumdl check`.
- Checkpoints: `cargo fmt-check`, `cargo bin rumdl check`, `cargo clippy-all`, `cargo test-all`, `cargo test-doc-all`, `cargo build-all`/feature-matrix. `test-all`/`test-doc-all` via `test-runner`; `test-all` runs the docs-budget gate before nextest (>95k info, >99k warning exit 0, >100k error exit 1).
- Closeout: save logs for `fmt-check`, `rumdl check`, `build-all`, `clippy-all`, `test-all`, `test-doc-all`, `prek run -a` on the final HEAD after the last functional commit. Targeted tests after fixes do not replace full gates.
- Closeout beyond the fast loop: a slice touching `#[cfg(not(unix))]` code runs `cargo clippy -p <crate> --all-targets --target x86_64-pc-windows-msvc -- -D warnings`; one touching doc comments runs `cargo doc -p <crate> --no-deps`. `clippy-all` on macOS never compiles the non-unix arm, and CI runs rustdoc with `-D warnings`.
- Platforms: `cargo platforms status|build|provision|verify` stages `mediapm-<os>-<arch>` from `mediapm_platforms::PLATFORMS` into `target/<profile>/libexec/mediapm/`. `provision` installs cross toolchains/ffmpeg only when asked. `verify` checks exact bundle names, executable bits, and `checksums.txt`.
- Disk: root `AGENTS.md` policy; janitor in `temp-and-paths.instructions.md`.
- libtest args go after `--`. Stale artifact: `passthrough_conductor_tool_run_help_is_routable` in `src/mediapm/src/main.rs`; `cargo clean -p mediapm -p mediapm-conductor`.

## Hooks and CI parity

- prek: pre-commit conflict/private-key/whitespace, `rumdl-fmt`, `fmt` on changed `.rs`; commit-msg `commitlint`; pre-push `cargo-check`, `clippy`, `test` (`test-runner test --all-features --locked`: docs budget, nextest, Picard, tempdir, janitor), `test docs` (`test-runner doc --all-features --locked`: doctests, rustdoc links). No `rustdoc` hook id; use `SKIP=test-docs`.
- Commitlint lints the push range only; one `.commitlintrc.mjs` config, passed by CI, no shadow.
- `.github/workflows/ci.yml` mirrors pre-push: `build` on `ubuntu-latest`/`windows-latest` (`fail-fast: false`), cheap checks, `cargo platforms provision` for ffmpeg, `test-all`/`test-doc-all`/`build-all`; `feature-matrix` CI-only. `release` on macOS provisions cross toolchains, builds the platform bundle, and verifies it.
- Hook recovery: an auto-fix may fail the commit; verify HEAD, re-add, fresh `git commit`, never `--amend`; prek restores stashed changes.

## Nextest caveats

No doctests (`test-doc-all`); example `main()` not executed (embedded tests cover it). `#[should_panic]` can hit `slow-timeout`; edit `.config/nextest.toml` only when needed. Leak detection real; cargo-nextest pinned; no `leak-timeout` tuning, `result = "fail"`, or broad overrides. `--nocapture` off; `cargo nextest run --show-output`. Network tests serialized (`test-groups network`, `max-threads = 1`, longer `slow-timeout`); real upstream only manual/online.

## Test expectations

- Tests are executable specs: planner determinism, sync idempotency, record/object integrity, GC safety. Layout `tests/mod.rs` + `tests/{e2e,int,prop}/`; hermetic tests via `mediapm_utils::temp::output_dir()`/`cache_dir()`, `user_cache_dir_override`/`user_config_dir_override`/`MEDIAPM_EXAMPLE_CACHE_ROOT`, env locks (`temp-and-paths.instructions.md`); no fixtures in source or real OS cache. Arrange/act/assert, `assert_eq!(actual, expected)`, normalized separators, ordered collections.
- Repository text reads compare line-ending-insensitively: `.gitattributes` pins `eol` for markdown/shell only, so JSON/TOML/Nickel carry host endings; use `mediapm_test_support::normalize::normalize_line_endings` both sides, CRLF via `crlf_checkout_of`, never replacing `\n` in possibly-CRLF files. Behavior changes update tests and demos atomically; every example has embedded `main()` test.
- Terminal-rendered tests: exact `assert_eq!(term.contents(), concat!(...))`; substring/count only for nondeterministic timing, resize-dependent dimension, or preliminary check followed by exact assertion.
- Async: `tokio::test`, `start_paused = true` for timeouts/intervals, await spawned handles; control ambient credentials/env explicitly.

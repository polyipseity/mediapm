---
description: "Use for Rust, Cargo/config, CI, prek, nextest, tests and lint."
name: "Rust Workflow and Conventions"
applyTo: "**/*.rs, Cargo.toml, Cargo.lock, rust-toolchain.toml, .rustfmt.toml, .clippy.toml, .config/**/*.toml, .cargo/**/*.toml, prek.toml, .github/workflows/**/*.yml, .github/workflows/**/*.yaml"
---

# Rust workflow and conventions

## Source of truth

`Cargo.toml`, `.cargo/config.toml`, `.config/nextest.toml`, `rust-toolchain.toml`, `.github/workflows/ci.yml`, `prek.toml`; contract in `AGENTS.md`.

## Validation workflow

- Inner loop: narrowest check — `cargo test -p <crate> <test_name>`, `cargo test-pkg <crate>`, `cargo clippy-pkg <crate>`, `cargo build-pkg <crate>`, targeted `cargo check`/`cargo fmt-check`/`cargo bin rumdl check`.
- Checkpoints: `cargo fmt-check`, `cargo bin rumdl check`, `cargo clippy-all`, `cargo test-all`, `cargo test-doc-all`, `cargo build-all`/feature-matrix. `test-all`/`test-doc-all` via `test-runner`; `test-all` runs docs-budget gate before nextest (user-visible): >95k info, >99k warning exit 0, >100k error exit 1. Old `tests/scripts/docs_budget.rs` gone (`temp-and-paths.instructions.md`).
- Closeout: save logs for `fmt-check`, `rumdl check`, `build-all`, `clippy-all`, `test-all`, `test-doc-all`, `prek run -a` on final HEAD after last functional commit. Targeted tests after fixes do not replace full gates; controller reruns proving commands before commit.
- Closeout beyond the fast loop: a slice touching `#[cfg(not(unix))]` code runs `cargo clippy -p <crate> --all-targets --target x86_64-pc-windows-msvc -- -D warnings`; one touching doc comments runs `cargo doc -p <crate> --no-deps`. `clippy-all` on macOS never compiles the non-unix arm, and CI runs rustdoc with `-D warnings`.
- Platforms: `cargo platforms status|build|provision|verify` stages `mediapm-<os>-<arch>` from `mediapm_platforms::PLATFORMS` into `target/<profile>/libexec/mediapm/` beside the executable. Provisioner resolves only that production path; `target/<triple>/<profile>/mediapm` is a debug convenience compiled out of release builds. `cargo install` builds host only: build matrix with `cargo platforms build`, then copy `libexec/mediapm/` beside the binary. Cross toolchains (`zig`+`cargo-zigbuild`, `clang`+`cargo-xwin`) and ffmpeg are installed only by explicit `cargo platforms provision`, never during `status`/`build`; a missing build tool exits non-zero naming its provisioning line. `cargo platforms verify` checks exact bundle names, executable bits, and `checksums.txt`.
- Disk: root `AGENTS.md` policy; janitor in `temp-and-paths.instructions.md`.
- `-D warnings` in CI and locally (`.cargo/config.toml` `rustflags`); fix the root cause, no bare suppression.
- libtest args after `--`.
- Stale artifact: `passthrough_conductor_tool_run_help_is_routable` in `src/mediapm/src/main.rs`; `cargo clean -p mediapm -p mediapm-conductor`.
- Before completion run `cargo run --package mediapm --example mediapm_demo` and `mediapm_demo_online`; full online runs for `src/mediapm/**` only at push/pre-push unless requested. Report source/config gaps.

## Hooks and CI parity

- prek: pre-commit conflict/private-key/whitespace, `rumdl-fmt`, `fmt` on changed `.rs`; commit-msg `commitlint`; pre-push `cargo-check`, `clippy`, `test` (`test-runner test --all-features --locked`: docs budget, nextest, Picard, tempdir, janitor), `test docs` (`test-runner doc --all-features --locked`: doctests, rustdoc links). No `rustdoc` hook id; use `SKIP=test-docs`.
- Commitlint lints the push range only; one `.commitlintrc.mjs` config, passed by CI, no shadow.
- `.github/workflows/ci.yml` mirrors pre-push: `build` on `ubuntu-latest`/`windows-latest` (`fail-fast: false`), cheap checks, `cargo platforms provision` for ffmpeg, `test-all`/`test-doc-all`/`build-all`; `feature-matrix` CI-only. `release` on macOS provisions cross toolchains, builds the platform bundle, and verifies it; the release mediapm build also compiles mediapm-cas and mediapm-conductor build scripts. GitHub-side settings are out of scope: owner action, never work.
- Hook recovery: an auto-fix may fail the commit; verify HEAD, re-add, fresh `git commit`, never `--amend`; prek restores stashed changes.

## Nextest caveats

No doctests (`test-doc-all`); example `main()` not executed (embedded tests cover it). `#[should_panic]` can hit `slow-timeout`; edit `.config/nextest.toml` only when needed. Leak detection real; cargo-nextest pinned; no `leak-timeout` tuning, `result = "fail"`, or broad overrides. `--nocapture` off; `cargo nextest run --show-output`. Network tests serialized (`test-groups network`, `max-threads = 1`, longer `slow-timeout`); real upstream only manual/online.

## Editing conventions

- Minimal deterministic changes; pure planners, side effects at boundaries. Explicit deps/features: workspace deps first, no unused direct deps, features gate optional behavior, no default-feature fan-out.
- No hidden mutable state/databases unless requested; preserve managed-file/migration provenance; atomic object/state writes.
- Stack detail in focused instructions, not root `AGENTS.md`; verify shape before changing workspace-wide guidance.
- CLI/API parity via library/API entry points and identical validation/failure semantics; no capability gaps (`AGENTS.md`).

## Module split and naming

Outgrown module: `foo.rs` -> `foo/mod.rs`, submodules in `foo/<submodule>.rs`, unit tests inline `#[cfg(test)]`, themed `foo_<theme>.rs` only past ~300 lines. Prefer `mod tests;`; never both `foo.rs` and `foo/mod.rs`; `//!` docs on `foo/mod.rs`. Examples use `<crate_name>_<example_name>.rs`, invoked by full target name.

- Brand casing: code identifiers follow the brand's words (`MusicBrainz*`, `AcoustId*`), while prose spells the brands as their owners do (`MusicBrainz`, `AcoustID`). Wire values stay pinned; `state-and-versioning.instructions.md` owns their spellings. `Mbid`, `Isrc`, `Http`, `Id3`, `Ffmpeg`, `YtDlp` keep their spelling.

## Docstrings and lint suppression

Module `//!`/item `///` docs on touched code, private included: purpose, invariants, side effects, errors, performance when relevant; never restate names. A missing doc on a touched helper/constant/type is a regression. No bare `#[allow(...)]`/`#![allow(...)]`: fix the lint; when unavoidable, a narrow `#[expect(<lint>, reason = "<why now>")]` is debt, and watch `unfulfilled_lint_expectations`.

## Test expectations

- Tests are executable specs: planner determinism, sync idempotency, record/object integrity, GC safety. Layout `tests/mod.rs` + `tests/{e2e,int,prop}/`; hermetic tests via `mediapm_utils::temp::output_dir()`/`cache_dir()`, `user_cache_dir_override`/`user_config_dir_override`/`MEDIAPM_EXAMPLE_CACHE_ROOT`, env locks (`temp-and-paths.instructions.md`); no fixtures in source or real OS cache. Arrange/act/assert, `assert_eq!(actual, expected)`, normalized separators, ordered collections.
- Repository text reads compare line-ending-insensitively: `.gitattributes` pins `eol` for markdown/shell only, so JSON/TOML/Nickel carry host endings; use `mediapm_test_support::normalize::normalize_line_endings` both sides, CRLF via `crlf_checkout_of`, never replacing `\n` in possibly-CRLF files. Behavior changes update tests and demos atomically; every example has embedded `main()` test.
- Terminal-rendered tests: exact `assert_eq!(term.contents(), concat!(...))`; substring/count only for nondeterministic timing, resize-dependent dimension, or preliminary check followed by exact assertion.
- Async: `tokio::test`, `start_paused = true` for timeouts/intervals, await spawned handles; control ambient credentials/env explicitly.

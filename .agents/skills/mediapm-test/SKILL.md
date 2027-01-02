---
description: "Quick-reference test command guide for the mediapm workspace. Covers selective crate tests, integration tests, demo runs, and full workspace validation."
name: "mediapm-test"
---

# mediapm test reference

Default to the narrowest check. Full workspace/parity gates are CI-owned.

## Selective commands

| Change | Command |
| --- | --- |
| mediapm crate | `cargo test-pkg mediapm` |
| mediapm lib / CLI / integration | `cargo test-pkg mediapm -- lib` / `-- main` / `-- integration` |
| one test | `cargo test-pkg mediapm -- <test_name>` |
| conductor / CAS / utils | `cargo test -p mediapm-conductor` / `-p mediapm-cas` / `-p mediapm-utils` |
| one builtin | `cargo test -p mediapm-conductor-builtin-<name>` |

Also use crate-scoped `cargo clippy-pkg <crate>`, `cargo build-pkg <crate>`, `cargo check -p <crate>`, or targeted `cargo fmt-check`/`cargo bin rumdl check`.

## Gates (CI owns full gates)

| Gate | Command / note |
| --- | --- |
| Formatting/lint | `cargo fmt-check`, `cargo bin rumdl check`, targeted clippy |
| Full workspace (CI only) | `cargo clippy-all`, `cargo test-all`, `cargo test-doc-all`, `cargo build-all`/feature-matrix, `prek run -a` — **never run locally**; push and let CI run them |
| Docs budget | `cargo test -p test-runner docs_budget` (`test-runner` gate, not `tests/scripts/`) |

`test-all`/`test-doc-all` run via `test-runner`; `test-all` runs the docs-budget gate before nextest.

## Demos (end-to-end checkpoint)

Run sequentially when needed: `cargo run --package mediapm --example mediapm_demo` then `cargo run --package mediapm --example mediapm_demo_online`. Offline by default (no network, no real tool binary). Release refuses offline route. Online: `... mediapm_demo_online -- --online`.

## Workflow

- Inner loop: narrowest check for the change.
- Closeout: targeted tests and formatter/lint checks green, then push; CI owns full gates.
- Disk: root `AGENTS.md` policy; janitor in `temp-and-paths.instructions.md`.

## Hooks and nextest

- prek: pre-commit conflict/private-key/whitespace, `rumdl-fmt`, `fmt` on changed `.rs`; commit-msg `commitlint`; pre-push `cargo-check`, `clippy`, `test`, `test docs`. No `rustdoc` hook id; use `SKIP=test-docs`. CI (`.github/workflows/ci.yml`) mirrors pre-push and extends it.
- Hook recovery: auto-fix may fail the commit; verify HEAD, re-add, fresh `git commit`, never `--amend`.
- Nextest: no doctests (`test-doc-all`); example `main()` not executed (embedded tests cover it). `#[should_panic]` can hit `slow-timeout`; edit `.config/nextest.toml` only when needed. `--nocapture` off (`cargo nextest run --show-output`). Network tests serialized (`test-groups network`); real upstream only manual/online.

## Test expectations

- Executable specs: planner determinism, sync idempotency, record/object integrity, GC safety. Layout `tests/mod.rs` + `tests/{e2e,int,prop}/`.
- Hermetic: `mediapm_utils::temp::output_dir()`/`cache_dir()`, overrides/env locks (`temp-and-paths.instructions.md`); no fixtures in source or real OS cache.
- Provisioning tests install the stub generator and use metadata-only upstream mocks (no payload-mount injection); stub locator/payload bytes may be memoized by test support.
- Compare repo text line-ending-insensitively (`mediapm_test_support::normalize::normalize_line_endings`); never replace `\n` in possibly-CRLF files.
- Terminal-rendered tests: exact `assert_eq!(term.contents(), concat!(...))`; substring/count only for nondeterministic timing/resize-dependent dimension or preliminary check followed by exact assertion.
- Async: `tokio::test`, `start_paused = true` for timeouts/intervals, await spawned handles.
- Targeted platform/doc checks when relevant: windows `clippy` for `#[cfg(not(unix))]` slices, `cargo doc -p <crate> --no-deps` for doc-comment slices. Stale artifact: `cargo clean -p mediapm -p mediapm-conductor`.

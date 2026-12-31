---
description: "Use for Rust, Cargo/config, CI, prek, nextest, tests and lint."
name: "Rust Workflow and Conventions"
applyTo: "**/*.rs, Cargo.toml, Cargo.lock, rust-toolchain.toml, .rustfmt.toml, .clippy.toml, .config/**/*.toml, .cargo/**/*.toml, prek.toml, .github/workflows/**/*.yml, .github/workflows/**/*.yaml"
---

# Rust workflow and conventions

## Source of truth

`Cargo.toml`, `.cargo/config.toml`, `.config/nextest.toml`, `rust-toolchain.toml`, `.github/workflows/ci.yml`, `prek.toml`; contract in `AGENTS.md`.

## Validation and testing

Commands, checkpoint/closeout flow, hooks/CI parity, nextest caveats, and test expectations: `.agents/skills/mediapm-test/SKILL.md`.

- `-D warnings` in CI and locally (`.cargo/config.toml` `rustflags`); fix the root cause, no bare suppression.
- libtest args go after `--`.
- Do not run `test-all`/`test-doc-all` locally unless the owner asks; CI owns both.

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

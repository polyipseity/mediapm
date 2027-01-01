---
description: "Use for Rust, Cargo/config, CI, prek, nextest, tests and lint."
name: "Rust Workflow and Conventions"
applyTo: "**/*.rs, Cargo.toml, Cargo.lock, rust-toolchain.toml, .rustfmt.toml, .clippy.toml, .config/**/*.toml, .cargo/**/*.toml, prek.toml, .github/workflows/**/*.yml, .github/workflows/**/*.yaml"
---

# Rust workflow and conventions

## Source of truth

`Cargo.toml`, `.cargo/config.toml`, `.config/nextest.toml`, `rust-toolchain.toml`, `.github/workflows/ci.yml`, `prek.toml`; contract in `AGENTS.md`.

## Validation

Commands/flow/parity/nextest caveats: `.agents/skills/mediapm-test/SKILL.md`.

- `-D warnings` in CI and locally (`.cargo/config.toml` `rustflags`); fix root cause, no bare suppression.
- libtest args go after `--`.
- Never run `test-all`, `test-doc-all`, `build-all`, or `prek run -a` locally; push and let CI run them.

## Editing

- Minimal deterministic changes; pure planners, side effects at boundaries. Explicit deps/features: workspace deps first, no unused direct deps, features gate optional behavior, no default-feature fan-out.
- No hidden mutable state/databases unless requested; preserve managed-file/migration provenance; atomic object/state writes.
- CLI/API parity via library/API entry points and identical validation/failure semantics; no capability gaps.

## Module and naming

- Outgrown module: `foo.rs` -> `foo/mod.rs`, submodules in `foo/<submodule>.rs`; unit tests inline `#[cfg(test)]`; `mod tests;` only. `//!` docs on `foo/mod.rs`.
- Brand casing: code identifiers follow brand words (`MusicBrainz*`, `AcoustId*`); prose uses owner spelling (`MusicBrainz`, `AcoustID`). Wire values stay pinned. `Mbid`, `Isrc`, `Http`, `Id3`, `Ffmpeg`, `YtDlp` keep their spelling.

## Docs and lint suppression

- `//!`/`///` docs on touched code (private included): purpose, invariants, side effects, errors, performance when relevant; never restate names.
- No bare `#[allow(...)]`/`#![allow(...)]`: fix the lint; when unavoidable, narrow `#[expect(<lint>, reason = "<why now>")]` is debt.

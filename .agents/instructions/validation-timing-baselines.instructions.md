---
description: "Use for validation timing baselines and CI evidence."
name: "Validation Timing Baselines"
applyTo: ".github/workflows/**/*.yml, .github/workflows/**/*.yaml, prek.toml, .config/nextest.toml, scripts/test-runner/**, .agents/instructions/rust-workflow.instructions.md"
---

# Validation timing baselines

Durable timing/CI evidence; history predates `91776606`. Keep template, newest baselines, dispositions.

## R1/R4 metadata template

Every field: `unknown`/`not captured` if missing, never guess. Record ID/date, commit (full SHA, ref), exact commands and scope, environment (local/CI, runner, OS, arch, sandbox), toolchains (`rustc`/`cargo`, `cc`/`cxx`/`ar`/`ld`, SDK, target), `RUSTC_WRAPPER` (set/unset and value), target/cache state, disk headroom, timing (real/user/sys), exit and pass/fail/skip/slow counts, anomalies, and evidence (log path, run ID/URL, artifact).

## Newest CI baseline

| Field | Value |
| --- | --- |
| Record | `ci-build-test-44900229817`, 2026-11-21T11:40:35Z-11:53:55Z |
| Commit | `9188a9dcfbe17ebfefd40195a46cb6851ff9d504` (`main`, push, attempt 1, green) |
| Environment | ubuntu-latest (3 jobs) + windows-latest (1 job) |
| Result | success ~800 s (B&T 797, Matrix 102, Release 127, Windows 303) |
| Cache | Four exact-key full matches; `Cache up-to-date` |
| Counts | `[128.694s] 3061 run: 3061 passed (5 slow), 0 skipped`; matrix 58/58; release green |
| Steps | cheap 329.5, ffprobe 14.0, tests 353.4, doctests+rustdoc 34.9, build 47.6 s |
| Evidence | <https://github.com/polyipseity/mediapm/actions/runs/44900229817>, `/tmp/ci-evidence/44900229817/` |

## Newest local baseline

| Field | Value |
| --- | --- |
| Record | `local-isolated-full-r4-9a25da7a`, 2026-11-20 |
| Commit | `9a25da7adae00827000fa2ab740b62ee96f1ad31` |
| Environment | Local macOS arm64; `RUSTC_WRAPPER=`, fixed TMPDIR |
| Toolchain | `rustc 1.99.1 (58cf8f9c3 2026-10-13)`, `cargo 1.99.1 (5f94df478 2026-08-27)` |
| Commands | `fmt-check` 0.86s, `rumdl` 4.62s, `clippy-all` 29.98s, `check --workspace --all-targets --all-features` 8.52s, `test-all` 123.04s (exit 1, janitor/tempdir leftover; nextest 3051 passed), `test-doc-all` 20.06s (9 doctests), `build-all` 16.87s, `feature-matrix --locked` 93.78s (58/58) |
| Anomalies | No release; disk 97%->93%. |
| Evidence | `/tmp/mediapm-diag/r4-bundle-9a25da7a/`; full table in git history |

2026-11-14/15/17 local records: git history.

Hermetic tool-sync (`local-tool-sync-hermetic-t4d-5a41c2`): `RUSTC_WRAPPER= cargo test -q -p mediapm --test mod int::all_platform::every_managed_tool_provisions_a_payload_for_every_os_slot -- --exact` (macOS arm64, seeded cache + stub HTTP): 1.38s warm (1.41s, 1.33s, 1.38s); 1 passed. Session load moves this figure, so compare it only approximately; not comparable to the pre-fusion online baseline.

## Residual dispositions

All residual items are closed as no-go or accepted constraints; the per-item table lives in plan history. Re-run a retired item only with owner approval.

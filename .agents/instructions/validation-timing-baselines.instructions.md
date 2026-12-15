---
description: "Use for validation timing baselines and CI evidence."
name: "Validation Timing Baselines"
applyTo: ".github/workflows/**/*.yml, .github/workflows/**/*.yaml, prek.toml, .config/nextest.toml, scripts/test-runner/**, .agents/instructions/rust-workflow.instructions.md"
---

# Validation timing baselines

Durable timing/CI evidence; history predates `91776606`. Keep template, newest baselines, dispositions.

## R1/R4 metadata template

Every field: `unknown`/`not captured` if missing, never guess. Record ID/date (unique label, UTC/local), commit (full SHA, branch/ref), commands (exact lines, order, scope), environment (local/CI, runner/host, OS, arch, sandbox), toolchain (`rustc`, `cargo`, components), build toolchain (`cc/cxx/ar/ld`, SDK, target, env), `RUSTC_WRAPPER` (set/unset and value), target/cache (warm/cold, size/state), disk/headroom (free space before/after), timing (real/user/sys, totals), exit/counts (exit, pass/fail/skip/slow, totals), anomalies (failures, retries, throttling, gaps), and evidence (log path, run ID/URL, artifact).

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

Older runs: git history before `91776606`.

## Newest local baseline

| Field | Value |
| --- | --- |
| Record | `local-isolated-full-r4-9a25da7a`, 2026-11-20 |
| Commit | `9a25da7adae00827000fa2ab740b62ee96f1ad31` |
| Environment | Local macOS arm64; `RUSTC_WRAPPER=`, fixed TMPDIR |
| Toolchain | `rustc 1.99.1 (58cf8f9c3 2026-10-13)`, `cargo 1.99.1 (5f94df478 2026-08-27)` |
| Commands | `fmt-check` 0.86s, `rumdl` 4.62s, `clippy-all` 29.98s, `check --workspace --all-targets --all-features` 8.52s, `test-all` 123.04s (exit 1, janitor/tempdir leftover; nextest 3051 passed), `test-doc-all` 20.06s (9 doctests), `build-all` 16.87s, `feature-matrix --locked` 93.78s (58/58) |
| Anomalies | No release; disk 97%->93%; compare per command, not 1229.18s (included release). |
| Evidence | `/tmp/mediapm-diag/r4-bundle-9a25da7a/`; full table in git history |

2026-11-14/15/17 local records: git history.

Hermetic tool-sync (`local-tool-sync-hermetic-t4d-5a41c2`): `RUSTC_WRAPPER= cargo test -q -p mediapm --test mod int::all_platform::every_managed_tool_provisions_a_payload_for_every_os_slot -- --exact` (macOS arm64, seeded cache + stub HTTP): 1.38s warm (three warm runs: 1.41s, 1.33s, 1.38s), with archive sources packing concurrently on the CPU pool. The earlier T4c row measured 1.41-1.60s in another session; session load moves both, so read the difference as approximate rather than a clean before/after. 1 passed. Not comparable to the pre-fusion online baseline (ffmpeg `[pro]` 46s, 1m39s).

## Residual dispositions

| Item | Disposition | Rest |
| --- | --- | --- |
| R12 | No-go closure scope. | D5/D0 history; owner-approved plan only. |
| Feature-matrix D1/D2, safety, P5 accounting | No-go proof-gated; sequential D0. | WP5 disposition in plan history. |
| CI per-combination rows | Measured 44865482029; D3.2 history. | Add future rows. |
| Warmed post-cache pair | Closed by 44865482029 + 44900229817. | 44880796368 red. |
| Runner hardware / queue internals | Accepted constraint. | CI did not expose. |
| Windows-local runs | Accepted constraint. | CI Windows in history. |
| `/tmp` diagnostics ephemeral | Accepted; transcriptions in history. | Re-stage logs if needed. |
| Nightly `-Z timings` | Excluded. | Owner approval to re-run. |
| Fresh local full-suite R4 | Resolved `local-isolated-full-r4-9a25da7a`; no release. | Record release bundle if needed. |
| Release aggregates / `rmeta_time` / phase attribution | Accepted gap. | Capture later. |
| Real-online demo `--online` (Task 8) | Resolved `3e0e2d35`, `870cb693`, `aaca1dd2`, `21ef0e57`. | Re-run after capture/demo changes. |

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
| Record | `ci-build-test-49824368429`, attempt 2 2026-12-16T16:29:48Z-16:55:55Z (run created 14:49:06Z; rerun requested 16:29:39Z) |
| Commit | `1fb094953f4a9b60df5b0c4e2bb535f107f30667` (`main`, push, attempt 2, green; attempt 1 was red, see Anomalies) |
| Commands | Build & Test ubuntu: `cargo --locked test-all` (= `test-runner test --all-features --locked`) then `cargo --locked test-doc-all`; other jobs' commands not captured |
| Environment | GitHub Actions CI, GitHub-hosted runners: `ubuntu-latest` (linux x64, from the run's cache key `Linux-x64`) for Build & Test, Feature Matrix, Release Build, Windows-target lint; `windows-latest` (architecture not captured) for Build & Test; `macos-15` (macOS arm64, per the workflow's arm64 guard comment) for Platform bundle; sandbox not applicable |
| Toolchain | `rustc 1.100.0 (0ef1bc386 2026-11-09)`, `cargo 1.100.0 (3acc79c0c 2026-11-05)` on both Build & Test runners; `cc`/`cxx`/`ar`/`ld`, SDK, and cross target not captured |
| `RUSTC_WRAPPER` | not captured |
| Cache | `Swatinem/rust-cache` hit (`v0-rust-ci-build-Linux-x64-ce1e550c-d547898c`, ~586 MB restored); `Cache up-to-date` at post-job; target-dir state not captured |
| Disk headroom | not captured |
| Timing | Attempt 2 wall 1567 s; job wall times from the API (real only, user/sys not captured): Build & Test ubuntu 883, windows 1507, Platform bundle (macos-15) 1266, Feature Matrix 188, Release Build 146, Windows-target lint 25 s |
| Counts | ubuntu `[231.449s] 4393 run: 4393 passed (6 slow), 0 skipped`, doctests 9 passed 0 failed; windows `[326.838s] 4362 run: 4362 passed (7 slow), 0 skipped`; all six jobs succeeded (exit 0, 0 failed); Feature Matrix and Release Build pass/skip counts not captured |
| Anomalies | Attempt 1 on the same SHA failed: Build & Test windows-latest on `mediapm-conductor cache::tests::index_rewrite_never_hides_a_live_reference_from_the_prune_scan` and `mediapm conductor_bridge::sync::tests_generated_document::user_runtime_override_reaches_executable_spec` (both pass on macOS), and Platform bundle on a runner acquisition failure. Attempt 2 ran the unchanged code green; no fix was made. Separate commit-lint run 49824368459 is green. |
| Evidence | <https://github.com/polyipseity/mediapm/actions/runs/49824368429>; job ids ubuntu 153594560039, windows 153594560211, matrix 153594559997, release 153594560014, windows-lint 153594559853, platform-bundle 153594559467; job log path not captured; artifact `mediapm-platforms` uploaded by Platform bundle |

Earlier CI record (`ci-build-test-44900229817`, 2026-11-21): git history.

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

## Demo online run

Owner-run `mediapm_demo_online` on the online route; no `time` measurement exists, so the timing row is mtime-derived and approximate.

| Field | Value |
| --- | --- |
| Record | `demo-online-1797432920`, manifest epoch 1797432920 (2026-12-16T14:55:20Z) |
| Commit | `1fb094953f4a9b60df5b0c4e2bb535f107f30667` (`main`): the self-binary tool payloads' `canonical_version` |
| Commands | `mediapm_demo_online` example, online route, both syncs; exact invocation, flags, and scope not captured |
| Environment | Local macOS arm64, online route; target/cache state, `RUSTC_WRAPPER`, and disk headroom not captured |
| Toolchain | not captured |
| Timing | not measured; file mtimes in the output tree span 22:51 to 22:55 local (`mediapm.ncl` first, `manifest.json` last), about four minutes for both syncs. Session load moves this figure, so compare it only approximately; not comparable to CI |
| Sizes | `store_size_bytes` 2071913748 (~2.07 GB); the whole demo root is 5.2 GB (`du -sh`, tool payloads and materialized media included) |
| Counts | first sync 18 executed steps, 0 cached, 16 materialized paths, 8 added tools, 0 warnings; second sync 0 executed, 18 cached, 16 skipped paths, 8 unchanged tools, 0 warnings |
| Result | both syncs completed and 0 warnings were recorded; exit status not captured |
| Anomalies | not captured; the manifest records none of its own beyond the 0-warning counts |
| Evidence | `src/mediapm/examples/outputs/demo-online/manifest.json`, `.mediapm/state.json`, `mediapm.conductor.generated.ncl` (gitignored; regenerated by every run) |

## Residual dispositions

All residual items are closed as no-go or accepted constraints; the per-item table lives in plan history. Re-run a retired item only with owner approval.

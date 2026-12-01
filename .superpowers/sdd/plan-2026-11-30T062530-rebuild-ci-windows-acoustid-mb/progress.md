# SDD ledger — plan: .superpowers/sdd/plan-2026-11-30T062530-rebuild-ci-windows-acoustid-mb/plan.md

Spec: `spec.md` (binding authority). Plan: `plan.md`. Baseline: `8d12ec2faa67684e1e144e56488a80fdf57f20ff` (pushed; CI run 46363423763 green on Ubuntu, matrix, release; red on Windows janitor only).
Max subagent concurrency: 1. Worktree: none, owner authorized current submodule checkout. Commit authority: controller only; the owner pushes.

## Space policy, in force on every command

Check `df -k /System/Volumes/Data` before heuristic cleanup. At plan start: 6.88 GB free (1.4%). At execution start: 12.9 GB free (3%), so no cleanup due. Below 1% → `cargo clean` in this repository only. Still below 2% → this repo's `scripts/clean-mediapm-temp.sh`. Still below 2% → only this repo's `examples/outputs/`. Still below 2% → stop and report. No raw `rm`. Every `cargo` invocation uses `RUSTC_WRAPPER=""`.

## Preflight conflict scan

| Pair / task | Shared surface | What one produces against what the other consumes | Finding and ruling |
| --- | --- | --- | --- |
| 3 → 4 | `src/mediapm/src/auth/acoustid.rs` | Task 3 produces `validate_api_key(endpoint, key)`; Task 4 changes it to `validate_api_keys(endpoint, app, user)` and adds `user` to `ProbeQuery` | Intentional staged extension. Ruling: keep; Task 4 owns the signature change and every call site. Cost: Task 3's name is transient until Task 4 lands. |
| 4 → 5 | `src/mediapm/src/auth/{acoustid,service,store}.rs` | Task 4 edits code in these files; Task 5 edits only module doc comments in the same files | Sequential, disjoint hunks. Ruling: Task 5 runs after Task 4's commit. Cost: none. |
| 4 → 6 | `src/mediapm/src/auth/` | Task 4 touches AcoustID files; Task 6 touches `musicbrainz.rs` and the mock | Disjoint files. Ruling: no conflict. Cost: none. |
| 1 ↔ rest | `src/mediapm-conductor/**` | Task 1 changes conductor teardown; no later task touches that crate | No overlap. |
| 2 ↔ rest | `scripts/build-utils`, `src/mediapm/build.rs` | Task 2 changes build triggers; no later task touches either | No overlap. |
| 3 self | `auth/acoustid.rs` | Spec's fingerprint-decode test needs `chromaprint`, an optional dependency behind `media-tagger`; the auth module itself compiles without that feature | Ruling: gate the decode test with `#[cfg(all(test, feature = "media-tagger"))]`, as the plan permits. Cost: the shape guard does not run in a default-feature test; Task 7 runs `--all-features` gates. |
| 4 self | `auth/versions/mod.rs` | A v2 record without `user_api_key` must fail to decode; a v1 record is migrated with `""` | Both hold: `deny_unknown_fields` plus a required field rejects absence; the migration supplies the empty string. Ruling: keep the distinction. Cost: old files carry an unusable key until re-login, which the owner chose. |
| 4 self | `src/mediapm/examples/mediapm_demo_online.rs` | Plan lists two `AcoustIdCredential` literals there; the source has two | Consistent. |
| 7 self | feature-matrix command | Plan uses `cargo run --package test-runner -- feature-matrix --locked`; the CLI has a `FeatureMatrix` subcommand and no cargo alias | Verified in `scripts/test-runner/src/{cli,main}.rs`. Ruling: command is correct. |
| 1 self | `Drop` and `shutdown` both remove the same tree | `shutdown` propagates a removal error; `Drop` repeats best-effort and ignores `NotFound`; `DirGate::close` precedes both | Ruling: keep the second removal; it is idempotent and covers panics. Cost: one redundant syscall at teardown. |

No plan-mandated rubric defects found in the preflight scan. After Task 2, free space is 8.36 GB (1.7%); still above the 1% cleanup trigger, so no cleanup has been run.

## Subagent failures

- Task 6 review attempt 1: reviewer hit its output limit with `stopReason: length` and produced no verdict; no files changed (run `2864ee7f-4bbe-4aec-87d2-c1535b614287`). Ruling: retry with a 900-word cap and a fixed four-line output shape; the failed review counts for nothing.

- Task 4 review attempt 1: reviewer ran `find` over `$HOME` (`**/*code-review*`) and timed out after 300 s; no tracked files changed (harness recovery summary and run `7bc53a35-b16a-44f5-9c4b-9c700ab9e8d9`). Ruling: retry the same protocol with explicit skill paths and an absolute no-search-outside-cwd instruction. The failed reviewer produced no verdict and counts for nothing.

## Task 7 evidence

- Disk escalation before gates: `df -k /System/Volumes/Data` showed 5,080,000 KB free (1.05%). Repo-local `cargo clean` freed 4.3 GiB to 9,000,000 KB (1.86%). The brief's `<2%` escalation continued: janitor dry-run and real run both reported `no mediapm temp directories found` with exit 0; `examples/outputs/` does not exist. Cleanup chain is exhausted while still under 2%, so the gates run with `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0` and stop immediately on any out-of-space error.
- Gate results: `FMT/RUMDL/CLIPPY/CHECK/TEST_ALL/TEST_DOC/BUILD_ALL/FEATURE_MATRIX/DEMO/DEMO_ONLINE_STUB/JANITOR_RC=0`; nextest `3656 tests run: 3656 passed (4 slow), 0 skipped`; feature matrix `61/61`; janitor dry run `no mediapm temp directories found`; rebuilds `13s`/`0s` with `DIRTY=no` on both.
- After gates, disk fell to 3.66 GB free (0.76%). Repo-local `cargo clean` freed 7.1 GiB to 10.04 GB (2.08%), above the escalation threshold. Janitor dry-run and real run both reported no temp dirs. `examples/outputs/` was absent; no cleanup outside the repository.
- Final whole-branch review: `final-review.md`, verdict Ready, no Critical/Important findings. Two Minors: the reviewer's artifact bundle omitted `task-2-report.md` (scratch-clone hash proof exists there and is now cited in the review), and the already-recorded `shutdown_result.and(tmp_result)` error mask.
- Full-branch review package: `.superpowers/sdd/plan/review-8d12ec2f..8eb33da0.diff` (10 commits, 150,565 bytes).
- Acceptance criterion 1 proof (scratch-clone commit refreshes the hash): `task-2-report.md`, "Step 7: scratch-clone commit refresh"; empty commit `af06791e`, `Dirty mediapm ... the file .git has changed`, `MEDIAPM_GIT_HASH=af06791ee2bfa9f5d221df2466aaf49dd64eef2b`.

## Task 6c follow-up

- Task 6's read-only registration audit (`registration-audit.md`) found one defect verified by controller against the official MetaBrainz docs: production binds an ephemeral loopback port, but `redirect_uri` must exactly match a registered URL including port. Scope of Task 6c: fixed production callback port, exact URI in user guidance, ephemeral override on the test-only endpoint seam. Authorize URL parameters, PKCE, scopes, and endpoints passed the audit. Brief: `task-6c-brief.md`.
- Adjacent audit observation, report-only: the local scope comment says read-only while MetaBrainz documents tag, rating, and collection scopes as "View and modify".

## Task 6b follow-up

- Task 6's implementer found a real production defect: `parse_oauth_callback` (`musicbrainz.rs:623-648`) reads only query pairs, and `receive_loopback_callback` (`:699`) passes the raw target through, so `/callback2?...` is accepted while the registered redirect URI is `/callback` (`:779`). Controller verified the source and ruled: Task 6 stays test-only, the sixth named test is omitted rather than left RED, and Task 6b adds the minimal path guard with its own commit. Brief: `task-6b-brief.md`.

## Task 2 fix round

- Task 3's implementer found `cargo clippy -p mediapm --all-targets --all-features` failing at `src/mediapm/build.rs:20` with `clippy::map_unwrap_or`, introduced by Task 2's literal snippet from the brief. Controller reproduced it in `/tmp/mediapm-task3-clippy.log`. This is load-bearing for Task 7's `clippy-all` gate, so Task 2 enters fix round 1 before Task 3 is reviewed.

## Rulings made during execution

- Task 1: brief names a nonexistent `self.conductor_tmp_dir` field. Ruling: use the real `self.storage_paths.conductor_tmp_dir`. The plan's intent is unchanged; the cost is that the brief text stays stale.
- Task 1: the two verbatim test snippets were vacuous because the fixture owns and removes the inspected directory. Ruling: keep the names and assertions, change directory ownership so the tests observe the conductor's removal. Cost: the tests no longer match the brief's literal setup, but they actually fail before the fix.

## Deferred minors

- Task 1: `shutdown_result.and(tmp_result)` hides a tmp-removal error when the actor stop also fails (review P2, `conductor_impl.rs:879`). The caller still gets `Err`, so this does not block later tasks.
- Task 1: the drop test's doc comment says it covers the panic path, but it calls plain `drop(conductor)` on an actor-less facade (review P2, `runtime_tmp_lifecycle.rs:264`). The same `Drop` code runs on unwind, so the mechanism is covered.
- Task 2: brief's two empty-result assertions were changed to typed `assert_eq!` because the workspace denies `clippy::assert_is_empty` (implementer deviation, verified in report).
- Task 2: brief's `git_rerun_paths` test filter matches no test name; `git_` and the full crate were used instead (implementer deviation, verified in report).
- Task 2: the brief's `.map(...).unwrap_or_else(...)` snippet fails the workspace's denied `clippy::map_unwrap_or`. Ruling: use `map_or_else`, which keeps the same fallback and satisfies the gate. Cost: one line diverges from the brief's literal code.
- Task 3: `PROBE_DURATION_SECONDS` changed from 1 to 3 to match the generated three-second silence behind the fingerprint. Ruling: accept; the spec requires a matching duration. Cost: the probe request differs from the old constant.
- Task 3: spec D3 asks the code-3 outcome to say the application key was accepted while the probe fingerprint was rejected. `Result<(), AuthError>` cannot carry that distinction, and Task 4 changes login messaging anyway. Ruling: carry the wording into Task 4 as a requirement, with a pointing note in its dispatch. Cost: the slice is not complete until Task 4 lands that text; if Task 4 fails to do it, the requirement is missed.
- Task 4: controller required removing `Debug` from `AcoustIdLookupQuery` before commit, because the type now holds two secrets. Ruling: keep `Serialize` only. Cost: no diagnostic dump of the query, which is the point.
- Task 4: the typed `ProbeOutcome` diverges from the brief's `Result<(), AuthError>` to close the carried D3 wording gap. Ruling: accept. Cost: one new public enum and a changed call shape in login tests.
- Task 4: `mock_auth.rs` still validates only `client` and omits `user`. Ruling: report-only; the production wire shape is pinned by unit tests and the brief scoped that file to credential seeding. Cost: a future mock-only regression would not catch a dropped `user` parameter.
- Task 5: the brief's `--test docs_budget` target does not exist; `--test scripts docs_budget` runs the same gate. Ruling: accept the equivalent command. Cost: the brief stays stale; no source change is needed. Budget unchanged at 99,988 B / 12 B headroom.
- Closed in `plan-2026-11-30T170000-ci-green-copy-durability-auth-guidance`: the direct-CAS copy path in `attempt_materialization_method` never flushed the `tokio::fs::File` it streamed into. `tokio::fs::File` has no `Drop`, so a final in-flight write was abandoned and the destination could be empty. Run 46457618627 at 8eb33da0 failed `attempt_materialization_copy_without_source_works` on Ubuntu for exactly this. Fixed with `flush()` plus error propagation; the large-payload test is the guard.
- Closed in the same slice: the Windows ffmpeg install step called `choco install ffmpeg`, which produced the optimized `$filter=(tolower(Id) eq 'ffmpeg')` query and got 406 from the Community Repository. Fixed with `choco feature disable --name='usePackageRepositoryOptimizations'`, a pinned version, and a PATH assertion.
- Corrected in the same slice: user-facing text sent readers to `https://acoustid.org/api-key` for the *application* key. That page issues the *user* key (`acoustid-server/acoustid/web/views/user.py:793`); application keys come from `/new-application` (`.../views/apps.py:89`).

## Fix rounds

- Task 2: fix round 1/5 (1 addressed, 0 open; commits e41e4650..39a3f175) — `map_unwrap_or` removed; scoped re-review clean.
- Task 3: fix round 1/5 (6 `doc_markdown` lints addressed, 0 open; commit 04f31fed) — backticks around `AcoustID` in doc comments; clippy and fmt clean.
- Task 4: fix round 1/5 (1 pre-commit controller ruling addressed, 0 open; commit 81b880d4) — `Debug` removed from `AcoustIdLookupQuery`.
- Task 4: fix round 2/5 (1 P1 addressed, 0 open; commit 05bb496f) — `without_url()` on all three tagger `reqwest` paths plus a closed-socket redaction test; scoped re-review clean.

## State

| Task | Status | Commit |
| --- | --- | --- |
| 1 conductor tmp tree | complete (review clean, 2 deferred minors) | ffaa3352 |
| 2 build-utils git paths | complete (fix round 1/5, review clean) | e41e4650..39a3f175 |
| 3 AcoustID body-first probe | complete (review ⚠️, 1 P2 carried to Task 4) | 04f31fed |
| 4 AcoustID user keys | complete (fix round 2/5, re-review clean) | 81b880d4..05bb496f |
| 5 module-doc guidance | complete (review clean) | 6a175650 |
| 6 MusicBrainz tests + audit | complete; audit found one defect -> 6c | bcbc8e5b |
| 6b OAuth callback path guard | complete (review clean) | f1088f9d |
| 6c registerable callback URI | complete (review clean) | 8eb33da0 |
| 7 gates + handoff | gates green; final review Ready; owner push pending | 8eb33da0 |

## Owner decisions recorded

- Push authority: owner pushes; controller watches the run and fixes red inside this slice.
- Auth file v1→v2: carry `api_key` forward, fill `user_api_key` with `""`; v2→v1 drops the user key. No hard re-login error.
- AcoustID prompts: prompts preferred; hidden (no-echo) prompt only for data that must stay private. Both AcoustID keys qualify.
- AcoustID probe: mirror a real lookup, because no client-usable key-only endpoint exists.
- User keys are mandatory now, not at the 2027 cutover.
- Implementation style: atomic commits, less is more, humanizer applied to prose.

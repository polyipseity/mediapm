---
description: "Use for examples, demos and golden fixture verification."
name: "Examples and demos"
applyTo: "src/**/examples/**/*.rs, src/mediapm/src/demo_hierarchy_spec.rs, src/mediapm/tests/fixtures/demo_hierarchy_golden.json, src/mediapm/tests/int/demo_hierarchy_golden.rs, src/mediapm/tests/int/media_fixture.rs, src/mediapm/tests/e2e/demo_online_hierarchy_materialization.rs"
---

# Examples and demos

## Execution

- Each example's `#[cfg(test)]` calls `super::main()`; `#[tokio::main]` uses plain `#[test]`. Keep actual stdout/stderr and exit status for offline (hermetic) and owner-authorized online runs.
- Deterministic: full path in tests, no CI detection/reduced mode. Nondeterministic: argv route parsed once in `main`; `--online` uses real upstream, no env route in `main`.
- `mediapm_demo_online`: offline/hermetic default uses a stub fixture and a metadata-only MusicBrainz mock injected as tagger step option `musicbrainz_endpoint` (not an env seam); no Cover Art Archive mock. `--online` uses real providers/binaries/MusicBrainz. Release refuses offline stub before tool resolve (names `--release`). Each sync call carries its own `SyncPhaseTimeouts`; `--timeout-secs` caps per sync (`MediaPmError::PhaseTimeout`).
- Offline deselects `include_user_genres`/`include_user_ratings`/`include_user_collections`/`include_user_tags` and sets `save_images_to_tags=false`, `write_images=none` (both routes pin `write_images=none`). `--online` keeps user-data defaults (owner/manual).

## Invocation and roots

`cargo run -p <crate> --example <name> -- [flags]` (`ExampleArgs`, `src/mediapm-example-support/src/args.rs`). Example needing `mediapm` binary builds it when missing; tests never do.

| Flag | Effect |
| --- | --- |
| `--workspace-root` | Workspace root; else `MEDIAPM_EXAMPLE_OUTPUT_ROOT` or example default |
| `--cache-root` | Cache root; else `MEDIAPM_EXAMPLE_CACHE_ROOT` or temp root |
| `--auth-file` | Credentials; else `MEDIAPM_AUTH_FILE` or repo default |
| `--keep` | Retains/prints only created roots |

Unset temp roots removed on exit unless `--keep`; supplied roots stay. `mediapm_demo_online` wipes its root at start and retains it on failure. Credential-free examples use `ExampleRoots::resolve_without_auth`.

## Independent invocations

Two syncs on same root behave like two independent `mediapm sync` invocations: fresh service/`Conductor` lifecycle per run, no in-memory carrier, public/CLI-reachable surface. Verify via persisted outputs/public loaders after runs. Content-keyed caches allowed; in-process cooldowns are not evidence.

## Debug seams and network

Debug-only per-call seams (release ignores): `MEDIAPM_GITHUB_API_BASE`, `MEDIAPM_GITHUB_DOWNLOAD_BASE`, `MEDIAPM_MARTIN_RIEDL_BASE`, `MEDIAPM_JELLYFIN_BASE`, `MEDIAPM_ACOUSTID_BASE`. Tests hold process env lock. Network-bound tests: hermetic mock for CI; real upstream only via manual `-- --online`.

## Demo hierarchy and Picard

- Golden: `tests/fixtures/demo_hierarchy_golden.json` and `src/mediapm/src/demo_hierarchy_spec.rs`. Keep sidecar and root names distinct (root keeps `${media.metadata.artist}`). One unlinked variant uses `save = false`.
- Manifest records only non-derivable run facts (counters/sizes/warnings/versions/policy) + one path anchor.
- Reference: Picard 3.0.4; match for same tags/sources, diverge only to store more, never drop. D20 allow-list: `builtins::media_tagger::divergences`. D18: `Structural` aborts; `UpstreamDerived` warns with verification URL, exits 0.

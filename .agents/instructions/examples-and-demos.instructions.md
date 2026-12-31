---
description: "Use for examples, demos and golden fixture verification."
name: "Examples and demos"
applyTo: "src/**/examples/**/*.rs, src/mediapm/src/demo_hierarchy_spec.rs, src/mediapm/tests/fixtures/demo_hierarchy_golden.json, src/mediapm/tests/int/demo_hierarchy_golden.rs, src/mediapm/tests/int/media_fixture.rs, src/mediapm/tests/e2e/demo_online_hierarchy_materialization.rs"
---

# Examples and demos

## Example execution policy

Each example's `#[cfg(test)]` calls `super::main()`; `#[tokio::main]` uses plain `#[test]`. Keep actual stdout/stderr and exit status for offline (hermetic) and owner-authorized online runs; offline proves progress/labels deterministically. Compare online transcripts against reference facts; never call a capture cutoff a code defect without checking the actual file.

- Deterministic: full path in tests, no CI detection or reduced mode. Nondeterministic: argv route parsed once in `main`; `--online` uses real upstream, no env route in `main`.
- `mediapm_demo_online`: offline/hermetic stub chain default (mocked upstream/MusicBrainz); `--online` real providers/binaries/MusicBrainz, no gate reaches it. Release refuses offline stub before tool resolve, naming `--release` (release still runs `--online`); dev optimizes hash crates. Each independent sync call carries its own phase budgets (`SyncPhaseTimeouts`: tools 600 s, workflow 300 s, materialize 30 s); `--timeout-secs` caps those phase budgets per sync. An expired phase fails with `MediaPmError::PhaseTimeout`.
- Offline deselects `include_user_genres`, `include_user_ratings`, `include_user_collections`, `include_user_tags`; gates need no credentials. `--online` keeps defaults; user data needs logins below and stays owner/manual.
- Assertions: real ffprobe streams, tags, ReplayGain, and media-root name online; offline reads materialized file via `mediapm_test_support::read_matroska_facts`.

## Example invocation

`cargo run -p <crate> --example <name> -- [flags]`; an example needing the `mediapm` binary builds it when missing, tests never do. `ExampleArgs` (`src/mediapm-example-support/src/args.rs`) declares the flags. Every non-progress example opens and closes with `format_example_start`/`format_example_end` (`── example: <name> ──`/`: done`), keeps header/footer metadata in `── start ──`/`── result ──` sections; metadata lines are `→` notes; human labels lowercase except proper nouns (`example:` included). `mediapm_progress_*` stay fixture-pinned.

| Flag | Effect |
| --- | --- |
| `--workspace-root` | Workspace root; else `MEDIAPM_EXAMPLE_OUTPUT_ROOT` or the example default (`mediapm_demo_online`: `src/mediapm/examples/outputs/demo-online/`; else temp) |
| `--cache-root` | Cache root; else `MEDIAPM_EXAMPLE_CACHE_ROOT` or a temp root |
| `--auth-file` | Credentials; else `MEDIAPM_AUTH_FILE` or repo default |
| `--keep` | Retains and prints only created roots |

Unset temp roots are removed on exit unless `--keep`; supplied roots stay. `mediapm_demo_online` wipes its root at start and retains it on failure. `mediapm auth login musicbrainz|acoustid` writes `<repo>/.mediapm/auth.json`, read without `--auth-file`. `--skip-auth-preflight` skips only preflight, never supplies credentials; tagger gates still read the file. Credential-free examples use `ExampleRoots::resolve_without_auth`, ignoring auth inputs.

## Independent invocations

An example/demo that runs sync or workflow work twice behaves like two independent `mediapm sync` invocations on the same root: fresh service/`Conductor` lifecycle per run, no in-memory carrier across runs, and each run uses the public/CLI-reachable surface. Verification reads persisted outputs through public loaders after the runs; lightweight on-disk snapshots may bracket a run, but cross-run assertions do not read live service internals. Content-keyed caches are allowed; in-process cooldowns are not evidence of second-run behavior.

## Network-bound tests

Shared assertion + hermetic mock for CI. Real upstream only via manual `-- --online`; no ignored twin.

## Debug-only upstream seams

`MEDIAPM_GITHUB_API_BASE`, `MEDIAPM_GITHUB_DOWNLOAD_BASE`, `MEDIAPM_MARTIN_RIEDL_BASE`, `MEDIAPM_JELLYFIN_BASE`, `MEDIAPM_ACOUSTID_BASE`: debug-only per-call seams; release ignores. Tests hold process env lock.

## Demo hierarchy golden

`mediapm_demo_online` materializes `<output_root>/media/`; encoded in `tests/fixtures/demo_hierarchy_golden.json` and `src/mediapm/src/demo_hierarchy_spec.rs`.

| Location | Format | Bracket id | Title provenance |
| --- | --- | --- | --- |
| `sidecars/links/` | `%(title)s [%(id)s].{ext}` (yt-dlp) | `dQw4w9WgXcQ` | upstream provider title |
| media folder root | `${media.metadata.artist} - ${media.metadata.title} [${media.id}].link.{ext}` | `youtube.dQw4w9WgXcQ` | artist + canonical metadata title |

Mediapm names use `${media.metadata.artist} - ${media.metadata.title}` from tagged `video` first; only yt-dlp sidecars keep upstream titles. Folder-variant ZIP members drop `downloads/`/`__mediapm__`; sidecar basenames stay unchanged. Offline playlists carry shorthand, absolute, and relative references.

- `demo_hierarchy_spec` owns `online_demo_sidecar_link_filename(ext)` and `online_demo_root_link_filename(ext)`. Live sidecars use raw id, extension, normalized-prefix title; roots use `[{media_id}].link.{ext}` and `expected_demo_media_root_name()`. Require `url`/`webloc`/`desktop` in both, not `*.link.*` globs in `required_files`; assert tags separately.
- Hermetic content matches seeded CAS bytes (`assert_materialized_content_matches_seeds()`). Both routes check magic/format; online adds ffprobe, offline compares `assert_fixture_media_facts` (`read_matroska_facts`) with fixture codec, size, duration.
- Keep sidecar and root names distinct: root keeps `${media.metadata.artist}`, sidecars do not. Coverage changes: `demo_hierarchy_spec.rs`, golden JSON, `golden_fixture_link_paths_match_helpers`, live check; commit fixtures with the linkage test. One unlinked variant uses `save = false`; `assert_demo_saves_what_the_hierarchy_materializes` pins counts.

## Manifest rule

Manifest records only non-derivable run facts (counters/sizes/warnings/versions/policy) + one path anchor.

## Picard parity and online assertions

- Reference: Picard 3.0.4; matches for same tags/sources, diverges only to store more, never drop. D20 allow-list: `builtins::media_tagger::divergences`.
- Ambiguity: arbitrary selection reports `warn` on possible wrong tag, `info` when safe but non-obvious; silent discard is a bug.
- D17 kept divergences (mediapm/Picard; store more, never drop): `embed_only_one_front_image` false/true; `write_images` all(18)/front; `caa_image_size` full/500; `write_tags` all/selected; ratings enabled/gated off; `use_genres` true/false; `max_genres` 100/5; `min_genre_usage` 0/90; `~`/user tags emitted/private.
- D18: `Structural` (ffmetadata round-trip/key presence/exit status) aborts; `UpstreamDerived` (MusicBrainz/YouTube/yt-dlp/rsgain/CAA) warns with verification URL, exits 0. Applies to demo and gated golden.

---
description: "Use for examples, demos and golden fixture verification."
name: "Examples and demos"
applyTo: "src/**/examples/**/*.rs, src/mediapm/src/demo_hierarchy_spec.rs, src/mediapm/tests/fixtures/demo_hierarchy_golden.json, src/mediapm/tests/int/demo_hierarchy_golden.rs, src/mediapm/tests/int/media_fixture.rs, src/mediapm/tests/e2e/demo_online_hierarchy_materialization.rs, src/mediapm/examples/support/materialization.rs"
---

# Examples and demos

## Example execution policy

Every `src/*/examples/` example has `#[cfg(test)]` calling `super::main()`; `#[tokio::main]` uses plain `#[test]` (`#[tokio::test]` nests runtimes). Nextest runs embedded tests with `--all-targets`, never `main()` itself.

- Deterministic: full path in tests, no CI detection or reduced mode. Nondeterministic: argv route parsed once in `main`; `--online` uses real upstream, with no env route inside `main`.
- `mediapm_demo_online`: offline/hermetic stub chain default (mocked upstream/MusicBrainz); `--online` real providers/binaries/MusicBrainz, no gate reaches it. Release refuses offline stub before tool resolve, naming `--release`. One sync call carries all three phase budgets (`SyncPhaseTimeouts`: tools 600 s, workflow 300 s, materialize 30 s), and an expired phase fails with `MediaPmError::PhaseTimeout`.
- Offline deselects `include_user_genres`, `include_user_ratings`, `include_user_collections`, `include_user_tags`, so gates need no credentials. `--online` keeps defaults; user data needs the logins below and stays owner/manual.
- Assertions: real ffprobe streams, tags, ReplayGain, and media-root name online; offline reads the materialized file via `mediapm_test_support::read_matroska_facts`.

## Example invocation

`cargo run -p <crate> --example <name> -- [flags]` runs an example. An example that needs the `mediapm` binary builds it when missing; tests never do. Names and extra flags are in each `Cargo.toml` and example docs; `ExampleArgs` is in `src/mediapm-example-support/src/args.rs`.

| Flag | Effect |
| --- | --- |
| `--workspace-root` | Workspace root; else `MEDIAPM_EXAMPLE_OUTPUT_ROOT` or the example default (`mediapm_demo_online`: `src/mediapm/examples/outputs/demo-online/`; others: a temp root) |
| `--cache-root` | Cache root; else `MEDIAPM_EXAMPLE_CACHE_ROOT` or a temp root |
| `--auth-file` | Credentials; else `MEDIAPM_AUTH_FILE` or repo default |
| `--keep` | Retains and prints only created roots |

Unset temp roots are removed on exit unless `--keep`; caller-supplied roots stay. `mediapm_demo_online` wipes its root at start and retains it on failure. From the repo root, `mediapm auth login musicbrainz` or `acoustid` writes `<repo>/.mediapm/auth.json`, which examples read without `--auth-file`. `--skip-auth-preflight` skips only preflight, never supplies credentials; tagger gates still read the file. Credential-free examples use `ExampleRoots::resolve_without_auth`, ignoring both auth inputs.

## Network-bound tests

One shared assertion + one hermetic mock for CI/`test-all`/pre-push. Real upstream only via manual `-- --online`/`online` workflow; no ignored twin. `mediapm-test-support` owns mocks (dev-dep of `mediapm`, `mediapm-conductor`).

## Debug-only upstream seams

`MEDIAPM_GITHUB_API_BASE`, `MEDIAPM_GITHUB_DOWNLOAD_BASE`, `MEDIAPM_MARTIN_RIEDL_BASE`, `MEDIAPM_JELLYFIN_BASE`, `MEDIAPM_ACOUSTID_BASE`: debug-only per-call seams; release ignores. Tests hold process env lock.

## Demo hierarchy golden

`mediapm_demo_online` materializes `<output_root>/media/`; encoded in `tests/fixtures/demo_hierarchy_golden.json` and `src/mediapm/src/demo_hierarchy_spec.rs`.

| Location | Format | Bracket id | Title provenance |
| --- | --- | --- | --- |
| `sidecars/links/` | `%(title)s [%(id)s].{ext}` (yt-dlp) | `dQw4w9WgXcQ` | upstream provider title |
| media folder root | `${media.metadata.artist} - ${media.metadata.title} [${media.id}].link.{ext}` | `youtube.dQw4w9WgXcQ` | artist + canonical metadata title |

Mediapm names use `${media.metadata.artist} - ${media.metadata.title}` from tagged `video` first; only yt-dlp sidecars keep upstream titles. Folder-variant ZIP members drop `downloads/`/`__mediapm__`; sidecar basenames stay unchanged. Offline playlists carry shorthand, absolute, and relative references.

- `demo_hierarchy_spec` owns `online_demo_sidecar_link_filename(ext)` and `online_demo_root_link_filename(ext)`. Live sidecars use raw id, extension, and normalized-prefix title; roots use `[{media_id}].link.{ext}` and `expected_demo_media_root_name()`. Require `url`/`webloc`/`desktop` in both locations, not `*.link.*` globs in `required_files`; assert tags separately.
- Hermetic content matches seeded CAS bytes (`assert_materialized_content_matches_seeds()`). Both routes check magic/format; online adds ffprobe, offline compares `assert_fixture_media_facts` (`read_matroska_facts`) with fixture codec, size, and duration.
- Keep sidecar and root names distinct: root keeps `${media.metadata.artist}`, sidecars do not. Coverage changes: `demo_hierarchy_spec.rs`, golden JSON, `golden_fixture_link_paths_match_helpers`, live check; commit fixtures with the linkage test. One unlinked variant uses `save = false`; `assert_demo_saves_what_the_hierarchy_materializes` pins counts.

## Manifest rule

Manifest records only non-derivable run facts (counters/sizes/warnings/versions/policy) + one path anchor.

## Picard parity and online assertions

- Reference: Picard 3.0.4. Behavior matches Picard for same tags/sources; defaults may diverge only to store more, never drop. D20 allow-list test: `builtins::media_tagger::divergences`.
- Ambiguity: arbitrary selection reports `warn` when it could produce a wrong tag, `info` when safe but non-obvious; silent discard is a bug.
- D17 kept divergences (mediapm / Picard; rationale: store more, never drop):

  | Setting | mediapm | Picard | Rationale |
  |---|---|---|---|
  | `embed_only_one_front_image` | false | true | keep all images |
  | `write_images` | all (18 types) | front | keep more types |
  | `caa_image_size` | full | 500 | full resolution |
  | `write_tags` | all | selected | keep alias tags |
  | ratings | enabled | gated off | keep ratings |
  | `use_genres` | true | false | write genres by default |
  | `max_genres` | 100 | 5 | keep more genres |
  | `min_genre_usage` | 0 | 90 | do not drop by usage |
  | `~`/user tags | emitted | private | keep data |

- D18 classifier: `Structural` (mediapm contract: ffmetadata round-trip, key presence, exit status) aborts. `UpstreamDerived` (MusicBrainz/YouTube/yt-dlp/rsgain/CAA) warns with verification URL, exits 0. Applies to demo and gated golden.

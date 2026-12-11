# `mediapm` crate

Facade over `mediapm-cas` + `mediapm-conductor`: sync, provisioning, materialization. Root `AGENTS.md` + `.agents/instructions/*.instructions.md` baseline.

## Module architecture

| Module | Role |
| --- | --- |
| `config/` | `mediapm.ncl`, defaults, Nickel I/O, versions |
| `state/` | `state.json` version dispatch |
| `auth/` | `auth.json`, `mediapm auth` (`state-and-versioning.instructions.md`, `tool-provisioning.instructions.md`) |
| `service.rs` | `MediaPmService` orchestration |
| `conductor_bridge/` | Integration, reconciliation, generated writes |
| `tools/` | Preset/provider dispatch, workflows |
| `builtins/media_tagger/` | AcoustID, cover art, ffmetadata, MusicBrainz |
| `materializer/` | CAS->filesystem, playlists, ZIP, progress |
| `paths.rs`, `global.rs` | Paths, user cache |
| `sync_report.rs`, `output/` | Reports, CLI formatting/progress |
| `metadata_cache.rs`, `source_metadata.rs` | Metadata cache, ffprobe |
| `error.rs` | `MediaPmError` taxonomy |

Pointers `src/mediapm/src/`, `.agents/instructions/mediapm-architecture.instructions.md`.

## Key types

`MediaPmService<Cas>` (`service.rs`) sync/add-remove/tool lifecycle; `MediaPmPaths` (`paths.rs`) canonical paths; `SyncRequest`/`SyncReport` (`sync_report.rs`) options/outcome; `MaterializeReport` (`materializer/mod.rs`) counts/notices/warnings.

## Config documents

| Document | Default path | Owner | Purpose |
| --- | --- | --- | --- |
| `mediapm.ncl` | `<root>/mediapm.ncl` | User | Media/hierarchy/tools/runtime |
| `mediapm.conductor.ncl` | `<root>/mediapm.conductor.ncl` | User | Intent; no reconcile save |
| `mediapm.conductor.generated.ncl` | `<root>/mediapm.conductor.generated.ncl` | Machine | Registry/hashes |
| `state.json` | `<runtime_root>/state.json` | Machine | Files/tool deployments |

Top-level `version` on all; active schema v4, v1-v3 via Nickel migrations (`config/versions/`); `save` default `"auto"` (`config/output_types.rs`). See `state-and-versioning.instructions.md`.

## CLI overview

`mediapm [global flags] <subcommand>`: `sync`, `tool`, `media`, `hierarchy`, `cas`, `conductor`, `global`, `auth`, `completions`. Flags: CLI arg > `MEDIAPM_*` env > config > default; defs `mediapm-cli`, dispatch `main.rs`.

## Conductor integration

- Composes CAS+Conductor; no direct dep on `mediapm-conductor-builtins/*`; volatile writes under `<mediapm_dir>`; exports Nickel, not JSON schema.
- Bridge owns generated doc/state writes; `mediapm.conductor.ncl` user intent, generated machine-managed, conflicts fail fast.
- `media invalidate <media> <step-index>` marks recorded instances, `--undo` clears, `sync --force-rerun` current run only; markers select workflow+step id, shared instances affect same-work media (`conductor_bridge/`, `mediapm-conductor/AGENTS.md`).

## Output retention and rerun

The `save` policy lives in `mediapm-architecture.instructions.md`; materialized `false` is refused as `MPM-E010`. Tool upgrades keep step identity; invalidate explicitly.

## Managed tool provisioning

- Tools `yt-dlp`, `ffmpeg`, `deno`, `rsgain`, `sd` (external), `media-tagger`/`media-tag-edit` (mediapm builtins, self-binary payload), `import` (media tool configuring conductor builtin `import@v1`, no payload); details in `tool-provisioning.instructions.md`.
- Content-addressed all-platform provisioning. Conductor id distinct; cache keys use it; `canonical_version` includes direct SameStep segments.
- Companion deps `deps/{mediapm_tool_id}/{os}/{filename}` use `build_raw_os_conditional_selector`, not `build_os_conditional_selector`.

## Mediapm builtin: media-tagger

`media-tagger` is a mediapm builtin (media tool, payload = mediapm self-binary), provisioned/keyed/stamped like an external tool and executed as `mediapm tool media-tagger --sandbox . ...` (same for `media-tag-edit`). Not a conductor builtin. Retired `leading_args`, `trailing_args`, and `enable_acoustid` are refused. A past command-part change altered instance keys, so recorded instances re-execute once. Network/cache is bounded and injectable (`builtins/media_tagger/{mod,musicbrainz,cover_art}.rs`). The tagger resolves track/disc positions from the release payload alone and never reads a file's existing tags for them.

## Cache, materialization, CAS integrity

- `<runtime>/cache/`: ffprobe `mediapm/metadata.json` (1-day TTL), tagger `media-tagger/index.json`; global `mediapm global tool-cache status|prune`.
- Materialization CAS -> target directly, no staging commit; skip compares recorded bytes and `zip_member` hash/length; remove read-only targets first; fallback order `hardlink, symlink, reflink, copy` is a notice.
- CAS verify `VerifyTriggerStrategy` (`Always`, `Modified`, `Sample`, `Stale`); hash mismatch has no fallback. NFD rules live in `mediapm-architecture.instructions.md`.

## Testing and validation

Fast loop `cargo test-pkg mediapm`/`cargo build-pkg mediapm`; full gates `rust-workflow.instructions.md`. Hermetic `IsolatedExampleRoots`, `output_dir()/cache_dir()`, overrides; no real OS cache. Demos `mediapm_demo`/`mediapm_demo_online` share `ExampleArgs`/`ExampleRoots` (`examples-and-demos.instructions.md`); offline default, `--online` manual, update with behavior. Features `cli,media-tagger` by default; `cli` adds clap, `media-tag-edit` tag deps, `media-tagger` implies it, `proptest` property tests.

## References

`Cargo.toml`; `mediapm-architecture.instructions.md`, `tool-provisioning.instructions.md`, `state-and-versioning.instructions.md`, `temp-and-paths.instructions.md`, `examples-and-demos.instructions.md`.

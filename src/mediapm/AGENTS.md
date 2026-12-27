# `mediapm` crate

Facade over `mediapm-cas` + `mediapm-conductor`: sync, provisioning, materialization.

## Module architecture

| Module | Role |
| --- | --- |
| `config/` | `mediapm.ncl`, defaults, Nickel I/O, versions |
| `state/` | `state.json` version dispatch |
| `auth/` | `auth.json`, `mediapm auth` |
| `service.rs` | `MediaPmService` orchestration |
| `conductor_bridge/` | Integration, reconciliation, generated writes |
| `tools/` | Preset/provider dispatch, workflows |
| `builtins/media_tagger/` | AcoustID, cover art, ffmetadata, MusicBrainz |
| `materializer/` | CAS->filesystem, playlists, ZIP, progress |
| `paths.rs`, `global.rs` | Paths, user cache |
| `sync_report.rs`, `output/` | Reports, CLI formatting/progress |
| `metadata_cache.rs`, `source_metadata.rs` | Metadata cache, ffprobe |
| `error.rs` | `MediaPmError` taxonomy |

## Key types

`MediaPmService<Cas>` (`service.rs`) sync/add-remove/tool lifecycle; `MediaPmPaths` (`paths.rs`); `SyncRequest`/`SyncReport` (`sync_report.rs`); `MaterializeReport` (`materializer/mod.rs`).

## Config documents

| Document | Owner | Purpose |
| --- | --- | --- |
| `mediapm.ncl` | User | Media/hierarchy/tools/runtime (mediapm-owned v18) |
| `mediapm.conductor.ncl` | User | Intent; no reconcile save |
| `mediapm.conductor.generated.ncl` | Machine | Registry/hashes |
| `state.json` | Machine | Files/tool deployments |

Top-level `version` on all; current mediapm document version 18 via Nickel migrations (`config/versions/`). Runtime is split into `runtime.mediapm` (auth/materialization/metadata cache TTL), `runtime.cas`, `runtime.conductor`; no `runtime.tools`. Auth is `runtime.mediapm.auth` (`refresh_expired_login`, `cache_ttl_seconds`); `mediapm_auth_file` lives under `paths`. Paths use `mediapm_*` names plus the shared `conductor_cache_dir`; mediapm rejects `conductor_dir`. Paths: `temp-and-paths.instructions.md`; `save` default `"auto"` (`config/output_types.rs`); see `state-and-versioning.instructions.md`.

Only workspace-scope settings enter workspace documents. User-scope settings use `dirs::config_dir()/mediapm/config.json` (generated when missing, integer `version`), `MEDIAPM_USER_*` env, or `--user-*` flags; names always carry `user_` (workspace names never do), precedence CLI > env > JSON (`config/user_config.rs`).

## CLI overview

`mediapm [global flags] <subcommand>`: `sync`, `tool`, `media`, `hierarchy`, `cas`, `conductor`, `global`, `auth`, `completions`. Flags: CLI arg > `MEDIAPM_*` env > config (`mediapm.ncl`, user `config.json`) > default; defs `mediapm-cli`, dispatch `main.rs`.

## Conductor integration

- Composes CAS+Conductor (root `AGENTS.md`); bridge owns generated doc/state writes under `<mediapm_dir>`; exports Nickel contracts and JSON schemas.
- `media invalidate <media> <step-index>` marks recorded instances, `--undo` clears, `sync --force-rerun` current run only; markers select workflow+step id (`<N.M>/<tool>/<sorted variants>/<description>` via `StepIdAllocator`), shared instances affect same-work media (`conductor_bridge/`, `mediapm-conductor/AGENTS.md`).

## Output retention and rerun

Save policy: `mediapm-architecture.instructions.md`. Tool upgrades keep step identity; invalidate explicitly.

## Managed tool provisioning

- Tool set and identity: `tool-provisioning.instructions.md`. Conductor id, not the tool id, keys the cache.
- Companion deps carry the OS: `build_raw_os_conditional_selector`, not `build_os_conditional_selector`.

## Mediapm builtin: media-tagger

`media-tagger` is a mediapm builtin (media tool, payload = mediapm self-binary), provisioned/keyed/stamped like an external tool and run as `mediapm tool media-tagger --sandbox . ...` (same for `media-tag-edit`). Network/cache is bounded and injectable (`builtins/media_tagger/{mod,musicbrainz,cover_art}.rs`). The tagger resolves track/disc positions from the release payload alone, never from a file's existing tags; `media-tag-edit` canonicalizes tag names per container.

## Cache, materialization, CAS integrity

- Local caches: ffprobe `mediapm/metadata.json` (`mediapm_metadata_cache_ttl_seconds`, 1-day default), tagger `media-tagger/index.json`; `mediapm global tool-cache status|prune`.
- User cache timings (`config/user_config.rs`): entry 604800 is the fallback for every domain, tool content 604800, tool metadata 86400, prune interval 86400 (background only); a new cache type takes the fallback unless a dedicated field is justified.
- Materialization: CAS -> target directly, no staging; remove read-only targets first; skip by recorded bytes and `zip_member` hash/length; fallback order is a notice (`mediapm-architecture.instructions.md`).
- CAS verify triggers and corruption fallback: `mediapm-cas/AGENTS.md`; hash mismatch has no fallback.

## Testing and validation

Fast loop `cargo test-pkg mediapm`/`cargo build-pkg mediapm`; full gates `rust-workflow.instructions.md`. Demos `mediapm_demo`/`mediapm_demo_online` share `ExampleArgs`/`ExampleRoots` (`examples-and-demos.instructions.md`); offline default, `--online` manual. Features `cli,media-tagger` by default; `cli` adds clap, `media-tag-edit` tag deps, `media-tagger` implies it, `proptest` property tests.

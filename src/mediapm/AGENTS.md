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

| Document | Owner | Purpose |
| --- | --- | --- |
| `mediapm.ncl` | User | Media/hierarchy/tools/runtime |
| `mediapm.conductor.ncl` | User | Intent; no reconcile save |
| `mediapm.conductor.generated.ncl` | Machine | Registry/hashes |
| `state.json` | Machine | Files/tool deployments |

Paths: `temp-and-paths.instructions.md`. Top-level `version` on all; active schema v4, v1-v3 via Nickel migrations (`config/versions/`); `save` default `"auto"` (`config/output_types.rs`). See `state-and-versioning.instructions.md`.

## CLI overview

`mediapm [global flags] <subcommand>`: `sync`, `tool`, `media`, `hierarchy`, `cas`, `conductor`, `global`, `auth`, `completions`. Flags: CLI arg > `MEDIAPM_*` env > config > default; defs `mediapm-cli`, dispatch `main.rs`.

## Conductor integration

- Composes CAS+Conductor (root `AGENTS.md`); volatile writes under `<mediapm_dir>`; exports Nickel, not JSON schema. Bridge owns generated doc/state writes.
- `media invalidate <media> <step-index>` marks recorded instances, `--undo` clears, `sync --force-rerun` current run only; markers select workflow+step id, shared instances affect same-work media (`conductor_bridge/`, `mediapm-conductor/AGENTS.md`).

## Output retention and rerun

Save policy: `mediapm-architecture.instructions.md`. Tool upgrades keep step identity; invalidate explicitly.

## Managed tool provisioning

- Tool set and identity: `tool-provisioning.instructions.md`. Conductor id is distinct from the tool id; cache keys use it.
- Companion deps `deps/{mediapm_tool_id}/{os}/{filename}` use `build_raw_os_conditional_selector`, not `build_os_conditional_selector`.

## Mediapm builtin: media-tagger

`media-tagger` is a mediapm builtin (media tool, payload = mediapm self-binary), provisioned/keyed/stamped like an external tool and executed as `mediapm tool media-tagger --sandbox . ...` (same for `media-tag-edit`). Not a conductor builtin. Network/cache is bounded and injectable (`builtins/media_tagger/{mod,musicbrainz,cover_art}.rs`). The tagger resolves track/disc positions from the release payload alone and never reads a file's existing tags for them.

## Cache, materialization, CAS integrity

- Local caches: ffprobe `mediapm/metadata.json` (1-day TTL), tagger `media-tagger/index.json`; `mediapm global tool-cache status|prune`.
- Materialization: CAS -> target directly, no staging; remove read-only targets first; skip by recorded bytes and `zip_member` hash/length; fallback order is a notice (`mediapm-architecture.instructions.md`).
- CAS verify triggers and corruption fallback: `mediapm-cas/AGENTS.md`; hash mismatch has no fallback.

## Testing and validation

Fast loop `cargo test-pkg mediapm`/`cargo build-pkg mediapm`; full gates `rust-workflow.instructions.md`. Demos `mediapm_demo`/`mediapm_demo_online` share `ExampleArgs`/`ExampleRoots` (`examples-and-demos.instructions.md`); offline default, `--online` manual. Features `cli,media-tagger` by default; `cli` adds clap, `media-tag-edit` tag deps, `media-tagger` implies it, `proptest` property tests.

## References

`Cargo.toml`; `mediapm-architecture.instructions.md`, `tool-provisioning.instructions.md`, `state-and-versioning.instructions.md`, `temp-and-paths.instructions.md`, `examples-and-demos.instructions.md`.

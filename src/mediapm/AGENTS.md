# `mediapm` crate

Facade over `mediapm-cas` + `mediapm-conductor`: sync, provisioning, materialization.

## Modules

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
| `paths.rs`, `global.rs` | Paths, user cache/config dirs |
| `sync_report.rs`, `output/` | Reports, CLI formatting/progress |
| `metadata_cache.rs`, `source_metadata.rs` | Metadata cache, ffprobe |
| `error.rs` | `MediaPmError` taxonomy |

## Invariants

- `mediapm.ncl` (user, v21), `mediapm.conductor.ncl` (user intent), `mediapm.conductor.generated.ncl` (machine), `state.json` (machine). Top-level `version` on all.
- Document-config fields use `Value::Raw<T>`/`Value::Resolved<T>` (`mediapm_utils::Value`); omission and explicit values stay distinct. Runtime splits `mediapm`/`cas`/`conductor`; no `runtime.tools`. `save` default `"auto"`.
- User-scope settings: user config dir (`config/user_config.rs`), `MEDIAPM_USER_*`, or `--user-*`; precedence CLI > env > JSON.
- Bridge owns generated doc/state writes under `<mediapm_dir>`. Tool identity/provisioning: `.agents/skills/mediapm-tool-provisioning/SKILL.md`.
- `media-tagger` and `media-tag-edit` are mediapm builtins provisioned through the generic payload fallback chain (local sibling, debug-only existing cargo target candidate when present, exact-version release, debug-only Actions artifact, optional runtime generation only when stubs enabled), run as `mediapm tool ... --sandbox .`.
- Materialization: CAS -> target directly, no staging; skip by recorded bytes and `zip_member` hash/length; fallback is a notice.
- Tests: fast loop `cargo test-pkg mediapm`; full gates CI-owned. Demos: `mediapm_demo`/`mediapm_demo_online`.

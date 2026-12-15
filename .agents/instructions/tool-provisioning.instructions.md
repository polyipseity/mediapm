---
description: "Use for tool sync, provisioning, dispatch, cache/HTTP, tagger credentials."
name: "Tool provisioning"
applyTo: "src/mediapm/src/conductor_bridge/sync/**/*.rs, src/mediapm/src/conductor_bridge/documents.rs, src/mediapm/src/tools/provider/**/*.rs, src/mediapm/src/tools/preset/**/*.rs, src/mediapm/src/tools/workflows/**/*.rs, src/mediapm/src/config/mod.rs, src/mediapm/src/env_registry.rs, src/mediapm/src/auth/**/*.rs, src/mediapm/src/builtins/media_tagger/gate.rs, src/mediapm-conductor/src/tools/provider/**/*.rs, src/mediapm-conductor/src/tools/preset/**/*.rs, src/mediapm-conductor/src/http/**/*.rs, src/mediapm-conductor-builtins/import/src/lib.rs"
---

# Tool provisioning

## Tool terms

- **Media tool**: `mediapm.ncl` `tools` entry/config surface (`ffmpeg`,`yt-dlp`,`deno`,`rsgain`,`sd`,`import`,`media-tagger`,`media-tag-edit`).
- **Conductor tool**: generated-doc entry. Builtin: `kind=builtin`, keyed by `builtin_id` (`import@v1`/`archive@v1`/`echo@v1`/`export@v1`/`fs@v1`), no payload. Executable: `kind=executable`, keyed `mediapm.tools.<media tool id>@blake3:<hash>`, CAS payload. Never key state by plain id.
- **Mediapm builtin**: media tool whose payload is the mediapm binary (`media-tagger`,`media-tag-edit`); not a conductor builtin. Same as external except payload source.
- **Mediapm conductor tool**: conductor-implemented tool (`import@v1` etc.); its media tool entry configures it, never executable.

## Coordinator flow

- `reconcile_desired_tools()` (`sync/mod.rs`): load doc, apply builtin defaults, resolve, provision via dependency-aware bounded pool (per-edge waits), rewrite generated doc, write env/state, prune. See `sync/pool`, `sync/lifecycle.rs`, `documents.rs`.
- First `ProvisionFailure` aborts, cancels, writes nothing (no apply, `state.json`, `conductor.generated.ncl`); warnings non-fatal; `finish_overall_bar()` reflects them. Skip: newest record + hash match + workspace map, full `ToolRegistryEntry` in `report.tool_records`, one Resolved/Skip entry per tool, `resolved_field_backfills` = provenance.
- `recheck_seconds`: `always` resolve; `never` reuse matching record without upstream (info notice if none); `N` until N s old; independent of metadata TTL, including payload-free builtins.
- `find_active_tool_spec(doc, deployments, tool_name)` sole resolver; `ToolDeployments` from `state.json`: newest `deployed_at` wins, key from `content_map_hash`, non-empty-map preference fallback only without deployment record. Updates clear superseded siblings' maps: one non-empty map per tool; no inline name-match loops.
- Live set from generated doc at each use (`live_tool_specs`, run's ids); prune stale `"{name}@{old_hash}"` keys/dirs via `retain_only_tool_dirs` on conductor ids. `logical_tool_requires_sync` uses sync's `runtime_storage_overrides.cache_root_override` + metadata handle.

## Identity and composite version

- `content_map_hash(&content_map)` (`serde_json::to_string` -> blake3 hex) sole hash for keys and skip.
- `content_map ⊆ external_data` enforced on NCL encode/decode; hashes in `generated_doc.external_data`.
- `canonical_version` exact equality, persisted composite = version + SameStep segments (direct-only/non-transitive). `compute_composite_canonical_version()` (`sync/mod.rs`) sole compute/compare/store source (skip, resolved/no-payload, `logical_tool_requires_sync`).
- Same-step deps inlined under `deps/<mediapm_tool_id>/...` before `content_map_hash`; inlined `deps/` skipped by generated dotenv vars.
- Dual write: `state.json` always (audit), `conductor.generated.ncl` only on byte/hash change (`write_bytes_if_changed`); state-only churn expected.

## 3-phase provisioning

- `PreResolveOutcome::Resolved`/`Skip`; `provision_entry` (`sync/mod.rs`) wraps `fetch_and_import_tool_payload` (`sync/provision.rs`) with pre-resolve, errors, progress; entries parallel via `buffer_unordered`.
- Phases: resolve bar (lookup count, cached/skipped suffix) -> ranged-GET prefetch (best effort, silent, fills size) -> fetch (conductor provider, concurrent, deterministic order, monotone counter) -> process (unpack-and-pack/CAS import, os-conditional selector, per-source bars).
- Pool: `TaskPool` (`src/mediapm-conductor/src/task_pool.rs`) carries the run's cancellation token and CPU parallelism; `spawn_io` futures all start unless `MEDIAPM_TOOL_PROVISION_CONCURRENCY`/`MEDIAPM_SOURCE_FETCH_CONCURRENCY` cap them, `spawn_cpu` closures share one host-sized blocking pool. Archive packing runs through `spawn_cpu` with the source bytes owned (`Bytes`) and a `PackControl` carrying the pool's shared cancellation flag, so several archive sources pack at once instead of one inline poll running a whole archive. Cancellation is checked per source, member, and 64 KiB chunk; a cancelled run writes no payload member and no CAS object.
- Archive limits: ZIP members decode in parallel (independent archive views, byte-bounded look-ahead, one ordered writer); tar.gz/tar.xz keep one sequential decoder (the gzip/xz stream is never split) and pipeline member preparation to workers under the same byte bound and ordered sink, streaming a member past the bound at its turn. ZIP decoders and tar preparation workers share one process-wide `ArchiveWorkerSlots` gate, so overlapping archives stay at host width instead of sources x cores threads.
- Bars from conductor callbacks, on demand, coordinator-owned, error-finish tracked; empty sources `Ok(None)`, no bars beyond resolve.
- Payload: content map, os exec paths, human/canonical version, provenance; provision cache keyed by conductor id.

## Provider dispatch

- `resolve_tool_fetch(tool_id, metadata_cache)` returns `(ResolvedToolFetch, ResolvedToolMetadata)`; `MetadataCacheTracker` auto-counts lookups; `resolve_latest_github_tag` cache-first, never touches TTL.
- Source descriptors live in each crate's `tools/provider/`, presets in the matching `tools/preset/`. Mediapm providers carry per-OS source URLs for the five fetched tools with presets (`ffmpeg`, `yt-dlp`, `deno`, `rsgain`, `sd`); `import.rs` and `media_tagger.rs` answer under their own tool ids with empty source lists (a conductor builtin and a self-binary payload). Every `Fetch` provider sets `size_hint_bytes` to an approximate upper bound, giving a stable initial total when HEAD probing fails; builtin providers declare no sources and no size hint (guard `builtin_providers_have_no_sources`).
- OS-conditional selectors: `build_os_conditional_selector` prepends `{os}/` to a flat binary name; `build_raw_os_conditional_selector` passes an already-qualified path as-is. Companion dep keys `deps/{tool_id}/{os}/{filename}` (dual-arch adds `{arch}`) already carry the OS, so they use the raw selector or the OS is double-prefixed.
- `process_tool_sources` content-map keys: one source is flat (`{os}/` archives, `{os}/{filename}` binaries), two (ffmpeg macOS arches) are arch-segmented (`{os}/{arch}/`), and same-OS same-arch duplicates are rejected. `os_exec_paths` stays os-keyed, a dual-arch slot recording the host-arch path as `{arch}/`. Every key is OS-slot prefixed except the payload root `README.md`, the hashed asset table the generated dotenv skips. Per-source `ArchiveLayout` sets `strip_components` (archives only) and `ExecutableName` (upstream or tool id).
- Counting/progress: `workflow-runtime.instructions.md`. SI prefixes are 1000-based (`format_count`/`format_rate`).
- Resolve versions/layouts (no pins except stable permalinks/repo URLs/arch-label maps); degrade on unreadable index/assets if shorter chain exists; fetch derivations match resolve (macOS leg probe/URL). Format from bytes (`xz`/`zip`/`gzip`), URL fallback only; unrecognized declared archive stays on extraction path, fails loudly.
- Canonical version: GitHub releases resolved commit hash; ffmpeg `"{autobuild_tag}+{macos_leg_version}"` rewritten from served URL (`canonical_version_after_fetch`); media-tagger build-time git hash. Provenance `Option<String>` (`None` null, never `""`), informational only.
- `None` WHY (inline `// WHY:` in dispatch arm + module doc): ffmpeg `resolved_version`/`resolved_vcs_hash` because mixed FFmpeg-Builds + martin-riedl + jellyfin sources have no single meaningful version/hash; media-tagger/media-tag-edit `resolved_tag` is `None` (no upstream release to tag).
- ffmpeg Windows/Linux FFmpeg-Builds autobuild assets + alias fallback; macOS martin-riedl -> jellyfin (dual arch, arch keys, GET+Range probe, URL-time labels, member from index/pointer files). GitHub assets skip checksum probe on github.com/objects.githubusercontent.com; others probed. media-tagger/media-tag-edit: self-binary CAS payload; `import` configures conductor builtin `import@v1` (no payload).

## Preset dispatch and workflows

- `apply_preset(tool_name, content_map, os_exec_paths, slot_limits)` dispatches case-insensitively to `tools/preset/` -> `ToolSpec`/`ToolRuntime`. Policy only in `ToolSpec.runtime`; `ToolDefinition` derives runtime from it, so presets cannot hide policy from generated doc. Unknown tool panics; call only after provisioning. Workflows in `tools/workflows/`.
- Mediapm presets build `(ToolSpec, ToolRuntime)` per tool; fetched-tool presets delegate to `workflows::*::build_*_spec()`, and `media_tagger.rs` delegates to `workflows::media_tagger::build_media_tagger_spec()` and declares the gated cross-step dependency. Conductor presets expose `apply()` per file for `sd`, `echo`, `archive`, `export`, `fs`, `import`.
- Templates `${...}` only (`${context.os == ...}`, `${inputs.<key>}`, `${env.<VAR>}`); no `{tool_dir}`/`{os}`. Content-map keys payload-relative. Capture shape resolver-owned: kind from variant, subtitle selection scopes token for file/folder captures, zip binding only where declared, invalid combos `MPM-E011`.
- Deps from per-preset `DependencyTypes` (`tools/dependency.rs`), explicit/direct-only; keep impure flags, concurrency/retry defaults; refs `${step_output...}`/`${external_data.<hash>}` declared in plan external data.

## Tool requirements

- `ToolRequirement` (config/mod.rs): `version_spec` (`ConfigVersionSpec`: `Latest`/`Inherit`/`Exact{vcs_hash?,version?,tag?}`), flattened `dependencies: BTreeMap<String, ConfigVersionSpec>`, recheck/slot fields, staging per code. `Inherit` resolves at boundaries to internal `VersionSpec` (never serialized); no `.deps` wrapper/user dep type.
- Normalization keeps entries with set `version_spec`; dependency `Inherit` resolves at provision time; roles from preset `known_dependency_type()`. `spec_matches_entry`: `Latest` = re-resolve (`false`), `Exact` = exact match on specified fields, stored `None` = never.

## Cache and HTTP

- User cache (`default_mediapm_user_download_cache_root()` / `<os-cache-dir>/mediapm/cache/`) tiers: content `tools.json` (7d last-use, bytes by URI + resolved identity), metadata `tool_metadata.json` (1d creation TTL, never touch), provision (24h last-use, extracted binaries in workspace tools dir). Workspace `<runtime_root>/tools/` and user cache never interchangeable.
- `OnceLock` clients: conductor async (30s connect, 30 min request, shared UA, no-redirect), import blocking (`fetch`, 60s/60s); `MEDIAPM_HTTP_TIMEOUT_SECONDS` min 30s. Call sites keep the HTTP policy docstring.
- Per-host gate: one process-wide `mediapm_utils::http_gate::HostGate` shared by every HTTP client (async and blocking), keyed by `host:port` taken from the URL's host plus explicit or scheme-default port. `MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST` sets the limit (positive integer, default 4; zero or invalid falls back to 4), read once per process. A permit is held for the response body's lifetime, so a streamed body keeps its slot until the stream is dropped. `send_gated` in `mediapm-conductor/src/http/` is the send entry point; it follows redirects hop by hop so each hop re-acquires against the host serving it.
- `mediapm-conductor/src/http/` self-contained: no `use crate::`, no `ConductorError`, copy + Cargo.toml extractable (with `http_gate`), errors mapped at call sites, `build.rs` enforces; MediaPM/tagger use shared client.

## Credentials and login gates

- `resolve_gate` (`src/mediapm/src/builtins/media_tagger/gate.rs`) at point of need: `Need::None` or disabled `enable_logged_in_features_<service>` never reads auth state; wanted field under disabled flag dropped with info log; required need under disabled flag errors regardless of login; enabled + wanted/required need + no login errors. No startup precheck/unauthenticated fallback.
- Credentials only via hidden prompts on `mediapm auth login <musicbrainz|acoustid|github>` into `<workspace>/.mediapm/auth.json` (`--auth-file`/`MEDIAPM_AUTH_FILE` override, relative to the `mediapm.ncl` parent); `mediapm auth status` reports all. No `ACOUSTID_API_KEY`/MusicBrainz OAuth env fallback; missing hard-errors naming login + MusicBrainz URL, never silent no-op. `--offline` skips validation/revocation; AcoustID/GitHub logout cannot revoke. MusicBrainz callback: `--callback-port`/`MEDIAPM_MUSICBRAINZ_CALLBACK_PORT` (flag>env>default 49311), MusicBrainz-only. `MEDIAPM_ACOUSTID_BASE` debug-only, per-call, release-ignored; canonical endpoint in `auth::acoustid` needs no `media-tagger`.

## Conductor instance-key switches

Five boolean-only switches (never secret bytes): `MEDIAPM_CONDUCTOR_` + `USE_INSTANCE_KEY_SECRET` / `NO_USE_INSTANCE_KEY_SECRET` / `REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT` / `FORCE_GENERATE_INSTANCE_KEY_SECRET` / `FORCE_DISABLE_INSTANCE_KEY_SECRET`. Use pair + config combine restrictively; semantics in `src/mediapm-conductor/AGENTS.md`.

## Testing and pointers

Hermetic tests only (`temp-and-paths.instructions.md`); cover skip/full provisioning, skip tests seed generated-doc/state. Pointers: `src/mediapm-conductor/src/provision/`, `src/mediapm/src/tools/dependency.rs`.

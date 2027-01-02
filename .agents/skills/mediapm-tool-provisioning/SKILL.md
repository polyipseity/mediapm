---
name: mediapm-tool-provisioning
description: Use when changing tool sync/provisioning, tool identity/composite versions, provider/preset dispatch, tool requirements, cache/HTTP, credentials/login gates, or instance-key switches in mediapm.
---

# Tool provisioning

## Flow and identity

- `reconcile_desired_tools_until()` (`sync/mod.rs`): load doc, apply builtin defaults, resolve, provision via dependency-aware bounded pool, rewrite generated doc, write env/state, prune.
- First `ProvisionFailure` aborts/cancels/writes nothing; warnings non-fatal. Skip requires newest record + hash match + workspace map.
- `recheck_seconds`: `always` resolve; `never` reuse matching record without upstream; `N` until N s old.
- `find_active_tool_spec` is the sole resolver. `ToolDeployments` key from `content_map_hash`; updates clear superseded siblings' maps.
- `content_map_hash(&content_map)` (`serde_json` -> blake3 hex) is the sole hash/key/skip identity. `content_map ⊆ external_data` enforced on NCL encode/decode.
- `compute_composite_canonical_version()` (`sync/mod.rs`) is the sole composite version source (version + direct SameStep segments). Same-step deps inlined under `deps/<mediapm_tool_id>/...` before hash.
- Dual write: `state.json` always, `conductor.generated.ncl` only on byte/hash change. Empty `content_map` is a real identity (hash of empty map).

## 3-phase provisioning

- Phases: resolve bar -> ranged-GET prefetch (best effort) -> fetch (concurrent, deterministic order) -> process (unpack-and-pack/CAS import, os-conditional selector, per-source bars).
- `TaskPool` (`task_pool.rs`): cancellation/CPU parallelism; `spawn_io` starts all unless `MEDIAPM_TOOL_PROVISION_CONCURRENCY`/`MEDIAPM_SOURCE_FETCH_CONCURRENCY` cap; `spawn_cpu` shares one host-sized blocking pool.
- Prefetch probes may overlap under configured `TaskPool` concurrency (one request per lookup, same timeout/degradation/cache semantics, deterministic result order); never bypass `http_gate` 4-per-host cap or add concurrency knobs.
- Archive packing uses `spawn_cpu` (`Bytes`+`PackControl`); cancellation checked per source/member/64 KiB chunk. ZIP members decode in parallel (byte-bounded look-ahead, one ordered writer); tar.gz/tar.xz sequential decode. ZIP/tar prep share one process-wide `ArchiveWorkerSlots` gate (host width).

## Provider/preset dispatch

- `resolve_tool_fetch` returns `(ResolvedToolFetch, ResolvedToolMetadata)`; `MetadataCacheTracker` auto-counts lookups.
- Fetched providers (`ffmpeg`,`yt-dlp`,`deno`,`rsgain`,`sd`) carry per-OS URLs. Selectors: `build_os_conditional_selector` prepends `{os}/`; `build_raw_os_conditional_selector` passes qualified path as-is.
- Resolve versions/layouts (no pins except stable permalinks/repo URLs/arch-label maps); degrade when index/assets unreadable. Format from bytes (`xz`/`zip`/`gzip`).
- ffmpeg: autobuild + alias fallback; macOS martin-riedl -> jellyfin (dual arch). Independent lookups may overlap under `TaskPool` concurrency (same constraints as prefetch). media-tagger/media-tag-edit: generic fallback chain (local sibling, exact `v{CARGO_PKG_VERSION}` release, debug-only Actions artifact, optional generation), CAS payload; `import` configures `import@v1`.
- `apply_preset(...)` dispatches to `tools/preset/` -> `ToolSpec`/`ToolRuntime`; policy lives only in `ToolSpec.runtime`; unknown tool panics.

## Cache and HTTP

- User cache (`default_mediapm_user_download_cache_root()`): content `tools.json` (7d), metadata `tool_metadata.json` (1d), provision workspace tools dir (`lifecycle.provisioned_tool_ttl_seconds`, 24h default). Workspace and user cache roots never interchangeable.
- HTTP: conductor async (30s connect, 30 min request); import blocking (60s/60s); `MEDIAPM_HTTP_TIMEOUT_SECONDS` min 30s. Per-host `HostGate` (`mediapm_utils::http_gate`), keyed `host:port`; `MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST` (default 4, zero/invalid->4) read once. Permit spans body lifetime; `send_gated` follows redirects hop by hop.

## Credentials and login gates

- `resolve_gate` (`builtins/media_tagger/gate.rs`): `Need::None` or disabled `enable_logged_in_features_<service>` never reads auth state. No startup precheck/unauthenticated fallback.
- Credentials only via hidden prompts on `mediapm auth login <musicbrainz|acoustid|github>` into `<workspace>/.mediapm/auth.json` (`--auth-file`/`MEDIAPM_AUTH_FILE`); no API-key/OAuth env fallback. Missing hard-errors naming login + URL.
- MusicBrainz OAuth loopback (`--oauth-callback-port`/`MEDIAPM_OAUTH_CALLBACK_PORT`), AcoustID keys, GitHub PAT. `--offline` skips validation/revocation. `MEDIAPM_ACOUSTID_BASE` debug-only, per-call, release-ignored.

## Conductor instance-key switches

Boolean-only (never secret bytes): `MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET`, `..._NO_USE_INSTANCE_KEY_SECRET`, `..._REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT`, `..._FORCE_GENERATE_INSTANCE_KEY_SECRET`, `..._FORCE_DISABLE_INSTANCE_KEY_SECRET`. Combine restrictively; semantics in `src/mediapm-conductor/AGENTS.md`.

## Media-tagger

- Source: `src/mediapm/src/builtins/media_tagger/{gate,resolve,mod,musicbrainz,cover_art}.rs`. Reserved ids in `builtins::tool_types::mediapm_builtin_tool_ids()`.
- Required: media title, >=1 media identifier, >=1 source (file hash -> AcoustID -> `recording_id` -> `release_id`). Gate first, then field order, then resolve. AcoustID single call (no retry); read-fail permanent.
- Workflow `media_tagger_identify` must expose every resolver env/arg (incl. `MEDIAPM_CACHE_DIR`, MusicBrainz identity/contact). `--offline` quick-start-only.

## Testing

Hermetic tests only (`temp-and-paths.instructions.md`); skip tests seed generated-doc/state. Pointers: `src/mediapm-conductor/src/provision/`, `src/mediapm/src/tools/dependency.rs`.

---
name: mediapm-tool-provisioning
description: Use when changing tool sync/provisioning, tool identity/composite versions, provider/preset dispatch, tool requirements, cache/HTTP, credentials/login gates, or instance-key switches in mediapm.
---

# Tool provisioning

## Coordinator flow

- `reconcile_desired_tools_until()` (`sync/mod.rs`): load doc, apply builtin defaults, resolve, provision via dependency-aware bounded pool, rewrite generated doc, write env/state, prune.
- First `ProvisionFailure` aborts/cancels/writes nothing; warnings non-fatal. Skip requires newest record + hash match + workspace map.
- `recheck_seconds`: `always` resolve; `never` reuse matching record without upstream (info notice if none); `N` until N s old; independent of metadata TTL.
- `find_active_tool_spec` is the sole resolver; `ToolDeployments` from `state.json` (newest `deployed_at`, key from `content_map_hash`). Updates clear superseded siblings' maps (one non-empty map per tool).
- Live set from generated doc at each use; prune stale `"{name}@{old_hash}"` keys/dirs via `retain_only_tool_dirs`. `logical_tool_requires_sync` uses sync cache-root override + metadata handle.

## Identity and composite version

- `content_map_hash(&content_map)` (`serde_json::to_string` -> blake3 hex) sole hash for keys and skip.
- `content_map ⊆ external_data` enforced on NCL encode/decode; hashes in `generated_doc.external_data`.
- `canonical_version` exact equality, persisted composite = version + SameStep segments (direct-only/non-transitive). `compute_composite_canonical_version()` (`sync/mod.rs`) sole compute/compare/store source (skip, resolved/no-payload, `logical_tool_requires_sync`).
- Same-step deps inlined under `deps/<mediapm_tool_id>/...` before `content_map_hash`; generated dotenv vars skip inlined `deps/`.
- Dual write: `state.json` always, `conductor.generated.ncl` only on byte/hash change (`write_bytes_if_changed`).
- Content-hash identity: tool key and skip identity derive from the resolved content map (`blake3:...`), so metadata/config/env changes stay out of provisioning identity. Every external-data id is bound to the payload: a generated-doc entry must carry a matching `content_map` and its hash as `external_data`, and instance keys read the hashes.
- Empty `content_map`: a `mediapm`-origin tool is a build/deploy tool whose artifact mediapm materializes on disk, but the conductor never executes that tool and no workflow step reads its deployment content as CAS bytes. The key, the CAS reference, and the inlined dependency identity come from `content_map_hash`, so `content_map: {}` is a real identity (the hash of the empty map), not "no identity" and not "skip this tool." `state.json` is allowed to hold it for a tool whose artifact was never staged into CAS.
- Content address owns origin: a content hash is the CAS payload. The provider name and the release identity live only in the registry record that names the artifact, not in the CAS object.

## 3-phase provisioning

- `PreResolveOutcome::Resolved`/`Skip`; `provision_entry` wraps `fetch_and_import_tool_payload` with pre-resolve, errors, progress; entries parallel via `buffer_unordered`.
- Phases: resolve bar (lookup count, cached/skipped suffix) -> ranged-GET prefetch (best effort, silent, fills size) -> fetch (conductor provider, concurrent, deterministic order, monotone counter) -> process (unpack-and-pack/CAS import, os-conditional selector, per-source bars). Prefetch probes are independent and may overlap under configured `TaskPool` concurrency (one request per lookup, existing timeout/degradation/cache semantics, deterministic result order); never bypass `http_gate` 4-per-host cap or add concurrency knobs.
- Pool: `TaskPool` (`task_pool.rs`) carries cancellation/CPU parallelism; `spawn_io` starts all unless `MEDIAPM_TOOL_PROVISION_CONCURRENCY`/`MEDIAPM_SOURCE_FETCH_CONCURRENCY` cap, `spawn_cpu` shares one host-sized blocking pool. Archive packing uses `spawn_cpu` with `Bytes`+`PackControl`; cancellation checked per source/member/64 KiB chunk and cancelled runs write nothing.
- Archive limits: ZIP members decode in parallel (independent views, byte-bounded look-ahead, one ordered writer); tar.gz/tar.xz keep one sequential decoder and pipeline prep under same bound/ordered sink. ZIP/tar prep share one process-wide `ArchiveWorkerSlots` gate (host width).
- Bars from conductor callbacks, coordinator-owned, error-finish tracked; empty sources `Ok(None)`, no bars beyond resolve.
- Payload: content map, os exec paths, human/canonical version, provenance; provision cache: conductor id.

## Provider dispatch

- `resolve_tool_fetch` returns `(ResolvedToolFetch, ResolvedToolMetadata)`; `MetadataCacheTracker` auto-counts lookups; `resolve_latest_github_tag` cache-first.
- Fetched providers (`ffmpeg`,`yt-dlp`,`deno`,`rsgain`,`sd`) carry per-OS URLs; `import.rs`/`media_tagger.rs` no sources. `Fetch` providers set `size_hint_bytes`; builtins none.
- Selectors: `build_os_conditional_selector` prepends `{os}/`; `build_raw_os_conditional_selector` passes qualified path as-is. `process_tool_sources` keys are OS-slot prefixed (except root `README.md`); dual-arch ffmpeg macOS uses `{os}/{arch}/`.
- Resolve versions/layouts (no pins except stable permalinks/repo URLs/arch-label maps); degrade to shorter chain when index/assets unreadable. Format from bytes (`xz`/`zip`/`gzip`), URL fallback only; unrecognized declared archive fails loudly.
- Canonical version: GitHub release commit hash; ffmpeg `"{autobuild_tag}+{macos_leg_version}"` rewritten from served URL; media-tagger build-time git hash. Provenance `Option<String>` (`None` null), informational only.
- `None` WHY (inline+module doc): ffmpeg `resolved_version`/`resolved_vcs_hash` (mixed sources); media-tagger/media-tag-edit `resolved_tag` (no upstream release).
- ffmpeg: autobuild assets + alias fallback; macOS martin-riedl -> jellyfin (dual arch, GET+Range probe). Independent lookups may overlap under configured `TaskPool` concurrency: jellyfin index before pointer reads, tag before asset list, tag and jellyfin fallback independent; one request per lookup, same timeout/degradation/cache/AND semantics, deterministic order, no `http_gate` bypass/no new knobs. media-tagger/media-tag-edit: self-binary CAS payload; `import` configures `import@v1`.

## Preset dispatch and workflows

- `apply_preset(...)` dispatches to `tools/preset/` -> `ToolSpec`/`ToolRuntime`. Policy lives only in `ToolSpec.runtime`; `ToolDefinition` derives runtime. Unknown tool panics.
- Mediapm presets build `(ToolSpec, ToolRuntime)`; fetched-tool presets delegate to `workflows::*::build_*_spec()`, `media_tagger.rs` to `workflows::media_tagger::build_media_tagger_spec()`. Conductor presets expose `apply()` for `sd`,`echo`,`archive`,`export`,`fs`,`import`.
- Templates `${...}` only (`${context.os == ...}`, `${inputs.<key>}`, `${env.<VAR>}`); no `{tool_dir}`/`{os}`. Capture shape resolver-owned; invalid combos `MPM-E011`. Deps from per-preset `DependencyTypes` (`tools/dependency.rs`), explicit/direct-only; keep purity, concurrency, and retry defaults; refs `${step_output...}`/`${external_data.<hash>}` declared in plan external data.

## Tool requirements

- `ToolRequirement` (config/mod.rs): `version_spec` (`Latest`/`Inherit`/`Exact{vcs_hash?,version?,tag?}`), flattened `dependencies`, recheck/slot fields. `Inherit` resolves at boundaries to internal `VersionSpec` (never serialized); no `.deps` wrapper.
- Normalization keeps entries with set `version_spec`; dependency `Inherit` resolves at provision time; roles from preset `known_dependency_type()`. `spec_matches_entry`: `Latest` = re-resolve, `Exact` = exact match on specified fields.

## Cache and HTTP

- User cache (`default_mediapm_user_download_cache_root()`): content `tools.json` (7d last-use, bytes by URI+identity), metadata `tool_metadata.json` (1d creation TTL), provision (`lifecycle.provisioned_tool_ttl_seconds`, 24h default, workspace tools dir). Workspace and user cache roots never interchangeable.
- `OnceLock` clients: conductor async (30s connect, 30 min request, shared UA, no-redirect), import blocking (`fetch`, 60s/60s); `MEDIAPM_HTTP_TIMEOUT_SECONDS` min 30s. Call sites keep the HTTP policy docstring.
- Per-host gate: one process-wide `HostGate` (`mediapm_utils::http_gate`) per async/blocking client, keyed `host:port`; `MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST` (default 4, zero/invalid->4) read once. Permit spans body lifetime; `send_gated` follows redirects hop by hop.
- `mediapm-conductor/src/http/` self-contained (no `use crate::`/`ConductorError`, extractable with `http_gate`); errors mapped at call sites, `build.rs` enforces.

## Credentials and login gates

- `resolve_gate` (`builtins/media_tagger/gate.rs`) at point of need: `Need::None` or disabled `enable_logged_in_features_<service>` never reads auth state (wanted field dropped with info log; required errors). Enabled wanted/required with no login errors. No startup precheck/unauthenticated fallback.
- Credentials only via hidden prompts on `mediapm auth login <musicbrainz|acoustid|github>` into `<workspace>/.mediapm/auth.json` (`--auth-file`/`MEDIAPM_AUTH_FILE`, relative to `mediapm.ncl` parent); `mediapm auth status` reports all. No API-key/OAuth env fallback; missing hard-errors naming login + MusicBrainz URL. `--offline` skips validation/revocation; AcoustID/GitHub logout cannot revoke. Flows: MusicBrainz OAuth loopback (`--oauth-callback-port`/`MEDIAPM_OAUTH_CALLBACK_PORT`, flag>env>ephemeral 0), AcoustID keys, GitHub PAT. `MEDIAPM_ACOUSTID_BASE` debug-only, per-call, release-ignored.

## Conductor instance-key switches

Five boolean-only switches (never secret bytes): `MEDIAPM_CONDUCTOR_` + `USE_INSTANCE_KEY_SECRET` / `NO_USE_INSTANCE_KEY_SECRET` / `REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT` / `FORCE_GENERATE_INSTANCE_KEY_SECRET` / `FORCE_DISABLE_INSTANCE_KEY_SECRET`. Combine restrictively; semantics in `src/mediapm-conductor/AGENTS.md`.

## Mediapm builtin: media-tagger

- `src/mediapm/src/builtins/media_tagger/`: `gate.rs` (gate failure rendering + `resolve_gate()`), `resolve.rs` (precedence/timeout/env/cache inputs), `mod.rs` (self-binary invocation, offline retention, CAS commits). `builtins::tool_types::mediapm_builtin_tool_ids()` owns reserved ids and `is_mediapm_managed_builtin_tool_id()`.
- Required fields: media title, ≥1 media identifier, ≥1 source (deterministic: file hash -> AcoustID -> `recording_id` -> `release_id`). `resolve.rs::ToolInvocationConfig` is the internal input, built by `resolve()`; gate first, then field order, then resolve. AcoustID is one of several source resolvers.
- Linux image-only path raises to explicit full execution (no downgrade); omitted cache `Missing` => `Resolved`; tool-cache metadata pre-read/`OnceLock`; no `worktree_base`; audio extracted in parent and a scratch root holds debug sidecar + extracted file (bounded; removed on normal return).
- Workflow `media_tagger_identify` must expose every resolver env and arg (incl. `MEDIAPM_CACHE_DIR`, MusicBrainz identity/contact). Quick start `--offline` is quick-start-only.
- Candidate: score, explicit `input_hashes`, `source_hashes`/`source_published_at` (`fingerprint_match` content fallback), `recording_release_date`; embeds every metadata field. Precedence: cover+image first, tie-breakers on candidates with final content.
- Resolver: `content_obtain_score` floor 0.60; AcoustID single call (no retry). Read-fail = permanent for the file.
- Final `content_hashes` covers all published output kinds + metadata cache; merge publish replaces key.

## Testing and pointers

Hermetic tests only (`.agents/instructions/temp-and-paths.instructions.md`); cover skip/full provisioning, skip tests seed generated-doc/state. Pointers: `src/mediapm-conductor/src/provision/`, `src/mediapm/src/tools/dependency.rs`.

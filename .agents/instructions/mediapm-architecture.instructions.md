---
description: "Use for mediapm Rust architecture and storage contracts."
name: "mediapm Architecture and Invariants"
applyTo: "src/**/*.rs"
---

# mediapm architecture and invariants

## Cross-crate principles

- Deterministic, auditable state transitions; planning separate from side effects. Pure core (planning/diffing/key derivation), imperative shell (fs/process/network) at boundaries.
- Incremental, explicit content-addressed keys. Tokio + `async-trait`; `ractor` typed messages.
- Strong enums/newtypes; `Option` resolved at config boundaries via serde defaults (not domain code); defaults in `config/defaults.rs`. Deterministic `serde`/`serde_json` for content-addressed data.

## Identity and storage

- Identity = URI (`canonical_uri`); BLAKE3 at `.mediapm/store/blobs/v1/blake3/<0..2>/<2..4>/<4..>`.
- CAS objects immutable/read-only: `FileSystemBlobStore` sets mode on commit (`atomic_write`/`write_from_reader`/`write_stream`), restores missing mode on skip, clears read-only before Windows delete; hardlinks inherit mode.
- No per-media sidecar: `ManagedFileRecord`s in `.mediapm/state.json` + conductor instance outputs; library sidecars only tool-written (yt-dlp).
- `media` keys: `validate_media_id(s)` reject empty/control/whitespace/separator/reserved/`.`/`..` (no sanitize; platform-independent `is_rejected_char`). Load + Nickel schema judge no `media` key.
- Explicit integer versions, sequential migrations; `MEDIAPM_DOCUMENT_VERSION`/`MEDIAPM_STATE_VERSION` in `config/defaults.rs`.

## Link materialization

- `materialization_preference_order` (default hardlink,symlink,reflink,copy) from `SyncSharedState`.
- Fallback = notice (`MaterializeReport.notices`, path+method, sync warnings/CLI `Δ`, exit `3`), never error/silence; no method succeeding is error. Direct CAS->target (validate, clear read-only, write; no staging/rename). Skip by content: store hash/length, `zip_member` hash/length.
- NFD: reject non-NFD user components (`check_nfd_source`/`validate_hierarchy_path_component`); normalize resolved components after interpolation before workers; reject `.`/`..`/unrewritten separators; sanitize `rename_files` replacements. Playlist paths use `/` (XSPF/WPL/ASX URI refs).

## Output save policy

- `save` = `"auto"`(default)|bool|`"full"`; `resolve_variant_save` -> conductor `SaveMode`.
- `auto` -> `"full"` hierarchy-materialized, `true` final/impure step, else `false`; materialized wins. `AutoSaveContext` from `hierarchy_consumed_variants`; materialized `false` refused at plan build as `MPM-E010`.
- Mode = retention, not production. `"full"` may record empty object as only permitted CAS base; missing bytes fatal exit-1, unproduced variants counted misses.

## Cache policy and downloads

No entry-count cap. Tool caches clock-expire; materializer records (`<runtime>/cache/mediapm/materialization.json`) expire on change, with current-run confirmations only. User cache `<os-cache-dir>/mediapm/cache/` evicts after 7d, workspace `<mediapm_dir>/tools/` after 24h. Download and CAS-import on all OSes; never host-filter.

## Tag/image and tool identity contracts

- **Tag/image:** one `TagKey` per emitted global tag, one `ImageType` per embeddable type; exhaustive enum match + `ALL`-subset test. `write_tags`(global)/`write_images`(embedded+`coverart_*`): `all`|`all,-name`|`name,name`; unknown/empty reject; default `all`. `delete_tags`(global)/`delete_stream_tags`(per-track): names|`all` (no `-name`); default empty; delete before write. Scopes never overlap. Defaults: code constants only; tool-spec `default_inputs` derived.
- **Tool identity:** conductor tool = builtin `name@vN` or non-builtin (any name). Every mediapm entry is non-builtin in reserved `mediapm.tools.*`, incl. mediapm builtins as payload (`mediapm builtin <id>`). Conductor id `mediapm.tools.<id>@<content_map_hash>`; mediapm logical id never in conductor docs. Payload no store (declared inputs/outputs); progress=framed stdout. Deployments all kept: active has `content_map`, superseded empty (cached refs); only active creates new instances. Per conductor step (mediapm step=many): assume old id, recompute config, ask conductor exported reuse predicate (instance+outputs+not invalidated); must run->pin active, may reuse->keep old. Conductor resolves exact key only. `--repin-tools` repins all; `media invalidate`/`--undo` marks/clears one instance. Tool upgrade alone rewrites nothing. Conductor knows none; invariant enforced by generated config.

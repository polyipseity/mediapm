---
description: "Use for mediapm Rust architecture and storage contracts."
name: "mediapm Architecture and Invariants"
applyTo: "src/**/*.rs"
---

# mediapm architecture

## Cross-crate

- Deterministic, auditable state transitions; planning separate from side effects.
- Explicit content-addressed keys; `Option` resolved at config boundaries via serde defaults (not domain code); defaults in `config/defaults.rs`.

## Identity and storage

- Identity = URI (`canonical_uri`); CAS layout in `mediapm-cas/AGENTS.md`.
- CAS objects immutable/read-only: `FileSystemBlobStore` sets mode on commit, restores missing mode on skip, clears read-only before Windows delete.
- No per-media sidecar: `ManagedFileRecord`s in `.mediapm/state.json` + conductor outputs.
- `media` keys: `validate_media_id(s)` reject empty/control/whitespace/separator/reserved/`.`/`..` (no sanitize).
- Explicit integer versions, sequential migrations; `MEDIAPM_DOCUMENT_VERSION`/`MEDIAPM_STATE_VERSION` in `config/defaults.rs`.

## Materialization and output

- `materialization_preference_order` default hardlink,symlink,reflink,copy. Fallback = notice (`MaterializeReport.notices`, sync warnings/CLI `Δ`, exit `3`), never error/silence. Direct CAS->target (no staging/rename). Skip by content (hash/length).
- NFD: reject non-NFD user components; normalize resolved components after interpolation before workers; reject `.`/`..`/unrewritten separators. Playlist paths use `/`.
- `save` = `"auto"`(default)|bool|`"full"`. `auto` -> `"full"` hierarchy-materialized, `true` final/impure step, else `false`. Materialized `false` refused at plan build as `MPM-E010`. Missing bytes fatal exit-1.

## Caches and tool identity

- No entry-count cap. Tool caches clock-expire; materializer records expire on change. User cache TTLs: 7d generic/content, 1d tool metadata; workspace tools on `lifecycle.provisioned_tool_ttl_seconds`.
- Tag/image: one `TagKey` per emitted global tag, one `ImageType` per embeddable type; exhaustive match + `ALL`-subset test. Scopes never overlap.
- Tool identity: `.agents/skills/mediapm-tool-provisioning/SKILL.md`. Mediapm builtins use the generic payload fallback chain: local sibling `libexec/mediapm/<release_name()>`, debug-only existing cargo target candidate (debug profile only, when file exists), exact-version release download `v{CARGO_PKG_VERSION}`, debug-only GitHub Actions artifact (`release-rolling.yml` / `mediapm-platforms`), optional runtime generation only when stubs enabled. No self-binary special case. Declared deps/inputs, CAS payload, hashed key; `import` configures `import@v1`.

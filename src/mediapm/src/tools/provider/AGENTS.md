# `provider/` — Managed tool provider source descriptors

Per-OS source URLs for 5 tools with presets (`ffmpeg`, `yt-dlp`, `deno`, `rsgain`, `sd`). `import.rs` answers under its own tool id with an empty source list because `import` is a conductor builtin (no fetch sources, no preset module). `media_tagger.rs` answers under its own tool id with an empty source list because `media-tagger` is a managed self-binary payload tool provisioned by sync (no external fetch sources). Each file defines platform URLs consumed by `provider::mod::resolve_tool_fetch()`.

## `size_hint_bytes` policy

- Every `Fetch` provider sets `size_hint_bytes` to an approximate upper bound of expected download size, giving a stable initial fetch total when HTTP HEAD probing fails.
- Builtin providers declare no sources, so no size hint. Guard: `builtin_providers_have_no_sources` (`mediapm-conductor/src/tools/provider/mod.rs`).

See `crate::tools::preset::AGENTS.md`, `crate::tools::provider::mod.rs`.

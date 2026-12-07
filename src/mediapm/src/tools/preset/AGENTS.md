# `preset/` — Managed tool preset builders

Per-tool `(ToolSpec, ToolRuntime)` builders for `ffmpeg`, `yt-dlp`, `deno`, `rsgain`, `sd`, and `media-tagger`, consumed by `preset::mod::apply_preset()`. The fetched-tool presets delegate to `workflows::*::build_*_spec()` for inputs/outputs/templates; `media_tagger.rs` delegates to `workflows::media_tagger::build_media_tagger_spec()` and declares the gated cross-step dependency.

See `crate::tools::provider::AGENTS.md` for sources, `crate::tools::preset::mod.rs` for dispatch.

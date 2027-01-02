---
description: "Use for tool sync, provisioning, dispatch, cache/HTTP, tagger credentials."
name: "Tool provisioning"
applyTo: "src/mediapm/src/conductor_bridge/sync/**/*.rs, src/mediapm/src/conductor_bridge/documents.rs, src/mediapm/src/tools/provider/**/*.rs, src/mediapm/src/tools/preset/**/*.rs, src/mediapm/src/tools/workflows/**/*.rs, src/mediapm/src/config/mod.rs, src/mediapm/src/env_registry.rs, src/mediapm/src/auth/**/*.rs, src/mediapm/src/builtins/media_tagger/gate.rs, src/mediapm-conductor/src/tools/provider/**/*.rs, src/mediapm-conductor/src/tools/preset/**/*.rs, src/mediapm-conductor/src/http/**/*.rs, src/mediapm-conductor-builtins/import/src/lib.rs"
---

# Tool provisioning

## Terms

- **Media tool**: `mediapm.ncl` `tools` entry (`ffmpeg`,`yt-dlp`,`deno`,`rsgain`,`sd`,`import`,`media-tagger`,`media-tag-edit`).
- **Conductor tool**: generated-doc entry. Builtin: `kind=builtin`, keyed by `builtin_id` (e.g. `import@v1`). Executable: `kind=executable`, keyed `mediapm.tools.<media tool id>@blake3:<hash>`, CAS payload. Never key state by plain id.
- **Mediapm builtin**: media tool whose payload is the mediapm binary (`media-tagger`,`media-tag-edit`). **Mediapm conductor tool**: conductor-implemented (`import@v1` etc.); its media tool entry configures it, never executable.

## Contract

Action list: `.agents/skills/mediapm-tool-provisioning/SKILL.md`.

- First `ProvisionFailure` aborts/cancels/writes nothing; warnings non-fatal. Skip requires newest record + hash match + workspace map.
- `find_active_tool_spec` is the sole resolver; `content_map_hash` is the sole hash/key/skip identity; `compute_composite_canonical_version()` is the sole composite version source.
- `apply_preset(...)` dispatches to `tools/preset/`; policy lives only in `ToolSpec.runtime`. Unknown tool panics.
- Workspace and user cache roots are never interchangeable. Per-host HTTP gate is `HostGate` (`mediapm_utils::http_gate`) with default 4-per-host cap.
- Credentials only via hidden prompts/login flows into `<workspace>/.mediapm/auth.json`; no API-key/OAuth env fallback. Missing credentials hard-error naming login + URL.
- Conductor instance-key switches are boolean-only env vars (never secret bytes); semantics in `src/mediapm-conductor/AGENTS.md`.
- Hermetic tests only; skip tests seed generated-doc/state.
- Mediapm builtin payload source chain (no tool-id special-casing): local sibling `libexec/mediapm/<release_name()>`, debug-only cargo target candidate (debug profile, file exists; host `target/debug/mediapm` and triple layout), exact-version release `v{CARGO_PKG_VERSION}`, debug-only Actions artifact (`release-rolling.yml` / `mediapm-platforms`), development-only runtime generation (`Debug` profile + stubs enabled). Local/generated stages are not download-cache hits.
- Covered source misses are informational notices (not warnings, not `[W]`); an exhausted source chain is an error.

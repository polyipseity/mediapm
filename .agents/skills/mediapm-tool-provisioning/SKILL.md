---
name: mediapm-tool-provisioning
description: Use when changing tool sync/provisioning, tool identity/composite versions, provider/preset dispatch, tool requirements, cache/HTTP, credentials/login gates, or instance-key switches in mediapm.
---

# Tool provisioning

Canonical contract: `.agents/instructions/tool-provisioning.instructions.md`.

## Action list

- Read the canonical instruction and `src/mediapm/AGENTS.md` before editing.
- Keep identity single-sourced: `find_active_tool_spec`, `content_map_hash`, `compute_composite_canonical_version()`.
- Keep builtin/executable identity split explicit; never key state by plain tool id.
- Mediapm builtin payload chain (no tool-id special-casing): local sibling `libexec/mediapm/<release_name()>`, debug-only existing cargo target candidate (debug profile only, file exists), exact-version release `v{CARGO_PKG_VERSION}`, debug-only Actions artifact (`release-rolling.yml` / `mediapm-platforms`), optional runtime generation only when stubs enabled. Local/generated stages are not download-cache hits.
- Route preset policy through `tools/preset/` and `ToolSpec.runtime`; provision through `reconcile_desired_tools_until()` and the 3-phase provider flow.
- Keep credentials/login gates, host-gate/env-scrub, and instance-key switch rules aligned with the canonical instruction.
- Prove with hermetic tests; seed generated-doc/state for skip paths.

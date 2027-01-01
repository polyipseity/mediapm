---
description: "Step-by-step guide for adding a new managed tool to the mediapm crate."
name: "mediapm-new-tool"
---

# Adding a new managed tool

## 1. Spec and tests first

- Document the contract in `src/mediapm/AGENTS.md`: tool identity, version sources, companion deps and role flags via `dependency_types()`, output variants, config keys.
- Write provider tests (`src/mediapm/src/tools/provider/<tool_name>.rs`): `resolve_tool_fetch()` returns expected fetch for sample selectors; canonical version resolution; source URL construction. Provider progress must report measured totals (opening hint is a seed; final row reconciles to measured total).
- Write preset/workflow tests: `apply_preset()` output and workflow step synthesis if applicable.

## 2. Implement and register

- Provider: `resolve_tool_fetch(requirement, metadata_cache) -> (ResolvedToolFetch, ResolvedToolMetadata)` (`human_readable_version`, `canonical_version`, `metadata_cached`, `metadata_fetch_count`, `resolved_tag`/`resolved_version`/`resolved_vcs_hash` as `Option<String>`; `None` when absent). Register in `src/mediapm/src/tools/provider/mod.rs` (`mod <tool_name>;` + dispatch arm).
- Preset/workflow: build `(ToolSpec, ToolRuntime)`; policy lives only in `ToolSpec.runtime`. Register in `src/mediapm/src/tools/preset/mod.rs` (`apply_preset()` dispatch). Fetched presets may delegate to `workflows::*`.
- Allocate conductor step ids through `StepIdAllocator::allocate(variants, description)`. Shape: `<N.M>/<mediapm tool>/<sorted '+'-joined output variants>/<description>` (description 1-3 lowercase hyphenated words).

## 3. Integrate and verify

- Add integration tests in `src/mediapm/tests/` for tool requirement parsing, reconcile cycle (mock provider), and materialization.
- Verify with the narrowest relevant checks (provider/preset tests, then `cargo test-pkg mediapm`); demos/full gates are CI-owned.
- Keep progress label rules: variant prefix and media id/name tail (`progress_labels.rs` tests).

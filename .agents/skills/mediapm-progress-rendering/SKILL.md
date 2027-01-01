---
name: mediapm-progress-rendering
description: Use when changing progress layout, truncation/labels, rendering, status/finalizing behavior, MultiItemBudget, or provider byte budgets in mediapm.
---

# Progress rendering

Source of truth: `src/mediapm-utils/src/progress/inner/` (`plan.rs`, `frame.rs`, `writer.rs`, `gate.rs`, `renderer.rs`, `layout.rs`, `components.rs`) and `progress/truncation.rs`. Tests: `src/mediapm-utils/tests/progress_output/*.rs`. Status/finalizing/warning rules: `.agents/instructions/workflow-runtime.instructions.md`.

## Layout and truncation

- Constants `MIN/MAX_PREFIX_WIDTH=0/40`, `MIN/MAX_SUFFIX_WIDTH=0/65`, `FRAME_OVERHEAD_COLUMNS=4`, `MIN_BAR_WIDTH=1`.
- `settle_layout`: prefix first (up to `label_columns` minus widest suffix reservation), then suffix, no wrap. Every live row draws a bar; labels/timing yield before it. Min width 5.
- Row `{spinner} {prefix} {fill} {message}`: one space each side of bar. No row wraps or empties.
- Client rows implement `BarLabelTruncation` (`truncate_prefix`/`truncate_suffix`); renderer prepends `\x1b[0m` to client prefixes. Fixed suffix fields reserved before prefix grows; timing yields last.
- `fit_segments`: shortens elastic segments by `yield_priority` (highest first, tail-first among ties), then drops whole tail segments.

## Labels

- `WorkerBarLabel` (`progress_labels.rs`): marker/workflow/step/activity prefix, tally/timing suffix; `[idle]` rows by design. Tool yields first, head-kept, max 40 cols.
- `MaterializationBarLabel` (`materializer/progress_labels.rs`): status/media_id/variant/name (variant head, name/id tail); overall tally/elapsed/rate/ETA.

## Rendering

- One writer/frame; `run_frame`: resize absorb, `build_plan`, debug snapshot, render, `write_frame` (row diff, skip equal, resize repaint). Pre-roll once per `ProgressTerminal`.
- Animate only Active/Finalizing (`set_animating(true)`), else `PARKED_GLYPH`.
- `MEDIAPM_PROGRESS_DEBUG` writes one JSONL snapshot per drawn frame to a file (see `.agents/skills/progress-bar-debug/SKILL.md`); never to stderr.

## Finalizing and MultiItemBudget

- Finalizing = measured work done but cleanup/save/persist remains (cyan, may animate, never green, still timing). `begin_finalizing()` before post-progress work, `finish_*` after; `finish_*` is the only terminal transition.
- Owners: coordinator finalizes only workflow overall, conductor facade finishes it after state save; materializer finalizes before flush/stale sweep, finishing after.
- `MultiItemBudget` (`multi_item_budget.rs`): `(pos, total)` atomics, `pos <= total` hard assert; `advance` CAS loop; `set_pos` monotonic; `total == 0` indeterminate.
- Provider phases: `ProviderPhase`/`ProviderProgressSnapshot { phase, state, items, bytes }`; `state` one-way `Active -> Finalizing`. Process item counts at pack end, fetch at stream end, CAS at landing.
- Provision turns a row green at Finalizing: `[pro]` as packing ends (even while `[cas]` imports), `[cas]` at last landing. `[fch]` relays Finalizing idempotently.

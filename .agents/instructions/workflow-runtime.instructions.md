---
description: "Use for progress rendering and provider byte budgets."
name: "Workflow runtime progress"
applyTo: "src/mediapm-utils/src/progress/mod.rs, src/mediapm-utils/src/progress/traits.rs, src/mediapm-utils/src/progress/recording.rs, src/mediapm-utils/src/progress/inner/**/*.rs, src/mediapm-utils/src/progress/truncation.rs, src/mediapm-utils/src/progress/multi_item_budget.rs, src/mediapm-utils/src/progress/byte_budget.rs, src/mediapm-utils/src/progress/download.rs, src/mediapm-conductor/src/orchestration/progress_labels.rs, src/mediapm-conductor/src/orchestration/coordinator.rs, src/mediapm-conductor/src/tools/provider/mod.rs, src/mediapm/src/materializer/progress_labels.rs, src/mediapm/src/materializer/mod.rs, src/mediapm/src/output/progress.rs, src/mediapm/src/conductor_bridge/sync/**/*.rs"
---

# Workflow runtime progress

## Source of truth

- `src/mediapm-utils/src/progress/inner/` (`plan.rs` plan/styles, `frame.rs` `run_frame`, `writer.rs` `write_frame` sole writer, `gate.rs` `WriteGate`/`commit_frame`, `renderer.rs` retention/finalize, `layout.rs` `settle_layout`, `components.rs` truncation/colors) and `src/mediapm-utils/src/progress/truncation.rs`.
- Tests `src/mediapm-utils/tests/progress_output/*.rs` use `assert_eq!(term.contents(), concat!(...))`; examples `src/mediapm/examples/mediapm_progress_*.rs` + transcripts.

## Layout

- Constants `MIN/MAX_PREFIX_WIDTH=0/40`, `MIN/MAX_SUFFIX_WIDTH=0/65`, `FRAME_OVERHEAD_COLUMNS=4`, `MIN_BAR_WIDTH=1`.
- `settle_layout`: `label_columns = cols - (FRAME_OVERHEAD_COLUMNS + MIN_BAR_WIDTH)`; prefix first, up to `label_columns` minus the widest suffix reservation (`BarLabelTruncation::suffix_reserved_width`, whole suffix by default), then suffix, no wrap; `fill_w = max(MIN_BAR_WIDTH, cols - (FRAME_OVERHEAD_COLUMNS + prefix_w + suffix_w))`. Every live row draws a bar; labels and timing yield before it. Five columns is the minimum.
- Row template `{spinner} {prefix} {fill} {message}` adds the separators. `render_suffix_components` joins fields with single spaces, no leading one; `render_prefix_components` adds none, except the marker's own trailing space before a label (`[W] [idle]`); otherwise one space sits on each side of the bar.
- No row wraps or empties: label, count/timing, or timing-only fallback. With client truncation, measure slot from rendered output (`settle_layout` at ceiling for client labels, markers for built-ins).

## Truncation and labels

- Client rows implement `BarLabelTruncation`, `truncate_prefix`/`truncate_suffix`; renderer prepends `\x1b[0m` to client prefixes. Suffix uses merged `SuffixComponents`; fixed suffix fields are reserved before the prefix grows; timing yields last. Built-ins use `PrefixComponents`/`semantic_truncate_prefix`/`render_prefix_components`; marker overhead 13 for `Failed`/`Warning`, else 4.
- `fit_segments`: shortens elastic segments by `Segment::yield_priority` (highest first, tail-first among ties), each from the end its `Shrink` mode names; then drops whole tail segments; brackets only when all members whole; no cut marker.
- `StepBarLabel` (`progress_labels.rs`): example step rows, not installed by the production coordinator. `WorkerBarLabel` (`progress_labels.rs`): worker slots, prefix marker/workflow/step/activity (workflow tail, step head, halves), suffix tally/timing, bare tool, status text; the tool draws before the status text but yields first, head-keeping, capped at 40; rate/eta suppressed on Screen B; `suffix_reserved_width` reserves all but the tool. `MaterializationBarLabel` (`materializer/progress_labels.rs`): status_marker/media_id/variant/entry_name + timing, no count/total. Ranking: `allocate_prefix`/`suffix_segments`/`suffix_reserved_width` in implementations.

## Rendering

One writer/frame; `run_frame`: resize absorb, `build_plan`, emit debug snapshot, render, `write_frame` (row diff, skip equal, resize repaint). Pre-roll fires once per `ProgressTerminal` before its first bar draws. Slots sync each frame; `StyleKey` = retention/restart; transitions once, blank one-shot. `RenderStyle`/`RowAnimation` drive spinner/fill; animate only Active/Finalizing with `set_animating(true)`, else `PARKED_GLYPH`; `StatusCount`/`format_status_list` use `{n} word`. `MEDIAPM_PROGRESS_DEBUG=1` emits that JSONL snapshot after timing sync to stderr, finalize full-fill on `Overall`/`Active` rows, drop blank slots; suppressed by `no_progress`, `ProgressScreen::disabled()`, non-TTY stderr, quiet flags.

Status reflects completion, never fill: Active/Overall in progress; Finalizing = measured work done but cleanup/save/persist remains (cyan, never green); Success = all work, finalization included (green); Warning = done with notices (yellow); Failed (red). A producer with post-progress work calls `begin_finalizing()` before it, `finish_*` after. Owners: the coordinator only finalizes the workflow overall and the conductor facade finishes it after its state save; the materializer finalizes before its flush and stale sweep and finishes after them; a phase joins its screen only after its bar is finished, and an empty hierarchy returns before the phase's own bar exists but still finishes the caller's overall row. Suffix truncation drops `custom`, eta/rate, elapsed, count/total in that order; the `…` marker survives until the fallback.

## MultiItemBudget and provider progress

- `MultiItemBudget` (`src/mediapm-utils/src/progress/multi_item_budget.rs`): `Vec<ItemBudget>` of `(pos: AtomicU64, total: AtomicU64)`; `pos <= total` is a hard `assert!`. `advance` = `compare_exchange_weak` loop; `set_pos` monotonic; `total == 0` indeterminate/0 bytes; `aggregate()` sums.
- Extraction helpers take only `local_cb: Option<&dyn Fn(u64)>`; outer loop owns budget, maps via `set_pos`/`advance`.
- Fetch fires per `reqwest::Response::bytes_stream()` chunk; a daemon ticker consolidates. Resolve/Fetch/Process/CAS use `ProviderPhase`, `ProviderProgressSnapshot { phase, state, items: (completed,total), bytes: (completed,total) }`. `state` is one-way `Active` -> `Finalizing`: Finalizing means no measured byte/item progress arrives before the provider call returns, only finalization (cache store, README, collection); an item counts only once its artifact lands (CAS import, cache store).
- Provision relays Finalizing to `ProgressBarApi::begin_finalizing` (idempotent) on `[fch]`/`[pro]`/`[cas]`; tool sync marks the overall bar Finalizing once the provisioning pool succeeds and the `[prn]` bar Finalizing before the filesystem sweep. `finish_*` is the only terminal transition; on success or warning the overall bar's is `finish_overall_bar`, while an error path finishes it with `finish_error`.
- Process: 2 items for archives (decompress + compress), 1 binary; CAS: 1 per source, streamed bytes; `CountingReader` atomic counters shared by concurrent sources, `SUB_ENTRY_CHUNK=65536` for all archive formats. Monotone, `pos <= total`, eventual completion; ZIP proportional, tar.gz/xz compressed bytes; `ByteBudget` legacy outside provider pipeline.

## Failure semantics

- A terminal step failure blocks every transitive dependent before dispatch: blocked steps never run and are not failed; `blocked_step_details` names the failed ancestor.
- A blocked step releases its dependents so the graph drains; independent branches continue. Invariant: `total_steps == executed_steps + cached_steps + failed_steps + blocked_steps`.
- `mediapm` sync aborts before any materialization when any managed workflow step fails: the workflow phase report reaches the observer first; tool-sync hint and state save are attempted before abort (a secondary hint/save error is reported with the failure); the returned workflow error names failed and blocked step details.
- Step-output write/prune failures are conductor warnings, surfaced as `Δ` lines, never a sync failure.

---
description: "Use for progress rendering and provider byte budgets."
name: "Workflow runtime progress"
applyTo: "src/mediapm-utils/src/progress/mod.rs, src/mediapm-utils/src/progress/traits.rs, src/mediapm-utils/src/progress/recording.rs, src/mediapm-utils/src/progress/inner/**/*.rs, src/mediapm-utils/src/progress/truncation.rs, src/mediapm-utils/src/progress/multi_item_budget.rs, src/mediapm-utils/src/progress/byte_budget.rs, src/mediapm-utils/src/progress/download.rs, src/mediapm-conductor/src/orchestration/progress_labels.rs, src/mediapm-conductor/src/orchestration/coordinator.rs, src/mediapm-conductor/src/tools/provider/mod.rs, src/mediapm/src/materializer/progress_labels.rs, src/mediapm/src/materializer/mod.rs, src/mediapm/src/output/progress.rs, src/mediapm/src/conductor_bridge/sync/**/*.rs"
---

# Workflow runtime progress

Detailed layout, truncation, rendering, and provider budget contracts: `.agents/skills/mediapm-progress-rendering/SKILL.md`. Debug capture: `.agents/skills/progress-bar-debug/SKILL.md`.

- Status reflects completion, never fill: Active/Overall in progress; Finalizing = measured work done but cleanup/save/persist remains (cyan, may animate, never green, still timing); Success = all work including finalization (green); Warning = done with notices (yellow); Failed (red).
- A producer with post-progress work calls `begin_finalizing()` before it and `finish_*` after. `finish_*` is the only terminal transition.
- One writer/frame; no row wraps or empties; labels and timing yield before the bar.
- Worker slot tally: `completed + ongoing + to_retry + failed = total` (successes only in `completed`; `ongoing` is the active attempt; `to_retry` is queued for redispatch; failed terminal only in `failed`). Retries retract from the origin slot on dispatch; `to_retry` reaches zero by run end.
- Workflow overall counts the whole workflow: completed successes, ongoing scheduled/parked/in-flight, `to_retry` queued, failed terminal (blocked may fold into failed for the bar but remain separate in `RunSummary.blocked_steps`/diagnostics). Numerator is successful completions only.
- A recovered retry is informational only (`RunSummary.retried_steps`); it does not create a warning, `[W]`, or warning exit.

## Failure semantics

- A terminal step failure blocks every transitive dependent before dispatch: blocked steps never run and are not failed; `blocked_step_details` names the failed ancestor.
- A blocked step releases its dependents so the graph drains; independent branches continue. Invariant: `total_steps == executed_steps + cached_steps + failed_steps + blocked_steps`.
- `mediapm` sync aborts before materialization when any managed step fails: workflow report reaches the observer first; tool-sync hint and state save still attempted (secondary error reported with failure); workflow error names failed/blocked step details.
- Step-output write/prune failures are conductor warnings, surfaced as `Δ` lines, never a sync failure.

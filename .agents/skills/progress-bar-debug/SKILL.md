---
description: "Use when debugging progress bar state in mediapm by enabling JSONL tick output via MEDIAPM_PROGRESS_DEBUG."
name: "progress-bar-debug"
---

# Progress bar debug (JSONL)

Emit one JSONL line per drawn frame with the full state of every bar slot.

## Quick start

```bash
MEDIAPM_PROGRESS_DEBUG=auto cargo run ...
tail -f progress-debug-*.jsonl | jq 'select(.bars[0].bound) | {tick, elapsed_secs, bar: .bars[0]}'
```

Creates `progress-debug-<PID>.jsonl` in CWD.

## Env values

| Value | Behavior |
| --- | --- |
| `auto` or empty | Write to `progress-debug-<PID>.jsonl` in CWD |
| `/path/to/file.jsonl` | Write to that path (create/append) |
| unset | No debug output |

## JSONL schema (compact)

Top-level: `type` (`"tick"`), `tick` (monotonic int), `elapsed_secs` (float), `bars` (array of all slots, including unbound).

Each `bars[]`: `slot`, `bound`, `label`, `prefix`, `position`, `total` (`0` = indeterminate), `status` (`Active`/`Finished`/`Abandoned`/...), `elapsed_secs`, `rate_bytes_per_sec`, `eta_secs` (`null` when unknown), `suffix`.

## Notes

- Debug output goes to a file, never stderr (no terminal-render interference).
- Ticker thread may race with manual `group.tick()` calls.

## Stuck at hint with `Finalizing`

When a row shows `actual/hint` then `Finalizing` but displayed total never drops to measured total: inspect `bars[].position`/`total` and final status. The opening hint is a seed; provider reports measured total at completion. Denominator stuck at hint means the relay clamped upward (e.g. `max` with hint); dropping before completion means provider total changed mid-flight. Fix the provider/relay boundary, not the renderer.

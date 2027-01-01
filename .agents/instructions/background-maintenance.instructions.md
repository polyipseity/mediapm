---
description: "Use for background maintenance tasks and lifecycle."
name: "Background Maintenance Policy"
applyTo: "src/**/*.rs"
---

# Background maintenance

## Lifecycle

- Mechanism: `mediapm_cas::BackgroundMaintenanceGuard` for all background tasks. Every interval counted after its pass completes.
- Conductor loop: first actor use; first pass waits a finished run or one interval, then per-pass; passes hold `state_gate`. Interruptible: check cancellation around each cycle, `abort()` immediate.
- `cancel()` only requests; `shutdown().await` aborts and awaits. A task writing into a directory its owner removes drains itself (`Cache::shutdown`, `FileSystemCas::shutdown`).
- Loop-starting `Cache` (`bg_guard.is_some()`) must complete `Cache::shutdown().await` before last handle drops; `Drop` detects misuse. Exempt: `open_without_background`, `OutputCache`, `MetadataCache`.
- Test every task as a loop. A mutating task publishes computed state before the next interval and reclaims only what it accounts for.

## Tasks

1. **WAL consumer** (`src/mediapm-cas/src/storage/file_system.rs`) — interval 300s hardcoded; field `_bg_guard`.
2. **Conductor maintenance** (`conductor_impl.rs`) — `gc::run_conductor_state_gc`: evict seeds, reclaim orphans, save state; CAS maintenance handed to CAS loop after gate released. Interval `lifecycle.conductor_maintenance_interval_seconds` (86400s). Cursor `<cache>/conductor/maintenance.json` non-critical.
3. **Cache prune** (`src/mediapm-conductor/src/cache.rs`) — prune immediately on open, then `user_cache_prune_interval_seconds` after each pass. Reads treat expired entries as misses.
4. **CAS maintenance** (`src/mediapm-cas/src/storage/bg_engine.rs`) — owns WAL drain, optimizer, collapse, prune. Scheduled by `CasOpenOptions::maintenance_interval` (86400s, zero disables), woken by `request_maintenance()`; cursor `<store root>/maintenance.json` resumes per unit.

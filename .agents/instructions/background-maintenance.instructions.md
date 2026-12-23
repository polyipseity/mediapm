---
description: "Use for background maintenance tasks and lifecycle."
name: "Background Maintenance Policy"
applyTo: "src/**/*.rs"
---

# Background maintenance policy

## Lifecycle

- Conductor loop: first actor use; first pass waits a finished run or one interval, then per-pass; passes hold `state_gate`. Interruptible: check cancellation around each cycle, `abort()` immediate; guard Drop cancels.
- Two shutdown calls: `cancel()` only requests; `shutdown().await` aborts and awaits, so the task is stopped on return (its blocking closures are not). A task writing into a directory its owner removes drains itself (`Cache::shutdown`, `FileSystemCas::shutdown`; `temp-and-paths.instructions.md`, "CAS temp root removal").
- Loop-starting `Cache` (`bg_guard.is_some()`, from `Cache::open()`) must complete `Cache::shutdown().await` before the last handle drops; `Drop` detects misuse (panic, or `tracing::error!`/stderr while unwinding). Exempt: `open_without_background`, `OutputCache`, `MetadataCache`. `Cache::with_open`/`UserLevelCache::with_open` (`ToolDownloadCache` inherits) await shutdown.
- Test every task as a loop, not only through the foreground API. A mutating task publishes computed state before the next interval, and the timer reclaims only what it accounts for (declared `external_data` hashes at load, recorded outputs); an incomplete account deletes nothing.
- Mechanism: `mediapm_cas::BackgroundMaintenanceGuard` for all background tasks. Every interval is counted after its pass completes, never between starts.

## Instance entries

1. **WAL consumer** (`src/mediapm-cas/src/storage/file_system.rs`) — interval 300s hardcoded; `Arc<BackgroundMaintenanceGuard>`, field `_bg_guard`.
2. **Conductor maintenance** (`src/mediapm-conductor/src/conductor_impl.rs`) — `gc::run_conductor_state_gc`: evict seeds, reclaim orphans, save state; CAS maintenance is handed to the CAS loop after the gate is released, never run here. Interval `lifecycle.conductor_maintenance_interval_seconds` (`DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS`, 86400s); guard field `background_maintenance`. A paused pass resumes from `<cache>/conductor/maintenance.json`, a non-critical cursor (deleting it repeats a safe pass) that never lives in config or state files (`src/mediapm-conductor/src/maintenance.rs`). Instance TTL is the unified 3 days (`DEFAULT_CONDUCTOR_GC_TTL_SECONDS` = `DEFAULT_INSTANCE_TTL_SECONDS`, 259200s). `Conductor::shutdown` awaits the guard; a test owning the runtime root awaits it first (`Drop` only aborts).

   Root set = surviving outputs + merged `external_data` keys + `content_map` hashes; undeclared hashes fail at load (`mediapm-conductor/AGENTS.md`). `conductor gc` (`gc::run_conductor_gc` -> `Conductor::run_gc`) is the operator path and includes CAS maintenance; undeclared staged bytes can be reclaimed, then re-imported.
3. **Cache prune** (`src/mediapm-conductor/src/cache.rs`) — `bg_guard` started by `Cache::open()`: prune immediately on open, then `user_cache_prune_interval_seconds` after each pass completes, in memory, cancel-selected, no checkpoints. Reads treat expired entries as misses; a manual prune always runs (no cooldown). `Cache::shutdown()` aborts, joins, drains index writes; reopening awaits it first.
4. **CAS maintenance** (`src/mediapm-cas/src/storage/bg_engine.rs`) — owns all CAS maintenance (WAL drain, optimizer, collapse, prune) independently of the conductor loop. Scheduled by `CasOpenOptions::maintenance_interval` (86400s, zero disables) and woken by `request_maintenance()`; cursor `<store root>/maintenance.json` resumes per unit (`src/mediapm-cas/src/storage/maintenance.rs`).

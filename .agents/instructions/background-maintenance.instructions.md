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
- Test every task as a loop, not only via foreground API. Mutating tasks publish computed state before the next interval; the timer reclaims only what it accounts for (document + recorded instances: declared `external_data` hashes at load, recorded outputs); incomplete account = no deletion.
- Mechanism: `mediapm_cas::BackgroundMaintenanceGuard` for all background tasks.

## Instance entries

1. **WAL consumer** (`src/mediapm-cas/src/storage/file_system.rs`) — interval 300s hardcoded; `Arc<BackgroundMaintenanceGuard>`, field `_bg_guard`.
2. **Conductor maintenance** (`src/mediapm-conductor/src/conductor_impl.rs`) — `gc::run_conductor_state_gc`: evict seeds, reclaim orphans, save state; CAS maintenance is handed to the CAS loop after the gate is released, never run here. Interval `lifecycle.conductor_maintenance_interval_seconds` (`DEFAULT_CONDUCTOR_MAINTENANCE_INTERVAL_SECONDS`, 86400s), counted after completion; guard field `background_maintenance`. A paused pass resumes from `<cache>/conductor/maintenance.json`. Instance TTL is the unified 3 days (`DEFAULT_CONDUCTOR_GC_TTL_SECONDS` = `DEFAULT_INSTANCE_TTL_SECONDS`, 259200s). `Conductor::shutdown` awaits the guard; a test owning the runtime root awaits it first (`Drop` only aborts).

   Root set = surviving outputs + merged `external_data` keys + `content_map` hashes; undeclared hashes fail at load (`mediapm-conductor/AGENTS.md`). `conductor gc` (`gc::run_conductor_gc` -> `Conductor::run_gc`) is the operator path and includes CAS maintenance; undeclared staged bytes can be reclaimed, then re-imported.
3. **Cache prune** (`src/mediapm-conductor/src/cache.rs`) — interval 86400s fixed; `Option<Arc<BackgroundMaintenanceGuard>>` field `bg_guard`, started by `Cache::open()`. `Cache::shutdown()` aborts + joins + drains index writes; reopening requires awaiting it first.

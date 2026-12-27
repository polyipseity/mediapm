# CAS agent guide

`mediapm-cas`: content-addressed blob store with delta hints. Contract: `put(bytes) -> Hash`, `get(hash) -> Bytes`, `stat(hash) -> ObjectMeta`, `delete(hash)`, `flush() -> u64`, `put_stream(reader) -> Hash`, `get_to_writer(hash, writer)`. BLAKE3-256 dedup for Conductor/MediaPM.

## Hash and object layout

- `Hash([u8; 32])` (`src/mediapm-cas/src/hash.rs`) BLAKE3-256; `Hash::from_content` raw bytes, `Hash::composite` concatenated digests (domain-separated ordered identity); lexicographic bytes.
- `Hash::empty()` = `blake3(b"")`, indelible: `get`/`stat` answer without lookup, `delete` no-op, constraints inert.
- Multihash (`0x1e` blake3 + 32-byte digest) via `multihash`; serde `blake3:<hex>`.
- Filesystem (`storage/blob_store/versions/v1.rs`): `<root>/v1/blake3/ab/cd/<remaining>` full, `<remaining>.diff` delta; one `metadata-v3.json` per fan-out dir with `delta_bases`, `lengths`, `corrupted`, oldest-first V1/V2 overlay. Index holds lengths/constraints; physical form is a tree property.

## Public API

Source `src/mediapm-cas/src/api.rs`, `error.rs`, `hash.rs`.

- `CasApi` (`put`, `get`, `stat`, `delete`, `flush`, `put_stream`, `get_to_writer`); `get` buffers `get_to_writer`, `put_stream` buffers `put`, stores may override. No `exists()` (TOCTOU).
- Per async task: write-then-read, delete-then-read, idempotent put/delete, crash-safe after `Ok`. `flush()` materializes write-back WAL, returns consumed entries; write-through may 0.
- `CasError`: `NotFound`, `InvalidArgument`, `Internal`, `Io`, `CorruptObject { hash, details }`, `TooLarge { hash, size, limit }`, `LockContention { path }`; `TooLarge` for delta depth, normal `get` via `get_to_writer`.
- `ConstraintApi`: `set_constraint`, `set_constraint_with`, `get_constraint`, `patch_constraint`. Constraint = allowed bases + full storage; non-empty bases restrict, empty/absent open; full = `set_constraint(target, {empty})`. `set_constraint_with` takes `CasDurability`; `{empty}` is Immediate, `STORE`/`METADATA` add fsyncs. Target held, bases distinct and not target.
- `CasMaintenanceApi`: `run_maintenance_cycle() -> OptimizeReport`, `prune_constraints() -> PruneReport`, `list_hashes() -> Vec<Hash>`, `list_corrupted_objects() -> Vec<Hash>`. `OptimizeReport` reports `corrupted_objects`; `PruneReport` counts target removals and dead bases removed from live constraints separately. `mediapm-cas corrupted` lists corruption records.

## Backend, config, structure

Source `src/mediapm-cas/src/config.rs`, `defaults.rs`, `storage/in_memory.rs`, `storage/file_system.rs`.

- `InMemoryCas`/`FileSystemCas` are `CasStore<...>` wrappers; `FileSystemCas::open()` takes two-layer fail-fast lock (`DashMap` + `try_lock_owned`, `fs4` file) on canonicalized paths.
- `ConfiguredCas` enum dispatch; `CasConfig` = `CasStorageLocator` + `CasIntegrityConfig` + cache TTL + maintenance interval; `CasOpenOptions` is the open boundary (`from_locator`, `from_locator_with_options`, `open()`). `VerifyTriggerStrategy`: `Always`, `Modified`, `Sample{denominator}`, `Stale{timeout}`. Tunables live in `defaults.rs`, never duplicated.
- Public modules re-exported from `lib.rs` (incl. `background`, feature `cli`); internal `delta/` (codecs in `delta/versions/`, outsiders use `delta::versions`), `io_gate`, `verify`; storage split across `store.rs`, `wal/`, `blob_store/`, `metadata_store/`, `read_view.rs`, `pending_ops.rs`, `bg_engine.rs`, `maintenance.rs`, `reconstructed_cache.rs`, `directory_lock.rs`.

## Data flow

`put` hashes then inline WAL `Put` or blob + `PutLarge`; `delete` tombstone, deferred physical removal; background consumes WAL, materializes blob/metadata, advances checkpoint, trims WAL, maintains (delta optimization, blob-form collapse, constraint pruning, first-iteration legacy sweep). The one background loop serves wake-driven convergence and a scheduled full maintenance pass (`CasOpenOptions::maintenance_interval`, default 86400 s, counted after completion; zero disables) that `request_maintenance()` can trigger; its cursor `<store root>/maintenance.json` is integer-versioned, atomic, and non-critical (missing/corrupt/deleted means a safe full pass), resuming per unit inside each phase. Corruption: the timestamp-free set; collapse/read-time detection record the sole corrupt form; fallback/repair and `read_full_bytes` clear best-effort, collapse authoritative; a clear failure warns and serves verified bytes; file + index remain so reads still see `CorruptObject`. Reads go metadata -> blob -> WAL via `ComposedReadView`; `flush` forces WAL consumption.

## Key invariants

- Same bytes -> same BLAKE3; only empty -> `Hash::empty()`, indelible. WAL crash-safe commitment, blob/metadata replayable, atomic temp-write/rename, versioned aux files. Misses are `NotFound`. Blob forms at most `<hash>` (`full`) and `<hash>.diff` (`delta`): neither -> index dropped, either -> exists; both only in transition, collapsed toward recorded `encoding` (`Full` deletes delta, `Delta` deletes full after reconstruction). Corruption repair: collapse authoritative (`Data flow`). CAS metadata JSON (`metadata-v3.json`) is CAS-owned; conductor exports its schemas. Metadata files omit `$schema` (legacy `$schema` still decodes).
- Delta reconstruction rejects missing bases as `CorruptObject`, prevents cycles, enforces `MAX_DELTA_CHAIN_DEPTH` (16 edges). A trial is admitted only when base and target fit `DELTA_BASE_WINDOW_LIMIT`, `DELTA_TARGET_WINDOW_LIMIT`, and the 48 MiB `DELTA_COMPRESSION_BUDGET`; an inadmissible target stays in its streamed full form and is counted in the drain report. `WAL_INLINE_LIMIT` picks inline vs `PutLarge`; `TooLarge` reports depth failures.
- `{Hash::empty()}` is Immediate: `set_constraint` materializes full before it returns; removing the leftover delta is Convergent. A non-empty set is recorded Immediate and its storage effect is Convergent: the running store reaches it without unbounded delay, and shutdown never waits. Absent/empty sets are open; metadata-sync install writes one snapshot.
- Writers emit V4 envelopes with zstd codec identity (`DeltaCodecId::ReferencePrefixZstd`); V1/V2/V3 envelopes stay readable and are rewritten to V4 in the convergence loop. New formats are versioned with boundary guards. Deleting a base re-materializes dependents full first; no unrelated cascade.
- `CasStore` wrappers use `Deref` + blanket impls in `store.rs`; `ConfiguredCas` forwards by enum. Thread-safe, no Conductor/MediaPM types, `CasError` unchanged; Conductor bounds `CasApi + CasMaintenanceApi + ConstraintApi`, MediaPM records keyed by hash.
- Tests: `cargo test -p mediapm-cas`, `cargo clippy -p mediapm-cas`, `cargo build -p mediapm-cas`, `cargo build -p mediapm-cas --no-default-features`; in-memory stores, streaming `tests/int/streaming_large.rs`.

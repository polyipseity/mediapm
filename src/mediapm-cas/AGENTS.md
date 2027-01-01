# CAS crate

Content-addressed blob store with delta hints. BLAKE3-256 dedup.

## Hash and layout

- `Hash([u8; 32])` (`hash.rs`): `from_content` raw bytes, `composite` concatenated digests. `Hash::empty()` = `blake3(b"")`, indelible.
- Multihash (`0x1e` blake3 + 32-byte digest); serde `blake3:<hex>`.
- Filesystem: `<root>/v1/blake3/ab/cd/<remaining>` full, `<remaining>.diff` delta; one `metadata-v3.json` per fan-out dir.

## API

- `CasApi`: `put`, `get`, `stat`, `delete`, `flush`, `put_stream`, `get_to_writer`. No `exists()`. `flush()` materializes write-back WAL.
- `ConstraintApi`: `set_constraint`/`set_constraint_with`/`get_constraint`/`patch_constraint`. Non-empty bases restrict; empty/absent open; full = `{empty}` (Immediate).
- `CasMaintenanceApi`: `run_maintenance_cycle()`, `prune_constraints()`, `list_hashes()`, `list_corrupted_objects()`.
- `CasError`: `NotFound`, `InvalidArgument`, `Internal`, `Io`, `CorruptObject`, `TooLarge`, `LockContention`.

## Backend and invariants

- `InMemoryCas`/`FileSystemCas` are `CasStore<...>` wrappers; `FileSystemCas::open()` takes two-layer fail-fast lock (`DashMap` + `try_lock_owned`, `fs4`). `ConfiguredCas` enum dispatch.
- Same bytes -> same BLAKE3; only empty -> `Hash::empty()`. WAL crash-safe, atomic temp-write/rename.
- Blob forms at most full and delta; collapse toward recorded `encoding`. Corruption is recorded; reads still see `CorruptObject` until repaired/cleared.
- Delta reconstruction rejects missing bases as `CorruptObject`, prevents cycles, enforces `MAX_DELTA_CHAIN_DEPTH` (16). Writers emit V4 envelopes (zstd codec id); V1/V2/V3 stay readable.
- `{Hash::empty()}` constraint Immediate. Non-empty set recorded Immediate, storage effect Convergent. Deleting a base re-materializes dependents full first.
- Thread-safe, no Conductor/MediaPM types.

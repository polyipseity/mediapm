# Archive builtin

Crate: `mediapm-conductor-builtin-archive`

- `action` (required): `pack`, `unpack`, `repack`, `transform`. `path`: source/target. `filter`: glob for transform entries. `mode`: `text` or `binary`. `find_N`/`replace_N`: numbered regex pairs.
- Pure: deterministic output for same input. Streaming extraction (not fully buffered).
- `max_decompressed_size` default 1 GB enforced (zip-bomb protection). Transform applies sequentially in numbered key order.

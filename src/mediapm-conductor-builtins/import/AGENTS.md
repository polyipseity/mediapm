# Import builtin

Crate: `mediapm-conductor-builtin-import`

- `kind` (required): `file`, `folder`, `fetch`, or `cas_hash`.
- `kind=file|folder`: `path` required; optional `path_mode=relative|absolute` (`relative` default, resolved under import root).
- `kind=fetch`: `url` and `expected_hash` (`blake3:<64 lowercase hex>`) required.
- `kind=cas_hash`: `hash` (`blake3:<64 lowercase hex>`) required.
- Pure in conductor tool model: output bytes determined by declared args/inputs. External sources may change outside declared inputs; callers needing freshness must change inputs or invalidate.
- Rejects unknown/missing/invalid args before side effects where possible. `file` reads bytes; `folder` emits deterministic uncompressed ZIP bytes; `fetch` returns bytes only after integrity check; `cas_hash` resolves through caller resolver.
- API/CLI parity: same args/inputs produce same bytes/errors.

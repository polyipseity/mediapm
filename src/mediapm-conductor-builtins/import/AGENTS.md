# Import Builtin Crate

Crate: `mediapm-conductor-builtin-import`

## Parameters

- `kind: String` (required): `file`, `folder`, `fetch`, or `cas_hash`.
- `kind=file|folder`: `path` required; optional `path_mode=relative|absolute`
  (`relative` default, resolved under import root).
- `kind=fetch`: `url` and `expected_hash` (`blake3:<64 lowercase hex>`) required.
- `kind=cas_hash`: `hash` (`blake3:<64 lowercase hex>`) required.

## Contract

- Pure in conductor tool model: output bytes are determined by declared
  args/inputs (including CAS hash/path/pinned fetch hash). External sources may
  change outside declared inputs; callers needing freshness must change inputs or
  invalidate.
- Rejects unknown args, missing required args, invalid path/hash/URL modes before
  side effects where possible.
- `file` reads bytes; `folder` emits deterministic uncompressed ZIP bytes; `fetch`
  returns bytes only after integrity check; `cas_hash` resolves through caller
  resolver.
- API/CLI parity: same args/inputs produce same bytes/errors.

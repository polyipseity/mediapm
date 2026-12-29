# Export Builtin Crate

Crate: `mediapm-conductor-builtin-export`

## Parameters

- `kind: String` (required): `file` or `folder`.
- `path: String` (required): destination file/directory path.
- `content` input: file bytes or folder archive bytes.

## Contract

- Impure: filesystem writes. File export writes bytes directly with `std::fs::write`; folder export unpacks into the destination directory.
- No overwrite policy, free-space preflight, or partial-file cleanup beyond what the underlying filesystem calls do.

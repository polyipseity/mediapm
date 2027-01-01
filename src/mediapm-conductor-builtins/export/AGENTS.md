# Export builtin

Crate: `mediapm-conductor-builtin-export`

- `kind` (required): `file` or `folder`. `path` (required): destination path. `content` input: file bytes or folder archive bytes.
- Impure: filesystem writes. File export writes bytes directly; folder export unpacks into destination directory.
- No overwrite policy, free-space preflight, or partial-file cleanup beyond underlying filesystem calls.

# Echo builtin

Crate: `mediapm-conductor-builtin-echo`

- `message` (required): string to echo. `output`: stdout/stderr/file; defaults to stdout.
- Pure: deterministic, no side effects unless output is a file. Never fails under normal conditions.

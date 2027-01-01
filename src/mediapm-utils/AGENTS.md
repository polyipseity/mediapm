# mediapm-utils

## Modules

| Module | Contents | Feature |
| --- | --- | --- |
| `types` | `StringMap`, `BinaryInputMap` | always |
| `path` | `PathMode`, `parse_path_mode`, `resolve_path_for_root` | always |
| `temp` | `ManagedTempDir` role dirs, runtime-root/cleanup helpers | always |
| `builtin` | `describe()`, `BuiltinMeta`, `validate_only_known_keys()`, CLI args helpers | `cli` for args |
| `nickel` | Nickel render helpers | `nickel` |
| `progress` | `ProgressGroup`, `TrackedHandle`, `format_bytes`/`format_count`; `DownloadProgressSnapshot`/`ProgressCallback` always available | `progress` |

Temp spec: `.agents/instructions/temp-and-paths.instructions.md`.

## Conventions

- Dependencies only optional `clap`, `indicatif`/`console`. `StringMap`/`BinaryInputMap` are canonical arg maps. New shared utilities only when used by multiple builtins.
- `progress` enables `indicatif` + `console`; conductor library must not enable it. SI prefixes are 1000-based.
- Rendering/truncation/budgets: `.agents/skills/mediapm-progress-rendering/SKILL.md`. Debug JSONL: `.agents/skills/progress-bar-debug/SKILL.md`.

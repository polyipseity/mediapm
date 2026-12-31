# Mediapm Utils Crate

## Modules

| Module | Contents | Feature gate |
| --- | --- | --- |
| `types` | `StringMap`, `BinaryInputMap` aliases | always |
| `path` | `PathMode`, `parse_path_mode`, `resolve_path_for_root` | always |
| `temp` | `ManagedTempDir` role dirs, `runtime_dir_for_workspace`, `is_managed_path`, `remove_dir_all_with_retry`, `remove_managed_temp_root`, `TEMP_SURVIVORS_LOG_FILE_NAME` | always |
| `builtin` | `describe()`, `BuiltinMeta`, `validate_only_known_keys()`, `BuiltinCliArgs`, `parse_string_pairs` | `cli` for latter two |
| `nickel` | `render_document_as_nickel`, `is_bare_nickel_identifier`, `render_field_name`, `render_nickel_value` | `nickel` |

Temp spec: `.agents/instructions/temp-and-paths.instructions.md`.

## Conventions

Dependencies only optional `clap`, `indicatif`/`console`. `StringMap` (`BTreeMap<String, String>`) canonical args; `BinaryInputMap` (`BTreeMap<String, Vec<u8>>`) canonical binary payload across builtin CLI/API. New shared utilities only when used by multiple builtins; builtin-specific code stays in its crate. `path` utilities cross-platform (POSIX/macOS/Windows norms).

## Optional `progress` feature

- Enables `indicatif` + `console`, provides `ProgressGroup`, `TrackedHandle`, `format_bytes`, `format_count`; `DownloadProgressSnapshot`/`ProgressCallback` always available.
- Conductor library must not enable it (`Fn` callbacks); conductor CLI and `mediapm` do.
- SI prefixes 1000-based: `format_count`/`format_rate` use `k`/`M`/`G` = 1,000/1,000,000/1,000,000,000, not `Ki` = 1,024; byte counts/rates follow suit.
- Rendering, truncation, budgets: `.agents/skills/mediapm-progress-rendering/SKILL.md`. Debug JSONL format: `.agents/skills/progress-bar-debug/SKILL.md`; rendered format tested in `src/mediapm-utils/tests/progress_output/*.rs`.

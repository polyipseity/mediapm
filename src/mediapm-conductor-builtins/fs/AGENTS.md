# Fs Builtin Crate

Crate: `mediapm-conductor-builtin-fs`

## Parameters

- `op: String` (required): `read_text`, `write_text`, `mkdir_p`, `list_files`, `remove_file`, `remove_dir_all`, `copy`, `rename`.
- `path: String`: target path for single-path operations.
- `source_path` / `destination_path: String`: for `copy` and `rename`.
- `content: String`: optional text content for `write_text`.
- `recursive: String`: optional flag for `list_files`.

## Contract

- Impure: filesystem side effects. `write_text` writes bytes directly with `std::fs::write`.
- Sandbox: traversal (`..`) rejected, symlink loops detected.
- Cross-platform: Windows reserved names (CON, PRN, etc.) rejected on all platforms.

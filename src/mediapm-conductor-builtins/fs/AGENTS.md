# Fs builtin

Crate: `mediapm-conductor-builtin-fs`

- `op` (required): `read_text`, `write_text`, `mkdir_p`, `list_files`, `remove_file`, `remove_dir_all`, `copy`, `rename`.
- `path`: target for single-path operations. `source_path`/`destination_path`: for `copy`/`rename`. `content`: optional text for `write_text`. `recursive`: optional flag for `list_files`.
- Impure: filesystem side effects. `write_text` writes bytes directly.
- Sandbox: traversal (`..`) rejected, symlink loops detected. Windows reserved names rejected on all platforms.

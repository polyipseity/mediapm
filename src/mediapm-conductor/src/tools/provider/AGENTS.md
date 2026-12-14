# `provider/` — Tool provider source descriptors

Three phases: **resolve** (per-tool descriptors, one per OS slot) -> **fetch** (download bytes, candidates in order) -> **process** (unpack-and-pack, CAS import, content maps, sandbox payload). See `crate::tools::preset::AGENTS.md`, `crate::tools::provider::mod.rs`.

## Invariants

### OS-conditional selector flavors

`crate::tools::helpers` provides two selectors.

| Function | Input | Output |
| --- | --- | --- |
| `build_os_conditional_selector` | Flat binaries | Prepends `{os}/`: `{"linux": "sd-x86_64-linux"}` -> `linux/sd-x86_64-linux` |
| `build_raw_os_conditional_selector` | Pre-qualified paths | As-is: `{"macos": "deps/ffmpeg/macos/ffmpeg"}` -> `deps/ffmpeg/macos/ffmpeg` |

Companion dep keys `deps/{tool_id}/{os}/{filename}` (dual-arch adds `{arch}`) already contain OS: MUST use `build_raw_os_conditional_selector`; the other double-prefixes (`macos/deps/ffmpeg/macos/ffmpeg`).

### Content-map key shapes

`process_tool_sources`: one source -> flat (`{os}/` archives, `{os}/{filename}` binaries); two (ffmpeg macOS arches) -> arch (`{os}/{arch}/`, `{os}/{arch}/{filename}`); same-OS same-arch duplicates rejected. `os_exec_paths` stays os-keyed: dual-arch records host-arch path as `{arch}/`. All keys are OS-slot prefixed except the root `README.md`, the hashed asset table (provenance, contents) the generated dotenv skips. Per-source `ArchiveLayout` sets `strip_components` (archive only) and `ExecutableName` (upstream or tool id).

### Item semantics and progress

Counting/progress: `workflow-runtime.instructions.md`; SI prefixes 1000-based (`format_count`/`format_rate`).

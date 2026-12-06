# Committed media fixtures

Small committed media files used by examples and tests. Pinned facts live in
`src/mediapm-test-support/src/media_fixture.rs` (and nearby assertions); regenerate
fixtures with `cargo run -p fixture-generator -- all`.

## `demo.mkv`

Matroska file the online demo's offline (stub-chain) route runs against.

- 61 330 bytes (must stay under 1 048 576 bytes / `MEDIA_FIXTURE_MAX_BYTES`)
- ~10 s, 320x180 video `V_MPEG4/ISO/AVC` (`libx264`), mono 44.1 kHz `A_AAC`
- `title` = `mediapm fixture`, `ARTIST` = `mediapm`

Consumers:

- `src/mediapm/tests/int/media_fixture.rs`
- `src/mediapm/examples/mediapm_demo_online.rs` (offline/stub route via `media_fixture_path`)

## `sample-av.mp4`

Tiny embedded MP4 payload used by local-ingest examples.

- 25 000 bytes, ~1 s
- 160x120 H.264 (`libx264`), 24 fps, `yuv420p`
- AAC mono 44.1 kHz

Consumers:

- `src/mediapm/examples/mediapm_demo.rs`
- `src/mediapm/examples/mediapm_cli_add_sources.rs`
- `src/mediapm/examples/mediapm_cli_add_hierarchy.rs`

## `crc-tags.mkv`

Small Matroska fixture carrying valid Tags-level and nested Tag CRC-32 elements.

- 662 bytes, Matroska, silent mono audio
- `TITLE` = `CRC Fixture`
- Tags CRC-32 present and valid; nested Tag CRC-32 present and valid

Consumers:

- `mediapm::builtins::media_tag_edit::matroska` CRC-preservation tests (generated/regenerated via fixture-generator)

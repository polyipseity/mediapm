---
description: "Use when naming or reviewing MusicBrainz/AcoustID identifiers in Rust or Nickel source."
name: "Brand identifier casing (C-CASE)"
applyTo: "src/**/*.rs,src/**/*.ncl,tests/**/*.rs"
---

# Brand identifier casing

Single source of truth for brand word boundaries in code identifiers (D16/D18).

## Table

| Brand (prose) | Code identifier spelling | Wire/config spelling |
| --- | --- | --- |
| MusicBrainz | `MusicBrainz` (word boundary `Music` + `Brainz`) | `musicbrainz` |
| AcoustID | `AcoustId` (word boundary `Acoust` + `Id`) | `acoustid` |

## Rules

- Code identifiers use the **code identifier spelling** (`MusicBrainz*`, `AcoustId*`).
- User-facing prose, docs, test names in text, and fixtures use the **brand prose** spelling (`MusicBrainz`, `AcoustID`).
- Wire/config values keep the **wire/config spelling** (`musicbrainz`, `acoustid`) and stay pinned explicitly (`#[serde(rename = "...")]`, `#[value(name = "...")]`, Nickel string lists).
- Acronyms are one title-cased word per C-CASE: `Mbid`, `Isrc`, `Http`, `Id3`, `Ffmpeg`, `YtDlp` stay as-is.
- Third-party identifiers keep upstream spelling.
- Do not add a second copy of this table; update this file when a brand spelling rule changes.

## Enforcement

Run `scripts/check-brand-identifiers.sh`.

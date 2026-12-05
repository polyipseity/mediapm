---
description: "Use when naming or reviewing MusicBrainz/AcoustID identifiers in Rust or Nickel source."
name: "Brand identifier casing"
applyTo: "src/**/*.rs,src/**/*.ncl,tests/**/*.rs"
---

# Brand identifier casing

| Brand | Code | Wire |
|---|---|---|
| MusicBrainz | `MusicBrainz*` | `musicbrainz` |
| AcoustID | `AcoustId*` | `acoustid` |

Code uses code spelling; prose uses brand. Wire pinned. `Mbid`/`Isrc`/`Http`/`Id3`/`Ffmpeg`/`YtDlp` stay. Run `scripts/check-brand-identifiers.sh`.

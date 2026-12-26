# V16 media contracts for mediapm Nickel config.
#
# Media source, metadata, step, output, and identifier contracts.

let shared = import "../shared/v16.ncl" in
let EnumV16 = shared.EnumV16 in
let IntegerNumberV16 = shared.IntegerNumberV16 in
let NonEmptyStringV16 = shared.NonEmptyStringV16 in
let OutputSaveConfigV16 = shared.OutputSaveConfigV16 in

let MediaMetadataRegexTransformV16 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV16 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV16 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV16 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV16,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV16]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV16 = EnumV16 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV16 = {
  kind | String,
  save | OutputSaveConfigV16 | default = "auto",
  capture_kind | OutputCaptureKindV16 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV16 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV16 = EnumV16 [
  "primary",
  "chapters",
  "subtitles",
  "thumbnails",
  "description",
  "infojson",
  "comment",
  "archive",
  "annotation",
  "links",
]
in

# ||| yt-dlp output variant (mirrors `YtDlpOutputVariantConfig`).
let YtDlpOutputVariantConfigV16 = {
  kind | YtDlpOutputKindV16,
  save | OutputSaveConfigV16 | default = "auto",
  capture_kind | OutputCaptureKindV16 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV16 = std.contract.any_of [
  GenericOutputVariantConfigV16,
  YtDlpOutputVariantConfigV16,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV16 = {
  tool | EnumV16 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV16 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV16 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV16 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV16 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV16 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV16 = EnumV16 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV16 = std.contract.any_of [IdentifierIntentKeywordV16, MbidV16]
in

# ||| ISRC identifier intent.
let IsrcIntentV16 = std.contract.any_of [IdentifierIntentKeywordV16, IsrcV16]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV16 = std.contract.any_of [IdentifierIntentKeywordV16, DiscIdV16]
in

# ||| ISWC identifier intent.
let IswcIntentV16 = std.contract.any_of [IdentifierIntentKeywordV16, IswcV16]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV16 = {
  musicbrainz_recording_id | MbidIntentV16 | default = "required",
  musicbrainz_release_id | MbidIntentV16 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV16 | default = "infer",
  musicbrainz_track_id | MbidIntentV16 | default = "infer",
  isrc | IsrcIntentV16 | default = "infer",
  discid | DiscIdIntentV16 | default = "infer",
  iswc | IswcIntentV16 | default = "infer",
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV16 = {
  description | NonEmptyStringV16 | optional,
  title | NonEmptyStringV16 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV16 | default = {},
  metadata | { _ : MediaMetadataValueV16 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV16 | default = [],
}
in

let _MediaMetadataRegexTransformV16 = MediaMetadataRegexTransformV16 in
let _MediaMetadataVariantBindingV16 = MediaMetadataVariantBindingV16 in
let _MediaMetadataValueV16 = MediaMetadataValueV16 in
let _OutputCaptureKindV16 = OutputCaptureKindV16 in
let _GenericOutputVariantConfigV16 = GenericOutputVariantConfigV16 in
let _YtDlpOutputKindV16 = YtDlpOutputKindV16 in
let _YtDlpOutputVariantConfigV16 = YtDlpOutputVariantConfigV16 in
let _OutputVariantValueV16 = OutputVariantValueV16 in
let _MediaStepSpecV16 = MediaStepSpecV16 in
let _MbidV16 = MbidV16 in
let _IsrcV16 = IsrcV16 in
let _DiscIdV16 = DiscIdV16 in
let _IswcV16 = IswcV16 in
let _IdentifierIntentKeywordV16 = IdentifierIntentKeywordV16 in
let _MbidIntentV16 = MbidIntentV16 in
let _IsrcIntentV16 = IsrcIntentV16 in
let _DiscIdIntentV16 = DiscIdIntentV16 in
let _IswcIntentV16 = IswcIntentV16 in
let _MediaIdentifiersV16 = MediaIdentifiersV16 in
let _MediaSourceSpecV16 = MediaSourceSpecV16 in
{
  MediaMetadataRegexTransformV16 = _MediaMetadataRegexTransformV16,
  MediaMetadataVariantBindingV16 = _MediaMetadataVariantBindingV16,
  MediaMetadataValueV16 = _MediaMetadataValueV16,
  OutputCaptureKindV16 = _OutputCaptureKindV16,
  GenericOutputVariantConfigV16 = _GenericOutputVariantConfigV16,
  YtDlpOutputKindV16 = _YtDlpOutputKindV16,
  YtDlpOutputVariantConfigV16 = _YtDlpOutputVariantConfigV16,
  OutputVariantValueV16 = _OutputVariantValueV16,
  MediaStepSpecV16 = _MediaStepSpecV16,
  MbidV16 = _MbidV16,
  IsrcV16 = _IsrcV16,
  DiscIdV16 = _DiscIdV16,
  IswcV16 = _IswcV16,
  IdentifierIntentKeywordV16 = _IdentifierIntentKeywordV16,
  MbidIntentV16 = _MbidIntentV16,
  IsrcIntentV16 = _IsrcIntentV16,
  DiscIdIntentV16 = _DiscIdIntentV16,
  IswcIntentV16 = _IswcIntentV16,
  MediaIdentifiersV16 = _MediaIdentifiersV16,
  MediaSourceSpecV16 = _MediaSourceSpecV16,
}

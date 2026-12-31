# V21 document schema contracts for mediapm Nickel config.
#
# v21 renames `runtime.paths.conductor_schema_dir` to
# `runtime.paths.conductor_schema_dir` to
# `runtime.paths.conductor_schemas_dir` and `runtime.paths.mediapm_schema_dir`
# to `runtime.paths.mediapm_schemas_dir`. Migration preserves explicit values
# verbatim and leaves omitted keys omitted.
#
# This is the self-contained v21 schema contract. It defines the shared
# primitives, per-type contracts, migration helpers/edges, and exports the
# aggregate surface consumed by mod.ncl and Rust contract application.
#
# STRICT VERSION SEPARATION: this file is fully self-contained in its version
# role.  No cross-version imports.  `mod.ncl` is the only cross-version file
# and holds only the registry.

# V19 shared primitives for mediapm Nickel config.
#
# Common contracts and helpers used by the v19 per-type modules. This file
# defines no document fields and no migrations; it is imported by the v19
# type modules.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV19 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV19 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV19 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV19 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV19,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV19 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV19 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| True when `s` begins with `prefix`.
let StartsWithV19 = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| One hierarchy path template placeholder: `${media.id}` or
# ||| `${media.metadata.<key>}` with a non-empty key.
let PathTemplatePlaceholderV19 = fun expression =>
  let trimmed = std.string.trim expression in
  trimmed == "media.id"
  || (
    StartsWithV19 "media.metadata." trimmed
    && std.string.length (std.string.trim (std.string.substring 15 (std.string.length trimmed) trimmed)) > 0
  )

in

# ||| Regex capture expansion: `${1}` or `${name}` in a rename replacement.
# ||| The materializer also hands that field to `regex::Regex::replace_all`,
# ||| which expands captures, so this must keep loading.
let RegexCaptureV19 = fun expression =>
  let trimmed = std.string.trim expression in
  let allowed = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_" in
  std.string.length trimmed > 0
  && std.array.fold_left
    (fun valid => fun ch => valid && std.string.contains ch allowed)
    true
    (std.string.characters trimmed)
in

# ||| Builds the template-string contract.  `allow_captures` additionally
# ||| accepts a regex capture expansion, which only a rename replacement can
# ||| hold.  The contract validates syntax without resolving any reference: a
# ||| key that no metadata entry defines is a materialization error, not a load
# ||| error.
let TemplateStringBodyV19 = fun allow_captures =>
  std.contract.custom (fun _label value =>
    if !std.is_string value then
      'Error { message = "must be a template string, not %{std.to_string (std.typeof value)}" }
    else
      let result =
        std.array.fold_left
          (fun state => fun piece =>
            if state.error != null then
              state
            else if state.first then
              { first = false, error = null }
            else
              let found = std.string.find "}" piece in
              if std.string.length found.matched == 0 then
                { first = false, error = "unterminated '${' template expression" }
              else
                let expression = std.string.substring 0 found.index piece in
                if PathTemplatePlaceholderV19 expression || (allow_captures && RegexCaptureV19 expression) then
                  { first = false, error = null }
                else
                  { first = false, error = "unsupported template placeholder '${%{std.string.trim expression}}'; expected '${media.id}' or '${media.metadata.<key>}'" })
          { first = true, error = null }
          (std.string.split "${" value)
      in
      if result.error != null then 'Error { message = result.error } else 'Ok value
  )
in

# ||| Template string for a hierarchy path component: `${media.id}` and
# ||| `${media.metadata.<key>}` placeholders only.
let TemplateStringV19 = TemplateStringBodyV19 false in

# ||| Template string for a rename-rule replacement: the same placeholders
# ||| plus regex capture expansions (`${1}`, `${name}`), which
# ||| `regex::Regex::replace_all` also expands in that field.
let RenameReplacementV19 = TemplateStringBodyV19 true in

# ||| Path contract: a single path component template string or an array of
# path component template strings (mirrors `HierarchyPath`'s serde shape).
let PathV19 = std.contract.any_of [TemplateStringV19, Array TemplateStringV19]
in

# ||| Global path-sanitization policy (`"default"` | `false` | object).
# ||| `"default"` uses the built-in reserved-character map. `false` disables.
# ||| An object replaces the built-in map directly (no layering/merging).
let SanitizePathsConfigV19 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "default"),
  std.contract.from_predicate (fun value => value == false),
  { _ : String },
]
in

# ||| Per-node name/path-component sanitization policy.
# ||| `"inherit"` follows the active path policy. `"default"` uses the built-in
# ||| map. `false` disables. An object replaces the map directly (no layering).
let SanitizeNamesConfigV19 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  std.contract.from_predicate (fun value => value == "default"),
  std.contract.from_predicate (fun value => value == false),
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV19 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV19 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV19 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV19,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV19 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV19,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV19 = EnumV19 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV19 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV19,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV19 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV19 = std.contract.any_of [
  ToolRecheckSpellingV19,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
# ||| `pure` is an explicit override: `true` forces pure, `false` forces impure,
# ||| and absence inherits the preset/registry default.
let ToolRuntimeOverrideV19 = {
  pure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV19 | optional,
  max_retries | NonNegativeIntegerV19 | optional,
}
in

# ||| Per-tool runtime overrides (v21 active contract).
let ToolRuntimeOverrideV21 = {
  pure | Bool | optional,
  inherited_env_vars | Array String | optional,
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV19 | optional,
  max_retries | NonNegativeIntegerV19 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV19 = {
  version_spec
    | ConfigVersionSpecV19
    | optional,
  dependencies | { _ : ConfigVersionSpecV19 } | default = {},
  recheck_seconds | ToolRecheckV19 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV19 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV19 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV19 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV19 | optional,
}
in

# ||| Tool requirement (v21 active contract).
let ToolRequirementV21 = {
  version_spec
    | ConfigVersionSpecV19
    | optional,
  dependencies | { _ : ConfigVersionSpecV19 } | optional,
  recheck_seconds | ToolRecheckV19 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV19 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV19 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV19 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV21 | optional,
}
in

# --- media ---


let MediaMetadataRegexTransformV19 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV19 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV19 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV19 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV19,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV19]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV19 = EnumV19 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV19 = {
  kind | String,
  save | OutputSaveConfigV19 | default = "auto",
  capture_kind | OutputCaptureKindV19 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV19 | optional,
  extension | String | optional,
}
in

# ||| Generic output variant (v21 active contract).
# |||
# ||| Defaulted fields are optional so omission stays absent; Rust typed
# ||| defaults own effective values.
let GenericOutputVariantConfigV21 = {
  kind | String,
  save | OutputSaveConfigV19 | optional,
  capture_kind | OutputCaptureKindV19 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV19 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV19 = EnumV19 [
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
let YtDlpOutputVariantConfigV19 = {
  kind | YtDlpOutputKindV19,
  save | OutputSaveConfigV19 | default = "auto",
  capture_kind | OutputCaptureKindV19 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| yt-dlp output variant (v21 active contract).
let YtDlpOutputVariantConfigV21 = {
  kind | YtDlpOutputKindV19,
  save | OutputSaveConfigV19 | optional,
  capture_kind | OutputCaptureKindV19 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV19 = std.contract.any_of [
  GenericOutputVariantConfigV19,
  YtDlpOutputVariantConfigV19,
]
in

# ||| Output variant value (v21 active contract).
let OutputVariantValueV21 = std.contract.any_of [
  GenericOutputVariantConfigV21,
  YtDlpOutputVariantConfigV21,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV19 = {
  tool | EnumV19 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV19 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Media step (v21 active contract).
let MediaStepSpecV21 = {
  tool | EnumV19 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | optional,
  output_variants | { _ : OutputVariantValueV21 } | optional,
  options | { _ : String } | optional,
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV19 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV19 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV19 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV19 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV19 = EnumV19 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV19 = std.contract.any_of [IdentifierIntentKeywordV19, MbidV19]
in

# ||| ISRC identifier intent.
let IsrcIntentV19 = std.contract.any_of [IdentifierIntentKeywordV19, IsrcV19]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV19 = std.contract.any_of [IdentifierIntentKeywordV19, DiscIdV19]
in

# ||| ISWC identifier intent.
let IswcIntentV19 = std.contract.any_of [IdentifierIntentKeywordV19, IswcV19]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV19 = {
  musicbrainz_recording_id | MbidIntentV19 | default = "required",
  musicbrainz_release_id | MbidIntentV19 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV19 | default = "infer",
  musicbrainz_track_id | MbidIntentV19 | default = "infer",
  isrc | IsrcIntentV19 | default = "infer",
  discid | DiscIdIntentV19 | default = "infer",
  iswc | IswcIntentV19 | default = "infer",
}
in

# ||| Flat source-level identifier record (v21 active contract).
# |||
# ||| Omitted fields stay absent; Rust typed defaults own effective values.
let MediaIdentifiersV21 = {
  musicbrainz_recording_id | MbidIntentV19 | optional,
  musicbrainz_release_id | MbidIntentV19 | optional,
  musicbrainz_release_group_id | MbidIntentV19 | optional,
  musicbrainz_track_id | MbidIntentV19 | optional,
  isrc | IsrcIntentV19 | optional,
  discid | DiscIdIntentV19 | optional,
  iswc | IswcIntentV19 | optional,
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV19 = {
  description | NonEmptyStringV19 | optional,
  title | NonEmptyStringV19 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV19 | default = {},
  metadata | { _ : MediaMetadataValueV19 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV19 | default = [],
}
in

# ||| Media source spec (v21 active contract).
# |||
# ||| Omitted fields/groups stay absent; Rust typed defaults own effective values.
let MediaSourceSpecV21 = {
  description | NonEmptyStringV19 | optional,
  title | NonEmptyStringV19 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV21 | optional,
  metadata | { _ : MediaMetadataValueV19 } | optional,
  variant_hashes | { _ : String } | optional,
  steps | Array MediaStepSpecV21 | optional,
}
in

# --- hierarchy ---


# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV19 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV19 = {
  path | PathV19 | default = "",
  kind | EnumV19 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV19,
  } | default = [],
  format | EnumV19 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV19 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV19 | optional,
  children | Array HierarchyNodeV19 | default = [],
}
in

# ||| Hierarchy node (v21 active contract).
# |||
# ||| Defaulted fields are optional so omission stays absent; Rust typed
# ||| defaults own effective values.
let rec HierarchyNodeV21 = {
  path | PathV19 | optional,
  kind | EnumV19 ["folder", "media", "media_folder", "playlist"] | optional,
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | optional,
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV19,
  } | optional,
  format | EnumV19 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV19 | optional,
    },
  ]) | optional,
  sanitize_names | SanitizeNamesConfigV19 | optional,
  children | Array HierarchyNodeV21 | optional,
}
in


# --- runtime ---


# ||| Parameterless verify strategy: a boolean, or an empty object.
let ParameterlessVerifyStrategyV19 =
  std.contract.any_of [
    Bool,
    std.contract.from_predicate (fun value =>
      std.is_record value && std.record.length value == 0
    ),
  ]
in

# ||| Sample denominator: a whole number at least 1 that the CAS can hold.
let VerifySampleDenominatorV19 =
  std.contract.from_predicate (fun value =>
    std.is_number value
      && value == std.number.floor value
      && value >= 1
      && value <= 4294967295
  )
in

# ||| Sample strategy: a boolean, or `{ denominator }`.
let SampleVerifyStrategyV19 =
  std.contract.any_of [
    Bool,
    { denominator | VerifySampleDenominatorV19 },
  ]
in

# ||| Stale timeout: a whole number of seconds at least 1.
let StaleVerifyTimeoutV19 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 1
  )
in

# ||| Stale strategy: a boolean, or `{ timeout_seconds }`.
let StaleVerifyStrategyV19 =
  std.contract.any_of [
    Bool,
    { timeout_seconds | StaleVerifyTimeoutV19 },
  ]
in

# ||| Verify-on-read policy object. Every strategy is optional: a partial
# ||| object keeps the defaults of the strategies it omits.
let VerifyOnReadConfigV19 = {
  always | ParameterlessVerifyStrategyV19 | optional,
  modified | ParameterlessVerifyStrategyV19 | optional,
  sample | SampleVerifyStrategyV19 | optional,
  stale | StaleVerifyStrategyV19 | optional,
}
in

# ||| A verify-on-read policy value: `false`, `true`, or the strategy object.
let VerifyOnReadValueV19 =
  std.contract.any_of [
    Bool,
    VerifyOnReadConfigV19,
  ]
in

# ||| Runtime path configuration (mediapm context).
# ||| Paths are the one gathered section. Every path key carries its owner
# ||| prefix (`cas_*`, `conductor_*`, or `mediapm_*`) matching the owning
# ||| runtime block. `conductor_dir` is rejected in mediapm context; the
# ||| conductor schema rejects `mediapm_dir` and all `mediapm_*` keys.
let RuntimePathsConfigV19 = {
  # CAS-owned (conductor-schema-hosted) path fields.
  cas_store_dir | String | optional,
  # Conductor-owned path fields.
  conductor_cache_dir | String | optional,
  conductor_config_file | String | optional,
  conductor_env_example_file | String | optional,
  conductor_env_file | String | optional,
  conductor_gitignore_file | String | optional,
  conductor_provisioned_tools_dir | String | optional,
  conductor_schema_dir | String | optional,
  conductor_state_config_file | String | optional,
  conductor_step_outputs_dir | String | optional,
  # Mediapm-owned path fields.
  mediapm_auth_file | String | optional,
  mediapm_cache_dir | String | optional,
  mediapm_dir | String | optional,
  mediapm_env_generated_file | String | optional,
  mediapm_generated_conductor_config_file | String | optional,
  mediapm_hierarchy_root_dir | String | optional,
  mediapm_schemas_dir | String | optional,
  mediapm_state_config_file | String | optional,
}
in

# ||| Runtime path configuration (mediapm context, v21).
# ||| v21 renames `conductor_schema_dir` to `conductor_schemas_dir` and
# ||| `mediapm_schemas_dir` to `mediapm_schemas_dir`.
let RuntimePathsConfigV21 = {
  # CAS-owned (conductor-schema-hosted) path fields.
  cas_store_dir | String | optional,
  # Conductor-owned path fields.
  conductor_cache_dir | String | optional,
  conductor_config_file | String | optional,
  conductor_env_example_file | String | optional,
  conductor_env_file | String | optional,
  conductor_gitignore_file | String | optional,
  conductor_provisioned_tools_dir | String | optional,
  conductor_schemas_dir | String | optional,
  conductor_state_config_file | String | optional,
  conductor_step_outputs_dir | String | optional,
  # Mediapm-owned path fields.
  mediapm_auth_file | String | optional,
  mediapm_cache_dir | String | optional,
  mediapm_dir | String | optional,
  mediapm_env_generated_file | String | optional,
  mediapm_generated_conductor_config_file | String | optional,
  mediapm_hierarchy_root_dir | String | optional,
  mediapm_schemas_dir | String | optional,
  mediapm_state_config_file | String | optional,
}
in

# ||| Runtime materialization configuration (mediapm-owned).
let RuntimeMaterializationConfigV19 = {
  sanitize_paths | SanitizePathsConfigV19 | default = "default",
  strategy_order
    | Array (EnumV19 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
}
in

# ||| Runtime materialization configuration (v21 active contract).
let RuntimeMaterializationConfigV21 = {
  sanitize_paths | SanitizePathsConfigV19 | optional,
  strategy_order
    | Array (EnumV19 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
}
in

# ||| mediapm auth configuration (mediapm-owned).
# ||| `refresh_expired_login` generalizes the old `auto_refresh` flag: any auth
# ||| mechanism that can refresh an expired login uses this option.
# ||| `cache_ttl_seconds` generalizes the old identity cache TTL.
let RuntimeMediapmAuthConfigV19 = {
  cache_ttl_seconds | IntegerNumberV19 | optional,
  refresh_expired_login | Bool | optional,
}
in

# ||| mediapm auth configuration (v21 active contract).
let RuntimeMediapmAuthConfigV21 = {
  cache_ttl_seconds | IntegerNumberV19 | optional,
  refresh_expired_login | Bool | optional,
}
in

# ||| mediapm-owned runtime settings.
let RuntimeMediapmConfigV19 = {
  auth | RuntimeMediapmAuthConfigV19 | default = {},
  materialization | RuntimeMaterializationConfigV19 | default = {},
  metadata_cache_ttl_seconds | IntegerNumberV19 | optional,
}
in

# ||| mediapm-owned runtime settings (v21 active contract).
let RuntimeMediapmConfigV21 = {
  auth | RuntimeMediapmAuthConfigV21 | optional,
  materialization | RuntimeMaterializationConfigV21 | optional,
  metadata_cache_ttl_seconds | IntegerNumberV19 | optional,
}
in

# ||| Runtime environment configuration.
let RuntimeEnvironmentConfigV19 = {
  platform_inherited_env_vars | {
    linux | Array NonEmptyStringV19 | optional,
    macos | Array NonEmptyStringV19 | optional,
    windows | Array NonEmptyStringV19 | optional,
  } | optional,
}
in

# ||| Runtime environment configuration (v21 active contract).
let RuntimeEnvironmentConfigV21 = {
  platform_inherited_env_vars | {
    linux | Array NonEmptyStringV19 | optional,
    macos | Array NonEmptyStringV19 | optional,
    windows | Array NonEmptyStringV19 | optional,
  } | optional,
}
in

# ||| Conductor-owned provisioned-tool settings.
let RuntimeConductorProvisionedToolsConfigV19 = {
  payload_staging_strategy | PayloadStagingV19 | optional,
  ttl_seconds | IntegerNumberV19 | optional,
}
in

# ||| Conductor-owned provisioned-tool settings (v21 active contract).
let RuntimeConductorProvisionedToolsConfigV21 = {
  payload_staging_strategy | PayloadStagingV19 | optional,
  ttl_seconds | IntegerNumberV19 | optional,
}
in

# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV19 = {
  require_generated_format | Bool | optional,
  use_secret | Bool | optional,
}
in

# ||| Instance-key secret policy (v21 active contract).
let InstanceKeySecretConfigV21 = {
  require_generated_format | Bool | optional,
  use_secret | Bool | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV19 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV19,
]
in

# ||| Step-output policy (v20: `enabled` replaces `save`).
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`enabled` true, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV20 = {
  retention_seconds | NullableRetentionSecondsV19 | optional,
  enabled | Bool | optional,
}
in

# ||| Step-output policy (v21 active contract).
let StepOutputConfigV21 = {
  retention_seconds | NullableRetentionSecondsV19 | optional,
  enabled | Bool | optional,
}
in

# ||| Conductor-owned runtime settings (mediapm context carries the same shape
# ||| as the conductor schema).
let RuntimeConductorConfigV20 = {
  environment | RuntimeEnvironmentConfigV19 | default = {},
  instance_key_secret | InstanceKeySecretConfigV19 | default = {},
  instance_ttl_seconds | IntegerNumberV19 | optional,
  maintenance_interval_seconds | IntegerNumberV19 | optional,
  provisioned_tools | RuntimeConductorProvisionedToolsConfigV19 | default = {},
  step_outputs | StepOutputConfigV20 | default = {},
}
in

# ||| Conductor-owned runtime settings (v21 active contract).
let RuntimeConductorConfigV21 = {
  environment | RuntimeEnvironmentConfigV21 | optional,
  instance_key_secret | InstanceKeySecretConfigV21 | optional,
  instance_ttl_seconds | IntegerNumberV19 | optional,
  maintenance_interval_seconds | IntegerNumberV19 | optional,
  provisioned_tools | RuntimeConductorProvisionedToolsConfigV21 | optional,
  step_outputs | StepOutputConfigV21 | optional,
}
in

# ||| CAS-owned runtime settings (hosted in conductor/mediapm config schemas).
let RuntimeCasConfigV19 = {
  maintenance_interval_seconds | IntegerNumberV19 | optional,
  reconstructed_cache_ttl_seconds | IntegerNumberV19 | optional,
  verify_on_read | VerifyOnReadValueV19 | optional,
}
in

# ||| CAS-owned runtime settings (v21 active contract).
let RuntimeCasConfigV21 = {
  maintenance_interval_seconds | IntegerNumberV19 | optional,
  reconstructed_cache_ttl_seconds | IntegerNumberV19 | optional,
  verify_on_read | VerifyOnReadValueV19 | optional,
}
in

# ||| Runtime storage (mediapm v20). Closed: unknown/misspelt keys fail.
# ||| No top-level `runtime.tools` and no top-level `auth`.
let MediaRuntimeStorageV20 = {
  cas | RuntimeCasConfigV19 | default = {},
  conductor | RuntimeConductorConfigV20 | default = {},
  mediapm | RuntimeMediapmConfigV19 | default = {},
  paths | RuntimePathsConfigV19 | default = {},
}
in

# ||| Runtime storage (mediapm v21). Closed: unknown/misspelt keys fail.
# ||| No top-level `runtime.tools` and no top-level `auth`.
let MediaRuntimeStorageV21 = {
  cas | RuntimeCasConfigV21 | optional,
  conductor | RuntimeConductorConfigV21 | optional,
  mediapm | RuntimeMediapmConfigV21 | optional,
  paths | RuntimePathsConfigV21 | optional,
}
in

# --- document ---


# ||| mediapm V20 document. Closed: no open `..` tail. `version` must be a
# ||| non-negative integer. No `state` field: state is managed separately via
# ||| `state.json` and is not part of the config surface.
let MediaPmDocumentV20 = {
  hierarchy | Array HierarchyNodeV19 | default = [],
  media | { _ : MediaSourceSpecV19 } | default = {},
  runtime | MediaRuntimeStorageV20 | default = {},
  tools | { _ : ToolRequirementV19 } | default = {},
  version | IntegerNumberV19,
}
in

# ||| mediapm V21 document. Closed: no open `..` tail. `version` must be a
# ||| non-negative integer. No `state` field: state is managed separately via
# ||| `state.json` and is not part of the config surface.
let MediaPmDocumentV21 = {
  hierarchy | Array HierarchyNodeV21 | optional,
  media | { _ : MediaSourceSpecV21 } | optional,
  runtime | MediaRuntimeStorageV21 | optional,
  tools | { _ : ToolRequirementV21 } | optional,
  version | IntegerNumberV19,
}
in


# --- migration ---

# Export aliases used by the final record.
let _media_pm_document_v20 = MediaPmDocumentV20 in
let _media_pm_document_v21 = MediaPmDocumentV21 in
let _config_version_spec_v19 = ConfigVersionSpecV19 in
let _version_spec_v19 = VersionSpecV19 in
let _tool_requirement_v19 = ToolRequirementV19 in
let _tool_requirement_v21 = ToolRequirementV21 in
let _media_runtime_storage_v20 = MediaRuntimeStorageV20 in
let _media_runtime_storage_v21 = MediaRuntimeStorageV21 in
let _hierarchy_node_v19 = HierarchyNodeV19 in
let _hierarchy_node_v21 = HierarchyNodeV21 in
let _media_source_spec_v19 = MediaSourceSpecV19 in
let _media_source_spec_v21 = MediaSourceSpecV21 in
let _media_step_spec_v19 = MediaStepSpecV19 in
let _media_step_spec_v21 = MediaStepSpecV21 in
let _output_variant_value_v19 = OutputVariantValueV19 in
let _output_variant_value_v21 = OutputVariantValueV21 in
let _sanitize_paths_config_v19 = SanitizePathsConfigV19 in
let _sanitize_names_config_v19 = SanitizeNamesConfigV19 in
let _payload_staging_v19 = PayloadStagingV19 in
let _config_payload_staging_v19 = ConfigPayloadStagingV19 in
let _instance_key_secret_config_v19 = InstanceKeySecretConfigV19 in
let _instance_key_secret_config_v21 = InstanceKeySecretConfigV21 in
let _step_output_config_v20 = StepOutputConfigV20 in
let _step_output_config_v21 = StepOutputConfigV21 in
let _runtime_conductor_config_v20 = RuntimeConductorConfigV20 in
let _runtime_conductor_config_v21 = RuntimeConductorConfigV21 in
let _runtime_cas_config_v19 = RuntimeCasConfigV19 in
let _runtime_cas_config_v21 = RuntimeCasConfigV21 in
let _runtime_mediapm_config_v19 = RuntimeMediapmConfigV19 in
let _runtime_mediapm_config_v21 = RuntimeMediapmConfigV21 in
let _runtime_materialization_config_v21 = RuntimeMaterializationConfigV21 in
let _runtime_mediapm_auth_config_v21 = RuntimeMediapmAuthConfigV21 in
let _runtime_environment_config_v21 = RuntimeEnvironmentConfigV21 in
let _runtime_conductor_provisioned_tools_config_v21 = RuntimeConductorProvisionedToolsConfigV21 in
let _tool_runtime_override_v21 = ToolRuntimeOverrideV21 in
let _media_identifiers_v21 = MediaIdentifiersV21 in
let _runtime_paths_config_v19 = RuntimePathsConfigV19 in
let _runtime_paths_config_v21 = RuntimePathsConfigV21 in

let field_or_v19 = fun name fallback record =>
  if std.record.has_field name record then std.record.get name record else fallback
in

let drop_field_v19 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| Migrates one v18 mediapm document to v19.
# |||
# ||| Renames tool runtime override `impure` to `pure` (inverted meaning).
let migrate_v18_to_v19_fn = fun data =>
  let migrate_tool_runtime = fun rt =>
    if !std.is_record rt then
      rt
    else if std.record.has_field "pure" rt then
      rt
    else if std.record.has_field "impure" rt then
      (drop_field_v19 "impure" rt) & { pure = !rt.impure }
    else
      rt
  in
  let migrate_tool = fun tool =>
    if std.is_record tool && std.record.has_field "runtime" tool && std.is_record tool.runtime then
      (drop_field_v19 "runtime" tool) & { runtime = migrate_tool_runtime tool.runtime }
    else
      tool
  in
  let base = drop_field_v19 "version" (drop_field_v19 "tools" data) in
  base
  & (if std.record.has_field "tools" data then
      {
        tools =
          if std.is_record data.tools then
            data.tools |> std.record.map (fun _k => fun v => migrate_tool v)
          else
            data.tools,
      }
    else
      {})
  & { version = 19 }
in

# ||| Migrates one v19 step-output policy to v20 (`save` -> `enabled`).
let migrate_step_output_policy_v19_to_v20 = fun policy =>
  let base = drop_field_v19 "save" policy in
  base
  & (if std.record.has_field "save" policy then { enabled = policy.save } else {})
in

# ||| Migrates one v20 step-output policy to v19 (`enabled` -> `save`).
let migrate_step_output_policy_v20_to_v19 = fun policy =>
  let base = drop_field_v19 "enabled" policy in
  base
  & (if std.record.has_field "enabled" policy then { save = policy.enabled } else {})
in

let migrate_runtime_v19_to_v20 = fun runtime =>
  if std.record.has_field "conductor" runtime && std.is_record runtime.conductor then
    let conductor = runtime.conductor in
    if std.record.has_field "step_outputs" conductor && std.is_record conductor.step_outputs then
      let migrated_conductor =
        (drop_field_v19 "step_outputs" conductor)
        & { step_outputs = migrate_step_output_policy_v19_to_v20 conductor.step_outputs }
      in
      (drop_field_v19 "conductor" runtime) & { conductor = migrated_conductor }
    else
      runtime
  else
    runtime
in

let migrate_runtime_v20_to_v19 = fun runtime =>
  if std.record.has_field "conductor" runtime && std.is_record runtime.conductor then
    let conductor = runtime.conductor in
    if std.record.has_field "step_outputs" conductor && std.is_record conductor.step_outputs then
      let migrated_conductor =
        (drop_field_v19 "step_outputs" conductor)
        & { step_outputs = migrate_step_output_policy_v20_to_v19 conductor.step_outputs }
      in
      (drop_field_v19 "conductor" runtime) & { conductor = migrated_conductor }
    else
      runtime
  else
    runtime
in

# ||| Migrates one v19 mediapm document to v20.
let migrate_v19_to_v20_fn = fun data =>
  let base = drop_field_v19 "version" data in
  let migrated =
    if std.record.has_field "runtime" data && std.is_record data.runtime then
      (drop_field_v19 "runtime" base) & { runtime = migrate_runtime_v19_to_v20 data.runtime }
    else
      base
  in
  migrated & { version = 20 }
in

# ||| Migrates one v20 mediapm document to v19.
let migrate_v20_to_v19_fn = fun data =>
  let base = drop_field_v19 "version" data in
  let migrated =
    if std.record.has_field "runtime" data && std.is_record data.runtime then
      (drop_field_v19 "runtime" base) & { runtime = migrate_runtime_v20_to_v19 data.runtime }
    else
      base
  in
  migrated & { version = 19 }
in

# ||| Migrates a v20 runtime config to v21 (schema dir renames).
let migrate_runtime_v20_to_v21 = fun runtime =>
  if std.record.has_field "paths" runtime && std.is_record runtime.paths then
    let paths = runtime.paths in
    let migrated_paths =
      (if std.record.has_field "conductor_schema_dir" paths then
        (drop_field_v19 "conductor_schema_dir" paths) & { conductor_schemas_dir = paths.conductor_schema_dir }
      else
        paths)
    in
    let migrated_paths2 =
      if std.record.has_field "mediapm_schema_dir" migrated_paths then
        (drop_field_v19 "mediapm_schema_dir" migrated_paths) & { mediapm_schemas_dir = migrated_paths.mediapm_schema_dir }
      else
        migrated_paths
    in
    (drop_field_v19 "paths" runtime) & { paths = migrated_paths2 }
  else
    runtime
in

# ||| Migrates a v21 runtime config to v20 (schema dir renames).
let migrate_runtime_v21_to_v20 = fun runtime =>
  if std.record.has_field "paths" runtime && std.is_record runtime.paths then
    let paths = runtime.paths in
    let migrated_paths =
      (if std.record.has_field "conductor_schemas_dir" paths then
        (drop_field_v19 "conductor_schemas_dir" paths) & { conductor_schema_dir = paths.conductor_schemas_dir }
      else
        paths)
    in
    let migrated_paths2 =
      if std.record.has_field "mediapm_schemas_dir" migrated_paths then
        (drop_field_v19 "mediapm_schemas_dir" migrated_paths) & { mediapm_schema_dir = migrated_paths.mediapm_schemas_dir }
      else
        migrated_paths
    in
    (drop_field_v19 "paths" runtime) & { paths = migrated_paths2 }
  else
    runtime
in

# ||| Migrates one v20 mediapm document to v21.
let migrate_v20_to_v21_fn = fun data =>
  let base = drop_field_v19 "version" data in
  let migrated =
    if std.record.has_field "runtime" data && std.is_record data.runtime then
      (drop_field_v19 "runtime" base) & { runtime = migrate_runtime_v20_to_v21 data.runtime }
    else
      base
  in
  migrated & { version = 21 }
in

# ||| Migrates one v21 mediapm document to v20.
let migrate_v21_to_v20_fn = fun data =>
  let base = drop_field_v19 "version" data in
  let migrated =
    if std.record.has_field "runtime" data && std.is_record data.runtime then
      (drop_field_v19 "runtime" base) & { runtime = migrate_runtime_v21_to_v20 data.runtime }
    else
      base
  in
  migrated & { version = 20 }
in

{
  # ||| Validates one V21 mediapm document against the active contract.
  # |||
  # ||| Omitted optional fields stay absent; Rust typed defaults own effective
  # ||| runtime values.
  validate_document_v21 = fun document => document | _media_pm_document_v21,
  # ||| The V21 document envelope contract (unwrapped).
  envelope_contract_v21 = _media_pm_document_v21,
  # ||| Migrates one V20 document to V21.
  migrate_v20_to_v21 = migrate_v20_to_v21_fn,
  # ||| Migrates one V21 document to V20.
  migrate_v21_to_v20 = migrate_v21_to_v20_fn,
  MbidV19 = MbidV19,
  IsrcV19 = IsrcV19,
  DiscIdV19 = DiscIdV19,
  IswcV19 = IswcV19,
  MbidIntentV19 = MbidIntentV19,
  IsrcIntentV19 = IsrcIntentV19,
  DiscIdIntentV19 = DiscIdIntentV19,
  IswcIntentV19 = IswcIntentV19,
  MediaIdentifiersV19 = MediaIdentifiersV19,
  PayloadStagingV19 = _payload_staging_v19,
  ConfigPayloadStagingV19 = _config_payload_staging_v19,
  InstanceKeySecretConfigV19 = _instance_key_secret_config_v19,
  StepOutputConfigV20 = _step_output_config_v20,
  MediaPmDocumentV21 = _media_pm_document_v21,
  ConfigVersionSpecV19 = _config_version_spec_v19,
  VersionSpecV19 = _version_spec_v19,
  ToolRequirementV19 = _tool_requirement_v19,
  MediaRuntimeStorageV21 = _media_runtime_storage_v21,
  HierarchyNodeV19 = _hierarchy_node_v19,
  MediaSourceSpecV19 = _media_source_spec_v19,
  MediaStepSpecV19 = _media_step_spec_v19,
  OutputVariantValueV19 = _output_variant_value_v19,
  SanitizePathsConfigV19 = _sanitize_paths_config_v19,
  SanitizeNamesConfigV19 = _sanitize_names_config_v19,
  RuntimeConductorConfigV20 = _runtime_conductor_config_v20,
  RuntimeCasConfigV19 = _runtime_cas_config_v19,
  RuntimeMediapmConfigV19 = _runtime_mediapm_config_v19,
  RuntimePathsConfigV21 = _runtime_paths_config_v21,
  # v21 active-contract exports (omission-preserving; no Rust-default materialization).
  MediaPmDocumentV21Active = _media_pm_document_v21,
  MediaRuntimeStorageV21Active = _media_runtime_storage_v21,
  HierarchyNodeV21 = _hierarchy_node_v21,
  MediaSourceSpecV21 = _media_source_spec_v21,
  MediaStepSpecV21 = _media_step_spec_v21,
  OutputVariantValueV21 = _output_variant_value_v21,
  MediaIdentifiersV21 = _media_identifiers_v21,
  ToolRequirementV21 = _tool_requirement_v21,
  ToolRuntimeOverrideV21 = _tool_runtime_override_v21,
  RuntimeMediapmConfigV21 = _runtime_mediapm_config_v21,
  RuntimeMediapmAuthConfigV21 = _runtime_mediapm_auth_config_v21,
  RuntimeMaterializationConfigV21 = _runtime_materialization_config_v21,
  RuntimeConductorConfigV21 = _runtime_conductor_config_v21,
  RuntimeEnvironmentConfigV21 = _runtime_environment_config_v21,
  RuntimeConductorProvisionedToolsConfigV21 = _runtime_conductor_provisioned_tools_config_v21,
  InstanceKeySecretConfigV21 = _instance_key_secret_config_v21,
  StepOutputConfigV21 = _step_output_config_v21,
  RuntimeCasConfigV21 = _runtime_cas_config_v21,
}

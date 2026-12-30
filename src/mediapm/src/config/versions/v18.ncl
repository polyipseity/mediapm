# V18 document schema contracts for mediapm Nickel config.

# V18 is the target schema for the F2/F3 config reorganization. It is wired
# into the migration/contract registry but is not the active runtime version
# until MEDIAPM_DOCUMENT_VERSION is bumped.
#
# STRICT closed-contract surface (S-C1..S-C7 shape): every record is closed
# (unknown fields are rejected at evaluation time instead of being silently
# dropped or passed through to the Rust deserializer), numeric fields that
# map to Rust integer types carry an integer guard, and string-enum fields
# map to the exact Rust enum wire values.
#
# This is the self-contained v18 schema contract. It defines the shared
# primitives, per-type contracts, migration helpers/edges, and exports the
# aggregate surface consumed by mod.ncl and Rust contract application.
#
# STRICT VERSION SEPARATION: this file is fully self-contained in its version
# role and uses exclusively `*V18`-suffixed contract names.  No `*V1`..`*V15`
# names, no cross-version imports.  `mod.ncl` is the only cross-version file
# and holds only the registry.

# V18 shared primitives for mediapm Nickel config.
#
# Common contracts and helpers used by the v18 per-type modules. This file
# defines no document fields and no migrations; it is imported by the v18
# type modules.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV18 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV18 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV18 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV18 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV18,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV18 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV18 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| True when `s` begins with `prefix`.
let StartsWithV18 = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| One hierarchy path template placeholder: `${media.id}` or
# ||| `${media.metadata.<key>}` with a non-empty key.
let PathTemplatePlaceholderV18 = fun expression =>
  let trimmed = std.string.trim expression in
  trimmed == "media.id"
  || (
    StartsWithV18 "media.metadata." trimmed
    && std.string.length (std.string.trim (std.string.substring 15 (std.string.length trimmed) trimmed)) > 0
  )

in

# ||| Regex capture expansion: `${1}` or `${name}` in a rename replacement.
# ||| The materializer also hands that field to `regex::Regex::replace_all`,
# ||| which expands captures, so this must keep loading.
let RegexCaptureV18 = fun expression =>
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
let TemplateStringBodyV18 = fun allow_captures =>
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
                if PathTemplatePlaceholderV18 expression || (allow_captures && RegexCaptureV18 expression) then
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
let TemplateStringV18 = TemplateStringBodyV18 false in

# ||| Template string for a rename-rule replacement: the same placeholders
# ||| plus regex capture expansions (`${1}`, `${name}`), which
# ||| `regex::Regex::replace_all` also expands in that field.
let RenameReplacementV18 = TemplateStringBodyV18 true in

# ||| Path contract: a single path component template string or an array of
# path component template strings (mirrors `HierarchyPath`'s serde shape).
let PathV18 = std.contract.any_of [TemplateStringV18, Array TemplateStringV18]
in

# ||| Global path-sanitization policy (`"default"` | `false` | object).
# ||| `"default"` uses the built-in reserved-character map. `false` disables.
# ||| An object replaces the built-in map directly (no layering/merging).
let SanitizePathsConfigV18 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "default"),
  std.contract.from_predicate (fun value => value == false),
  { _ : String },
]
in

# ||| Per-node name/path-component sanitization policy.
# ||| `"inherit"` follows the active path policy. `"default"` uses the built-in
# ||| map. `false` disables. An object replaces the map directly (no layering).
let SanitizeNamesConfigV18 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  std.contract.from_predicate (fun value => value == "default"),
  std.contract.from_predicate (fun value => value == false),
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV18 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV18 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV18 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV18,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV18 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV18,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV18 = EnumV18 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV18 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV18,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV18 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV18 = std.contract.any_of [
  ToolRecheckSpellingV18,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV18 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV18 | optional,
  max_retries | NonNegativeIntegerV18 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV18 = {
  version_spec
    | ConfigVersionSpecV18
    | optional,
  dependencies | { _ : ConfigVersionSpecV18 } | default = {},
  recheck_seconds | ToolRecheckV18 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV18 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV18 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV18 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV18 | optional,
}
in

# --- media ---


let MediaMetadataRegexTransformV18 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV18 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV18 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV18 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV18,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV18]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV18 = EnumV18 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV18 = {
  kind | String,
  save | OutputSaveConfigV18 | default = "auto",
  capture_kind | OutputCaptureKindV18 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV18 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV18 = EnumV18 [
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
let YtDlpOutputVariantConfigV18 = {
  kind | YtDlpOutputKindV18,
  save | OutputSaveConfigV18 | default = "auto",
  capture_kind | OutputCaptureKindV18 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV18 = std.contract.any_of [
  GenericOutputVariantConfigV18,
  YtDlpOutputVariantConfigV18,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV18 = {
  tool | EnumV18 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV18 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV18 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV18 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV18 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV18 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV18 = EnumV18 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV18 = std.contract.any_of [IdentifierIntentKeywordV18, MbidV18]
in

# ||| ISRC identifier intent.
let IsrcIntentV18 = std.contract.any_of [IdentifierIntentKeywordV18, IsrcV18]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV18 = std.contract.any_of [IdentifierIntentKeywordV18, DiscIdV18]
in

# ||| ISWC identifier intent.
let IswcIntentV18 = std.contract.any_of [IdentifierIntentKeywordV18, IswcV18]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV18 = {
  musicbrainz_recording_id | MbidIntentV18 | default = "required",
  musicbrainz_release_id | MbidIntentV18 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV18 | default = "infer",
  musicbrainz_track_id | MbidIntentV18 | default = "infer",
  isrc | IsrcIntentV18 | default = "infer",
  discid | DiscIdIntentV18 | default = "infer",
  iswc | IswcIntentV18 | default = "infer",
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV18 = {
  description | NonEmptyStringV18 | optional,
  title | NonEmptyStringV18 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV18 | default = {},
  metadata | { _ : MediaMetadataValueV18 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV18 | default = [],
}
in

# --- hierarchy ---


# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV18 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV18 = {
  path | PathV18 | default = "",
  kind | EnumV18 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV18,
  } | default = [],
  format | EnumV18 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV18 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV18 | optional,
  children | Array HierarchyNodeV18 | default = [],
}
in


# --- runtime ---


# ||| Parameterless verify strategy: a boolean, or an empty object.
let ParameterlessVerifyStrategyV18 =
  std.contract.any_of [
    Bool,
    std.contract.from_predicate (fun value =>
      std.is_record value && std.record.length value == 0
    ),
  ]
in

# ||| Sample denominator: a whole number at least 1 that the CAS can hold.
let VerifySampleDenominatorV18 =
  std.contract.from_predicate (fun value =>
    std.is_number value
      && value == std.number.floor value
      && value >= 1
      && value <= 4294967295
  )
in

# ||| Sample strategy: a boolean, or `{ denominator }`.
let SampleVerifyStrategyV18 =
  std.contract.any_of [
    Bool,
    { denominator | VerifySampleDenominatorV18 },
  ]
in

# ||| Stale timeout: a whole number of seconds at least 1.
let StaleVerifyTimeoutV18 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 1
  )
in

# ||| Stale strategy: a boolean, or `{ timeout_seconds }`.
let StaleVerifyStrategyV18 =
  std.contract.any_of [
    Bool,
    { timeout_seconds | StaleVerifyTimeoutV18 },
  ]
in

# ||| Verify-on-read policy object. Every strategy is optional: a partial
# ||| object keeps the defaults of the strategies it omits.
let VerifyOnReadConfigV18 = {
  always | ParameterlessVerifyStrategyV18 | optional,
  modified | ParameterlessVerifyStrategyV18 | optional,
  sample | SampleVerifyStrategyV18 | optional,
  stale | StaleVerifyStrategyV18 | optional,
}
in

# ||| A verify-on-read policy value: `false`, `true`, or the strategy object.
let VerifyOnReadValueV18 =
  std.contract.any_of [
    Bool,
    VerifyOnReadConfigV18,
  ]
in

# ||| Runtime path configuration (mediapm context).
# ||| Paths are the one gathered section. Every path key carries its owner
# ||| prefix (`cas_*`, `conductor_*`, or `mediapm_*`) matching the owning
# ||| runtime block. `conductor_dir` is rejected in mediapm context; the
# ||| conductor schema rejects `mediapm_dir` and all `mediapm_*` keys.
let RuntimePathsConfigV18 = {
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
  mediapm_schema_dir | String | optional,
  mediapm_state_config_file | String | optional,
}
in

# ||| Runtime materialization configuration (mediapm-owned).
let RuntimeMaterializationConfigV18 = {
  sanitize_paths | SanitizePathsConfigV18 | default = "default",
  strategy_order
    | Array (EnumV18 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
}
in

# ||| mediapm auth configuration (mediapm-owned).
# ||| `refresh_expired_login` generalizes the old `auto_refresh` flag: any auth
# ||| mechanism that can refresh an expired login uses this option.
# ||| `cache_ttl_seconds` generalizes the old identity cache TTL.
let RuntimeMediapmAuthConfigV18 = {
  cache_ttl_seconds | IntegerNumberV18 | optional,
  refresh_expired_login | Bool | optional,
}
in

# ||| mediapm-owned runtime settings.
let RuntimeMediapmConfigV18 = {
  auth | RuntimeMediapmAuthConfigV18 | default = {},
  materialization | RuntimeMaterializationConfigV18 | default = {},
  metadata_cache_ttl_seconds | IntegerNumberV18 | optional,
}
in

# ||| Runtime environment configuration.
let RuntimeEnvironmentConfigV18 = {
  platform_inherited_env_vars | {
    linux | Array NonEmptyStringV18 | optional,
    macos | Array NonEmptyStringV18 | optional,
    windows | Array NonEmptyStringV18 | optional,
  } | optional,
}
in

# ||| Conductor-owned provisioned-tool settings.
let RuntimeConductorProvisionedToolsConfigV18 = {
  payload_staging_strategy | PayloadStagingV18 | optional,
  ttl_seconds | IntegerNumberV18 | optional,
}
in

# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV18 = {
  require_generated_format | Bool | optional,
  use_secret | Bool | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV18 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV18,
]
in

# ||| Step-output policy.
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV18 = {
  retention_seconds | NullableRetentionSecondsV18 | optional,
  save | Bool | optional,
}
in

# ||| Conductor-owned runtime settings (mediapm context carries the same shape
# ||| as the conductor schema).
let RuntimeConductorConfigV18 = {
  environment | RuntimeEnvironmentConfigV18 | default = {},
  instance_key_secret | InstanceKeySecretConfigV18 | default = {},
  instance_ttl_seconds | IntegerNumberV18 | optional,
  maintenance_interval_seconds | IntegerNumberV18 | optional,
  provisioned_tools | RuntimeConductorProvisionedToolsConfigV18 | default = {},
  step_outputs | StepOutputConfigV18 | default = {},
}
in

# ||| CAS-owned runtime settings (hosted in conductor/mediapm config schemas).
let RuntimeCasConfigV18 = {
  maintenance_interval_seconds | IntegerNumberV18 | optional,
  reconstructed_cache_ttl_seconds | IntegerNumberV18 | optional,
  verify_on_read | VerifyOnReadValueV18 | optional,
}
in

# ||| Runtime storage (mediapm v18). Closed: unknown/misspelt keys fail.
# ||| No top-level `runtime.tools` and no top-level `auth`.
let MediaRuntimeStorageV18 = {
  cas | RuntimeCasConfigV18 | default = {},
  conductor | RuntimeConductorConfigV18 | default = {},
  mediapm | RuntimeMediapmConfigV18 | default = {},
  paths | RuntimePathsConfigV18 | default = {},
}
in

# --- document ---


# ||| mediapm V18 document (mirrors the v18 config surface). Closed: no open
# ||| `..` tail. `version` must be a non-negative integer. No `state` field:
# ||| state is managed separately via `state.json` and is not part of the
# ||| config surface.
let MediaPmDocumentV18 = {
  hierarchy | Array HierarchyNodeV18 | default = [],
  media | { _ : MediaSourceSpecV18 } | default = {},
  runtime | MediaRuntimeStorageV18 | default = {},
  tools | { _ : ToolRequirementV18 } | default = {},
  version | IntegerNumberV18,
}
in


# --- migration ---

# Export aliases used by the final record.
let _media_pm_document_v18 = MediaPmDocumentV18 in
let _config_version_spec_v18 = ConfigVersionSpecV18 in
let _version_spec_v18 = VersionSpecV18 in
let _tool_requirement_v18 = ToolRequirementV18 in
let _media_runtime_storage_v18 = MediaRuntimeStorageV18 in
let _hierarchy_node_v18 = HierarchyNodeV18 in
let _media_source_spec_v18 = MediaSourceSpecV18 in
let _media_step_spec_v18 = MediaStepSpecV18 in
let _output_variant_value_v18 = OutputVariantValueV18 in
let _sanitize_paths_config_v18 = SanitizePathsConfigV18 in
let _sanitize_names_config_v18 = SanitizeNamesConfigV18 in
let _payload_staging_v18 = PayloadStagingV18 in
let _config_payload_staging_v18 = ConfigPayloadStagingV18 in
let _instance_key_secret_config_v18 = InstanceKeySecretConfigV18 in
let _step_output_config_v18 = StepOutputConfigV18 in
let _runtime_conductor_config_v18 = RuntimeConductorConfigV18 in
let _runtime_cas_config_v18 = RuntimeCasConfigV18 in
let _runtime_mediapm_config_v18 = RuntimeMediapmConfigV18 in
let _runtime_paths_config_v18 = RuntimePathsConfigV18 in

let field_or_v18 = fun name fallback record =>
  if std.record.has_field name record then std.record.get name record else fallback
in

let drop_field_v18 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| Migrates one v17 mediapm document to v18.
# |||
# ||| Shape-only: explicit values survive where representable; omitted fields
# ||| remain omitted so v18 defaults apply. Removed/derived v17 fields are
# ||| dropped (`runtime.tools`, top-level `auth` after lift, old path names).
let migrate_v17_to_v18_fn = fun data =>
  let runtime = field_or_v18 "runtime" {} data in
  let paths = field_or_v18 "paths" {} runtime in
  let lifecycle = field_or_v18 "lifecycle" {} runtime in
  let materialization = field_or_v18 "materialization" {} runtime in
  let runtime_environment = field_or_v18 "environment" {} runtime in
  let conductor_v17 = field_or_v18 "conductor" {} runtime in
  let cas_v17 = field_or_v18 "cas" {} runtime in
  let runtime_step_outputs = field_or_v18 "step_outputs" {} runtime in
  let runtime_instance_key_secret = field_or_v18 "instance_key_secret" {} runtime in
  let auth = field_or_v18 "auth" {} data in

  let paths_v18 =
    (if std.record.has_field "cas_store_dir" paths then { cas_store_dir = paths.cas_store_dir } else {})
    & (if std.record.has_field "conductor_cache_dir" paths then { conductor_cache_dir = paths.conductor_cache_dir } else {})
    & (if std.record.has_field "conductor_config" paths then { conductor_config_file = paths.conductor_config } else {})
    & (if std.record.has_field "conductor_env_example_file" paths then { conductor_env_example_file = paths.conductor_env_example_file } else {})
    & (if std.record.has_field "env_file" paths then { conductor_env_file = paths.env_file } else {})
    & (if std.record.has_field "conductor_gitignore_file" paths then { conductor_gitignore_file = paths.conductor_gitignore_file } else {})
    & (if std.record.has_field "conductor_provisioned_tools_dir" paths then { conductor_provisioned_tools_dir = paths.conductor_provisioned_tools_dir } else {})
    & (if std.record.has_field "conductor_schema_dir" paths then { conductor_schema_dir = paths.conductor_schema_dir } else {})
    & (if std.record.has_field "conductor_state_config" paths then { conductor_state_config_file = paths.conductor_state_config } else {})
    & (if std.record.has_field "step_outputs" paths then { conductor_step_outputs_dir = paths.step_outputs } else {})
    & (if std.record.has_field "file" auth then { mediapm_auth_file = auth.file } else {})
    & (if std.record.has_field "mediapm_cache_dir" paths then { mediapm_cache_dir = paths.mediapm_cache_dir } else {})
    & (if std.record.has_field "mediapm_dir" paths then { mediapm_dir = paths.mediapm_dir } else {})
    & (if std.record.has_field "env_generated_file" paths then { mediapm_env_generated_file = paths.env_generated_file } else {})
    & (if std.record.has_field "conductor_generated_config" paths then { mediapm_generated_conductor_config_file = paths.conductor_generated_config } else {})
    & (if std.record.has_field "hierarchy_root_dir" paths then { mediapm_hierarchy_root_dir = paths.hierarchy_root_dir } else {})
    & (if std.record.has_field "mediapm_schema_dir" paths then { mediapm_schema_dir = paths.mediapm_schema_dir } else {})
    & (if std.record.has_field "mediapm_state_config" paths then { mediapm_state_config_file = paths.mediapm_state_config } else {})
  in

  let cas_v18 =
    (if std.record.has_field "verify_on_read" cas_v17 then { verify_on_read = cas_v17.verify_on_read } else {})
    & (if std.record.has_field "cas_maintenance_interval_seconds" lifecycle then { maintenance_interval_seconds = lifecycle.cas_maintenance_interval_seconds } else {})
    & (if std.record.has_field "cas_reconstructed_cache_ttl_seconds" lifecycle then { reconstructed_cache_ttl_seconds = lifecycle.cas_reconstructed_cache_ttl_seconds } else {})
  in

  let provisioned_tools_v18 =
    (if std.record.has_field "provisioned_tool_payload_staging" conductor_v17 then { payload_staging_strategy = conductor_v17.provisioned_tool_payload_staging } else {})
    & (if std.record.has_field "provisioned_tool_ttl_seconds" lifecycle then { ttl_seconds = lifecycle.provisioned_tool_ttl_seconds } else {})
  in

  let conductor_v18 =
    (if std.record.has_field "environment" runtime then { environment = runtime_environment } else {})
    & (if std.record.has_field "instance_key_secret" runtime then { instance_key_secret = runtime_instance_key_secret } else {})
    & (if std.record.has_field "instance_ttl_seconds" lifecycle then { instance_ttl_seconds = lifecycle.instance_ttl_seconds } else {})
    & (if std.record.has_field "conductor_maintenance_interval_seconds" lifecycle then { maintenance_interval_seconds = lifecycle.conductor_maintenance_interval_seconds } else {})
    & (if provisioned_tools_v18 != {} then { provisioned_tools = provisioned_tools_v18 } else {})
    & (if std.record.has_field "step_outputs" runtime then { step_outputs = runtime_step_outputs } else {})
  in

  let mediapm_auth_v18 =
    (if std.record.has_field "auto_refresh" auth then { refresh_expired_login = auth.auto_refresh } else {})
    & (if std.record.has_field "identity_cache_ttl_seconds" auth then { cache_ttl_seconds = auth.identity_cache_ttl_seconds } else {})
  in

  let mediapm_materialization_v18 =
    (if std.record.has_field "strategy_order" materialization then { strategy_order = materialization.strategy_order } else {})
    & (if std.record.has_field "sanitize_paths" materialization then { sanitize_paths = materialization.sanitize_paths } else {})
  in

  let mediapm_v18 =
    (if mediapm_auth_v18 != {} then { auth = mediapm_auth_v18 } else {})
    & (if mediapm_materialization_v18 != {} || std.record.has_field "materialization" runtime then { materialization = mediapm_materialization_v18 } else {})
    & (if std.record.has_field "mediapm_metadata_cache_ttl_seconds" lifecycle then { metadata_cache_ttl_seconds = lifecycle.mediapm_metadata_cache_ttl_seconds } else {})
  in

  let runtime_v18 =
    (if std.record.has_field "paths" runtime || paths_v18 != {} then { paths = paths_v18 } else {})
    & (if cas_v18 != {} || std.record.has_field "cas" runtime then { cas = cas_v18 } else {})
    & (if conductor_v18 != {} || std.record.has_field "conductor" runtime || std.record.has_field "environment" runtime || std.record.has_field "lifecycle" runtime || std.record.has_field "step_outputs" runtime || std.record.has_field "instance_key_secret" runtime then { conductor = conductor_v18 } else {})
    & (if mediapm_v18 != {} || std.record.has_field "materialization" runtime || std.record.has_field "auth" data || std.record.has_field "mediapm_metadata_cache_ttl_seconds" lifecycle then { mediapm = mediapm_v18 } else {})
  in

  let base = drop_field_v18 "version" (drop_field_v18 "runtime" (drop_field_v18 "auth" data)) in
  base & { version = 18, runtime = runtime_v18 }
in

# ||| Migrates one v19 mediapm document to v18.
# |||
# ||| v19 renamed tool runtime override `impure` to `pure` (inverted meaning).
let migrate_v19_to_v18_fn = fun data =>
  let migrate_tool_runtime = fun rt =>
    if !std.is_record rt then
      rt
    else if std.record.has_field "impure" rt then
      rt
    else if std.record.has_field "pure" rt then
      (drop_field_v18 "pure" rt) & { impure = !rt.pure }
    else
      rt
  in
  let migrate_tool = fun tool =>
    if std.is_record tool && std.record.has_field "runtime" tool && std.is_record tool.runtime then
      (drop_field_v18 "runtime" tool) & { runtime = migrate_tool_runtime tool.runtime }
    else
      tool
  in
  let base = drop_field_v18 "version" (drop_field_v18 "tools" data) in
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
  & { version = 18 }
in

{
  # ||| Validates one V18 mediapm document, filling in defaults.
  validate_document_v18 = fun document => document | _media_pm_document_v18,
  # ||| The V18 document envelope contract (unwrapped).
  envelope_contract_v18 = _media_pm_document_v18,
  # ||| Migrates one V17 document to V18.
  migrate_v17_to_v18 = migrate_v17_to_v18_fn,
  # ||| Migrates one V19 document to V18.
  migrate_v19_to_v18 = migrate_v19_to_v18_fn,
  MbidV18 = MbidV18,
  IsrcV18 = IsrcV18,
  DiscIdV18 = DiscIdV18,
  IswcV18 = IswcV18,
  MbidIntentV18 = MbidIntentV18,
  IsrcIntentV18 = IsrcIntentV18,
  DiscIdIntentV18 = DiscIdIntentV18,
  IswcIntentV18 = IswcIntentV18,
  MediaIdentifiersV18 = MediaIdentifiersV18,
  PayloadStagingV18 = _payload_staging_v18,
  ConfigPayloadStagingV18 = _config_payload_staging_v18,
  InstanceKeySecretConfigV18 = _instance_key_secret_config_v18,
  StepOutputConfigV18 = _step_output_config_v18,
  MediaPmDocumentV18 = _media_pm_document_v18,
  ConfigVersionSpecV18 = _config_version_spec_v18,
  VersionSpecV18 = _version_spec_v18,
  ToolRequirementV18 = _tool_requirement_v18,
  MediaRuntimeStorageV18 = _media_runtime_storage_v18,
  HierarchyNodeV18 = _hierarchy_node_v18,
  MediaSourceSpecV18 = _media_source_spec_v18,
  MediaStepSpecV18 = _media_step_spec_v18,
  OutputVariantValueV18 = _output_variant_value_v18,
  SanitizePathsConfigV18 = _sanitize_paths_config_v18,
  SanitizeNamesConfigV18 = _sanitize_names_config_v18,
  RuntimeConductorConfigV18 = _runtime_conductor_config_v18,
  RuntimeCasConfigV18 = _runtime_cas_config_v18,
  RuntimeMediapmConfigV18 = _runtime_mediapm_config_v18,
  RuntimePathsConfigV18 = _runtime_paths_config_v18,
}

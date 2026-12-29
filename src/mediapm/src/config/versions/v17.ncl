# V17 document schema contracts for mediapm Nickel config (active version).
#
# STRICT closed-contract surface (S-C1..S-C7 shape): every record is closed
# (unknown fields are rejected at evaluation time instead of being silently
# dropped or passed through to the Rust deserializer), numeric fields that
# map to Rust integer types carry an integer guard, and string-enum fields
# map to the exact Rust enum wire values.
#
# This is the self-contained v17 schema contract. It defines the shared
# primitives, per-type contracts, migration helpers/edges, and exports the
# aggregate surface consumed by mod.ncl and Rust contract application.
#
# STRICT VERSION SEPARATION: this file is fully self-contained in its version
# role and uses exclusively `*V17`-suffixed contract names.  No `*V1`..`*V15`
# names, no cross-version imports.  `mod.ncl` is the only cross-version file
# and holds only the registry.

# V17 shared primitives for mediapm Nickel config.
#
# Common contracts and helpers used by the v17 per-type modules. This file
# defines no document fields and no migrations; it is imported by the v17
# type modules.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV17 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV17 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV17 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV17 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV17,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV17 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV17 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| True when `s` begins with `prefix`.
let StartsWithV17 = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| One hierarchy path template placeholder: `${media.id}` or
# ||| `${media.metadata.<key>}` with a non-empty key.
let PathTemplatePlaceholderV17 = fun expression =>
  let trimmed = std.string.trim expression in
  trimmed == "media.id"
  || (
    StartsWithV17 "media.metadata." trimmed
    && std.string.length (std.string.trim (std.string.substring 15 (std.string.length trimmed) trimmed)) > 0
  )

in

# ||| Regex capture expansion: `${1}` or `${name}` in a rename replacement.
# ||| The materializer also hands that field to `regex::Regex::replace_all`,
# ||| which expands captures, so this must keep loading.
let RegexCaptureV17 = fun expression =>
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
let TemplateStringBodyV17 = fun allow_captures =>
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
                if PathTemplatePlaceholderV17 expression || (allow_captures && RegexCaptureV17 expression) then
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
let TemplateStringV17 = TemplateStringBodyV17 false in

# ||| Template string for a rename-rule replacement: the same placeholders
# ||| plus regex capture expansions (`${1}`, `${name}`), which
# ||| `regex::Regex::replace_all` also expands in that field.
let RenameReplacementV17 = TemplateStringBodyV17 true in

# ||| Path contract: a single path component template string or an array of
# path component template strings (mirrors `HierarchyPath`'s serde shape).
let PathV17 = std.contract.any_of [TemplateStringV17, Array TemplateStringV17]
in

# ||| Global path-sanitization policy (`"default"` | `false` | object).
# ||| `"default"` uses the built-in reserved-character map. `false` disables.
# ||| An object replaces the built-in map directly (no layering/merging).
let SanitizePathsConfigV17 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "default"),
  std.contract.from_predicate (fun value => value == false),
  { _ : String },
]
in

# ||| Per-node name/path-component sanitization policy.
# ||| `"inherit"` follows the active path policy. `"default"` uses the built-in
# ||| map. `false` disables. An object replaces the map directly (no layering).
let SanitizeNamesConfigV17 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  std.contract.from_predicate (fun value => value == "default"),
  std.contract.from_predicate (fun value => value == false),
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV17 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV17 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV17 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV17,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV17 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV17,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV17 = EnumV17 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV17 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV17,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV17 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV17 = std.contract.any_of [
  ToolRecheckSpellingV17,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV17 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV17 | optional,
  max_retries | NonNegativeIntegerV17 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV17 = {
  version_spec
    | ConfigVersionSpecV17
    | optional,
  dependencies | { _ : ConfigVersionSpecV17 } | default = {},
  recheck_seconds | ToolRecheckV17 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV17 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV17 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV17 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV17 | optional,
}
in

# --- media ---


let MediaMetadataRegexTransformV17 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV17 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV17 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV17 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV17,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV17]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV17 = EnumV17 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV17 = {
  kind | String,
  save | OutputSaveConfigV17 | default = "auto",
  capture_kind | OutputCaptureKindV17 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV17 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV17 = EnumV17 [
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
let YtDlpOutputVariantConfigV17 = {
  kind | YtDlpOutputKindV17,
  save | OutputSaveConfigV17 | default = "auto",
  capture_kind | OutputCaptureKindV17 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV17 = std.contract.any_of [
  GenericOutputVariantConfigV17,
  YtDlpOutputVariantConfigV17,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV17 = {
  tool | EnumV17 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV17 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV17 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV17 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV17 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV17 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV17 = EnumV17 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV17 = std.contract.any_of [IdentifierIntentKeywordV17, MbidV17]
in

# ||| ISRC identifier intent.
let IsrcIntentV17 = std.contract.any_of [IdentifierIntentKeywordV17, IsrcV17]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV17 = std.contract.any_of [IdentifierIntentKeywordV17, DiscIdV17]
in

# ||| ISWC identifier intent.
let IswcIntentV17 = std.contract.any_of [IdentifierIntentKeywordV17, IswcV17]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV17 = {
  musicbrainz_recording_id | MbidIntentV17 | default = "required",
  musicbrainz_release_id | MbidIntentV17 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV17 | default = "infer",
  musicbrainz_track_id | MbidIntentV17 | default = "infer",
  isrc | IsrcIntentV17 | default = "infer",
  discid | DiscIdIntentV17 | default = "infer",
  iswc | IswcIntentV17 | default = "infer",
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV17 = {
  description | NonEmptyStringV17 | optional,
  title | NonEmptyStringV17 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV17 | default = {},
  metadata | { _ : MediaMetadataValueV17 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV17 | default = [],
}
in

# --- hierarchy ---


# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV17 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV17 = {
  path | PathV17 | default = "",
  kind | EnumV17 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV17,
  } | default = [],
  format | EnumV17 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV17 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV17 | optional,
  children | Array HierarchyNodeV17 | default = [],
}
in

# --- runtime ---


# ||| Parameterless verify strategy: a boolean, or an empty object.
let ParameterlessVerifyStrategyV17 =
  std.contract.any_of [
    Bool,
    std.contract.from_predicate (fun value =>
      std.is_record value && std.record.length value == 0
    ),
  ]
in

# ||| Sample denominator: a whole number at least 1 that the CAS can hold.
let VerifySampleDenominatorV17 =
  std.contract.from_predicate (fun value =>
    std.is_number value
      && value == std.number.floor value
      && value >= 1
      && value <= 4294967295
  )
in

# ||| Sample strategy: a boolean, or `{ denominator }`.
let SampleVerifyStrategyV17 =
  std.contract.any_of [
    Bool,
    { denominator | VerifySampleDenominatorV17 },
  ]
in

# ||| Stale timeout: a whole number of seconds at least 1.
let StaleVerifyTimeoutV17 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 1
  )
in

# ||| Stale strategy: a boolean, or `{ timeout_seconds }`.
let StaleVerifyStrategyV17 =
  std.contract.any_of [
    Bool,
    { timeout_seconds | StaleVerifyTimeoutV17 },
  ]
in

# ||| Verify-on-read policy object. Every strategy is optional: a partial
# ||| object keeps the defaults of the strategies it omits.
let VerifyOnReadConfigV17 = {
  always | ParameterlessVerifyStrategyV17 | optional,
  modified | ParameterlessVerifyStrategyV17 | optional,
  sample | SampleVerifyStrategyV17 | optional,
  stale | StaleVerifyStrategyV17 | optional,
}
in

# ||| A verify-on-read policy value: `false`, `true`, or the strategy object.
let VerifyOnReadValueV17 =
  std.contract.any_of [
    Bool,
    VerifyOnReadConfigV17,
  ]
in

# ||| Runtime path configuration.
# ||| Conductor-owned path fields are inherited from conductor runtime paths;
# ||| mediapm keeps only mediapm-only path fields.
let RuntimePathsConfigV17 = {
  # Conductor-owned (moved runtime.paths).
  step_outputs | String | optional,
  conductor_config | String | optional,
  conductor_generated_config | String | optional,
  conductor_state_config | String | optional,
  conductor_schema_dir | String | optional,
  env_file | String | optional,
  env_generated_file | String | optional,
  # Mediapm-only.
  mediapm_dir | String | optional,
  hierarchy_root_dir | String | optional,
  mediapm_state_config | String | optional,
  mediapm_schema_dir | String | optional,
}
in

# ||| Auth configuration (mirrors `AuthConfigLatest`).  Closed: no open `..` tail.
# ||| Runtime materialization configuration.
let RuntimeMaterializationConfigV17 = {
  strategy_order
    | Array (EnumV17 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  sanitize_paths | SanitizePathsConfigV17 | default = "default",
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
# ||| All but the metadata-cache TTL are conductor-owned.
let RuntimeLifecycleConfigV17 = {
  instance_ttl_seconds | IntegerNumberV17 | optional,
  conductor_maintenance_interval_seconds | IntegerNumberV17 | optional,
  cas_maintenance_interval_seconds | IntegerNumberV17 | optional,
  provisioned_tool_ttl_seconds | IntegerNumberV17 | optional,
  cas_reconstructed_cache_ttl_seconds | IntegerNumberV17 | optional,
  # ||| TTL of mediapm's local source-metadata cache, in seconds.
  mediapm_metadata_cache_ttl_seconds | IntegerNumberV17 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV17 = {
  platform_inherited_env_vars | {
    windows | Array NonEmptyStringV17 | optional,
    linux | Array NonEmptyStringV17 | optional,
    macos | Array NonEmptyStringV17 | optional,
  } | optional,
}
in

# ||| Conductor-owned runtime settings.
let RuntimeConductorConfigV17 = {
  provisioned_tool_payload_staging | PayloadStagingV17 | optional,
}
in

# ||| CAS read-verification settings shared with the conductor.
let RuntimeCasConfigV17 = {
  verify_on_read | VerifyOnReadValueV17 | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV17 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV17,
]
in

# ||| Step-output policy (mirrors `RuntimeStepOutputConfig`).
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV17 = {
  save | Bool | optional,
  retention_seconds | NullableRetentionSecondsV17 | optional,
}
in

# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV17 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

# ||| Runtime storage (mirrors `MediaRuntimeStorage`).  Closed: no open `..`
# tail.  `tools` is read but never serialized by the boundary type (it holds
# requirements the document states at the top level), which is why the contract
# admits it; `cache_root_override` and `provisioned_tool_ttl_override` are not
# part of the document at all and are absent here.
let MediaRuntimeStorageV17 = {
  paths | RuntimePathsConfigV17 | default = {},
  materialization | RuntimeMaterializationConfigV17 | default = {},
  lifecycle | RuntimeLifecycleConfigV17 | default = {},
  environment | RuntimeEnvironmentConfigV17 | default = {},
  conductor | RuntimeConductorConfigV17 | default = {},
  cas | RuntimeCasConfigV17 | optional,
  step_outputs | StepOutputConfigV17 | optional,
  instance_key_secret | InstanceKeySecretConfigV17 | default = {},
  tools | { _ : ToolRequirementV17 } | default = {},
}
in

# --- auth ---


let AuthConfigV17 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV17 | optional,
}
in

# --- document ---


# ||| mediapm V17 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V17 config
# surface.
let MediaPmDocumentV17 = {
  version | IntegerNumberV17,
  media | { _ : MediaSourceSpecV17 } | default = {},
  hierarchy | Array HierarchyNodeV17 | default = [],
  tools | { _ : ToolRequirementV17 } | default = {},
  runtime | MediaRuntimeStorageV17 | default = {},
  auth | AuthConfigV17 | default = {},
}
in

# --- migration ---

# Export aliases used by the final record.
let _media_pm_document_v17 = MediaPmDocumentV17 in
let _config_version_spec_v17 = ConfigVersionSpecV17 in
let _version_spec_v17 = VersionSpecV17 in
let _tool_requirement_v17 = ToolRequirementV17 in
let _media_runtime_storage_v17 = MediaRuntimeStorageV17 in
let _hierarchy_node_v17 = HierarchyNodeV17 in
let _media_source_spec_v17 = MediaSourceSpecV17 in
let _media_step_spec_v17 = MediaStepSpecV17 in
let _output_variant_value_v17 = OutputVariantValueV17 in
let _sanitize_paths_config_v17 = SanitizePathsConfigV17 in
let _sanitize_names_config_v17 = SanitizeNamesConfigV17 in
let _payload_staging_v17 = PayloadStagingV17 in
let _config_payload_staging_v17 = ConfigPayloadStagingV17 in
let _instance_key_secret_config_v17 = InstanceKeySecretConfigV17 in
let _step_output_config_v17 = StepOutputConfigV17 in
let _auth_config_v17 = AuthConfigV17 in
let _runtime_conductor_config_v17 = RuntimeConductorConfigV17 in

let field_or_v17 = fun name fallback record =>
  if std.record.has_field name record then std.record.get name record else fallback
in

let drop_field_v17 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

let migrate_sanitize_paths_v16_to_v17 = fun value =>
  if value == true then "default"
  else value
in

let migrate_sanitize_names_v16_to_v17 = fun value =>
  if value == true then "inherit"
  else value
in

let rec migrate_hierarchy_node_v16_to_v17 = fun node =>
  let children =
    if std.record.has_field "children" node then
      { children = std.array.map migrate_hierarchy_node_v16_to_v17 node.children }
    else
      {}
  in
  let sanitize =
    if std.record.has_field "sanitize_names" node then
      { sanitize_names = migrate_sanitize_names_v16_to_v17 node.sanitize_names }
    else
      {}
  in
  (drop_field_v17 "children" (drop_field_v17 "sanitize_names" node)) & sanitize & children
in

let migrate_v16_to_v17_fn = fun data =>
  let runtime = field_or_v17 "runtime" {} data in
  let materialization = field_or_v17 "materialization" {} runtime in
  let sanitize =
    if std.record.has_field "sanitize_paths" materialization then
      { sanitize_paths = migrate_sanitize_paths_v16_to_v17 materialization.sanitize_paths }
    else if std.record.has_field "path_sanitization" materialization then
      { sanitize_paths = migrate_sanitize_paths_v16_to_v17 materialization.path_sanitization }
    else
      {}
  in
  let materialization_v17 =
    (drop_field_v17 "sanitize_paths" (drop_field_v17 "path_sanitization" materialization))
    & sanitize
  in
  let runtime_v17 = (drop_field_v17 "materialization" runtime) & { materialization = materialization_v17 } in
  let hierarchy =
    if std.record.has_field "hierarchy" data then
      { hierarchy = std.array.map migrate_hierarchy_node_v16_to_v17 data.hierarchy }
    else
      {}
  in
  (drop_field_v17 "version" (drop_field_v17 "runtime" (drop_field_v17 "hierarchy" data)))
  & { version = 17, runtime = runtime_v17 } & hierarchy
in

# ||| Migrates one v18 mediapm document back to v17.
# |||
# ||| Lossy: v18-only path fields with no v17 representation
# ||| (`conductor_cache_dir`, `mediapm_cache_dir`, `conductor_gitignore_file`,
# ||| `conductor_env_example_file`, `cas_store_dir`,
# ||| `conductor_provisioned_tools_dir`) are dropped, so explicit custom values
# ||| for those fields cannot round-trip to v17. The generated-env path is
# ||| preserved when present (`mediapm_env_generated_file` -> `env_generated_file`).
let migrate_v18_to_v17_fn = fun data =>
  let runtime = field_or_v17 "runtime" {} data in
  let paths = field_or_v17 "paths" {} runtime in
  let cas = field_or_v17 "cas" {} runtime in
  let conductor = field_or_v17 "conductor" {} runtime in
  let mediapm = field_or_v17 "mediapm" {} runtime in
  let mediapm_auth = field_or_v17 "auth" {} mediapm in
  let mediapm_materialization = field_or_v17 "materialization" {} mediapm in
  let provisioned_tools = field_or_v17 "provisioned_tools" {} conductor in

  let paths_v17 =
    (if std.record.has_field "conductor_step_outputs_dir" paths then { step_outputs = paths.conductor_step_outputs_dir } else {})
    & (if std.record.has_field "conductor_config_file" paths then { conductor_config = paths.conductor_config_file } else {})
    & (if std.record.has_field "mediapm_generated_conductor_config_file" paths then { conductor_generated_config = paths.mediapm_generated_conductor_config_file } else {})
    & (if std.record.has_field "conductor_state_config_file" paths then { conductor_state_config = paths.conductor_state_config_file } else {})
    & (if std.record.has_field "conductor_schema_dir" paths then { conductor_schema_dir = paths.conductor_schema_dir } else {})
    & (if std.record.has_field "conductor_env_file" paths then { env_file = paths.conductor_env_file } else {})
    & (if std.record.has_field "mediapm_env_generated_file" paths then { env_generated_file = paths.mediapm_env_generated_file } else {})
    & (if std.record.has_field "mediapm_dir" paths then { mediapm_dir = paths.mediapm_dir } else {})
    & (if std.record.has_field "mediapm_hierarchy_root_dir" paths then { hierarchy_root_dir = paths.mediapm_hierarchy_root_dir } else {})
    & (if std.record.has_field "mediapm_state_config_file" paths then { mediapm_state_config = paths.mediapm_state_config_file } else {})
    & (if std.record.has_field "mediapm_schema_dir" paths then { mediapm_schema_dir = paths.mediapm_schema_dir } else {})
  in

  let lifecycle_v17 =
    (if std.record.has_field "instance_ttl_seconds" conductor then { instance_ttl_seconds = conductor.instance_ttl_seconds } else {})
    & (if std.record.has_field "maintenance_interval_seconds" conductor then { conductor_maintenance_interval_seconds = conductor.maintenance_interval_seconds } else {})
    & (if std.record.has_field "maintenance_interval_seconds" cas then { cas_maintenance_interval_seconds = cas.maintenance_interval_seconds } else {})
    & (if std.record.has_field "ttl_seconds" provisioned_tools then { provisioned_tool_ttl_seconds = provisioned_tools.ttl_seconds } else {})
    & (if std.record.has_field "reconstructed_cache_ttl_seconds" cas then { cas_reconstructed_cache_ttl_seconds = cas.reconstructed_cache_ttl_seconds } else {})
    & (if std.record.has_field "metadata_cache_ttl_seconds" mediapm then { mediapm_metadata_cache_ttl_seconds = mediapm.metadata_cache_ttl_seconds } else {})
  in

  let conductor_v17 =
    if std.record.has_field "payload_staging_strategy" provisioned_tools then
      { provisioned_tool_payload_staging = provisioned_tools.payload_staging_strategy }
    else
      {}
  in

  let cas_v17 =
    if std.record.has_field "verify_on_read" cas then { verify_on_read = cas.verify_on_read } else {}
  in

  let auth_v17 =
    (if std.record.has_field "mediapm_auth_file" paths then { file = paths.mediapm_auth_file } else {})
    & (if std.record.has_field "refresh_expired_login" mediapm_auth then { auto_refresh = mediapm_auth.refresh_expired_login } else {})
    & (if std.record.has_field "cache_ttl_seconds" mediapm_auth then { identity_cache_ttl_seconds = mediapm_auth.cache_ttl_seconds } else {})
  in

  let runtime_v17 =
    (if std.record.has_field "paths" runtime then { paths = paths_v17 } else {})
    & (if std.record.has_field "materialization" mediapm then { materialization = mediapm_materialization } else {})
    & (if lifecycle_v17 != {} then { lifecycle = lifecycle_v17 } else {})
    & (if std.record.has_field "environment" conductor then { environment = conductor.environment } else {})
    & (if conductor_v17 != {} then { conductor = conductor_v17 } else {})
    & (if cas_v17 != {} || std.record.has_field "cas" runtime then { cas = cas_v17 } else {})
    & (if std.record.has_field "step_outputs" conductor then { step_outputs = conductor.step_outputs } else {})
    & (if std.record.has_field "instance_key_secret" conductor then { instance_key_secret = conductor.instance_key_secret } else {})
  in

  let base = drop_field_v17 "version" (drop_field_v17 "runtime" data) in
  base & { version = 17, runtime = runtime_v17 }
  & (if auth_v17 != {} then { auth = auth_v17 } else {})
in

{
  # ||| Validates one V17 mediapm document, filling in defaults.
  validate_document_v17 = fun document => document | _media_pm_document_v17,
  # ||| The V17 document envelope contract (unwrapped).
  envelope_contract_v17 = _media_pm_document_v17,
  # ||| Migrates one V16 document to V17.
  migrate_v16_to_v17 = migrate_v16_to_v17_fn,
  # ||| Migrates one V18 document back to V17.
  migrate_v18_to_v17 = migrate_v18_to_v17_fn,
  MbidV17 = MbidV17,
  IsrcV17 = IsrcV17,
  DiscIdV17 = DiscIdV17,
  IswcV17 = IswcV17,
  MbidIntentV17 = MbidIntentV17,
  IsrcIntentV17 = IsrcIntentV17,
  DiscIdIntentV17 = DiscIdIntentV17,
  IswcIntentV17 = IswcIntentV17,
  MediaIdentifiersV17 = MediaIdentifiersV17,
  PayloadStagingV17 = _payload_staging_v17,
  ConfigPayloadStagingV17 = _config_payload_staging_v17,
  InstanceKeySecretConfigV17 = _instance_key_secret_config_v17,
  AuthConfigV17 = _auth_config_v17,
  MediaPmDocumentV17 = _media_pm_document_v17,
  ConfigVersionSpecV17 = _config_version_spec_v17,
  VersionSpecV17 = _version_spec_v17,
  ToolRequirementV17 = _tool_requirement_v17,
  MediaRuntimeStorageV17 = _media_runtime_storage_v17,
  HierarchyNodeV17 = _hierarchy_node_v17,
  MediaSourceSpecV17 = _media_source_spec_v17,
  MediaStepSpecV17 = _media_step_spec_v17,
  OutputVariantValueV17 = _output_variant_value_v17,
  SanitizePathsConfigV17 = _sanitize_paths_config_v17,
  SanitizeNamesConfigV17 = _sanitize_names_config_v17,
  StepOutputConfigV17 = _step_output_config_v17,
  RuntimeConductorConfigV17 = _runtime_conductor_config_v17,
}

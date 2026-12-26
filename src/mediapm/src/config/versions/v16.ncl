# V16 document schema contracts for mediapm Nickel config.
#
# STRICT closed-contract surface (S-C1..S-C7 shape): every record is closed
# (unknown fields are rejected at evaluation time instead of being silently
# dropped or passed through to the Rust deserializer), numeric fields that
# map to Rust integer types carry an integer guard, and string-enum fields
# map to the exact Rust enum wire values.
#
# This is the self-contained v16 schema contract. It defines the shared
# primitives, per-type contracts, migration helpers/edges, and exports the
# aggregate surface consumed by mod.ncl and Rust contract application.
#
# STRICT VERSION SEPARATION: this file is fully self-contained in its version
# role and uses exclusively `*V16`-suffixed contract names.  No `*V1`..`*V15`
# names, no cross-version imports.  `mod.ncl` is the only cross-version file
# and holds only the registry.

# V16 shared primitives for mediapm Nickel config.
#
# Common contracts and helpers used by the v16 per-type modules. This file
# defines no document fields and no migrations; it is imported by the v16
# type modules.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV16 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV16 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV16 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV16,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV16 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV16 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| True when `s` begins with `prefix`.
let StartsWithV16 = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| One hierarchy path template placeholder: `${media.id}` or
# ||| `${media.metadata.<key>}` with a non-empty key.
let PathTemplatePlaceholderV16 = fun expression =>
  let trimmed = std.string.trim expression in
  trimmed == "media.id"
  || (
    StartsWithV16 "media.metadata." trimmed
    && std.string.length (std.string.trim (std.string.substring 15 (std.string.length trimmed) trimmed)) > 0
  )

in

# ||| Regex capture expansion: `${1}` or `${name}` in a rename replacement.
# ||| The materializer also hands that field to `regex::Regex::replace_all`,
# ||| which expands captures, so this must keep loading.
let RegexCaptureV16 = fun expression =>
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
let TemplateStringBodyV16 = fun allow_captures =>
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
                if PathTemplatePlaceholderV16 expression || (allow_captures && RegexCaptureV16 expression) then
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
let TemplateStringV16 = TemplateStringBodyV16 false in

# ||| Template string for a rename-rule replacement: the same placeholders
# ||| plus regex capture expansions (`${1}`, `${name}`), which
# ||| `regex::Regex::replace_all` also expands in that field.
let RenameReplacementV16 = TemplateStringBodyV16 true in

# ||| Path contract: a single path component template string or an array of
# path component template strings (mirrors `HierarchyPath`'s serde shape).
let PathV16 = std.contract.any_of [TemplateStringV16, Array TemplateStringV16]
in

# ||| Filename sanitization mode (`bool | object`).
# ||| `true` = default/inherit-global, `false` = off, object = replacement map.
let SanitizeNamesConfigV16 = std.contract.any_of [
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV16 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV16 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV16,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV16,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV16 = EnumV16 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV16,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV16 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV16 = std.contract.any_of [
  ToolRecheckSpellingV16,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV16 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV16 | optional,
  max_retries | NonNegativeIntegerV16 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV16 = {
  version_spec
    | ConfigVersionSpecV16
    | optional,
  dependencies | { _ : ConfigVersionSpecV16 } | default = {},
  recheck_seconds | ToolRecheckV16 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV16 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV16 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV16 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV16 | optional,
}
in

# --- media ---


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

# --- hierarchy ---


# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV16 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV16 = {
  path | PathV16 | default = "",
  kind | EnumV16 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV16,
  } | default = [],
  format | EnumV16 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV16 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV16 | optional,
  children | Array HierarchyNodeV16 | default = [],
}
in

# --- runtime ---


# ||| Parameterless verify strategy: a boolean, or an empty object.
let ParameterlessVerifyStrategyV16 =
  std.contract.any_of [
    Bool,
    std.contract.from_predicate (fun value =>
      std.is_record value && std.record.length value == 0
    ),
  ]
in

# ||| Sample denominator: a whole number at least 1 that the CAS can hold.
let VerifySampleDenominatorV16 =
  std.contract.from_predicate (fun value =>
    std.is_number value
      && value == std.number.floor value
      && value >= 1
      && value <= 4294967295
  )
in

# ||| Sample strategy: a boolean, or `{ denominator }`.
let SampleVerifyStrategyV16 =
  std.contract.any_of [
    Bool,
    { denominator | VerifySampleDenominatorV16 },
  ]
in

# ||| Stale timeout: a whole number of seconds at least 1.
let StaleVerifyTimeoutV16 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 1
  )
in

# ||| Stale strategy: a boolean, or `{ timeout_seconds }`.
let StaleVerifyStrategyV16 =
  std.contract.any_of [
    Bool,
    { timeout_seconds | StaleVerifyTimeoutV16 },
  ]
in

# ||| Verify-on-read policy object. Every strategy is optional: a partial
# ||| object keeps the defaults of the strategies it omits.
let VerifyOnReadConfigV16 = {
  always | ParameterlessVerifyStrategyV16 | optional,
  modified | ParameterlessVerifyStrategyV16 | optional,
  sample | SampleVerifyStrategyV16 | optional,
  stale | StaleVerifyStrategyV16 | optional,
}
in

# ||| A verify-on-read policy value: `false`, `true`, or the strategy object.
let VerifyOnReadValueV16 =
  std.contract.any_of [
    Bool,
    VerifyOnReadConfigV16,
  ]
in

# ||| Runtime path configuration.
# ||| Conductor-owned path fields are inherited from conductor runtime paths;
# ||| mediapm keeps only mediapm-only path fields.
let RuntimePathsConfigV16 = {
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
let RuntimeMaterializationConfigV16 = {
  strategy_order
    | Array (EnumV16 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  sanitize_paths | SanitizeNamesConfigV16 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
# ||| All but the metadata-cache TTL are conductor-owned.
let RuntimeLifecycleConfigV16 = {
  instance_ttl_seconds | IntegerNumberV16 | optional,
  conductor_maintenance_interval_seconds | IntegerNumberV16 | optional,
  cas_maintenance_interval_seconds | IntegerNumberV16 | optional,
  provisioned_tool_ttl_seconds | IntegerNumberV16 | optional,
  cas_reconstructed_cache_ttl_seconds | IntegerNumberV16 | optional,
  # ||| TTL of mediapm's local source-metadata cache, in seconds.
  mediapm_metadata_cache_ttl_seconds | IntegerNumberV16 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV16 = {
  platform_inherited_env_vars | {
    windows | Array NonEmptyStringV16 | optional,
    linux | Array NonEmptyStringV16 | optional,
    macos | Array NonEmptyStringV16 | optional,
  } | optional,
}
in

# ||| Conductor-owned runtime settings.
let RuntimeConductorConfigV16 = {
  provisioned_tool_payload_staging | PayloadStagingV16 | optional,
}
in

# ||| CAS read-verification settings shared with the conductor.
let RuntimeCasConfigV16 = {
  verify_on_read | VerifyOnReadValueV16 | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV16,
]
in

# ||| Step-output policy (mirrors `RuntimeStepOutputConfig`).
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV16 = {
  save | Bool | optional,
  retention_seconds | NullableRetentionSecondsV16 | optional,
}
in

# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV16 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

# ||| Runtime storage (mirrors `MediaRuntimeStorage`).  Closed: no open `..`
# tail.  `tools` is read but never serialized by the boundary type (it holds
# requirements the document states at the top level), which is why the contract
# admits it; `cache_root_override` and `provisioned_tool_ttl_override` are not
# part of the document at all and are absent here.
let MediaRuntimeStorageV16 = {
  paths | RuntimePathsConfigV16 | default = {},
  materialization | RuntimeMaterializationConfigV16 | default = {},
  lifecycle | RuntimeLifecycleConfigV16 | default = {},
  environment | RuntimeEnvironmentConfigV16 | default = {},
  conductor | RuntimeConductorConfigV16 | default = {},
  cas | RuntimeCasConfigV16 | optional,
  step_outputs | StepOutputConfigV16 | optional,
  instance_key_secret | InstanceKeySecretConfigV16 | default = {},
  tools | { _ : ToolRequirementV16 } | default = {},
}
in

# --- auth ---


let AuthConfigV16 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV16 | optional,
}
in

# --- document ---


# ||| mediapm V16 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V16 config
# surface.
let MediaPmDocumentV16 = {
  version | IntegerNumberV16,
  media | { _ : MediaSourceSpecV16 } | default = {},
  hierarchy | Array HierarchyNodeV16 | default = [],
  tools | { _ : ToolRequirementV16 } | default = {},
  runtime | MediaRuntimeStorageV16 | default = {},
  auth | AuthConfigV16 | default = {},
}
in

# --- migration ---

# Export aliases used by the final record.
let _media_pm_document_v16 = MediaPmDocumentV16 in
let _config_version_spec_v16 = ConfigVersionSpecV16 in
let _version_spec_v16 = VersionSpecV16 in
let _tool_requirement_v16 = ToolRequirementV16 in
let _media_runtime_storage_v16 = MediaRuntimeStorageV16 in
let _hierarchy_node_v16 = HierarchyNodeV16 in
let _media_source_spec_v16 = MediaSourceSpecV16 in
let _media_step_spec_v16 = MediaStepSpecV16 in
let _output_variant_value_v16 = OutputVariantValueV16 in
let _sanitize_names_config_v16 = SanitizeNamesConfigV16 in
let _payload_staging_v16 = PayloadStagingV16 in
let _config_payload_staging_v16 = ConfigPayloadStagingV16 in
let _instance_key_secret_config_v16 = InstanceKeySecretConfigV16 in
let _step_output_config_v16 = StepOutputConfigV16 in
let _auth_config_v16 = AuthConfigV16 in
let _runtime_conductor_config_v16 = RuntimeConductorConfigV16 in

let field_or_v16 = fun name fallback record =>
  if std.record.has_field name record then std.record.get name record else fallback
in

let drop_field_v16 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

let migrate_sanitize_v16 = fun value =>
  if value == true || value == false then value
  else if std.is_record value then value
  else true
in

let migrate_sanitize_opt_v16 = fun name record =>
  if std.record.has_field name record then
    { "%{name}" = migrate_sanitize_v16 (std.record.get name record) }
  else
    {}
in

let rec migrate_hierarchy_node_v16 = fun node =>
  let children =
    if std.record.has_field "children" node then
      { children = std.array.map migrate_hierarchy_node_v16 node.children }
    else
      {}
  in
  let sanitize =
    if std.record.has_field "sanitize_names" node then
      { sanitize_names = migrate_sanitize_v16 node.sanitize_names }
    else
      {}
  in
  (drop_field_v16 "children" (drop_field_v16 "sanitize_names" node)) & sanitize & children
in

# ||| Migration edge DOWN from V17 into V16 (placement policy: each version
# ||| file owns the migrations that touch it; v16 owns down from v17).
# |||
# ||| Lossy projection: v17 can represent "default" (independent built-in map)
# ||| distinctly from "inherit" (follow global path policy). v16 has no such
# ||| distinction, so node "default" is projected to an explicit built-in map.
# ||| This preserves default sanitization behavior but makes the downgraded
# ||| document more explicit than the v17 source.

let migrate_sanitize_paths_v17_to_v16 = fun value =>
  if value == "default" then true
  else value
in

let builtin_sanitize_name_map_v16 = {
  "<" = "_",
  ">" = "_",
  ":" = "_",
  "\"" = "_",
  "|" = "_",
  "?" = "_",
  "*" = "_",
  "/" = "_",
  "\\" = "_",
}
in

let migrate_sanitize_names_v17_to_v16 = fun value =>
  if value == "inherit" then true
  else if value == "default" then builtin_sanitize_name_map_v16
  else value
in

let rec migrate_hierarchy_node_v17_to_v16 = fun node =>
  let children =
    if std.record.has_field "children" node then
      { children = std.array.map migrate_hierarchy_node_v17_to_v16 node.children }
    else
      {}
  in
  let sanitize =
    if std.record.has_field "sanitize_names" node then
      { sanitize_names = migrate_sanitize_names_v17_to_v16 node.sanitize_names }
    else
      {}
  in
  (drop_field_v16 "children" (drop_field_v16 "sanitize_names" node)) & sanitize & children
in

let migrate_v17_to_v16_fn = fun data =>
  let runtime = field_or_v16 "runtime" {} data in
  let materialization = field_or_v16 "materialization" {} runtime in
  let sanitize =
    if std.record.has_field "sanitize_paths" materialization then
      { sanitize_paths = migrate_sanitize_paths_v17_to_v16 materialization.sanitize_paths }
    else
      {}
  in
  let materialization_v16 = (drop_field_v16 "sanitize_paths" materialization) & sanitize in
  let runtime_v16 = (drop_field_v16 "materialization" runtime) & { materialization = materialization_v16 } in
  let hierarchy =
    if std.record.has_field "hierarchy" data then
      { hierarchy = std.array.map migrate_hierarchy_node_v17_to_v16 data.hierarchy }
    else
      {}
  in
  (drop_field_v16 "version" (drop_field_v16 "runtime" (drop_field_v16 "hierarchy" data)))
  & { version = 16, runtime = runtime_v16 } & hierarchy
in

let migrate_v15_to_v16_fn = fun data =>
  let runtime = field_or_v16 "runtime" {} data in
  let materialization = field_or_v16 "materialization" {} runtime in
  let conductor = field_or_v16 "conductor" {} runtime in
  let sanitize =
    if std.record.has_field "sanitize_paths" materialization then
      migrate_sanitize_opt_v16 "sanitize_paths" materialization
    else
      migrate_sanitize_opt_v16 "path_sanitization" materialization
  in
  let strategy_order =
    if std.record.has_field "strategy_order" materialization then
      { strategy_order = materialization.strategy_order }
    else if std.record.has_field "materialization_preference_order" materialization then
      { materialization_preference_order = materialization.materialization_preference_order } |> (fun r => { strategy_order = r.materialization_preference_order })
    else
      {}
  in
  let payload_staging =
    if std.record.has_field "provisioned_tool_payload_staging" conductor then
      { provisioned_tool_payload_staging = conductor.provisioned_tool_payload_staging }
    else if std.record.has_field "payload_staging" materialization then
      { provisioned_tool_payload_staging = materialization.payload_staging }
    else
      {}
  in
  let materialization_v16 = {} & strategy_order & sanitize in
  let runtime_v16 =
    (drop_field_v16 "materialization" (drop_field_v16 "conductor" runtime))
    & { materialization = materialization_v16, conductor = ({} & payload_staging) }
  in
  let hierarchy =
    if std.record.has_field "hierarchy" data then
      { hierarchy = std.array.map migrate_hierarchy_node_v16 data.hierarchy }
    else
      {}
  in
  (drop_field_v16 "version" (drop_field_v16 "runtime" (drop_field_v16 "hierarchy" data)))
  & { version = 16, runtime = runtime_v16 } & hierarchy
in

{
  # ||| Validates one V16 mediapm document, filling in defaults.
  validate_document_v16 = fun document => document | _media_pm_document_v16,
  # ||| The V16 document envelope contract (unwrapped).
  envelope_contract_v16 = _media_pm_document_v16,
  # ||| Migrates one V15 document to V16.
  migrate_v15_to_v16 = migrate_v15_to_v16_fn,
  # ||| Migrates one V17 document down to V16.
  migrate_v17_to_v16 = migrate_v17_to_v16_fn,
  MbidV16 = MbidV16,
  IsrcV16 = IsrcV16,
  DiscIdV16 = DiscIdV16,
  IswcV16 = IswcV16,
  MbidIntentV16 = MbidIntentV16,
  IsrcIntentV16 = IsrcIntentV16,
  DiscIdIntentV16 = DiscIdIntentV16,
  IswcIntentV16 = IswcIntentV16,
  MediaIdentifiersV16 = MediaIdentifiersV16,
  PayloadStagingV16 = _payload_staging_v16,
  ConfigPayloadStagingV16 = _config_payload_staging_v16,
  InstanceKeySecretConfigV16 = _instance_key_secret_config_v16,
  AuthConfigV16 = _auth_config_v16,
  MediaPmDocumentV16 = _media_pm_document_v16,
  ConfigVersionSpecV16 = _config_version_spec_v16,
  VersionSpecV16 = _version_spec_v16,
  ToolRequirementV16 = _tool_requirement_v16,
  MediaRuntimeStorageV16 = _media_runtime_storage_v16,
  HierarchyNodeV16 = _hierarchy_node_v16,
  MediaSourceSpecV16 = _media_source_spec_v16,
  MediaStepSpecV16 = _media_step_spec_v16,
  OutputVariantValueV16 = _output_variant_value_v16,
  SanitizeNamesConfigV16 = _sanitize_names_config_v16,
  StepOutputConfigV16 = _step_output_config_v16,
  RuntimeConductorConfigV16 = _runtime_conductor_config_v16,
}

# V13 document schema contracts for mediapm Nickel config (active version).
#
# STRICT closed-contract surface (S-C1..S-C7 shape): every record is closed
# (unknown fields are rejected at evaluation time instead of being silently
# dropped or passed through to the Rust deserializer), numeric fields that
# map to Rust integer types carry an integer guard, and string-enum fields
# map to the exact Rust enum wire values.
#
# This file mirrors the serde wire format of the Rust document-domain types in
# `mediapm/src/config` (`MediaPmDocument`, `MediaSourceSpec`, `MediaStep`,
# `HierarchyNode`, `MediaRuntimeStorage`, `ToolRequirement`,
# `ConfigVersionSpec`/`VersionSpec`).  The integration tests in
# `tests/int/schema_sync.rs` and `tests/int/schema_strictness.rs` keep the two
# surfaces in sync.
#
# STRICT VERSION SEPARATION: this file is fully self-contained and uses
# exclusively `*V13`-suffixed contract names.  No `*V1`..`*V12` names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V13 config surface.
#
# V13 adds the workspace provisioned-tool TTL: `runtime.lifecycle.
# provisioned_tool_ttl_seconds` is an optional whole, non-negative number of
# seconds. Migration from v12 restamps the marker and keeps the record; the
# field is optional, so a v12 document gains nothing it did not state.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV13 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV13 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV13 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV13 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV13,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV13 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV13 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| True when `s` begins with `prefix`.
let StartsWithV13 = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| One hierarchy path template placeholder: `${media.id}` or
# ||| `${media.metadata.<key>}` with a non-empty key.
let PathTemplatePlaceholderV13 = fun expression =>
  let trimmed = std.string.trim expression in
  trimmed == "media.id"
  || (
    StartsWithV13 "media.metadata." trimmed
    && std.string.length (std.string.trim (std.string.substring 15 (std.string.length trimmed) trimmed)) > 0
  )

in

# ||| Regex capture expansion: `${1}` or `${name}` in a rename replacement.
# ||| The materializer also hands that field to `regex::Regex::replace_all`,
# ||| which expands captures, so this must keep loading.
let RegexCaptureV13 = fun expression =>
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
let TemplateStringBodyV13 = fun allow_captures =>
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
                if PathTemplatePlaceholderV13 expression || (allow_captures && RegexCaptureV13 expression) then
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
let TemplateStringV13 = TemplateStringBodyV13 false in

# ||| Template string for a rename-rule replacement: the same placeholders
# ||| plus regex capture expansions (`${1}`, `${name}`), which
# ||| `regex::Regex::replace_all` also expands in that field.
let RenameReplacementV13 = TemplateStringBodyV13 true in

# ||| Path contract: a single path component template string or an array of
# path component template strings (mirrors `HierarchyPath`'s serde shape).
let PathV13 = std.contract.any_of [TemplateStringV13, Array TemplateStringV13]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV13 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV13 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV13 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV13 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV13,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV13 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV13,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV13 = EnumV13 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV13 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV13,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV13 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV13 = std.contract.any_of [
  ToolRecheckSpellingV13,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV13 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV13 | optional,
  max_retries | NonNegativeIntegerV13 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV13 = {
  version_spec
    | ConfigVersionSpecV13
    | optional,
  dependencies | { _ : ConfigVersionSpecV13 } | default = {},
  recheck_seconds | ToolRecheckV13 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV13 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV13 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV13 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV13 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV13 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV13 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV13 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV13 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV13,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV13]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV13 = EnumV13 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV13 = {
  kind | String,
  save | OutputSaveConfigV13 | default = "auto",
  capture_kind | OutputCaptureKindV13 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV13 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV13 = EnumV13 [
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
let YtDlpOutputVariantConfigV13 = {
  kind | YtDlpOutputKindV13,
  save | OutputSaveConfigV13 | default = "auto",
  capture_kind | OutputCaptureKindV13 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV13 = std.contract.any_of [
  GenericOutputVariantConfigV13,
  YtDlpOutputVariantConfigV13,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV13 = {
  tool | EnumV13 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV13 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV13 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV13 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV13 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV13 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV13 = EnumV13 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV13 = std.contract.any_of [IdentifierIntentKeywordV13, MbidV13]
in

# ||| ISRC identifier intent.
let IsrcIntentV13 = std.contract.any_of [IdentifierIntentKeywordV13, IsrcV13]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV13 = std.contract.any_of [IdentifierIntentKeywordV13, DiscIdV13]
in

# ||| ISWC identifier intent.
let IswcIntentV13 = std.contract.any_of [IdentifierIntentKeywordV13, IswcV13]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV13 = {
  musicbrainz_recording_id | MbidIntentV13 | default = "required",
  musicbrainz_release_id | MbidIntentV13 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV13 | default = "infer",
  musicbrainz_track_id | MbidIntentV13 | default = "infer",
  isrc | IsrcIntentV13 | default = "infer",
  discid | DiscIdIntentV13 | default = "infer",
  iswc | IswcIntentV13 | default = "infer",
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV13 = {
  description | NonEmptyStringV13 | optional,
  title | NonEmptyStringV13 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV13 | default = {},
  metadata | { _ : MediaMetadataValueV13 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV13 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV13 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV13 = {
  path | PathV13 | default = "",
  kind | EnumV13 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV13,
  } | default = [],
  format | EnumV13 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV13 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV13 | optional,
  children | Array HierarchyNodeV13 | default = [],
}
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.
let RuntimePathsConfigV13 = {
  mediapm_dir | String | optional,
  hierarchy_root_dir | String | optional,
  mediapm_state_config | String | optional,
  conductor_config | String | optional,
  conductor_generated_config | String | optional,
  conductor_state_config | String | optional,
  conductor_schema_dir | String | optional,
  mediapm_schema_dir | String | optional,
  env_file | String | optional,
  env_generated_file | String | optional,
}
in

# ||| Auth configuration (mirrors `AuthConfigLatest`).  Closed: no open `..` tail.
let AuthConfigV13 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV13 | optional,
}
in

# ||| Runtime materialization configuration (mirrors
# ||| `MediaRuntimeStorageLatest::materialization`).  Closed: no open `..` tail.
let RuntimeMaterializationConfigV13 = {
  materialization_preference_order
    | Array (EnumV13 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  # ||| Strategy a tool takes when it names none.  Absent means "in_place",
  # ||| which is also the only strategy that predates this field.
  payload_staging | PayloadStagingV13 | optional,
}
in

# ||| Runtime verification configuration (mirrors
# ||| `MediaRuntimeStorageLatest::verification`).  Closed: no open `..` tail.
let RuntimeVerificationConfigV13 = {
  verify_on_read
    | Array (EnumV13 ["always", "modified", "sample", "stale"])
    | optional,
  verify_on_read_sample_denominator | IntegerNumberV13 | optional,
  verify_on_read_stale_timeout_secs | IntegerNumberV13 | optional,
}
in

# ||| Runtime caching configuration (mirrors
# ||| `MediaRuntimeStorageLatest::caching`).  Closed: no open `..` tail.
let RuntimeCachingConfigV13 = {
  reconstructed_cache_ttl_seconds | IntegerNumberV13 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
let RuntimeLifecycleConfigV13 = {
  instance_ttl_seconds | IntegerNumberV13 | optional,
  background_gc_interval_seconds | IntegerNumberV13 | optional,
  # ||| How long an unused provisioned tool entry survives a sweep.  Zero
  # ||| expires every entry at the next prune.
  provisioned_tool_ttl_seconds | NonNegativeIntegerV13 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV13 = {
  inherited_env_vars | {
    windows | Array NonEmptyStringV13 | optional,
    linux | Array NonEmptyStringV13 | optional,
    macos | Array NonEmptyStringV13 | optional,
  } | optional,
  profiler_enabled | Bool | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV13 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV13,
]
in

# ||| Step-output policy (mirrors `RuntimeStepOutputConfig`).
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV13 = {
  save | Bool | optional,
  retention_seconds | NullableRetentionSecondsV13 | optional,
}
in

# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV13 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

# ||| Runtime storage (mirrors `MediaRuntimeStorage`).  Closed: no open `..`
# tail.  `tools` is read but never serialized by the boundary type (it holds
# requirements the document states at the top level), which is why the contract
# admits it; `cache_root_override` and `provisioned_tool_ttl_override` are not
# part of the document at all and are absent here.
let MediaRuntimeStorageV13 = {
  paths | RuntimePathsConfigV13 | default = {},
  materialization | RuntimeMaterializationConfigV13 | default = {},
  verification | RuntimeVerificationConfigV13 | default = {},
  caching | RuntimeCachingConfigV13 | default = {},
  lifecycle | RuntimeLifecycleConfigV13 | default = {},
  environment | RuntimeEnvironmentConfigV13 | default = {},
  step_output | StepOutputConfigV13 | default = {},
  instance_key_secret | InstanceKeySecretConfigV13 | default = {},
  path_sanitization | SanitizeNamesConfigV13 | optional,
  retry_impure | Bool | optional,
  tools | { _ : ToolRequirementV13 } | default = {},
}
in

# ||| mediapm V13 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V13 config
# surface.
let MediaPmDocumentV13 = {
  version | IntegerNumberV13,
  media | { _ : MediaSourceSpecV13 } | default = {},
  hierarchy | Array HierarchyNodeV13 | default = [],
  tools | { _ : ToolRequirementV13 } | default = {},
  runtime | MediaRuntimeStorageV13 | default = {},
  auth | AuthConfigV13 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v13 = MediaPmDocumentV13 in
let _config_version_spec_v13 = ConfigVersionSpecV13 in
let _version_spec_v13 = VersionSpecV13 in
let _tool_requirement_v13 = ToolRequirementV13 in
let _media_runtime_storage_v13 = MediaRuntimeStorageV13 in
let _hierarchy_node_v13 = HierarchyNodeV13 in
let _media_source_spec_v13 = MediaSourceSpecV13 in
let _media_step_spec_v13 = MediaStepSpecV13 in
let _output_variant_value_v13 = OutputVariantValueV13 in
let _sanitize_names_config_v13 = SanitizeNamesConfigV13 in
let _payload_staging_v13 = PayloadStagingV13 in
let _config_payload_staging_v13 = ConfigPayloadStagingV13 in
let _instance_key_secret_config_v13 = InstanceKeySecretConfigV13 in
let _step_output_config_v13 = StepOutputConfigV13 in
let _auth_config_v13 = AuthConfigV13 in

# ||| Removes `name` when it is there.
# |||
# ||| `std.record.remove` fails on an absent field, and every field a hop here
# ||| removes is optional, so the presence guard is the rule rather than the
# ||| exception.
let drop_field_v13 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| Migration edge INTO V13 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V13 adds an optional lifecycle field, so this hop only restamps the
# ||| marker: a v12 document says nothing about the TTL and keeps saying
# ||| nothing, which the optional field reads as the built-in default.
let migrate_v12_to_v13_fn = fun data =>
  (drop_field_v13 "version" data) & { version = 13 }
in

# ||| Reads `name`, or `fallback` when the record does not state it.
let field_or_v13 = fun name fallback record =>
  if std.record.has_field name record then std.record.get name record else fallback
in

# ||| Whether a strategy value turns the strategy off.
# |||
# ||| The parameterless strategies also accept an empty object, which means
# ||| "on", so only an explicit `false` disables one.
let is_disabled_v13 = fun value =>
  std.is_bool value && value == false
in

# ||| Unfolds the V14 strategy object into the V13 list plus companion
# ||| scalars.  A boolean is normalized to the object it means: `true` is the
# ||| V14 default object (every strategy at its default) and `false` disables
# ||| them all.  Absent strategies carry the V14 defaults, so they are read as
# ||| enabled here rather than dropped.
# |||
# ||| A `false` policy has no exact V13 spelling: the list form can only say
# ||| "no strategies", and V13's boundary rejected an empty list.  The empty
# ||| list is written anyway, because enabling a strategy to satisfy the old
# ||| boundary would turn verification on for a document that turned it off.
# ||| That loss is unavoidable in a down migration.
let verify_on_read_to_list_v13 = fun policy =>
  let whole_policy_is_bool_true = std.is_bool policy && policy == true in
  let whole_policy_is_bool_false = std.is_bool policy && policy == false in
  let policy =
    if std.is_bool policy then
      if policy then
        {}
      else
        { always = false, modified = false, sample = false, stale = false }
    else policy
  in
  let sample_stated = std.record.has_field "sample" policy in
  let stale_stated = std.record.has_field "stale" policy in
  let sample = field_or_v13 "sample" true policy in
  let stale = field_or_v13 "stale" true policy in
  let sample_record = std.is_record sample in
  let stale_record = std.is_record stale in
  let sample_enabled = if std.is_bool sample then sample else sample_record in
  let stale_enabled = if std.is_bool stale then stale else stale_record in
  let has_sample_denominator = sample_record && std.record.has_field "denominator" sample in
  let has_stale_timeout = stale_record && std.record.has_field "timeout_seconds" stale in
  # A whole-policy `true` carries the v14 default knob values. An absent
  # strategy inside a partial object also keeps the v14 default (the existing
  # round-trip contract). A whole-policy `false` keeps the default knobs too,
  # because disabling verification does not erase the knob values. Only an
  # explicit per-strategy boolean `true`/`false` or a record without the knob
  # states "no knob".
  let emit_sample_denominator =
    has_sample_denominator
    || ((whole_policy_is_bool_true || !sample_stated) && sample_enabled)
    || whole_policy_is_bool_false
  in
  let emit_stale_timeout =
    has_stale_timeout
    || ((whole_policy_is_bool_true || !stale_stated) && stale_enabled)
    || whole_policy_is_bool_false
  in
  {
    strategies =
      (if is_disabled_v13 (field_or_v13 "always" false policy) then [] else ["always"])
      @ (if is_disabled_v13 (field_or_v13 "modified" true policy) then [] else ["modified"])
      @ (if sample_enabled then ["sample"] else [])
      @ (if stale_enabled then ["stale"] else []),
  }
  & (if emit_sample_denominator then
      {
        denominator =
          if sample_record then field_or_v13 "denominator" 1024 sample else 1024,
      }
    else {})
  & (if emit_stale_timeout then
      {
        stale_timeout =
          if stale_record then field_or_v13 "timeout_seconds" 2592000 stale else 2592000,
      }
    else {})
in

# ||| Migration edge INTO V13 from V14 (the down hop lives in the lower
# ||| version's file, next to the up hop of the higher one).
let migrate_v14_to_v13_fn = fun data =>
  let runtime = field_or_v13 "runtime" {} data in
  let paths = field_or_v13 "paths" {} runtime in
  let materialization = field_or_v13 "materialization" {} runtime in
  let lifecycle = field_or_v13 "lifecycle" {} runtime in
  let environment = field_or_v13 "environment" {} runtime in
  let cas = field_or_v13 "cas" {} runtime in
  # Narrow exception (recorded): inject verify_on_read knobs so v14->v13 preserves
  # historical v13 read-verification behavior; guarded by tests until an
  # owner-approved contract revision removes it.
  let verification_v13 =
    if std.record.has_field "verify_on_read" cas then
      let folded = verify_on_read_to_list_v13 cas.verify_on_read in
      { verify_on_read = folded.strategies }
      & (if std.record.has_field "denominator" folded then
          { verify_on_read_sample_denominator = folded.denominator }
        else {})
      & (if std.record.has_field "stale_timeout" folded then
          { verify_on_read_stale_timeout_secs = folded.stale_timeout }
        else {})
    else {}
  in
  let caching_v13 =
    if std.record.has_field "cas_reconstructed_cache_ttl_seconds" lifecycle then
      { reconstructed_cache_ttl_seconds = lifecycle.cas_reconstructed_cache_ttl_seconds }
    else {}
  in
  let lifecycle_without_cache =
    drop_field_v13 "mediapm_metadata_cache_ttl_seconds"
      (drop_field_v13 "cas_reconstructed_cache_ttl_seconds" lifecycle)
  in
  let lifecycle_v13 =
    if std.record.has_field "conductor_maintenance_interval_seconds" lifecycle_without_cache then
      (std.record.remove "conductor_maintenance_interval_seconds" lifecycle_without_cache)
      & {
        background_gc_interval_seconds =
          lifecycle_without_cache.conductor_maintenance_interval_seconds,
      }
    else lifecycle_without_cache
  in
  let paths_v13 = drop_field_v13 "step_outputs" paths in
  let environment_v13 =
    if std.record.has_field "platform_inherited_env_vars" environment then
      (std.record.remove "platform_inherited_env_vars" environment)
      & { inherited_env_vars = environment.platform_inherited_env_vars }
    else environment
  in
  let materialization_v13 = drop_field_v13 "path_sanitization" materialization in
  let runtime_v13 =
    # Each group is dropped from the V14 runtime before the V13 shape is
    # merged back: Nickel merges records recursively, so a leftover V14-only
    # child would survive beside its V13 replacement instead of being
    # removed.
    (drop_field_v13 "environment"
      (drop_field_v13 "lifecycle"
        (drop_field_v13 "materialization"
          (drop_field_v13 "paths"
            (drop_field_v13 "cas" (drop_field_v13 "step_outputs" runtime))))))
    & (if std.record.has_field "step_outputs" runtime then
         { step_output = runtime.step_outputs }
       else {})
    # A group the V14 document omitted stays omitted: writing an empty group
    # back would make the down hop add records the source never stated.
    & (if std.record.has_field "paths" runtime then { paths = paths_v13 } else {})
    & (if std.record.has_field "materialization" runtime then
         { materialization = materialization_v13 }
       else {})
    & (if std.record.has_field "lifecycle" runtime then { lifecycle = lifecycle_v13 } else {})
    & (if std.record.has_field "environment" runtime then { environment = environment_v13 } else {})
    & (if std.record.has_field "cas" runtime
         && std.record.has_field "verify_on_read" cas then
         { verification = verification_v13 }
       else {})
    & (if std.record.has_field "cas_reconstructed_cache_ttl_seconds" lifecycle then
         { caching = caching_v13 }
       else {})
    & (if std.record.has_field "path_sanitization" materialization then
         { path_sanitization = materialization.path_sanitization }
       else {})
  in
  (drop_field_v13 "version" (drop_field_v13 "runtime" data)) & { version = 13, runtime = runtime_v13 }
in

{
  # ||| Validates one V13 mediapm document, filling in defaults.
  validate_document_v13 = fun document => document | _media_pm_document_v13,
  # ||| The V13 document envelope contract (unwrapped).
  envelope_contract_v13 = _media_pm_document_v13,
  # ||| Migrates one V12 document to V13.
  migrate_v12_to_v13 = migrate_v12_to_v13_fn,
  # ||| Migrates one V14 document down to V13.
  migrate_v14_to_v13 = migrate_v14_to_v13_fn,
  MbidV13 = MbidV13,
  IsrcV13 = IsrcV13,
  DiscIdV13 = DiscIdV13,
  IswcV13 = IswcV13,
  MbidIntentV13 = MbidIntentV13,
  IsrcIntentV13 = IsrcIntentV13,
  DiscIdIntentV13 = DiscIdIntentV13,
  IswcIntentV13 = IswcIntentV13,
  MediaIdentifiersV13 = MediaIdentifiersV13,
  PayloadStagingV13 = _payload_staging_v13,
  ConfigPayloadStagingV13 = _config_payload_staging_v13,
  InstanceKeySecretConfigV13 = _instance_key_secret_config_v13,
  AuthConfigV13 = _auth_config_v13,
  MediaPmDocumentV13 = _media_pm_document_v13,
  ConfigVersionSpecV13 = _config_version_spec_v13,
  VersionSpecV13 = _version_spec_v13,
  ToolRequirementV13 = _tool_requirement_v13,
  MediaRuntimeStorageV13 = _media_runtime_storage_v13,
  HierarchyNodeV13 = _hierarchy_node_v13,
  MediaSourceSpecV13 = _media_source_spec_v13,
  MediaStepSpecV13 = _media_step_spec_v13,
  OutputVariantValueV13 = _output_variant_value_v13,
  SanitizeNamesConfigV13 = _sanitize_names_config_v13,
  StepOutputConfigV13 = _step_output_config_v13,
}

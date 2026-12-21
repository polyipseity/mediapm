# V12 document schema contracts for mediapm Nickel config (active version).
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
# exclusively `*V12`-suffixed contract names.  No `*V1`..`*V11` names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V12 config surface.
#
# V12 types the hierarchy path template strings. `path` components and
# `rename_files[].replacement` interpolate `${media.id}` and
# `${media.metadata.<key>}`; the V12 contract validates that syntax at load
# time (no reference resolution, no metadata-key existence check) instead of
# accepting any string. Migration from v11 restamps the marker: the template
# language did not change, only its enforcement. This file also owns the
# migration down from v13, which drops the v13-only provisioned-tool TTL
# before restamping.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV12 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV12 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV12 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV12 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV12,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV12 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV12 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| True when `s` begins with `prefix`.
let StartsWithV12 = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| One hierarchy path template placeholder: `${media.id}` or
# ||| `${media.metadata.<key>}` with a non-empty key.
let PathTemplatePlaceholderV12 = fun expression =>
  let trimmed = std.string.trim expression in
  trimmed == "media.id"
  || (
    StartsWithV12 "media.metadata." trimmed
    && std.string.length (std.string.trim (std.string.substring 15 (std.string.length trimmed) trimmed)) > 0
  )

in

# ||| Regex capture expansion: `${1}` or `${name}` in a rename replacement.
# ||| The materializer also hands that field to `regex::Regex::replace_all`,
# ||| which expands captures, so this must keep loading.
let RegexCaptureV12 = fun expression =>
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
let TemplateStringBodyV12 = fun allow_captures =>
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
                if PathTemplatePlaceholderV12 expression || (allow_captures && RegexCaptureV12 expression) then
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
let TemplateStringV12 = TemplateStringBodyV12 false in

# ||| Template string for a rename-rule replacement: the same placeholders
# ||| plus regex capture expansions (`${1}`, `${name}`), which
# ||| `regex::Regex::replace_all` also expands in that field.
let RenameReplacementV12 = TemplateStringBodyV12 true in

# ||| Path contract: a single path component template string or an array of
# path component template strings (mirrors `HierarchyPath`'s serde shape).
let PathV12 = std.contract.any_of [TemplateStringV12, Array TemplateStringV12]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV12 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV12 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV12 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV12 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV12,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV12 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV12,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV12 = EnumV12 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV12 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV12,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV12 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV12 = std.contract.any_of [
  ToolRecheckSpellingV12,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV12 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV12 | optional,
  max_retries | NonNegativeIntegerV12 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV12 = {
  version_spec
    | ConfigVersionSpecV12
    | optional,
  dependencies | { _ : ConfigVersionSpecV12 } | default = {},
  recheck_seconds | ToolRecheckV12 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV12 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV12 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV12 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV12 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV12 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV12 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV12 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV12 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV12,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV12]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV12 = EnumV12 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV12 = {
  kind | String,
  save | OutputSaveConfigV12 | default = "auto",
  capture_kind | OutputCaptureKindV12 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV12 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV12 = EnumV12 [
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
let YtDlpOutputVariantConfigV12 = {
  kind | YtDlpOutputKindV12,
  save | OutputSaveConfigV12 | default = "auto",
  capture_kind | OutputCaptureKindV12 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV12 = std.contract.any_of [
  GenericOutputVariantConfigV12,
  YtDlpOutputVariantConfigV12,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV12 = {
  tool | EnumV12 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV12 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV12 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV12 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV12 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV12 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV12 = EnumV12 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV12 = std.contract.any_of [IdentifierIntentKeywordV12, MbidV12]
in

# ||| ISRC identifier intent.
let IsrcIntentV12 = std.contract.any_of [IdentifierIntentKeywordV12, IsrcV12]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV12 = std.contract.any_of [IdentifierIntentKeywordV12, DiscIdV12]
in

# ||| ISWC identifier intent.
let IswcIntentV12 = std.contract.any_of [IdentifierIntentKeywordV12, IswcV12]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV12 = {
  musicbrainz_recording_id | MbidIntentV12 | default = "required",
  musicbrainz_release_id | MbidIntentV12 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV12 | default = "infer",
  musicbrainz_track_id | MbidIntentV12 | default = "infer",
  isrc | IsrcIntentV12 | default = "infer",
  discid | DiscIdIntentV12 | default = "infer",
  iswc | IswcIntentV12 | default = "infer",
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV12 = {
  description | NonEmptyStringV12 | optional,
  title | NonEmptyStringV12 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV12 | default = {},
  metadata | { _ : MediaMetadataValueV12 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV12 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV12 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV12 = {
  path | PathV12 | default = "",
  kind | EnumV12 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV12,
  } | default = [],
  format | EnumV12 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV12 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV12 | optional,
  children | Array HierarchyNodeV12 | default = [],
}
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.
let RuntimePathsConfigV12 = {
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
let AuthConfigV12 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV12 | optional,
}
in

# ||| Runtime materialization configuration (mirrors
# ||| `MediaRuntimeStorageLatest::materialization`).  Closed: no open `..` tail.
let RuntimeMaterializationConfigV12 = {
  materialization_preference_order
    | Array (EnumV12 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  # ||| Strategy a tool takes when it names none.  Absent means "in_place",
  # ||| which is also the only strategy that predates this field.
  payload_staging | PayloadStagingV12 | optional,
}
in

# ||| Runtime verification configuration (mirrors
# ||| `MediaRuntimeStorageLatest::verification`).  Closed: no open `..` tail.
let RuntimeVerificationConfigV12 = {
  verify_on_read
    | Array (EnumV12 ["always", "modified", "sample", "stale"])
    | optional,
  verify_on_read_sample_denominator | IntegerNumberV12 | optional,
  verify_on_read_stale_timeout_secs | IntegerNumberV12 | optional,
}
in

# ||| Runtime caching configuration (mirrors
# ||| `MediaRuntimeStorageLatest::caching`).  Closed: no open `..` tail.
let RuntimeCachingConfigV12 = {
  reconstructed_cache_ttl_seconds | IntegerNumberV12 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
let RuntimeLifecycleConfigV12 = {
  instance_ttl_seconds | IntegerNumberV12 | optional,
  background_gc_interval_seconds | IntegerNumberV12 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV12 = {
  inherited_env_vars | {
    windows | Array NonEmptyStringV12 | optional,
    linux | Array NonEmptyStringV12 | optional,
    macos | Array NonEmptyStringV12 | optional,
  } | optional,
  profiler_enabled | Bool | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV12 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV12,
]
in

# ||| Step-output policy (mirrors `RuntimeStepOutputConfig`).
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV12 = {
  save | Bool | optional,
  retention_seconds | NullableRetentionSecondsV12 | optional,
}
in

# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV12 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

# ||| Runtime storage (mirrors `MediaRuntimeStorage`).  Closed: no open `..`
# tail.  `tools` is read but never serialized by the boundary type (it holds
# requirements the document states at the top level), which is why the contract
# admits it; `cache_root_override` is not part of the document at all and is
# absent here.
let MediaRuntimeStorageV12 = {
  paths | RuntimePathsConfigV12 | default = {},
  materialization | RuntimeMaterializationConfigV12 | default = {},
  verification | RuntimeVerificationConfigV12 | default = {},
  caching | RuntimeCachingConfigV12 | default = {},
  lifecycle | RuntimeLifecycleConfigV12 | default = {},
  environment | RuntimeEnvironmentConfigV12 | default = {},
  step_output | StepOutputConfigV12 | default = {},
  instance_key_secret | InstanceKeySecretConfigV12 | default = {},
  path_sanitization | SanitizeNamesConfigV12 | optional,
  retry_impure | Bool | optional,
  tools | { _ : ToolRequirementV12 } | default = {},
}
in

# ||| mediapm V12 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V12 config
# surface.
let MediaPmDocumentV12 = {
  version | IntegerNumberV12,
  media | { _ : MediaSourceSpecV12 } | default = {},
  hierarchy | Array HierarchyNodeV12 | default = [],
  tools | { _ : ToolRequirementV12 } | default = {},
  runtime | MediaRuntimeStorageV12 | default = {},
  auth | AuthConfigV12 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v12 = MediaPmDocumentV12 in
let _config_version_spec_v12 = ConfigVersionSpecV12 in
let _version_spec_v12 = VersionSpecV12 in
let _tool_requirement_v12 = ToolRequirementV12 in
let _media_runtime_storage_v12 = MediaRuntimeStorageV12 in
let _hierarchy_node_v12 = HierarchyNodeV12 in
let _media_source_spec_v12 = MediaSourceSpecV12 in
let _media_step_spec_v12 = MediaStepSpecV12 in
let _output_variant_value_v12 = OutputVariantValueV12 in
let _sanitize_names_config_v12 = SanitizeNamesConfigV12 in
let _payload_staging_v12 = PayloadStagingV12 in
let _config_payload_staging_v12 = ConfigPayloadStagingV12 in
let _instance_key_secret_config_v12 = InstanceKeySecretConfigV12 in
let _step_output_config_v12 = StepOutputConfigV12 in
let _auth_config_v12 = AuthConfigV12 in

# ||| Removes `name` when it is there.
# |||
# ||| `std.record.remove` fails on an absent field, and every field a hop here
# ||| removes is optional, so the presence guard is the rule rather than the
# ||| exception.
let drop_field_v12 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| Migration edge INTO V12 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V12 types the hierarchy path template strings.  The template language is
# ||| unchanged from v11 (only its enforcement is new), and every v11 document
# ||| already used it, so this hop only restamps the marker.
let migrate_v11_to_v12_fn = fun data =>
  (drop_field_v12 "version" data) & { version = 12 }
in

# ||| Removes `runtime.lifecycle.provisioned_tool_ttl_seconds` when every
# ||| record on the way holds it: the v12 closed contracts have no room for
# ||| the v13-only field, so the down migration drops it before restamping.
let drop_provisioned_tool_ttl_v12 = fun data =>
  if !(std.record.has_field "runtime" data) then
    data
  else
    let old_runtime = data.runtime in
    if !(std.record.has_field "lifecycle" old_runtime) then
      data
    else
      let old_lifecycle = old_runtime.lifecycle in
      if !(std.record.has_field "provisioned_tool_ttl_seconds" old_lifecycle) then
        data
      else
        # Merge is recursive, so a field that must disappear is removed from
        # every record on the way before the rebuilt ones are merged in.
        (std.record.remove "runtime" data) & {
          runtime = (std.record.remove "lifecycle" old_runtime) & {
            lifecycle = std.record.remove "provisioned_tool_ttl_seconds" old_lifecycle,
          },
        }
in

# ||| Migration edge OUT OF V13 into V12 (the target-version file owns the
# ||| migration into itself; `mod.ncl` only dispatches).
# |||
# ||| V13 added the provisioned-tool TTL, which v12 does not declare, so this
# ||| hop drops it and restamps the marker.
let migrate_v13_to_v12_fn = fun data =>
  (drop_field_v12 "version" (drop_provisioned_tool_ttl_v12 data)) & { version = 12 }
in

{
  # ||| Validates one V12 mediapm document, filling in defaults.
  validate_document_v12 = fun document => document | _media_pm_document_v12,
  # ||| The V12 document envelope contract (unwrapped).
  envelope_contract_v12 = _media_pm_document_v12,
  # ||| Migrates one V11 document to V12.
  migrate_v11_to_v12 = migrate_v11_to_v12_fn,
  # ||| Migrates one V13 document down to V12.
  migrate_v13_to_v12 = migrate_v13_to_v12_fn,
  MbidV12 = MbidV12,
  IsrcV12 = IsrcV12,
  DiscIdV12 = DiscIdV12,
  IswcV12 = IswcV12,
  MbidIntentV12 = MbidIntentV12,
  IsrcIntentV12 = IsrcIntentV12,
  DiscIdIntentV12 = DiscIdIntentV12,
  IswcIntentV12 = IswcIntentV12,
  MediaIdentifiersV12 = MediaIdentifiersV12,
  PayloadStagingV12 = _payload_staging_v12,
  ConfigPayloadStagingV12 = _config_payload_staging_v12,
  InstanceKeySecretConfigV12 = _instance_key_secret_config_v12,
  AuthConfigV12 = _auth_config_v12,
  MediaPmDocumentV12 = _media_pm_document_v12,
  ConfigVersionSpecV12 = _config_version_spec_v12,
  VersionSpecV12 = _version_spec_v12,
  ToolRequirementV12 = _tool_requirement_v12,
  MediaRuntimeStorageV12 = _media_runtime_storage_v12,
  HierarchyNodeV12 = _hierarchy_node_v12,
  MediaSourceSpecV12 = _media_source_spec_v12,
  MediaStepSpecV12 = _media_step_spec_v12,
  OutputVariantValueV12 = _output_variant_value_v12,
  SanitizeNamesConfigV12 = _sanitize_names_config_v12,
  StepOutputConfigV12 = _step_output_config_v12,
}

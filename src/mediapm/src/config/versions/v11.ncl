# V11 document schema contracts for mediapm Nickel config (active version).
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
# exclusively `*V11`-suffixed contract names.  No `*V1`..`*V10` names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V11 config surface.
#
# V11 adds `runtime.step_output`: whether a successful run's captured outputs
# are written under the conductor's outputs directory, and how long those run
# directories are kept. Migration from v10 leaves the group absent, so the
# documented defaults apply.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV11 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV11 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV11 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV11 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV11,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV11 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV11 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| Path contract: a single path component string or an array of path
# component strings (mirrors `HierarchyPath`'s serde shape).
let PathV11 = std.contract.any_of [String, Array String]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV11 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV11 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV11 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV11 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV11,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV11 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV11,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV11 = EnumV11 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV11 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV11,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV11 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV11 = std.contract.any_of [
  ToolRecheckSpellingV11,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV11 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV11 | optional,
  max_retries | NonNegativeIntegerV11 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV11 = {
  version_spec
    | ConfigVersionSpecV11
    | optional,
  dependencies | { _ : ConfigVersionSpecV11 } | default = {},
  recheck_seconds | ToolRecheckV11 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV11 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV11 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV11 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV11 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV11 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV11 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV11 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV11 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV11,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV11]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV11 = EnumV11 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV11 = {
  kind | String,
  save | OutputSaveConfigV11 | default = "auto",
  capture_kind | OutputCaptureKindV11 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV11 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV11 = EnumV11 [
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
let YtDlpOutputVariantConfigV11 = {
  kind | YtDlpOutputKindV11,
  save | OutputSaveConfigV11 | default = "auto",
  capture_kind | OutputCaptureKindV11 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV11 = std.contract.any_of [
  GenericOutputVariantConfigV11,
  YtDlpOutputVariantConfigV11,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV11 = {
  tool | EnumV11 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV11 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV11 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV11 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV11 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV11 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV11 = EnumV11 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV11 = std.contract.any_of [IdentifierIntentKeywordV11, MbidV11]
in

# ||| ISRC identifier intent.
let IsrcIntentV11 = std.contract.any_of [IdentifierIntentKeywordV11, IsrcV11]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV11 = std.contract.any_of [IdentifierIntentKeywordV11, DiscIdV11]
in

# ||| ISWC identifier intent.
let IswcIntentV11 = std.contract.any_of [IdentifierIntentKeywordV11, IswcV11]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV11 = {
  musicbrainz_recording_id | MbidIntentV11 | default = "required",
  musicbrainz_release_id | MbidIntentV11 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV11 | default = "infer",
  musicbrainz_track_id | MbidIntentV11 | default = "infer",
  isrc | IsrcIntentV11 | default = "infer",
  discid | DiscIdIntentV11 | default = "infer",
  iswc | IswcIntentV11 | default = "infer",
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV11 = {
  description | NonEmptyStringV11 | optional,
  title | NonEmptyStringV11 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV11 | default = {},
  metadata | { _ : MediaMetadataValueV11 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV11 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV11 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV11 = {
  path | PathV11 | default = "",
  kind | EnumV11 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | String,
  } | default = [],
  format | EnumV11 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV11 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV11 | optional,
  children | Array HierarchyNodeV11 | default = [],
}
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.
let RuntimePathsConfigV11 = {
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
let AuthConfigV11 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV11 | optional,
}
in

# ||| Runtime materialization configuration (mirrors
# ||| `MediaRuntimeStorageLatest::materialization`).  Closed: no open `..` tail.
let RuntimeMaterializationConfigV11 = {
  materialization_preference_order
    | Array (EnumV11 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  # ||| Strategy a tool takes when it names none.  Absent means "in_place",
  # ||| which is also the only strategy that predates this field.
  payload_staging | PayloadStagingV11 | optional,
}
in

# ||| Runtime verification configuration (mirrors
# ||| `MediaRuntimeStorageLatest::verification`).  Closed: no open `..` tail.
let RuntimeVerificationConfigV11 = {
  verify_on_read
    | Array (EnumV11 ["always", "modified", "sample", "stale"])
    | optional,
  verify_on_read_sample_denominator | IntegerNumberV11 | optional,
  verify_on_read_stale_timeout_secs | IntegerNumberV11 | optional,
}
in

# ||| Runtime caching configuration (mirrors
# ||| `MediaRuntimeStorageLatest::caching`).  Closed: no open `..` tail.
let RuntimeCachingConfigV11 = {
  reconstructed_cache_ttl_seconds | IntegerNumberV11 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
let RuntimeLifecycleConfigV11 = {
  instance_ttl_seconds | IntegerNumberV11 | optional,
  background_gc_interval_seconds | IntegerNumberV11 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV11 = {
  inherited_env_vars | {
    windows | Array NonEmptyStringV11 | optional,
    linux | Array NonEmptyStringV11 | optional,
    macos | Array NonEmptyStringV11 | optional,
  } | optional,
  profiler_enabled | Bool | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV11 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV11,
]
in

# ||| Step-output policy (mirrors `RuntimeStepOutputConfig`).
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV11 = {
  save | Bool | optional,
  retention_seconds | NullableRetentionSecondsV11 | optional,
}
in

# ||| Runtime storage (mirrors `MediaRuntimeStorage`).  Closed: no open `..`
# tail.  `tools` is read but never serialized by the boundary type (it holds
# requirements the document states at the top level), which is why the contract
# admits it; `cache_root_override` is not part of the document at all and is
# absent here.
# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV11 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

let MediaRuntimeStorageV11 = {
  paths | RuntimePathsConfigV11 | default = {},
  materialization | RuntimeMaterializationConfigV11 | default = {},
  verification | RuntimeVerificationConfigV11 | default = {},
  caching | RuntimeCachingConfigV11 | default = {},
  lifecycle | RuntimeLifecycleConfigV11 | default = {},
  environment | RuntimeEnvironmentConfigV11 | default = {},
  step_output | StepOutputConfigV11 | default = {},
  instance_key_secret | InstanceKeySecretConfigV11 | default = {},
  path_sanitization | SanitizeNamesConfigV11 | optional,
  retry_impure | Bool | optional,
  tools | { _ : ToolRequirementV11 } | default = {},
}
in

# ||| mediapm V11 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V11 config
# surface.
let MediaPmDocumentV11 = {
  version | IntegerNumberV11,
  media | { _ : MediaSourceSpecV11 } | default = {},
  hierarchy | Array HierarchyNodeV11 | default = [],
  tools | { _ : ToolRequirementV11 } | default = {},
  runtime | MediaRuntimeStorageV11 | default = {},
  auth | AuthConfigV11 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v11 = MediaPmDocumentV11 in
let _config_version_spec_v11 = ConfigVersionSpecV11 in
let _version_spec_v11 = VersionSpecV11 in
let _tool_requirement_v11 = ToolRequirementV11 in
let _media_runtime_storage_v11 = MediaRuntimeStorageV11 in
let _hierarchy_node_v11 = HierarchyNodeV11 in
let _media_source_spec_v11 = MediaSourceSpecV11 in
let _media_step_spec_v11 = MediaStepSpecV11 in
let _output_variant_value_v11 = OutputVariantValueV11 in
let _sanitize_names_config_v11 = SanitizeNamesConfigV11 in
let _payload_staging_v11 = PayloadStagingV11 in
let _config_payload_staging_v11 = ConfigPayloadStagingV11 in
let _instance_key_secret_config_v11 = InstanceKeySecretConfigV11 in
let _step_output_config_v11 = StepOutputConfigV11 in
let _auth_config_v11 = AuthConfigV11 in

# ||| Removes `name` when it is there.
# |||
# ||| `std.record.remove` fails on an absent field, and every field a hop here
# ||| removes is optional, so the presence guard is the rule rather than the
# ||| exception.
let drop_field_v11 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| Migration edge INTO V11 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V11 adds the step-output policy; an absent group keeps the defaults the
# ||| v11 contract documents, so this hop only restamps the marker.
let migrate_v10_to_v11_fn = fun data =>
  (drop_field_v11 "version" data) & { version = 11 }
in

# ||| Migration edge OUT OF V11 into V12 (the target-version file owns the
# ||| forward hop, so the reverse hop lives here).
# |||
# ||| V12 only types the hierarchy path template strings; the template
# ||| language itself is unchanged, so this hop only restamps the marker.
let migrate_v12_to_v11_fn = fun data =>
  (drop_field_v11 "version" data) & { version = 11 }
in

{
  # ||| Validates one V11 mediapm document, filling in defaults.
  validate_document_v11 = fun document => document | _media_pm_document_v11,
  # ||| The V11 document envelope contract (unwrapped).
  envelope_contract_v11 = _media_pm_document_v11,
  # ||| Migrates one V10 document to V11.
  migrate_v10_to_v11 = migrate_v10_to_v11_fn,
  # ||| Migrates one V12 document down to V11.
  migrate_v12_to_v11 = migrate_v12_to_v11_fn,
  MbidV11 = MbidV11,
  IsrcV11 = IsrcV11,
  DiscIdV11 = DiscIdV11,
  IswcV11 = IswcV11,
  MbidIntentV11 = MbidIntentV11,
  IsrcIntentV11 = IsrcIntentV11,
  DiscIdIntentV11 = DiscIdIntentV11,
  IswcIntentV11 = IswcIntentV11,
  MediaIdentifiersV11 = MediaIdentifiersV11,
  PayloadStagingV11 = _payload_staging_v11,
  ConfigPayloadStagingV11 = _config_payload_staging_v11,
  InstanceKeySecretConfigV11 = _instance_key_secret_config_v11,
  AuthConfigV11 = _auth_config_v11,
  MediaPmDocumentV11 = _media_pm_document_v11,
  ConfigVersionSpecV11 = _config_version_spec_v11,
  VersionSpecV11 = _version_spec_v11,
  ToolRequirementV11 = _tool_requirement_v11,
  MediaRuntimeStorageV11 = _media_runtime_storage_v11,
  HierarchyNodeV11 = _hierarchy_node_v11,
  MediaSourceSpecV11 = _media_source_spec_v11,
  MediaStepSpecV11 = _media_step_spec_v11,
  OutputVariantValueV11 = _output_variant_value_v11,
  SanitizeNamesConfigV11 = _sanitize_names_config_v11,
  StepOutputConfigV11 = _step_output_config_v11,
}

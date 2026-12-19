# V10 document schema contracts for mediapm Nickel config (active version).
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
# exclusively `*V10`-suffixed contract names.  No `*V1`..`*V10` names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V10 config surface.
#
# V10 replaces `musicbrainz_identity` with per-identifier intent fields
# (`none` / `infer` / `required` / explicit). Migration from v10 maps legacy
# identity modes to intents and maps `musicbrainz_release_id = "auto"` to
# `"infer"`.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV10 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV10 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV10 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV10 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV10,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV10 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV10 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| Path contract: a single path component string or an array of path
# component strings (mirrors `HierarchyPath`'s serde shape).
let PathV10 = std.contract.any_of [String, Array String]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV10 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV10 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV10 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV10 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV10,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV10 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV10,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV10 = EnumV10 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV10 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV10,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV10 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV10 = std.contract.any_of [
  ToolRecheckSpellingV10,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV10 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV10 | optional,
  max_retries | NonNegativeIntegerV10 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV10 = {
  version_spec
    | ConfigVersionSpecV10
    | optional,
  dependencies | { _ : ConfigVersionSpecV10 } | default = {},
  recheck_seconds | ToolRecheckV10 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV10 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV10 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV10 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV10 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV10 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV10 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV10 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV10 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV10,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV10]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV10 = EnumV10 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV10 = {
  kind | String,
  save | OutputSaveConfigV10 | default = "auto",
  capture_kind | OutputCaptureKindV10 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV10 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV10 = EnumV10 [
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
let YtDlpOutputVariantConfigV10 = {
  kind | YtDlpOutputKindV10,
  save | OutputSaveConfigV10 | default = "auto",
  capture_kind | OutputCaptureKindV10 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV10 = std.contract.any_of [
  GenericOutputVariantConfigV10,
  YtDlpOutputVariantConfigV10,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV10 = {
  tool | EnumV10 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV10 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV10 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV10 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV10 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV10 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV10 = EnumV10 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV10 = std.contract.any_of [IdentifierIntentKeywordV10, MbidV10]
in

# ||| ISRC identifier intent.
let IsrcIntentV10 = std.contract.any_of [IdentifierIntentKeywordV10, IsrcV10]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV10 = std.contract.any_of [IdentifierIntentKeywordV10, DiscIdV10]
in

# ||| ISWC identifier intent.
let IswcIntentV10 = std.contract.any_of [IdentifierIntentKeywordV10, IswcV10]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV10 = {
  musicbrainz_recording_id | MbidIntentV10 | default = "required",
  musicbrainz_release_id | MbidIntentV10 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV10 | default = "infer",
  musicbrainz_track_id | MbidIntentV10 | default = "infer",
  isrc | IsrcIntentV10 | default = "infer",
  discid | DiscIdIntentV10 | default = "infer",
  iswc | IswcIntentV10 | default = "infer",
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV10 = {
  description | NonEmptyStringV10 | optional,
  title | NonEmptyStringV10 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV10 | default = {},
  metadata | { _ : MediaMetadataValueV10 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV10 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV10 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV10 = {
  path | PathV10 | default = "",
  kind | EnumV10 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | String,
  } | default = [],
  format | EnumV10 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV10 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV10 | optional,
  children | Array HierarchyNodeV10 | default = [],
}
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.
let RuntimePathsConfigV10 = {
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
let AuthConfigV10 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV10 | optional,
}
in

# ||| Runtime materialization configuration (mirrors
# ||| `MediaRuntimeStorageLatest::materialization`).  Closed: no open `..` tail.
let RuntimeMaterializationConfigV10 = {
  materialization_preference_order
    | Array (EnumV10 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  # ||| Strategy a tool takes when it names none.  Absent means "in_place",
  # ||| which is also the only strategy that predates this field.
  payload_staging | PayloadStagingV10 | optional,
}
in

# ||| Runtime verification configuration (mirrors
# ||| `MediaRuntimeStorageLatest::verification`).  Closed: no open `..` tail.
let RuntimeVerificationConfigV10 = {
  verify_on_read
    | Array (EnumV10 ["always", "modified", "sample", "stale"])
    | optional,
  verify_on_read_sample_denominator | IntegerNumberV10 | optional,
  verify_on_read_stale_timeout_secs | IntegerNumberV10 | optional,
}
in

# ||| Runtime caching configuration (mirrors
# ||| `MediaRuntimeStorageLatest::caching`).  Closed: no open `..` tail.
let RuntimeCachingConfigV10 = {
  reconstructed_cache_ttl_seconds | IntegerNumberV10 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
let RuntimeLifecycleConfigV10 = {
  instance_ttl_seconds | IntegerNumberV10 | optional,
  background_gc_interval_seconds | IntegerNumberV10 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV10 = {
  inherited_env_vars | {
    windows | Array NonEmptyStringV10 | optional,
    linux | Array NonEmptyStringV10 | optional,
    macos | Array NonEmptyStringV10 | optional,
  } | optional,
  profiler_enabled | Bool | optional,
}
in

# ||| Runtime storage (mirrors `MediaRuntimeStorage`).  Closed: no open `..`
# tail.  `tools` is read but never serialized by the boundary type (it holds
# requirements the document states at the top level), which is why the contract
# admits it; `cache_root_override` is not part of the document at all and is
# absent here.
# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV10 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

let MediaRuntimeStorageV10 = {
  paths | RuntimePathsConfigV10 | default = {},
  materialization | RuntimeMaterializationConfigV10 | default = {},
  verification | RuntimeVerificationConfigV10 | default = {},
  caching | RuntimeCachingConfigV10 | default = {},
  lifecycle | RuntimeLifecycleConfigV10 | default = {},
  environment | RuntimeEnvironmentConfigV10 | default = {},
  instance_key_secret | InstanceKeySecretConfigV10 | default = {},
  path_sanitization | SanitizeNamesConfigV10 | optional,
  retry_impure | Bool | optional,
  tools | { _ : ToolRequirementV10 } | default = {},
}
in

# ||| mediapm V10 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V10 config
# surface.
let MediaPmDocumentV10 = {
  version | IntegerNumberV10,
  media | { _ : MediaSourceSpecV10 } | default = {},
  hierarchy | Array HierarchyNodeV10 | default = [],
  tools | { _ : ToolRequirementV10 } | default = {},
  runtime | MediaRuntimeStorageV10 | default = {},
  auth | AuthConfigV10 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v10 = MediaPmDocumentV10 in
let _config_version_spec_v10 = ConfigVersionSpecV10 in
let _version_spec_v10 = VersionSpecV10 in
let _tool_requirement_v10 = ToolRequirementV10 in
let _media_runtime_storage_v10 = MediaRuntimeStorageV10 in
let _hierarchy_node_v10 = HierarchyNodeV10 in
let _media_source_spec_v10 = MediaSourceSpecV10 in
let _media_step_spec_v10 = MediaStepSpecV10 in
let _output_variant_value_v10 = OutputVariantValueV10 in
let _sanitize_names_config_v10 = SanitizeNamesConfigV10 in
let _payload_staging_v10 = PayloadStagingV10 in
let _config_payload_staging_v10 = ConfigPayloadStagingV10 in
let _instance_key_secret_config_v10 = InstanceKeySecretConfigV10 in
let _auth_config_v10 = AuthConfigV10 in

# ||| Removes `name` when it is there.
# |||
# ||| `std.record.remove` fails on an absent field, and every field a hop here
# ||| removes is optional, so the presence guard is the rule rather than the
# ||| exception.
let drop_field_v10 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| Migrates one v9 identifier field to a v10 intent.
let migrate_identifier_field_v9_to_v10 = fun mode explicit_present old_value default_intent =>
  if explicit_present then
    old_value
  else if mode == "none" then
    "none"
  else if mode == "explicit" then
    "infer"
  else
    # acoustid (default): keep the default intent unless an explicit value was present.
    default_intent
in

# ||| Migrates one v9 media source to v10.
let migrate_media_source_v9_to_v10 = fun source =>
  let mode =
    if std.record.has_field "musicbrainz_identity" source then
      source.musicbrainz_identity
    else
      "acoustid"
  in
  let old_identifiers =
    if std.record.has_field "identifiers" source then source.identifiers else {}
  in
  let has = fun name => std.record.has_field name old_identifiers in
  let get = fun name => std.record.get name old_identifiers in
  let old_release =
    if has "musicbrainz_release_id" then get "musicbrainz_release_id" else "auto"
  in
  let release_value =
    if old_release == "auto" then
      migrate_identifier_field_v9_to_v10 mode false "infer" "infer"
    else
      old_release
  in
  let migrated_identifiers = {
    musicbrainz_recording_id =
      migrate_identifier_field_v9_to_v10
        mode
        (has "musicbrainz_recording_id")
        (if has "musicbrainz_recording_id" then get "musicbrainz_recording_id" else "required")
        (if mode == "acoustid" then "required" else "infer"),
    musicbrainz_release_id = release_value,
    musicbrainz_release_group_id =
      migrate_identifier_field_v9_to_v10
        mode
        (has "musicbrainz_release_group_id")
        (if has "musicbrainz_release_group_id" then get "musicbrainz_release_group_id" else "infer")
        "infer",
    musicbrainz_track_id =
      migrate_identifier_field_v9_to_v10
        mode
        (has "musicbrainz_track_id")
        (if has "musicbrainz_track_id" then get "musicbrainz_track_id" else "infer")
        "infer",
    isrc =
      migrate_identifier_field_v9_to_v10
        mode
        (has "isrc")
        (if has "isrc" then get "isrc" else "infer")
        "infer",
    discid =
      migrate_identifier_field_v9_to_v10
        mode
        (has "discid")
        (if has "discid" then get "discid" else "infer")
        "infer",
    iswc =
      migrate_identifier_field_v9_to_v10
        mode
        (has "iswc")
        (if has "iswc" then get "iswc" else "infer")
        "infer",
  }
  in
  let without_mode = drop_field_v10 "musicbrainz_identity" source in
  let without_identifiers = drop_field_v10 "identifiers" without_mode in
  without_identifiers & { identifiers = migrated_identifiers }
in

# ||| Migration edge INTO V10 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V10 replaces `musicbrainz_identity` with per-identifier intents and maps
# ||| `musicbrainz_release_id = "auto"` to `"infer"`.
let migrate_v9_to_v10_fn = fun data =>
  let without_version = drop_field_v10 "version" data in
  let with_media =
    if std.record.has_field "media" without_version then
      let media = without_version.media in
      let rebuilt =
        std.array.fold_left
          (fun acc key =>
            let value = std.record.get key media in
            acc & { "%{key}" = migrate_media_source_v9_to_v10 value }
          )
          {}
          (std.record.fields media)
      in
      (drop_field_v10 "media" without_version) & { media = rebuilt }
    else
      without_version
  in
  with_media & { version = 10 }
in

# ||| Migration edge DOWN FROM V11 (the v11 file owns the edge up; the reverse
# ||| hop lives here, beside the contract that must reject a field it does not
# ||| declare).
# |||
# ||| V10 has no step-output policy, so the hop drops the group rather than
# ||| leaving a field the v10 contract would reject.
let migrate_v11_to_v10_fn = fun data =>
  let strip_step_output = fun runtime => drop_field_v10 "step_output" runtime in
  let base =
    if std.record.has_field "runtime" data then
      # ||| `&` merges recursively, which would carry the stripped field back in
      # ||| from `data`; removing the runtime first keeps the drop.
      (std.record.remove "runtime" data) & { runtime = strip_step_output data.runtime }
    else
      data
  in
  (drop_field_v10 "version" base) & { version = 10 }
in

{
  # ||| Validates one V10 mediapm document, filling in defaults.
  validate_document_v10 = fun document => document | _media_pm_document_v10,
  # ||| The V10 document envelope contract (unwrapped).
  envelope_contract_v10 = _media_pm_document_v10,
  # ||| Migrates one V9 document to V10.
  migrate_v9_to_v10 = migrate_v9_to_v10_fn,
  # ||| Migrates one V11 document down to V10.
  migrate_v11_to_v10 = migrate_v11_to_v10_fn,
  MbidV10 = MbidV10,
  IsrcV10 = IsrcV10,
  DiscIdV10 = DiscIdV10,
  IswcV10 = IswcV10,
  MbidIntentV10 = MbidIntentV10,
  IsrcIntentV10 = IsrcIntentV10,
  DiscIdIntentV10 = DiscIdIntentV10,
  IswcIntentV10 = IswcIntentV10,
  MediaIdentifiersV10 = MediaIdentifiersV10,
  PayloadStagingV10 = _payload_staging_v10,
  ConfigPayloadStagingV10 = _config_payload_staging_v10,
  InstanceKeySecretConfigV10 = _instance_key_secret_config_v10,
  AuthConfigV10 = _auth_config_v10,
  MediaPmDocumentV10 = _media_pm_document_v10,
  ConfigVersionSpecV10 = _config_version_spec_v10,
  VersionSpecV10 = _version_spec_v10,
  ToolRequirementV10 = _tool_requirement_v10,
  MediaRuntimeStorageV10 = _media_runtime_storage_v10,
  HierarchyNodeV10 = _hierarchy_node_v10,
  MediaSourceSpecV10 = _media_source_spec_v10,
  MediaStepSpecV10 = _media_step_spec_v10,
  OutputVariantValueV10 = _output_variant_value_v10,
  SanitizeNamesConfigV10 = _sanitize_names_config_v10,
}

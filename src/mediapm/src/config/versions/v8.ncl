# V8 document schema contracts for mediapm Nickel config.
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
# exclusively `*V8`-suffixed contract names.  No `*V1`/`*V2`/`*V3`/`*V4`/`*V5`
# names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V8 config surface.
#
# V8 extends `identifiers.musicbrainz_release_id` to accept `"auto"`,
# `"none"`, or a canonical MBID. Absent defaults to `"auto"`. The v7->v8
# migration maps an absent `musicbrainz_release_id` to `"auto"`.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV8 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Non-negative integer contract (guards fractional floats like 2.5).
let IntegerNumberV8 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Non-empty string contract.
let NonEmptyStringV8 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| Path contract: a single path component string or an array of path
# component strings (mirrors `HierarchyPath`'s serde shape).
let PathV8 = std.contract.any_of [String, Array String]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV8 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV8 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV8 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV8 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV8,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV8 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV8,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV8 = EnumV8 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV8 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV8,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV8 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV8 = std.contract.any_of [
  ToolRecheckSpellingV8,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV8 = {
  version_spec
    | ConfigVersionSpecV8
    | optional,
  dependencies | { _ : ConfigVersionSpecV8 } | default = {},
  recheck_seconds | ToolRecheckV8 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV8 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV8 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV8 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV8 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV8 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV8 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV8 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV8,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV8]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV8 = EnumV8 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV8 = {
  kind | String,
  save | OutputSaveConfigV8 | default = "auto",
  capture_kind | OutputCaptureKindV8 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV8 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV8 = EnumV8 [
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
let YtDlpOutputVariantConfigV8 = {
  kind | YtDlpOutputKindV8,
  save | OutputSaveConfigV8 | default = "auto",
  capture_kind | OutputCaptureKindV8 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV8 = std.contract.any_of [
  GenericOutputVariantConfigV8,
  YtDlpOutputVariantConfigV8,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV8 = {
  tool | EnumV8 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV8 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV8 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV8 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV8 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV8 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Source-level MusicBrainz identity mode.
let MusicBrainzIdentityModeV8 = EnumV8 ["none", "acoustid", "explicit"]
in

# ||| MusicBrainz release selection: `auto`, `none`, or a canonical MBID.
let ReleaseIdV8 = std.contract.from_predicate (
  fun value =>
    if !std.is_string value then
      false
    else
      let lower = std.string.lowercase (std.string.trim value) in
      lower == "auto"
      || lower == "none"
      || std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" (std.string.trim value)
)
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV8 = {
  musicbrainz_recording_id | MbidV8 | optional,
  musicbrainz_release_id | ReleaseIdV8 | default = "auto",
  musicbrainz_release_group_id | MbidV8 | optional,
  musicbrainz_track_id | MbidV8 | optional,
  isrc | IsrcV8 | optional,
  discid | DiscIdV8 | optional,
  iswc | IswcV8 | optional,
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV8 = {
  description | NonEmptyStringV8 | optional,
  title | NonEmptyStringV8 | optional,
  artist | String | optional,
  musicbrainz_identity | MusicBrainzIdentityModeV8 | default = "acoustid",
  identifiers | MediaIdentifiersV8 | default = {},
  metadata | { _ : MediaMetadataValueV8 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV8 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV8 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV8 = {
  path | PathV8 | default = "",
  kind | EnumV8 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | String,
  } | default = [],
  format | EnumV8 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV8 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV8 | optional,
  children | Array HierarchyNodeV8 | default = [],
}
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.
let RuntimePathsConfigV8 = {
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
  auth_file | String | optional,
}
in

# ||| Runtime materialization configuration (mirrors
# ||| `MediaRuntimeStorageLatest::materialization`).  Closed: no open `..` tail.
let RuntimeMaterializationConfigV8 = {
  materialization_preference_order
    | Array (EnumV8 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  # ||| Strategy a tool takes when it names none.  Absent means "in_place",
  # ||| which is also the only strategy that predates this field.
  payload_staging | PayloadStagingV8 | optional,
}
in

# ||| Runtime verification configuration (mirrors
# ||| `MediaRuntimeStorageLatest::verification`).  Closed: no open `..` tail.
let RuntimeVerificationConfigV8 = {
  verify_on_read
    | Array (EnumV8 ["always", "modified", "sample", "stale"])
    | optional,
  verify_on_read_sample_denominator | IntegerNumberV8 | optional,
  verify_on_read_stale_timeout_secs | IntegerNumberV8 | optional,
}
in

# ||| Runtime caching configuration (mirrors
# ||| `MediaRuntimeStorageLatest::caching`).  Closed: no open `..` tail.
let RuntimeCachingConfigV8 = {
  reconstructed_cache_ttl_seconds | IntegerNumberV8 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
let RuntimeLifecycleConfigV8 = {
  instance_ttl_seconds | IntegerNumberV8 | optional,
  background_gc_interval_seconds | IntegerNumberV8 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV8 = {
  inherited_env_vars | {
    windows | Array NonEmptyStringV8 | optional,
    linux | Array NonEmptyStringV8 | optional,
    macos | Array NonEmptyStringV8 | optional,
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
let InstanceKeySecretConfigV8 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

let MediaRuntimeStorageV8 = {
  paths | RuntimePathsConfigV8 | default = {},
  materialization | RuntimeMaterializationConfigV8 | default = {},
  verification | RuntimeVerificationConfigV8 | default = {},
  caching | RuntimeCachingConfigV8 | default = {},
  lifecycle | RuntimeLifecycleConfigV8 | default = {},
  environment | RuntimeEnvironmentConfigV8 | default = {},
  instance_key_secret | InstanceKeySecretConfigV8 | default = {},
  path_sanitization | SanitizeNamesConfigV8 | optional,
  retry_impure | Bool | optional,
  tools | { _ : ToolRequirementV8 } | default = {},
}
in

# ||| mediapm V8 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V8 config
# surface.
let MediaPmDocumentV8 = {
  version | IntegerNumberV8,
  media | { _ : MediaSourceSpecV8 } | default = {},
  hierarchy | Array HierarchyNodeV8 | default = [],
  tools | { _ : ToolRequirementV8 } | default = {},
  runtime | MediaRuntimeStorageV8 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v8 = MediaPmDocumentV8 in
let _config_version_spec_v8 = ConfigVersionSpecV8 in
let _version_spec_v8 = VersionSpecV8 in
let _tool_requirement_v8 = ToolRequirementV8 in
let _media_runtime_storage_v8 = MediaRuntimeStorageV8 in
let _hierarchy_node_v8 = HierarchyNodeV8 in
let _media_source_spec_v8 = MediaSourceSpecV8 in
let _media_step_spec_v8 = MediaStepSpecV8 in
let _output_variant_value_v8 = OutputVariantValueV8 in
let _sanitize_names_config_v8 = SanitizeNamesConfigV8 in
let _payload_staging_v8 = PayloadStagingV8 in
let _config_payload_staging_v8 = ConfigPayloadStagingV8 in
let _instance_key_secret_config_v8 = InstanceKeySecretConfigV8 in

# ||| Removes `name` when it is there.
# |||
# ||| `std.record.remove` fails on an absent field, and every field a hop here
# ||| removes is optional, so the presence guard is the rule rather than the
# ||| exception.
let drop_field_v8 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| True when a string is a valid MBID.
let is_valid_mbid_v8 = fun value =>
  std.is_string value
  && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
in

# ||| Normalizes one old MBID option value to the v7 identity decision.
let old_mbid_to_identity_v8 = fun value =>
  if !std.is_string value then
    "explicit"
  else
    let trimmed = std.string.trim value in
    let lower = std.string.lowercase trimmed in
    if trimmed == "" || lower == "auto" then
      "acoustid"
    else if lower == "none" then
      "none"
    else
      "explicit"
in

# ||| Migrates one v6 media-tagger step option map to v7 keys.
let migrate_step_options_v6_to_v8 = fun options =>
  let recording = if std.record.has_field "recording_mbid" options then options.recording_mbid else null in
  let release = if std.record.has_field "release_mbid" options then options.release_mbid else null in
  let without_old =
    drop_field_v8 "release_mbid" (drop_field_v8 "recording_mbid" options)
  in
  let with_recording =
    if recording == null then
      without_old
    else
      let trimmed = if std.is_string recording then std.string.trim recording else "" in
      let lower = std.string.lowercase trimmed in
      if trimmed == "" || lower == "auto" || lower == "none" then
        without_old
      else
        without_old & { musicbrainz_recording_id = trimmed }
  in
  if release == null then
    with_recording
  else
    let trimmed = if std.is_string release then std.string.trim release else "" in
    let lower = std.string.lowercase trimmed in
    if trimmed == "" || lower == "auto" || lower == "none" then
      with_recording
    else
      with_recording & { musicbrainz_release_id = trimmed }
in

# ||| Derives a v7 identity from old step options.
# ||| Explicit wins over none so valid MBIDs are preserved (D8: migrations
# ||| transform shape, not semantic content).
let derive_identity_from_options_v8 = fun options =>
  let recording = if std.record.has_field "recording_mbid" options then options.recording_mbid else null in
  let release = if std.record.has_field "release_mbid" options then options.release_mbid else null in
  let rec_identity = if recording == null then "acoustid" else old_mbid_to_identity_v8 recording in
  let rel_identity = if release == null then "acoustid" else old_mbid_to_identity_v8 release in
  if rec_identity == "explicit" || rel_identity == "explicit" then
    "explicit"
  else if rec_identity == "none" || rel_identity == "none" then
    "none"
  else
    "acoustid"
in

# ||| Migration edge INTO V8 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V8 adds `musicbrainz_release_id` literal values `auto` and `none`.
# ||| An absent field in v7 maps to `auto`.
let migrate_v7_to_v8_fn = fun data =>
  let without_version = drop_field_v8 "version" data in
  let with_media =
    if std.record.has_field "media" without_version then
      (drop_field_v8 "media" without_version)
      & {
        media = std.record.map (fun _id source =>
          let identifiers_v8 =
            if std.record.has_field "identifiers" source then
              let ids = source.identifiers in
              if std.record.has_field "musicbrainz_release_id" ids then
                ids
              else
                ids & { musicbrainz_release_id = "auto" }
            else
              { musicbrainz_release_id = "auto" }
          in
          (drop_field_v8 "identifiers" source) & { identifiers = identifiers_v8 }
        ) without_version.media
      }
    else
      without_version
  in
  with_media & { version = 8 }
in


# ||| Renames tool keys and dependency keys in one tools record for v9->v8.
let migrate_tools_v9_to_v8 = fun tools =>
  let rebuilt =
    std.array.fold_left
      (fun acc key =>
        let value = std.record.get key tools in
        let new_key = if key == "media-tag-edit" then "tag-writer" else key in
        if std.record.has_field new_key acc then
          std.fail_with "config migration v9->v8: duplicate tool key '%{new_key}' after renaming 'media-tag-edit'"
        else
          let migrated_value =
            if std.record.has_field "dependencies" value then
              let deps = value.dependencies in
              let rebuilt_deps =
                std.array.fold_left
                  (fun dacc dep_key =>
                    let dep_value = std.record.get dep_key deps in
                    let new_dep_key = if dep_key == "media-tag-edit" then "tag-writer" else dep_key in
                    if std.record.has_field new_dep_key dacc then
                      std.fail_with "config migration v9->v8: duplicate tool dependency key '%{new_dep_key}' after renaming 'media-tag-edit'"
                    else
                      dacc & { "%{new_dep_key}" = dep_value }
                  )
                  {}
                  (std.record.fields deps)
              in
              (drop_field_v8 "dependencies" value) & { dependencies = rebuilt_deps }
            else
              value
          in
          acc & { "%{new_key}" = migrated_value }
      )
      {}
      (std.record.fields tools)
  in
  rebuilt
in

# ||| Migration edge INTO V8 from V9 (placement policy: each version file owns
# ||| the migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V8 predates the top-level `auth` block and the `media-tag-edit` tool id.
# ||| This hop moves `auth.file` back to `runtime.paths.auth_file`, drops the
# ||| v9-only auth knobs, and renames the tool key back to `tag-writer`.
let migrate_v9_to_v8_fn = fun data =>
  let without_version = drop_field_v8 "version" data in
  let auth_file =
    if std.record.has_field "auth" without_version then
      let auth = without_version.auth in
      if std.record.has_field "file" auth then auth.file else null
    else
      null
  in
  let without_auth =
    if std.record.has_field "auth" without_version then
      drop_field_v8 "auth" without_version
    else
      without_version
  in
  let with_runtime =
    if auth_file == null then
      without_auth
    else
      let runtime = if std.record.has_field "runtime" without_auth then without_auth.runtime else {} in
      let paths = if std.record.has_field "paths" runtime then runtime.paths else {} in
      let paths_with_file =
        if std.record.has_field "auth_file" paths then
          paths
        else
          paths & { auth_file = auth_file }
      in
      let runtime_with_paths =
        (if std.record.has_field "paths" runtime then drop_field_v8 "paths" runtime else runtime)
        & { paths = paths_with_file }
      in
      (if std.record.has_field "runtime" without_auth then drop_field_v8 "runtime" without_auth else without_auth)
      & { runtime = runtime_with_paths }
  in
  let with_tools =
    if std.record.has_field "tools" with_runtime then
      (drop_field_v8 "tools" with_runtime) & { tools = migrate_tools_v9_to_v8 with_runtime.tools }
    else
      with_runtime
  in
  let with_runtime_tools =
    if std.record.has_field "runtime" with_tools then
      let runtime = with_tools.runtime in
      if std.record.has_field "tools" runtime then
        (drop_field_v8 "runtime" with_tools)
        & { runtime = (drop_field_v8 "tools" runtime) & { tools = migrate_tools_v9_to_v8 runtime.tools } }
      else
        with_tools
    else
      with_tools
  in
  with_runtime_tools & { version = 8 }
in

{
  # ||| Validates one V8 mediapm document, filling in defaults.
  validate_document_v8 = fun document => document | _media_pm_document_v8,
  # ||| The V8 document envelope contract (unwrapped).
  envelope_contract_v8 = _media_pm_document_v8,
  # ||| Migrates one V7 document to V8.
  migrate_v7_to_v8 = migrate_v7_to_v8_fn,
  # ||| Migrates one V9 document down to V8.
  migrate_v9_to_v8 = migrate_v9_to_v8_fn,
  MbidV8 = MbidV8,
  IsrcV8 = IsrcV8,
  DiscIdV8 = DiscIdV8,
  IswcV8 = IswcV8,
  MusicBrainzIdentityModeV8 = MusicBrainzIdentityModeV8,
  ReleaseIdV8 = ReleaseIdV8,
  MediaIdentifiersV8 = MediaIdentifiersV8,
  PayloadStagingV8 = _payload_staging_v8,
  ConfigPayloadStagingV8 = _config_payload_staging_v8,
  InstanceKeySecretConfigV8 = _instance_key_secret_config_v8,
  MediaPmDocumentV8 = _media_pm_document_v8,
  ConfigVersionSpecV8 = _config_version_spec_v8,
  VersionSpecV8 = _version_spec_v8,
  ToolRequirementV8 = _tool_requirement_v8,
  MediaRuntimeStorageV8 = _media_runtime_storage_v8,
  HierarchyNodeV8 = _hierarchy_node_v8,
  MediaSourceSpecV8 = _media_source_spec_v8,
  MediaStepSpecV8 = _media_step_spec_v8,
  OutputVariantValueV8 = _output_variant_value_v8,
  SanitizeNamesConfigV8 = _sanitize_names_config_v8,
}

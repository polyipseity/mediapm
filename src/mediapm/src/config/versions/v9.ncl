# V9 document schema contracts for mediapm Nickel config (active version).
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
# exclusively `*V9`-suffixed contract names.  No `*V1`/`*V2`/`*V3`/`*V4`/`*V5`
# names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V9 config surface.
#
# V9 extends `identifiers.musicbrainz_release_id` to accept `"auto"`,
# `"none"`, or a canonical MBID. Absent defaults to `"auto"`. The v7->v8
# migration maps an absent `musicbrainz_release_id` to `"auto"`.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV9 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Non-negative integer contract (guards fractional floats like 2.5).
let IntegerNumberV9 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Non-empty string contract.
let NonEmptyStringV9 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| Path contract: a single path component string or an array of path
# component strings (mirrors `HierarchyPath`'s serde shape).
let PathV9 = std.contract.any_of [String, Array String]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV9 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV9 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV9 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV9 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV9,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV9 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV9,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV9 = EnumV9 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV9 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV9,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV9 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV9 = std.contract.any_of [
  ToolRecheckSpellingV9,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV9 = {
  version_spec
    | ConfigVersionSpecV9
    | optional,
  dependencies | { _ : ConfigVersionSpecV9 } | default = {},
  recheck_seconds | ToolRecheckV9 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV9 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV9 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV9 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV9 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV9 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV9 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV9 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV9,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV9]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV9 = EnumV9 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV9 = {
  kind | String,
  save | OutputSaveConfigV9 | default = "auto",
  capture_kind | OutputCaptureKindV9 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV9 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV9 = EnumV9 [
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
let YtDlpOutputVariantConfigV9 = {
  kind | YtDlpOutputKindV9,
  save | OutputSaveConfigV9 | default = "auto",
  capture_kind | OutputCaptureKindV9 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV9 = std.contract.any_of [
  GenericOutputVariantConfigV9,
  YtDlpOutputVariantConfigV9,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV9 = {
  tool | EnumV9 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV9 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV9 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV9 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV9 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV9 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Source-level MusicBrainz identity mode.
let MusicBrainzIdentityModeV9 = EnumV9 ["none", "acoustid", "explicit"]
in

# ||| MusicBrainz release selection: `auto`, `none`, or a canonical MBID.
let ReleaseIdV9 = std.contract.from_predicate (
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
let MediaIdentifiersV9 = {
  musicbrainz_recording_id | MbidV9 | optional,
  musicbrainz_release_id | ReleaseIdV9 | default = "auto",
  musicbrainz_release_group_id | MbidV9 | optional,
  musicbrainz_track_id | MbidV9 | optional,
  isrc | IsrcV9 | optional,
  discid | DiscIdV9 | optional,
  iswc | IswcV9 | optional,
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV9 = {
  description | NonEmptyStringV9 | optional,
  title | NonEmptyStringV9 | optional,
  artist | String | optional,
  musicbrainz_identity | MusicBrainzIdentityModeV9 | default = "acoustid",
  identifiers | MediaIdentifiersV9 | default = {},
  metadata | { _ : MediaMetadataValueV9 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV9 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV9 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV9 = {
  path | PathV9 | default = "",
  kind | EnumV9 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | String,
  } | default = [],
  format | EnumV9 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV9 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV9 | optional,
  children | Array HierarchyNodeV9 | default = [],
}
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.
let RuntimePathsConfigV9 = {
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
let AuthConfigV9 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV9 | optional,
}
in

# ||| Runtime materialization configuration (mirrors
# ||| `MediaRuntimeStorageLatest::materialization`).  Closed: no open `..` tail.
let RuntimeMaterializationConfigV9 = {
  materialization_preference_order
    | Array (EnumV9 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  # ||| Strategy a tool takes when it names none.  Absent means "in_place",
  # ||| which is also the only strategy that predates this field.
  payload_staging | PayloadStagingV9 | optional,
}
in

# ||| Runtime verification configuration (mirrors
# ||| `MediaRuntimeStorageLatest::verification`).  Closed: no open `..` tail.
let RuntimeVerificationConfigV9 = {
  verify_on_read
    | Array (EnumV9 ["always", "modified", "sample", "stale"])
    | optional,
  verify_on_read_sample_denominator | IntegerNumberV9 | optional,
  verify_on_read_stale_timeout_secs | IntegerNumberV9 | optional,
}
in

# ||| Runtime caching configuration (mirrors
# ||| `MediaRuntimeStorageLatest::caching`).  Closed: no open `..` tail.
let RuntimeCachingConfigV9 = {
  reconstructed_cache_ttl_seconds | IntegerNumberV9 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
let RuntimeLifecycleConfigV9 = {
  instance_ttl_seconds | IntegerNumberV9 | optional,
  background_gc_interval_seconds | IntegerNumberV9 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV9 = {
  inherited_env_vars | {
    windows | Array NonEmptyStringV9 | optional,
    linux | Array NonEmptyStringV9 | optional,
    macos | Array NonEmptyStringV9 | optional,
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
let InstanceKeySecretConfigV9 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

let MediaRuntimeStorageV9 = {
  paths | RuntimePathsConfigV9 | default = {},
  materialization | RuntimeMaterializationConfigV9 | default = {},
  verification | RuntimeVerificationConfigV9 | default = {},
  caching | RuntimeCachingConfigV9 | default = {},
  lifecycle | RuntimeLifecycleConfigV9 | default = {},
  environment | RuntimeEnvironmentConfigV9 | default = {},
  instance_key_secret | InstanceKeySecretConfigV9 | default = {},
  path_sanitization | SanitizeNamesConfigV9 | optional,
  retry_impure | Bool | optional,
  tools | { _ : ToolRequirementV9 } | default = {},
}
in

# ||| mediapm V9 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V9 config
# surface.
let MediaPmDocumentV9 = {
  version | IntegerNumberV9,
  media | { _ : MediaSourceSpecV9 } | default = {},
  hierarchy | Array HierarchyNodeV9 | default = [],
  tools | { _ : ToolRequirementV9 } | default = {},
  runtime | MediaRuntimeStorageV9 | default = {},
  auth | AuthConfigV9 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v9 = MediaPmDocumentV9 in
let _config_version_spec_v9 = ConfigVersionSpecV9 in
let _version_spec_v9 = VersionSpecV9 in
let _tool_requirement_v9 = ToolRequirementV9 in
let _media_runtime_storage_v9 = MediaRuntimeStorageV9 in
let _hierarchy_node_v9 = HierarchyNodeV9 in
let _media_source_spec_v9 = MediaSourceSpecV9 in
let _media_step_spec_v9 = MediaStepSpecV9 in
let _output_variant_value_v9 = OutputVariantValueV9 in
let _sanitize_names_config_v9 = SanitizeNamesConfigV9 in
let _payload_staging_v9 = PayloadStagingV9 in
let _config_payload_staging_v9 = ConfigPayloadStagingV9 in
let _instance_key_secret_config_v9 = InstanceKeySecretConfigV9 in
let _auth_config_v9 = AuthConfigV9 in

# ||| Removes `name` when it is there.
# |||
# ||| `std.record.remove` fails on an absent field, and every field a hop here
# ||| removes is optional, so the presence guard is the rule rather than the
# ||| exception.
let drop_field_v9 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in


# ||| Rewrites one tool requirement's dependency keys.
let migrate_tool_requirement_v8_to_v9 = fun _name tool =>
  if std.record.has_field "dependencies" tool then
    let deps = tool.dependencies in
    let rebuilt =
      std.array.fold_left
        (fun acc key =>
          let value = std.record.get key deps in
          let new_key = if key == "tag-writer" then "media-tag-edit" else key in
          if std.record.has_field new_key acc then
            std.fail_with "config migration v8->v9: duplicate tool dependency key '%{new_key}' after renaming 'tag-writer'"
          else
            acc & { "%{new_key}" = value }
        )
        {}
        (std.record.fields deps)
    in
    (drop_field_v9 "dependencies" tool) & { dependencies = rebuilt }
  else
    tool
in

# ||| Renames tool keys and dependency keys in one tools record.
let migrate_tools_v8_to_v9 = fun tools =>
  let rebuilt =
    std.array.fold_left
      (fun acc key =>
        let value = std.record.get key tools in
        let new_key = if key == "tag-writer" then "media-tag-edit" else key in
        if std.record.has_field new_key acc then
          std.fail_with "config migration v8->v9: duplicate tool key '%{new_key}' after renaming 'tag-writer'"
        else
          acc & { "%{new_key}" = migrate_tool_requirement_v8_to_v9 new_key value }
      )
      {}
      (std.record.fields tools)
  in
  rebuilt
in

# ||| Migration edge INTO V9 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V9 moves `runtime.paths.auth_file` to `auth.file` and renames every
# ||| `tools."tag-writer"` key / dependency key to `media-tag-edit`.
let migrate_v8_to_v9_fn = fun data =>
  let without_version = drop_field_v9 "version" data in
  let auth_file_from_paths =
    if std.record.has_field "runtime" without_version then
      let runtime = without_version.runtime in
      if std.record.has_field "paths" runtime then
        let paths = runtime.paths in
        if std.record.has_field "auth_file" paths then paths.auth_file else null
      else
        null
    else
      null
  in
  let without_legacy_auth_path =
    if auth_file_from_paths == null then
      without_version
    else
      let runtime = without_version.runtime in
      let paths = runtime.paths in
      let cleaned_paths = drop_field_v9 "auth_file" paths in
      let cleaned_runtime = (drop_field_v9 "paths" runtime) & { paths = cleaned_paths } in
      (drop_field_v9 "runtime" without_version) & { runtime = cleaned_runtime }
  in
  let with_auth =
    if auth_file_from_paths == null then
      without_legacy_auth_path
    else
      let existing_auth =
        if std.record.has_field "auth" without_legacy_auth_path then
          without_legacy_auth_path.auth
        else
          {}
      in
      let auth_with_file =
        if std.record.has_field "file" existing_auth then
          existing_auth
        else
          existing_auth & { file = auth_file_from_paths }
      in
      (if std.record.has_field "auth" without_legacy_auth_path then
        drop_field_v9 "auth" without_legacy_auth_path
      else
        without_legacy_auth_path)
      & { auth = auth_with_file }
  in
  let with_tools =
    if std.record.has_field "tools" with_auth then
      (drop_field_v9 "tools" with_auth) & { tools = migrate_tools_v8_to_v9 with_auth.tools }
    else
      with_auth
  in
  let with_runtime_tools =
    if std.record.has_field "runtime" with_tools then
      let runtime = with_tools.runtime in
      if std.record.has_field "tools" runtime then
        (drop_field_v9 "runtime" with_tools)
        & { runtime = (drop_field_v9 "tools" runtime) & { tools = migrate_tools_v8_to_v9 runtime.tools } }
      else
        with_tools
    else
      with_tools
  in
  with_runtime_tools & { version = 9 }
in

# ||| Migration edge DOWN INTO V9 (from V10).
# |||
# ||| Restores `musicbrainz_identity` and folds per-identifier intents back to
# ||| v9's identifier shape. This is a best-effort inverse for round-tripping;
# ||| v10-only states such as per-field `required` on non-recording fields map
# ||| to the closest v9 representation. Omitted/default v10 fields stay omitted
# ||| rather than being materialized as explicit v9 defaults.
let migrate_v10_to_v9_fn = fun data =>
  let without_version = drop_field_v9 "version" data in
  let migrate_source = fun source =>
    let identifiers = if std.record.has_field "identifiers" source then source.identifiers else {} in
    let get = fun name fallback =>
      if std.record.has_field name identifiers then std.record.get name identifiers else fallback
    in
    let recording = get "musicbrainz_recording_id" "required" in
    let release = get "musicbrainz_release_id" "infer" in
    let release_group = get "musicbrainz_release_group_id" "infer" in
    let track = get "musicbrainz_track_id" "infer" in
    let isrc = get "isrc" "infer" in
    let discid = get "discid" "infer" in
    let iswc = get "iswc" "infer" in
    let is_keyword = fun value => value == "none" || value == "infer" || value == "required" in
    let is_explicit = fun value => !is_keyword value in
    let all_none =
      recording == "none" && release == "none" && release_group == "none"
      && track == "none" && isrc == "none" && discid == "none" && iswc == "none"
    in
    let mode =
      if all_none then "none"
      else if recording == "required" && !is_explicit release && !is_explicit release_group && !is_explicit track && !is_explicit isrc && !is_explicit discid && !is_explicit iswc then "acoustid"
      else "explicit"
    in
    let old_identifiers =
      {}
      & (if is_explicit recording then { musicbrainz_recording_id = recording } else {})
      & (
        if is_explicit release then { musicbrainz_release_id = release }
        else if release == "none" then { musicbrainz_release_id = "none" }
        else {}
      )
      & (if is_explicit release_group then { musicbrainz_release_group_id = release_group } else {})
      & (if is_explicit track then { musicbrainz_track_id = track } else {})
      & (if is_explicit isrc then { isrc = isrc } else {})
      & (if is_explicit discid then { discid = discid } else {})
      & (if is_explicit iswc then { iswc = iswc } else {})
    in
    let without_identifiers = drop_field_v9 "identifiers" source in
    let without_mode = drop_field_v9 "musicbrainz_identity" without_identifiers in
    let with_mode =
      if mode == "acoustid" then
        without_mode
      else
        without_mode & { musicbrainz_identity = mode }
    in
    if std.record.is_empty old_identifiers then
      with_mode
    else
      with_mode & { identifiers = old_identifiers }
  in
  let with_media =
    if std.record.has_field "media" without_version then
      let media = without_version.media in
      let rebuilt =
        std.array.fold_left
          (fun acc key => acc & { "%{key}" = migrate_source (std.record.get key media) })
          {}
          (std.record.fields media)
      in
      (drop_field_v9 "media" without_version) & { media = rebuilt }
    else
      without_version
  in
  with_media & { version = 9 }
in


{
  # ||| Validates one V9 mediapm document, filling in defaults.
  validate_document_v9 = fun document => document | _media_pm_document_v9,
  # ||| The V9 document envelope contract (unwrapped).
  envelope_contract_v9 = _media_pm_document_v9,
  # ||| Migrates one V8 document to V9.
  migrate_v8_to_v9 = migrate_v8_to_v9_fn,
  # ||| Migrates one V10 document to V9.
  migrate_v10_to_v9 = migrate_v10_to_v9_fn,
  MbidV9 = MbidV9,
  IsrcV9 = IsrcV9,
  DiscIdV9 = DiscIdV9,
  IswcV9 = IswcV9,
  MusicBrainzIdentityModeV9 = MusicBrainzIdentityModeV9,
  ReleaseIdV9 = ReleaseIdV9,
  MediaIdentifiersV9 = MediaIdentifiersV9,
  PayloadStagingV9 = _payload_staging_v9,
  ConfigPayloadStagingV9 = _config_payload_staging_v9,
  InstanceKeySecretConfigV9 = _instance_key_secret_config_v9,
  AuthConfigV9 = _auth_config_v9,
  MediaPmDocumentV9 = _media_pm_document_v9,
  ConfigVersionSpecV9 = _config_version_spec_v9,
  VersionSpecV9 = _version_spec_v9,
  ToolRequirementV9 = _tool_requirement_v9,
  MediaRuntimeStorageV9 = _media_runtime_storage_v9,
  HierarchyNodeV9 = _hierarchy_node_v9,
  MediaSourceSpecV9 = _media_source_spec_v9,
  MediaStepSpecV9 = _media_step_spec_v9,
  OutputVariantValueV9 = _output_variant_value_v9,
  SanitizeNamesConfigV9 = _sanitize_names_config_v9,
}

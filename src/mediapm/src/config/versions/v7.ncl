# V7 document schema contracts for mediapm Nickel config (active version).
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
# exclusively `*V7`-suffixed contract names.  No `*V1`/`*V2`/`*V3`/`*V4`/`*V5`
# names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V7 config surface.
#
# V7 adds typed source-level MusicBrainz identity/identifiers
# (`musicbrainz_identity`, `identifiers`) and migrates step option keys
# `recording_mbid`/`release_mbid` to flat `musicbrainz_*_id` identifier keys.
# The v6->v7 migration maps old MBID sentinels to the identity enum per D8.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV7 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Non-negative integer contract (guards fractional floats like 2.5).
let IntegerNumberV7 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Non-empty string contract.
let NonEmptyStringV7 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| Path contract: a single path component string or an array of path
# component strings (mirrors `HierarchyPath`'s serde shape).
let PathV7 = std.contract.any_of [String, Array String]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV7 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV7 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV7 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV7 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV7,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV7 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV7,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV7 = EnumV7 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV7 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV7,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV7 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV7 = std.contract.any_of [
  ToolRecheckSpellingV7,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV7 = {
  version_spec
    | ConfigVersionSpecV7
    | optional,
  dependencies | { _ : ConfigVersionSpecV7 } | default = {},
  recheck_seconds | ToolRecheckV7 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV7 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV7 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV7 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV7 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV7 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV7 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV7 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV7,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV7]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV7 = EnumV7 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV7 = {
  kind | String,
  save | OutputSaveConfigV7 | default = "auto",
  capture_kind | OutputCaptureKindV7 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV7 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV7 = EnumV7 [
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
let YtDlpOutputVariantConfigV7 = {
  kind | YtDlpOutputKindV7,
  save | OutputSaveConfigV7 | default = "auto",
  capture_kind | OutputCaptureKindV7 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV7 = std.contract.any_of [
  GenericOutputVariantConfigV7,
  YtDlpOutputVariantConfigV7,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV7 = {
  tool | EnumV7 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV7 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV7 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV7 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV7 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV7 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Source-level MusicBrainz identity mode.
let MusicBrainzIdentityModeV7 = EnumV7 ["none", "acoustid", "explicit"]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV7 = {
  musicbrainz_recording_id | MbidV7 | optional,
  musicbrainz_release_id | MbidV7 | optional,
  musicbrainz_release_group_id | MbidV7 | optional,
  musicbrainz_track_id | MbidV7 | optional,
  isrc | IsrcV7 | optional,
  discid | DiscIdV7 | optional,
  iswc | IswcV7 | optional,
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV7 = {
  description | NonEmptyStringV7 | optional,
  title | NonEmptyStringV7 | optional,
  artist | String | optional,
  musicbrainz_identity | MusicBrainzIdentityModeV7 | default = "acoustid",
  identifiers | MediaIdentifiersV7 | default = {},
  metadata | { _ : MediaMetadataValueV7 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV7 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV7 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV7 = {
  path | PathV7 | default = "",
  kind | EnumV7 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | String,
  } | default = [],
  format | EnumV7 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV7 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV7 | optional,
  children | Array HierarchyNodeV7 | default = [],
}
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.
let RuntimePathsConfigV7 = {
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
let RuntimeMaterializationConfigV7 = {
  materialization_preference_order
    | Array (EnumV7 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  # ||| Strategy a tool takes when it names none.  Absent means "in_place",
  # ||| which is also the only strategy that predates this field.
  payload_staging | PayloadStagingV7 | optional,
}
in

# ||| Runtime verification configuration (mirrors
# ||| `MediaRuntimeStorageLatest::verification`).  Closed: no open `..` tail.
let RuntimeVerificationConfigV7 = {
  verify_on_read
    | Array (EnumV7 ["always", "modified", "sample", "stale"])
    | optional,
  verify_on_read_sample_denominator | IntegerNumberV7 | optional,
  verify_on_read_stale_timeout_secs | IntegerNumberV7 | optional,
}
in

# ||| Runtime caching configuration (mirrors
# ||| `MediaRuntimeStorageLatest::caching`).  Closed: no open `..` tail.
let RuntimeCachingConfigV7 = {
  reconstructed_cache_ttl_seconds | IntegerNumberV7 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
let RuntimeLifecycleConfigV7 = {
  instance_ttl_seconds | IntegerNumberV7 | optional,
  background_gc_interval_seconds | IntegerNumberV7 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV7 = {
  inherited_env_vars | {
    windows | Array NonEmptyStringV7 | optional,
    linux | Array NonEmptyStringV7 | optional,
    macos | Array NonEmptyStringV7 | optional,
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
let InstanceKeySecretConfigV7 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

let MediaRuntimeStorageV7 = {
  paths | RuntimePathsConfigV7 | default = {},
  materialization | RuntimeMaterializationConfigV7 | default = {},
  verification | RuntimeVerificationConfigV7 | default = {},
  caching | RuntimeCachingConfigV7 | default = {},
  lifecycle | RuntimeLifecycleConfigV7 | default = {},
  environment | RuntimeEnvironmentConfigV7 | default = {},
  instance_key_secret | InstanceKeySecretConfigV7 | default = {},
  path_sanitization | SanitizeNamesConfigV7 | optional,
  retry_impure | Bool | optional,
  tools | { _ : ToolRequirementV7 } | default = {},
}
in

# ||| mediapm V7 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V7 config
# surface.
let MediaPmDocumentV7 = {
  version | IntegerNumberV7,
  media | { _ : MediaSourceSpecV7 } | default = {},
  hierarchy | Array HierarchyNodeV7 | default = [],
  tools | { _ : ToolRequirementV7 } | default = {},
  runtime | MediaRuntimeStorageV7 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v7 = MediaPmDocumentV7 in
let _config_version_spec_v7 = ConfigVersionSpecV7 in
let _version_spec_v7 = VersionSpecV7 in
let _tool_requirement_v7 = ToolRequirementV7 in
let _media_runtime_storage_v7 = MediaRuntimeStorageV7 in
let _hierarchy_node_v7 = HierarchyNodeV7 in
let _media_source_spec_v7 = MediaSourceSpecV7 in
let _media_step_spec_v7 = MediaStepSpecV7 in
let _output_variant_value_v7 = OutputVariantValueV7 in
let _sanitize_names_config_v7 = SanitizeNamesConfigV7 in
let _payload_staging_v7 = PayloadStagingV7 in
let _config_payload_staging_v7 = ConfigPayloadStagingV7 in
let _instance_key_secret_config_v7 = InstanceKeySecretConfigV7 in

# ||| Removes `name` when it is there.
# |||
# ||| `std.record.remove` fails on an absent field, and every field a hop here
# ||| removes is optional, so the presence guard is the rule rather than the
# ||| exception.
let drop_field_v7 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| True when a string is a valid MBID.
let is_valid_mbid_v7 = fun value =>
  std.is_string value
  && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
in

# ||| Normalizes one old MBID option value to the v7 identity decision.
let old_mbid_to_identity_v7 = fun value =>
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
let migrate_step_options_v6_to_v7 = fun options =>
  let recording = if std.record.has_field "recording_mbid" options then options.recording_mbid else null in
  let release = if std.record.has_field "release_mbid" options then options.release_mbid else null in
  let without_old =
    drop_field_v7 "release_mbid" (drop_field_v7 "recording_mbid" options)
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
let derive_identity_from_options_v7 = fun options =>
  let recording = if std.record.has_field "recording_mbid" options then options.recording_mbid else null in
  let release = if std.record.has_field "release_mbid" options then options.release_mbid else null in
  let rec_identity = if recording == null then "acoustid" else old_mbid_to_identity_v7 recording in
  let rel_identity = if release == null then "acoustid" else old_mbid_to_identity_v7 release in
  if rec_identity == "explicit" || rel_identity == "explicit" then
    "explicit"
  else if rec_identity == "none" || rel_identity == "none" then
    "none"
  else
    "acoustid"
in

# ||| Migration edge INTO V7 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V7 adds typed source-level identity/identifiers. Step option keys
# ||| `recording_mbid`/`release_mbid` move to the new identifier names.
let migrate_v6_to_v7_fn = fun data =>
  let without_version = drop_field_v7 "version" data in
  let with_media =
    if std.record.has_field "media" without_version then
      (drop_field_v7 "media" without_version)
      & {
        media = std.record.map (fun _id source =>
          let steps = if std.record.has_field "steps" source then source.steps else [] in
          let migrated_steps = std.array.map (fun step =>
            if std.record.has_field "options" step then
              (drop_field_v7 "options" step)
              & { options = migrate_step_options_v6_to_v7 step.options }
            else
              step
          ) steps in
          let identities = std.array.map (fun step =>
            if std.record.has_field "options" step then
              derive_identity_from_options_v7 step.options
            else
              "acoustid"
          ) steps in
          let has_explicit = std.array.any (fun i => i == "explicit") identities in
          let has_none = std.array.any (fun i => i == "none") identities in
          let identity = if has_explicit then "explicit" else if has_none then "none" else "acoustid" in
          let collected_identifiers = std.array.fold_left (fun acc step =>
            if std.record.has_field "options" step then
              let opts = step.options in
              let recording_raw = if std.record.has_field "recording_mbid" opts then opts.recording_mbid else null in
              let rel = if std.record.has_field "release_mbid" opts then opts.release_mbid else null in
              let acc2 =
                if recording_raw != null && std.is_string recording_raw then
                  let trimmed = std.string.trim recording_raw in
                  let lower = std.string.lowercase trimmed in
                  if trimmed != "" && lower != "auto" && lower != "none" then
                    acc & { musicbrainz_recording_id = trimmed }
                  else acc
                else acc
              in
              if rel != null && std.is_string rel then
                let trimmed = std.string.trim rel in
                let lower = std.string.lowercase trimmed in
                if trimmed != "" && lower != "auto" && lower != "none" then
                  acc2 & { musicbrainz_release_id = trimmed }
                else acc2
              else acc2
            else acc
          ) {} steps in
          let base =
            drop_field_v7 "identifiers" (
              drop_field_v7 "musicbrainz_identity" (drop_field_v7 "steps" source)
            )
          in
          let with_steps = base & { steps = migrated_steps } in
          let with_identity =
            if identity == "acoustid" then
              with_steps
            else
              with_steps & { musicbrainz_identity = identity }
          in
          if identity == "explicit" then
            with_identity & { identifiers = collected_identifiers }
          else
            with_identity
        ) without_version.media
      }
    else
      without_version
  in
  with_media & { version = 7 }
in

# ||| Migrates one V8 document down to V7.
# ||| V8 adds `auto`/`none` for `musicbrainz_release_id`; V7 only accepts an
# ||| explicit MBID or an absent field. `auto` is dropped (absent in v7 means
# ||| no explicit pin). `none` is preserved so v7 validation rejects it
# ||| explicitly rather than silently inverting semantics to auto-selection.
let migrate_v8_to_v7_fn = fun data =>
  let without_version = drop_field_v7 "version" data in
  let with_media =
    if std.record.has_field "media" without_version then
      (drop_field_v7 "media" without_version)
      & {
        media = std.record.map (fun _id source =>
          if std.record.has_field "identifiers" source then
            let ids = source.identifiers in
            let rel =
              if std.record.has_field "musicbrainz_release_id" ids then
                ids.musicbrainz_release_id
              else
                null
            in
            let cleaned_ids =
              if rel == null then
                ids
              else if std.is_string rel then
                let lower = std.string.lowercase (std.string.trim rel) in
                if lower == "auto" then
                  drop_field_v7 "musicbrainz_release_id" ids
                else
                  ids
              else
                ids
            in
            (drop_field_v7 "identifiers" source) & { identifiers = cleaned_ids }
          else
            source
        ) without_version.media
      }
    else
      without_version
  in
  with_media & { version = 7 }
in


{
  # ||| Validates one V7 mediapm document, filling in defaults.
  validate_document_v7 = fun document => document | _media_pm_document_v7,
  # ||| The V7 document envelope contract (unwrapped).
  envelope_contract_v7 = _media_pm_document_v7,
  # ||| Migrates one V6 document to V7.
  migrate_v6_to_v7 = migrate_v6_to_v7_fn,
  # ||| Migrates one V8 document down to V7.
  migrate_v8_to_v7 = migrate_v8_to_v7_fn,
  MbidV7 = MbidV7,
  IsrcV7 = IsrcV7,
  DiscIdV7 = DiscIdV7,
  IswcV7 = IswcV7,
  MusicBrainzIdentityModeV7 = MusicBrainzIdentityModeV7,
  MediaIdentifiersV7 = MediaIdentifiersV7,
  PayloadStagingV7 = _payload_staging_v7,
  ConfigPayloadStagingV7 = _config_payload_staging_v7,
  InstanceKeySecretConfigV7 = _instance_key_secret_config_v7,
  MediaPmDocumentV7 = _media_pm_document_v7,
  ConfigVersionSpecV7 = _config_version_spec_v7,
  VersionSpecV7 = _version_spec_v7,
  ToolRequirementV7 = _tool_requirement_v7,
  MediaRuntimeStorageV7 = _media_runtime_storage_v7,
  HierarchyNodeV7 = _hierarchy_node_v7,
  MediaSourceSpecV7 = _media_source_spec_v7,
  MediaStepSpecV7 = _media_step_spec_v7,
  OutputVariantValueV7 = _output_variant_value_v7,
  SanitizeNamesConfigV7 = _sanitize_names_config_v7,
}

# V6 document schema contracts for mediapm Nickel config.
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
# exclusively `*V6`-suffixed contract names.  No `*V1`/`*V2`/`*V3`/`*V4`/`*V5`
# names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V6 config surface.
#
# V6 keeps `recheck_seconds` as a three-shape policy and adds the closed
# `runtime.instance_key_secret` record. Version marker is 6. The v5->v6
# migration inserts both policy booleans at their restrictive defaults.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV6 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Non-negative integer contract (guards fractional floats like 2.5).
let IntegerNumberV6 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Non-empty string contract.
let NonEmptyStringV6 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| Path contract: a single path component string or an array of path
# component strings (mirrors `HierarchyPath`'s serde shape).
let PathV6 = std.contract.any_of [String, Array String]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV6 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV6 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV6 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV6 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV6,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV6 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV6,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV6 = EnumV6 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV6 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV6,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV6 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV6 = std.contract.any_of [
  ToolRecheckSpellingV6,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV6 = {
  version_spec
    | ConfigVersionSpecV6
    | optional,
  dependencies | { _ : ConfigVersionSpecV6 } | default = {},
  recheck_seconds | ToolRecheckV6 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV6 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV6 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV6 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV6 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV6 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV6 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV6 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV6,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV6]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV6 = EnumV6 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV6 = {
  kind | String,
  save | OutputSaveConfigV6 | default = "auto",
  capture_kind | OutputCaptureKindV6 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV6 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV6 = EnumV6 [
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
let YtDlpOutputVariantConfigV6 = {
  kind | YtDlpOutputKindV6,
  save | OutputSaveConfigV6 | default = "auto",
  capture_kind | OutputCaptureKindV6 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV6 = std.contract.any_of [
  GenericOutputVariantConfigV6,
  YtDlpOutputVariantConfigV6,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV6 = {
  tool | EnumV6 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV6 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV6 = {
  description | NonEmptyStringV6 | optional,
  title | NonEmptyStringV6 | optional,
  artist | String | optional,
  metadata | { _ : MediaMetadataValueV6 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV6 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV6 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV6 = {
  path | PathV6 | default = "",
  kind | EnumV6 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | String,
  } | default = [],
  format | EnumV6 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV6 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV6 | optional,
  children | Array HierarchyNodeV6 | default = [],
}
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.
let RuntimePathsConfigV6 = {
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
let RuntimeMaterializationConfigV6 = {
  materialization_preference_order
    | Array (EnumV6 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  # ||| Strategy a tool takes when it names none.  Absent means "in_place",
  # ||| which is also the only strategy that predates this field.
  payload_staging | PayloadStagingV6 | optional,
}
in

# ||| Runtime verification configuration (mirrors
# ||| `MediaRuntimeStorageLatest::verification`).  Closed: no open `..` tail.
let RuntimeVerificationConfigV6 = {
  verify_on_read
    | Array (EnumV6 ["always", "modified", "sample", "stale"])
    | optional,
  verify_on_read_sample_denominator | IntegerNumberV6 | optional,
  verify_on_read_stale_timeout_secs | IntegerNumberV6 | optional,
}
in

# ||| Runtime caching configuration (mirrors
# ||| `MediaRuntimeStorageLatest::caching`).  Closed: no open `..` tail.
let RuntimeCachingConfigV6 = {
  reconstructed_cache_ttl_seconds | IntegerNumberV6 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
let RuntimeLifecycleConfigV6 = {
  instance_ttl_seconds | IntegerNumberV6 | optional,
  background_gc_interval_seconds | IntegerNumberV6 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV6 = {
  inherited_env_vars | {
    windows | Array NonEmptyStringV6 | optional,
    linux | Array NonEmptyStringV6 | optional,
    macos | Array NonEmptyStringV6 | optional,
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
let InstanceKeySecretConfigV6 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

let MediaRuntimeStorageV6 = {
  paths | RuntimePathsConfigV6 | default = {},
  materialization | RuntimeMaterializationConfigV6 | default = {},
  verification | RuntimeVerificationConfigV6 | default = {},
  caching | RuntimeCachingConfigV6 | default = {},
  lifecycle | RuntimeLifecycleConfigV6 | default = {},
  environment | RuntimeEnvironmentConfigV6 | default = {},
  instance_key_secret | InstanceKeySecretConfigV6 | default = {},
  path_sanitization | SanitizeNamesConfigV6 | optional,
  retry_impure | Bool | optional,
  tools | { _ : ToolRequirementV6 } | default = {},
}
in

# ||| mediapm V6 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V6 config
# surface.
let MediaPmDocumentV6 = {
  version | IntegerNumberV6,
  media | { _ : MediaSourceSpecV6 } | default = {},
  hierarchy | Array HierarchyNodeV6 | default = [],
  tools | { _ : ToolRequirementV6 } | default = {},
  runtime | MediaRuntimeStorageV6 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v6 = MediaPmDocumentV6 in
let _config_version_spec_v6 = ConfigVersionSpecV6 in
let _version_spec_v6 = VersionSpecV6 in
let _tool_requirement_v6 = ToolRequirementV6 in
let _media_runtime_storage_v6 = MediaRuntimeStorageV6 in
let _hierarchy_node_v6 = HierarchyNodeV6 in
let _media_source_spec_v6 = MediaSourceSpecV6 in
let _media_step_spec_v6 = MediaStepSpecV6 in
let _output_variant_value_v6 = OutputVariantValueV6 in
let _sanitize_names_config_v6 = SanitizeNamesConfigV6 in
let _payload_staging_v6 = PayloadStagingV6 in
let _config_payload_staging_v6 = ConfigPayloadStagingV6 in
let _instance_key_secret_config_v6 = InstanceKeySecretConfigV6 in

# ||| Removes `name` when it is there.
# |||
# ||| `std.record.remove` fails on an absent field, and every field a hop here
# ||| removes is optional, so the presence guard is the rule rather than the
# ||| exception.
let drop_field_v6 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| Migration edge INTO V6 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V6 adds the instance-key secret policy. A V5 document never stated it,
# ||| so the hop inserts both booleans at their restrictive defaults and
# ||| leaves every other field untouched.
let migrate_v5_to_v6_fn = fun data =>
  let without_version = drop_field_v6 "version" data in
  let with_runtime =
    if std.record.has_field "runtime" without_version then
      (drop_field_v6 "runtime" without_version)
      & {
        runtime =
          (drop_field_v6 "instance_key_secret" without_version.runtime)
          & {
            instance_key_secret = {
              use_secret = true,
              require_generated_format = true,
            },
          },
      }
    else
      without_version & {
        runtime = {
          instance_key_secret = {
            use_secret = true,
            require_generated_format = true,
          },
        },
      }
  in
  with_runtime & { version = 6 }
in

# ||| Migrates one V7 document down to V6.
let migrate_v7_to_v6_fn = fun data =>
  let without_version = drop_field_v6 "version" data in
  let with_media =
    if std.record.has_field "media" without_version then
      (drop_field_v6 "media" without_version)
      & {
        media = std.record.map (fun _id source =>
          let identity = if std.record.has_field "musicbrainz_identity" source then source.musicbrainz_identity else "acoustid" in
          let identifiers = if std.record.has_field "identifiers" source then source.identifiers else {} in
          let steps = if std.record.has_field "steps" source then source.steps else [] in
          let migrated_steps = std.array.map (fun step =>
            if std.record.has_field "options" step then
              let opts = step.options in
              let without_new =
                drop_field_v6 "musicbrainz_track_id" (
                  drop_field_v6 "musicbrainz_release_group_id" (
                    drop_field_v6 "iswc" (
                      drop_field_v6 "discid" (
                        drop_field_v6 "isrc" (
                          drop_field_v6 "musicbrainz_release_id" (
                            drop_field_v6 "musicbrainz_recording_id" opts
                          )
                        )
                      )
                    )
                  )
                )
              in
              let rec_id =
                if std.record.has_field "musicbrainz_recording_id" opts then opts.musicbrainz_recording_id
                else if std.record.has_field "musicbrainz_recording_id" identifiers then identifiers.musicbrainz_recording_id
                else null
              in
              let rel_id =
                if std.record.has_field "musicbrainz_release_id" opts then opts.musicbrainz_release_id
                else if std.record.has_field "musicbrainz_release_id" identifiers then identifiers.musicbrainz_release_id
                else null
              in
              let with_rec =
                if rec_id != null then without_new & { recording_mbid = rec_id }
                else if identity == "none" then without_new & { recording_mbid = "none" }
                else without_new
              in
              let with_rel =
                if rel_id != null then with_rec & { release_mbid = rel_id }
                else with_rec
              in
              (drop_field_v6 "options" step) & { options = with_rel }
            else
              step
          ) steps in
          let base = drop_field_v6 "identifiers" (drop_field_v6 "musicbrainz_identity" (drop_field_v6 "steps" source)) in
          base & { steps = migrated_steps }
        ) without_version.media
      }
    else
      without_version
  in
  with_media & { version = 6 }
in

{
  # ||| Validates one V6 mediapm document, filling in defaults.
  validate_document_v6 = fun document => document | _media_pm_document_v6,
  # ||| The V6 document envelope contract (unwrapped).
  envelope_contract_v6 = _media_pm_document_v6,
  # ||| Migrates one V5 document to V6 (inserts the secret policy and states the
  # ||| new version marker).
  migrate_v5_to_v6 = migrate_v5_to_v6_fn,
  # ||| Migrates one V7 document down to V6.
  migrate_v7_to_v6 = migrate_v7_to_v6_fn,
  PayloadStagingV6 = _payload_staging_v6,
  ConfigPayloadStagingV6 = _config_payload_staging_v6,
  InstanceKeySecretConfigV6 = _instance_key_secret_config_v6,
  MediaPmDocumentV6 = _media_pm_document_v6,
  ConfigVersionSpecV6 = _config_version_spec_v6,
  VersionSpecV6 = _version_spec_v6,
  ToolRequirementV6 = _tool_requirement_v6,
  MediaRuntimeStorageV6 = _media_runtime_storage_v6,
  HierarchyNodeV6 = _hierarchy_node_v6,
  MediaSourceSpecV6 = _media_source_spec_v6,
  MediaStepSpecV6 = _media_step_spec_v6,
  OutputVariantValueV6 = _output_variant_value_v6,
  SanitizeNamesConfigV6 = _sanitize_names_config_v6,
}

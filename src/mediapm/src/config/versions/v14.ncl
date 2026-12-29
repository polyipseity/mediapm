# V14 document schema contracts for mediapm Nickel config (active version).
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
# exclusively `*V14`-suffixed contract names.  No `*V1`..`*V13` names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V14 config surface.
#
# V14 inherits the conductor-owned runtime groups: `environment`,
# `materialization.payload_staging`, `paths.step_outputs`, the lifecycle
# timings, `cas.verify_on_read`, `step_outputs`, and `instance_key_secret`.
# Mediapm adds only its own fields on top: the remaining path overrides,
# `materialization.preference_order` / `verify_materialization` /
# `path_sanitization`, and `lifecycle.mediapm_metadata_cache_ttl_seconds`.
# Migration from v13 renames the moved groups (`verification` -> `cas`,
# `caching` children into `lifecycle`, `step_output` -> `step_outputs`,
# `path_sanitization` into `materialization`, `inherited_env_vars` ->
# `platform_inherited_env_vars`) and folds the old verify list into the
# strategy object.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV14 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV14 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV14 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV14 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV14,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV14 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV14 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| True when `s` begins with `prefix`.
let StartsWithV14 = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| One hierarchy path template placeholder: `${media.id}` or
# ||| `${media.metadata.<key>}` with a non-empty key.
let PathTemplatePlaceholderV14 = fun expression =>
  let trimmed = std.string.trim expression in
  trimmed == "media.id"
  || (
    StartsWithV14 "media.metadata." trimmed
    && std.string.length (std.string.trim (std.string.substring 15 (std.string.length trimmed) trimmed)) > 0
  )

in

# ||| Regex capture expansion: `${1}` or `${name}` in a rename replacement.
# ||| The materializer also hands that field to `regex::Regex::replace_all`,
# ||| which expands captures, so this must keep loading.
let RegexCaptureV14 = fun expression =>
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
let TemplateStringBodyV14 = fun allow_captures =>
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
                if PathTemplatePlaceholderV14 expression || (allow_captures && RegexCaptureV14 expression) then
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
let TemplateStringV14 = TemplateStringBodyV14 false in

# ||| Template string for a rename-rule replacement: the same placeholders
# ||| plus regex capture expansions (`${1}`, `${name}`), which
# ||| `regex::Regex::replace_all` also expands in that field.
let RenameReplacementV14 = TemplateStringBodyV14 true in

# ||| Path contract: a single path component template string or an array of
# path component template strings (mirrors `HierarchyPath`'s serde shape).
let PathV14 = std.contract.any_of [TemplateStringV14, Array TemplateStringV14]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV14 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV14 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV14 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV14 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV14,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV14 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV14,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV14 = EnumV14 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV14 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV14,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV14 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV14 = std.contract.any_of [
  ToolRecheckSpellingV14,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV14 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV14 | optional,
  max_retries | NonNegativeIntegerV14 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV14 = {
  version_spec
    | ConfigVersionSpecV14
    | optional,
  dependencies | { _ : ConfigVersionSpecV14 } | default = {},
  recheck_seconds | ToolRecheckV14 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV14 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV14 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV14 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV14 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV14 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV14 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV14 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV14 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV14,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV14]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV14 = EnumV14 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV14 = {
  kind | String,
  save | OutputSaveConfigV14 | default = "auto",
  capture_kind | OutputCaptureKindV14 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV14 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV14 = EnumV14 [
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
let YtDlpOutputVariantConfigV14 = {
  kind | YtDlpOutputKindV14,
  save | OutputSaveConfigV14 | default = "auto",
  capture_kind | OutputCaptureKindV14 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV14 = std.contract.any_of [
  GenericOutputVariantConfigV14,
  YtDlpOutputVariantConfigV14,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV14 = {
  tool | EnumV14 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV14 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV14 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV14 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV14 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV14 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV14 = EnumV14 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV14 = std.contract.any_of [IdentifierIntentKeywordV14, MbidV14]
in

# ||| ISRC identifier intent.
let IsrcIntentV14 = std.contract.any_of [IdentifierIntentKeywordV14, IsrcV14]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV14 = std.contract.any_of [IdentifierIntentKeywordV14, DiscIdV14]
in

# ||| ISWC identifier intent.
let IswcIntentV14 = std.contract.any_of [IdentifierIntentKeywordV14, IswcV14]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV14 = {
  musicbrainz_recording_id | MbidIntentV14 | default = "required",
  musicbrainz_release_id | MbidIntentV14 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV14 | default = "infer",
  musicbrainz_track_id | MbidIntentV14 | default = "infer",
  isrc | IsrcIntentV14 | default = "infer",
  discid | DiscIdIntentV14 | default = "infer",
  iswc | IswcIntentV14 | default = "infer",
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV14 = {
  description | NonEmptyStringV14 | optional,
  title | NonEmptyStringV14 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV14 | default = {},
  metadata | { _ : MediaMetadataValueV14 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV14 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV14 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV14 = {
  path | PathV14 | default = "",
  kind | EnumV14 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV14,
  } | default = [],
  format | EnumV14 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV14 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV14 | optional,
  children | Array HierarchyNodeV14 | default = [],
}
in

# ||| Parameterless verify strategy: a boolean, or an empty object.
let ParameterlessVerifyStrategyV14 =
  std.contract.any_of [
    Bool,
    std.contract.from_predicate (fun value =>
      std.is_record value && std.record.length value == 0
    ),
  ]
in

# ||| Sample denominator: a whole number at least 1 that the CAS can hold.
let VerifySampleDenominatorV14 =
  std.contract.from_predicate (fun value =>
    std.is_number value
      && value == std.number.floor value
      && value >= 1
      && value <= 4294967295
  )
in

# ||| Sample strategy: a boolean, or `{ denominator }`.
let SampleVerifyStrategyV14 =
  std.contract.any_of [
    Bool,
    { denominator | VerifySampleDenominatorV14 },
  ]
in

# ||| Stale timeout: a whole number of seconds at least 1.
let StaleVerifyTimeoutV14 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 1
  )
in

# ||| Stale strategy: a boolean, or `{ timeout_seconds }`.
let StaleVerifyStrategyV14 =
  std.contract.any_of [
    Bool,
    { timeout_seconds | StaleVerifyTimeoutV14 },
  ]
in

# ||| Verify-on-read policy object. Every strategy is optional: a partial
# ||| object keeps the defaults of the strategies it omits.
let VerifyOnReadConfigV14 = {
  always | ParameterlessVerifyStrategyV14 | optional,
  modified | ParameterlessVerifyStrategyV14 | optional,
  sample | SampleVerifyStrategyV14 | optional,
  stale | StaleVerifyStrategyV14 | optional,
}
in

# ||| A verify-on-read policy value: `false`, `true`, or the strategy object.
let VerifyOnReadValueV14 =
  std.contract.any_of [
    Bool,
    VerifyOnReadConfigV14,
  ]
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.  The
# ||| conductor owns `step_outputs`; mediapm owns the remaining overrides.
let RuntimePathsConfigV14 = {
  # ||| Where step-output run directories are written.  An explicit relative
  # ||| value resolves against the directory holding the outermost config
  # ||| file; an omitted one resolves to `<mediapm dir>/outputs` at runtime.
  step_outputs | String | optional,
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
let AuthConfigV14 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV14 | optional,
}
in

# ||| Runtime materialization configuration (mirrors
# ||| `MediaRuntimeStorageLatest::materialization`).  Closed: no open `..`
# ||| tail.  The conductor owns `payload_staging`; mediapm owns the rest.
let RuntimeMaterializationConfigV14 = {
  payload_staging | PayloadStagingV14 | optional,
  materialization_preference_order
    | Array (EnumV14 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  path_sanitization | SanitizeNamesConfigV14 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
# ||| All but the metadata-cache TTL are conductor-owned.
let RuntimeLifecycleConfigV14 = {
  instance_ttl_seconds | IntegerNumberV14 | optional,
  conductor_maintenance_interval_seconds | IntegerNumberV14 | optional,
  cas_maintenance_interval_seconds | IntegerNumberV14 | optional,
  provisioned_tool_ttl_seconds | IntegerNumberV14 | optional,
  cas_reconstructed_cache_ttl_seconds | IntegerNumberV14 | optional,
  # ||| TTL of mediapm's local source-metadata cache, in seconds.
  mediapm_metadata_cache_ttl_seconds | IntegerNumberV14 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV14 = {
  platform_inherited_env_vars | {
    windows | Array NonEmptyStringV14 | optional,
    linux | Array NonEmptyStringV14 | optional,
    macos | Array NonEmptyStringV14 | optional,
  } | optional,
  profiler_enabled | Bool | optional,
}
in

# ||| CAS read-verification settings shared with the conductor.
let RuntimeCasConfigV14 = {
  verify_on_read | VerifyOnReadValueV14 | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV14 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV14,
]
in

# ||| Step-output policy (mirrors `RuntimeStepOutputConfig`).
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV14 = {
  save | Bool | optional,
  retention_seconds | NullableRetentionSecondsV14 | optional,
}
in

# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV14 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

# ||| Runtime storage (mirrors `MediaRuntimeStorage`).  Closed: no open `..`
# tail.  `tools` is read but never serialized by the boundary type (it holds
# requirements the document states at the top level), which is why the contract
# admits it; `cache_root_override` and `provisioned_tool_ttl_override` are not
# part of the document at all and are absent here.
let MediaRuntimeStorageV14 = {
  paths | RuntimePathsConfigV14 | default = {},
  materialization | RuntimeMaterializationConfigV14 | default = {},
  lifecycle | RuntimeLifecycleConfigV14 | default = {},
  environment | RuntimeEnvironmentConfigV14 | default = {},
  cas | RuntimeCasConfigV14 | optional,
  step_outputs | StepOutputConfigV14 | optional,
  instance_key_secret | InstanceKeySecretConfigV14 | default = {},
  retry_impure | Bool | optional,
  tools | { _ : ToolRequirementV14 } | default = {},
}
in

# ||| mediapm V14 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V14 config
# surface.
let MediaPmDocumentV14 = {
  version | IntegerNumberV14,
  media | { _ : MediaSourceSpecV14 } | default = {},
  hierarchy | Array HierarchyNodeV14 | default = [],
  tools | { _ : ToolRequirementV14 } | default = {},
  runtime | MediaRuntimeStorageV14 | default = {},
  auth | AuthConfigV14 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v14 = MediaPmDocumentV14 in
let _config_version_spec_v14 = ConfigVersionSpecV14 in
let _version_spec_v14 = VersionSpecV14 in
let _tool_requirement_v14 = ToolRequirementV14 in
let _media_runtime_storage_v14 = MediaRuntimeStorageV14 in
let _hierarchy_node_v14 = HierarchyNodeV14 in
let _media_source_spec_v14 = MediaSourceSpecV14 in
let _media_step_spec_v14 = MediaStepSpecV14 in
let _output_variant_value_v14 = OutputVariantValueV14 in
let _sanitize_names_config_v14 = SanitizeNamesConfigV14 in
let _payload_staging_v14 = PayloadStagingV14 in
let _config_payload_staging_v14 = ConfigPayloadStagingV14 in
let _instance_key_secret_config_v14 = InstanceKeySecretConfigV14 in
let _step_output_config_v14 = StepOutputConfigV14 in
let _auth_config_v14 = AuthConfigV14 in

# ||| Migration edge INTO V14 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V14 renames the runtime groups to the conductor-owned shape. Every hop
# ||| below keeps the document's resolved values: a stated strategy stays
# ||| stated, and the old defaults are written out explicitly whenever any
# ||| part of the old verify policy was, because the V14 defaults differ.

# ||| Reads `name`, or `fallback` when the record does not state it.
let field_or_v14 = fun name fallback record =>
  if std.record.has_field name record then std.record.get name record else fallback
in

# ||| Removes `name` when it is there.
let drop_field_v14 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

# ||| Folds the V13 verify-on-read list plus its companion scalars into the
# ||| V14 strategy object.
let verify_on_read_to_object_v14 = fun verification =>
  let strategies = field_or_v14 "verify_on_read" ["modified", "sample"] verification in
  let has = fun name => std.array.any (fun strategy => strategy == name) strategies in
  let has_sample_denominator =
    std.record.has_field "verify_on_read_sample_denominator" verification
  in
  let has_stale_timeout =
    std.record.has_field "verify_on_read_stale_timeout_secs" verification
  in
  let sample_denominator =
    field_or_v14 "verify_on_read_sample_denominator" 100 verification
  in
  let stale_timeout = field_or_v14 "verify_on_read_stale_timeout_secs" 604800 verification in
  {
    always = has "always",
    modified = has "modified",
    sample =
      if has "sample" || has_sample_denominator then
        if has_sample_denominator then { denominator = sample_denominator } else true
      else
        false,
    stale =
      if has "stale" || has_stale_timeout then
        if has_stale_timeout then { timeout_seconds = stale_timeout } else true
      else
        false,
  }
in

let migrate_v13_to_v14_fn = fun data =>
  let runtime = field_or_v14 "runtime" {} data in
  let paths = field_or_v14 "paths" {} runtime in
  let materialization = field_or_v14 "materialization" {} runtime in
  let lifecycle = field_or_v14 "lifecycle" {} runtime in
  let caching = field_or_v14 "caching" {} runtime in
  let verification = field_or_v14 "verification" {} runtime in
  let environment = field_or_v14 "environment" {} runtime in
  let step_output = field_or_v14 "step_output" {} runtime in
  let has_verify_policy =
    std.record.has_field "verify_on_read" verification
    || std.record.has_field "verify_on_read_sample_denominator" verification
    || std.record.has_field "verify_on_read_stale_timeout_secs" verification
  in
  let lifecycle_with_interval =
    if std.record.has_field "background_gc_interval_seconds" lifecycle then
      (std.record.remove "background_gc_interval_seconds" lifecycle)
      & { conductor_maintenance_interval_seconds = lifecycle.background_gc_interval_seconds }
    else lifecycle
  in
  let lifecycle_v14 =
    if std.record.has_field "reconstructed_cache_ttl_seconds" caching then
      lifecycle_with_interval
      & { cas_reconstructed_cache_ttl_seconds = caching.reconstructed_cache_ttl_seconds }
    else lifecycle_with_interval
  in
  let materialization_v14 =
    if std.record.has_field "path_sanitization" runtime then
      materialization & { path_sanitization = runtime.path_sanitization }
    else materialization
  in
  let paths_v14 = paths in
  let environment_v14 =
    if std.record.has_field "inherited_env_vars" environment then
      (std.record.remove "inherited_env_vars" environment)
      & { platform_inherited_env_vars = environment.inherited_env_vars }
    else environment
  in
  let runtime_v14 =
    # Each regrouped group is dropped from the old runtime before its V14
    # shape is merged back: Nickel merges records recursively, so a leftover
    # old child (`inherited_env_vars`, `background_gc_interval_seconds`) would
    # survive beside its renamed replacement.
    drop_field_v14 "environment" (
      drop_field_v14 "lifecycle" (
        drop_field_v14 "step_output" (
          drop_field_v14 "caching" (
            drop_field_v14 "verification" (drop_field_v14 "path_sanitization" runtime)
          )
        )
      )
    )
    & (if std.record.has_field "step_output" runtime then
         { step_outputs = step_output }
       else {})
    # A group the V13 document omitted stays omitted, matching the down hop:
    # the contract defaults an absent group, so writing an empty one back
    # would only add records the source never stated.
    & (if std.record.has_field "paths" runtime then { paths = paths_v14 } else {})
    & (if std.record.has_field "materialization" runtime
         || std.record.has_field "path_sanitization" runtime then
         { materialization = materialization_v14 }
       else {})
    & (if std.record.has_field "lifecycle" runtime
         || std.record.has_field "caching" runtime then
         { lifecycle = lifecycle_v14 }
       else {})
    & (if std.record.has_field "environment" runtime then
         { environment = environment_v14 }
       else {})
    & (if has_verify_policy then
         { cas = { verify_on_read = verify_on_read_to_object_v14 verification } }
       else {})
  in
  (drop_field_v14 "version" (drop_field_v14 "runtime" data)) & { version = 14, runtime = runtime_v14 }
in

# ||| Migration edge DOWN from V15: V15 removed `environment.profiler_enabled`
# ||| as dead configuration. The field is not re-injected on down migration so
# ||| an absent value stays absent (presence carries across); a v14 document
# ||| that stated it loses that now-dead field when it crosses v15.
let migrate_v15_to_v14_fn = fun data =>
  let runtime = field_or_v14 "runtime" {} data in
  let runtime_v14 =
    if std.record.has_field "environment" runtime then
      if std.record.has_field "profiler_enabled" runtime.environment then
        (drop_field_v14 "environment" runtime)
        & { environment = drop_field_v14 "profiler_enabled" runtime.environment }
      else
        runtime
    else runtime
  in
  (drop_field_v14 "version" (drop_field_v14 "runtime" data)) & { version = 14, runtime = runtime_v14 }
in

{
  # ||| Validates one V14 mediapm document, filling in defaults.
  validate_document_v14 = fun document => document | _media_pm_document_v14,
  # ||| The V14 document envelope contract (unwrapped).
  envelope_contract_v14 = _media_pm_document_v14,
  # ||| Migrates one V13 document to V14.
  migrate_v13_to_v14 = migrate_v13_to_v14_fn,
  # ||| Migrates one V15 document down to V14.
  migrate_v15_to_v14 = migrate_v15_to_v14_fn,
  MbidV14 = MbidV14,
  IsrcV14 = IsrcV14,
  DiscIdV14 = DiscIdV14,
  IswcV14 = IswcV14,
  MbidIntentV14 = MbidIntentV14,
  IsrcIntentV14 = IsrcIntentV14,
  DiscIdIntentV14 = DiscIdIntentV14,
  IswcIntentV14 = IswcIntentV14,
  MediaIdentifiersV14 = MediaIdentifiersV14,
  PayloadStagingV14 = _payload_staging_v14,
  ConfigPayloadStagingV14 = _config_payload_staging_v14,
  InstanceKeySecretConfigV14 = _instance_key_secret_config_v14,
  AuthConfigV14 = _auth_config_v14,
  MediaPmDocumentV14 = _media_pm_document_v14,
  ConfigVersionSpecV14 = _config_version_spec_v14,
  VersionSpecV14 = _version_spec_v14,
  ToolRequirementV14 = _tool_requirement_v14,
  MediaRuntimeStorageV14 = _media_runtime_storage_v14,
  HierarchyNodeV14 = _hierarchy_node_v14,
  MediaSourceSpecV14 = _media_source_spec_v14,
  MediaStepSpecV14 = _media_step_spec_v14,
  OutputVariantValueV14 = _output_variant_value_v14,
  SanitizeNamesConfigV14 = _sanitize_names_config_v14,
  StepOutputConfigV14 = _step_output_config_v14,
}

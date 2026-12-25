# V15 document schema contracts for mediapm Nickel config (active version).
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
# exclusively `*V15`-suffixed contract names.  No `*V1`..`*V14` names, no
# shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.
#
# `MediaPmState` is intentionally absent: state is managed separately via
# `state.json` and is not part of the V15 config surface.
#
# V15 inherits the conductor-owned runtime groups: `environment`,
# `materialization.payload_staging`, `paths.step_outputs`, the lifecycle
# timings, `cas.verify_on_read`, `step_outputs`, and `instance_key_secret`.
# Mediapm adds only its own fields on top: the remaining path overrides,
# `materialization.preference_order` / `verify_materialization` /
# `path_sanitization`, and `lifecycle.mediapm_metadata_cache_ttl_seconds`.
# V15 is V14 with the unused `environment.profiler_enabled` knob removed:
# nothing in the workspace implements a profiler, so the setting was dead
# configuration. The migration from v14 drops it, and the down migration
# restores its old default (`false`).

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV15 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV15 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV15 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV15 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV15,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV15 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV15 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| True when `s` begins with `prefix`.
let StartsWithV15 = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| One hierarchy path template placeholder: `${media.id}` or
# ||| `${media.metadata.<key>}` with a non-empty key.
let PathTemplatePlaceholderV15 = fun expression =>
  let trimmed = std.string.trim expression in
  trimmed == "media.id"
  || (
    StartsWithV15 "media.metadata." trimmed
    && std.string.length (std.string.trim (std.string.substring 15 (std.string.length trimmed) trimmed)) > 0
  )

in

# ||| Regex capture expansion: `${1}` or `${name}` in a rename replacement.
# ||| The materializer also hands that field to `regex::Regex::replace_all`,
# ||| which expands captures, so this must keep loading.
let RegexCaptureV15 = fun expression =>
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
let TemplateStringBodyV15 = fun allow_captures =>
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
                if PathTemplatePlaceholderV15 expression || (allow_captures && RegexCaptureV15 expression) then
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
let TemplateStringV15 = TemplateStringBodyV15 false in

# ||| Template string for a rename-rule replacement: the same placeholders
# ||| plus regex capture expansions (`${1}`, `${name}`), which
# ||| `regex::Regex::replace_all` also expands in that field.
let RenameReplacementV15 = TemplateStringBodyV15 true in

# ||| Path contract: a single path component template string or an array of
# path component template strings (mirrors `HierarchyPath`'s serde shape).
let PathV15 = std.contract.any_of [TemplateStringV15, Array TemplateStringV15]
in

# ||| Filename sanitization mode (mirrors `SanitizeNamesConfig`'s untagged
# wire shape: "inherit", a bool, or a char-to-char map).
let SanitizeNamesConfigV15 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV15 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV15 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV15 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV15,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV15 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV15,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV15 = EnumV15 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV15 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV15,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV15 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV15 = std.contract.any_of [
  ToolRecheckSpellingV15,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV15 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV15 | optional,
  max_retries | NonNegativeIntegerV15 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV15 = {
  version_spec
    | ConfigVersionSpecV15
    | optional,
  dependencies | { _ : ConfigVersionSpecV15 } | default = {},
  recheck_seconds | ToolRecheckV15 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV15 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV15 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV15 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV15 | optional,
}
in

# ||| Media metadata regex transform (mirrors `MediaMetadataRegexTransform`).
let MediaMetadataRegexTransformV15 = {
  pattern | String,
  replacement | String,
}
in

# ||| Media metadata variant binding (mirrors `MediaMetadataVariantBinding`).
let MediaMetadataVariantBindingV15 = {
  variant | String,
  metadata_key | String,
  transform | MediaMetadataRegexTransformV15 | optional,
}
in

# ||| Media metadata value (mirrors `MediaMetadataValue`: string, variant
# binding, or an array of either).
let MediaMetadataValueV15 = std.contract.any_of [
  String,
  MediaMetadataVariantBindingV15,
  Array (std.contract.any_of [String, MediaMetadataVariantBindingV15]),
]
in

# ||| Output capture kind (mirrors `OutputCaptureKind`: "file" or "folder").
let OutputCaptureKindV15 = EnumV15 ["file", "folder"]
in

# ||| Generic output variant (mirrors `GenericOutputVariantConfig`).
let GenericOutputVariantConfigV15 = {
  kind | String,
  save | OutputSaveConfigV15 | default = "auto",
  capture_kind | OutputCaptureKindV15 | optional,
  zip_member | String | optional,
  idx | IntegerNumberV15 | optional,
  extension | String | optional,
}
in

# ||| yt-dlp output kind (mirrors `YtDlpOutputKind`).
let YtDlpOutputKindV15 = EnumV15 [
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
let YtDlpOutputVariantConfigV15 = {
  kind | YtDlpOutputKindV15,
  save | OutputSaveConfigV15 | default = "auto",
  capture_kind | OutputCaptureKindV15 | optional,
  langs | String | optional,
  thumbnail_ids | String | optional,
  sub_format | String | optional,
  convert | String | optional,
  zip_member | String | optional,
}
in

# ||| Output variant value (mirrors the untagged `OutputVariantValue` enum:
# generic or yt-dlp variant).
let OutputVariantValueV15 = std.contract.any_of [
  GenericOutputVariantConfigV15,
  YtDlpOutputVariantConfigV15,
]
in

# ||| Media step (mirrors `MediaStep`).
let MediaStepSpecV15 = {
  tool | EnumV15 ["yt-dlp", "import", "ffmpeg", "rsgain", "media-tagger"],
  input_variants | Array String | default = [],
  output_variants | { _ : OutputVariantValueV15 } | default = {},
  options | { _ : String } | default = {},
}
in

# ||| Canonical MusicBrainz identifier (UUID 8-4-4-4-12 hex).
let MbidV15 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" value
)
in

# ||| International Standard Recording Code (ISRC).
let IsrcV15 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z]{2}-?[A-Za-z0-9]{3}-?[0-9]{2}-?[0-9]{5}$" value
)
in

# ||| MusicBrainz disc ID.
let DiscIdV15 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[A-Za-z0-9._-]{8,28}$" value
)
in

# ||| International Standard Musical Work Code (ISWC).
let IswcV15 = std.contract.from_predicate (
  fun value =>
    std.is_string value
    && std.string.is_match "^[Tt]-?[0-9]{3}[. -]?[0-9]{3}[. -]?[0-9]{3}-?[0-9]$" value
)
in

# ||| Identifier intent keyword: none / infer / required.
let IdentifierIntentKeywordV15 = EnumV15 ["none", "infer", "required"]
in

# ||| MusicBrainz identifier intent (none/infer/required or explicit MBID).
let MbidIntentV15 = std.contract.any_of [IdentifierIntentKeywordV15, MbidV15]
in

# ||| ISRC identifier intent.
let IsrcIntentV15 = std.contract.any_of [IdentifierIntentKeywordV15, IsrcV15]
in

# ||| Disc ID identifier intent.
let DiscIdIntentV15 = std.contract.any_of [IdentifierIntentKeywordV15, DiscIdV15]
in

# ||| ISWC identifier intent.
let IswcIntentV15 = std.contract.any_of [IdentifierIntentKeywordV15, IswcV15]
in

# ||| Flat source-level identifier record. Closed: unknown keys rejected.
let MediaIdentifiersV15 = {
  musicbrainz_recording_id | MbidIntentV15 | default = "required",
  musicbrainz_release_id | MbidIntentV15 | default = "infer",
  musicbrainz_release_group_id | MbidIntentV15 | default = "infer",
  musicbrainz_track_id | MbidIntentV15 | default = "infer",
  isrc | IsrcIntentV15 | default = "infer",
  discid | DiscIdIntentV15 | default = "infer",
  iswc | IswcIntentV15 | default = "infer",
}
in

# ||| Media source spec (mirrors `MediaSourceSpec`).  Closed: no open `..`
# tail.
let MediaSourceSpecV15 = {
  description | NonEmptyStringV15 | optional,
  title | NonEmptyStringV15 | optional,
  artist | String | optional,
  identifiers | MediaIdentifiersV15 | default = {},
  metadata | { _ : MediaMetadataValueV15 } | default = {},
  variant_hashes | { _ : String } | default = {},
  steps | Array MediaStepSpecV15 | default = [],
}
in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV15 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV15 = {
  path | PathV15 | default = "",
  kind | EnumV15 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV15,
  } | default = [],
  format | EnumV15 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV15 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV15 | optional,
  children | Array HierarchyNodeV15 | default = [],
}
in

# ||| Parameterless verify strategy: a boolean, or an empty object.
let ParameterlessVerifyStrategyV15 =
  std.contract.any_of [
    Bool,
    std.contract.from_predicate (fun value =>
      std.is_record value && std.record.length value == 0
    ),
  ]
in

# ||| Sample denominator: a whole number at least 1 that the CAS can hold.
let VerifySampleDenominatorV15 =
  std.contract.from_predicate (fun value =>
    std.is_number value
      && value == std.number.floor value
      && value >= 1
      && value <= 4294967295
  )
in

# ||| Sample strategy: a boolean, or `{ denominator }`.
let SampleVerifyStrategyV15 =
  std.contract.any_of [
    Bool,
    { denominator | VerifySampleDenominatorV15 },
  ]
in

# ||| Stale timeout: a whole number of seconds at least 1.
let StaleVerifyTimeoutV15 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 1
  )
in

# ||| Stale strategy: a boolean, or `{ timeout_seconds }`.
let StaleVerifyStrategyV15 =
  std.contract.any_of [
    Bool,
    { timeout_seconds | StaleVerifyTimeoutV15 },
  ]
in

# ||| Verify-on-read policy object. Every strategy is optional: a partial
# ||| object keeps the defaults of the strategies it omits.
let VerifyOnReadConfigV15 = {
  always | ParameterlessVerifyStrategyV15 | optional,
  modified | ParameterlessVerifyStrategyV15 | optional,
  sample | SampleVerifyStrategyV15 | optional,
  stale | StaleVerifyStrategyV15 | optional,
}
in

# ||| A verify-on-read policy value: `false`, `true`, or the strategy object.
let VerifyOnReadValueV15 =
  std.contract.any_of [
    Bool,
    VerifyOnReadConfigV15,
  ]
in

# ||| Runtime path configuration (mirrors
# ||| `MediaRuntimeStorageLatest::paths`).  Closed: no open `..` tail.  The
# ||| conductor owns `step_outputs`; mediapm owns the remaining overrides.
let RuntimePathsConfigV15 = {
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
let AuthConfigV15 = {
  file | String | optional,
  auto_refresh | Bool | optional,
  identity_cache_ttl_seconds | IntegerNumberV15 | optional,
}
in

# ||| Runtime materialization configuration (mirrors
# ||| `MediaRuntimeStorageLatest::materialization`).  Closed: no open `..`
# ||| tail.  The conductor owns `payload_staging`; mediapm owns the rest.
let RuntimeMaterializationConfigV15 = {
  payload_staging | PayloadStagingV15 | optional,
  materialization_preference_order
    | Array (EnumV15 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  verify_materialization | Bool | optional,
  path_sanitization | SanitizeNamesConfigV15 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
# ||| All but the metadata-cache TTL are conductor-owned.
let RuntimeLifecycleConfigV15 = {
  instance_ttl_seconds | IntegerNumberV15 | optional,
  conductor_maintenance_interval_seconds | IntegerNumberV15 | optional,
  cas_maintenance_interval_seconds | IntegerNumberV15 | optional,
  provisioned_tool_ttl_seconds | IntegerNumberV15 | optional,
  cas_reconstructed_cache_ttl_seconds | IntegerNumberV15 | optional,
  # ||| TTL of mediapm's local source-metadata cache, in seconds.
  mediapm_metadata_cache_ttl_seconds | IntegerNumberV15 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV15 = {
  platform_inherited_env_vars | {
    windows | Array NonEmptyStringV15 | optional,
    linux | Array NonEmptyStringV15 | optional,
    macos | Array NonEmptyStringV15 | optional,
  } | optional,
}
in

# ||| CAS read-verification settings shared with the conductor.
let RuntimeCasConfigV15 = {
  verify_on_read | VerifyOnReadValueV15 | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV15 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV15,
]
in

# ||| Step-output policy (mirrors `RuntimeStepOutputConfig`).
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV15 = {
  save | Bool | optional,
  retention_seconds | NullableRetentionSecondsV15 | optional,
}
in

# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV15 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

# ||| Runtime storage (mirrors `MediaRuntimeStorage`).  Closed: no open `..`
# tail.  `tools` is read but never serialized by the boundary type (it holds
# requirements the document states at the top level), which is why the contract
# admits it; `cache_root_override` and `provisioned_tool_ttl_override` are not
# part of the document at all and are absent here.
let MediaRuntimeStorageV15 = {
  paths | RuntimePathsConfigV15 | default = {},
  materialization | RuntimeMaterializationConfigV15 | default = {},
  lifecycle | RuntimeLifecycleConfigV15 | default = {},
  environment | RuntimeEnvironmentConfigV15 | default = {},
  cas | RuntimeCasConfigV15 | optional,
  step_outputs | StepOutputConfigV15 | optional,
  instance_key_secret | InstanceKeySecretConfigV15 | default = {},
  tools | { _ : ToolRequirementV15 } | default = {},
}
in

# ||| mediapm V15 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V15 config
# surface.
let MediaPmDocumentV15 = {
  version | IntegerNumberV15,
  media | { _ : MediaSourceSpecV15 } | default = {},
  hierarchy | Array HierarchyNodeV15 | default = [],
  tools | { _ : ToolRequirementV15 } | default = {},
  runtime | MediaRuntimeStorageV15 | default = {},
  auth | AuthConfigV15 | default = {},
}
in

# Alias each exported contract through a `let` binding first: record
# shorthand fields that reference sibling fields (e.g. `{ X = X }`) recurse
# infinitely in Nickel, so the canonical pattern is
# `let _x = x in { X = _x }`.
let _media_pm_document_v15 = MediaPmDocumentV15 in
let _config_version_spec_v15 = ConfigVersionSpecV15 in
let _version_spec_v15 = VersionSpecV15 in
let _tool_requirement_v15 = ToolRequirementV15 in
let _media_runtime_storage_v15 = MediaRuntimeStorageV15 in
let _hierarchy_node_v15 = HierarchyNodeV15 in
let _media_source_spec_v15 = MediaSourceSpecV15 in
let _media_step_spec_v15 = MediaStepSpecV15 in
let _output_variant_value_v15 = OutputVariantValueV15 in
let _sanitize_names_config_v15 = SanitizeNamesConfigV15 in
let _payload_staging_v15 = PayloadStagingV15 in
let _config_payload_staging_v15 = ConfigPayloadStagingV15 in
let _instance_key_secret_config_v15 = InstanceKeySecretConfigV15 in
let _step_output_config_v15 = StepOutputConfigV15 in
let _auth_config_v15 = AuthConfigV15 in

# ||| Migration edge INTO V15 (placement policy: each version file owns the
# ||| migration into that version; `mod.ncl` only dispatches).
# |||
# ||| V15 removes the unused `environment.profiler_enabled` knob. Nothing in
# ||| the workspace implements a profiler, so keeping the value would be
# ||| configuration no consumer reads. It also removes `runtime.retry_impure`,
# ||| dead contract surface since v6: retries are bounded by `max_retries`, so
# ||| no consumer reads the flag. Every other field is preserved.

# ||| Reads `name`, or `fallback` when the record does not state it.
let field_or_v15 = fun name fallback record =>
  if std.record.has_field name record then std.record.get name record else fallback
in

# ||| Removes `name` when it is there.
let drop_field_v15 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

let migrate_v14_to_v15_fn = fun data =>
  let runtime = field_or_v15 "runtime" {} data in
  let environment = field_or_v15 "environment" {} runtime in
  # Bound outside the record literal: a field name there would refer to the
  # record's own field recursively instead of to this outer binding.
  let environment_v15 = drop_field_v15 "profiler_enabled" environment in
  let runtime_v15 =
    if
      std.record.has_field "environment" runtime
      && std.record.has_field "profiler_enabled" environment
    then (drop_field_v15 "environment" runtime) & { environment = environment_v15 }
    else runtime
  in
  let runtime_v15 = drop_field_v15 "retry_impure" runtime_v15 in
  (drop_field_v15 "version" (drop_field_v15 "runtime" data))
  & { version = 15, runtime = runtime_v15 }
in

let migrate_v16_to_v15_fn = fun data =>
  let runtime = field_or_v15 "runtime" {} data in
  let materialization = field_or_v15 "materialization" {} runtime in
  let conductor = field_or_v15 "conductor" {} runtime in
  let sanitize =
    if std.record.has_field "sanitize_paths" materialization then
      { path_sanitization = materialization.sanitize_paths }
    else
      {}
  in
  let strategy_order =
    if std.record.has_field "strategy_order" materialization then
      { materialization_preference_order = materialization.strategy_order }
    else
      {}
  in
  let payload_staging =
    if std.record.has_field "provisioned_tool_payload_staging" conductor then
      { payload_staging = conductor.provisioned_tool_payload_staging }
    else
      {}
  in
  let materialization_v15 = {} & strategy_order & sanitize & payload_staging in
  let runtime_v15 =
    (drop_field_v15 "conductor" (drop_field_v15 "materialization" runtime))
    & { materialization = materialization_v15 }
  in
  (drop_field_v15 "version" (drop_field_v15 "runtime" data))
  & { version = 15, runtime = runtime_v15 }
in

{
  # ||| Validates one V15 mediapm document, filling in defaults.
  validate_document_v15 = fun document => document | _media_pm_document_v15,
  # ||| The V15 document envelope contract (unwrapped).
  envelope_contract_v15 = _media_pm_document_v15,
  # ||| Migrates one V14 document to V15.
  migrate_v14_to_v15 = migrate_v14_to_v15_fn,
  # ||| Migrates one V16 document down to V15.
  migrate_v16_to_v15 = migrate_v16_to_v15_fn,
  MbidV15 = MbidV15,
  IsrcV15 = IsrcV15,
  DiscIdV15 = DiscIdV15,
  IswcV15 = IswcV15,
  MbidIntentV15 = MbidIntentV15,
  IsrcIntentV15 = IsrcIntentV15,
  DiscIdIntentV15 = DiscIdIntentV15,
  IswcIntentV15 = IswcIntentV15,
  MediaIdentifiersV15 = MediaIdentifiersV15,
  PayloadStagingV15 = _payload_staging_v15,
  ConfigPayloadStagingV15 = _config_payload_staging_v15,
  InstanceKeySecretConfigV15 = _instance_key_secret_config_v15,
  AuthConfigV15 = _auth_config_v15,
  MediaPmDocumentV15 = _media_pm_document_v15,
  ConfigVersionSpecV15 = _config_version_spec_v15,
  VersionSpecV15 = _version_spec_v15,
  ToolRequirementV15 = _tool_requirement_v15,
  MediaRuntimeStorageV15 = _media_runtime_storage_v15,
  HierarchyNodeV15 = _hierarchy_node_v15,
  MediaSourceSpecV15 = _media_source_spec_v15,
  MediaStepSpecV15 = _media_step_spec_v15,
  OutputVariantValueV15 = _output_variant_value_v15,
  SanitizeNamesConfigV15 = _sanitize_names_config_v15,
  StepOutputConfigV15 = _step_output_config_v15,
}

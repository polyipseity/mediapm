# V16 shared primitives for mediapm Nickel config.
#
# Common contracts and helpers used by the v16 per-type modules. This file
# defines no document fields and no migrations; it is imported by the v16
# type modules.

# ||| String enum contract: restricts a string value to one of the `allowed`
# values.
let EnumV16 = fun allowed =>
  std.contract.from_predicate (
    fun value => std.is_string value && std.array.elem value allowed
  )
in

# ||| Integer contract (guards fractional floats like 2.5).
let IntegerNumberV16 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value
)
in

# ||| Positive integer contract: one or more.
let PositiveIntegerV16 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 1
)
in

# ||| Nullable count contract: `null` means unlimited, otherwise a positive
# ||| integer. Mirrors conductor's `NullableCountV6`.
let NullableCountV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  PositiveIntegerV16,
]
in

# ||| Non-negative integer contract: zero or more.
let NonNegativeIntegerV16 = std.contract.from_predicate (
  fun value => std.is_number value && std.number.is_integer value && value >= 0
)
in

# ||| Non-empty string contract.
let NonEmptyStringV16 = std.contract.from_predicate (
  fun value => std.is_string value && std.string.length value > 0
)
in

# ||| True when `s` begins with `prefix`.
let StartsWithV16 = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| One hierarchy path template placeholder: `${media.id}` or
# ||| `${media.metadata.<key>}` with a non-empty key.
let PathTemplatePlaceholderV16 = fun expression =>
  let trimmed = std.string.trim expression in
  trimmed == "media.id"
  || (
    StartsWithV16 "media.metadata." trimmed
    && std.string.length (std.string.trim (std.string.substring 15 (std.string.length trimmed) trimmed)) > 0
  )

in

# ||| Regex capture expansion: `${1}` or `${name}` in a rename replacement.
# ||| The materializer also hands that field to `regex::Regex::replace_all`,
# ||| which expands captures, so this must keep loading.
let RegexCaptureV16 = fun expression =>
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
let TemplateStringBodyV16 = fun allow_captures =>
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
                if PathTemplatePlaceholderV16 expression || (allow_captures && RegexCaptureV16 expression) then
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
let TemplateStringV16 = TemplateStringBodyV16 false in

# ||| Template string for a rename-rule replacement: the same placeholders
# ||| plus regex capture expansions (`${1}`, `${name}`), which
# ||| `regex::Regex::replace_all` also expands in that field.
let RenameReplacementV16 = TemplateStringBodyV16 true in

# ||| Path contract: a single path component template string or an array of
# path component template strings (mirrors `HierarchyPath`'s serde shape).
let PathV16 = std.contract.any_of [TemplateStringV16, Array TemplateStringV16]
in

# ||| Filename sanitization mode (`bool | object`).
# ||| `true` = default/inherit-global, `false` = off, object = replacement map.
let SanitizeNamesConfigV16 = std.contract.any_of [
  Bool,
  { _ : String },
]
in

# ||| Output save config (mirrors `OutputSaveConfig`: a bool, or the literal
# "full" or "auto").
let OutputSaveConfigV16 = std.contract.any_of [
  Bool,
  std.contract.from_predicate (fun value => value == "full"),
  std.contract.from_predicate (fun value => value == "auto"),
]
in

# ||| Exact version spec (mirrors `VersionSpecFields`: closed record).
let ExactVersionSpecV16 = {
  vcs_hash | String | optional,
  version | String | optional,
  tag | String | optional,
}
in

# ||| Config version spec (mirrors `ConfigVersionSpec`: "latest", "inherit",
# or an exact record).
let ConfigVersionSpecV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  std.contract.from_predicate (fun value => value == "inherit"),
  ExactVersionSpecV16,
]
in

# ||| Resolved version spec (mirrors `VersionSpec`: "latest" or an exact
# record — no "inherit").
let VersionSpecV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "latest"),
  ExactVersionSpecV16,
]
in

# ||| Payload staging strategy (mirrors `PayloadStaging`): the strategy a step
# ||| runs with once a choice has been resolved.
let PayloadStagingV16 = EnumV16 ["in_place", "hard_link", "copy"]
in

# ||| Payload staging choice (mirrors `ConfigPayloadStaging`): a tool either
# ||| names a strategy outright or takes the library-wide default, which is what
# ||| `"inherit"` asks for.
let ConfigPayloadStagingV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == "inherit"),
  PayloadStagingV16,
]
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckSpellingV16 = std.contract.from_predicate (
  fun value => value == "always" || value == "never"
)
in

# ||| When a sync may reuse a tool deployment instead of resolving again.
# ||| Mirrors `ToolRecheck`: two named forms and a positive integer of seconds.
let ToolRecheckV16 = std.contract.any_of [
  ToolRecheckSpellingV16,
  std.contract.from_predicate (fun value =>
    std.is_number value && std.number.floor value == value && value >= 1
  ),
]
in

# ||| Per-tool runtime overrides (mirrors `ToolRuntimeOverride`).
# ||| Absent fields keep preset/registry values. `content_map` and
# ||| `payload_staging` are mediapm-owned and not settable here.
let ToolRuntimeOverrideV16 = {
  impure | Bool | optional,
  inherited_env_vars | Array String | default = [],
  # null = unlimited (conductor meaning); positive integer = cap.
  max_concurrent_calls | NullableCountV16 | optional,
  max_retries | NonNegativeIntegerV16 | optional,
}
in

# ||| Tool requirement (mirrors `ToolRequirement`).  Closed: no open `..`
# tail.
let ToolRequirementV16 = {
  version_spec
    | ConfigVersionSpecV16
    | optional,
  dependencies | { _ : ConfigVersionSpecV16 } | default = {},
  recheck_seconds | ToolRecheckV16 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_input_slots | IntegerNumberV16 | optional,
  # ||| ffmpeg-only: setting this on a non-ffmpeg tool is rejected (MPM-E001).
  max_output_slots | IntegerNumberV16 | optional,
  # ||| How this tool's payload reaches the step.  Absent means "inherit", the
  # ||| library-wide default in `runtime.materialization.payload_staging`.
  payload_staging | ConfigPayloadStagingV16 | optional,
  # ||| Per-field runtime overrides. Absent keeps preset/registry values.
  runtime | ToolRuntimeOverrideV16 | optional,
}
in

let _EnumV16 = EnumV16 in
let _IntegerNumberV16 = IntegerNumberV16 in
let _PositiveIntegerV16 = PositiveIntegerV16 in
let _NullableCountV16 = NullableCountV16 in
let _NonNegativeIntegerV16 = NonNegativeIntegerV16 in
let _NonEmptyStringV16 = NonEmptyStringV16 in
let _StartsWithV16 = StartsWithV16 in
let _PathTemplatePlaceholderV16 = PathTemplatePlaceholderV16 in
let _RegexCaptureV16 = RegexCaptureV16 in
let _TemplateStringBodyV16 = TemplateStringBodyV16 in
let _TemplateStringV16 = TemplateStringV16 in
let _RenameReplacementV16 = RenameReplacementV16 in
let _PathV16 = PathV16 in
let _SanitizeNamesConfigV16 = SanitizeNamesConfigV16 in
let _OutputSaveConfigV16 = OutputSaveConfigV16 in
let _ExactVersionSpecV16 = ExactVersionSpecV16 in
let _ConfigVersionSpecV16 = ConfigVersionSpecV16 in
let _VersionSpecV16 = VersionSpecV16 in
let _PayloadStagingV16 = PayloadStagingV16 in
let _ConfigPayloadStagingV16 = ConfigPayloadStagingV16 in
let _ToolRecheckSpellingV16 = ToolRecheckSpellingV16 in
let _ToolRecheckV16 = ToolRecheckV16 in
let _ToolRuntimeOverrideV16 = ToolRuntimeOverrideV16 in
let _ToolRequirementV16 = ToolRequirementV16 in
{
  EnumV16 = _EnumV16,
  IntegerNumberV16 = _IntegerNumberV16,
  PositiveIntegerV16 = _PositiveIntegerV16,
  NullableCountV16 = _NullableCountV16,
  NonNegativeIntegerV16 = _NonNegativeIntegerV16,
  NonEmptyStringV16 = _NonEmptyStringV16,
  StartsWithV16 = _StartsWithV16,
  PathTemplatePlaceholderV16 = _PathTemplatePlaceholderV16,
  RegexCaptureV16 = _RegexCaptureV16,
  TemplateStringBodyV16 = _TemplateStringBodyV16,
  TemplateStringV16 = _TemplateStringV16,
  RenameReplacementV16 = _RenameReplacementV16,
  PathV16 = _PathV16,
  SanitizeNamesConfigV16 = _SanitizeNamesConfigV16,
  OutputSaveConfigV16 = _OutputSaveConfigV16,
  ExactVersionSpecV16 = _ExactVersionSpecV16,
  ConfigVersionSpecV16 = _ConfigVersionSpecV16,
  VersionSpecV16 = _VersionSpecV16,
  PayloadStagingV16 = _PayloadStagingV16,
  ConfigPayloadStagingV16 = _ConfigPayloadStagingV16,
  ToolRecheckSpellingV16 = _ToolRecheckSpellingV16,
  ToolRecheckV16 = _ToolRecheckV16,
  ToolRuntimeOverrideV16 = _ToolRuntimeOverrideV16,
  ToolRequirementV16 = _ToolRequirementV16,
}

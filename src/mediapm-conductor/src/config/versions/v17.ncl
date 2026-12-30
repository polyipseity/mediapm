# ||| Schema version 17 — Unified conductor config document (v17).
# |||
# ||| V17 renames `runtime.paths.conductor_schemas_dir` to
# ||| `runtime.paths.conductor_schemas_dir`. Migration preserves explicit
# ||| values verbatim and leaves omitted keys omitted.
# |||
# ||| V16 renamed `runtime.conductor.step_outputs.save` to
# ||| `runtime.conductor.step_outputs.enabled`.
# |||
# ||| This is the self-contained v17 schema contract. It defines the shared
# ||| primitives, per-type contracts, migration helpers/edges, and exports the
# ||| aggregate surface consumed by mod.ncl and Rust contract application.
# |||
# ||| STRICT VERSION SEPARATION: this file is fully self-contained in its
# ||| version role. No cross-version imports. `mod.ncl` is the only
# ||| cross-version file and holds only the registry.

# V13 shared primitives/helpers for conductor Nickel config.
#
# Common helpers and contracts used by the v13 per-type modules.


# ||| Non-empty string contract.
# ||| A non-empty string, with a diagnostic that survives migration.
# |||
# ||| The migration wrapper rebuilds the document, so a rejected value no longer
# ||| carries the span it was written at; a `from_predicate` failure would print
# ||| the value alone with no field name. The custom contract states the reason
# ||| itself, and the record contract around it names the field.
let NonEmptyStringV6 =
  std.contract.custom (fun label value =>
    if !std.is_string value then
      'Error { message = "must be a string, not %{std.to_string value}" }
    else if value == "" then
      'Error { message = "must not be empty" }
    else
      'Ok value
  )
in

# ||| Removes a field when the record has one, and leaves it alone otherwise.
# |||
# ||| `std.record.remove` requires the field to exist, and a document is free to
# ||| omit `tools` entirely.
let drop_field = fun field record =>
  if std.record.has_field field record then std.record.remove field record else record
in

# ||| Integer-valued number (not float); defined as a predicate because Nickel
# ||| `std.number` contracts coerce — we want to reject non‑integer values.
let IntegerNumberV6 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value
  )
in

# ||| Nullable count contract: `null` means "unlimited" or "inherit".
let NullableCountV6 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 1
  ),
]
in

# ||| The CAS stores the sample denominator as `u32`. A larger integer would
# ||| be clamped on the Rust side and silently change the configured rate.
let SampleDenominatorV6 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value <= 4294967295
  )
in

# ||| Retry count contract: a non-negative integer, `null` meaning "inherit".
let NullableRetriesV6 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 0
  ),
]
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV9 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 0
  ),
]
in

# ||| Step-output policy for the conductor's own outputs directory.
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell out
# ||| a policy it agrees with.
let StepOutputPolicyV9 = {
  save | Bool | optional,
  retention_seconds | NullableRetentionSecondsV9 | optional,
}
in

# ||| Step-output policy for the conductor's own outputs directory (v16).
# |||
# ||| `enabled` is boolean save enablement (not `SaveMode`): `true` writes
# ||| captured step outputs, `false` disables writing. An absent field keeps the
# ||| documented default (`enabled` true, seven days of retention).
let StepOutputPolicyV16 = {
  enabled | Bool | optional,
  retention_seconds | NullableRetentionSecondsV9 | optional,
}
in


# ||| Template-string contract for fields Rust parses as `${...}` templates.
# |||
# ||| A reference cannot be resolved here (the step or hash it names is not
# ||| part of this document's world), so the contract checks shape only: every
# ||| `${` closes, no expression is empty, a `step_output` reference uses the
# ||| bracket form with both names, and every expression names a known
# ||| reference root. `validate_template` in Rust enforces the same rules on
# ||| the same fields at load, so a document that passes here is one it can
# ||| parse.
# |||
# ||| The scan state is an array, not a record: `&` refuses to overwrite a
# ||| field with a different value, so a record could not carry a changing
# ||| count. `[stack, in_quote, backslash, pending_dollar, error]`.
let count_template_char = fun stack => fun ch => fun quoted =>
  if stack == [] then
    stack
  else if quoted || std.string.trim ch != "" then
    [ std.array.first stack + 1 ] @ std.array.drop_first stack
  else
    stack
in

# ||| Prefix test that is total for the empty string: `std.string.split`
# ||| returns no piece at all when the prefix is the whole string, so a
# ||| `first`-based test would crash on an expression that starts with `${`.
let starts_with = fun prefix s =>
  std.string.length s >= std.string.length prefix
  && std.string.substring 0 (std.string.length prefix) s == prefix
in

# ||| Index just past the `"]` that closes one bracket key starting at index
# ||| 0 of `text` (the text right after the opening `["`), or -1 when the key
# ||| is not closed by an immediate quote-bracket pair.
# |||
# ||| Mirrors the Rust parsers: a quote always ends the key and the next
# ||| character must be `]`, so no escape can hide a quote inside it. An empty
# ||| key is refused too.
let bracket_key_end = fun text =>
  let quote = (std.string.find "\"" text).index in
  if quote <= 0 then
    -1
  else if quote + 1 >= std.string.length text then
    -1
  else if std.string.substring (quote + 1) (quote + 2) text != "]" then
    -1
  else
    quote + 2
in

# ||| Validates the shape of one `${...}` expression without resolving it.
# |||
# ||| Allowed roots are the reference forms the engine defines:
# ||| `step_output[...]`, `external_data.`, `env.`, `inputs.`, `context.`, and
# ||| the `*` unpack token. A `step_output` expression must carry a non-empty
# ||| step id and output name in brackets; a ternary or selector suffix after
# ||| them is left to Rust's parser.
let valid_expression_shape = fun expression =>
  let trimmed = std.string.trim expression in
  if starts_with "step_output" trimmed then
    let tail = std.string.substring 11 (std.string.length trimmed) trimmed in
    if !(starts_with "[\"" tail) then
      false
    else
      let after_id = std.string.substring 2 (std.string.length tail) tail in
      let id_end = bracket_key_end after_id in
      if id_end < 0 then
        false
      else
        let after_id_close =
          if id_end >= std.string.length after_id then
            ""
          else
            std.string.substring id_end (std.string.length after_id) after_id
        in
        if !(starts_with "[\"" after_id_close) then
          false
        else
          let after_out =
            std.string.substring 2 (std.string.length after_id_close) after_id_close
          in
          let out_end = bracket_key_end after_out in
          if out_end < 0 then
            false
          else
            let rest =
              if out_end >= std.string.length after_out then
                ""
              else
                std.string.substring out_end (std.string.length after_out) after_out
            in
            let trimmed_rest = std.string.trim rest in
            trimmed_rest == ""
            || starts_with ":" trimmed_rest
            || starts_with "?" trimmed_rest
  else
    starts_with "context." trimmed
    || starts_with "external_data." trimmed
    || starts_with "env." trimmed
    || starts_with "inputs." trimmed
    || starts_with "*" trimmed
in

# ||| The text of one expression with quoted spans and parenthesized selector
# ||| arguments removed, i.e. the part where a reference root can appear.
let template_reference_text = fun text =>
  let final =
    std.array.fold_left
      (fun state => fun ch =>
        let is_quoted = state.quoted in
        let is_backslash = state.backslash in
        let paren_depth = state.depth in
        let buffer = state.text in
        if is_backslash then
          { text = if is_quoted || paren_depth > 0 then buffer else buffer ++ ch, quoted = is_quoted, backslash = false, depth = paren_depth }
        else if ch == "\\" then
          { text = buffer, quoted = is_quoted, backslash = true, depth = paren_depth }
        else if is_quoted then
          if ch == "\"" then
            { text = buffer, quoted = false, backslash = false, depth = paren_depth }
          else
            { text = buffer, quoted = true, backslash = false, depth = paren_depth }
        else if ch == "\"" then
          { text = buffer, quoted = true, backslash = false, depth = paren_depth }
        else if ch == "(" then
          { text = buffer, quoted = false, backslash = false, depth = paren_depth + 1 }
        else if ch == ")" then
          { text = buffer, quoted = false, backslash = false, depth = if paren_depth > 0 then paren_depth - 1 else 0 }
        else if paren_depth > 0 then
          { text = buffer, quoted = false, backslash = false, depth = paren_depth }
        else
          { text = buffer ++ ch, quoted = false, backslash = false, depth = paren_depth })
      { text = "", quoted = false, backslash = false, depth = 0 }
      (std.string.characters text)
  in
  final.text
in

# ||| Splits one template string into alternating literal and expression
# ||| texts: `[literal, expression, literal, ..., literal]`.
# |||
# ||| The walk is sequential, so quote, backslash and brace state belongs to
# ||| the expression being read: a `${` inside a quoted literal is text, and a
# ||| quote in literal text outside any expression is an ordinary character.
# ||| `\${` is the engine's escape for a literal `${`, so an escaped marker
# ||| stays in the literal text (a doubled backslash before the marker is
# ||| treated as an escape too, conservatively). An unclosed expression is
# ||| left as written, folded into the final literal.
let split_template_expressions = fun text =>
  let final =
    std.array.fold_left
      (fun state => fun ch =>
        let in_expr = state.in_expression in
        let is_quoted = state.quoted in
        let is_backslash = state.backslash in
        let brace_depth = state.depth in
        let literal_text = state.literal in
        let expression_text = state.expression in
        if !in_expr then
          if state.dollar && ch == "{" && !state.escaped_dollar then
            { pieces = state.pieces, literal = std.string.substring 0 (std.string.length literal_text - 1) literal_text, expression = "", in_expression = true, quoted = false, backslash = false, depth = 1, dollar = false, escaped_dollar = false, last_backslash = false }
          else
            { pieces = state.pieces, literal = literal_text ++ ch, expression = expression_text, in_expression = false, quoted = false, backslash = false, depth = 0, dollar = ch == "$", escaped_dollar = ch == "$" && state.last_backslash, last_backslash = ch == "\\" }
        else if is_backslash then
          { pieces = state.pieces, literal = literal_text, expression = expression_text ++ ch, in_expression = true, quoted = is_quoted, backslash = false, depth = brace_depth, dollar = false, escaped_dollar = false, last_backslash = false }
        else if ch == "\\" then
          { pieces = state.pieces, literal = literal_text, expression = expression_text ++ ch, in_expression = true, quoted = is_quoted, backslash = true, depth = brace_depth, dollar = false, escaped_dollar = false, last_backslash = false }
        else if is_quoted then
          if ch == "\"" then
            { pieces = state.pieces, literal = literal_text, expression = expression_text ++ ch, in_expression = true, quoted = false, backslash = false, depth = brace_depth, dollar = false, escaped_dollar = false, last_backslash = false }
          else
            { pieces = state.pieces, literal = literal_text, expression = expression_text ++ ch, in_expression = true, quoted = true, backslash = false, depth = brace_depth, dollar = false, escaped_dollar = false, last_backslash = false }
        else if ch == "\"" then
          { pieces = state.pieces, literal = literal_text, expression = expression_text ++ ch, in_expression = true, quoted = true, backslash = false, depth = brace_depth, dollar = false, escaped_dollar = false, last_backslash = false }
        else if ch == "{" then
          { pieces = state.pieces, literal = literal_text, expression = expression_text ++ ch, in_expression = true, quoted = false, backslash = false, depth = brace_depth + 1, dollar = false, escaped_dollar = false, last_backslash = false }
        else if ch == "}" then
          if brace_depth == 1 then
            { pieces = state.pieces @ [literal_text, expression_text], literal = "", expression = "", in_expression = false, quoted = false, backslash = false, depth = 0, dollar = false, escaped_dollar = false, last_backslash = false }
          else
            { pieces = state.pieces, literal = literal_text, expression = expression_text ++ ch, in_expression = true, quoted = false, backslash = false, depth = brace_depth - 1, dollar = false, escaped_dollar = false, last_backslash = false }
        else
          { pieces = state.pieces, literal = literal_text, expression = expression_text ++ ch, in_expression = true, quoted = is_quoted, backslash = false, depth = brace_depth, dollar = false, escaped_dollar = false, last_backslash = false })
      { pieces = [], literal = "", expression = "", in_expression = false, quoted = false, backslash = false, depth = 0, dollar = false, escaped_dollar = false, last_backslash = false }
      (std.string.characters text)
  in
  if final.in_expression then
    final.pieces @ [final.literal ++ "${" ++ final.expression]
  else
    final.pieces @ [final.literal]
in

let TemplateStringV10 =
  std.contract.custom (fun _label value =>
    if !std.is_string value then
      'Error { message = "must be a template string, not %{std.to_string (std.typeof value)}" }
    else
      # ||| `\${` is the engine's escape for a literal `${`, so escaped markers
      # ||| are neutralized first, exactly as Rust's `validate_template` does: a
      # ||| literal is neither a dotted reference nor an opened expression.
      let scanned_value =
        std.string.replace "\\${" "__mediapm_escaped_template_marker__" value
      in
      # ||| Pieces alternate literal and expression text, starting and ending
      # ||| with a literal, so only the expressions are inspected. A `${`
      # ||| inside a quoted literal stays in its expression's text, so a
      # ||| comparison string is never mistaken for an opened expression, and
      # ||| `He said "hi` or a literal `step_output.txt` stays valid.
      let expression_check =
        std.array.fold_left
          (fun acc => fun piece =>
            let checking = std.array.at 0 acc in
            let error = std.array.at 1 acc in
            if error != null || !checking then
              [ !checking, error ]
            else if (std.string.find "step_output\\." (template_reference_text piece)).index >= 0 then
              [ false, "step_output references use the bracket form: ${step_output[\"<step_id>\"][\"<output>\"]}" ]
            else if valid_expression_shape piece then
              [ false, null ]
            else
              [ false, "unsupported template expression '${%{std.string.trim piece}}'" ])
          [ false, null ]
          (split_template_expressions scanned_value)
      in
      let scanned =
        std.array.fold_left
          (fun state => fun ch =>
            let stack = (std.array.at 0 state) in
            let in_quote = (std.array.at 1 state) in
            let backslash = (std.array.at 2 state) in
            let pending_dollar = (std.array.at 3 state) in
            let error = (std.array.at 4 state) in
            if error != null then
              state
            # ||| Quote and brace state applies only inside an open `${...}`:
            # ||| a quote in literal text is just a character.
            else if stack == [] then
              if pending_dollar && ch == "{" then
                [ [0] @ stack, false, false, false, error ]
              else if ch == "$" then
                [ stack, false, false, true, error ]
              else
                [ stack, false, false, false, error ]
            else if backslash then
              [ count_template_char stack ch in_quote, in_quote, false, false, error ]
            else if ch == "\\" then
              [ count_template_char stack ch in_quote, in_quote, true, false, error ]
            else if in_quote then
              if ch == "\"" then
                [ count_template_char stack ch true, false, false, false, error ]
              else
                [ count_template_char stack ch true, true, false, false, error ]
            else if ch == "\"" then
              [ count_template_char stack ch false, true, false, false, error ]
            else if ch == "{" then
              [ [0] @ stack, false, false, false, error ]
            else if ch == "}" then
              if std.array.first stack == 0 then
                [ stack, false, false, false, "empty '${}' template expression" ]
              else
                [ std.array.drop_first stack, false, false, false, error ]
            else
              [ count_template_char stack ch false, false, false, false, error ])
          [ [], false, false, false, null ]
          (std.string.characters scanned_value)
      in
      if (std.array.at 1 expression_check) != null then
        'Error { message = (std.array.at 1 expression_check) }
      else if (std.array.at 4 scanned) != null then
        'Error { message = (std.array.at 4 scanned) }
      else if (std.array.at 0 scanned) != [] then
        'Error { message = "unclosed '${' template expression" }
      else if (std.array.at 1 scanned) then
        'Error { message = "unterminated quoted name in template expression" }
      else
        'Ok value
  )
in

# ||| Payload staging strategy: how a step obtains the payload it executes from.
# ||| `in_place` runs the command under the provisioned payload directory,
# ||| `hard_link` links that tree into the step sandbox, and `copy` writes a
# ||| copy of the content map into the sandbox.
# |||
# ||| This is the set the document-level default is drawn from: a default has
# ||| nothing to inherit from, so the contract keeps `inherit` out of it.
let PayloadStagingV6 =
  std.contract.any_of [
    std.contract.from_predicate (fun value => value == "in_place"),
    std.contract.from_predicate (fun value => value == "hard_link"),
    std.contract.from_predicate (fun value => value == "copy"),
  ]
in

# ||| A tool's staging choice: a strategy, or `inherit` for the document's
# ||| default.
# |||
# ||| Absent means `inherit`, and the runtime resolves the choice against
# ||| `ConductorRuntimeConfigV13.conductor.provisioned_tool_payload_staging` before any
# ||| step runs, so `inherit` never reaches an executor.
let ConfigPayloadStagingV6 =
  std.contract.any_of [
    std.contract.from_predicate (fun value => value == "inherit"),
    PayloadStagingV6,
  ]
in

# ||| Shared save-mode contract (v11): a boolean, or `"full"`.
# |||
# ||| Used by output-capture save, output policy, and external-data save.
# ||| A boolean is the ordinary persistence decision (`false` keeps the bytes
# ||| only while their producer is reachable, `true` retains them); `"full"`
# ||| additionally forbids storing the object as a delta. The legacy
# ||| `"false"`/`"true"` strings are no longer accepted here: the v10 → v11
# ||| migration rewrites them, so a document that still spells one is rejected
# ||| rather than silently reinterpreted.
let SaveModeV11 =
  std.contract.any_of [
    Bool,
    std.contract.from_predicate (fun value => value == "full"),
  ]
in

# ||| Output capture specification (v11): `save` takes the boolean form.
let OutputCaptureSpecV11 = {
  name | NonEmptyStringV6,
  capture | NonEmptyStringV6,
  save | SaveModeV11 | optional,
  allow_empty | Bool | optional,
}
in

# ||| Input binding: a single string or an array of strings.
# ||| Used in default_inputs to support both scalar and list defaults.
let InputBindingV6 =
  std.contract.any_of [
    TemplateStringV10,
    Array TemplateStringV10,
  ]
in

# --- runtime ---


# ||| Verify-on-read trigger parameters shared by the conductor and mediapm.
# |||
# ||| The policy is `false` (every strategy off), `true` (the defaults), or an
# ||| object naming strategies. Each strategy accepts a boolean or an object;
# ||| `always` and `modified` take no parameters, so their object form must be
# ||| empty. An unknown strategy name fails the contract.
let ParameterlessVerifyStrategyV12 =
  std.contract.any_of [
    Bool,
    std.contract.from_predicate (fun value =>
      std.is_record value && std.record.length value == 0
    ),
  ]
in

# ||| Sample denominator: a whole number at least 1 that the CAS can hold.
let VerifySampleDenominatorV12 =
  std.contract.from_predicate (fun value =>
    std.is_number value
      && value == std.number.floor value
      && value >= 1
      && value <= 4294967295
  )
in

# ||| Sample strategy: a boolean, or `{ denominator }`.
let SampleVerifyStrategyV12 =
  std.contract.any_of [
    Bool,
    { denominator | VerifySampleDenominatorV12 },
  ]
in

# ||| Stale timeout: a whole number of seconds at least 1.
let StaleVerifyTimeoutV12 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 1
  )
in

# ||| Stale strategy: a boolean, or `{ timeout_seconds }`.
let StaleVerifyStrategyV12 =
  std.contract.any_of [
    Bool,
    { timeout_seconds | StaleVerifyTimeoutV12 },
  ]
in

# ||| Verify-on-read policy object. Every strategy is optional: a partial
# ||| object keeps the defaults of the strategies it omits.
let VerifyOnReadConfigV12 = {
  always | ParameterlessVerifyStrategyV12 | optional,
  modified | ParameterlessVerifyStrategyV12 | optional,
  sample | SampleVerifyStrategyV12 | optional,
  stale | StaleVerifyStrategyV12 | optional,
}
in

# ||| A verify-on-read policy value: `false`, `true`, or the strategy object.
let VerifyOnReadValueV12 =
  std.contract.any_of [
    Bool,
    VerifyOnReadConfigV12,
  ]
in

# ||| Platform-specific inherited environment variable names.
# ||| Keys are closed to the three supported platforms (S-A5).
let PlatformInheritedEnvVarsV6 = {
  windows | Array NonEmptyStringV6 | optional,
  linux | Array NonEmptyStringV6 | optional,
  macos | Array NonEmptyStringV6 | optional,
}
in

# ||| Conductor platform environment configuration (nested under `environment`).
let RuntimePlatformEnvConfigV6 = {
  platform_inherited_env_vars | PlatformInheritedEnvVarsV6 | optional,
}
in

# ||| Conductor-owned secret policy: booleans only, never secret material.
# ||| Both fields default to true; a partial record leaves the unstated one true.
let InstanceKeySecretConfigV6 = {
  use_secret | std.contract.from_predicate (fun value => std.is_bool value) | optional,
  require_generated_format | std.contract.from_predicate (fun value => std.is_bool value) | optional,
}
in

# ||| Conductor-owned runtime settings (v13 historical shape, kept for migration).
let RuntimeConductorConfigV13 = {
  provisioned_tool_payload_staging | PayloadStagingV6 | optional,
}
in

# ||| Path settings shared by conductor consumers (v13 historical shape).
let RuntimePathsConfigV13 = {
  step_outputs | String | optional,
  conductor_config | String | optional,
  conductor_generated_config | String | optional,
  conductor_state_config | String | optional,
  conductor_schema_dir | String | optional,
  env_file | String | optional,
  env_generated_file | String | optional,
}
in

# ||| Lifecycle timings shared by conductor consumers.
let RuntimeLifecycleConfigV12 = {
  instance_ttl_seconds | IntegerNumberV6 | optional,
  conductor_maintenance_interval_seconds | IntegerNumberV6 | optional,
  cas_maintenance_interval_seconds | IntegerNumberV6 | optional,
  provisioned_tool_ttl_seconds | IntegerNumberV6 | optional,
  cas_reconstructed_cache_ttl_seconds | IntegerNumberV6 | optional,
}
in

# ||| CAS read-verification settings shared by conductor consumers.
let RuntimeCasConfigV12 = {
  verify_on_read | VerifyOnReadValueV12 | optional,
}
in

# ||| Historical v12 runtime config (referenced by legacy contract aliases).
let RuntimeMaterializationConfigV12 = {
  payload_staging | PayloadStagingV6 | optional,
}
in

let RuntimePathsConfigV12 = {
  step_outputs | String | optional,
}
in

let ConductorRuntimeConfigV12 = {
  environment | RuntimePlatformEnvConfigV6 | optional,
  materialization | RuntimeMaterializationConfigV12 | optional,
  paths | RuntimePathsConfigV12 | optional,
  lifecycle | RuntimeLifecycleConfigV12 | optional,
  cas | RuntimeCasConfigV12 | optional,
  step_outputs | StepOutputPolicyV9 | optional,
  instance_key_secret | InstanceKeySecretConfigV6 | optional,
}
in

# ||| Runtime configuration for the conductor itself (v13 historical shape).
let ConductorRuntimeConfigV13 = {
  environment | RuntimePlatformEnvConfigV6 | optional,
  conductor | RuntimeConductorConfigV13 | optional,
  paths | RuntimePathsConfigV13 | optional,
  lifecycle | RuntimeLifecycleConfigV12 | optional,
  cas | RuntimeCasConfigV12 | optional,
  # ||| Whether and how long captured step outputs are written. Absent means
  # ||| the documented defaults.
  step_outputs | StepOutputPolicyV9 | optional,
  instance_key_secret | InstanceKeySecretConfigV6 | optional,
}
in

# ||| Path settings for conductor context (v14).
# |||
# ||| Paths are the one gathered section. Every path key carries its owner
# ||| prefix (`cas_*` or `conductor_*`). `mediapm_dir` and all `mediapm_*`
# ||| keys are rejected in conductor context.
let RuntimePathsConfigV14 = {
  cas_store_dir | String | optional,
  conductor_cache_dir | String | optional,
  conductor_config_file | String | optional,
  conductor_dir | String | optional,
  conductor_env_example_file | String | optional,
  conductor_env_file | String | optional,
  conductor_gitignore_file | String | optional,
  conductor_provisioned_tools_dir | String | optional,
  conductor_schema_dir | String | optional,
  conductor_state_config_file | String | optional,
  conductor_step_outputs_dir | String | optional,
}
in

# ||| Path settings for conductor context (v17).
# |||
# ||| v17 renames `conductor_schema_dir` to `conductor_schemas_dir`.
let RuntimePathsConfigV17 = {
  cas_store_dir | String | optional,
  conductor_cache_dir | String | optional,
  conductor_config_file | String | optional,
  conductor_dir | String | optional,
  conductor_env_example_file | String | optional,
  conductor_env_file | String | optional,
  conductor_gitignore_file | String | optional,
  conductor_provisioned_tools_dir | String | optional,
  conductor_schemas_dir | String | optional,
  conductor_state_config_file | String | optional,
  conductor_step_outputs_dir | String | optional,
}
in

# ||| CAS-owned runtime settings (hosted in conductor schema).
let RuntimeCasConfigV14 = {
  maintenance_interval_seconds | IntegerNumberV6 | optional,
  reconstructed_cache_ttl_seconds | IntegerNumberV6 | optional,
  verify_on_read | VerifyOnReadValueV12 | optional,
}
in

# ||| Conductor-owned provisioned-tool settings.
let RuntimeConductorProvisionedToolsConfigV14 = {
  payload_staging_strategy | PayloadStagingV6 | optional,
  ttl_seconds | IntegerNumberV6 | optional,
}
in

# ||| Conductor-owned runtime settings (v14, historical through v15).
let RuntimeConductorConfigV14 = {
  environment | RuntimePlatformEnvConfigV6 | optional,
  instance_key_secret | InstanceKeySecretConfigV6 | optional,
  instance_ttl_seconds | IntegerNumberV6 | optional,
  maintenance_interval_seconds | IntegerNumberV6 | optional,
  provisioned_tools | RuntimeConductorProvisionedToolsConfigV14 | optional,
  step_outputs | StepOutputPolicyV9 | optional,
}
in

# ||| Runtime configuration for the conductor itself (v14, historical through v15).
let ConductorRuntimeConfigV14 = {
  cas | RuntimeCasConfigV14 | optional,
  conductor | RuntimeConductorConfigV14 | optional,
  paths | RuntimePathsConfigV14 | optional,
}
in

# ||| Conductor-owned runtime settings (v16): step_outputs uses `enabled`.
let RuntimeConductorConfigV16 = {
  environment | RuntimePlatformEnvConfigV6 | optional,
  instance_key_secret | InstanceKeySecretConfigV6 | optional,
  instance_ttl_seconds | IntegerNumberV6 | optional,
  maintenance_interval_seconds | IntegerNumberV6 | optional,
  provisioned_tools | RuntimeConductorProvisionedToolsConfigV14 | optional,
  step_outputs | StepOutputPolicyV16 | optional,
}
in

# ||| Runtime configuration for the conductor itself (v16).
let ConductorRuntimeConfigV16 = {
  cas | RuntimeCasConfigV14 | optional,
  conductor | RuntimeConductorConfigV16 | optional,
  paths | RuntimePathsConfigV14 | optional,
}
in

# ||| Conductor-owned runtime settings (v17): paths rename only.
let RuntimeConductorConfigV17 = RuntimeConductorConfigV16 in

# ||| Runtime configuration for the conductor itself (v17).
let ConductorRuntimeConfigV17 = {
  cas | RuntimeCasConfigV14 | optional,
  conductor | RuntimeConductorConfigV17 | optional,
  paths | RuntimePathsConfigV17 | optional,
}
in

# --- tools ---


# ||| Tool input kind contract.
let ToolInputKindV6 =
  std.contract.any_of [
    std.contract.from_predicate (fun value => value == "string"),
    std.contract.from_predicate (fun value => value == "content"),
    std.contract.from_predicate (fun value => value == "env"),
    std.contract.from_predicate (fun value => value == "string_list"),
  ]
in

# ||| One declared tool input spec.
let ToolInputSpecV6 = {
  kind | ToolInputKindV6 | optional,
  required | Bool | optional,
}
in

# ||| Tool content map entry: relative path → CAS hash or inline content.
# ||| Keys ending with `/` unpack ZIP payloads into that directory.
let ToolContentMapV6 = { _ : NonEmptyStringV6 } in

# ||| Runtime-only tool configuration (not part of tool-call identity).
# |||
# ||| Historical v6-v14 shape: v14 used `impure` (tool-kind default when
# ||| absent). V15 renames this to `pure` with inverted meaning.
let ToolRuntimeV6 = {
  content_map | ToolContentMapV6 | optional,
  impure | Bool | optional,
  inherited_env_vars | Array NonEmptyStringV6 | optional,
  max_concurrent_calls | NullableCountV6 | optional,
  max_retries | NullableRetriesV6 | optional,
  # ||| How this tool asks for its payload to be staged. Absent means
  # ||| `inherit`, which takes the document's default.
  payload_staging | ConfigPayloadStagingV6 | optional,
}
in

# ||| Runtime-only tool configuration (not part of tool-call identity).
# |||
# ||| `pure` is an explicit override: `true` forces pure, `false` forces impure,
# ||| and absence inherits the tool kind's default.
let ToolRuntimeV15 = {
  content_map | ToolContentMapV6 | optional,
  pure | Bool | optional,
  inherited_env_vars | Array NonEmptyStringV6 | optional,
  max_concurrent_calls | NullableCountV6 | optional,
  max_retries | NullableRetriesV6 | optional,
  # ||| How this tool asks for its payload to be staged. Absent means
  # ||| `inherit`, which takes the document's default.
  payload_staging | ConfigPayloadStagingV6 | optional,
}
in

# ||| Rejects a builtin tool spec field that restates the input contract.
# |||
# ||| Builtin input names, kinds, and requiredness are owned by the builtin
# ||| registry in Rust (`tools/mod.rs`), not by the document. Stating them here
# ||| would fork the contract from the registry.
let BuiltinOwnedInputContractV7 =
  std.contract.from_validator (fun _value =>
    'Error {
      message = "builtin tool input contract is owned by the builtin registry; do not declare this field on a builtin tool spec",
      notes = [
        "Remove `inputs` and `default_inputs` from builtin tool specs. The builtin registry declares the input contract.",
      ],
    }
  )
in

# ||| Builtin tool kind: identity is builtin_id (e.g. "echo@v1").
let BuiltinToolSpecV6 = {
  kind | std.contract.from_predicate (fun value => value == "builtin"),
  name | NonEmptyStringV6,
  # ||| Human-readable tool version, shown on progress rows. Absent means the
  # ||| document makes no version claim, so nothing is rendered.
  version | NonEmptyStringV6 | optional,
  builtin_id | NonEmptyStringV6,
  inputs | BuiltinOwnedInputContractV7 | optional,
  default_inputs | BuiltinOwnedInputContractV7 | optional,
  outputs | { _ : OutputCaptureSpecV11 } | optional,
  runtime | ToolRuntimeV6 | optional,
}
in

# ||| Executable tool kind: external command with environment and exit-code policy.
let ExecutableToolSpecV6 = {
  kind | std.contract.from_predicate (fun value => value == "executable"),
  name | NonEmptyStringV6,
  # ||| Human-readable tool version, shown on progress rows. Absent means the
  # ||| document makes no version claim, so nothing is rendered.
  version | NonEmptyStringV6 | optional,
  command | Array TemplateStringV10,
  env_vars | { _ : String } | optional,
  success_codes | Array IntegerNumberV6 | optional,
  inputs | { _ : ToolInputSpecV6 } | optional,
  default_inputs | { _ : InputBindingV6 } | optional,
  outputs | { _ : OutputCaptureSpecV11 } | optional,
  runtime | ToolRuntimeV6 | optional,
}
in

# ||| One tool definition (tagged union by kind).
let ToolSpecV6 = std.contract.any_of [BuiltinToolSpecV6, ExecutableToolSpecV6] in

# ||| Builtin tool kind (v15): runtime uses `pure` instead of `impure`.
let BuiltinToolSpecV15 = {
  kind | std.contract.from_predicate (fun value => value == "builtin"),
  name | NonEmptyStringV6,
  # ||| Human-readable tool version, shown on progress rows. Absent means the
  # ||| document makes no version claim, so nothing is rendered.
  version | NonEmptyStringV6 | optional,
  builtin_id | NonEmptyStringV6,
  inputs | BuiltinOwnedInputContractV7 | optional,
  default_inputs | BuiltinOwnedInputContractV7 | optional,
  outputs | { _ : OutputCaptureSpecV11 } | optional,
  runtime | ToolRuntimeV15 | optional,
}
in

# ||| Executable tool kind (v15): runtime uses `pure` instead of `impure`.
let ExecutableToolSpecV15 = {
  kind | std.contract.from_predicate (fun value => value == "executable"),
  name | NonEmptyStringV6,
  # ||| Human-readable tool version, shown on progress rows. Absent means the
  # ||| document makes no version claim, so nothing is rendered.
  version | NonEmptyStringV6 | optional,
  command | Array TemplateStringV10,
  env_vars | { _ : String } | optional,
  success_codes | Array IntegerNumberV6 | optional,
  inputs | { _ : ToolInputSpecV6 } | optional,
  default_inputs | { _ : InputBindingV6 } | optional,
  outputs | { _ : OutputCaptureSpecV11 } | optional,
  runtime | ToolRuntimeV15 | optional,
}
in

# ||| One tool definition (tagged union by kind, v15).
let ToolSpecV15 = std.contract.any_of [BuiltinToolSpecV15, ExecutableToolSpecV15] in

# ||| Rejects a builtin tool spec that declares `env_vars`, with a message
# ||| naming the tool's dictionary key and the field.
# |||
# ||| A builtin has no literal environment surface, so a non-empty
# ||| `tool_configs.<tool>.env_vars` entry or a tools-side
# ||| `tools.<tool>.env_vars` declaration cannot take effect: the v1-to-v2
# ||| migration carries both surfaces onto the tool spec (v2.ncl) and this
# ||| validator fails the load here instead of letting either be dropped in
# ||| silence.
# ||| It runs over the `tools` dictionary before the closed record contract,
# ||| so the message can quote the tool's key where the record contract's
# ||| `any_of` failure cannot (a migrated record has no source span to name
# ||| it from). `std.contract.from_validator` rather than `from_predicate`
# ||| because only a validator customises the error text (nickel-lang-core
# ||| 0.18.0, `stdlib/std.ncl`).
let RejectBuiltinEnvVarsV6 =
  std.contract.from_validator (fun tools =>
    if std.typeof tools != 'Record then
      # Not a dictionary: the contract below reports the shape failure.
      'Ok
    else
      std.array.fold_left
        (fun acc =>
          fun key =>
            if acc != 'Ok then
              acc
            else
              let spec = tools."%{key}" in
              if std.typeof spec == 'Record
                 && std.record.has_field "kind" spec
                 && spec.kind == "builtin"
                 && std.record.has_field "env_vars" spec
              then
                'Error {
                  message = "tool `%{key}` is a builtin and declares `env_vars`",
                  notes = [
                    "A builtin has no literal environment surface: remove `env_vars` from this tool's configuration, or make the tool executable.",
                  ],
                }
              else
                'Ok)
        'Ok
        (std.record.fields tools))
in

# --- workflows ---


# ||| What a step may override about its tool's runtime. Impurity and the
# ||| concurrency cap are absent on purpose: the closed record is what makes
# ||| stating them a load error.
let StepRuntimeV6 = {
  max_retries | NullableRetriesV6 | optional,
}
in

# ||| One workflow step (references one tool).
let WorkflowStepSpecV7 = {
  id | NonEmptyStringV6,
  tool | NonEmptyStringV6,
  inputs | { _ : InputBindingV6 } | optional,
  outputs | { _ : OutputCaptureSpecV11 } | optional,
  runtime | StepRuntimeV6 | optional,
  depends_on | Array NonEmptyStringV6 | optional,
}
in

# ||| One workflow definition (ordered steps DAG).
# |||
# ||| Historical v6-v14 shape: v14 allowed workflow-level `impure` (optional,
# ||| never read by runtime). V15 drops the field.
let WorkflowSpecV6 = {
  name | NonEmptyStringV6,
  display_name | NonEmptyStringV6 | optional,
  description | NonEmptyStringV6 | optional,
  impure | Bool | optional,
  steps | Array WorkflowStepSpecV7 | optional,
}
in

# ||| One workflow definition (ordered steps DAG, v15).
# |||
# ||| Workflow-level impurity is removed; execution purity is derived from the
# ||| resolved tool runtime.
let WorkflowSpecV15 = {
  name | NonEmptyStringV6,
  display_name | NonEmptyStringV6 | optional,
  description | NonEmptyStringV6 | optional,
  steps | Array WorkflowStepSpecV7 | optional,
}
in

# ||| External data content reference: a CAS-addressed blob with
# ||| metadata describing how to persist it.
let ExternalContentRefV6 = {
  hash | NonEmptyStringV6 | optional,
  description | String | optional,
  save | SaveModeV11 | optional,
}
in

# --- document ---


# ||| Version marker for schema v12 (historical contract alias).
let VersionTwelveV12 = std.contract.from_predicate (fun value => value == 12) in

# ||| Version marker for schema v13 (historical, kept for v13 document/migration).
let VersionThirteenV13 = std.contract.from_predicate (fun value => value == 13) in

# ||| Version marker for schema v14 (historical, kept for v14 document/migration).
let VersionFourteenV14 = std.contract.from_predicate (fun value => value == 14) in

# ||| Version marker for this schema.
let VersionFifteenV15 = std.contract.from_predicate (fun value => value == 15) in

# ||| Top-level persisted Nickel document envelope for schema version 11.
# ||| Closed record: unknown top-level fields are rejected (S-A1).
let NickelDocumentV6 = {
  version | VersionTwelveV12,
  tools | std.contract.Sequence [RejectBuiltinEnvVarsV6, { _ : ToolSpecV6 }] | optional,
  workflows | Array WorkflowSpecV6 | optional,
  external_data | { _ : ExternalContentRefV6 } | optional,
  runtime | ConductorRuntimeConfigV12 | optional,
}
in

let NickelDocumentV12 = NickelDocumentV6 in

# ||| Top-level persisted Nickel document envelope for schema version 13.
# ||| Closed record: unknown top-level fields are rejected (S-A1).
let NickelDocumentV13 = {
  version | VersionThirteenV13,
  tools | std.contract.Sequence [RejectBuiltinEnvVarsV6, { _ : ToolSpecV6 }] | optional,
  workflows | Array WorkflowSpecV6 | optional,
  external_data | { _ : ExternalContentRefV6 } | optional,
  runtime | ConductorRuntimeConfigV13 | optional,
}
in

# ||| Top-level persisted Nickel document envelope for schema version 14.
# ||| Closed record: unknown top-level fields are rejected.
let NickelDocumentV14 = {
  external_data | { _ : ExternalContentRefV6 } | optional,
  runtime | ConductorRuntimeConfigV14 | optional,
  tools | std.contract.Sequence [RejectBuiltinEnvVarsV6, { _ : ToolSpecV6 }] | optional,
  version | VersionFourteenV14,
  workflows | Array WorkflowSpecV6 | optional,
}
in

# ||| Top-level persisted Nickel document envelope for schema version 15.
# ||| Closed record: unknown top-level fields are rejected.
let NickelDocumentV15 = {
  external_data | { _ : ExternalContentRefV6 } | optional,
  runtime | ConductorRuntimeConfigV14 | optional,
  tools | std.contract.Sequence [RejectBuiltinEnvVarsV6, { _ : ToolSpecV15 }] | optional,
  version | VersionFifteenV15,
  workflows | Array WorkflowSpecV15 | optional,
}
in

# ||| Version marker for schema v16.
let VersionSixteenV16 = std.contract.from_predicate (fun value => value == 16) in

# ||| Top-level persisted Nickel document envelope for schema version 16.
# ||| Closed record: unknown top-level fields are rejected.
let NickelDocumentV16 = {
  external_data | { _ : ExternalContentRefV6 } | optional,
  runtime | ConductorRuntimeConfigV16 | optional,
  tools | std.contract.Sequence [RejectBuiltinEnvVarsV6, { _ : ToolSpecV15 }] | optional,
  version | VersionSixteenV16,
  workflows | Array WorkflowSpecV15 | optional,
}
in

# ||| Version marker for schema v17.
let VersionSeventeenV17 = std.contract.from_predicate (fun value => value == 17) in

# ||| Top-level persisted Nickel document envelope for schema version 17.
# ||| Closed record: unknown top-level fields are rejected.
let NickelDocumentV17 = {
  external_data | { _ : ExternalContentRefV6 } | optional,
  runtime | ConductorRuntimeConfigV17 | optional,
  tools | std.contract.Sequence [RejectBuiltinEnvVarsV6, { _ : ToolSpecV15 }] | optional,
  version | VersionSeventeenV17,
  workflows | Array WorkflowSpecV15 | optional,
}
in

# --- migrations and export ---

let split_capture_token = fun token =>
  let parts = std.string.split ":" token in
  if std.array.length parts <= 1 then
    { prefix = token, remainder = "" }
  else
    {
      prefix = std.array.first parts,
      remainder = std.string.join ":" (std.array.drop_first parts),
    }
in

# ||| Migrates one v4 output capture spec to v5.
# |||
# ||| `folder`/`folder_regex` become `folder_flat`/`folder_flat_regex` when
# ||| `include_topmost_folder` is explicitly `false`; `true` or absent keeps the
# ||| original kind. The boolean is always dropped.
let migrate_output_capture_spec_v4_to_v5 = fun spec =>
  let include_topmost =
    if std.record.has_field "include_topmost_folder" spec then
      spec.include_topmost_folder
    else
      true
  in
  let capture = spec.capture in
  let parts = split_capture_token capture in
  let capture_v5 =
    if parts.prefix == "folder" && include_topmost == false then
      "folder_flat:%{parts.remainder}"
    else if parts.prefix == "folder_regex" && include_topmost == false then
      "folder_flat_regex:%{parts.remainder}"
    else
      capture
  in
  (drop_field "include_topmost_folder" (drop_field "capture" spec))
  & { capture = capture_v5 }
in

# ||| Migrates a map of output capture specs from v4 to v5.
let migrate_output_capture_specs_v4_to_v5 = fun outputs =>
  outputs |> std.record.map (fun _name => fun spec => migrate_output_capture_spec_v4_to_v5 spec)
in

# ||| Migrates one v4 tool spec's output capture specs to v5.
let migrate_tool_spec_v4_to_v5 = fun spec =>
  if std.record.has_field "outputs" spec then
    (std.record.remove "outputs" spec)
    & { outputs = migrate_output_capture_specs_v4_to_v5 spec.outputs }
  else
    spec
in

# ||| Migrates one v4 workflow step's output capture specs to v5.
let migrate_workflow_step_v4_to_v5 = fun step =>
  if std.record.has_field "outputs" step then
    (std.record.remove "outputs" step)
    & { outputs = migrate_output_capture_specs_v4_to_v5 step.outputs }
  else
    step
in

# ||| Migrates one v4 workflow spec's step outputs to v5.
let migrate_workflow_v4_to_v5 = fun workflow =>
  if std.record.has_field "steps" workflow then
    (std.record.remove "steps" workflow)
    & { steps = std.array.map migrate_workflow_step_v4_to_v5 workflow.steps }
  else
    workflow
in

# ||| v4 → v5: capture layout is folded into the capture token and the
# ||| `include_topmost_folder` boolean is removed.
let migrate_v4_to_v5_fn = fun data =>
  let tools_v5 =
    if std.record.has_field "tools" data then
      data.tools |> std.record.map (fun _key => fun spec => migrate_tool_spec_v4_to_v5 spec)
    else
      {}
  in
  let workflows_v5 =
    if std.record.has_field "workflows" data then
      std.array.map migrate_workflow_v4_to_v5 data.workflows
    else
      []
  in
  let base = drop_field "tools" (drop_field "workflows" (drop_field "version" data)) in
  let with_tools =
    if std.record.has_field "tools" data then base & { tools = tools_v5 } else base
  in
  let with_workflows =
    if std.record.has_field "workflows" data then
      with_tools & { workflows = workflows_v5 }
    else
      with_tools
  in
  with_workflows & { version = 5 }
in

# ||| Migrates one v5 tool runtime to v6.
# |||
# ||| v5 represents unlimited concurrency as `max_concurrent_calls = 0`; v6
# ||| represents it as `null`. Absent stays absent so the v6 default applies.
let migrate_tool_runtime_v5_to_v6 = fun rt =>
  if std.record.has_field "max_concurrent_calls" rt then
    if rt.max_concurrent_calls == 0 then
      (drop_field "max_concurrent_calls" rt) & { max_concurrent_calls = null }
    else
      rt
  else
    rt
in

# ||| Migrates one v5 tool spec to v6 by normalizing its runtime.
let migrate_tool_spec_v5_to_v6 = fun spec =>
  if std.record.has_field "runtime" spec then
    (drop_field "runtime" spec)
    & { runtime = migrate_tool_runtime_v5_to_v6 spec.runtime }
  else
    spec
in

# ||| Removes restated builtin input contract fields from a tool spec.
# |||
# ||| Builtin input names/kinds/defaults are owned by the builtin registry; v7
# ||| documents must not restate them. Executable tool specs keep their fields.
let strip_builtin_input_contract_v6_to_v7 = fun spec =>
  if std.is_record spec && std.record.has_field "kind" spec && spec.kind == "builtin" then
    drop_field "default_inputs" (drop_field "inputs" spec)
  else
    spec
in

# ||| v6 → v7: step inputs may be string or array (InputBinding), and builtin
# ||| tool specs drop restated `inputs`/`default_inputs` (owned by the registry).
# |||
# ||| Detailed conversions of string_list bindings are handled in Rust during
# ||| load/migration per the T2 requirements.
let migrate_v6_to_v7_fn = fun data =>
  let tools_v7 =
    if std.record.has_field "tools" data then
      data.tools |> std.record.map (fun _key => fun spec => strip_builtin_input_contract_v6_to_v7 spec)
    else
      {}
  in
  let base = drop_field "tools" (drop_field "version" data) in
  let with_tools =
    if std.record.has_field "tools" data then base & { tools = tools_v7 } else base
  in
  with_tools & { version = 7 }
in

# ||| v7 → v8: drop the recorded payload root.
# |||
# ||| The directory is derived from the tools root and the conductor tool id at
# ||| use time, so keeping a host path in a machine-managed document would only
# ||| create a second source of truth that can disagree with the provisioner.
# ||| The staging choice stays: it is a decision, not a location.
let migrate_v7_to_v8_fn = fun data =>
  let strip_runtime = fun runtime => drop_field "payload_root" runtime in
  let tools_v8 =
    if std.record.has_field "tools" data then
      data.tools
      |> std.record.map (fun _key =>
        fun spec =>
          if std.record.has_field "runtime" spec then
            # ||| `spec & { runtime = … }` merges the two records recursively,
            # ||| which would carry the stripped field back in from `spec`.
            (std.record.remove "runtime" spec) & { runtime = strip_runtime spec.runtime }
          else
            spec
      )
    else
      {}
  in
  let base = drop_field "tools" (drop_field "version" data) in
  let with_tools =
    if std.record.has_field "tools" data then base & { tools = tools_v8 } else base
  in
  with_tools & { version = 8 }
in

# ||| v8 → v7: restore the schema marker. `payload_root` is optional in v7, so
# ||| a document that names none still satisfies its contract.
let migrate_v8_to_v7_fn = fun data =>
  (drop_field "version" data) & { version = 7 }
in

# ||| Length of the `step_output.` reference that starts at index 0 of
# ||| `text` (the text right after `step_output.`).
# |||
# ||| A reference ends at a top-level `?` (ternary guard), `|`
# ||| (exists-ternary branch separator), whitespace, or the end of the
# ||| expression. Parentheses and quotes are skipped, so a selector argument
# ||| such as `:zip(track.en.vtt)` stays inside the reference.
let step_output_reference_length = fun text =>
  let final =
    std.array.fold_left
      (fun state => fun ch =>
        let current_index = state.index in
        let current_depth = state.depth in
        let quoted = state.in_quote in
        let escaped_backslash = state.backslash in
        if state.stop then
          state
        else if escaped_backslash then
          { index = current_index + 1, depth = current_depth, in_quote = quoted, backslash = false, stop = false }
        else if ch == "\\" then
          { index = current_index + 1, depth = current_depth, in_quote = quoted, backslash = true, stop = false }
        else if quoted then
          if ch == "\"" then
            { index = current_index + 1, depth = current_depth, in_quote = false, backslash = false, stop = false }
          else
            { index = current_index + 1, depth = current_depth, in_quote = true, backslash = false, stop = false }
        else if ch == "\"" then
          { index = current_index + 1, depth = current_depth, in_quote = true, backslash = false, stop = false }
        else if ch == "(" then
          { index = current_index + 1, depth = current_depth + 1, in_quote = false, backslash = false, stop = false }
        else if ch == ")" then
          { index = current_index + 1, depth = current_depth - 1, in_quote = false, backslash = false, stop = false }
        else if current_depth == 0 && (ch == "?" || ch == "|" || ch == "}" || std.string.trim ch == "") then
          { index = current_index, depth = current_depth, in_quote = quoted, backslash = false, stop = true }
        else
          { index = current_index + 1, depth = current_depth, in_quote = quoted, backslash = false, stop = false })
      { index = 0, depth = 0, in_quote = false, backslash = false, stop = false }
      (std.string.characters text)
  in
  final.index
in

# ||| Rewrites one old step-output reference into bracket syntax.
# |||
# ||| `reference` is the text after `step_output.` up to the next top-level
# ||| delimiter. The v9 grammar split the reference at its last dot:
# ||| everything before it was the step id, everything after it the output
# ||| name. A `:selector(...)` suffix is split off first, because it can itself
# ||| contain dots (`:zip(track.en.vtt)`) and stayed attached to the output
# ||| name.
# |||
# ||| A reference with no dot was never a valid v9 reference; it is returned
# ||| unchanged so the v10 contract rejects the dotted form with its own
# ||| message instead of this hop inventing an empty step id.
let rewrite_step_output_reference = fun reference =>
  let selector_at = (std.string.find ":" reference).index in
  let base =
    if selector_at < 0 then reference else std.string.substring 0 selector_at reference
  in
  let selector =
    if selector_at < 0 then
      ""
    else
      std.string.substring selector_at (std.string.length reference) reference
  in
  let pieces = std.string.split "." base in
  if std.array.length pieces < 2 then
    "step_output.%{reference}"
  else
    "step_output[\"%{std.string.join "." (std.array.drop_last pieces)}\"][\"%{std.array.last pieces}\"]%{selector}"
in

# ||| Rewrites the `step_output.` references of one unquoted span.
let rewrite_unquoted_step_output = fun text =>
  let marker = "step_output." in
  let pieces = std.string.split marker text in
  if std.array.length pieces == 0 then
    text
  else
    let first = std.array.first pieces in
    let state =
      std.array.fold_left
        (fun state => fun piece =>
          let length = step_output_reference_length piece in
          let reference = std.string.substring 0 length piece in
          let rest =
            if length >= std.string.length piece then
              ""
            else
              std.string.substring length (std.string.length piece) piece
          in
          { out = state.out ++ rewrite_step_output_reference reference ++ rest })
        { out = first }
        (std.array.drop_first pieces)
    in
    state.out
in

# ||| Rewrites every `step_output.` reference in one `${...}` expression.
# |||
# ||| The reference can sit anywhere in the expression: a bare guard
# ||| (`inputs.x ? step_output.a.b | ''`), a bare branch
# ||| (`step_output.a.b ? x | y`), or a nested template. Each reference is
# ||| delimited by [`step_output_reference_length`], so a ternary's guard and
# ||| branches are rewritten independently and the `?`/`|` text between them
# ||| is left untouched.
# |||
# ||| Quoted spans are skipped, so a comparison literal such as
# ||| `context.os == "step_output.a.b"` is left alone; a backslash escapes the
# ||| next character, matching the engine's string scanning.
let rewrite_step_output_text = fun text =>
  let final =
    std.array.fold_left
      (fun state => fun ch =>
        let is_quoted = state.quoted in
        let is_backslash = state.backslash in
        let buffer = state.current in
        if is_backslash then
          { out = state.out, quoted = is_quoted, backslash = false, current = buffer ++ ch }
        else if ch == "\\" then
          { out = state.out, quoted = is_quoted, backslash = true, current = buffer ++ ch }
        else if ch == "\"" then
          let flushed =
            if is_quoted then buffer else rewrite_unquoted_step_output buffer
          in
          { out = state.out ++ flushed ++ "\"", quoted = !is_quoted, backslash = false, current = "" }
        else
          { out = state.out, quoted = is_quoted, backslash = false, current = buffer ++ ch })
      { out = "", quoted = false, backslash = false, current = "" }
      (std.string.characters text)
  in
  let flushed =
    if final.quoted then final.current else rewrite_unquoted_step_output final.current
  in
  final.out ++ flushed
in

# ||| Rewrites every `${...}` expression in one template string.
# |||
# ||| [`split_template_expressions`] walks the string once, so a `${` inside a
# ||| quoted literal is text: `context.os == "x ${step_output.a.b}"` keeps its
# ||| literal content instead of being rewritten (and having its quotes
# ||| unbalanced) by a blind split on `${`. Only the expression texts go
# ||| through [`rewrite_step_output_text`], which skips quoted spans of its own.
# |||
# ||| `\${` is the engine's escape for a literal `${`, so a marker directly
# ||| after a backslash stays in the literal text: it is not a reference, and
# ||| the migration keeps content. A doubled backslash before the marker is
# ||| treated as an escape too (conservative): the reference stays literal
# ||| text instead of this hop rewriting it, which is harmless because the v10
# ||| contract neutralizes `\${` as literal text as well.
let rewrite_step_output_references = fun value =>
  let final =
    std.array.fold_left
      (fun state => fun piece =>
        { out = state.out ++ (if state.is_expression then "${" ++ rewrite_step_output_text piece ++ "}" else piece),
          is_expression = !state.is_expression,
        })
      { out = "", is_expression = false }
      (split_template_expressions value)
  in
  final.out
in

# ||| Rewrites a scalar or list input binding.
let rewrite_binding = fun binding =>
  if std.is_string binding then
    rewrite_step_output_references binding
  else if std.is_array binding then
    std.array.map rewrite_step_output_references binding
  else
    binding
in

# ||| Rewrites a `{ _ : InputBinding }` record.
let rewrite_bindings = fun bindings =>
  bindings |> std.record.map (fun _name => fun binding => rewrite_binding binding)
in

# ||| v9 → v10: the bracket syntax replaces the ambiguous last-dot form, so
# ||| every persisted reference is rewritten in the fields Rust parses as
# ||| templates: executable tool command argv, tool `default_inputs`, and
# ||| workflow step `inputs`. Other strings are left alone because they are not
# ||| templates and a `${step_output.` in them is literal text.
let migrate_v9_to_v10_fn = fun data =>
  let tools_v10 =
    if std.record.has_field "tools" data then
      if std.typeof data.tools == 'Record then
        data.tools
        |> std.record.map (fun _key => fun spec =>
          let with_command =
            if std.record.has_field "command" spec && std.is_array spec.command then
              (std.record.remove "command" spec)
              & { command = std.array.map rewrite_step_output_references spec.command }
            else
              spec
          in
          if std.record.has_field "default_inputs" with_command then
            (std.record.remove "default_inputs" with_command)
            & { default_inputs = rewrite_bindings with_command.default_inputs }
          else
            with_command)
      else
        # ||| Present but not a record: keep the value so the v10 contract
        # ||| reports the shape error instead of this hop hiding it.
        data.tools
    else
      {}
  in
  let workflows_v10 =
    if std.record.has_field "workflows" data then
      if std.is_array data.workflows then
        std.array.map
          (fun workflow =>
            if std.record.has_field "steps" workflow && std.is_array workflow.steps then
              (std.record.remove "steps" workflow)
              & {
                steps = std.array.map
                  (fun step =>
                    if std.record.has_field "inputs" step then
                      (std.record.remove "inputs" step)
                      & { inputs = rewrite_bindings step.inputs }
                    else
                      step)
                  workflow.steps,
              }
            else
              workflow)
          data.workflows
      else
        # ||| Present but not an array: keep the value so the v10 contract
        # ||| reports the shape error instead of this hop hiding it.
        data.workflows
    else
      []
  in
  let base = drop_field "workflows" (drop_field "tools" (drop_field "version" data)) in
  let with_tools =
    if std.record.has_field "tools" data then base & { tools = tools_v10 } else base
  in
  let with_workflows =
    if std.record.has_field "workflows" data then
      with_tools & { workflows = workflows_v10 }
    else
      with_tools
  in
  with_workflows & { version = 10 }
in

# ||| v10 → v9: the v9 contract accepts any string, so a bracket reference
# ||| remains literal text it can carry. Reconstructing the dotted form is not
# ||| possible in general (that ambiguity is why v10 exists: both names may
# ||| contain dots), so the hop follows the downgrade convention of keeping what
# ||| the target can represent and restamps the marker. The v9 engine will not
# ||| resolve a bracket reference; downgrade is lossy in behaviour, not content.
let migrate_v10_to_v9_fn = fun data => (drop_field "version" data) & { version = 9 } in

# ||| Rewrites one output capture spec's `save` from the v10 string form to the
# ||| v11 boolean form.
# |||
# ||| `"false"`/`"true"` become booleans and `"full"` stays as it is. An absent
# ||| field stays absent and any other value passes through, so the v11 contract
# ||| reports it instead of this hop hiding it.
let migrate_output_capture_spec_v10_to_v11 = fun spec =>
  if std.is_record spec && std.record.has_field "save" spec then
    (std.record.remove "save" spec)
    & {
      save =
        if spec.save == "false" then
          false
        else if spec.save == "true" then
          true
        else
          spec.save,
    }
  else
    spec
in

# ||| Rewrites one capture-spec map from v10 to v11. A value that is not a
# ||| record is passed through so the contract reports its shape.
let migrate_output_capture_specs_v10_to_v11 = fun outputs =>
  if std.is_record outputs then
    outputs
    |> std.record.map (fun _name => fun spec => migrate_output_capture_spec_v10_to_v11 spec)
  else
    outputs
in

# ||| Rewrites the `outputs` map of one tool spec or workflow step.
let migrate_outputs_field_v10_to_v11 = fun spec =>
  if std.is_record spec && std.record.has_field "outputs" spec then
    (std.record.remove "outputs" spec)
    & { outputs = migrate_output_capture_specs_v10_to_v11 spec.outputs }
  else
    spec
in

# ||| v10 → v11: output-capture `save` becomes a boolean or `"full"`.
# |||
# ||| The walk covers the three capture sites only: builtin tool outputs,
# ||| executable tool outputs, and workflow step outputs. `runtime.step_output`
# ||| and external-data `save` have their own contracts and are left alone.
let migrate_v10_to_v11_fn = fun data =>
  let tools_v11 =
    if std.record.has_field "tools" data then
      if std.typeof data.tools == 'Record then
        data.tools
        |> std.record.map (fun _key => fun spec => migrate_outputs_field_v10_to_v11 spec)
      else
        # ||| Present but not a record: keep the value so the v11 contract
        # ||| reports the shape error instead of this hop hiding it.
        data.tools
    else
      {}
  in
  let workflows_v11 =
    if std.record.has_field "workflows" data then
      if std.is_array data.workflows then
        std.array.map
          (fun workflow =>
            if
              std.is_record workflow
              && std.record.has_field "steps" workflow
              && std.is_array workflow.steps
            then
              (std.record.remove "steps" workflow)
              & { steps = std.array.map migrate_outputs_field_v10_to_v11 workflow.steps }
            else
              workflow)
          data.workflows
      else
        # ||| Present but not an array: keep the value so the v11 contract
        # ||| reports the shape error instead of this hop hiding it.
        data.workflows
    else
      []
  in
  let base = drop_field "workflows" (drop_field "tools" (drop_field "version" data)) in
  let with_tools =
    if std.record.has_field "tools" data then base & { tools = tools_v11 } else base
  in
  let with_workflows =
    if std.record.has_field "workflows" data then
      with_tools & { workflows = workflows_v11 }
    else
      with_tools
  in
  with_workflows & { version = 11 }
in

# ||| Rewrites one output capture spec's `save` from the v11 boolean form back
# ||| to the v10 string form: booleans become `"true"`/`"false"`, `"full"` and
# ||| absent stay, and anything else passes through for v10's validation.
let migrate_output_capture_spec_v11_to_v10 = fun spec =>
  if std.is_record spec && std.record.has_field "save" spec then
    (std.record.remove "save" spec)
    & {
      save =
        if std.is_bool spec.save then
          if spec.save then "true" else "false"
        else
          spec.save,
    }
  else
    spec
in

# ||| Rewrites one capture-spec map from v11 to v10.
let migrate_output_capture_specs_v11_to_v10 = fun outputs =>
  if std.is_record outputs then
    outputs
    |> std.record.map (fun _name => fun spec => migrate_output_capture_spec_v11_to_v10 spec)
  else
    outputs
in

# ||| Rewrites the `outputs` map of one tool spec or workflow step.
let migrate_outputs_field_v11_to_v10 = fun spec =>
  if std.is_record spec && std.record.has_field "outputs" spec then
    (std.record.remove "outputs" spec)
    & { outputs = migrate_output_capture_specs_v11_to_v10 spec.outputs }
  else
    spec
in

# ||| v11 → v10: restores the string spelling the v10 contract requires.
# |||
# ||| The walk mirrors the upgrade, so a document that downgrades and upgrades
# ||| again keeps every capture site's value. The result validates against v10's
# ||| own contract before the rest of the ladder runs.
let migrate_v11_to_v10_fn = fun data =>
  let tools_v10 =
    if std.record.has_field "tools" data then
      if std.typeof data.tools == 'Record then
        data.tools
        |> std.record.map (fun _key => fun spec => migrate_outputs_field_v11_to_v10 spec)
      else
        data.tools
    else
      {}
  in
  let workflows_v10 =
    if std.record.has_field "workflows" data then
      if std.is_array data.workflows then
        std.array.map
          (fun workflow =>
            if
              std.is_record workflow
              && std.record.has_field "steps" workflow
              && std.is_array workflow.steps
            then
              (std.record.remove "steps" workflow)
              & { steps = std.array.map migrate_outputs_field_v11_to_v10 workflow.steps }
            else
              workflow)
          data.workflows
      else
        data.workflows
    else
      []
  in
  let base = drop_field "workflows" (drop_field "tools" (drop_field "version" data)) in
  let with_tools =
    if std.record.has_field "tools" data then base & { tools = tools_v10 } else base
  in
  let with_workflows =
    if std.record.has_field "workflows" data then
      with_tools & { workflows = workflows_v10 }
    else
      with_tools
  in
  with_workflows & { version = 10 }
in

# ||| Folds the flat `platform_inherited_env_vars` alias into `environment`.
# |||
# ||| A document that states the nested value keeps it; the flat alias is the
# ||| legacy spelling and only fills an environment that does not state it.
let migrate_environment_v11_to_v12 = fun runtime =>
  if std.record.has_field "platform_inherited_env_vars" runtime then
    let environment_v11 =
      if std.record.has_field "environment" runtime then runtime.environment else {}
    in
    if
      std.is_record environment_v11
      && !(std.record.has_field "platform_inherited_env_vars" environment_v11)
    then
      {
        environment =
          environment_v11
          & { platform_inherited_env_vars = runtime.platform_inherited_env_vars },
      }
    else
      { environment = environment_v11 }
  else if std.record.has_field "environment" runtime then
    { environment = runtime.environment }
  else
    {}
in

# ||| Resolves the v12 verify-on-read object of a v11 runtime record.
# |||
# ||| The old runtime stated a strategy list plus two numeric knobs. A stated
# ||| list is mapped exactly; with no list the old defaults apply, so a stated
# ||| knob still reaches the strategy it configured. Returns `{}` when the old
# ||| record states nothing, leaving the v12 defaults in place.
let migrate_verify_on_read_v11_to_v12 = fun runtime =>
  let has_list = std.record.has_field "verify_on_read" runtime in
  let has_denominator = std.record.has_field "verify_on_read_sample_denominator" runtime in
  let has_timeout = std.record.has_field "verify_on_read_stale_timeout_secs" runtime in
  if !(has_list || has_denominator || has_timeout) then
    {}
  else
    let strategies =
      if has_list && std.is_array runtime.verify_on_read then
        runtime.verify_on_read
      else
        ["modified", "sample"]
    in
    let named = fun name => std.array.elem name strategies in
    let sample_denominator =
      if has_denominator then runtime.verify_on_read_sample_denominator else 100
    in
    let stale_timeout =
      if has_timeout then runtime.verify_on_read_stale_timeout_secs else 604800
    in
    {
      cas = {
        verify_on_read = {
          always = named "always",
          modified = named "modified",
          sample =
            if named "sample" || has_denominator then
              { denominator = sample_denominator }
            else
              false,
          stale =
            if named "stale" || has_timeout then
              { timeout_seconds = stale_timeout }
            else
              false,
        },
      },
    }
in

# ||| v11 → v12 runtime: groups the flat settings under their new names.
let migrate_runtime_v11_to_v12 = fun runtime =>
  if !std.is_record runtime then
    runtime
  else
    let base =
      drop_field "environment"
        (drop_field "verify_on_read"
          (drop_field "verify_on_read_sample_denominator"
            (drop_field "verify_on_read_stale_timeout_secs"
              (drop_field "platform_inherited_env_vars"
                (drop_field "payload_staging" (drop_field "step_output" runtime))))))
    in
    let with_environment = base & migrate_environment_v11_to_v12 runtime in
    let with_materialization =
      if std.record.has_field "payload_staging" runtime then
        with_environment & { materialization = { payload_staging = runtime.payload_staging } }
      else
        with_environment
    in
    let with_step_outputs =
      if std.record.has_field "step_output" runtime then
        with_materialization & { step_outputs = runtime.step_output }
      else
        with_materialization
    in
    with_step_outputs & migrate_verify_on_read_v11_to_v12 runtime
in

# ||| v11 → v12: the whole document.
let migrate_v11_to_v12_fn = fun data =>
  let base = drop_field "version" data in
  if std.record.has_field "runtime" data then
    (drop_field "runtime" base)
    & { runtime = migrate_runtime_v11_to_v12 data.runtime, version = 12 }
  else
    base & { version = 12 }
in

# ||| Reads a field, or the fallback when the record does not state it.
let field_or = fun name => fun fallback => fun record =>
  if std.record.has_field name record then std.record.get name record else fallback
in

# ||| The v12 verify-on-read defaults, as the effective policy they name.
let resolved_verify_on_read = fun value =>
  let defaults = {
    always = false,
    modified = true,
    sample = { denominator = 1024 },
    stale = { timeout_seconds = 2592000 },
  }
  in
  if std.is_bool value then
    if value then
      defaults
    else
      { always = false, modified = false, sample = false, stale = false }
  else if std.is_record value then
    {
      always = field_or "always" defaults.always value,
      modified = field_or "modified" defaults.modified value,
      sample = field_or "sample" defaults.sample value,
      stale = field_or "stale" defaults.stale value,
    }
  else
    defaults
in

# ||| One parameter-free strategy as a switch.
let verify_switch = fun value =>
  if std.is_bool value then value else std.is_record value
in

# ||| The sample strategy as parameters, or `null` when disabled.
let verify_sample = fun value =>
  if std.is_bool value then
    if value then { denominator = 1024 } else null
  else if std.is_record value then
    {
      denominator =
        if std.record.has_field "denominator" value then value.denominator else 1024,
    }
  else
    null
in

# ||| The stale strategy as parameters, or `null` when disabled.
let verify_stale = fun value =>
  if std.is_bool value then
    if value then { timeout_seconds = 2592000 } else null
  else if std.is_record value then
    {
      timeout_seconds =
        if std.record.has_field "timeout_seconds" value then value.timeout_seconds else 2592000,
    }
  else
    null
in

# ||| v12 → v11 verify-on-read: rebuilds the flat list and knobs.
# |||
# ||| v11 cannot express "every strategy disabled", so an all-off policy is
# ||| written as no verify fields at all (the v11 defaults apply).
let migrate_verify_on_read_v12_to_v11 = fun runtime =>
  if
    !(std.record.has_field "cas" runtime)
    || !std.is_record runtime.cas
    || !(std.record.has_field "verify_on_read" runtime.cas)
  then
    {}
  else
    let policy = resolved_verify_on_read runtime.cas.verify_on_read in
    let sample = verify_sample policy.sample in
    let stale = verify_stale policy.stale in
    let strategies =
      (if verify_switch policy.always then ["always"] else [])
      @ (if verify_switch policy.modified then ["modified"] else [])
      @ (if sample != null then ["sample"] else [])
      @ (if stale != null then ["stale"] else [])
    in
    if std.array.length strategies == 0 then
      {}
    else
      {
        verify_on_read = strategies,
        verify_on_read_sample_denominator = if sample == null then 100 else sample.denominator,
        verify_on_read_stale_timeout_secs = if stale == null then 604800 else stale.timeout_seconds,
      }
in

# ||| v12 → v11 runtime: restores the flat settings.
# |||
# ||| `paths` and `lifecycle` have no v11 spelling, so the downgrade drops them;
# ||| that is the one lossy part of the hop, and the upgrade cannot restore what
# ||| the older contract cannot carry.
let migrate_runtime_v12_to_v11 = fun runtime =>
  if !std.is_record runtime then
    runtime
  else
    let materialization =
      if
        std.record.has_field "materialization" runtime
        && std.is_record runtime.materialization
        && std.record.has_field "payload_staging" runtime.materialization
      then
        { payload_staging = runtime.materialization.payload_staging }
      else
        {}
    in
    let step_output =
      if std.record.has_field "step_outputs" runtime then
        { step_output = runtime.step_outputs }
      else
        {}
    in
    let base =
      drop_field "materialization"
        (drop_field "paths"
          (drop_field "lifecycle" (drop_field "cas" (drop_field "step_outputs" runtime))))
    in
    base & materialization & step_output & migrate_verify_on_read_v12_to_v11 runtime
in

# ||| v12 → v11: the whole document.
let migrate_v12_to_v11_fn = fun data =>
  let base = drop_field "version" data in
  if std.record.has_field "runtime" data then
    (drop_field "runtime" base)
    & { runtime = migrate_runtime_v12_to_v11 data.runtime, version = 11 }
  else
    base & { version = 11 }
in

# ||| v12 → v13 runtime: moves payload staging under `conductor` and keeps paths.
let migrate_runtime_v12_to_v13 = fun runtime =>
  if !std.is_record runtime then
    runtime
  else
    let base = drop_field "materialization" runtime in
    if
      std.record.has_field "materialization" runtime
      && std.is_record runtime.materialization
      && std.record.has_field "payload_staging" runtime.materialization
    then
      let conductor_v13 =
        (if std.record.has_field "conductor" base && std.is_record base.conductor then
          base.conductor
        else
          {})
        & { provisioned_tool_payload_staging = runtime.materialization.payload_staging }
      in
      (drop_field "conductor" base) & { conductor = conductor_v13 }
    else
      base
in

# ||| v12 → v13: the whole document.
let migrate_v12_to_v13_fn = fun data =>
  let base = drop_field "version" data in
  if std.record.has_field "runtime" data then
    (drop_field "runtime" base)
    & { runtime = migrate_runtime_v12_to_v13 data.runtime, version = 13 }
  else
    base & { version = 13 }
in

# ||| v13 → v12 runtime: restores `materialization.payload_staging` and drops
# ||| v13-only path fields and the `conductor` group.
let migrate_runtime_v13_to_v12 = fun runtime =>
  if !std.is_record runtime then
    runtime
  else
    let paths_v12 =
      if std.record.has_field "paths" runtime && std.is_record runtime.paths then
        let paths = runtime.paths in
        let step_outputs_only =
          if std.record.has_field "step_outputs" paths then
            { step_outputs = paths.step_outputs }
          else
            {}
        in
        { paths = step_outputs_only }
      else
        {}
    in
    let materialization_v12 =
      if
        std.record.has_field "conductor" runtime
        && std.is_record runtime.conductor
        && std.record.has_field "provisioned_tool_payload_staging" runtime.conductor
      then
        { materialization = { payload_staging = runtime.conductor.provisioned_tool_payload_staging } }
      else
        {}
    in
    let base = drop_field "paths" (drop_field "conductor" runtime) in
    base & paths_v12 & materialization_v12
in

# ||| v13 → v12: the whole document.
let migrate_v13_to_v12_fn = fun data =>
  let base = drop_field "version" data in
  if std.record.has_field "runtime" data then
    (drop_field "runtime" base)
    & { runtime = migrate_runtime_v13_to_v12 data.runtime, version = 12 }
  else
    base & { version = 12 }
in

# ||| v13 -> v14 runtime: regroup lifecycle/cas/conductor fields and rename paths.
# |||
# ||| Shape-only: explicit values survive where representable; omitted fields
# ||| remain omitted so v14 defaults apply. `env_generated_file` and
# ||| `conductor_generated_config` are dropped (derived/mediapm-owned in v14).
let migrate_runtime_v13_to_v14 = fun runtime =>
  if !std.is_record runtime then
    runtime
  else
    let paths = if std.record.has_field "paths" runtime && std.is_record runtime.paths then runtime.paths else {} in
    let lifecycle = if std.record.has_field "lifecycle" runtime && std.is_record runtime.lifecycle then runtime.lifecycle else {} in
    let cas = if std.record.has_field "cas" runtime && std.is_record runtime.cas then runtime.cas else {} in
    let conductor = if std.record.has_field "conductor" runtime && std.is_record runtime.conductor then runtime.conductor else {} in
    let runtime_step_outputs = if std.record.has_field "step_outputs" runtime then runtime.step_outputs else null in
    let runtime_instance_key_secret = if std.record.has_field "instance_key_secret" runtime then runtime.instance_key_secret else null in
    let runtime_environment = if std.record.has_field "environment" runtime then runtime.environment else null in

    let paths_v14 =
      (if std.record.has_field "step_outputs" paths then { conductor_step_outputs_dir = paths.step_outputs } else {})
      & (if std.record.has_field "conductor_config" paths then { conductor_config_file = paths.conductor_config } else {})
      & (if std.record.has_field "conductor_state_config" paths then { conductor_state_config_file = paths.conductor_state_config } else {})
      & (if std.record.has_field "conductor_schema_dir" paths then { conductor_schema_dir = paths.conductor_schema_dir } else {})
      & (if std.record.has_field "env_file" paths then { conductor_env_file = paths.env_file } else {})
    in

    let cas_v14 =
      (if std.record.has_field "verify_on_read" cas then { verify_on_read = cas.verify_on_read } else {})
      & (if std.record.has_field "cas_maintenance_interval_seconds" lifecycle then { maintenance_interval_seconds = lifecycle.cas_maintenance_interval_seconds } else {})
      & (if std.record.has_field "cas_reconstructed_cache_ttl_seconds" lifecycle then { reconstructed_cache_ttl_seconds = lifecycle.cas_reconstructed_cache_ttl_seconds } else {})
    in

    let provisioned_tools_v14 =
      (if std.record.has_field "provisioned_tool_payload_staging" conductor then { payload_staging_strategy = conductor.provisioned_tool_payload_staging } else {})
      & (if std.record.has_field "provisioned_tool_ttl_seconds" lifecycle then { ttl_seconds = lifecycle.provisioned_tool_ttl_seconds } else {})
    in

    let conductor_v14 =
      (if runtime_environment != null then { environment = runtime_environment } else {})
      & (if runtime_instance_key_secret != null then { instance_key_secret = runtime_instance_key_secret } else {})
      & (if std.record.has_field "instance_ttl_seconds" lifecycle then { instance_ttl_seconds = lifecycle.instance_ttl_seconds } else {})
      & (if std.record.has_field "conductor_maintenance_interval_seconds" lifecycle then { maintenance_interval_seconds = lifecycle.conductor_maintenance_interval_seconds } else {})
      & (if provisioned_tools_v14 != {} then { provisioned_tools = provisioned_tools_v14 } else {})
      & (if runtime_step_outputs != null then { step_outputs = runtime_step_outputs } else {})
    in

    {}
    & (if paths_v14 != {} || std.record.has_field "paths" runtime then { paths = paths_v14 } else {})
    & (if cas_v14 != {} || std.record.has_field "cas" runtime then { cas = cas_v14 } else {})
    & (if conductor_v14 != {} || std.record.has_field "conductor" runtime || std.record.has_field "environment" runtime || std.record.has_field "lifecycle" runtime || std.record.has_field "step_outputs" runtime || std.record.has_field "instance_key_secret" runtime then { conductor = conductor_v14 } else {})
in

# ||| v14 -> v13 runtime: restores v13 field names and groupings.
# |||
# ||| Lossy: v14-only path fields with no v13 representation
# ||| (`conductor_dir`, `conductor_cache_dir`, `conductor_gitignore_file`,
# ||| `conductor_env_example_file`, `cas_store_dir`,
# ||| `conductor_provisioned_tools_dir`) are dropped. `env_generated_file` and
# ||| `conductor_generated_config` cannot round-trip because v14 does not carry
# ||| them.
let migrate_runtime_v14_to_v13 = fun runtime =>
  if !std.is_record runtime then
    runtime
  else
    let paths = if std.record.has_field "paths" runtime && std.is_record runtime.paths then runtime.paths else {} in
    let cas = if std.record.has_field "cas" runtime && std.is_record runtime.cas then runtime.cas else {} in
    let conductor = if std.record.has_field "conductor" runtime && std.is_record runtime.conductor then runtime.conductor else {} in
    let provisioned_tools = if std.record.has_field "provisioned_tools" conductor && std.is_record conductor.provisioned_tools then conductor.provisioned_tools else {} in

    let paths_v13 =
      (if std.record.has_field "conductor_step_outputs_dir" paths then { step_outputs = paths.conductor_step_outputs_dir } else {})
      & (if std.record.has_field "conductor_config_file" paths then { conductor_config = paths.conductor_config_file } else {})
      & (if std.record.has_field "conductor_state_config_file" paths then { conductor_state_config = paths.conductor_state_config_file } else {})
      & (if std.record.has_field "conductor_schema_dir" paths then { conductor_schema_dir = paths.conductor_schema_dir } else {})
      & (if std.record.has_field "conductor_env_file" paths then { env_file = paths.conductor_env_file } else {})
    in

    let lifecycle_v13 =
      (if std.record.has_field "instance_ttl_seconds" conductor then { instance_ttl_seconds = conductor.instance_ttl_seconds } else {})
      & (if std.record.has_field "maintenance_interval_seconds" conductor then { conductor_maintenance_interval_seconds = conductor.maintenance_interval_seconds } else {})
      & (if std.record.has_field "maintenance_interval_seconds" cas then { cas_maintenance_interval_seconds = cas.maintenance_interval_seconds } else {})
      & (if std.record.has_field "ttl_seconds" provisioned_tools then { provisioned_tool_ttl_seconds = provisioned_tools.ttl_seconds } else {})
      & (if std.record.has_field "reconstructed_cache_ttl_seconds" cas then { cas_reconstructed_cache_ttl_seconds = cas.reconstructed_cache_ttl_seconds } else {})
    in

    let conductor_v13 =
      if std.record.has_field "payload_staging_strategy" provisioned_tools then
        { provisioned_tool_payload_staging = provisioned_tools.payload_staging_strategy }
      else
        {}
    in

    let cas_v13 =
      if std.record.has_field "verify_on_read" cas then { verify_on_read = cas.verify_on_read } else {}
    in

    {}
    & (if std.record.has_field "environment" conductor then { environment = conductor.environment } else {})
    & (if conductor_v13 != {} then { conductor = conductor_v13 } else {})
    & (if paths_v13 != {} || std.record.has_field "paths" runtime then { paths = paths_v13 } else {})
    & (if lifecycle_v13 != {} then { lifecycle = lifecycle_v13 } else {})
    & (if cas_v13 != {} || std.record.has_field "cas" runtime then { cas = cas_v13 } else {})
    & (if std.record.has_field "step_outputs" conductor then { step_outputs = conductor.step_outputs } else {})
    & (if std.record.has_field "instance_key_secret" conductor then { instance_key_secret = conductor.instance_key_secret } else {})
in

# ||| v13 -> v14: the whole document.
let migrate_v13_to_v14_fn = fun data =>
  let base = drop_field "version" data in
  if std.record.has_field "runtime" data then
    (drop_field "runtime" base)
    & { runtime = migrate_runtime_v13_to_v14 data.runtime, version = 14 }
  else
    base & { version = 14 }
in

# ||| v14 -> v13: the whole document.
let migrate_v14_to_v13_fn = fun data =>
  let base = drop_field "version" data in
  if std.record.has_field "runtime" data then
    (drop_field "runtime" base)
    & { runtime = migrate_runtime_v14_to_v13 data.runtime, version = 13 }
  else
    base & { version = 13 }
in

# ||| Migrates one v14 tool runtime to v15 (`impure` -> inverted `pure`).
let migrate_tool_runtime_v14_to_v15 = fun runtime =>
  if !std.is_record runtime then
    runtime
  else if std.record.has_field "impure" runtime then
    (drop_field "impure" runtime) & { pure = !runtime.impure }
  else
    runtime
in

# ||| Migrates one v15 tool runtime to v14 (`pure` -> inverted `impure`).
let migrate_tool_runtime_v15_to_v14 = fun runtime =>
  if !std.is_record runtime then
    runtime
  else if std.record.has_field "pure" runtime then
    (drop_field "pure" runtime) & { impure = !runtime.pure }
  else
    runtime
in

# ||| Migrates one v14 tool spec to v15.
let migrate_tool_spec_v14_to_v15 = fun spec =>
  if std.is_record spec && std.record.has_field "runtime" spec then
    (drop_field "runtime" spec) & { runtime = migrate_tool_runtime_v14_to_v15 spec.runtime }
  else
    spec
in

# ||| Migrates one v15 tool spec to v14.
let migrate_tool_spec_v15_to_v14 = fun spec =>
  if std.is_record spec && std.record.has_field "runtime" spec then
    (drop_field "runtime" spec) & { runtime = migrate_tool_runtime_v15_to_v14 spec.runtime }
  else
    spec
in

# ||| Migrates one v14 workflow spec to v15 (drops workflow-level `impure`).
let migrate_workflow_v14_to_v15 = fun wf =>
  if std.is_record wf then drop_field "impure" wf else wf
in

# ||| Migrates one v15 workflow spec to v14.
# |||
# ||| v14 accepted `impure` as optional and runtime never read it; absence is the
# ||| truthful round-trip.
let migrate_workflow_v15_to_v14 = fun wf => wf
in

# ||| v14 -> v15: the whole document.
let migrate_v14_to_v15_fn = fun data =>
  let base = drop_field "version" (drop_field "tools" (drop_field "workflows" data)) in
  base
  & (if std.record.has_field "tools" data then
      {
        tools =
          if std.is_record data.tools then
            data.tools |> std.record.map (fun _key => fun spec => migrate_tool_spec_v14_to_v15 spec)
          else
            data.tools,
      }
    else
      {})
  & (if std.record.has_field "workflows" data then
      {
        workflows =
          if std.is_array data.workflows then
            std.array.map migrate_workflow_v14_to_v15 data.workflows
          else
            data.workflows,
      }
    else
      {})
  & { version = 15 }
in

# ||| v15 -> v14: the whole document.
let migrate_v15_to_v14_fn = fun data =>
  let base = drop_field "version" (drop_field "tools" (drop_field "workflows" data)) in
  base
  & (if std.record.has_field "tools" data then
      {
        tools =
          if std.is_record data.tools then
            data.tools |> std.record.map (fun _key => fun spec => migrate_tool_spec_v15_to_v14 spec)
          else
            data.tools,
      }
    else
      {})
  & (if std.record.has_field "workflows" data then
      {
        workflows =
          if std.is_array data.workflows then
            std.array.map migrate_workflow_v15_to_v14 data.workflows
          else
            data.workflows,
      }
    else
      {})
  & { version = 14 }
in

# ||| Migrates one v15 step-output policy to v16 (`save` -> `enabled`).
let migrate_step_output_policy_v15_to_v16 = fun policy =>
  let base = drop_field "save" policy in
  base
  & (if std.record.has_field "save" policy then { enabled = policy.save } else {})
in

# ||| Migrates one v16 step-output policy to v15 (`enabled` -> `save`).
let migrate_step_output_policy_v16_to_v15 = fun policy =>
  let base = drop_field "enabled" policy in
  base
  & (if std.record.has_field "enabled" policy then { save = policy.enabled } else {})
in

# ||| Migrates a v15 runtime config to v16.
let migrate_runtime_v15_to_v16 = fun runtime =>
  if std.record.has_field "conductor" runtime && std.is_record runtime.conductor then
    let conductor = runtime.conductor in
    if std.record.has_field "step_outputs" conductor && std.is_record conductor.step_outputs then
      let migrated_conductor =
        (drop_field "step_outputs" conductor)
        & { step_outputs = migrate_step_output_policy_v15_to_v16 conductor.step_outputs }
      in
      (drop_field "conductor" runtime) & { conductor = migrated_conductor }
    else
      runtime
  else
    runtime
in

# ||| Migrates a v16 runtime config to v15.
let migrate_runtime_v16_to_v15 = fun runtime =>
  if std.record.has_field "conductor" runtime && std.is_record runtime.conductor then
    let conductor = runtime.conductor in
    if std.record.has_field "step_outputs" conductor && std.is_record conductor.step_outputs then
      let migrated_conductor =
        (drop_field "step_outputs" conductor)
        & { step_outputs = migrate_step_output_policy_v16_to_v15 conductor.step_outputs }
      in
      (drop_field "conductor" runtime) & { conductor = migrated_conductor }
    else
      runtime
  else
    runtime
in

# ||| v15 -> v16: the whole document.
let migrate_v15_to_v16_fn = fun data =>
  let base = drop_field "version" data in
  let migrated =
    if std.record.has_field "runtime" data && std.is_record data.runtime then
      (drop_field "runtime" base) & { runtime = migrate_runtime_v15_to_v16 data.runtime }
    else
      base
  in
  migrated & { version = 16 }
in

# ||| v16 -> v15: the whole document.
let migrate_v16_to_v15_fn = fun data =>
  let base = drop_field "version" data in
  let migrated =
    if std.record.has_field "runtime" data && std.is_record data.runtime then
      (drop_field "runtime" base) & { runtime = migrate_runtime_v16_to_v15 data.runtime }
    else
      base
  in
  migrated & { version = 15 }
in

# ||| Migrates a v16 runtime config to v17 (`conductor_schema_dir` -> `conductor_schemas_dir`).
let migrate_runtime_v16_to_v17 = fun runtime =>
  if std.record.has_field "paths" runtime && std.is_record runtime.paths then
    let paths = runtime.paths in
    if std.record.has_field "conductor_schema_dir" paths then
      let migrated_paths = (drop_field "conductor_schema_dir" paths) & { conductor_schemas_dir = paths.conductor_schema_dir } in
      (drop_field "paths" runtime) & { paths = migrated_paths }
    else
      runtime
  else
    runtime
in

# ||| Migrates a v17 runtime config to v16 (`conductor_schemas_dir` -> `conductor_schema_dir`).
let migrate_runtime_v17_to_v16 = fun runtime =>
  if std.record.has_field "paths" runtime && std.is_record runtime.paths then
    let paths = runtime.paths in
    if std.record.has_field "conductor_schemas_dir" paths then
      let migrated_paths = (drop_field "conductor_schemas_dir" paths) & { conductor_schema_dir = paths.conductor_schemas_dir } in
      (drop_field "paths" runtime) & { paths = migrated_paths }
    else
      runtime
  else
    runtime
in

# ||| v16 -> v17: the whole document.
let migrate_v16_to_v17_fn = fun data =>
  let base = drop_field "version" data in
  let migrated =
    if std.record.has_field "runtime" data && std.is_record data.runtime then
      (drop_field "runtime" base) & { runtime = migrate_runtime_v16_to_v17 data.runtime }
    else
      base
  in
  migrated & { version = 17 }
in

# ||| v17 -> v16: the whole document.
let migrate_v17_to_v16_fn = fun data =>
  let base = drop_field "version" data in
  let migrated =
    if std.record.has_field "runtime" data && std.is_record data.runtime then
      (drop_field "runtime" base) & { runtime = migrate_runtime_v17_to_v16 data.runtime }
    else
      base
  in
  migrated & { version = 16 }
in

{
  # ||| Validates one Nickel value as schema v17.
  validate_document_v17 = fun data => data | NickelDocumentV17,

  # ||| Exposes the v17 envelope contract directly for Rust bridge inspection.
  envelope_contract_v17 = NickelDocumentV17,

  # ||| Migrates a v16 document to schema v17.
  migrate_v16_to_v17 = migrate_v16_to_v17_fn,

  # ||| Migrates a v17 document back to schema v16.
  migrate_v17_to_v16 = migrate_v17_to_v16_fn,
}

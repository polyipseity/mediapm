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

# ||| Save mode (v11): a boolean, or `"full"` to force full persistence.
# |||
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

let _NonEmptyStringV6 = NonEmptyStringV6 in
let _drop_field = drop_field in
let _IntegerNumberV6 = IntegerNumberV6 in
let _NullableCountV6 = NullableCountV6 in
let _SampleDenominatorV6 = SampleDenominatorV6 in
let _NullableRetriesV6 = NullableRetriesV6 in
let _NullableRetentionSecondsV9 = NullableRetentionSecondsV9 in
let _StepOutputPolicyV9 = StepOutputPolicyV9 in
let _count_template_char = count_template_char in
let _starts_with = starts_with in
let _bracket_key_end = bracket_key_end in
let _valid_expression_shape = valid_expression_shape in
let _template_reference_text = template_reference_text in
let _split_template_expressions = split_template_expressions in
let _TemplateStringV10 = TemplateStringV10 in
let _PayloadStagingV6 = PayloadStagingV6 in
let _ConfigPayloadStagingV6 = ConfigPayloadStagingV6 in
let _SaveModeV11 = SaveModeV11 in
let _OutputCaptureSpecV11 = OutputCaptureSpecV11 in
let _InputBindingV6 = InputBindingV6 in
{
  NonEmptyStringV6 = _NonEmptyStringV6,
  drop_field = _drop_field,
  IntegerNumberV6 = _IntegerNumberV6,
  NullableCountV6 = _NullableCountV6,
  SampleDenominatorV6 = _SampleDenominatorV6,
  NullableRetriesV6 = _NullableRetriesV6,
  NullableRetentionSecondsV9 = _NullableRetentionSecondsV9,
  StepOutputPolicyV9 = _StepOutputPolicyV9,
  count_template_char = _count_template_char,
  starts_with = _starts_with,
  bracket_key_end = _bracket_key_end,
  valid_expression_shape = _valid_expression_shape,
  template_reference_text = _template_reference_text,
  split_template_expressions = _split_template_expressions,
  TemplateStringV10 = _TemplateStringV10,
  PayloadStagingV6 = _PayloadStagingV6,
  ConfigPayloadStagingV6 = _ConfigPayloadStagingV6,
  SaveModeV11 = _SaveModeV11,
  OutputCaptureSpecV11 = _OutputCaptureSpecV11,
  InputBindingV6 = _InputBindingV6,
}

# V13 tool contracts for conductor Nickel config.
let shared = import "../shared/v13.ncl" in
let NonEmptyStringV6 = shared.NonEmptyStringV6 in
let drop_field = shared.drop_field in
let IntegerNumberV6 = shared.IntegerNumberV6 in
let NullableCountV6 = shared.NullableCountV6 in
let SampleDenominatorV6 = shared.SampleDenominatorV6 in
let NullableRetriesV6 = shared.NullableRetriesV6 in
let NullableRetentionSecondsV9 = shared.NullableRetentionSecondsV9 in
let StepOutputPolicyV9 = shared.StepOutputPolicyV9 in
let count_template_char = shared.count_template_char in
let starts_with = shared.starts_with in
let bracket_key_end = shared.bracket_key_end in
let valid_expression_shape = shared.valid_expression_shape in
let template_reference_text = shared.template_reference_text in
let split_template_expressions = shared.split_template_expressions in
let TemplateStringV10 = shared.TemplateStringV10 in
let PayloadStagingV6 = shared.PayloadStagingV6 in
let ConfigPayloadStagingV6 = shared.ConfigPayloadStagingV6 in
let SaveModeV11 = shared.SaveModeV11 in
let OutputCaptureSpecV11 = shared.OutputCaptureSpecV11 in
let InputBindingV6 = shared.InputBindingV6 in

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

let _ToolInputKindV6 = ToolInputKindV6 in
let _ToolInputSpecV6 = ToolInputSpecV6 in
let _ToolContentMapV6 = ToolContentMapV6 in
let _ToolRuntimeV6 = ToolRuntimeV6 in
let _BuiltinOwnedInputContractV7 = BuiltinOwnedInputContractV7 in
let _BuiltinToolSpecV6 = BuiltinToolSpecV6 in
let _ExecutableToolSpecV6 = ExecutableToolSpecV6 in
let _ToolSpecV6 = ToolSpecV6 in
let _RejectBuiltinEnvVarsV6 = RejectBuiltinEnvVarsV6 in
{
  ToolInputKindV6 = _ToolInputKindV6,
  ToolInputSpecV6 = _ToolInputSpecV6,
  ToolContentMapV6 = _ToolContentMapV6,
  ToolRuntimeV6 = _ToolRuntimeV6,
  BuiltinOwnedInputContractV7 = _BuiltinOwnedInputContractV7,
  BuiltinToolSpecV6 = _BuiltinToolSpecV6,
  ExecutableToolSpecV6 = _ExecutableToolSpecV6,
  ToolSpecV6 = _ToolSpecV6,
  RejectBuiltinEnvVarsV6 = _RejectBuiltinEnvVarsV6,
}

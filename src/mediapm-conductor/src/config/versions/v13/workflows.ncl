# V13 workflow contracts for conductor Nickel config.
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
let WorkflowSpecV6 = {
  name | NonEmptyStringV6,
  display_name | NonEmptyStringV6 | optional,
  description | NonEmptyStringV6 | optional,
  impure | Bool | optional,
  steps | Array WorkflowStepSpecV7 | optional,
}
in

# ||| External data content reference: a CAS-addressed blob with
# ||| metadata describing how to persist it.
let ExternalContentRefV6 = {
  hash | NonEmptyStringV6 | optional,
  description | String | optional,
  save
    | std.contract.any_of [
      std.contract.from_predicate (fun value => value == "full"),
      Bool,
    ]
    | optional,
}
in

let _StepRuntimeV6 = StepRuntimeV6 in
let _WorkflowStepSpecV7 = WorkflowStepSpecV7 in
let _WorkflowSpecV6 = WorkflowSpecV6 in
let _ExternalContentRefV6 = ExternalContentRefV6 in
{
  StepRuntimeV6 = _StepRuntimeV6,
  WorkflowStepSpecV7 = _WorkflowStepSpecV7,
  WorkflowSpecV6 = _WorkflowSpecV6,
  ExternalContentRefV6 = _ExternalContentRefV6,
}

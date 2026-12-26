# ||| Schema version 13 — Unified conductor config document (v13).
# |||
# ||| This is the v13 assembler. Type contracts live in per-type modules:
# ||| shared.ncl, document.ncl, runtime.ncl, tools.ncl, workflows.ncl.
# ||| This file imports them, defines migration helpers/edges, and exports the
# ||| aggregate surface consumed by mod.ncl and Rust contract application.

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
let runtime = import "../runtime/v13.ncl" in
let ParameterlessVerifyStrategyV12 = runtime.ParameterlessVerifyStrategyV12 in
let VerifySampleDenominatorV12 = runtime.VerifySampleDenominatorV12 in
let SampleVerifyStrategyV12 = runtime.SampleVerifyStrategyV12 in
let StaleVerifyTimeoutV12 = runtime.StaleVerifyTimeoutV12 in
let StaleVerifyStrategyV12 = runtime.StaleVerifyStrategyV12 in
let VerifyOnReadConfigV12 = runtime.VerifyOnReadConfigV12 in
let VerifyOnReadValueV12 = runtime.VerifyOnReadValueV12 in
let PlatformInheritedEnvVarsV6 = runtime.PlatformInheritedEnvVarsV6 in
let RuntimePlatformEnvConfigV6 = runtime.RuntimePlatformEnvConfigV6 in
let InstanceKeySecretConfigV6 = runtime.InstanceKeySecretConfigV6 in
let RuntimeConductorConfigV13 = runtime.RuntimeConductorConfigV13 in
let RuntimePathsConfigV13 = runtime.RuntimePathsConfigV13 in
let RuntimeLifecycleConfigV12 = runtime.RuntimeLifecycleConfigV12 in
let RuntimeCasConfigV12 = runtime.RuntimeCasConfigV12 in
let RuntimeMaterializationConfigV12 = runtime.RuntimeMaterializationConfigV12 in
let RuntimePathsConfigV12 = runtime.RuntimePathsConfigV12 in
let ConductorRuntimeConfigV12 = runtime.ConductorRuntimeConfigV12 in
let ConductorRuntimeConfigV13 = runtime.ConductorRuntimeConfigV13 in
let tools = import "../tools/v13.ncl" in
let ToolInputKindV6 = tools.ToolInputKindV6 in
let ToolInputSpecV6 = tools.ToolInputSpecV6 in
let ToolContentMapV6 = tools.ToolContentMapV6 in
let ToolRuntimeV6 = tools.ToolRuntimeV6 in
let BuiltinOwnedInputContractV7 = tools.BuiltinOwnedInputContractV7 in
let BuiltinToolSpecV6 = tools.BuiltinToolSpecV6 in
let ExecutableToolSpecV6 = tools.ExecutableToolSpecV6 in
let ToolSpecV6 = tools.ToolSpecV6 in
let RejectBuiltinEnvVarsV6 = tools.RejectBuiltinEnvVarsV6 in
let workflows = import "../workflows/v13.ncl" in
let StepRuntimeV6 = workflows.StepRuntimeV6 in
let WorkflowStepSpecV7 = workflows.WorkflowStepSpecV7 in
let WorkflowSpecV6 = workflows.WorkflowSpecV6 in
let ExternalContentRefV6 = workflows.ExternalContentRefV6 in
let document = import "../document/v13.ncl" in
let VersionTwelveV12 = document.VersionTwelveV12 in
let VersionThirteenV13 = document.VersionThirteenV13 in
let NickelDocumentV6 = document.NickelDocumentV6 in
let NickelDocumentV12 = document.NickelDocumentV12 in
let NickelDocumentV13 = document.NickelDocumentV13 in

# ||| Splits a capture token on the first `:` and returns { prefix, remainder }.
# ||| If there is no `:`, remainder is "".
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

{
  # ||| Validates one Nickel value as schema v13.
  validate_document_v13 = fun data => data | NickelDocumentV13,

  # ||| Exposes the v13 envelope contract directly for Rust bridge inspection.
  envelope_contract_v13 = NickelDocumentV13,

  # ||| Migrates a v12 document to schema v13.
  migrate_v12_to_v13 = migrate_v12_to_v13_fn,

  # ||| Migrates a v13 document back to schema v12.
  migrate_v13_to_v12 = migrate_v13_to_v12_fn,
}

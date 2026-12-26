# V13 runtime contracts for conductor Nickel config.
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

# ||| Conductor-owned runtime settings.
let RuntimeConductorConfigV13 = {
  provisioned_tool_payload_staging | PayloadStagingV6 | optional,
}
in

# ||| Path settings shared by conductor consumers.
# |||
# ||| `step_outputs` is resolved at runtime: an explicit relative path against
# ||| the directory holding the outermost config file, an omitted one to
# ||| `<conductor dir>/outputs`. The other path fields name conductor-owned
# ||| config/state/env/schema locations and resolve relative to the outermost
# ||| config file's directory when stated as relative paths.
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

# ||| Runtime configuration for the conductor itself (not per-tool).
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

let _ParameterlessVerifyStrategyV12 = ParameterlessVerifyStrategyV12 in
let _VerifySampleDenominatorV12 = VerifySampleDenominatorV12 in
let _SampleVerifyStrategyV12 = SampleVerifyStrategyV12 in
let _StaleVerifyTimeoutV12 = StaleVerifyTimeoutV12 in
let _StaleVerifyStrategyV12 = StaleVerifyStrategyV12 in
let _VerifyOnReadConfigV12 = VerifyOnReadConfigV12 in
let _VerifyOnReadValueV12 = VerifyOnReadValueV12 in
let _PlatformInheritedEnvVarsV6 = PlatformInheritedEnvVarsV6 in
let _RuntimePlatformEnvConfigV6 = RuntimePlatformEnvConfigV6 in
let _InstanceKeySecretConfigV6 = InstanceKeySecretConfigV6 in
let _RuntimeConductorConfigV13 = RuntimeConductorConfigV13 in
let _RuntimePathsConfigV13 = RuntimePathsConfigV13 in
let _RuntimeLifecycleConfigV12 = RuntimeLifecycleConfigV12 in
let _RuntimeCasConfigV12 = RuntimeCasConfigV12 in
let _RuntimeMaterializationConfigV12 = RuntimeMaterializationConfigV12 in
let _RuntimePathsConfigV12 = RuntimePathsConfigV12 in
let _ConductorRuntimeConfigV12 = ConductorRuntimeConfigV12 in
let _ConductorRuntimeConfigV13 = ConductorRuntimeConfigV13 in
{
  ParameterlessVerifyStrategyV12 = _ParameterlessVerifyStrategyV12,
  VerifySampleDenominatorV12 = _VerifySampleDenominatorV12,
  SampleVerifyStrategyV12 = _SampleVerifyStrategyV12,
  StaleVerifyTimeoutV12 = _StaleVerifyTimeoutV12,
  StaleVerifyStrategyV12 = _StaleVerifyStrategyV12,
  VerifyOnReadConfigV12 = _VerifyOnReadConfigV12,
  VerifyOnReadValueV12 = _VerifyOnReadValueV12,
  PlatformInheritedEnvVarsV6 = _PlatformInheritedEnvVarsV6,
  RuntimePlatformEnvConfigV6 = _RuntimePlatformEnvConfigV6,
  InstanceKeySecretConfigV6 = _InstanceKeySecretConfigV6,
  RuntimeConductorConfigV13 = _RuntimeConductorConfigV13,
  RuntimePathsConfigV13 = _RuntimePathsConfigV13,
  RuntimeLifecycleConfigV12 = _RuntimeLifecycleConfigV12,
  RuntimeCasConfigV12 = _RuntimeCasConfigV12,
  RuntimeMaterializationConfigV12 = _RuntimeMaterializationConfigV12,
  RuntimePathsConfigV12 = _RuntimePathsConfigV12,
  ConductorRuntimeConfigV12 = _ConductorRuntimeConfigV12,
  ConductorRuntimeConfigV13 = _ConductorRuntimeConfigV13,
}

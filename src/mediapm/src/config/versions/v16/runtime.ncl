# V16 runtime contracts for mediapm Nickel config.

let shared = import "../shared/v16.ncl" in
let IntegerNumberV16 = shared.IntegerNumberV16 in
let NonNegativeIntegerV16 = shared.NonNegativeIntegerV16 in
let NonEmptyStringV16 = shared.NonEmptyStringV16 in
let SanitizeNamesConfigV16 = shared.SanitizeNamesConfigV16 in
let EnumV16 = shared.EnumV16 in
let PayloadStagingV16 = shared.PayloadStagingV16 in
let ToolRequirementV16 = shared.ToolRequirementV16 in

# ||| Parameterless verify strategy: a boolean, or an empty object.
let ParameterlessVerifyStrategyV16 =
  std.contract.any_of [
    Bool,
    std.contract.from_predicate (fun value =>
      std.is_record value && std.record.length value == 0
    ),
  ]
in

# ||| Sample denominator: a whole number at least 1 that the CAS can hold.
let VerifySampleDenominatorV16 =
  std.contract.from_predicate (fun value =>
    std.is_number value
      && value == std.number.floor value
      && value >= 1
      && value <= 4294967295
  )
in

# ||| Sample strategy: a boolean, or `{ denominator }`.
let SampleVerifyStrategyV16 =
  std.contract.any_of [
    Bool,
    { denominator | VerifySampleDenominatorV16 },
  ]
in

# ||| Stale timeout: a whole number of seconds at least 1.
let StaleVerifyTimeoutV16 =
  std.contract.from_predicate (fun value =>
    std.is_number value && value == std.number.floor value && value >= 1
  )
in

# ||| Stale strategy: a boolean, or `{ timeout_seconds }`.
let StaleVerifyStrategyV16 =
  std.contract.any_of [
    Bool,
    { timeout_seconds | StaleVerifyTimeoutV16 },
  ]
in

# ||| Verify-on-read policy object. Every strategy is optional: a partial
# ||| object keeps the defaults of the strategies it omits.
let VerifyOnReadConfigV16 = {
  always | ParameterlessVerifyStrategyV16 | optional,
  modified | ParameterlessVerifyStrategyV16 | optional,
  sample | SampleVerifyStrategyV16 | optional,
  stale | StaleVerifyStrategyV16 | optional,
}
in

# ||| A verify-on-read policy value: `false`, `true`, or the strategy object.
let VerifyOnReadValueV16 =
  std.contract.any_of [
    Bool,
    VerifyOnReadConfigV16,
  ]
in

# ||| Runtime path configuration.
# ||| Conductor-owned path fields are inherited from conductor runtime paths;
# ||| mediapm keeps only mediapm-only path fields.
let RuntimePathsConfigV16 = {
  # Conductor-owned (moved runtime.paths).
  step_outputs | String | optional,
  conductor_config | String | optional,
  conductor_generated_config | String | optional,
  conductor_state_config | String | optional,
  conductor_schema_dir | String | optional,
  env_file | String | optional,
  env_generated_file | String | optional,
  # Mediapm-only.
  mediapm_dir | String | optional,
  hierarchy_root_dir | String | optional,
  mediapm_state_config | String | optional,
  mediapm_schema_dir | String | optional,
}
in

# ||| Auth configuration (mirrors `AuthConfigLatest`).  Closed: no open `..` tail.
# ||| Runtime materialization configuration.
let RuntimeMaterializationConfigV16 = {
  strategy_order
    | Array (EnumV16 ["hardlink", "symlink", "reflink", "copy"])
    | optional,
  sanitize_paths | SanitizeNamesConfigV16 | optional,
}
in

# ||| Runtime lifecycle configuration (mirrors
# ||| `MediaRuntimeStorageLatest::lifecycle`).  Closed: no open `..` tail.
# ||| All but the metadata-cache TTL are conductor-owned.
let RuntimeLifecycleConfigV16 = {
  instance_ttl_seconds | IntegerNumberV16 | optional,
  conductor_maintenance_interval_seconds | IntegerNumberV16 | optional,
  cas_maintenance_interval_seconds | IntegerNumberV16 | optional,
  provisioned_tool_ttl_seconds | IntegerNumberV16 | optional,
  cas_reconstructed_cache_ttl_seconds | IntegerNumberV16 | optional,
  # ||| TTL of mediapm's local source-metadata cache, in seconds.
  mediapm_metadata_cache_ttl_seconds | IntegerNumberV16 | optional,
}
in

# ||| Runtime environment configuration (mirrors
# ||| `MediaRuntimeStorageLatest::environment`).  Closed: no open `..` tail.
let RuntimeEnvironmentConfigV16 = {
  platform_inherited_env_vars | {
    windows | Array NonEmptyStringV16 | optional,
    linux | Array NonEmptyStringV16 | optional,
    macos | Array NonEmptyStringV16 | optional,
  } | optional,
}
in

# ||| Conductor-owned runtime settings.
let RuntimeConductorConfigV16 = {
  provisioned_tool_payload_staging | PayloadStagingV16 | optional,
}
in

# ||| CAS read-verification settings shared with the conductor.
let RuntimeCasConfigV16 = {
  verify_on_read | VerifyOnReadValueV16 | optional,
}
in

# ||| Retention for written step-output run directories.
# |||
# ||| `null` means "never expire". Otherwise a whole, non-negative number of
# ||| seconds: a fractional or negative value is refused here instead of being
# ||| truncated or wrapped by the Rust side.
let NullableRetentionSecondsV16 = std.contract.any_of [
  std.contract.from_predicate (fun value => value == null),
  NonNegativeIntegerV16,
]
in

# ||| Step-output policy (mirrors `RuntimeStepOutputConfig`).
# |||
# ||| Both fields are optional: an absent field keeps the documented default
# ||| (`save` on, seven days of retention), so a document never has to spell
# ||| out a policy it agrees with.
let StepOutputConfigV16 = {
  save | Bool | optional,
  retention_seconds | NullableRetentionSecondsV16 | optional,
}
in

# ||| Instance-key secret policy (mirrors `InstanceKeySecretConfigLatest`).
# ||| Closed: a misspelt key must fail instead of restoring a default silently.
let InstanceKeySecretConfigV16 = {
  use_secret | Bool | optional,
  require_generated_format | Bool | optional,
}
in

# ||| Runtime storage (mirrors `MediaRuntimeStorage`).  Closed: no open `..`
# tail.  `tools` is read but never serialized by the boundary type (it holds
# requirements the document states at the top level), which is why the contract
# admits it; `cache_root_override` and `provisioned_tool_ttl_override` are not
# part of the document at all and are absent here.
let MediaRuntimeStorageV16 = {
  paths | RuntimePathsConfigV16 | default = {},
  materialization | RuntimeMaterializationConfigV16 | default = {},
  lifecycle | RuntimeLifecycleConfigV16 | default = {},
  environment | RuntimeEnvironmentConfigV16 | default = {},
  conductor | RuntimeConductorConfigV16 | default = {},
  cas | RuntimeCasConfigV16 | optional,
  step_outputs | StepOutputConfigV16 | optional,
  instance_key_secret | InstanceKeySecretConfigV16 | default = {},
  tools | { _ : ToolRequirementV16 } | default = {},
}
in

let _ParameterlessVerifyStrategyV16 = ParameterlessVerifyStrategyV16 in
let _VerifySampleDenominatorV16 = VerifySampleDenominatorV16 in
let _SampleVerifyStrategyV16 = SampleVerifyStrategyV16 in
let _StaleVerifyTimeoutV16 = StaleVerifyTimeoutV16 in
let _StaleVerifyStrategyV16 = StaleVerifyStrategyV16 in
let _VerifyOnReadConfigV16 = VerifyOnReadConfigV16 in
let _VerifyOnReadValueV16 = VerifyOnReadValueV16 in
let _RuntimePathsConfigV16 = RuntimePathsConfigV16 in
let _RuntimeMaterializationConfigV16 = RuntimeMaterializationConfigV16 in
let _RuntimeLifecycleConfigV16 = RuntimeLifecycleConfigV16 in
let _RuntimeEnvironmentConfigV16 = RuntimeEnvironmentConfigV16 in
let _RuntimeConductorConfigV16 = RuntimeConductorConfigV16 in
let _RuntimeCasConfigV16 = RuntimeCasConfigV16 in
let _NullableRetentionSecondsV16 = NullableRetentionSecondsV16 in
let _StepOutputConfigV16 = StepOutputConfigV16 in
let _InstanceKeySecretConfigV16 = InstanceKeySecretConfigV16 in
let _MediaRuntimeStorageV16 = MediaRuntimeStorageV16 in
{
  ParameterlessVerifyStrategyV16 = _ParameterlessVerifyStrategyV16,
  VerifySampleDenominatorV16 = _VerifySampleDenominatorV16,
  SampleVerifyStrategyV16 = _SampleVerifyStrategyV16,
  StaleVerifyTimeoutV16 = _StaleVerifyTimeoutV16,
  StaleVerifyStrategyV16 = _StaleVerifyStrategyV16,
  VerifyOnReadConfigV16 = _VerifyOnReadConfigV16,
  VerifyOnReadValueV16 = _VerifyOnReadValueV16,
  RuntimePathsConfigV16 = _RuntimePathsConfigV16,
  RuntimeMaterializationConfigV16 = _RuntimeMaterializationConfigV16,
  RuntimeLifecycleConfigV16 = _RuntimeLifecycleConfigV16,
  RuntimeEnvironmentConfigV16 = _RuntimeEnvironmentConfigV16,
  RuntimeConductorConfigV16 = _RuntimeConductorConfigV16,
  RuntimeCasConfigV16 = _RuntimeCasConfigV16,
  NullableRetentionSecondsV16 = _NullableRetentionSecondsV16,
  StepOutputConfigV16 = _StepOutputConfigV16,
  InstanceKeySecretConfigV16 = _InstanceKeySecretConfigV16,
  MediaRuntimeStorageV16 = _MediaRuntimeStorageV16,
}

# V16 document schema contracts for mediapm Nickel config (active version).
#
# STRICT closed-contract surface (S-C1..S-C7 shape): every record is closed
# (unknown fields are rejected at evaluation time instead of being silently
# dropped or passed through to the Rust deserializer), numeric fields that
# map to Rust integer types carry an integer guard, and string-enum fields
# map to the exact Rust enum wire values.
#
# This is the v16 assembler. Type contracts live in per-type modules:
# shared.ncl, document.ncl, runtime.ncl, hierarchy.ncl, auth.ncl, media.ncl.
# This file imports them, defines the v15->v16 migration, and exports the
# aggregate surface consumed by mod.ncl and Rust contract application.
#
# STRICT VERSION SEPARATION: this file is fully self-contained in its version
# role and uses exclusively `*V16`-suffixed contract names.  No `*V1`..`*V15`
# names, no shared or imported cross-version contracts.  `mod.ncl` is the only
# cross-version file and holds only the registry.

let shared = import "../shared/v16.ncl" in
let media = import "../media/v16.ncl" in
let hierarchy = import "../hierarchy/v16.ncl" in
let runtime = import "../runtime/v16.ncl" in
let auth = import "../auth/v16.ncl" in
let document = import "../document/v16.ncl" in

let MbidV16 = media.MbidV16 in
let IsrcV16 = media.IsrcV16 in
let DiscIdV16 = media.DiscIdV16 in
let IswcV16 = media.IswcV16 in
let MbidIntentV16 = media.MbidIntentV16 in
let IsrcIntentV16 = media.IsrcIntentV16 in
let DiscIdIntentV16 = media.DiscIdIntentV16 in
let IswcIntentV16 = media.IswcIntentV16 in
let MediaIdentifiersV16 = media.MediaIdentifiersV16 in
let MediaSourceSpecV16 = media.MediaSourceSpecV16 in
let MediaStepSpecV16 = media.MediaStepSpecV16 in
let OutputVariantValueV16 = media.OutputVariantValueV16 in

let HierarchyNodeV16 = hierarchy.HierarchyNodeV16 in

let PayloadStagingV16 = shared.PayloadStagingV16 in
let ConfigPayloadStagingV16 = shared.ConfigPayloadStagingV16 in
let ConfigVersionSpecV16 = shared.ConfigVersionSpecV16 in
let VersionSpecV16 = shared.VersionSpecV16 in
let ToolRequirementV16 = shared.ToolRequirementV16 in
let SanitizeNamesConfigV16 = shared.SanitizeNamesConfigV16 in

let MediaRuntimeStorageV16 = runtime.MediaRuntimeStorageV16 in
let InstanceKeySecretConfigV16 = runtime.InstanceKeySecretConfigV16 in
let StepOutputConfigV16 = runtime.StepOutputConfigV16 in
let RuntimeConductorConfigV16 = runtime.RuntimeConductorConfigV16 in

let AuthConfigV16 = auth.AuthConfigV16 in
let MediaPmDocumentV16 = document.MediaPmDocumentV16 in

# `let _x = x in { X = _x }`.
let _media_pm_document_v16 = MediaPmDocumentV16 in
let _config_version_spec_v16 = ConfigVersionSpecV16 in
let _version_spec_v16 = VersionSpecV16 in
let _tool_requirement_v16 = ToolRequirementV16 in
let _media_runtime_storage_v16 = MediaRuntimeStorageV16 in
let _hierarchy_node_v16 = HierarchyNodeV16 in
let _media_source_spec_v16 = MediaSourceSpecV16 in
let _media_step_spec_v16 = MediaStepSpecV16 in
let _output_variant_value_v16 = OutputVariantValueV16 in
let _sanitize_names_config_v16 = SanitizeNamesConfigV16 in
let _payload_staging_v16 = PayloadStagingV16 in
let _config_payload_staging_v16 = ConfigPayloadStagingV16 in
let _instance_key_secret_config_v16 = InstanceKeySecretConfigV16 in
let _step_output_config_v16 = StepOutputConfigV16 in
let _auth_config_v16 = AuthConfigV16 in
let _runtime_conductor_config_v16 = RuntimeConductorConfigV16 in

# ||| Migration edge INTO V16.
# |||
# ||| V16 moves conductor-owned payload staging to
# ||| `runtime.conductor.provisioned_tool_payload_staging`, renames
# ||| `runtime.materialization.materialization_preference_order` to
# ||| `strategy_order`, renames `path_sanitization` to `sanitize_paths`, drops
# ||| `verify_materialization`, and normalizes sanitize values
# ||| (`inherit`/null -> true).

let field_or_v16 = fun name fallback record =>
  if std.record.has_field name record then std.record.get name record else fallback
in

let drop_field_v16 = fun name record =>
  if std.record.has_field name record then std.record.remove name record else record
in

let migrate_sanitize_v16 = fun value =>
  if value == true || value == false then value
  else if std.is_record value then value
  else true
in

let migrate_sanitize_opt_v16 = fun name record =>
  if std.record.has_field name record then
    { "%{name}" = migrate_sanitize_v16 (std.record.get name record) }
  else
    {}
in

let rec migrate_hierarchy_node_v16 = fun node =>
  let children =
    if std.record.has_field "children" node then
      { children = std.array.map migrate_hierarchy_node_v16 node.children }
    else
      {}
  in
  let sanitize =
    if std.record.has_field "sanitize_names" node then
      { sanitize_names = migrate_sanitize_v16 node.sanitize_names }
    else
      {}
  in
  (drop_field_v16 "children" (drop_field_v16 "sanitize_names" node)) & sanitize & children
in

let migrate_v15_to_v16_fn = fun data =>
  let runtime = field_or_v16 "runtime" {} data in
  let materialization = field_or_v16 "materialization" {} runtime in
  let conductor = field_or_v16 "conductor" {} runtime in
  let sanitize =
    if std.record.has_field "sanitize_paths" materialization then
      migrate_sanitize_opt_v16 "sanitize_paths" materialization
    else
      migrate_sanitize_opt_v16 "path_sanitization" materialization
  in
  let strategy_order =
    if std.record.has_field "strategy_order" materialization then
      { strategy_order = materialization.strategy_order }
    else if std.record.has_field "materialization_preference_order" materialization then
      { materialization_preference_order = materialization.materialization_preference_order } |> (fun r => { strategy_order = r.materialization_preference_order })
    else
      {}
  in
  let payload_staging =
    if std.record.has_field "provisioned_tool_payload_staging" conductor then
      { provisioned_tool_payload_staging = conductor.provisioned_tool_payload_staging }
    else if std.record.has_field "payload_staging" materialization then
      { provisioned_tool_payload_staging = materialization.payload_staging }
    else
      {}
  in
  let materialization_v16 = {} & strategy_order & sanitize in
  let runtime_v16 =
    (drop_field_v16 "materialization" (drop_field_v16 "conductor" runtime))
    & { materialization = materialization_v16, conductor = ({} & payload_staging) }
  in
  let hierarchy =
    if std.record.has_field "hierarchy" data then
      { hierarchy = std.array.map migrate_hierarchy_node_v16 data.hierarchy }
    else
      {}
  in
  (drop_field_v16 "version" (drop_field_v16 "runtime" (drop_field_v16 "hierarchy" data)))
  & { version = 16, runtime = runtime_v16 } & hierarchy
in

{
  # ||| Validates one V16 mediapm document, filling in defaults.
  validate_document_v16 = fun document => document | _media_pm_document_v16,
  # ||| The V16 document envelope contract (unwrapped).
  envelope_contract_v16 = _media_pm_document_v16,
  # ||| Migrates one V15 document to V16.
  migrate_v15_to_v16 = migrate_v15_to_v16_fn,
  MbidV16 = MbidV16,
  IsrcV16 = IsrcV16,
  DiscIdV16 = DiscIdV16,
  IswcV16 = IswcV16,
  MbidIntentV16 = MbidIntentV16,
  IsrcIntentV16 = IsrcIntentV16,
  DiscIdIntentV16 = DiscIdIntentV16,
  IswcIntentV16 = IswcIntentV16,
  MediaIdentifiersV16 = MediaIdentifiersV16,
  PayloadStagingV16 = _payload_staging_v16,
  ConfigPayloadStagingV16 = _config_payload_staging_v16,
  InstanceKeySecretConfigV16 = _instance_key_secret_config_v16,
  AuthConfigV16 = _auth_config_v16,
  MediaPmDocumentV16 = _media_pm_document_v16,
  ConfigVersionSpecV16 = _config_version_spec_v16,
  VersionSpecV16 = _version_spec_v16,
  ToolRequirementV16 = _tool_requirement_v16,
  MediaRuntimeStorageV16 = _media_runtime_storage_v16,
  HierarchyNodeV16 = _hierarchy_node_v16,
  MediaSourceSpecV16 = _media_source_spec_v16,
  MediaStepSpecV16 = _media_step_spec_v16,
  OutputVariantValueV16 = _output_variant_value_v16,
  SanitizeNamesConfigV16 = _sanitize_names_config_v16,
  StepOutputConfigV16 = _step_output_config_v16,
  RuntimeConductorConfigV16 = _runtime_conductor_config_v16,
}

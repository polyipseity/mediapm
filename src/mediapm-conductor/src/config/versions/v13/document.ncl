# V13 document contracts for conductor Nickel config.
let runtime = import "../runtime/v13.ncl" in
let ConductorRuntimeConfigV12 = runtime.ConductorRuntimeConfigV12 in
let ConductorRuntimeConfigV13 = runtime.ConductorRuntimeConfigV13 in
let tools = import "../tools/v13.ncl" in
let ToolSpecV6 = tools.ToolSpecV6 in
let RejectBuiltinEnvVarsV6 = tools.RejectBuiltinEnvVarsV6 in
let workflows = import "../workflows/v13.ncl" in
let WorkflowSpecV6 = workflows.WorkflowSpecV6 in
let ExternalContentRefV6 = workflows.ExternalContentRefV6 in

# ||| Version marker for schema v12 (historical contract alias).
let VersionTwelveV12 = std.contract.from_predicate (fun value => value == 12) in

# ||| Version marker for this schema.
let VersionThirteenV13 = std.contract.from_predicate (fun value => value == 13) in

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

let _VersionTwelveV12 = VersionTwelveV12 in
let _VersionThirteenV13 = VersionThirteenV13 in
let _NickelDocumentV6 = NickelDocumentV6 in
let _NickelDocumentV12 = NickelDocumentV12 in
let _NickelDocumentV13 = NickelDocumentV13 in
{
  VersionTwelveV12 = _VersionTwelveV12,
  VersionThirteenV13 = _VersionThirteenV13,
  NickelDocumentV6 = _NickelDocumentV6,
  NickelDocumentV12 = _NickelDocumentV12,
  NickelDocumentV13 = _NickelDocumentV13,
}

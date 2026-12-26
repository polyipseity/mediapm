# V16 document contract for mediapm Nickel config.

let shared = import "../shared/v16.ncl" in
let IntegerNumberV16 = shared.IntegerNumberV16 in
let ToolRequirementV16 = shared.ToolRequirementV16 in
let media = import "../media/v16.ncl" in
let hierarchy = import "../hierarchy/v16.ncl" in
let runtime = import "../runtime/v16.ncl" in
let auth = import "../auth/v16.ncl" in
let MediaSourceSpecV16 = media.MediaSourceSpecV16 in
let HierarchyNodeV16 = hierarchy.HierarchyNodeV16 in
let MediaRuntimeStorageV16 = runtime.MediaRuntimeStorageV16 in
let AuthConfigV16 = auth.AuthConfigV16 in

# ||| mediapm V16 document (mirrors `MediaPmDocument`).  Closed: no open `..`
# tail.  `version` must be a non-negative integer.  No `state` field: state
# is managed separately via `state.json` and is not part of the V16 config
# surface.
let MediaPmDocumentV16 = {
  version | IntegerNumberV16,
  media | { _ : MediaSourceSpecV16 } | default = {},
  hierarchy | Array HierarchyNodeV16 | default = [],
  tools | { _ : ToolRequirementV16 } | default = {},
  runtime | MediaRuntimeStorageV16 | default = {},
  auth | AuthConfigV16 | default = {},
}
in

let _MediaPmDocumentV16 = MediaPmDocumentV16 in
{
  MediaPmDocumentV16 = _MediaPmDocumentV16,
}

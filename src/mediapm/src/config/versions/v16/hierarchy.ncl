# V16 hierarchy contracts for mediapm Nickel config.

let shared = import "../shared/v16.ncl" in
let PathV16 = shared.PathV16 in
let EnumV16 = shared.EnumV16 in
let RenameReplacementV16 = shared.RenameReplacementV16 in
let SanitizeNamesConfigV16 = shared.SanitizeNamesConfigV16 in

# ||| How a playlist renders an entry's path: relative to the playlist, or from
# ||| the library root. A word outside this set fails at load rather than
# ||| silently meaning relative.
let PlaylistOutputModeV16 = std.contract.from_predicate (
  fun v => v == "relative" || v == "absolute"
)
in

# ||| Hierarchy node (mirrors `HierarchyNode`).  Recursive via `let rec`.
let rec HierarchyNodeV16 = {
  path | PathV16 | default = "",
  kind | EnumV16 ["folder", "media", "media_folder", "playlist"],
  id | String | optional,
  media_id | String | optional,
  variant | String | optional,
  variants | Array String | default = [],
  rename_files | Array {
    pattern | String,
    replacement | RenameReplacementV16,
  } | default = [],
  format | EnumV16 ["m3u8", "pls", "xspf", "wpl", "asx"] | optional,
  ids | Array (std.contract.any_of [
    String,
    {
      id | String,
      # ||| How the entry's path is rendered: relative to the playlist, or from the
      # ||| library root. A word outside this set fails at load rather than silently
      # ||| meaning relative.
      path | PlaylistOutputModeV16 | optional,
    },
  ]) | default = [],
  sanitize_names | SanitizeNamesConfigV16 | optional,
  children | Array HierarchyNodeV16 | default = [],
}
in

let _PlaylistOutputModeV16 = PlaylistOutputModeV16 in
let _HierarchyNodeV16 = HierarchyNodeV16 in
{
  PlaylistOutputModeV16 = _PlaylistOutputModeV16,
  HierarchyNodeV16 = _HierarchyNodeV16,
}

# Shared Nickel schema contracts for mediapm config documents (S-C8).
#
# This module provides the versioned registry surface: the supported-version
# set, the current version, the `migrate_to` edge, and unversioned aliases
# into the current version's module.  Version-local contracts and migration
# edges are defined in `v1.ncl`, `v2.ncl`, `v3.ncl`, `v4.ncl`, `v5.ncl`,
# `v6.ncl`, `v7.ncl`, `v8.ncl`, `v9.ncl`, `v10.ncl`, `v11.ncl`, `v12.ncl`,
# `v13.ncl`, `v14.ncl`, `v15.ncl`, `v16.ncl`, `v17.ncl`, `v18.ncl`, `v19.ncl`,
# `v20.ncl`, and `v21.ncl` (each version file owns the migration into that
# version; this module only dispatches).
#
# STRICT VERSION SEPARATION: this is the only cross-version file.  It holds
# only the registry (version guards, `current_version`, `supported_versions`,
# `migrate_to` dispatch, unversioned aliases `validate_document` /
# `envelope_contract`); it defines no document contracts itself.

let v1_migration = import "v1.ncl" in
let v2_migration = import "v2.ncl" in
let v3_migration = import "v3.ncl" in
let v4_migration = import "v4.ncl" in
let v5_migration = import "v5.ncl" in
let v6_migration = import "v6.ncl" in
let v7_migration = import "v7.ncl" in
let v8_migration = import "v8.ncl" in
let v9_migration = import "v9.ncl" in
let v10_migration = import "v10.ncl" in
let v11_migration = import "v11.ncl" in
let v12_migration = import "v12.ncl" in
let v13_migration = import "v13.ncl" in
let v14_migration = import "v14.ncl" in
let v15_migration = import "v15.ncl" in
let v16_migration = import "v16.ncl" in
let v17_migration = import "v17.ncl" in
let v18_migration = import "v18.ncl" in
let v19_migration = import "v19.ncl" in
let v20_migration = import "v20.ncl" in
let v21_migration = import "v21.ncl" in

# ||| Version marker contract: any non-negative integer.  Guards fractional
# floats like 1.5 which the old `%typeof%`-based contract accepted.
let VersionContract = std.contract.from_predicate (
  fun value => std.is_number value && value >= 0 && std.number.is_integer value
)
in

# ||| Generic document envelope contract.
#
# All persisted mediapm documents must carry a top-level `version` field
# matching the supported set.
let DocumentEnvelopeContract = {
  version | VersionContract,
  ..
}
in

# ||| Numeric predicate accepting exactly the currently supported document
# versions (1 through 21).  Built with `std.contract.from_predicate` so it can
# be applied with `|` (a plain function used as a contract would receive the
# contract label instead of the value).
let SupportedVersion_pred =
  std.contract.from_predicate (
    fun version => version == 1 || version == 2 || version == 3 || version == 4 || version == 5 || version == 6 || version == 7 || version == 8 || version == 9 || version == 10 || version == 11 || version == 12 || version == 13 || version == 14 || version == 15 || version == 16 || version == 17 || version == 18 || version == 19 || version == 20 || version == 21
  )
in

# ||| Contract the dispatch falls through to when no arm matched.
#
# Every pair of supported versions has an arm below, so reaching it means this
# file lost one; failing loudly is what keeps a missing edge from silently
# migrating a document to the wrong shape.
let UnreachableMigrationPair =
  std.contract.from_predicate (fun _value => false)
in

# ||| Migration edge: identity when the requested version equals the
# document's version; otherwise dispatches to the target-version module that
# owns the edge.  This module never implements an edge itself.
let migrate_to_through_v13_fn = fun target_version data =>
  let version = data.version | SupportedVersion_pred in
  let target = target_version | SupportedVersion_pred in
  if version == target then
    data
  else if version == 1 && target == 2 then
    v2_migration.migrate_v1_to_v2 data
  else if version == 2 && target == 1 then
    v1_migration.migrate_v2_to_v1 data
  else if version == 1 && target == 3 then
    v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data)
  else if version == 3 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 data)
  else if version == 2 && target == 3 then
    v3_migration.migrate_v2_to_v3 data
  else if version == 3 && target == 2 then
    v2_migration.migrate_v3_to_v2 data
  else if version == 1 && target == 4 then
    v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data))
  else if version == 4 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 data))
  else if version == 2 && target == 4 then
    v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data)
  else if version == 4 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 data)
  else if version == 3 && target == 4 then
    v4_migration.migrate_v3_to_v4 data
  else if version == 4 && target == 3 then
    v3_migration.migrate_v4_to_v3 data
  else if version == 1 && target == 5 then
    v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data)))
  else if version == 5 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 data)))
  else if version == 2 && target == 5 then
    v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data))
  else if version == 5 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 data))
  else if version == 3 && target == 5 then
    v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data)
  else if version == 5 && target == 3 then
    v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 data)
  else if version == 4 && target == 5 then
    v5_migration.migrate_v4_to_v5 data
  else if version == 5 && target == 4 then
    v4_migration.migrate_v5_to_v4 data
  else if version == 1 && target == 6 then
    v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data))))
  else if version == 6 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 data))))
  else if version == 2 && target == 6 then
    v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data)))
  else if version == 6 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 data)))
  else if version == 3 && target == 6 then
    v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data))
  else if version == 6 && target == 3 then
    v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 data))
  else if version == 4 && target == 6 then
    v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data)
  else if version == 6 && target == 4 then
    v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 data)
  else if version == 5 && target == 6 then
    v6_migration.migrate_v5_to_v6 data
  else if version == 6 && target == 5 then
    v5_migration.migrate_v6_to_v5 data
  else if version == 1 && target == 7 then
    v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data)))))
  else if version == 7 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data)))))
  else if version == 2 && target == 7 then
    v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data))))
  else if version == 7 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data))))
  else if version == 3 && target == 7 then
    v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data)))
  else if version == 7 && target == 3 then
    v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data)))
  else if version == 4 && target == 7 then
    v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data))
  else if version == 7 && target == 4 then
    v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data))
  else if version == 5 && target == 7 then
    v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 data)
  else if version == 7 && target == 5 then
    v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data)
  else if version == 6 && target == 7 then
    v7_migration.migrate_v6_to_v7 data
  else if version == 7 && target == 6 then
    v6_migration.migrate_v7_to_v6 data
  else if version == 1 && target == 8 then
    v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data))))))
  else if version == 8 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 data))))))
  else if version == 2 && target == 8 then
    v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data)))))
  else if version == 8 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 data)))))
  else if version == 3 && target == 8 then
    v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data))))
  else if version == 8 && target == 3 then
    v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 data))))
  else if version == 4 && target == 8 then
    v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data)))
  else if version == 8 && target == 4 then
    v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 data)))
  else if version == 5 && target == 8 then
    v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 data))
  else if version == 8 && target == 5 then
    v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 data))
  else if version == 6 && target == 8 then
    v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 data)
  else if version == 8 && target == 6 then
    v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 data)
  else if version == 7 && target == 8 then
    v8_migration.migrate_v7_to_v8 data
  else if version == 8 && target == 7 then
    v7_migration.migrate_v8_to_v7 data
  else if version == 1 && target == 9 then
    v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data)))))))
  else if version == 9 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 data)))))))
  else if version == 2 && target == 9 then
    v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data))))))
  else if version == 9 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 data))))))
  else if version == 3 && target == 9 then
    v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data)))))
  else if version == 9 && target == 3 then
    v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 data)))))
  else if version == 4 && target == 9 then
    v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data))))
  else if version == 9 && target == 4 then
    v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 data))))
  else if version == 5 && target == 9 then
    v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 data)))
  else if version == 9 && target == 5 then
    v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 data)))
  else if version == 6 && target == 9 then
    v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 data))
  else if version == 9 && target == 6 then
    v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 data))
  else if version == 7 && target == 9 then
    v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 data)
  else if version == 9 && target == 7 then
    v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 data)
  else if version == 8 && target == 9 then
    v9_migration.migrate_v8_to_v9 data
  else if version == 9 && target == 8 then
    v8_migration.migrate_v9_to_v8 data
  else if version == 1 && target == 10 then
    v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data))))))))
  else if version == 10 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 data))))))))
  else if version == 2 && target == 10 then
    v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data)))))))
  else if version == 10 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 data)))))))
  else if version == 3 && target == 10 then
    v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data))))))
  else if version == 10 && target == 3 then
    v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 data))))))
  else if version == 4 && target == 10 then
    v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data)))))
  else if version == 10 && target == 4 then
    v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 data)))))
  else if version == 5 && target == 10 then
    v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 data))))
  else if version == 10 && target == 5 then
    v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 data))))
  else if version == 6 && target == 10 then
    v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 data)))
  else if version == 10 && target == 6 then
    v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 data)))
  else if version == 7 && target == 10 then
    v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 data))
  else if version == 10 && target == 7 then
    v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 data))
  else if version == 8 && target == 10 then
    v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 data)
  else if version == 10 && target == 8 then
    v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 data)
  else if version == 9 && target == 10 then
    v10_migration.migrate_v9_to_v10 data
  else if version == 10 && target == 9 then
    v9_migration.migrate_v10_to_v9 data
  else if version == 1 && target == 11 then
    v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data)))))))))
  else if version == 11 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 data)))))))))
  else if version == 2 && target == 11 then
    v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data))))))))
  else if version == 11 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 data))))))))
  else if version == 3 && target == 11 then
    v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data)))))))
  else if version == 11 && target == 3 then
    v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 data)))))))
  else if version == 4 && target == 11 then
    v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data))))))
  else if version == 11 && target == 4 then
    v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 data))))))
  else if version == 5 && target == 11 then
    v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 data)))))
  else if version == 11 && target == 5 then
    v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 data)))))
  else if version == 6 && target == 11 then
    v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 data))))
  else if version == 11 && target == 6 then
    v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 data))))
  else if version == 7 && target == 11 then
    v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 data)))
  else if version == 11 && target == 7 then
    v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 data)))
  else if version == 8 && target == 11 then
    v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 data))
  else if version == 11 && target == 8 then
    v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 data))
  else if version == 9 && target == 11 then
    v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 data)
  else if version == 11 && target == 9 then
    v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 data)
  else if version == 10 && target == 11 then
    v11_migration.migrate_v10_to_v11 data
  else if version == 11 && target == 10 then
    v10_migration.migrate_v11_to_v10 data
  else if version == 1 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data))))))))))
  else if version == 12 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data))))))))))
  else if version == 2 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data)))))))))
  else if version == 12 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data)))))))))
  else if version == 3 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data))))))))
  else if version == 12 && target == 3 then
    v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data))))))))
  else if version == 4 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data)))))))
  else if version == 12 && target == 4 then
    v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data)))))))
  else if version == 5 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 data))))))
  else if version == 12 && target == 5 then
    v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data))))))
  else if version == 6 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 data)))))
  else if version == 12 && target == 6 then
    v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data)))))
  else if version == 7 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 data))))
  else if version == 12 && target == 7 then
    v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data))))
  else if version == 8 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 data)))
  else if version == 12 && target == 8 then
    v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data)))
  else if version == 9 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 data))
  else if version == 12 && target == 9 then
    v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data))
  else if version == 10 && target == 12 then
    v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 data)
  else if version == 12 && target == 10 then
    v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 data)
  else if version == 11 && target == 12 then
    v12_migration.migrate_v11_to_v12 data
  else if version == 12 && target == 11 then
    v11_migration.migrate_v12_to_v11 data
  else if version == 1 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 (data))))))))))))
  else if version == 13 && target == 1 then
    v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data))))))))))))
  else if version == 2 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (data)))))))))))
  else if version == 13 && target == 2 then
    v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data)))))))))))
  else if version == 3 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (data))))))))))
  else if version == 13 && target == 3 then
    v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data))))))))))
  else if version == 4 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (data)))))))))
  else if version == 13 && target == 4 then
    v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data)))))))))
  else if version == 5 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (data))))))))
  else if version == 13 && target == 5 then
    v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data))))))))
  else if version == 6 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (data)))))))
  else if version == 13 && target == 6 then
    v6_migration.migrate_v7_to_v6 (v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data)))))))
  else if version == 7 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (data))))))
  else if version == 13 && target == 7 then
    v7_migration.migrate_v8_to_v7 (v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data))))))
  else if version == 8 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (v9_migration.migrate_v8_to_v9 (data)))))
  else if version == 13 && target == 8 then
    v8_migration.migrate_v9_to_v8 (v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data)))))
  else if version == 9 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (v10_migration.migrate_v9_to_v10 (data))))
  else if version == 13 && target == 9 then
    v9_migration.migrate_v10_to_v9 (v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data))))
  else if version == 10 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (v11_migration.migrate_v10_to_v11 (data)))
  else if version == 13 && target == 10 then
    v10_migration.migrate_v11_to_v10 (v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data)))
  else if version == 11 && target == 13 then
    v13_migration.migrate_v12_to_v13 (v12_migration.migrate_v11_to_v12 (data))
  else if version == 13 && target == 11 then
    v11_migration.migrate_v12_to_v11 (v12_migration.migrate_v13_to_v12 (data))
  else if version == 12 && target == 13 then
    v13_migration.migrate_v12_to_v13 (data)
  else if version == 13 && target == 12 then
    v12_migration.migrate_v13_to_v12 (data)
  else
    data | UnreachableMigrationPair
in

# ||| Migration edge over the whole supported set: the V15 hops wrap the
# ||| V14 registry, so every pair keeps one implementation.
let migrate_to_through_v14_fn = fun target_version data =>
  let version = data.version | SupportedVersion_pred in
  let target = target_version | SupportedVersion_pred in
  if version == 14 && target == 14 then
    data
  else if version == 14 then
    migrate_to_through_v13_fn target (v13_migration.migrate_v14_to_v13 data)
  else if target == 14 then
    v14_migration.migrate_v13_to_v14 (migrate_to_through_v13_fn 13 data)
  else
    migrate_to_through_v13_fn target data
in

# ||| Migration edge over the whole supported set: the V15 hops wrap the
# ||| V14 registry, so every pair keeps one implementation.
let migrate_to_through_v15_fn = fun target_version data =>
  let version = data.version | SupportedVersion_pred in
  let target = target_version | SupportedVersion_pred in
  if version == 15 && target == 15 then
    data
  else if version == 15 then
    migrate_to_through_v14_fn target (v14_migration.migrate_v15_to_v14 data)
  else if target == 15 then
    v15_migration.migrate_v14_to_v15 (migrate_to_through_v14_fn 14 data)
  else
    migrate_to_through_v14_fn target data
in

# ||| Migration edge over the whole supported set: the V16 hops wrap the
# ||| V15 registry, so every pair keeps one implementation.
let migrate_to_through_v16_fn = fun target_version data =>
  let version = data.version | SupportedVersion_pred in
  let target = target_version | SupportedVersion_pred in
  if version == 16 && target == 16 then
    data
  else if version == 16 then
    migrate_to_through_v15_fn target (v15_migration.migrate_v16_to_v15 data)
  else if target == 16 then
    v16_migration.migrate_v15_to_v16 (migrate_to_through_v15_fn 15 data)
  else
    migrate_to_through_v15_fn target data
in

# ||| Migration edge over the whole supported set: the V17 hops wrap the
# ||| V16 registry, so every pair keeps one implementation.
let migrate_to_through_v17_fn = fun target_version data =>
  let version = data.version | SupportedVersion_pred in
  let target = target_version | SupportedVersion_pred in
  if version == 17 && target == 17 then
    data
  else if version == 17 then
    migrate_to_through_v16_fn target (v16_migration.migrate_v17_to_v16 data)
  else if target == 17 then
    v17_migration.migrate_v16_to_v17 (migrate_to_through_v16_fn 16 data)
  else
    migrate_to_through_v16_fn target data
in

# ||| Migration edge over the whole supported set: the V18 hops wrap the
# ||| V17 registry, so every pair keeps one implementation.
let migrate_to_through_v18_fn = fun target_version data =>
  let version = data.version | SupportedVersion_pred in
  let target = target_version | SupportedVersion_pred in
  if version == 18 && target == 18 then
    data
  else if version == 18 then
    migrate_to_through_v17_fn target (v17_migration.migrate_v18_to_v17 data)
  else if target == 18 then
    v18_migration.migrate_v17_to_v18 (migrate_to_through_v17_fn 17 data)
  else
    migrate_to_through_v17_fn target data
in

# ||| Migration edge over the whole supported set: the V19 hops wrap the
# ||| V18 registry, so every pair keeps one implementation.
let migrate_to_through_v19_fn = fun target_version data =>
  let version = data.version | SupportedVersion_pred in
  let target = target_version | SupportedVersion_pred in
  if version == 19 && target == 19 then
    data
  else if version == 19 then
    migrate_to_through_v18_fn target (v18_migration.migrate_v19_to_v18 data)
  else if target == 19 then
    v19_migration.migrate_v18_to_v19 (migrate_to_through_v18_fn 18 data)
  else
    migrate_to_through_v18_fn target data
in

# ||| Migration edge over the whole supported set: the V20 hops wrap the
# ||| V19 registry, so every pair keeps one implementation.
let migrate_to_through_v20_fn = fun target_version data =>
  let version = data.version | SupportedVersion_pred in
  let target = target_version | SupportedVersion_pred in
  if version == 20 && target == 20 then
    data
  else if version == 20 then
    migrate_to_through_v19_fn target (v20_migration.migrate_v20_to_v19 data)
  else if target == 20 then
    v20_migration.migrate_v19_to_v20 (migrate_to_through_v19_fn 19 data)
  else
    migrate_to_through_v19_fn target data
in

# ||| Migration edge over the whole supported set: the V21 hops wrap the
# ||| V20 registry, so every pair keeps one implementation.
let migrate_to_fn = fun target_version data =>
  let version = data.version | SupportedVersion_pred in
  let target = target_version | SupportedVersion_pred in
  if version == 21 && target == 21 then
    data
  else if version == 21 then
    migrate_to_through_v20_fn target (v21_migration.migrate_v21_to_v20 data)
  else if target == 21 then
    v21_migration.migrate_v20_to_v21 (migrate_to_through_v20_fn 20 data)
  else
    migrate_to_through_v20_fn target data
in

# Record-field shorthand (`{ VersionContract, }`) self-references the field
# and fails with "missing definition", so contract values are aliased under
# distinct names and bound explicitly.  Literal exports (current_version,
# supported_versions) are inlined directly.
let _version_contract = VersionContract in
let _document_envelope_contract = DocumentEnvelopeContract in

{
  VersionContract = _version_contract,
  DocumentEnvelopeContract = _document_envelope_contract,

  SupportedVersion = SupportedVersion_pred,
  current_version = (21 | SupportedVersion_pred),
  supported_versions = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21],

  migrate_to = migrate_to_fn,

  # ||| Unversioned aliases resolve to the active (V21) module.
  validate_document = v21_migration.validate_document_v21,
  envelope_contract = v21_migration.envelope_contract_v21,
}

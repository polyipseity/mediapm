# Migration registry for persisted Conductor Nickel documents.
#
# Design constraints:
# - The version graph is explicit and finite.
# - Unknown versions must fail contract validation rather than coerce.
# - All version files must be present in the workspace alongside mod.ncl.
let SupportedVersion_pred =
  std.contract.from_predicate (fun value =>
    value == 1 || value == 2 || value == 3 || value == 4 || value == 5 || value == 6 || value == 7 || value == 8 || value == 9 || value == 10 || value == 11 || value == 12 || value == 13 || value == 14 || value == 15 || value == 16 || value == 17
  )
in

let v17_migration = import "v17.ncl" in
let v16_migration = import "v16.ncl" in
let v15_migration = import "v15.ncl" in
let v14_migration = import "v14.ncl" in
let v13_migration = import "v13.ncl" in
let v12_migration = import "v12.ncl" in
let v11_migration = import "v11.ncl" in
let v10_migration = import "v10.ncl" in
let v9_migration = import "v9.ncl" in
let v8_migration = import "v8.ncl" in
let v7_migration = import "v7.ncl" in
let v6_migration = import "v6.ncl" in
let v5_migration = import "v5.ncl" in
let v4_migration = import "v4.ncl" in
let v3_migration = import "v3.ncl" in
let v2_migration = import "v2.ncl" in
let v1_migration = import "v1.ncl" in

# Each hop is written out rather than chained through an index, so a version
# pair with no defined migration fails loudly instead of silently landing on
# some other hop's output. Every pair of supported versions is handled above;
# the final branch exists because `if` is an expression, and it is a contract
# that no value satisfies so a newly supported version cannot reach it without
# being noticed.
let UnreachableMigrationPair =
  std.contract.from_predicate (fun value => false)
in

let migrate_to_v9_fn = fun requested_version =>
  fun data =>
    let version = data.version | SupportedVersion_pred in
    let target = requested_version | SupportedVersion_pred in
    if version == target then
      data
    else if version == 1 && target == 2 then
      v2_migration.migrate_v1_to_v2 data
    else if version == 2 && target == 1 then
      v1_migration.migrate_v2_to_v1 data
    else if version == 2 && target == 3 then
      v3_migration.migrate_v2_to_v3 data
    else if version == 3 && target == 2 then
      v2_migration.migrate_v3_to_v2 data
    else if version == 1 && target == 3 then
      v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data)
    else if version == 3 && target == 1 then
      v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 data)
    else if version == 3 && target == 4 then
      v4_migration.migrate_v3_to_v4 data
    else if version == 4 && target == 3 then
      v3_migration.migrate_v4_to_v3 data
    else if version == 2 && target == 4 then
      v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data)
    else if version == 4 && target == 2 then
      v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 data)
    else if version == 1 && target == 4 then
      v4_migration.migrate_v3_to_v4
        (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data))
    else if version == 4 && target == 1 then
      v1_migration.migrate_v2_to_v1
        (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 data))
    else if version == 4 && target == 5 then
      v5_migration.migrate_v4_to_v5 data
    else if version == 5 && target == 4 then
      v4_migration.migrate_v5_to_v4 data
    else if version == 3 && target == 5 then
      v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data)
    else if version == 5 && target == 3 then
      v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 data)
    else if version == 2 && target == 5 then
      v5_migration.migrate_v4_to_v5
        (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data))
    else if version == 5 && target == 2 then
      v2_migration.migrate_v3_to_v2
        (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 data))
    else if version == 1 && target == 5 then
      v5_migration.migrate_v4_to_v5
        (v4_migration.migrate_v3_to_v4
          (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data)))
    else if version == 5 && target == 1 then
      v1_migration.migrate_v2_to_v1
        (v2_migration.migrate_v3_to_v2
          (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 data)))
    else if version == 5 && target == 6 then
      v6_migration.migrate_v5_to_v6 data
    else if version == 6 && target == 5 then
      v5_migration.migrate_v6_to_v5 data
    else if version == 4 && target == 6 then
      v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data)
    else if version == 6 && target == 4 then
      v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 data)
    else if version == 3 && target == 6 then
      v6_migration.migrate_v5_to_v6
        (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data))
    else if version == 6 && target == 3 then
      v3_migration.migrate_v4_to_v3
        (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 data))
    else if version == 2 && target == 6 then
      v6_migration.migrate_v5_to_v6
        (v5_migration.migrate_v4_to_v5
          (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data)))
    else if version == 6 && target == 2 then
      v2_migration.migrate_v3_to_v2
        (v3_migration.migrate_v4_to_v3
          (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 data)))
    else if version == 1 && target == 6 then
      v6_migration.migrate_v5_to_v6
        (v5_migration.migrate_v4_to_v5
          (v4_migration.migrate_v3_to_v4
            (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data))))
    else if version == 6 && target == 7 then
      v7_migration.migrate_v6_to_v7 data
    else if version == 7 && target == 6 then
      v6_migration.migrate_v7_to_v6 data
    else if version == 5 && target == 7 then
      v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 data)
    else if version == 7 && target == 5 then
      v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data)
    else if version == 4 && target == 7 then
      v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data))
    else if version == 7 && target == 4 then
      v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data))
    else if version == 3 && target == 7 then
      v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data)))
    else if version == 7 && target == 3 then
      v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data)))
    else if version == 2 && target == 7 then
      v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data))))
    else if version == 7 && target == 2 then
      v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data))))
    else if version == 1 && target == 7 then
      v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data)))))
    else if version == 7 && target == 1 then
      v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 data)))))
    else if version == 6 && target == 1 then
      v1_migration.migrate_v2_to_v1
        (v2_migration.migrate_v3_to_v2
          (v3_migration.migrate_v4_to_v3
            (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 data))))
    else if version == 7 && target == 8 then
      v8_migration.migrate_v7_to_v8 data
    else if version == 8 && target == 7 then
      v8_migration.migrate_v8_to_v7 data
    else if version == 6 && target == 8 then
      v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 data)
    else if version == 8 && target == 6 then
      v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 data)
    else if version == 5 && target == 8 then
      v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 data))
    else if version == 8 && target == 5 then
      v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 data))
    else if version == 4 && target == 8 then
      v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data)))
    else if version == 8 && target == 4 then
      v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 data)))
    else if version == 3 && target == 8 then
      v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data))))
    else if version == 8 && target == 3 then
      v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 data))))
    else if version == 2 && target == 8 then
      v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data)))))
    else if version == 8 && target == 2 then
      v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 data)))))
    else if version == 1 && target == 8 then
      v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data))))))
    else if version == 8 && target == 1 then
      v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 data))))))
    else if version == 1 && target == 9 then
      v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 (v2_migration.migrate_v1_to_v2 data)))))))
    else if version == 2 && target == 9 then
      v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 (v3_migration.migrate_v2_to_v3 data))))))
    else if version == 3 && target == 9 then
      v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 (v4_migration.migrate_v3_to_v4 data)))))
    else if version == 4 && target == 9 then
      v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 (v5_migration.migrate_v4_to_v5 data))))
    else if version == 5 && target == 9 then
      v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 (v6_migration.migrate_v5_to_v6 data)))
    else if version == 6 && target == 9 then
      v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 (v7_migration.migrate_v6_to_v7 data))
    else if version == 7 && target == 9 then
      v9_migration.migrate_v8_to_v9 (v8_migration.migrate_v7_to_v8 data)
    else if version == 8 && target == 9 then
      v9_migration.migrate_v8_to_v9 (data)
    else if version == 9 && target == 1 then
      v1_migration.migrate_v2_to_v1 (v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 (v9_migration.migrate_v9_to_v8 data)))))))
    else if version == 9 && target == 2 then
      v2_migration.migrate_v3_to_v2 (v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 (v9_migration.migrate_v9_to_v8 data))))))
    else if version == 9 && target == 3 then
      v3_migration.migrate_v4_to_v3 (v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 (v9_migration.migrate_v9_to_v8 data)))))
    else if version == 9 && target == 4 then
      v4_migration.migrate_v5_to_v4 (v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 (v9_migration.migrate_v9_to_v8 data))))
    else if version == 9 && target == 5 then
      v5_migration.migrate_v6_to_v5 (v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 (v9_migration.migrate_v9_to_v8 data)))
    else if version == 9 && target == 6 then
      v6_migration.migrate_v7_to_v6 (v8_migration.migrate_v8_to_v7 (v9_migration.migrate_v9_to_v8 data))
    else if version == 9 && target == 7 then
      v8_migration.migrate_v8_to_v7 (v9_migration.migrate_v9_to_v8 data)
    else if version == 9 && target == 8 then
      v9_migration.migrate_v9_to_v8 data
    else
      data | UnreachableMigrationPair
in

# ||| Migration edge over the full ladder.
# |||
# ||| v10 is reached through v9: every pair below v10 is already defined by
# ||| `migrate_to_v9_fn`, and v10 owns only the hop to and from v9. Chaining
# ||| through one defined edge keeps a newly supported version from needing a
# ||| branch per older version, while a missing hop still fails loudly (the
# ||| migration function it names would not exist).
let migrate_to_v10_fn = fun requested_version => fun data =>
  let version = data.version | SupportedVersion_pred in
  let target = requested_version | SupportedVersion_pred in
  if version == target then
    data
  else if target == 10 then
    v10_migration.migrate_v9_to_v10 (migrate_to_v9_fn 9 data)
  else if version == 10 then
    migrate_to_v9_fn target (v10_migration.migrate_v10_to_v9 data)
  else
    migrate_to_v9_fn target data
in

# ||| Migration edge over the full ladder.
# |||
# ||| v11 is reached through v10: every pair below v11 is already defined by
# ||| `migrate_to_v10_fn`, and v11 owns only the hop to and from v10.
let migrate_to_v11_fn = fun requested_version => fun data =>
  let version = data.version | SupportedVersion_pred in
  let target = requested_version | SupportedVersion_pred in
  if version == target then
    data
  else if target == 11 then
    v11_migration.migrate_v10_to_v11 (migrate_to_v10_fn 10 data)
  else if version == 11 then
    migrate_to_v10_fn target (v11_migration.migrate_v11_to_v10 data)
  else
    migrate_to_v10_fn target data
in

# ||| Migration edge over the full ladder.
# |||
# ||| v12 is reached through v11: every pair below v12 is already defined by
# ||| `migrate_to_v11_fn`, and v12 owns only the hop to and from v11.
let migrate_to_v12_fn = fun requested_version => fun data =>
  let version = data.version | SupportedVersion_pred in
  let target = requested_version | SupportedVersion_pred in
  if version == target then
    data
  else if target == 12 then
    v12_migration.migrate_v11_to_v12 (migrate_to_v11_fn 11 data)
  else if version == 12 then
    migrate_to_v11_fn target (v12_migration.migrate_v12_to_v11 data)
  else
    migrate_to_v11_fn target data
in

# ||| Migration edge over the full ladder.
# |||
# ||| v13 is reached through v12: every pair below v13 is already defined by
# ||| `migrate_to_v12_fn`, and v13 owns only the hop to and from v12.
let migrate_to_v13_fn = fun requested_version => fun data =>
  let version = data.version | SupportedVersion_pred in
  let target = requested_version | SupportedVersion_pred in
  if version == target then
    data
  else if target == 13 then
    v13_migration.migrate_v12_to_v13 (migrate_to_v12_fn 12 data)
  else if version == 13 then
    migrate_to_v12_fn target (v13_migration.migrate_v13_to_v12 data)
  else
    migrate_to_v12_fn target data
in

# ||| Migration edge over the full ladder.
# |||
# ||| v14 is reached through v13: every pair below v14 is already defined by
# ||| `migrate_to_v13_fn`, and v14 owns only the hop to and from v13.
let migrate_to_v14_fn = fun requested_version => fun data =>
  let version = data.version | SupportedVersion_pred in
  let target = requested_version | SupportedVersion_pred in
  if version == target then
    data
  else if target == 14 then
    v14_migration.migrate_v13_to_v14 (migrate_to_v13_fn 13 data)
  else if version == 14 then
    migrate_to_v13_fn target (v14_migration.migrate_v14_to_v13 data)
  else
    migrate_to_v13_fn target data
in

# ||| Migration edge over the full ladder.
# |||
# ||| v15 is reached through v14: every pair below v15 is already defined by
# ||| `migrate_to_v14_fn`, and v15 owns only the hop to and from v14.
let migrate_to_v15_fn = fun requested_version => fun data =>
  let version = data.version | SupportedVersion_pred in
  let target = requested_version | SupportedVersion_pred in
  if version == target then
    data
  else if target == 15 then
    v15_migration.migrate_v14_to_v15 (migrate_to_v14_fn 14 data)
  else if version == 15 then
    migrate_to_v14_fn target (v15_migration.migrate_v15_to_v14 data)
  else
    migrate_to_v14_fn target data
in

# ||| Migration edge over the full ladder.
# |||
# ||| v16 is reached through v15: every pair below v16 is already defined by
# ||| `migrate_to_v15_fn`, and v16 owns only the hop to and from v15.
let migrate_to_v16_fn = fun requested_version => fun data =>
  let version = data.version | SupportedVersion_pred in
  let target = requested_version | SupportedVersion_pred in
  if version == target then
    data
  else if target == 16 then
    v16_migration.migrate_v15_to_v16 (migrate_to_v15_fn 15 data)
  else if version == 16 then
    migrate_to_v15_fn target (v16_migration.migrate_v16_to_v15 data)
  else
    migrate_to_v15_fn target data
in

# ||| Migration edge over the full ladder.
# |||
# ||| v17 is reached through v16: every pair below v17 is already defined by
# ||| `migrate_to_v16_fn`, and v17 owns only the hop to and from v16.
let migrate_to_fn = fun requested_version => fun data =>
  let version = data.version | SupportedVersion_pred in
  let target = requested_version | SupportedVersion_pred in
  if version == target then
    data
  else if target == 17 then
    v17_migration.migrate_v16_to_v17 (migrate_to_v16_fn 16 data)
  else if version == 17 then
    migrate_to_v16_fn target (v17_migration.migrate_v17_to_v16 data)
  else
    migrate_to_v16_fn target data
in

let current_version_val = (17 | SupportedVersion_pred) in
let supported_versions_val = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17] in

{
  current_version = current_version_val,
  supported_versions = supported_versions_val,
  migrate_to = migrate_to_fn,
  SupportedVersion = SupportedVersion_pred,
  # ||| Unversioned alias for the latest-schema document validator.
  validate_document = v17_migration.validate_document_v17,
  # ||| Unversioned alias for the latest-schema envelope contract.
  envelope_contract = v17_migration.envelope_contract_v17,
}

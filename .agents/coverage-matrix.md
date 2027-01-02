# Coverage matrix

`[covered]` means a named test asserts the claim. `[by-design]` means named evidence stands in for a test (compiler, gate, code, or document).

## Document config value carriers and typed defaults

- Document config value carriers: `Value::Raw<T>` distinguishes absence from explicit statement (miss... — `value::tests::missing_round_trips_through_field_serde`, `value::tests::stated_round_trips_through_field_serde` [covered]
- Document config value carriers: `Value::Resolved<T>` carries effective value + origin; explicit-equ... — `value::tests::resolve_maps_missing_to_default_and_stated_to_explicit`, `value::tests::explicit_equal_to_default_stays_stated`, `value::tests::materialize_makes_default_explicit` [covered]
- Document config value carriers: Stated parsing/validation is fallible; empty required strings rejected — `value::tests::resolve_with_validates_stated_and_defaults_missing`, `value::tests::raw_try_map_stated_preserves_missing` [covered]
- Typed-default completion, uv CI Python, example independence: Mediapm and conductor document-config fields use typed `Value::Raw/Resolved`... — `value::tests::*`, `src/mediapm-utils/src/value.rs`, `source_types`, `Value::Raw`, `hierarchy_types` [covered]
- Typed-default completion, uv CI Python, example independence: Legacy workspace `$schema` writers use the `schemas/` layout (no `.mediapm/co... — `default_auth_schema_ref_uses_schemas_layout`, `src/mediapm/src/auth/store.rs`, `metadata_cache_writes_relative_schema_ref_and_resolves_exported_schema` [covered]
- Typed-default completion, uv CI Python, example independence: Mediapm `v14->v13` `verify_on_read` migration keeps the documented narrow kno... — `v13_v14_round_trip_preserves_verify_on_read_flag_presence`, `verify_on_read_booleans_and_partials_fold_into_the_v13_list`, `src/mediapm/src/config/versions/mod.rs` [covered]
- Typed-default completion, uv CI Python, example independence: Full mediapm/conductor migration-ladder presence audit (both directions, ever... — `mediapm::config::versions::tests::adjacent_hop_migrations_preserve_minimal_document_omission` [covered]

## Progress contract (budget, exact output, screen ownership)

- MultiItemBudget architecture: MultiItemBudget struct (new, with_capacity, add_item, item_count, s... — `new_creates_empty`, `with_capacity_pre_allocates`, `add_item_increases_count`, `add_item_sets_initial_total` [covered]
- MultiItemBudget architecture: MultiItemBudget aggregate() for progress bars — `aggregate_sums_all_items`, `aggregate_indeterminate_items_contribute_zero` [covered]
- MultiItemBudget architecture: MultiItemBudget concurrent safety (Send + Sync) — `concurrent_read_write_no_data_races`, `send_sync_trait_bounds`, `clone_shares_items_and_progress` [covered]
- MultiItemBudget architecture: MultiItemBudget hard-invariant assertions (pos ≤ total per item) — `set_total_panics_below_position`, `advance_panics_on_overflow`, `set_pos_panics_on_exceed_total`, `set_pos_panics_on_decrease` [covered]
- Progress output exact-output matching: Test module — see source [covered]
- Progress output exact-output matching: `consumer.rs` — bar retention, parallel worker output, recycled slots — see source [covered]
- Progress output exact-output matching: `debug.rs` — JSONL debug sink frames and the env-var file sink — see source [covered]
- Progress terminal and screen ownership: S1 — `ProgressTerminal` owns the term, the gate, the ticker, and pre-roll; a... — `screen_bars_reach_the_terminal_draw_target`, `sequential_screens_share_one_draw_target`, `terminal_without_screen_draws_nothing`, `progress/tests/terminal.rs` [covered]
- Progress terminal and screen ownership: S1 — `ProgressBarHandle` (renamed from `TrackedHandle`) is the per-bar state... — `tracked_handle_new_creates_handle_with_total`, `tracked_handle_snapshot_fields_match`, `progress/tests/state.rs`, `recording_handle_set_prefix_components_ops` [covered]
- Progress terminal and screen ownership: S2 — a second live screen panics naming the live one — `second_live_screen_panics`, `progress/tests/terminal.rs` [covered]
- Progress terminal and screen ownership: S2 — using a screen after its `join()` panics — `add_bar_after_join_panics`, `progress/tests/screen.rs` [covered]

## Workflow/materialization screens, post-finish/exit, sync budgets

- Conductor workflow progress screen: `RunWorkflowOptions.progress_group` field is `#[cfg(feature = "progress")]` a... — `RunWorkflowOptions::default()` [by-design]
- Conductor workflow progress screen: Coordinator passes the overall bar to the caller's screen with no label of it... — `overall_row_installs_no_label_and_sets_total_once`, `single_step_success_progress_ops`, `two_step_sequential_levels_progress_ops`, `tests/int/workflow_progress.rs` [covered]
- Conductor workflow progress screen: Per-worker child bar created before dispatch, seeded `idle` and labelled with... — `single_step_success_progress_ops`, `two_step_same_level_success_progress_ops`, `three_step_same_level_progress_ops` [covered]
- Conductor workflow progress screen: Per-step success finishes, a final failure surfaces `[F]`, a pending retry su... — `single_step_success_progress_ops`, `retry_exhausted_progress_ops`, `retry_then_succeed_progress_ops`, `retry_releases_the_worker_for_the_re_dispatched_attempt` [covered]
- Conductor workflow progress screen: Overall bar finishes `finish_error` on failures/blocked, `finish_warning` whe... — `single_step_success_progress_ops`, `overall_bar_suffix_no_failed_on_success`, `overall_bar_finishes_error_when_a_step_failed` [covered]
- Mediapm materialization progress screen: `sync_hierarchy_until` (production; the tests drive its `#[cfg(test)]` wrappe... — `sync_hierarchy_with_single_media_produces_progress_ops`, `sync_hierarchy_with_empty_hierarchy_no_progress_ops`, `src/mediapm/src/materializer/mod.rs` [covered]
- Mediapm materialization progress screen: A per-entry row opens on the variant its selector resolved and installs the m... — `sync_hierarchy_with_single_media_produces_progress_ops`, `test_file` [covered]
- Mediapm materialization progress screen: No rendered row on this screen names a phase — `no_rendered_row_names_a_phase_tag`, `src/mediapm/src/materializer/progress_labels.rs` [covered]
- Mediapm materialization progress screen: A row's total is the number of advances it makes, so the fraction counts work... — `an_entry_row_total_is_the_number_of_advances_it_makes`, `src/mediapm/src/materializer/tests_entry_row_total.rs` [covered]
- Post-finish summary lines and the sync exit status: The sync report's materialize line is `Error` when `missing_paths > 0`, `Succ... — `materialization_phase_line_is_an_error_when_a_path_is_missing`, `materialization_phase_line_is_a_success_when_no_path_is_missing` [covered]
- Post-finish summary lines and the sync exit status: The Screen A whole-sync summary line is `Error` when `missing_paths > 0` or a... — `sync_summary_is_an_error_when_a_path_is_missing`, `sync_summary_is_an_error_when_a_workflow_step_failed`, `sync_summary_is_a_warning_when_the_run_only_warned` [covered]
- Post-finish summary lines and the sync exit status: A failed managed workflow makes the service-level sync (`sync_library` / `syn... — `regression_failed_steps_abort_sync_before_materialization`, `regression_failed_steps_reach_the_observer_phase`, `src/mediapm/tests/int/sync_observer.rs` [covered]
- Sync phase budgets: `SyncPhaseTimeouts` holds one optional budget per phase (`tools`, `workflow`,... — `sync_library_options_default`, `src/mediapm/tests/int/sync_observer.rs`, `demo_timeouts_fall_back_to_the_defaults`, `src/mediapm/examples/mediapm_demo_online.rs:6628` [covered]
- Sync phase budgets: The typed timeout is `MediaPmError::PhaseTimeout { phase, budget_secs }` with... — `a_phase_timeout_names_the_phase_and_the_budget`, `src/mediapm/src/error.rs`, `a_sub_second_budget_reports_one_second`, `an_unrepresentable_budget_is_refused` [covered]
- Sync phase budgets: A conductor run deadline becomes the workflow `PhaseTimeout`: the conductor a... — `a_run_deadline_stops_a_sleeping_step_and_removes_its_sandbox`, `src/mediapm-conductor/tests/int/step_rpc_layering.rs:248`, `a_builtin_step_is_stopped_by_its_run_deadline` [covered]

## Script tests and temp dirs

- Script tests: Bash janitor dry-run + real-run (sandboxed `TMPDIR`, `mediapm-*` di... — `bash_janitor_dry_run_and_real_run` [covered]
- Script tests: Bash janitor self-test script (`test-clean-mediapm-temp: OK`; every... — `bash_janitor_self_test` [covered]
- Script tests: Pwsh janitor dry-run + real-run (sandboxed `TMP`/`TMPDIR`/`TEMP`, s... — `pwsh_janitor_dry_run_and_real_run` [covered]
- Script tests: Pwsh janitor self-test (`test-clean-mediapm-temp.ps1: OK`, skip whe... — `pwsh_janitor_self_test` [covered]
- Script tests: Refusal contract: a real run whose removal cannot remove a director... — `tests/scripts/test-clean-mediapm-temp.ps1`, `pwsh_janitor_self_test` [covered]
- TMPDIR orphan elimination: Cache `Drop` skips index flush when its root directory is gone (rec... — `cache_drop_skips_flush_when_root_removed`, `cache_teardown_does_not_recreate_removed_tempdir` [covered]
- TMPDIR orphan elimination: `Cache::shutdown` does not return while an index write its prune ta... — `shutdown_waits_for_a_dispatched_index_write`, `wait_until_drained` [covered]
- TMPDIR orphan elimination: Loop-starting cache last-drop without completed shutdown is detecte... — `dropping_loop_starting_cache_without_shutdown_panics`, `drop_during_unwind_does_not_double_panic`, `shutdown_then_drop_loop_starting_cache_is_ok`, `double_shutdown_is_idempotent` [covered]
- TMPDIR orphan elimination: Loop-starting detector exemptions and shared clone semantics: `open... — `open_without_background_drop_without_shutdown_is_ok`, `clone_drop_before_original_shutdown_is_ok` [covered]
- Temp directory spec: Naming contract: single `mediapm-` prefix for all temp dirs, the on... — `temp.rs`, `janitor_glob_stems_match_prefix_contract` [covered]
- Temp directory spec: Janitor glob set is the single `mediapm-*` glob matching the single... — `janitor_glob_stems_match_prefix_contract`, `include_str!`, `scripts/clean-mediapm-temp.sh` [covered]
- Temp directory spec: Janitor scope is temp-root `mediapm-*` ONLY; never touches workspac... — `tests/scripts/test-clean-mediapm-temp.sh` [covered]
- Temp directory spec: The janitor names what a leftover `tmp` holds — `a_leftover_tmp_names_its_own_contents`, `scripts/test-runner/src/gates/janitor.rs` [covered]
- Temp directory spec: Bash janitor dry-run and real-run semantics — `tests/scripts/test-clean-mediapm-temp.sh` [covered]

## Example execution/isolation/independence, hermetic demo, teardown

- Example main-execution policy: Policy documented: every example `main()` is exercised by an embedded test; t... — see source [by-design]
- Example main-execution policy: Plain `#[test]` calls `super::main().expect(...)` for `#[tokio::main]` mains... — `cas_demo::tests::main_is_exercised`, `cas_maintenance::tests::main_is_exercised`, `mediapm_demo`, `mediapm_demo_online` [covered]
- Example main-execution policy: cas examples: `main_is_exercised` runs in-memory CAS demos end to end — `cas_demo::tests::main_is_exercised`, `cas_maintenance::tests::main_is_exercised`, `cargo test -p mediapm-cas --example cas_demo --example cas_maintenance` [covered]
- Example main-execution policy: conductor examples: `main_is_exercised` exercises each documented example main — `conductor_demo`, `conductor_cache_and_rematerialization`, `conductor_runtime_diagnostics`, `main_is_exercised` [covered]
- Example main-execution policy: CLI examples: `main_is_exercised` exercises each CLI example main — `mediapm_cli_add_sources`, `mediapm_cli_add_hierarchy`, `mediapm_cli_add_tools`, `main_is_exercised` [covered]
- Example test isolation: Output root override honored: examples-as-tests set `MEDIAPM_EXAMPL... — `mediapm_cli_add_sources`, `mediapm_cli_add_tools`, `mediapm_demo`, `mediapm_demo_online` [covered]
- Example test isolation: User-level cache/config overrides honored: example isolation sets `... — `isolated_roots_override_cache_and_config_dirs_in_temp_roots`, `isolated_roots_restore_env_and_cleanup`, `example_isolation.rs`, `IsolatedExampleRoots::with_cache` [covered]
- Example test isolation: Example cache at Level 3: neither `--cache-root` nor `MEDIAPM_EXAMP... — `created_roots_use_role_prefixes_and_are_removed_on_drop`, `explicit_roots_override_environment_values`, `environment_roots_are_used_when_flags_are_absent` [covered]
- Example test isolation: The default-user-cache-root rule has a suite guard, not just prose:... — `no_test_or_example_resolves_the_default_user_cache_root`, `src/mediapm/tests/int/cache_root_guard.rs`, `tests/`, `tests/int/tool_sync/basics.rs` [covered]
- Hermetic upstream mocking: The four upstream base URLs are the only way a test redirects a provider — `M... — `github_api_base_returns_the_override_when_the_seam_is_set`, `github_download_base_returns_the_override_when_the_seam_is_set` [covered]
- Hermetic upstream mocking: The mock lives in one crate, so two hermetic tests cannot disagree about the... — `src/mediapm-test-support/`, `a_guard_restores_the_previous_value`, `a_borrowed_guard_installs_and_restores_under_the_callers_lock` [covered]
- Hermetic demo, stub chain, and the two-path rule: The committed media fixture is the file the demo asserts against, and it stat... — `media_fixture_states_what_the_demo_asserts`, `src/mediapm/tests/int/media_fixture.rs` [covered]
- Hermetic demo, stub chain, and the two-path rule: The in-repo EBML reader refuses a malformed structure instead of reporting a... — `walk_rejects_nesting_deeper_than_the_cap`, `next_element_rejects_a_size_past_its_parent`, `read_vint_rejects_a_zero_marker`, `src/mediapm-test-support/src/media_fixture.rs` [covered]
- Example invocation, shared gates, and temp teardown: `DirGate` refuses a lease after close, skips the operation, releases a lease... — `is_closed_reports_open_then_closed`, `closed_gate_refuses_without_running_the_operation`, `close_waits_for_a_lease_acquired_before_it`, `panicking_operation_releases_its_lease` [covered]
- Example invocation, shared gates, and temp teardown: CAS keeps its gate behavior after delegating to the shared `DirGate` — `close_on_idle_gate_returns_immediately`, `closed_gate_refuses_without_running_the_operation`, `close_waits_for_an_in_flight_lease`, `panicking_lease_still_releases` [covered]

## Demo double-run/provenance/online content verification

- Demo double-run idempotency: Item — see source [covered]
- Demo double-run idempotency: An immediate second demo sync executes no workflow instances, materializes no... — `an_immediate_second_demo_sync_is_fully_cached` [covered]
- Demo artifact provenance: Item — see source [covered]
- Demo artifact provenance: The offline demo manifest records only run summary fields (counters, sizes, a... — `offline_manifest_keeps_summary_and_one_anchor`, `src/mediapm/examples/mediapm_demo.rs` [covered]
- Demo online content verification: Shared constants: `ONLINE_DEMO_YOUTUBE_URL`, `ONLINE_DEMO_YT_DLP_VIDEO_ID` in... — `src/mediapm/examples/mediapm_demo_online.rs`, `src/mediapm/tests/e2e/demo_online_hierarchy_materialization.rs` [by-design]
- Demo online content verification: Shared helpers: `assert_valid_image_magic_bytes` in `demo_hierarchy_spec.rs` — `src/mediapm/examples/mediapm_demo_online.rs:1962` [by-design]

## Schema strictness (S-A/S-B/S-C/S-D/S-E) and R1-R6

- Conductor v2 schema strictness: S-A1 (S1): `NickelDocumentV2` closed envelope — no trailing `..`, unknown top... — `strict_v2_rejects_malformed_closed_surface_fields`, `regression_v2_unknown_field_no_longer_silently_dropped` [covered]
- Conductor v2 schema strictness: S-A2 (S4): `version` required in v2 envelope (no ` \ — see source [covered]
- Conductor v2 schema strictness: S-A3 (S2): `ExternalContentRefV2.hash` → `NonEmptyStringV2` — `strict_v2_rejects_malformed_closed_surface_fields` [covered]
- Conductor v2 schema strictness: S-A4 (S2): `ToolRuntimeV2.inherited_env_vars` → `Array NonEmptyStringV2` — `strict_v2_rejects_malformed_closed_surface_fields` [covered]
- Conductor v2 schema strictness: S-A5 (S1, S2): `platform_inherited_env_vars` closed to `windows\ — see source [covered]
- Conductor v3 schema — payload staging decision: v3 envelope: `version` required, `value == 3` predicate, `NickelDocumentV3` c... — `strict_v3_rejects_an_unknown_staging_strategy`, `v3_nickel_schema_structure` [covered]
- Conductor v3 schema — payload staging decision: The v3 contract still declares `ToolRuntimeV3.payload_root` as an optional `S... — `parity_v3_contract_and_rust_types_agree`, `v3_nickel_schema_structure`, `strict_v3_rejects_an_unknown_staging_strategy` [covered]
- Conductor v3 schema — payload staging decision: No cross-field root rule survives: a payload-carrying tool staging `in_place`... — `regression_a_payload_carrying_tool_needs_no_recorded_root`, `payload_root`, `regression_a_copy_staged_tool_needs_no_payload_root` [covered]
- Conductor v3 schema — payload staging decision: The write path agrees: a hand-built document with a content map that stages `... — `regression_encoding_a_tool_that_stages_in_place_writes_no_root`, `in_place`, `payload_root` [covered]
- Conductor v1 schema strictness: S-B1 (S2): `RuntimeStorageV1.verify_on_read_sample_denominator` → `IntegerNum... — see source [covered]
- Conductor v1 schema strictness: S-B2 (S2): `RuntimeStorageV1.verify_on_read_stale_timeout_secs` → `IntegerNum... — see source [covered]
- Conductor v1 schema strictness: S-B3 (S2): `RuntimeStorageV1.reconstructed_bytes_cache_ttl_secs` → `IntegerNu... — see source [covered]
- Conductor v1 schema strictness: S-B4 (S2): `RuntimeStorageV1.retry_impure` → `Bool \ — see source [covered]
- Conductor rust strictness: S-D1 (S7): `#[serde(deny_unknown_fields)]` on `NickelDocument`, `ToolSpec`, `... — `strict_serde_document_rejects_unknown_field`, `strict_serde_tool_spec_rejects_unknown_field`, `strict_serde_workflow_spec_rejects_unknown_field` [covered]
- Conductor rust strictness: S-D2 (S7): `deny_unknown_fields` on `NickelEnvelopeLatest`, `WorkflowSpecLate... — `strict_serde_envelope_rejects_unknown_field`, `strict_serde_external_data_entry_rejects_unknown_field`, `strict_serde_latest_specs_reject_unknown_fields` [covered]
- Conductor rust strictness: S-D2 (S7): manual unknown-key rejection in `ToolSpecLatest` custom Deserializ... — `strict_serde_tool_spec_latest_rejects_unknown_field`, `{"kind":"builtin","builtin_id":"echo@v1","name":"echo","bogus_field":1}`, `bogus_field` [covered]
- Conductor rust strictness: S-D3 (S9, S2): typed `PlatformInheritedEnvVars` (fields `windows`/`linux`/`ma... — `strict_platform_env_rejects_unknown_key`, `strict_platform_env_rejects_empty_env_name`, `regression_valid_conductor_docs_still_round_trip` [covered]
- Mediapm schema strictness: S-C1 (S2): `media` → `{ _ : MediaSourceSpecV1 }` strict contract (title/descr... — `strict_v1_contracts_reject_unknown_and_invalid_fields`, `parity_v1_ncl_evaluates_cleanly` [covered]
- Mediapm schema strictness: S-C2 (S1, S2): `HierarchyNodeV1` recursive strict contract (no `Dyn`; kind/fo... — `strict_hierarchy_rejects_unknown_kind`, `strict_hierarchy_rejects_free_form_child`, `strict_hierarchy_rejects_unknown_format` [covered]
- Mediapm schema strictness: S-C3 (S1): `runtime` closed record enumerating all `MediaRuntimeStorage` fiel... — `strict_runtime_rejects_unknown_field`, `strict_runtime_rejects_fractional_ttl`, `instance_ttl_seconds = 2.5`, `strict_runtime_rejects_unknown_materialization_method` [covered]
- Mediapm schema strictness: S-C4 (S1, S3): `ToolRequirementV1` — no `..`; `recheck_seconds`/`max_input_sl... — `strict_tool_requirement_rejects_fractional_recheck`, `recheck_seconds = 1.5`, `strict_tool_requirement_rejects_unknown_field` [covered]
- Mediapm schema strictness: S-C5 (S1): `VersionSpecV1` — no `..`; split `ConfigVersionSpecV1` (latest\ — see source [covered]
- Mediapm Rust strictness: S-E1 (S7): `#[serde(deny_unknown_fields)]` on `ToolRegistryEntry` and `MediaR... — `strict_tool_registry_entry_rejects_unknown_field`, `strict_media_runtime_rejects_unknown_field` [covered]
- Mediapm Rust strictness: S-E2 (S8): `MediaStep.output_variants` typed — `BTreeMap<String, OutputVarian... — `strict_output_variants_rejects_free_form_value`, `strict_output_variants_accepts_ytdlp_and_generic_shapes` [covered]
- Mediapm Rust strictness: S-E3 (S9): `verify_on_read` typed — `Vec<String>` → `Vec<VerifyStrategy>` enu... — see source [covered]
- Mediapm Rust strictness: S-E4 (S3): typed numeric fields reject fractional values at the serde boundar... — `strict_runtime_rejects_fractional_denominator`, `verify_on_read_sample_denominator = 1.5` [covered]
- Regression requirements compliance: R1 — Every closed hole gets a reject test (each `..` removed, `Dyn`/`Value` r... — `strict_v2_rejects_malformed_closed_surface_fields`, `strict_v1_contracts_reject_unknown_and_invalid_fields`, `strict_v1_rejects_*` [covered]
- Regression requirements compliance: R2 — No valid-doc regression (round-trip test for every tightened type) — `strict_v1_accepts_valid_legacy_document`, `parity_v1_ncl_evaluates_cleanly`, `regression_valid_conductor_docs_still_round_trip` [covered]
- Regression requirements compliance: R3 — Migration round-trips stay green (`v1→v2`, `v2→v1`, `state.ncl→state.json`) — `parity_v1_to_v2_migration_output_passes_tightened_envelope`, `parity_v2_to_v1_migration_output_passes_tightened_v1`, `various_inputs_do_not_trigger_migrate_to_missing_def` [covered]
- Regression requirements compliance: R4 — Parity tests updated, not weakened (`schema_sync.rs` assertions) — `parity_v1_nickel_schema_structure`, `schema_sync.rs`, `parity_v2_nickel_schema_structure` [covered]
- Regression requirements compliance: R5 — Strictness guard module re-asserts strictness via serde behavior — `tests/int/schema_strictness.rs`, `strict_exported_contracts_are_the_sources_the_runtime_evaluates`, `regression_export_contains_only_contracts_and_json_schemas` [covered]
- Regression requirements compliance: R6 — Naming convention for selective runs (`strict_*`, `regression_*`, `parit... — see source [covered]

## Picard 3.0.4 parity gate (trimmed)

- Picard 3.0.4 parity gate: A committed, hash-verified Picard 3.0.4 source copy is CI truth; the offline driver exe... — `python3 scripts/picard-parity/driver.py`, `scripts/picard-parity/vendor/provenance.json`, `verify_qt_import_blocker`, `scripts/test-runner/src/gates/picard.rs` [covered]
- Picard 3.0.4 parity gate: Provenance LF hashes also verify on a CRLF or CR checkout. — `scripts/test-runner/src/gates/picard.rs`, `vendored_hashes_ignore_host_line_endings`, `driver.py` [covered]
- Picard 3.0.4 parity gate: The parity oracle compares the touched tag keys/values `genre`, `~usertags`, `~rating`,... — `src/mediapm/src/builtins/media_tagger/musicbrainz.rs`, `picard_parity_matches_touched_tags_and_inc_sets` [covered]
- Picard 3.0.4 parity gate: Recording and release `inc` sets match vendor Picard for the shared token vocabulary an... — `src/mediapm/src/builtins/media_tagger/musicbrainz.rs`, `picard_parity_matches_touched_tags_and_inc_sets` [covered]
- Picard 3.0.4 parity gate: Cover-art selection matches vendor Picard for approved-only, allowed-type matching, lar... — `src/mediapm/src/builtins/media_tagger/cover_art.rs`, `thumbnail_selection_never_falls_upward`, `picard_parity_matches_cover_art_selection_policy` [covered]
- Picard 3.0.4 parity gate: `cargo --locked test-all` runs `test-runner test`, which runs the Picard gate after a s... — `scripts/test-runner/src/test.rs`, `gates::picard::enforce`, `python3 scripts/picard-parity/driver.py`, `scripts/test-runner/src/gates/picard.rs` [covered]

## Instance-key/state v7/v9

- Instance-key secret, state v7, and keyed v9: Keyed digests use `blake3-keyed:` with 64 lowercase hex characters, reject un... — `keyed_hash::tests::keyed_hash_uses_distinct_prefix`, `keyed_hash::tests::keyed_hash_rejects_unkeyed_wire_text` [covered]
- Instance-key secret, state v7, and keyed v9: Lowercase hex encoding rejects odd length and non-hex characters; strict secr... — `hex_codec::tests::encode_renders_lowercase_hex`, `decode_rejects_odd_length`, `decode_rejects_non_hex_characters` [covered]
- Instance-key secret, state v7, and keyed v9: Strict generated format enforces the byte-frequency sanity check: three repea... — `instance_key_secret::tests::generated_secret_round_trips_under_strict_parse`, `byte_distribution_check_allows_three_repeats_and_rejects_four` [covered]
- Instance-key secret, state v7, and keyed v9: The verifier is stable for one secret and differs for another; a matching ver... — `instance_key_secret::tests::verifier_is_stable_per_secret_and_differs_between_secrets`, `valid_verifier_proceeds` [covered]
- Instance-key secret, state v7, and keyed v9: A stored verifier that disagrees with the secret file fails the boot — `instance_key_secret::tests::a_verifier_that_disagrees_with_the_secret_file_fails` [covered]
- Instance-key secret, state v7, and keyed v9: Secret policy covers a first run, enabled state with no file, disabled mode w... — `instance_key_secret::tests::missing_state_and_secret_generates_secret`, `enabled_secret_state_without_secret_file_errors`, `disabled_secret_with_present_secret_file_errors` [covered]
- Instance-key secret, state v7, and keyed v9: Force generation replaces a null verifier and an existing secret file; force... — `instance_key_secret::tests::force_generate_replaces_null_verifier_state`, `force_generate_replaces_existing_secret_file`, `force_disable_with_non_null_verifier_returns_unkeyed` [covered]

## Runtime configs, ranked merge, maintenance cursors, explicit generation

- Runtime configs, ranked merge, maintenance cursors, and explicit generation: Ranked config sources: a lower rank number wins, user documents sit at rank 0 and gener... — `standard_footings_use_rank_zero_for_user_and_one_for_generated`, `src/mediapm-conductor/src/config/source.rs` [covered]
- Runtime configs, ranked merge, maintenance cursors, and explicit generation: A `RANK:PATH` argument parses the rank before the first colon, keeps a Windows drive co... — `a_ranked_argument_parses_rank_before_the_first_colon`, `a_ranked_argument_keeps_a_windows_drive_colon`, `a_malformed_ranked_argument_reports_the_exact_error` [covered]
- Runtime configs, ranked merge, maintenance cursors, and explicit generation: The spawned conductor CLI honors the rank surface: the lower-rank config wins the value... — `lower_rank_config_wins_in_the_spawned_cli`, `src/mediapm-conductor/tests/int/cli_config_rank.rs` [covered]
- Runtime configs, ranked merge, maintenance cursors, and explicit generation: An equal-rank disagreement fails the spawned conductor CLI instead of silently picking one — `equal_rank_config_conflict_fails_the_spawned_cli`, `src/mediapm-conductor/tests/int/cli_config_rank.rs` [covered]
- Runtime configs, ranked merge, maintenance cursors, and explicit generation: A named `--config` path that does not exist fails the spawned conductor CLI rather than... — `missing_explicit_config_path_fails_the_spawned_cli`, `src/mediapm-conductor/tests/int/cli_config_rank.rs` [covered]

## Output save policy and state v5

- Output save policy and state v5: `"auto"` resolves in one order: a materialized variant is `"full"`, otherwise the media... — `tools::workflows::tests::auto_save_resolves_materialized_then_final_then_impure_then_unsaved` [covered]
- Output save policy and state v5: The resolver's answer reaches the capture spec the conductor records, because retention... — `tools::workflows::tests::auto_save_reaches_the_generated_capture_specs` [covered]
- Output save policy and state v5: An explicit policy is answered with itself and never consults the context; the derived... — `tools::workflows::tests::auto_save_leaves_an_explicit_policy_alone`, `strict_output_save_accepts_auto_and_rejects_anything_else`, `src/mediapm/tests/int/schema_strictness.rs` [covered]
- Output save policy and state v5: A materialized variant declared `false` is refused at plan build as `MPM-E010`, naming... — `tools::workflows::tests::a_materialized_variant_marked_unsaved_is_rejected`, `a_materialized_variant_marked_full_is_accepted` [covered]
- Output save policy and state v5: The collector roots an unsaved output only while its producing instance is reachable: i... — `gc::tests::an_unsaved_output_of_a_superseded_instance_is_reclaimed`, `an_unsaved_output_of_a_reachable_instance_survives_the_pass` [covered]

## Payload staging, staged variants, skip sweep, builtin ids, HTTP gate, cache/provision/env

- Tool payload staging strategies: A step stages its tool payload by the strategy the document declares, and all... — `payload_staging_matrix`, `src/mediapm-conductor/src/orchestration/step_worker/payload_staging.rs` [covered]
- Tool payload staging strategies: `in_place` executes the provisioned payload and leaves the step sandbox witho... — `a_step_executes_the_provisioned_payload` [covered]
- Tool payload staging strategies: A relative output path lands in the sandbox under `in_place`, never in the pa... — `a_relative_output_still_lands_in_the_sandbox` [covered]
- Tool payload staging strategies: `hard_link` links the payload so the sandbox file shares the provisioned inode — `a_hard_linked_payload_shares_the_payload_inode` [covered]
- Staging choices on both documents: Schema v4 adds the pair — `runtime.payload_staging` as the document default,... — `parity_v4_contract_and_rust_types_agree`, `v4_nickel_schema_structure`, `src/mediapm-conductor/tests/int/schema_sync.rs` [covered]
- Staging choices on both documents: A document-level `inherit` is unwritable, and an unknown strategy is rejected... — `strict_a_document_level_inherit_is_rejected`, `strict_v4_rejects_an_unknown_document_level_staging_strategy`, `strict_an_unknown_staging_name_is_rejected_at_both_levels` [covered]
- Skip decisions, the sweep, and load-time normalization: A record describing another build is not reported as skipped, so the pass re-... — `regression_a_record_describing_another_build_is_not_skipped`, `src/mediapm/src/conductor_bridge/sync/tests_skip_path.rs` [covered]
- Skip decisions, the sweep, and load-time normalization: The record a skip is justified by is the newest deployment of that id, the ru... — `regression_a_pinned_tool_matches_the_newest_record_not_the_first` [covered]
- Staged source variants as step inputs: A local source's bytes are in the store before the hash that names them is wr... — `a_local_source_is_staged_before_its_hash_is_written`, `a_reopened_workspace_resolves_the_staged_hash`, `src/mediapm/tests/int/local_source_staging.rs` [covered]
- Staged source variants as step inputs: A variant a source declares in `variant_hashes` reaches a consuming step as `... — `a_declared_variant_reaches_a_step_as_its_stored_hash`, `src/mediapm/src/tools/workflows/mod.rs` [covered]
- Per-host HTTP concurrency gate: One process-wide gate keyed `host:port` is shared by the async conductor clie... — `one_host_never_exceeds_its_limit`, `different_hosts_do_not_share_a_gate`, `src/mediapm-conductor/tests/int/http_gate.rs`, `blocking_acquisition_respects_the_limit` [covered]
- Per-host HTTP concurrency gate: A redirect hop is charged to the host serving it, and a permit is held for th... — `a_redirect_hop_is_charged_to_the_target_host`, `a_streamed_body_keeps_its_slot_until_dropped`, `http_gate.rs` [covered]
- Cache index: A prune pass persists no checkpoint: the index file keeps only its... — `a_prune_persists_no_checkpoint_fields`, `src/mediapm-conductor/src/cache.rs`, `prune_expired_inner_core` [covered]
- Cache index: A v1 index migrates in memory: the reader accepts the first format,... — `legacy_index_version_keeps_entries_and_references`, `src/mediapm-conductor/src/cache.rs` [covered]
- Provision metadata version 2: A version-1 provision directory is a miss for the fast path and is... — `a_version_one_entry_directory_is_a_miss_and_reextracts`, `src/mediapm-conductor/src/provision/provisioner.rs`, `last_used_unix_seconds` [covered]
- Env registry and .env.example: `compose_env_registry` is pure: concatenate, first-wins per-name de... — `the_composer_orders_within_groups_deterministically` [covered]
- Env registry and .env.example: Each crate's table catalogues that crate's readers: the brief's per... — `the_conductor_table_catalogues_the_conductor_surface`, `the_conductor_seam_entries_declare_debug_builds_only`, `the_conductor_cli_table_catalogues_its_clap_env_readers` [covered]

## Lock, shutdown, CLI/error codes, metadata caches, maintenance, identity, payload/README, controller

- DirectoryLockGuard: DirectoryLockGuard two-layer architecture: DashMap + flock — `directory_lock_new_releases_on_drop`, `directory_lock_same_process_contention`, `directory_lock_cross_process_contention` [covered]
- Conductor shutdown bounded wait: Shutdown is bounded rather than waiting on the step's own deadline:... — `cancellation_reaps_child_before_removing_sandbox_cwd`, `executable_timeout_reaps_child_before_removing_sandbox_cwd` [by-design]
- Shared CLI output vocabulary: `mediapm-utils::report` is the one owner of human glyphs, prefixes,... — `src/mediapm-utils/src/report.rs`, `cli_output_code_uses_only_the_shared_vocabulary`, `example_sources_use_the_shared_framing`, `the_scan_catches_code_and_exempts_docs_and_tests` [covered]
- Shared CLI output vocabulary: `mediapm_progress_*` examples stay outside the framing contract: th... — `tests/scripts/output_vocabulary.rs`, `materialization_screen_matches_every_scenario_transcript`, `tool_sync_screen_matches_every_committed_transcript` [covered]
- Error code catalog with crate-prefixed codes: MPM-E001 displayed on unknown dependency key with "did you mean" su... — `validate_unknown_dep_key_error`, `validate_version_suffix_suggests_bare_id`, `validate_close_match_via_similar`, `sync_rejects_bad_dependency_key` [covered]
- Error code catalog with crate-prefixed codes: MPM-E001 exact constraint: keys outside `dependency_types()` reject... — `validate_exactly_no_more`, `sync_rejects_dep_key_not_in_known_types` [covered]
- Media metadata caches: `MetadataCache::open` creates the parent cache dir (no `#[allow(dea... — `metadata_cache_open_creates_dir` [covered]
- Media metadata caches: `MetadataCache::prune_expired` removes expired entries, keeps fresh... — `metadata_cache_prune_expired_removes_expired` [covered]
- Cache::lookup_bytes error handling: `lookup_bytes` returns `None` on transient CAS error (non-`NotFound`) — `lookup_bytes_keeps_entry_on_transient_cas_error` [covered]
- Instance retention and background maintenance: Item — see source [covered]
- Instance retention and background maintenance: A successful run records the instance keys it produced or reused as... — `a_successful_run_records_the_instances_it_executed_and_reused`, `a_failed_run_leaves_the_previous_seed_in_place`, `tests/int/gc.rs` [covered]
- Instance retention and background maintenance: Reachability follows the hashes a reached instance consumed, so a p... — `a_producer_stays_reachable_while_a_live_consumer_lists_its_blob`, `a_producer_becomes_unreachable_once_the_consumer_moves_on`, `src/gc.rs` [covered]
- Tool identity and media-tool terminology: A stale builtin-shaped mediapm-builtin entry is replaced by one exe... — `regression_stale_builtin_shaped_media_tool_entry_is_replaced`, `src/mediapm/src/conductor_bridge/sync/tests_generated_document.rs` [covered]
- Tool identity and media-tool terminology: Media-tool registry is the only id list; `import` (media tool confi... — `regression_media_tool_registry_is_the_only_id_list`, `src/mediapm/src/conductor_bridge/sync/tests_generated_document.rs` [covered]
- Payload layers and the self-binary directory: No preset tool payload keeps a redundant wrapper directory around i... — `no_payload_keeps_a_redundant_wrapper_directory`, `src/mediapm/src/tools/provider/mod.rs`, `media_tool_ids()`, `wrapper_policy_representative` [covered]
- Payload source chain: Mediapm builtins resolve through the generic chain (local sibling, debug-only cargo target candidate, exact `v{version}` release, debug-only Actions artifact, development-only runtime generation), not a self-binary special case — `chain_prefers_local_file_before_network`, `chain_tries_next_candidate_after_missing_local_file`, `chain_tries_next_candidate_after_fetch_failure`, `build_candidates_debug_profile_uses_host_debug_binary`, `release_profile_omits_debug_and_generated_candidates`, `src/mediapm-conductor/src/tools/provider/mod.rs`, `src/mediapm/src/tools/provider/chain.rs`, `runtime_generator_provisions_builtin_payload`, `src/mediapm/tests/int/all_platform.rs` [covered]
- Covered source misses are notices (not warnings/`[W]`); all-candidates-fail remains an error — `fetched_payload_notices_reach_the_sync_report`, `tool_sync_icon_uses_the_shared_step_meanings`, `mediapm::conductor_bridge::sync::tests_fetch_warnings::a_clean_fetch_adds_no_notices_or_warnings_to_the_report` [covered]
- Provider archive layouts and the payload README: Every managed tool's declared `ArchiveLayout` places its executable... — `declared_layouts_place_each_executable`, `src/mediapm/src/tools/provider/mod.rs` [covered]
- Provider archive layouts and the payload README: A strip layout drops exactly the archive root, and strip 0 keeps it... — `archive_strip_one_drops_the_single_root_directory`, `archive_strip_zero_keeps_the_root_directory`, `archive_strip_one_applies_to_tar_archives_too` [covered]
- Controller process: R26: controller closes every open item without asking per item; rep... — see source [by-design]
- Controller process: A16: the `plan-2026-12-04` ledger had no final whole-branch review — see source [by-design]

## Migration-ladder per-hop evidence

Durable per-hop evidence for migration-ladder presence (transcribed from the 2026-12-31T082137 closure evidence; test names verified against `src/` on 2027-01-01).

- Scope: mediapm config v1..v21 (20 adjacent hops, both directions), conductor config v1..v17 (16 adjacent hops, both directions), mediapm state v1..v5 (forward-only), conductor state v1..v7 (forward-only).
- Known contract exceptions (pinned by tests, unchanged): mediapm config v5->v6 up injects `runtime.instance_key_secret` defaults; v13<->v14 and v14<->v15 up/down inject empty `runtime`; v15<->v16 up injects `runtime.conductor`+`runtime.materialization`, do...
- Known residual gaps (recorded, not closed here): mediapm config v13<->v18 minimal-doc omission is not preserved (empty `runtime` / runtime subgroup injection) as pinned by the minimal-doc omission test; conductor config v1<->v2 and v2<->v3 minimal-doc omi...

### Mediapm config (v1..v21, both directions)

| Hop | Direction | Presence/known injection | Evidence |
| --- | --- | --- | --- |
| v1<->v2 | up (v1->v2) | Minimal-doc omission preserved (version-only stays version-only) | `adjacent_hop_migrations_preserve_minimal_document_omission`; `v2.ncl::migrate_v1_to_v2_fn` |
| v1<->v2 | down (v2->v1) | Minimal-doc omission preserved | same test; `v1.ncl::migrate_v2_to_v1_fn` |
| v2<->v3 | up (v2->v3) | Minimal-doc omission preserved | same test; `v3.ncl::migrate_v2_to_v3_fn` |
| v2<->v3 | down (v3->v2) | Minimal-doc omission preserved; optional payload_staging removal only when present | same test; `v2.ncl::migrate_v3_to_v2_fn` |
| v3<->v4 | up (v3->v4) | Minimal-doc omission preserved | same test; `v4.ncl::migrate_v3_to_v4_fn` |
| v3<->v4 | down (v4->v3) | Minimal-doc omission preserved | same test; `v3.ncl::migrate_v4_to_v3_fn` |
| v4<->v5 | up (v4->v5) | Minimal-doc omission preserved | same test; `v5.ncl::migrate_v4_to_v5_fn` |
| v4<->v5 | down (v5->v4) | Minimal-doc omission preserved | same test; `v4.ncl::migrate_v5_to_v4_fn` |
| v5<->v6 | up (v5->v6) | **Known non-preserving injection**: minimal doc gains `runtime.instance_key_secret` defaults | same test (pinned); `v6.ncl::migrate_v5_to_v6_fn` |
| v5<->v6 | down (v6->v5) | Minimal v6 input omission preserved (drops instance_key_secret; no runtime injected when absent) | same test; `v5.ncl::migrate_v6_to_v5_fn` |
| v6<->v7 | up (v6->v7) | Minimal-doc omission preserved | same test; `v7.ncl::migrate_v6_to_v7_fn` |
| v6<->v7 | down (v7->v6) | Minimal-doc omission preserved | same test; `v6.ncl::migrate_v7_to_v6_fn` |
| v7<->v8 | up (v7->v8) | Minimal-doc omission preserved | same test; `v8.ncl::migrate_v7_to_v8_fn` |
| v7<->v8 | down (v8->v7) | Minimal-doc omission preserved | same test; `v7.ncl::migrate_v8_to_v7_fn` |
| v8<->v9 | up (v8->v9) | Minimal-doc omission preserved; explicit auth location preference preserved | same test; `migration_v8_to_v9_prefers_top_level_auth_file_over_legacy_runtime_path`; `v9.ncl::migrate_v8_to_v9_fn` |
| v8<->v9 | down (v9->v8) | Minimal-doc omission preserved | same test; `v8.ncl::migrate_v9_to_v8_fn` |
| v9<->v10 | up (v9->v10) | Minimal-doc omission preserved; explicit field mapping/removal covered | same test; `migration_v9_to_v10_maps_legacy_modes_and_auto_release`; `migration_v9_to_v10_removes_musicbrainz_identity_and_reserializes_as_v10`; `v10.ncl::migrate_v9_to_v10_fn` |
| v9<->v10 | down (v10->v9) | Minimal-doc omission preserved | same test; `v9.ncl::migrate_v10_to_v9_fn` |
| v10<->v11 | up (v10->v11) | Omission preserved (absent step_output stays absent) | `v10_to_v11_migration_leaves_step_output_absent`; same test; `v11.ncl::migrate_v10_to_v11_fn` |
| v10<->v11 | down (v11->v10) | Explicit v11-only field dropped on down-migration | `v11_to_v10_migration_drops_step_output`; same test; `v10.ncl::migrate_v11_to_v10_fn` |
| v11<->v12 | up (v11->v12) | Minimal-doc omission preserved; path templates preserved; verify_on_read knob presence preserved across reshape | `v11_to_v12_migration_restamps_and_keeps_path_templates`; `v11_v12_round_trip_preserves_verify_on_read_knob_presence`; same test; `v12.ncl::migrate_v11_to_v12_fn` |
| v11<->v12 | down (v12->v11) | Minimal-doc omission preserved; path templates preserved; verify_on_read knob presence preserved | `v12_to_v11_migration_keeps_path_templates`; `v11_v12_round_trip_preserves_verify_on_read_knob_presence`; same test; `v11.ncl::migrate_v12_to_v11_fn` |
| v12<->v13 | up (v12->v13) | Minimal-doc omission preserved; record preserved | `v12_to_v13_migration_restamps_and_keeps_the_record`; `v12_document_round_trips_through_v13`; same test; `v13.ncl::migrate_v12_to_v13_fn` |
| v12<->v13 | down (v13->v12) | v13-only field dropped when present; absence otherwise preserved | `v13_to_v12_migration_drops_the_provisioned_tool_ttl`; same test; `v12.ncl::migrate_v13_to_v12_fn` |
| v13<->v14 | up (v13->v14) | **Known non-preserving injection** for minimal doc (empty `runtime`); explicit verify_on_read presence preserved | same test (pinned); `v13_v14_round_trip_preserves_verify_on_read_flag_presence`; `v13_runtime_round_trips_through_v14_losslessly`; `v14.ncl::migrate_v13_to_v14_fn` |
| v13<->v14 | down (v14->v13) | **Known non-preserving injection** for minimal doc (empty `runtime`); verify_on_read knob presence preserved; narrow documented boolean/partial fold exception | same test (pinned); `v13_v14_round_trip_preserves_verify_on_read_flag_presence`; `verify_on_read_booleans_and_partials_fold_into_the_v13_list`; `v13.ncl::migrate_v14_to_v13_fn` |
| v14<->v15 | up (v14->v15) | **Known non-preserving injection** for minimal doc (empty `runtime`); explicit removed field dropped, other explicit fields preserved | same test (pinned); `v15_drops_the_unused_profiler_setting`; `v14_v15_migration_preserves_presence_for_removed_fields_and_old_default_values`; `v15.ncl::migrate_v14_to_v15_fn` |
| v14<->v15 | down (v15->v14) | **Known non-preserving injection** for minimal doc (empty `runtime`); absent removed field stays absent (no re-injection) | same test (pinned); `v15_drops_the_unused_profiler_setting`; `v14_v15_migration_preserves_presence_for_removed_fields_and_old_default_values`; `v14.ncl::migrate_v15_to_v14_fn` |
| v15<->v16 | up (v15->v16) | **Known non-preserving injection** for minimal doc (`runtime.conductor`, `runtime.materialization`) | same test (pinned); `v15_v16_migration_preserves_presence_and_injected_group_behavior`; `v16.ncl::migrate_v15_to_v16_fn` |
| v15<->v16 | down (v16->v15) | **Known non-preserving injection** for minimal doc (`runtime.materialization`) | same test (pinned); `v15_v16_migration_preserves_presence_and_injected_group_behavior`; `v15.ncl::migrate_v16_to_v15_fn` |
| v16<->v17 | up (v16->v17) | **Known non-preserving injection** for minimal doc (`runtime.materialization`) | same test (pinned); `v16_v17_migration_preserves_sanitize_presence_and_known_injected_group_behavior`; `v17.ncl::migrate_v16_to_v17_fn` |
| v16<->v17 | down (v17->v16) | **Known non-preserving injection** for minimal doc (`runtime.materialization`) | same test (pinned); `v16_v17_migration_preserves_sanitize_presence_and_known_injected_group_behavior`; `v16.ncl::migrate_v17_to_v16_fn` |
| v17<->v18 | up (v17->v18) | **Known non-preserving injection** for minimal doc (empty `runtime`); empty runtime/paths group presence preserved when explicitly stated | same test (pinned); `v17_v18_round_trip_preserves_empty_runtime_and_paths_groups`; `v18.ncl::migrate_v17_to_v18_fn` |
| v17<->v18 | down (v18->v17) | **Known non-preserving injection** for minimal doc (empty `runtime`); empty runtime/paths group presence preserved when explicitly stated | same test (pinned); `v17_v18_round_trip_preserves_empty_runtime_and_paths_groups`; `v17.ncl::migrate_v18_to_v17_fn` |
| v18<->v19 | up (v18->v19) | Minimal-doc omission preserved; tool runtime purity preserved | same test; `v18_v19_round_trip_preserves_tool_runtime_purity`; `v19.ncl::migrate_v18_to_v19_fn` |
| v18<->v19 | down (v19->v18) | Minimal-doc omission preserved; tool runtime purity preserved | same test; `v18_v19_round_trip_preserves_tool_runtime_purity`; `v18.ncl::migrate_v19_to_v18_fn` |
| v19<->v20 | up (v19->v20) | Minimal-doc omission preserved; step_output `save`/`enabled` presence preserved | same test; `v19_v20_round_trip_preserves_step_output_enabled`; `v20.ncl::migrate_v19_to_v20_fn` |
| v19<->v20 | down (v20->v19) | Minimal-doc omission preserved; step_output `enabled`/`save` presence preserved | same test; `v19_v20_round_trip_preserves_step_output_enabled`; `v19.ncl::migrate_v20_to_v19_fn` |
| v20<->v21 | up (v20->v21) | Minimal-doc omission preserved | same test; `v20_v21_migration_preserves_schema_dir_presence_and_old_default_values`; `v21.ncl::migrate_v20_to_v21_fn` |
| v20<->v21 | down (v21->v20) | Minimal-doc omission preserved | same test; `v20_v21_migration_preserves_schema_dir_presence_and_old_default_values`; `v21.ncl::migrate_v21_to_v20_fn` |

`same test` refers to `mediapm::config::versions::tests::adjacent_hop_migrations_preserve_minimal_document_omission` (v1..v21, both directions, raw `migrate_to` output).

### Conductor config (v1..v17, both directions)

| Hop | Direction | Presence/known injection | Evidence |
| --- | --- | --- | --- |
| v1<->v2 | up (v1->v2) | **Known non-preserving injection** for minimal doc (explicit minimal structure injected) | `adjacent_hop_migrations_preserve_minimal_document_omission` (pinned); `v2.ncl::migrate_v1_to_v2_fn` |
| v1<->v2 | down (v2->v1) | **Known non-preserving injection** for minimal doc (explicit v1 structure injected) | same test (pinned); `v1.ncl::migrate_v2_to_v1_fn` |
| v2<->v3 | up (v2->v3) | **Known non-preserving injection** for minimal doc (`tools: {}` retained/injected) | same test (pinned); `v3.ncl::migrate_v2_to_v3_fn` |
| v2<->v3 | down (v3->v2) | **Known non-preserving injection** for minimal doc (`tools: {}` retained/injected) | same test (pinned); `v2.ncl::migrate_v3_to_v2_fn` |
| v3<->v4 | up (v3->v4) | Minimal-doc omission preserved (version-only stays version-only) | same test; `v4.ncl::migrate_v3_to_v4_fn` |
| v3<->v4 | down (v4->v3) | Minimal-doc omission preserved | same test; `v3.ncl::migrate_v4_to_v3_fn` |
| v4<->v5 | up (v4->v5) | Minimal-doc omission preserved; folder-capture layout token migration preserves explicit fields | same test; `t1_v4_to_v5_migrates_folder_capture_layout_tokens`; `t1_v4_v5_folder_capture_migration_round_trips`; `v5.ncl::migrate_v4_to_v5_fn` |
| v4<->v5 | down (v5->v4) | Minimal-doc omission preserved; folder-capture layout token migration preserves explicit fields | same test; `t1_v5_to_v4_migrates_folder_capture_layout_tokens`; `t1_v4_v5_folder_capture_migration_round_trips`; `v4.ncl::migrate_v5_to_v4_fn` |
| v5<->v6 | up (v5->v6) | Minimal-doc omission preserved; explicit `max_concurrent_calls` normalized | same test; `v5_v6_migration_normalizes_tool_max_concurrent_calls_unlimited`; `v6.ncl::migrate_v5_to_v6_fn` |
| v5<->v6 | down (v6->v5) | Minimal-doc omission preserved | same test; `v6_v5_down_migration_preserves_step_retry_presence_and_omission`; `v5.ncl::migrate_v6_to_v5_fn` |
| v6<->v7 | up (v6->v7) | Minimal-doc omission preserved; explicit list-kind binding/option/default-input semantics covered | same test; `v6_to_v7_migration_converts_only_list_kind_bindings`; `v6_to_v7_migration_preserves_instance_key_bytes_for_list_input`; `v6_to_v7_migration_converts_list_kind_default_input_string`; `v6_to_v7_migration_strips_builtin_contract_without_changing_import_step_identity`; `v6_to_v7_migration_strips_omitted_builtin_default_input`; `v7.ncl::migrate_v6_to_v7_fn` |
| v6<->v7 | down (v7->v6) | Minimal-doc omission preserved | same test; `v7_v6_down_migration_preserves_input_presence_and_stringifies_arrays`; `v6.ncl::migrate_v7_to_v6_fn` |
| v7<->v8 | up (v7->v8) | Minimal-doc omission preserved | same test; `v7_v8_migration_preserves_runtime_presence_and_drops_payload_root`; `v8.ncl::migrate_v7_to_v8_fn` |
| v7<->v8 | down (v8->v7) | Minimal-doc omission preserved | same test; `v7_v8_migration_preserves_runtime_presence_and_drops_payload_root`; `v7.ncl::migrate_v8_to_v7_fn` |
| v8<->v9 | up (v8->v9) | Minimal-doc omission preserved; absent step_output policy group remains absent | same test; `v8_v9_migration_carries_the_step_output_policy_one_way`; `v9.ncl::migrate_v8_to_v9_fn` |
| v8<->v9 | down (v9->v8) | v9-only step_output policy dropped on down (contract-defined) | same test; `v8_v9_migration_carries_the_step_output_policy_one_way`; `v8.ncl::migrate_v9_to_v8_fn` |
| v9<->v10 | up (v9->v10) | Minimal-doc omission preserved; explicit step_output template refs rewritten | same test; `v9_v10_migration_rewrites_step_output_references`; `v10_v9_downgrade_keeps_bracket_references_and_up_again_is_identity`; `v10.ncl::migrate_v9_to_v10_fn` |
| v9<->v10 | down (v10->v9) | Minimal-doc omission preserved; bracket refs preserved across downgrade/up | same test; `v10_v9_downgrade_keeps_bracket_references_and_up_again_is_identity`; `v9.ncl::migrate_v10_to_v9_fn` |
| v10<->v11 | up (v10->v11) | Minimal-doc omission preserved; output capture sites rewritten | same test; `v10_v11_migration_rewrites_every_output_capture_site`; `v11.ncl::migrate_v10_to_v11_fn` |
| v10<->v11 | down (v11->v10) | Minimal-doc omission preserved; v10 contract strings restored | same test; `v11_v10_migration_restores_strings_for_the_v10_contract`; `v10.ncl::migrate_v11_to_v10_fn` |
| v11<->v12 | up (v11->v12) | Minimal-doc omission preserved; verify_on_read knob presence preserved across list/object reshape | same test; `v11_v12_round_trip_preserves_verify_on_read_knob_presence`; `v12.ncl::migrate_v11_to_v12_fn` |
| v11<->v12 | down (v12->v11) | Minimal-doc omission preserved; verify_on_read knob presence preserved across reshape | same test; `v11_v12_round_trip_preserves_verify_on_read_knob_presence`; `v11.ncl::migrate_v12_to_v11_fn` |
| v12<->v13 | up (v12->v13) | Minimal-doc omission preserved | same test; `v12_v13_migration_preserves_payload_staging_presence_and_omission`; `v13.ncl::migrate_v12_to_v13_fn` |
| v12<->v13 | down (v13->v12) | Minimal-doc omission preserved | same test; `v12_v13_migration_preserves_payload_staging_presence_and_omission`; `v12.ncl::migrate_v13_to_v12_fn` |
| v13<->v14 | up (v13->v14) | Minimal-doc omission preserved; explicit values preserved | same test; `v13_to_v14_migration_preserves_explicit_values`; `v14.ncl::migrate_v13_to_v14_fn` |
| v13<->v14 | down (v14->v13) | Minimal-doc omission preserved; lossy only for new/derived path fields (documented) | same test; `v14_to_v13_migration_is_lossy_only_for_new_or_derived_path_fields`; `v13.ncl::migrate_v14_to_v13_fn` |
| v14<->v15 | up (v14->v15) | Minimal-doc omission preserved; tool runtime purity preserved | same test; `v14_to_v15_to_v14_migration_preserves_tool_runtime_purity`; `v15.ncl::migrate_v14_to_v15_fn` |
| v14<->v15 | down (v15->v14) | Minimal-doc omission preserved; tool runtime purity preserved | same test; `v14_to_v15_to_v14_migration_preserves_tool_runtime_purity`; `v14.ncl::migrate_v15_to_v14_fn` |
| v15<->v16 | up (v15->v16) | Minimal-doc omission preserved; step_output enabled presence preserved | same test; `v15_v16_round_trip_preserves_step_output_enabled`; `v16.ncl::migrate_v15_to_v16_fn` |
| v15<->v16 | down (v16->v15) | Minimal-doc omission preserved; step_output enabled presence preserved | same test; `v15_v16_round_trip_preserves_step_output_enabled`; `v15.ncl::migrate_v16_to_v15_fn` |
| v16<->v17 | up (v16->v17) | Minimal-doc omission preserved | same test; `v16_v17_migration_preserves_schema_dir_presence_and_old_default_values`; `v17.ncl::migrate_v16_to_v17_fn` |
| v16<->v17 | down (v17->v16) | Minimal-doc omission preserved | same test; `v16_v17_migration_preserves_schema_dir_presence_and_old_default_values`; `v16.ncl::migrate_v17_to_v16_fn` |

`same test` refers to `mediapm_conductor::config::versions::tests::adjacent_hop_migrations_preserve_minimal_document_omission` (v1..v17, both directions).

### Mediapm state (v1..v5, forward-only)

| Hop | Direction | Presence/known injection | Evidence |
| --- | --- | --- | --- |
| v1->v2/runtime | forward only | v1 legacy shape loads; v1-only fields dropped/mapped as contract defines; no down migration | `dispatch_reads_every_supported_version`; `dispatch_round_trips_every_supported_version_through_v5`; `from_json_value` (v1 arm) |
| v2->v3 | forward only | v2 `managed_tools` + optional `content_map_hash` migrated; absent/optional fields handled | `dispatch_reads_every_supported_version` (v2 representative); `dispatch_round_trips_every_supported_version_through_v5`; `v3::decode_v2_as_v3` |
| v3->v4 | forward only | v3 explicit `pending_force_rerun` dropped by v4 contract; absent `pending_force_rerun` stays absent (no synthesis) | `forward_migrations_preserve_omission_and_explicit_presence`; `dispatch_reads_every_supported_version` (v3); `dispatch_round_trips_every_supported_version_through_v5`; `v4::from_v3_into_v4` |
| v4->v5 | forward only | v4 explicit `workflow_states` dropped by v5 contract; absent `workflow_states` stays absent (no synthesis) | `forward_migrations_preserve_omission_and_explicit_presence`; `dispatch_reads_every_supported_version` (v4); `dispatch_round_trips_every_supported_version_through_v5`; `v5::from_v4_into_v5` |
| v5 (current) | forward/native | v5 minimal doc decodes; absent optional fields do not synthesize unknown fields | `forward_migrations_preserve_omission_and_explicit_presence`; `dispatch_reads_every_supported_version`; `dispatch_round_trips_every_supported_version_through_v5` |

No down-migration path exists (one-way forward ladder).

### Conductor state (v1..v7, forward-only)

| Hop | Direction | Presence/known injection | Evidence |
| --- | --- | --- | --- |
| v1->v2->...->v7 | forward only (CAS-backed) | v1 decode without CAS fails fast with actionable pointer; CAS-backed positive fixture decodes to v7 | `a_v1_document_without_cas_is_refused_and_points_at_the_cas_decoder`; `a_v1_cas_backed_document_decodes_through_the_forward_ladder` |
| v2->v3 | forward only | Forward migration composed through ladder to v7 | `a_v2_document_migrates_to_v3_without_resurrecting_its_save_modes` (isolated v2 JSON through `decode_state_json`) |
| v3->v4 | forward only | Forward migration preserves instance fields across composed ladder | `a_v3_document_decodes_through_the_v6_ladder` (asserts preserved/derived fields, no injected invalidation) |
| v4->v5 | forward only | Forward migration composed through ladder | `a_v4_document_decodes_through_the_forward_ladder` (isolated v4 JSON through `decode_state_json`) |
| v5->v6 | forward only | Forward migration preserves fields/nullability semantics | `a_v5_document_migrates_to_v7` (explicit/absent nullable facts, key version, outputs preserved) |
| v6->v7 | forward only | v6 absent `instance_key_secret_verifier` becomes `None`; explicit fields preserved | `v6_state_migrates_to_v7_with_null_secret_verifier`; `state_json_round_trip_preserves_every_recorded_field`; `keyed_records_and_secret_verifier_round_trip_through_v7_wire` |
| v7 (current) | forward/native | v7 round-trips; nullable facts explicit in JSON | `a_v7_document_decodes_unchanged`; `state_json_round_trip_preserves_every_recorded_field`; `nullable_facts_are_explicit_null_in_v7_json`; `encoded_state_declares_the_current_version` |

No down-migration path exists (one-way forward ladder).

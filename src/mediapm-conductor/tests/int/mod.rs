//! Contract-focused integration scenarios for the conductor.

/// External-data invariant and decode validation.
mod external_data_and_validation;

/// `add_tool_config` declares the content-map hashes an import writes.
mod tool_import_external_data;
mod tool_remove_external_data;

/// Bootstrap, validation, and state-shape focused checks.
mod bootstrap;

/// Per-step RPC layering — no transport timeout on `ExecuteStep` dispatch.
/// The test step runs the `mediapm-test-support` stub, so no shell is needed.
mod step_rpc_layering;

/// A tool's `env_vars` reach the process its step runs, proven through the
/// stub's emit manifest, whose path the document states.
mod tool_env_vars;

/// `conductor tool run` applies the tool's `env_vars` to the process it
/// spawns directly, proven through the same stub emit manifest.
mod passthrough_env;

/// A step whose input is a declared hash reads the declared bytes
/// (the test step is a real `sh` process).
mod step_input_external_data;

/// Instance GC with configurable TTL.
mod gc;
mod gc_automatic;

/// Cache-probe validity: a hit whose required output blob is gone from the
/// store re-executes instead of reusing the instance that names it.
mod cache_probe;

/// Every test that builds a `TestConductor` stops it before the fixture's
/// directory goes.
mod fixture_teardown;

/// A `full` capture records the empty-object constraint in the CAS; `true` does not.
mod capture_full_save;

/// Name-addressed capture union: one instance serves steps that declare
/// different names, a changed capture spec replaces only its entry, and two
/// steps disagreeing about one name's capture fail the run.
mod capture_union;

/// Decode + migration pipeline (regression: record field shorthand).
mod decode_migration;

/// Boot-time secret policy shared with embedding hosts.
mod cli_secret_policy;

/// Nickel schema sync-prevention tests — validates v2.ncl stays in sync
/// with `NickelDocument` Rust types.
mod schema_sync;

/// Schema strictness guard — re-asserts v2.ncl strictness properties
/// (closed envelope, non-empty strings, integer guards, closed platform keys).
mod schema_strictness;

/// Platform filtering: cfg-derived FOREIGN_PLATFORM_DIRS correctness and
/// the explicit link_to_sandbox_filtered API.
mod platform_filtering;

/// Provider pipeline: resolve → fetch → process for tool provisioning.
mod provider_pipeline;

/// Provision cache and download cache domain separation.
mod provision_domain_separation;

/// Runtime tmp dir lifecycle: sandbox roots removed on normal and failed
/// workflow exits.
mod runtime_tmp_lifecycle;

/// Guard test for the `src/http/` decoupling invariant that `build.rs`
/// otherwise only reports as a build abort.
mod http_decoupling;

/// Per-host HTTP gate: one limit per `host:port` shared by every client,
/// charged per redirect hop, held for the response body's lifetime.
mod http_gate;

/// Workflow progress screen: an overall bar the caller creates, one
/// pre-created worker-slot bar per pool member that is relabelled with
/// `SetTruncation` on every dispatch, plus `Advance` and
/// `FinishSuccess`/`FinishWarning`.
#[cfg(feature = "progress")]
mod workflow_progress;

/// Ready-queue scheduler: dependency-counter dispatch over a free worker
/// pool, with no level barrier. Ordering is observed through the test-only
/// `slow@v1` builtin, which the harness's `test-builtins` requirement makes
/// available, so this module needs no gate of its own.
mod workflow_scheduler;

/// Host-supplied builtin runners: a no-command step dispatches to the host's
/// runner and captures its output, and an id no runner supplies fails the run
/// before any step executes.
mod host_builtins;

/// A run hands its step requests the directory holding its outermost
/// document, the base a host runner resolves the document's relative paths
/// against.
mod outermost_config_dir;

/// Client-defined bar-label truncation: worker bars drop progress tally,
/// step bars yield the version before the tool name.
#[cfg(feature = "progress")]
mod progress_labels;

/// The binary's own entry point reaches its subcommands (cli-only: the test
/// spawns the binary, which Cargo builds only when the `cli` feature is on).
#[cfg(feature = "cli")]
mod cli_entry_point;

/// The spawned binary's `gc` subcommand runs the pass and prints its decision
/// (cli-only, for the same reason as `cli_entry_point`).
#[cfg(feature = "cli")]
mod cli_gc;

/// The spawned binary's `--config <RANK>:<PATH>` arguments decide the merge
/// end to end (cli-only, for the same reason as `cli_entry_point`).
#[cfg(feature = "cli")]
mod cli_config_rank;

/// The conductor surface's CAS open takes the merged document's runtime
/// policy (cli-only: `open_configured_cas` lives in the CLI module).
#[cfg(feature = "cli")]
mod cas_open_policy;

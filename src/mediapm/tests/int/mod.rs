//! Focused integration tests for mediapm contracts.

mod builtin_standalone;
mod builtins;
/// The runtime CAS policy reaches the store the service opens.
mod cas_open_policy;
/// Versioned config behavior, including the v6 instance-key secret policy.
mod config_versions;
mod demo;
mod demo_hierarchy_golden;
mod demo_online;
/// A local media source stages the bytes its content hash names.
mod local_source_staging;
/// End-to-end sanitize ownership: per-component flatten/interpolate/validate/commit.
#[cfg(unix)]
mod materialization_sanitize_ownership;
/// The committed media fixture the offline demo asserts against.
mod media_fixture;
/// Hermetic media-tagger metadata-stage tests over a mocked network.
mod media_tagger_hermetic;
/// Nickel schema strictness tests (S-C1..S-C10) — validates the strict
/// closed-contract surface of `v1.ncl`/`mod.ncl` and the contract export.
mod schema_strictness;
/// Nickel schema sync-prevention tests — pins the live Nickel contract
/// sources against the `MediaPmDocument` Rust runtime model they resolve to,
/// and pins that no Rust migration dispatcher mirrors the Nickel ladder.
mod schema_sync;
// CAUTION: This is tool-sync integration (MediaPmService::sync_tools()).
// Do NOT put workflow-sync or state-sync tests here.
mod tool_sync;

/// All-platform document structure integration: verifies that managed
/// tools have per-OS content-map entries and non-empty command selectors.
mod all_platform;
/// Offline auth commands reaching the configured auth file through the API.
mod auth_commands;
/// Online auth commands driven by the local mock and the library endpoint seam.
#[cfg(feature = "cli")]
mod auth_commands_online_mocked;
/// A test or example may not resolve the default user download cache root;
/// the scan allowlists the lines that legitimately name it (spec S4).
mod cache_root_guard;
/// One instance, several capture names: two steps over identical work union
/// their outputs and both variants materialize.
mod capture_union;
/// A CAS subcommand reaches the CAS CLI through the `mediapm cas` passthrough.
#[cfg(feature = "cli")]
mod cas_passthrough;
/// Runtime child-process spawns must use the whitelisted child environment.
mod child_env_scan;
/// The binary and the extracted CLI definition describe the same commands.
#[cfg(feature = "cli")]
mod cli_surface;
/// The completion scripts a build script writes agree with the CLIs they describe.
#[cfg(feature = "cli")]
mod completion_contract;
/// The hop from a `mediapm.ncl` lifecycle group to the conductor facade's
/// GC knobs: document-stated values reach the sweep, a stated service
/// override beats the document, and an unset pair keeps the defaults.
mod conductor_gc_settings;
/// A help request through the conductor passthrough prints what it was asked for.
#[cfg(feature = "cli")]
mod conductor_passthrough;
/// Dual-write strategy: state.json always-writes, NCL files skip when unchanged.
mod dual_write;
/// Every CAS hash a generated step names must be declared as external data.
mod import_payload_rooting;
/// Explicit invalidation: invalidating a media step must re-execute its
/// workflow on the next sync even though the step's material is unchanged.
mod media_step_invalidation;
/// The service hands its workspace metadata cache to the materializer probe.
mod metadata_probe_cache_hop;
/// Re-sync over an unchanged library: the second run must skip no path.
mod resync;
/// Runtime root `.gitignore` creation on service construction.
mod runtime_gitignore;
/// Each source owner of a service must await its shutdown.
mod service_shutdown_guard;
/// A generated document this build cannot decode is regenerated, not fatal.
mod stale_generated_document;
/// State JSON persistence and migration tests.
mod state_persistence;
/// Double-run idempotency: an immediate second sync must execute no workflow
/// step and re-materialize no path.
mod sync_idempotency_double_run;
/// Per-phase sync observer wiring and centralized output primitives.
mod sync_observer;
/// `--only` step selection: an unselected phase leaves no side effect behind.
mod sync_only;
/// Phase budgets stop a phase and report it as a typed timeout.
mod sync_phase_timeout;
/// One-terminal-per-sync progress ownership across all three sync phases.
mod sync_progress;
/// Workflow-step incrementality and impure-output survival guarantees (T8 C2).
mod workflow_incrementality;

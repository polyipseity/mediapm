//! # mediapm-conductor
//!
//! Orchestration contracts and state model for mediapm.
//!
//! This crate provides the runtime configuration model, the orchestration
//! state model, and the deterministic workflow coordinator that drives
//! step execution across a pool of actor-backed workers.
//!
// Targeted dead-code suppressions for intentional placeholder items.

pub mod api;
pub mod cache;
pub mod cache_user_level;
pub mod conductor_impl;
pub mod config;
pub mod defaults;
pub mod derived_hash;
pub mod diagnostics;
pub mod env_registry;
pub mod error;
pub mod gc;
pub mod hex_codec;
pub mod http;
pub mod instance_key;
pub mod instance_key_secret;
pub mod keyed_hash;
mod maintenance;
pub mod orchestration;
mod outputs;
pub mod provision;
pub mod runtime_env;
pub mod schema_export;
pub mod state;
pub mod task_pool;
pub mod tools;
pub mod work_material;

// CLI sub-modules (flattened from cli/ directory).
#[cfg(feature = "cli")]
pub mod cli;
pub mod cli_document_io;
#[cfg(feature = "cli")]
pub mod cli_tools;

// Re-exports for the public API surface.
pub use api::{
    ConductorApi, InstanceMarkerCounts, ManagedToolExecutableResolution, PathOverrides, RunSummary,
    RunWorkflowOptions, RuntimeDiagnostics, RuntimeStoragePaths, StepOutputsRequest,
    emit_workflow_run_summary_line, render_workflow_run_summary_line,
    resolve_managed_tool_executable_with_filesystem_cas,
};
pub use conductor_impl::Conductor;
pub use config::documents::{NickelDocument, tool_literal_env_vars};
pub use config::source::{ConfigOrigin, ConfigSource, ConfigSourceParseError};
pub use config::versions::{
    decode_document, encode_document, encode_document_explicit, encode_generated_document,
    merge_document_sources,
};
pub use config::{
    ConfigPayloadStaging, ExternalDataEntry, InputBinding, OutputCaptureSpec, PayloadStaging,
    SaveMode, ToolInputKind, ToolInputSpec, ToolKindSpec, ToolRuntime, ToolSpec, WorkflowSpec,
    WorkflowStepSpec, default_runtime_inherited_env_vars,
};
pub use derived_hash::DerivedHash;
pub use error::{ConductorError, ShutdownError};
pub use instance_key::{
    INSTANCE_KEY_VERSION, MigratedKeyMaterial, MigratedV9Material, V7_INSTANCE_KEY_VERSION,
    V8_INSTANCE_KEY_VERSION, V8KeyMaterial, V9KeyMaterial, derive_instance_key,
    derive_instance_key_for_version, derive_instance_key_v7, derive_instance_key_v8,
    derive_instance_key_v9, derive_migrated_v8_key, input_binding_to_string, instance_key_domain,
    instance_key_hash_from_resolved_value_bytes, instance_key_value_bytes_for_context_only_binding,
    instance_matches_stored_key, instance_output_tokens, key_material_for_builtin,
    key_material_for_command_parts, key_material_for_tool, merge_step_input_bindings,
    migrate_terms, migrate_v8_to_v9, output_tokens_from_outputs, references_environment,
};
pub use instance_key_secret::ResolvedSecretMode;
pub use orchestration::step_worker::inputs::{
    InstanceKeyInputValues, resolve_instance_key_input_values,
};
pub use outputs::{PreparedStepOutputsRun, resolve_step_outputs_root, step_outputs_line};
pub use state::ConductorState;
pub use state::versions::{decode_state_json, encode_state_json};
pub use state::{
    CapturedOutput, EnvVarEntry, EnvVarSource, OutputSaveMode, ResolvedInput, StepRef,
    ToolCallInstance, derive_tool_call_instance_key,
};
pub use task_pool::{TaskHandle, TaskOutcome, TaskPool};
pub use tools::registered_builtin_ids;
#[cfg(feature = "tool-presets")]
pub use tools::spec;
pub use work_material::{
    StepWorkMaterial, instance_matches_work, merge_output_specs, output_tokens,
    producible_output_specs, step_instance_reusable, warn_discarded_step_fields,
};

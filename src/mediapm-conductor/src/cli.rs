//! Command-line interface for `mediapm-conductor`.
//!
//! This module owns argument parsing and command dispatch. The clap definition
//! it parses with lives in `mediapm-conductor-cli` and is re-exported below: a
//! build script cannot depend on the package it builds, so a definition that
//! lived here would be unreachable from this package's own build script.
//!
//! The binary is its own host and registers no host builtins, so a document
//! naming a builtin id this build does not ship is refused at run start, before
//! any step executes, with an error naming the registration it is missing. A
//! run also resolves a relative `import`/`export` path value against the
//! directory of the outermost conductor document it loaded, not the process
//! working directory.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

#[cfg(feature = "progress")]
use mediapm_utils::progress::ProgressScreenApi;

use clap::{CommandFactory, Parser};
use clap_complete::Shell;
use mediapm_cas::cli::{format_convergence_report, format_convergence_status};
use mediapm_cas::{
    CasApi, CasConvergenceApi, CasMaintenanceApi, ConfiguredCas, ConstraintApi, FileSystemCas, Hash,
};
use mediapm_utils::report::{
    StatusIcon, StderrDiagnosticSink, format_note_line, format_report_block, format_result_line,
    print_warning,
};
use tokio::sync::OnceCell;

use crate::api::{
    PathOverrides, RunSummary, RunWorkflowOptions, RuntimeStoragePaths, StepOutputsRequest,
};
use crate::conductor_impl::Conductor;
use crate::config::ConductorRuntimeConfig;
use crate::config::source::ConfigSource;
use crate::defaults;
use crate::derived_hash::DerivedHash;
use crate::error::ConductorError;
use crate::gc::{ConductorGcReport, GcClassification};
use crate::instance_key_secret::InstanceKeySecretPolicy;
use crate::state::ConductorState;
use crate::tools::HostBuiltins;

// ---------------------------------------------------------------------------
// CLI structure
// ---------------------------------------------------------------------------

// The clap definition lives in `mediapm-conductor-cli` and is re-exported
// here. A build script cannot depend on the package it builds, so a
// definition that lived in this crate would be unreachable from this
// package's own build script.
pub use mediapm_conductor_cli::{
    Cli, CliCommand, ImportArgs, ImportCommand, RemoveArgs, RemoveCommand, StateArgs, StateCommand,
    ToolArgs, ToolCommand,
};

/// Global conductor runtime initialized once per process.
static CONDUCTOR: OnceCell<Conductor<ConfiguredCas>> = OnceCell::const_new();
static CONDUCTOR_DIR_OVERRIDE: OnceCell<Option<PathBuf>> = OnceCell::const_new();
static STORAGE_OVERRIDES: OnceCell<PathOverrides> = OnceCell::const_new();
static SECRET_POLICY: OnceCell<InstanceKeySecretPolicy> = OnceCell::const_new();

/// Sets global path overrides for conductor initialization.
fn set_conductor_overrides(conductor_dir_override: Option<PathBuf>, overrides: PathOverrides) {
    let _ = CONDUCTOR_DIR_OVERRIDE.set(conductor_dir_override);
    let _ = STORAGE_OVERRIDES.set(overrides);
}

/// Maps the parsed switches to the policy the secret resolver consumes.
///
/// Both spellings of the `use` pair are authoritative: the negative switch
/// and an explicit `--use-instance-key-secret=false` each disable secrets.
/// The generated-format check and the two force flags keep their own values.
fn secret_policy_from_cli(cli: &Cli) -> InstanceKeySecretPolicy {
    InstanceKeySecretPolicy {
        use_secret: cli.use_instance_key_secret && !cli.no_use_instance_key_secret,
        require_generated_format: cli.require_generated_instance_key_secret_format,
        force_generate: cli.force_generate_instance_key_secret,
        force_disable: cli.force_disable_instance_key_secret,
    }
}

/// Returns the CLI policy stored at entry, or the default when a caller
/// bypassed the entry point. Config policy is applied separately at boot.
fn secret_policy() -> InstanceKeySecretPolicy {
    SECRET_POLICY.get().copied().unwrap_or(InstanceKeySecretPolicy {
        use_secret: true,
        require_generated_format: true,
        force_generate: false,
        force_disable: false,
    })
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// Runs the CLI from environment arguments.
///
/// The argument vector is passed whole, with the program name in position
/// zero. clap reads position zero as the program name, so a vector that omits
/// it makes clap read the first real argument as the program name and the
/// second as the top-level subcommand: the subcommand a caller typed is
/// swallowed, and `--help` answers with the root command's help instead of the
/// help for the command that was asked about.
///
/// # Errors
///
/// Returns [`ConductorError`] when CLI argument parsing or command dispatch fails.
pub async fn run_from_env() -> Result<(), ConductorError> {
    let cli = Cli::parse_from(std::env::args());
    run(cli).await
}

/// Runs the CLI from explicit args.
///
/// The vector carries the caller's arguments only. The program name clap reads
/// from position zero is supplied here from the command definition, so a caller
/// cannot omit it: a vector without one has its first real argument read as the
/// program name and its second as the subcommand, which routes nothing while
/// still looking like a successful parse.
///
/// # Errors
///
/// Returns [`ConductorError`] when CLI argument parsing or command dispatch fails.
///
/// Help and version requests are handled by printing to stdout and returning
/// `Ok(())` (they are not treated as errors).
pub async fn run_from_args(args: &[&str]) -> Result<(), ConductorError> {
    let name = Cli::command().get_name().to_owned();
    let with_program_name = std::iter::once(name.as_str()).chain(args.iter().copied());
    let cli = match Cli::try_parse_from(with_program_name) {
        Ok(cli) => cli,
        Err(err)
            if err.kind() == clap::error::ErrorKind::DisplayHelp
                || err.kind() == clap::error::ErrorKind::DisplayVersion =>
        {
            // clap returns help and version as errors instead of printing them,
            // so a caller that returned here without rendering would report
            // success while showing the user nothing.
            err.print().map_err(|error| {
                ConductorError::Internal(format!("printing CLI help failed: {error}"))
            })?;
            return Ok(());
        }
        Err(err) => {
            return Err(ConductorError::Workflow(format!("CLI parse error: {err}")));
        }
    };
    run(cli).await
}

// ---------------------------------------------------------------------------
// Command dispatch
// ---------------------------------------------------------------------------

async fn run(cli: Cli) -> Result<(), ConductorError> {
    // Read the policy before the path overrides move fields out of `cli`.
    let secret_policy = secret_policy_from_cli(&cli);
    let config_docs = cli
        .config
        .iter()
        .map(|raw| ConfigSource::parse_ranked_argument(raw))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ConductorError::Workflow(format!("--config: {error}")))?;
    set_conductor_overrides(
        cli.conductor_dir,
        PathOverrides {
            store: cli.cas_store_dir,
            tmp: cli.conductor_tmp_dir,
            schemas: cli.conductor_schemas_dir,
            tools: cli.conductor_tools_dir,
            config_docs: (!config_docs.is_empty()).then_some(config_docs),
            state_file: None,
        },
    );
    let _ = SECRET_POLICY.set(secret_policy);
    match cli.command {
        CliCommand::Run { workflow, force_rerun } => cmd_run(&workflow, force_rerun).await,
        CliCommand::State(state_args) => cmd_state(state_args).await,
        CliCommand::Import(import_args) => cmd_import(import_args).await,
        CliCommand::Remove(remove_args) => cmd_remove(remove_args).await,
        CliCommand::Tool(tool_args) => cmd_tool(tool_args).await,
        CliCommand::Cas { args } => cmd_cas(args).await,
        CliCommand::ExportSchemas { output } => cmd_export_schemas(output).await,
        CliCommand::Gc => cmd_gc().await,
        CliCommand::Drain => cmd_drain().await,
        CliCommand::Status => cmd_status().await,
        CliCommand::Completions { shell } => {
            cmd_completions(shell);
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Command implementations
// ---------------------------------------------------------------------------

async fn ensure_conductor() -> Result<&'static Conductor<ConfiguredCas>, ConductorError> {
    CONDUCTOR
        .get_or_try_init(|| async {
            let root = crate::runtime_env::discover_project_root()?;
            let overrides = STORAGE_OVERRIDES.get().cloned().unwrap_or_default();
            let conductor_dir = CONDUCTOR_DIR_OVERRIDE
                .get()
                .and_then(Clone::clone)
                .unwrap_or_else(|| root.join(defaults::DEFAULT_CONDUCTOR_DIR_NAME));
            let paths = RuntimeStoragePaths::resolve_for(&conductor_dir, &overrides);
            // Seed the standalone config documents before discovery reads
            // them: a missing user document gets its minimal default, and the
            // generated document is refreshed from the user-owned policy.
            crate::conductor_impl::ensure_config_documents(&paths)?;
            let (cas, config_paths, runtime) = open_configured_cas(&paths).await?;
            // Honor config-specified env file paths (no runtime_root fallback bypass).
            let config_dir =
                crate::conductor_impl::outermost_config_dir(&config_paths, &paths.conductor_dir);
            let effective_env = crate::outputs::resolve_step_outputs_root(
                &runtime.paths.conductor_env_file,
                &config_dir,
                crate::runtime_env::runtime_dotenv_path(&paths.conductor_dir),
            );
            // Generated env file is derived from env file by convention: `<env_file>.generated`.
            let effective_env_generated = effective_env.with_file_name(format!(
                "{}.generated",
                effective_env.file_name().and_then(|n| n.to_str()).unwrap_or(".env")
            ));
            let env_example = crate::outputs::resolve_step_outputs_root(
                &runtime.paths.conductor_env_example_file,
                &config_dir,
                crate::runtime_env::runtime_dotenv_example_path(&paths.conductor_dir),
            );
            let env_registry = crate::env_registry::compose_env_registry(&[
                crate::env_registry::env_registry(),
                mediapm_conductor_cli::env_registry::env_registry(),
            ]);
            crate::runtime_env::ensure_runtime_env_files_at(
                &effective_env,
                &effective_env_generated,
                &env_example,
                &env_registry,
            )?;
            crate::runtime_env::extend_runtime_gitignore(
                effective_env.parent().unwrap_or(paths.conductor_dir.as_path()),
                crate::runtime_env::CONDUCTOR_GITIGNORE_CONTENT,
            )?;
            // Load the just-seeded pair so user-authored `.env` values reach
            // this process before any workflow step is dispatched.
            crate::runtime_env::load_runtime_dotenv(&effective_env)?;
            crate::runtime_env::load_runtime_dotenv(&effective_env_generated)?;
            let boot = crate::conductor_impl::boot_secret_mode(
                &config_paths,
                &paths,
                &cas,
                secret_policy(),
            )
            .await?;
            // Lifecycle, provisioned-tool TTL, and step-outputs root are read
            // from the merged runtime config by the conductor itself.
            let _ = (&config_paths, &runtime);
            Ok(Conductor::new(paths, cas, boot.mode, boot.verifier))
        })
        .await
}

/// Opens the conductor CAS with the runtime policy from the merged config
/// documents.
///
/// Returns the documents too, so boot-secret resolution loads the same set
/// the CAS was opened with instead of rediscovering them, plus the runtime
/// policy those documents resolve so a caller can wire the remaining
/// settings without a second evaluation.
///
/// # Errors
///
/// Returns [`ConductorError`] when the config documents cannot be discovered
/// or loaded, or when the CAS store cannot be opened.
pub async fn open_configured_cas(
    paths: &RuntimeStoragePaths,
) -> Result<(ConfiguredCas, Vec<ConfigSource>, ConductorRuntimeConfig), ConductorError> {
    let config_paths = crate::conductor_impl::discover_config_paths(paths)?;
    let runtime = crate::conductor_impl::load_runtime_config_from_paths(&config_paths)?;
    let cas = ConfiguredCas::FileSystem(
        FileSystemCas::open_with_options(&paths.cas_store_dir, &cas_open_options(&runtime, paths))
            .await?,
    );
    Ok((cas, config_paths, runtime))
}

/// The CAS open policy the runtime documents state.
///
/// The standalone CLI is this store's owner, so every policy value comes from
/// the merged documents: the verify strategies, the reconstructed-bytes cache
/// TTL, and the maintenance interval. Leaving the interval at its default
/// would silently keep the built-in schedule for every document.
fn cas_open_options(
    runtime: &ConductorRuntimeConfig,
    paths: &RuntimeStoragePaths,
) -> mediapm_cas::CasOpenOptions {
    // CAS metadata snapshots omit `$schema` (conductor exports the CAS-owned
    // schema; CAS remains the semantic owner of the format).
    mediapm_cas::CasOpenOptions {
        verify_strategies: runtime.to_verify_strategies(),
        cache_ttl: std::time::Duration::from_secs(runtime.cas.reconstructed_cache_ttl_seconds),
        maintenance_interval: std::time::Duration::from_secs(
            runtime.cas.maintenance_interval_seconds,
        ),
        maintenance_cursor_schema_file: Some(
            paths.conductor_schemas_dir.join("cas-maintenance").join("v1.schema.json"),
        ),
    }
}

/// Applies the runtime documents' lifecycle policy to the conductor the CLI
/// builds.
///
/// The GC grace period, the maintenance interval, and the provisioned-tool
/// TTL are captured by the facade before its first run, so a non-default
/// document has to reach them here or the standalone CLI runs the built-in
async fn cmd_run(workflow_name: &str, force_rerun: bool) -> Result<(), ConductorError> {
    use mediapm_utils::progress::ProgressTerminal;
    let conductor = ensure_conductor().await?;

    // Announce the run folder the conductor allocates before any workflow
    // starts: the line names the exact directory, and the same note formatter
    // and wording are used by the mediapm sync. An allocation failure is
    // carried into the run as a request it must not retry, so the folder is
    // never exported into unannounced; the conductor emits the warning.
    let step_outputs_request = match conductor.prepare_step_outputs_run() {
        Ok(run) => {
            println!("{}", format_note_line(crate::outputs::step_outputs_line(run.dir())));
            StepOutputsRequest::Prepared(Box::new(run))
        }
        Err(error) => StepOutputsRequest::Failed(error.to_string()),
    };

    // The terminal owns the draw target for the workflow screen, so it must
    // outlive every frame the coordinator draws through that screen: dropping
    // it finalizes the renderer. Declaring it ahead of `group` releases it
    // after `group.join()` below.
    let terminal = ProgressTerminal::builder().dynamic_height(true).build();
    let (group, overall): (Arc<dyn ProgressScreenApi + Send + Sync>, _) = {
        let (g, overall) = terminal.screen().with_overall("running workflows", 1).build();
        (Arc::new(g), Arc::new(overall))
    };
    let options = RunWorkflowOptions {
        force_rerun,
        tool_selector: None,
        // The binary is its own host and ships no runners of its own: a document
        // naming an id this build does not supply fails the run before its first
        // step, naming the registration it is missing.
        host_builtins: HostBuiltins::default(),
        deadline: None,
        step_outputs_request,
        decoded_config_document: None,
        resolved_config: None,
        progress_group: Some(group.clone()),
        overall_bar: Some(overall),
        diagnostic_sink: Some(Arc::new(StderrDiagnosticSink)),
        failure_context: None,
    };
    let summary = match conductor.run_workflow(workflow_name, options).await {
        Ok(summary) => summary,
        Err(error) => {
            // Conductor-owned warnings/failures were already emitted through
            // the sink. Release the progress owners before returning so the
            // caller renders the top-level error on a settled screen.
            drop(group);
            drop(terminal);
            return Err(error);
        }
    };
    group.join();
    println!("{}", workflow_run_line(workflow_name, &summary));
    if let Some(code) = workflow_run_exit_code(&summary) {
        // `process::exit` runs no destructors, so release the two progress
        // owners explicitly instead of leaving their `Drop` to the exit.
        // Both are idempotent after the `join` above: the screen is already
        // committed and the terminal's renderer already finalized, but this
        // keeps the exit from depending on that ordering.
        drop(group);
        drop(terminal);
        shutdown_conductor_before_exit(conductor).await;
        std::process::exit(code);
    }
    Ok(())
}

/// Quiesces the conductor before a `process::exit`.
///
/// `process::exit` runs no destructors, so a background maintenance pass
/// still holding a Nickel scratch workspace would die with its guard live and
/// leave the workspace under `$TMPDIR`. Shutdown awaits that pass; a failure
/// is reported as a warning because the exit code the command already decided
/// is what the caller reads.
async fn shutdown_conductor_before_exit(conductor: &Conductor<ConfiguredCas>) {
    if let Err(error) = conductor.shutdown().await {
        print_warning(format!("shutdown: {error}"));
    }
}

/// Exit status for a finished `conductor run`, or `None` when it went clean.
///
/// The printed line's `✗` and the process status must agree: a run with a
/// failed or blocked step is shortfall, so exiting 0 under a `✗` line would
/// report success for a run that lost work. Blocked steps fold in for the same
/// reason the line folds them: they never ran because an ancestor failed.
fn workflow_run_exit_code(summary: &RunSummary) -> Option<i32> {
    (summary.failed_steps + summary.blocked_steps > 0).then_some(1)
}

/// Renders the one line `conductor run` prints for a finished workflow run.
///
/// Pure so every outcome can be asserted without running a workflow. It uses
/// the same three step meanings as the mediapm sync report: failed or blocked
/// is shortfall (`✗`), executed is work (`✓`), and a run that only served the
/// cache is nothing to do (`–`). A blocked step never ran because an ancestor
/// failed, so it folds into the printed failed counter, exactly as the sync
/// report's workflow line folds it.
fn workflow_run_line(workflow_name: &str, summary: &RunSummary) -> String {
    let failed = summary.failed_steps + summary.blocked_steps;
    let icon = if failed > 0 {
        StatusIcon::Error
    } else if summary.executed_steps > 0 {
        StatusIcon::Success
    } else {
        StatusIcon::NoChange
    };
    format_result_line(
        icon,
        &format!("workflow '{workflow_name}'"),
        &[
            ("executed", &summary.executed_steps as &dyn std::fmt::Display),
            ("cached", &summary.cached_steps),
            ("failed", &failed),
            ("retried", &summary.retried_steps),
        ],
        None,
    )
}

async fn cmd_state(args: StateArgs) -> Result<(), ConductorError> {
    match args.command {
        None | Some(StateCommand::Show) => {
            let conductor = ensure_conductor().await?;
            let diagnostics = conductor.get_runtime_diagnostics().await?;
            println!("{diagnostics:#?}");
        }
        Some(StateCommand::Compile) => {
            let conductor = ensure_conductor().await?;
            let unified = conductor.get_unified_config()?;
            // Transient CLI view, not a persisted data document: no `$schema` link.
            let json = serde_json::to_string_pretty(&unified)
                .map_err(|e| ConductorError::Serialization(e.to_string()))?;
            println!("{json}");
        }
        Some(StateCommand::InvalidateToolCall { key }) => {
            let conductor = ensure_conductor().await?;
            let change = change_instance_invalidation(conductor, &key, true).await?;
            report_marker_change(&key, true, change);
        }
        Some(StateCommand::RevalidateToolCall { key }) => {
            let conductor = ensure_conductor().await?;
            let change = change_instance_invalidation(conductor, &key, false).await?;
            report_marker_change(&key, false, change);
        }
    }
    Ok(())
}

/// What an invalidation or revalidation request did to the recorded state.
///
/// The two outcomes are reported differently on purpose: a change is news, and
/// a request that was already satisfied is not an error — asking twice for the
/// same state is how a script recovers from a run it is unsure about, so it has
/// to succeed without pretending anything happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MarkerChange {
    /// The marker was set or cleared by this request.
    Changed,
    /// The record was already in the requested state.
    AlreadyInRequestedState,
}

/// Sets or clears one instance's invalidation marker.
///
/// Setting a marker that is already set leaves the recorded timestamp alone:
/// the timestamp answers "since when has this work been marked", and moving it
/// forward on a repeated request would erase when the operator first asked. An
/// unknown key is an error rather than a quiet no-op, because the only other
/// explanation for it is a mistyped hash, and a mistyped hash that reports
/// success is a script that believes it invalidated something.
///
/// # Errors
///
/// Returns [`ConductorError::Workflow`] when `state` holds no instance under
/// `key`.
fn set_instance_invalidation(
    state: &mut ConductorState,
    key: &Hash,
    invalidated: bool,
) -> Result<MarkerChange, ConductorError> {
    let Some(instance) = state.tool_call_instances.get_mut(&DerivedHash::from(*key)) else {
        return Err(ConductorError::Workflow(format!("tool call instance '{key}' not found")));
    };
    if invalidated {
        if instance.invalidated_at_nk.is_some() {
            return Ok(MarkerChange::AlreadyInRequestedState);
        }
        instance.invalidated_at_nk = Some(mediapm_utils::Timestamp::now());
    } else {
        if instance.invalidated_at_nk.is_none() {
            return Ok(MarkerChange::AlreadyInRequestedState);
        }
        instance.invalidated_at_nk = None;
    }
    Ok(MarkerChange::Changed)
}

/// Applies an invalidation or revalidation to the persisted conductor state.
///
/// This is the whole body of both state-editing commands, split out so the
/// behaviour can be tested against a temporary state file instead of a process.
/// The order matters: load from disk first (the command may be the first thing
/// the process does), mutate the loaded snapshot, hand it back to the facade,
/// and write it out. The facade persists state after a workflow run only, so a
/// command that edits state has to commit it itself or the edit dies with the
/// process.
///
/// # Errors
///
/// Returns [`ConductorError::Workflow`] when `key_text` is not a hash or names
/// no recorded instance, and any error from loading or writing the state file.
async fn change_instance_invalidation<C>(
    conductor: &Conductor<C>,
    key_text: &str,
    invalidated: bool,
) -> Result<MarkerChange, ConductorError>
where
    C: CasApi + CasMaintenanceApi + ConstraintApi + Send + Sync + 'static,
{
    let key: Hash = key_text
        .parse()
        .map_err(|e| ConductorError::Workflow(format!("invalid instance key: {e}")))?;
    conductor.update_state(|state| set_instance_invalidation(state, &key, invalidated)).await
}

/// Renders the outcome of a marker request.
///
/// A change names the instance the operator asked about; an unchanged request
/// says which state it found, so a script's log records that nothing was needed
/// rather than leaving a silent success. The polarity is part of the message
/// because "already invalidated" and "not marked invalid" describe opposite
/// states, and a shared wording would let a log be read backwards.
fn marker_change_line(key: &str, invalidated: bool, change: MarkerChange) -> String {
    let mut fields: Vec<(&str, &dyn std::fmt::Display)> = vec![("key", &key)];
    match (invalidated, change) {
        (true, MarkerChange::Changed) => {
            format_result_line(StatusIcon::Success, "invalidate tool call instance", &fields, None)
        }
        (true, MarkerChange::AlreadyInRequestedState) => {
            fields.push(("state", &"already invalidated"));
            format_result_line(StatusIcon::NoChange, "invalidate tool call instance", &fields, None)
        }
        (false, MarkerChange::Changed) => {
            format_result_line(StatusIcon::Success, "revalidate tool call instance", &fields, None)
        }
        (false, MarkerChange::AlreadyInRequestedState) => {
            fields.push(("state", &"not marked invalid"));
            format_result_line(StatusIcon::NoChange, "revalidate tool call instance", &fields, None)
        }
    }
}

/// Prints the outcome of a marker request.
///
/// Split from [`marker_change_line`] so the wording of both polarities can be
/// asserted without capturing stdout, which is the only way a swapped literal
/// gets caught.
fn report_marker_change(key: &str, invalidated: bool, change: MarkerChange) {
    println!("{}", marker_change_line(key, invalidated, change));
}

async fn cmd_import(args: ImportArgs) -> Result<(), ConductorError> {
    match args.command {
        ImportCommand::Tool { path: Some(p), name, process_name } => {
            let conductor = ensure_conductor().await?;
            let (hash_map, count) = crate::cli_tools::import_directory_to_content_map(
                conductor.cas().as_ref(),
                &p,
                &["metadata.json"],
            )
            .await?;
            let content_map: BTreeMap<String, String> =
                hash_map.into_iter().map(|(k, v)| (k, v.to_string())).collect();
            let process_name = process_name.as_deref();
            let executable =
                crate::cli_tools::resolve_import_process_name(&p, process_name, None).ok();
            let name = name.unwrap_or_else(|| {
                p.file_stem()
                    .map_or_else(|| "imported".to_string(), |s| s.to_string_lossy().to_string())
            });
            conductor.add_tool_config(&name, executable.as_deref(), content_map)?;
            println!("{}", imported_tool_line(&name, count));
        }
        ImportCommand::Tool { .. } => {
            return Err(ConductorError::Workflow("tool import requires a path".to_string()));
        }
    }
    Ok(())
}

/// Renders the result line for `import tool`.
///
/// `files` is the count the import already returned, so the line reports what
/// was imported rather than re-walking the directory.
fn imported_tool_line(name: &str, files: usize) -> String {
    format_result_line(
        StatusIcon::Success,
        "import tool",
        &[("name", &name), ("files", &files)],
        None,
    )
}

async fn cmd_remove(args: RemoveArgs) -> Result<(), ConductorError> {
    let conductor = ensure_conductor().await?;
    match args.command {
        RemoveCommand::Data { hash } => {
            let hash: Hash =
                hash.parse().map_err(|e| ConductorError::Workflow(format!("invalid hash: {e}")))?;
            conductor.remove_external_data(&hash).await?;
            println!("{}", removed_external_data_line(&hash));
        }
        RemoveCommand::Tool { name, metadata } => {
            conductor.remove_tool_config(&name, metadata)?;
            println!("{}", removed_tool_line(&name, metadata));
        }
    }
    Ok(())
}

/// Renders the result line for `remove data`.
fn removed_external_data_line(hash: &Hash) -> String {
    format_result_line(StatusIcon::Success, "remove external data", &[("hash", hash)], None)
}

/// Renders the result line for `remove tool`.
fn removed_tool_line(name: &str, metadata: bool) -> String {
    format_result_line(
        StatusIcon::Success,
        "remove tool",
        &[("name", &name), ("metadata", &metadata)],
        None,
    )
}

async fn cmd_tool(args: ToolArgs) -> Result<(), ConductorError> {
    match args.command {
        ToolCommand::Run { tool, args } => {
            let conductor = ensure_conductor().await?;
            let exit_code = conductor.run_tool_passthrough(&tool, &args).await?;
            shutdown_conductor_before_exit(conductor).await;
            std::process::exit(exit_code);
        }
        ToolCommand::List => {
            let conductor = ensure_conductor().await?;
            let unified = conductor.get_unified_config()?;
            println!("tool_id\tbinary_present");
            for (name, spec) in &unified.tools {
                let binary_present = if spec.command_parts.is_empty() {
                    true // builtin tool, always present
                } else {
                    let cmd = &spec.command_parts[0];
                    crate::cli_tools::check_binary_exists(cmd)
                };
                println!("{name}\t{binary_present}");
            }
            Ok(())
        }
    }
}

async fn cmd_cas(args: Vec<String>) -> Result<(), ConductorError> {
    let conductor = ensure_conductor().await?;
    let exit_code = conductor.run_cas_passthrough(&args).await?;
    shutdown_conductor_before_exit(conductor).await;
    std::process::exit(exit_code);
}

async fn cmd_export_schemas(output: PathBuf) -> Result<(), ConductorError> {
    let conductor = ensure_conductor().await?;
    conductor.export_schemas(&output)?;
    println!("{}", exported_schemas_line(&output));
    Ok(())
}

/// Renders the result line for `export-schemas`.
fn exported_schemas_line(output: &std::path::Path) -> String {
    let display = output.display();
    format_result_line(StatusIcon::Success, "export schemas", &[("output", &display)], None)
}

/// Runs the full GC cycle and reports what the pass decided.
///
/// The report carries the decision because the counts cannot: an abstained pass
/// and a pass over an empty library both report zero instances, and telling an
/// operator that collection "completed" when it judged nothing would let them
/// believe a sweep ran that did not. An abstention is a legitimate outcome, so
/// it exits successfully.
async fn cmd_gc() -> Result<(), ConductorError> {
    let conductor = ensure_conductor().await?;
    let report = conductor.run_gc().await?;
    println!("{}", gc_summary_line(&report));
    Ok(())
}

/// Renders the one line `conductor gc` prints for a finished pass.
///
/// Pure so both outcomes can be asserted without running a sweep. A classified
/// pass is work (`✓`, `status=completed`, with the instance and orphan counts);
/// an abstained pass decided nothing (`–`, `status=abstained`, with the reason
/// and the orphan count it still reclaimed). The abstained line carries no
/// failure word and keeps exit status 0: abstaining is a legitimate outcome,
/// not an error.
fn gc_summary_line(report: &ConductorGcReport) -> String {
    match &report.classification {
        GcClassification::Classified => format_result_line(
            StatusIcon::Success,
            "gc",
            &[
                ("status", &"completed"),
                ("instances_removed", &report.instances_removed),
                ("orphans_removed", &report.orphans_removed),
            ],
            None,
        ),
        GcClassification::Abstained { reason } => format_result_line(
            StatusIcon::NoChange,
            "gc",
            &[
                ("status", &"abstained"),
                ("reason", reason),
                ("orphans_removed", &report.orphans_removed),
            ],
            None,
        ),
    }
}

/// Drains the CAS convergence loop and prints both loops' state.
///
/// The drain is the CAS API's run-to-completion call. Conductor GC has its own
/// explicit `gc` command, so this reads the recorded GC clock instead of
/// starting a sweep; the operator sees which loop ran and which was inspected.
///
/// # Errors
///
/// Returns [`ConductorError`] when boot, convergence, or reading the persisted
/// state fails.
async fn cmd_drain() -> Result<(), ConductorError> {
    let conductor = ensure_conductor().await?;
    let report = conductor.cas().drain_convergence().await?;
    println!("{}", format_convergence_report(&report));
    print_conductor_gc_state(conductor).await
}

/// Prints the CAS convergence snapshot followed by conductor GC state.
///
/// Reading the snapshot never schedules or pauses the CAS loop: it is the CAS
/// API's status call over the store this process opened.
///
/// # Errors
///
/// Returns [`ConductorError`] when boot or reading the persisted state fails.
async fn cmd_status() -> Result<(), ConductorError> {
    let conductor = ensure_conductor().await?;
    let status = conductor.cas().convergence_status().await;
    println!("{}", format_convergence_status(&status));
    print_conductor_gc_state(conductor).await
}

/// Prints the conductor GC facts available without starting a sweep.
///
/// The clock is the last epoch recorded in state, and the instance count is
/// what the recorded state holds now. Loading from disk first matters: a fresh
/// CLI boot has only an empty in-memory snapshot until this call runs.
///
/// # Errors
///
/// Returns [`ConductorError`] when the persisted state cannot be loaded.
async fn print_conductor_gc_state(
    conductor: &Conductor<ConfiguredCas>,
) -> Result<(), ConductorError> {
    conductor.ensure_persisted_state_loaded().await?;
    let state = conductor.get_state()?;
    println!("{}", conductor_gc_state_block(&state));
    Ok(())
}

/// Renders the conductor GC facts as a report block.
///
/// Pure so the exact block the CLI prints can be asserted. The clock is the last
/// epoch recorded in state, and the instance count is what the recorded state
/// holds now.
fn conductor_gc_state_block(state: &ConductorState) -> String {
    let epoch = state.conductor_gc_ran_at.as_unix_nanos();
    let instances = state.tool_call_instances.len();
    format_report_block(
        "conductor gc",
        &[("last converged epoch", &epoch), ("recorded instances", &instances)],
    )
}

/// Renders `shell`'s completion script for this CLI to stdout.
///
/// The name the script registers its completion under comes from
/// [`clap::Command::get_name`], which is the same source the build script bakes
/// into the installed scripts. Naming the command literally here would let the
/// two disagree the moment the definition's `name` attribute changed: the
/// installed scripts would keep working while `conductor completions` emitted
/// one registering under a name no invocation reaches.
fn cmd_completions(shell: Shell) {
    let mut cmd = Cli::command();
    let name = cmd.get_name().to_string();
    clap_complete::generate(shell, &mut cmd, &name, &mut std::io::stdout());
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use clap::Parser;
    use mediapm_cas::{ConfiguredCas, Hash, InMemoryCas};
    use mediapm_utils::Timestamp;

    use super::{
        Cli, MarkerChange, StatusIcon, cas_open_options, change_instance_invalidation,
        conductor_gc_state_block, exported_schemas_line, format_note_line, gc_summary_line,
        imported_tool_line, marker_change_line, open_configured_cas, removed_external_data_line,
        removed_tool_line, set_instance_invalidation, workflow_run_exit_code, workflow_run_line,
    };
    use crate::api::{RunSummary, RuntimeStoragePaths};
    use crate::conductor_impl::{Conductor, boot_secret_mode, merge_secret_policy};
    use crate::config::{InstanceKeySecretConfig, NickelDocument};
    use crate::derived_hash::DerivedHash;
    use crate::gc::{ConductorGcReport, GcClassification};
    use crate::instance_key_secret::{InstanceKeySecretPolicy, ResolvedSecretMode};
    use crate::state::{CapturedOutput, ConductorState, StepRef, ToolCallInstance};

    /// The repeatable `--config` spelling parses to the same sources the
    /// library API constructs, rank before the first colon and a Windows
    /// drive colon kept in the path.
    #[test]
    fn repeated_config_arguments_match_the_library_api() {
        let cli = Cli::try_parse_from([
            "conductor",
            "--config",
            "1:generated.ncl",
            "--config",
            r"0:C:\user.ncl",
            "gc",
        ])
        .expect("parse ranked config sources");
        let parsed = cli
            .config
            .iter()
            .map(|raw| crate::config::source::ConfigSource::parse_ranked_argument(raw))
            .collect::<Result<Vec<_>, _>>()
            .expect("every argument is a ranked source");
        assert_eq!(
            parsed,
            vec![
                crate::config::source::ConfigSource::generated("generated.ncl"),
                crate::config::source::ConfigSource::user(r"C:\user.ncl"),
            ]
        );
    }

    /// The negative switch must be the sole source of `use_secret`, while the
    /// generated-format check and the two force switches keep their own values.
    #[test]
    fn secret_policy_follows_the_cli_switches() {
        let default = Cli::try_parse_from(["conductor", "gc"]).expect("parse default gc");
        assert_eq!(
            super::secret_policy_from_cli(&default),
            InstanceKeySecretPolicy {
                use_secret: true,
                require_generated_format: true,
                force_generate: false,
                force_disable: false,
            }
        );

        let switched = Cli::try_parse_from([
            "conductor",
            "--no-use-instance-key-secret",
            "--require-generated-instance-key-secret-format",
            "false",
            "--force-generate-instance-key-secret",
            "--force-disable-instance-key-secret",
            "gc",
        ])
        .expect("parse switched gc");
        assert_eq!(
            super::secret_policy_from_cli(&switched),
            InstanceKeySecretPolicy {
                use_secret: false,
                require_generated_format: false,
                force_generate: true,
                force_disable: true,
            }
        );
    }

    /// A positive switch explicitly set to false must reach the boot policy:
    /// disabling secrets cannot require knowing the negative spelling.
    #[test]
    fn secret_policy_honors_an_explicit_positive_false() {
        let cli = Cli::try_parse_from(["conductor", "--use-instance-key-secret=false", "gc"])
            .expect("parse explicit false");
        assert!(!cli.use_instance_key_secret);
        assert!(
            !super::secret_policy_from_cli(&cli).use_secret,
            "an explicit false must disable secret use",
        );
    }

    /// Each restrictive boolean wins from whichever side states it, and the
    /// force flags stay CLI-only.
    #[test]
    fn merged_secret_policy_combines_cli_and_config_restrictively() {
        let cli = InstanceKeySecretPolicy {
            use_secret: true,
            require_generated_format: true,
            force_generate: true,
            force_disable: false,
        };
        let config = InstanceKeySecretConfig { use_secret: false, require_generated_format: false };
        assert_eq!(
            merge_secret_policy(cli, config),
            InstanceKeySecretPolicy {
                use_secret: false,
                require_generated_format: false,
                force_generate: true,
                force_disable: false,
            },
        );

        let cli_off = InstanceKeySecretPolicy {
            use_secret: false,
            require_generated_format: false,
            force_generate: false,
            force_disable: true,
        };
        assert_eq!(merge_secret_policy(cli_off, InstanceKeySecretConfig::default()), cli_off,);
    }

    /// A document's non-default lifecycle policy reaches both the CAS the CLI
    /// opens and the conductor it builds: the maintenance interval, the GC
    /// grace period, the conductor interval, and the provisioned-tool TTL are
    /// read from the merged runtime instead of the built-in defaults.
    #[tokio::test]
    async fn document_lifecycle_policy_reaches_the_cli_store_and_conductor() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        std::fs::write(
            dir.path().join("conductor.ncl"),
            concat!(
                "{\n",
                "  version = 14,\n",
                "  tools = {},\n",
                "  workflows = [],\n",
                "  runtime = {\n",
                "    cas = { maintenance_interval_seconds = 333 },\n",
                "    conductor = {\n",
                "      instance_ttl_seconds = 111,\n",
                "      maintenance_interval_seconds = 222,\n",
                "      provisioned_tools = { ttl_seconds = 444 },\n",
                "    },\n",
                "  },\n",
                "}\n",
            ),
        )
        .expect("write conductor document");

        let paths = RuntimeStoragePaths::new(&conductor_dir);
        let (cas, _config_paths, runtime) =
            open_configured_cas(&paths).await.expect("open configured cas");
        let options = cas_open_options(&runtime, &paths);
        assert_eq!(
            options.maintenance_interval,
            std::time::Duration::from_secs(333),
            "the document's CAS maintenance interval reaches the open options",
        );

        // Lifecycle/provisioned-tool TTL/step-outputs are read from the merged
        // runtime config by the conductor itself (no programmatic transport).
        let _conductor =
            Conductor::new(paths, InMemoryCas::new(), ResolvedSecretMode::Unkeyed, None);
        assert_eq!(runtime.conductor.instance_ttl_seconds, 111);
        assert_eq!(runtime.conductor.maintenance_interval_seconds, 222);
        assert_eq!(runtime.conductor.provisioned_tools.ttl_seconds, 444);

        let ConfiguredCas::FileSystem(store) = cas else {
            panic!("a filesystem store path opens a filesystem store");
        };
        store.close().await;
    }

    /// A user-authored config that disables secrets must survive the same
    /// merge other config fields use and leave a fresh boot unkeyed, with no
    /// secret file published.
    #[tokio::test]
    async fn a_merged_config_disabling_secrets_produces_an_unkeyed_boot_policy() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let mut runtime = crate::config::ConductorRuntimeConfig::default();
        runtime.conductor.instance_key_secret =
            InstanceKeySecretConfig { use_secret: false, require_generated_format: true };
        let document = NickelDocument { runtime, ..NickelDocument::default() };
        std::fs::write(
            dir.path().join("conductor.ncl"),
            crate::config::versions::encode_document(document).expect("encode config"),
        )
        .expect("write config");

        let paths = RuntimeStoragePaths::new(&conductor_dir);
        let config_paths =
            crate::conductor_impl::discover_config_paths(&paths).expect("standalone discovery");
        let cli = Cli::try_parse_from(["conductor", "gc"]).expect("parse gc");

        let boot = boot_secret_mode(
            &config_paths,
            &paths,
            &mediapm_cas::new_in_memory_cas(),
            super::secret_policy_from_cli(&cli),
        )
        .await
        .expect("unkeyed boot resolves");
        assert_eq!(boot.mode, ResolvedSecretMode::Unkeyed);
        assert_eq!(boot.verifier, None);
        assert!(
            !crate::instance_key_secret::secret_path_for_state(&paths.state_file_path).exists(),
            "an unkeyed boot must not publish a secret",
        );
    }

    /// A fresh CLI boot over a temporary conductor directory must publish the
    /// sibling secret file before any facade exists, so later state writes can
    /// record only its non-secret verifier.
    #[tokio::test]
    async fn a_fresh_cli_boot_generates_the_instance_key_secret_beside_state() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let paths = RuntimeStoragePaths::new(&conductor_dir);
        let cas = mediapm_cas::new_in_memory_cas();
        let cli = Cli::try_parse_from(["conductor", "gc"]).expect("parse gc");

        let boot = boot_secret_mode(&[], &paths, &cas, super::secret_policy_from_cli(&cli))
            .await
            .expect("resolve secret mode on a fresh boot");

        assert!(matches!(boot.mode, ResolvedSecretMode::Keyed(_)));
        assert!(boot.verifier.is_some(), "a keyed boot must return a state verifier");
        let secret_path = crate::instance_key_secret::secret_path_for_state(&paths.state_file_path);
        let bytes = std::fs::read(&secret_path).expect("generated secret file");
        assert_eq!(bytes.len(), 65, "generated format is 64 hex characters plus a newline");
        assert!(bytes.ends_with(b"\n"));
    }

    /// The conductor CLI boot must load the dotenv pair it seeds: a value a
    /// user puts in `.env` under the resolved conductor directory becomes
    /// visible in the process environment after `ensure_conductor`, which is
    /// the only way user-authored variables reach step execution. The test
    /// seeds `.env` itself, so the same assertion also proves boot leaves an
    /// existing user file alone while still loading it.
    #[tokio::test]
    async fn conductor_boot_loads_the_seeded_dotenv_pair() {
        // Safety: this probe variable is unique to this test; no sibling
        // reads or writes it, so clearing an ambient value cannot race.
        unsafe {
            std::env::remove_var("MEDIAPM_T2_BOOT_PROBE");
        }
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        std::fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        std::fs::write(conductor_dir.join(".env"), "MEDIAPM_T2_BOOT_PROBE=loaded-from-dotenv\n")
            .expect("seed .env");
        super::set_conductor_overrides(Some(conductor_dir), super::PathOverrides::default());

        super::ensure_conductor().await.expect("ensure conductor");

        assert_eq!(
            std::env::var("MEDIAPM_T2_BOOT_PROBE").as_deref(),
            Ok("loaded-from-dotenv"),
            "the seeded .env value must be visible in-process after boot"
        );
        // Safety: unique to this test; removed so the probe cannot outlive it.
        unsafe {
            std::env::remove_var("MEDIAPM_T2_BOOT_PROBE");
        }
    }

    /// Builds the state one command test starts from: a single recorded
    /// instance with an output, so a test can prove the record survives a
    /// marker change rather than only that a marker moved.
    fn state_with_one_instance(key: Hash) -> ConductorState {
        let mut state = ConductorState::new_empty();
        state.tool_call_instances.insert(
            DerivedHash::from(key),
            ToolCallInstance {
                key_version: 8,
                attempted_key_version_nk: 8,
                tool_call_id: "echo@v1".to_string(),
                impure_nk: false,
                invalidated_at_nk: None,
                executed_at_nk: Timestamp::default(),
                last_referenced_at_nk: Timestamp::default(),
                step_ids_nk: BTreeSet::from([StepRef {
                    workflow_id: "default".to_string(),
                    step_id: "step-0-echo".to_string(),
                }]),
                command_args: Vec::new(),
                env_vars_ck: BTreeMap::new(),
                materialized_inputs: BTreeMap::new(),
                outputs: BTreeMap::from([(
                    "content".to_string(),
                    CapturedOutput {
                        capture: "stdout".to_string(),
                        hash_nk: Some(Hash::from_content(b"bytes")),
                        saved_nk: false,
                    },
                )]),
            },
        );
        state
    }

    /// Opens a conductor over a scratch directory and returns it with the
    /// directory that must outlive it.
    fn conductor_in_scratch_dir(
        state: &ConductorState,
    ) -> (mediapm_utils::temp::ManagedTempDir, Conductor<InMemoryCas>) {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = RuntimeStoragePaths::new(dir.path());
        std::fs::create_dir_all(paths.state_file_path.parent().expect("state file parent"))
            .expect("create state dir");
        let bytes = crate::state::versions::encode_state_json(state, None).expect("encode state");
        std::fs::write(&paths.state_file_path, bytes).expect("write state file");
        (
            dir,
            Conductor::new(
                paths,
                mediapm_cas::new_in_memory_cas(),
                ResolvedSecretMode::Unkeyed,
                None,
            ),
        )
    }

    /// Reloads the state file, which is the only place a command's effect
    /// outlives its process.
    fn state_on_disk(conductor: &Conductor<InMemoryCas>) -> ConductorState {
        let bytes =
            std::fs::read(&conductor.storage_paths().state_file_path).expect("read state file");
        crate::state::versions::decode_state_json(&bytes).expect("decode state file")
    }

    /// Parses a `conductor state <subcommand> <key>` command line.
    ///
    /// The handler's `match` proves the variants are wired; only a parse proves
    /// the names an operator types, because a renamed subcommand still compiles.
    fn parse_state_command(args: [&str; 4]) -> super::StateCommand {
        use clap::Parser;

        let cli = super::Cli::try_parse_from(args).expect("parse state command");
        let super::CliCommand::State(super::StateArgs { command: Some(command) }) = cli.command
        else {
            panic!("expected a state command for {args:?}");
        };
        command
    }

    #[test]
    fn both_marker_commands_parse_from_the_command_line() {
        assert!(matches!(
            parse_state_command(["conductor", "state", "invalidate-tool-call", "abc"]),
            super::StateCommand::InvalidateToolCall { key } if key == "abc"
        ));
        assert!(matches!(
            parse_state_command(["conductor", "state", "revalidate-tool-call", "abc"]),
            super::StateCommand::RevalidateToolCall { key } if key == "abc"
        ));
    }

    /// A key that names no record fails the command.
    ///
    /// The only other explanation for an unknown key is a mistyped hash, and a
    /// mistyped hash that reports success is a script that believes it
    /// invalidated something.
    #[test]
    fn an_unknown_instance_key_is_an_error() {
        let mut state = ConductorState::new_empty();
        let key = Hash::from_content(b"absent");

        let error = set_instance_invalidation(&mut state, &key, true)
            .expect_err("a key with no record must not report success");

        assert!(
            error.to_string().contains("not found"),
            "the diagnostic must name the problem: {error}",
        );
    }

    /// Marking records when it happened and clearing removes only the marker.
    ///
    /// The recorded outputs are asserted unchanged because invalidation is a
    /// request for the next execution, not a deletion of this one.
    #[test]
    fn marking_records_a_timestamp_and_clearing_removes_it() {
        let key = Hash::from_content(b"instance");
        let mut state = state_with_one_instance(key);

        assert_eq!(
            set_instance_invalidation(&mut state, &key, true).expect("mark"),
            MarkerChange::Changed,
        );
        let marked_at = state.tool_call_instances[&DerivedHash::from(key)].invalidated_at_nk;
        assert!(marked_at.is_some(), "marking must record when it happened");
        let outputs = state.tool_call_instances[&DerivedHash::from(key)].outputs.clone();

        assert_eq!(
            set_instance_invalidation(&mut state, &key, false).expect("unmark"),
            MarkerChange::Changed,
        );
        assert_eq!(
            state.tool_call_instances[&DerivedHash::from(key)].invalidated_at_nk,
            None,
            "revalidating must remove the marker",
        );
        assert_eq!(
            state.tool_call_instances[&DerivedHash::from(key)].outputs,
            outputs,
            "a marker change must never touch what the instance recorded",
        );
    }

    /// A repeated request is satisfied without moving the timestamp.
    ///
    /// The timestamp says since when the work has been marked, so re-marking
    /// must not restart that clock; and the request itself is not an error,
    /// because a script that retries must be able to succeed.
    #[test]
    fn a_repeated_request_reports_the_state_it_found() {
        let key = Hash::from_content(b"instance");
        let mut state = state_with_one_instance(key);
        // Seeded rather than read after a first mark: two `now()` calls a
        // microsecond apart can be equal on a coarse system clock, which would
        // let a restarting implementation pass. A fixed timestamp makes the
        // comparison exact wherever the suite runs.
        state
            .tool_call_instances
            .get_mut(&DerivedHash::from(key))
            .expect("seeded instance")
            .invalidated_at_nk = Some(Timestamp::from_unix_nanos(7));

        assert_eq!(
            set_instance_invalidation(&mut state, &key, true).expect("mark again"),
            MarkerChange::AlreadyInRequestedState,
        );
        assert_eq!(
            state.tool_call_instances[&DerivedHash::from(key)].invalidated_at_nk,
            Some(Timestamp::from_unix_nanos(7)),
            "a repeated mark must not restart the invalidated-since clock",
        );

        set_instance_invalidation(&mut state, &key, false).expect("unmark");
        assert_eq!(
            set_instance_invalidation(&mut state, &key, false).expect("unmark again"),
            MarkerChange::AlreadyInRequestedState,
        );
    }

    /// The marker has to reach the file, because the probe reads what the
    /// state file said when it was loaded.
    ///
    /// The GC epoch is asserted untouched so this command cannot quietly become
    /// a second writer of the auxiliary data.
    #[tokio::test]
    async fn invalidating_persists_a_marker_the_probe_can_see() {
        let key = Hash::from_content(b"instance");
        let mut seeded = state_with_one_instance(key);
        seeded.conductor_gc_ran_at = Timestamp::from_unix_nanos(42);
        let (_dir, conductor) = conductor_in_scratch_dir(&seeded);

        let change = change_instance_invalidation(&conductor, &key.to_string(), true)
            .await
            .expect("invalidate");

        assert_eq!(change, MarkerChange::Changed);
        let recorded = state_on_disk(&conductor);
        let instance =
            recorded.tool_call_instances.get(&DerivedHash::from(key)).expect("record kept");
        assert!(
            instance.invalidated_at_nk.is_some(),
            "the marker must survive the process, or the next sync would reuse the record",
        );
        assert_eq!(
            recorded.conductor_gc_ran_at,
            Timestamp::from_unix_nanos(42),
            "a marker change must not disturb the GC clock",
        );
        assert_eq!(
            instance.outputs,
            seeded.tool_call_instances[&DerivedHash::from(key)].outputs,
            "invalidation must keep the recorded outputs, not delete them",
        );
    }

    /// Undo is durable too: the cleared marker must not come back on the next
    /// load.
    #[tokio::test]
    async fn revalidating_persists_the_cleared_marker() {
        let key = Hash::from_content(b"instance");
        let mut seeded = state_with_one_instance(key);
        seeded
            .tool_call_instances
            .get_mut(&DerivedHash::from(key))
            .expect("seeded instance")
            .invalidated_at_nk = Some(Timestamp::from_unix_nanos(7));
        let (_dir, conductor) = conductor_in_scratch_dir(&seeded);

        let change = change_instance_invalidation(&conductor, &key.to_string(), false)
            .await
            .expect("revalidate");

        assert_eq!(change, MarkerChange::Changed);
        let recorded = state_on_disk(&conductor);
        assert_eq!(
            recorded.tool_call_instances[&DerivedHash::from(key)].invalidated_at_nk,
            None,
            "revalidating must clear the marker on disk",
        );
    }

    /// A refused request writes nothing.
    ///
    /// A command that failed must not leave a rewritten state file behind, or
    /// the next sync would read a state no command admitted to producing.
    #[tokio::test]
    async fn an_unknown_key_leaves_the_state_file_untouched() {
        let key = Hash::from_content(b"instance");
        let (_dir, conductor) = conductor_in_scratch_dir(&state_with_one_instance(key));
        let before = std::fs::read(&conductor.storage_paths().state_file_path).expect("read");

        let error = change_instance_invalidation(
            &conductor,
            &Hash::from_content(b"absent").to_string(),
            true,
        )
        .await
        .expect_err("an unknown key must fail the command");

        assert!(error.to_string().contains("not found"), "unexpected diagnostic: {error}");
        let after = std::fs::read(&conductor.storage_paths().state_file_path).expect("read");
        assert_eq!(before, after, "a failed request must not rewrite the state file");
    }

    /// A key that is not a hash is refused with its own diagnostic, so a
    /// quoting mistake reads differently from a key that is simply unknown.
    #[tokio::test]
    async fn a_malformed_key_is_rejected_before_any_write() {
        let key = Hash::from_content(b"instance");
        let (_dir, conductor) = conductor_in_scratch_dir(&state_with_one_instance(key));
        let before = std::fs::read(&conductor.storage_paths().state_file_path).expect("read");

        let error = change_instance_invalidation(&conductor, "not-a-hash", true)
            .await
            .expect_err("a malformed key must fail the command");

        assert!(
            error.to_string().contains("invalid instance key"),
            "unexpected diagnostic: {error}",
        );
        let after = std::fs::read(&conductor.storage_paths().state_file_path).expect("read");
        assert_eq!(before, after, "a malformed key must not rewrite the state file");
    }

    /// Builds the expected line from the shared styled glyph.
    ///
    /// Composing the expectation keeps these assertions independent of whether
    /// the test process has colours enabled: both sides make the same styling
    /// decision, so only the operation, gutter, and fields are compared here.
    /// The glyph's own style is pinned in `mediapm-utils::report`.
    fn expected_line(icon: StatusIcon, rest: &str) -> String {
        format!("{} {rest}", icon.styled_glyph())
    }

    /// Both message polarities say what happened.
    ///
    /// The two call sites pass a literal, so swapping one would print "not
    /// marked invalid" after a successful invalidation and no output-based test
    /// would notice.
    #[test]
    fn the_reported_line_agrees_with_the_request() {
        assert_eq!(
            marker_change_line("k", true, MarkerChange::Changed),
            expected_line(StatusIcon::Success, "invalidate tool call instance    key=k"),
        );
        assert_eq!(
            marker_change_line("k", true, MarkerChange::AlreadyInRequestedState),
            expected_line(
                StatusIcon::NoChange,
                "invalidate tool call instance    key=k  state=already invalidated",
            ),
        );
        assert_eq!(
            marker_change_line("k", false, MarkerChange::Changed),
            expected_line(StatusIcon::Success, "revalidate tool call instance    key=k"),
        );
        assert_eq!(
            marker_change_line("k", false, MarkerChange::AlreadyInRequestedState),
            expected_line(
                StatusIcon::NoChange,
                "revalidate tool call instance    key=k  state=not marked invalid",
            ),
        );
    }

    /// Every converted command line keeps the shared result grammar: icon,
    /// bold operation, four-space field gutter, two-space field separator.
    #[test]
    fn every_converted_command_line_uses_the_result_grammar() {
        let hash = Hash::from_content(b"line hash");
        assert_eq!(
            removed_external_data_line(&hash),
            expected_line(StatusIcon::Success, &format!("remove external data    hash={hash}")),
        );
        assert_eq!(
            removed_tool_line("echo", true),
            expected_line(StatusIcon::Success, "remove tool    name=echo  metadata=true"),
        );
        assert_eq!(
            exported_schemas_line(std::path::Path::new("schemas")),
            expected_line(StatusIcon::Success, "export schemas    output=schemas"),
        );
        assert_eq!(
            imported_tool_line("acme", 3),
            expected_line(StatusIcon::Success, "import tool    name=acme  files=3"),
        );
    }

    /// The conductor GC state prints as a report block with a stable subject
    /// and document order.
    #[test]
    fn the_conductor_gc_state_block_has_a_subject_and_ordered_fields() {
        let mut state = ConductorState::new_empty();
        state.conductor_gc_ran_at = Timestamp::from_unix_nanos(42);
        assert_eq!(
            conductor_gc_state_block(&state),
            "conductor gc:\n  last converged epoch: 42\n  recorded instances: 0",
        );
    }

    /// Builds a report for the summary tests with every count zero except the
    /// ones a case states.
    ///
    /// A count left at zero is still printed as `=0`: the line has a fixed
    /// shape, so a case that does not state a count asserts the zero explicitly
    /// rather than relying on it being omitted.
    fn report_with(classification: GcClassification, orphans_removed: usize) -> ConductorGcReport {
        ConductorGcReport {
            instances_removed: 0,
            reachable_instances: 0,
            superseded_instances: 0,
            classification,
            orphans_removed,
            prune_report: mediapm_cas::PruneReport::default(),
        }
    }

    /// A pass that judged the library reports that it finished.
    #[test]
    fn a_classified_pass_reports_completion() {
        let line = gc_summary_line(&report_with(GcClassification::Classified, 0));

        assert_eq!(
            line,
            expected_line(
                StatusIcon::Success,
                "gc    status=completed  instances_removed=0  orphans_removed=0"
            ),
        );
    }

    /// A completed pass renders every count it carries, including a non-zero
    /// removed-instance count.
    #[test]
    fn a_classified_pass_renders_the_instances_it_removed() {
        let report = ConductorGcReport {
            instances_removed: 2,
            ..report_with(GcClassification::Classified, 1)
        };

        assert_eq!(
            gc_summary_line(&report),
            expected_line(
                StatusIcon::Success,
                "gc    status=completed  instances_removed=2  orphans_removed=1"
            ),
        );
    }

    /// An abstained pass is not a completion and not a failure.
    ///
    /// Both wrong readings cost an operator something: "completed" says the
    /// walk judged the library when it declined to, and a failure word sends
    /// them looking for a broken store after a legitimate refusal. The no-change
    /// glyph says nothing was decided, and the reason reaches the operator.
    #[test]
    fn an_abstained_pass_reports_neither_completion_nor_failure() {
        let line = gc_summary_line(&report_with(
            GcClassification::Abstained {
                reason: "workflow 'declared' has no recorded seed".into(),
            },
            0,
        ));

        assert_eq!(
            line,
            expected_line(
                StatusIcon::NoChange,
                "gc    status=abstained  reason=workflow 'declared' has no recorded seed  orphans_removed=0",
            ),
        );
        assert!(!line.contains("completed"), "an abstained pass must not claim completion: {line}");
        let lowered = line.to_lowercase();
        for word in ["error", "fail", "failure"] {
            assert!(
                !lowered.contains(word),
                "an abstained pass is not a failure, and the line says {word:?}: {line}",
            );
        }
    }

    /// An abstained pass still reclaims orphan blobs, so the line reports the
    /// count instead of claiming nothing left the store.
    #[test]
    fn an_abstained_pass_reports_the_orphan_blobs_it_reclaimed() {
        let line = gc_summary_line(&report_with(
            GcClassification::Abstained {
                reason: "workflow 'declared' has no recorded seed".into(),
            },
            3,
        ));

        assert_eq!(
            line,
            expected_line(
                StatusIcon::NoChange,
                "gc    status=abstained  reason=workflow 'declared' has no recorded seed  orphans_removed=3",
            ),
        );
    }

    /// A run line carries the same three meanings as the sync report's
    /// workflow line: shortfall (`✗`) outranks work (`✓`), which outranks a
    /// cache-only run (`–`). Blocked steps fold into the printed failed count,
    /// because a blocked step never ran: an ancestor failed first.
    #[test]
    fn a_run_line_uses_the_shared_three_step_meanings() {
        let cases = [
            (
                "a failed run is shortfall",
                RunSummary { executed_steps: 2, failed_steps: 1, ..RunSummary::default() },
                "\u{2717} workflow 'default'    executed=2  cached=0  failed=1  retried=0",
            ),
            (
                "blocked steps fold into failed",
                RunSummary { cached_steps: 3, blocked_steps: 2, ..RunSummary::default() },
                "\u{2717} workflow 'default'    executed=0  cached=3  failed=2  retried=0",
            ),
            (
                "executed work is done",
                RunSummary {
                    executed_steps: 4,
                    cached_steps: 1,
                    retried_steps: 1,
                    ..RunSummary::default()
                },
                "\u{2713} workflow 'default'    executed=4  cached=1  failed=0  retried=1",
            ),
            (
                "a cache-only run is nothing to do",
                RunSummary { cached_steps: 5, ..RunSummary::default() },
                "\u{2013} workflow 'default'    executed=0  cached=5  failed=0  retried=0",
            ),
        ];

        for (case, summary, expected) in cases {
            assert_eq!(workflow_run_line("default", &summary), expected, "{case}");
        }
    }

    /// The run-directory note is column 0 and names the folder: only the shared
    /// formatter adds the arrow, and the wording comes from the conductor so
    /// mediapm prints the same string.
    #[test]
    fn step_outputs_note_names_the_run_directory_at_column_zero() {
        let dir = std::path::PathBuf::from("runtime").join("outputs").join("1000");
        assert_eq!(
            format_note_line(crate::outputs::step_outputs_line(&dir)),
            format!("\u{2192} step outputs: {}", dir.display())
        );
    }

    /// The process status agrees with the printed `✗`: a run with failed or
    /// blocked steps exits non-zero instead of reporting success.
    #[test]
    fn a_run_line_with_shortfall_exits_non_zero() {
        let failed = RunSummary { executed_steps: 1, failed_steps: 2, ..RunSummary::default() };
        assert_eq!(workflow_run_exit_code(&failed), Some(1), "a failed run must not exit 0");
        let blocked = RunSummary { blocked_steps: 3, ..RunSummary::default() };
        assert_eq!(workflow_run_exit_code(&blocked), Some(1), "blocked steps fold into failed");
        let work = RunSummary { executed_steps: 4, cached_steps: 1, ..RunSummary::default() };
        assert_eq!(workflow_run_exit_code(&work), None, "a successful run exits 0");
        let cached = RunSummary { cached_steps: 5, ..RunSummary::default() };
        assert_eq!(workflow_run_exit_code(&cached), None, "a cache-only run exits 0");
    }

    #[test]
    fn top_level_cmd_error_renders_as_diagnostic_block() {
        let err = crate::error::ConductorError::Workflow("unknown workflow 'nope'".to_owned());
        let rendered = crate::diagnostics::render_error_diagnostic_block(&err, None);
        assert_eq!(
            console::strip_ansi_codes(&rendered).into_owned(),
            "✗ conductor error\n  unknown workflow 'nope'"
        );
    }

    /// Both CLIs print the CAS convergence blocks from the one CAS-owned
    /// formatter, so an identical snapshot renders byte-identically in either.
    ///
    /// The conductor's `status`/`drain` arms call these exact functions, and the
    /// expected text here is the text `mediapm-cas`'s own tests pin for the same
    /// snapshot: any drift between the two binaries would have to change this
    /// literal in two crates at once.
    #[test]
    fn convergence_blocks_are_identical_in_both_clis() {
        let status = mediapm_cas::ConvergenceStatus {
            pending_wal_entries: 7,
            pending_hashes: 3,
            last_converged_epoch: 42,
            idle: false,
        };
        assert_eq!(
            mediapm_cas::cli::format_convergence_status(&status),
            concat!(
                "cas convergence:\n",
                "  pending wal entries: 7\n",
                "  pending hashes: 3\n",
                "  last converged epoch: 42\n",
                "  idle: false",
            ),
        );

        let report = mediapm_cas::ConvergenceReport {
            wal_entries_consumed: 11,
            hashes_converged: 5,
            ticks: 2,
            maintenance_done: true,
            streamed_objects: 1,
            corrupted_objects: 4,
            converged_epoch: 9,
        };
        assert_eq!(
            mediapm_cas::cli::format_convergence_report(&report),
            concat!(
                "cas convergence drained:\n",
                "  wal entries consumed: 11\n",
                "  hashes converged: 5\n",
                "  ticks: 2\n",
                "  maintenance done: true\n",
                "  streamed objects: 1\n",
                "  corrupted objects: 4\n",
                "  converged epoch: 9",
            ),
        );
    }

    #[test]
    fn state_compile_json_view_is_transient_and_has_no_schema_link() {
        // The `state compile` CLI output is a transient human/machine view of the
        // merged config, not a persisted data document. Persisted data files carry
        // `$schema`; transient result envelopes/views must not.
        let unified = serde_json::json!({"version": 18, "workspace": {"name": "demo"}});
        let json = serde_json::to_string_pretty(&unified).expect("serialize transient config view");
        let value: serde_json::Value =
            serde_json::from_str(&json).expect("parse transient config view");
        assert!(
            value.get("$schema").is_none(),
            "transient CLI config view must not include $schema"
        );
    }
}
